//! The send-pass phase spans (`pass_spans` feature): `collect_changes` wraps each of its
//! five phases in a `system` span named `collect_changes.<phase>` so tooling that totals
//! `system` spans reports each phase like a system. These tests record the spans of one
//! send pass and pin the phase names and their enter/exit order, both on success and when
//! a serialization error returns early from the write phase.

use core::fmt::Debug;
use core::sync::atomic::{AtomicU64, Ordering};

use bevy::platform::collections::HashMap;
use bevy::platform::sync::{Arc, Mutex};

use bevy::{prelude::*, state::app::StatesPlugin};
use bevy_replicon::{
    prelude::*,
    shared::replication::registry::{
        ctx::SerializeCtx,
        rule_fns::{RuleFns, default_deserialize},
    },
};
use serde::{Deserialize, Serialize};
use test_log::test;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Dispatch, Event, Metadata, Subscriber};

/// The phases one send pass enters and exits, in order.
const PHASES: [&str; 5] = [
    "collect_changes.scan",
    "collect_changes.sources",
    "collect_changes.plan",
    "collect_changes.serialize_collect",
    "collect_changes.serialize_write",
];

/// The span name `bevy_ecs` wraps each system's `run` in under its `trace` feature; the
/// send-pass phases reuse it.
const SYSTEM_SPAN: &str = "system";

/// One recorded span crossing: the span's `name` field and whether it entered or left.
type Crossing = (String, &'static str);

/// A `tracing` subscriber that records `system` spans' names and enter/exit order while
/// it is the calling thread's default.
#[derive(Clone, Default)]
struct SpanLog {
    next: Arc<AtomicU64>,
    names: Arc<Mutex<HashMap<Id, String>>>,
    crossings: Arc<Mutex<Vec<Crossing>>>,
}

/// Reads the `name` field off a span's attributes; `&str` values arrive through
/// `record_str`, anything else through `record_debug`.
#[derive(Default)]
struct NameVisitor {
    name: Option<String>,
}

impl Visit for NameVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "name" {
            self.name = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "name" {
            // `bevy_ecs` records the name as a `String`, which debug-formats with
            // quotes; strip them so the phase name matches.
            let name = format!("{value:?}");
            self.name = Some(
                name.strip_prefix('"')
                    .and_then(|name| name.strip_suffix('"'))
                    .unwrap_or(&name)
                    .to_owned(),
            );
        }
    }
}

impl SpanLog {
    /// The recorded `collect_changes.<phase>` crossings, in order.
    fn phases(&self) -> Vec<Crossing> {
        self.crossings
            .lock()
            .expect("crossings")
            .iter()
            .filter(|(name, _)| name.starts_with("collect_changes."))
            .cloned()
            .collect()
    }

    fn push(&self, id: &Id, kind: &'static str) {
        let name = self.names.lock().expect("names").get(id).cloned();
        if let Some(name) = name {
            self.crossings.lock().expect("crossings").push((name, kind));
        }
    }
}

impl Subscriber for SpanLog {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::always()
    }

    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let id = Id::from_u64(self.next.fetch_add(1, Ordering::Relaxed) + 1);
        if attrs.metadata().name() == SYSTEM_SPAN {
            let mut visitor = NameVisitor::default();
            attrs.record(&mut visitor);
            if let Some(name) = visitor.name {
                self.names.lock().expect("names").insert(id.clone(), name);
            }
        }
        id
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, _event: &Event<'_>) {}

    fn enter(&self, id: &Id) {
        self.push(id, "enter");
    }

    fn exit(&self, id: &Id) {
        self.push(id, "exit");
    }
}

/// Runs one update under a [`SpanLog`] and returns the phase crossings it recorded.
fn phases_of(app: &mut App) -> Vec<Crossing> {
    let log = SpanLog::default();
    let dispatch = Dispatch::new(log.clone());
    tracing::dispatcher::with_default(&dispatch, || app.update());
    log.phases()
}

/// The crossings of one pass that enters each phase in order and leaves before the next.
fn expected_phases() -> Vec<Crossing> {
    PHASES
        .iter()
        .flat_map(|phase| [(phase.to_string(), "enter"), (phase.to_string(), "exit")])
        .collect()
}

/// One send pass enters each phase's `system` span in order and leaves it before the
/// next phase begins.
#[test]
fn send_pass_crosses_the_five_phase_spans_in_order() {
    let mut app = server_app();
    app.world_mut().spawn((Replicated, Value(0)));
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });

    assert_eq!(phases_of(&mut app), expected_phases());
}

/// A serialization error inside the write phase still exits its span in order:
/// `serialize_changes` runs `write_span.exit()` before returning the `Err`.
#[test]
fn a_failed_serialization_leaves_the_write_span_before_returning() {
    let mut app = server_app();
    app.world_mut().spawn((Replicated, FailOnSerialize(0)));
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });

    assert_eq!(phases_of(&mut app), expected_phases());
}

fn server_app() -> App {
    let mut app = App::new();
    // The pass forwards serialization errors to this handler instead of panicking.
    app.set_error_handler(bevy::ecs::error::ignore);
    app.add_plugins((
        MinimalPlugins,
        StatesPlugin,
        RepliconPlugins
            .set(RepliconSharedPlugin {
                auth_method: AuthMethod::None,
            })
            .set(ServerPlugin::new(PostUpdate)),
    ))
    .replicate::<Value>()
    .replicate_with(RuleFns::new(serialize_fails, default_deserialize))
    .finish();
    app.world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Running);
    app.update();
    app
}

fn serialize_fails(
    _ctx: &mut SerializeCtx,
    _component: &FailOnSerialize,
    _message: &mut Vec<u8>,
) -> Result<()> {
    Err("injected serialization failure".into())
}

#[derive(Component, Serialize, Deserialize)]
struct Value(u32);

#[derive(Component, Serialize, Deserialize)]
struct FailOnSerialize(u32);
