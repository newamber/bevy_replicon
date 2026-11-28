//! Development-only phase spans of the send pass.
//!
//! With `pass_spans` the pass wraps each of its phases in a `system` span (the span
//! `bevy_ecs` enters around every system under its `trace` feature) carrying the phase as
//! the span's `name` field, so tooling that already totals `system` spans reports each
//! phase like a system. Without it [`pass_span`] returns a [`NoPassSpan`] whose `exit`
//! compiles to nothing. Release builds reject the feature (`src/lib.rs`).

/// One timed phase of the send pass; the `name` its `pass_spans` span carries.
#[derive(Clone, Copy)]
pub(crate) enum PassPhase {
    /// The replicated-archetype scan recording this pass's changed entities and components.
    Scan,
    /// Enumeration of the pass's candidate sources: stale holdings to release, the sorted
    /// pass clients, and the resolved per-entity sources.
    Sources,
    /// [`plan_pass`](super::plan_pass): the pass's clients planned in sharded
    /// [`ComputeTaskPool`](bevy::tasks::ComputeTaskPool) tasks.
    Plan,
    /// [`serialize_changes`](super::serialize_changes)' collection of the pass's unique
    /// `(entity, component)` references.
    SerializeCollect,
    /// [`serialize_changes`](super::serialize_changes)' component snapshot and diff
    /// serializations.
    SerializeWrite,
}

#[cfg(feature = "pass_spans")]
impl PassPhase {
    /// The span `name` a `system`-span report prints for the phase.
    fn name(self) -> &'static str {
        match self {
            Self::Scan => "collect_changes.scan",
            Self::Sources => "collect_changes.sources",
            Self::Plan => "collect_changes.plan",
            Self::SerializeCollect => "collect_changes.serialize_collect",
            Self::SerializeWrite => "collect_changes.serialize_write",
        }
    }
}

/// Entered phase span, left by `exit` or drop.
#[cfg(feature = "pass_spans")]
pub(crate) type PassSpan = tracing::span::EnteredSpan;

/// Span guard used without `pass_spans`; zero-sized, so its `exit` compiles to nothing.
#[cfg(not(feature = "pass_spans"))]
pub(crate) struct NoPassSpan;

#[cfg(not(feature = "pass_spans"))]
impl NoPassSpan {
    /// Same signature as `EnteredSpan::exit`; without the feature there is no span to leave.
    #[inline(always)]
    pub(crate) fn exit(self) {}
}

/// Enters `phase`'s `system` span for the caller to keep until the phase's end.
#[cfg(feature = "pass_spans")]
pub(crate) fn pass_span(phase: PassPhase) -> PassSpan {
    tracing::info_span!("system", name = phase.name()).entered()
}

/// Returns a [`NoPassSpan`]; phase spans are emitted only with `pass_spans`.
#[cfg(not(feature = "pass_spans"))]
#[inline(always)]
pub(crate) fn pass_span(_phase: PassPhase) -> NoPassSpan {
    NoPassSpan
}

#[cfg(all(test, feature = "pass_spans"))]
mod tests {
    use super::*;

    /// The span `name`s are what a `system`-span report prints; they stay unique and
    /// `collect_changes.`-prefixed so each phase gets its own line.
    #[test]
    fn phase_names() {
        let names = [
            PassPhase::Scan,
            PassPhase::Sources,
            PassPhase::Plan,
            PassPhase::SerializeCollect,
            PassPhase::SerializeWrite,
        ]
        .map(PassPhase::name);
        for (i, name) in names.iter().enumerate() {
            assert!(name.starts_with("collect_changes."));
            assert!(!names[i + 1..].contains(name));
        }
    }

    /// Entering and leaving a phase span needs no subscriber.
    #[test]
    fn enter_and_exit() {
        pass_span(PassPhase::Scan).exit();
    }
}
