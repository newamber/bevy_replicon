//! Deterministic operation counts of the server send pass (`op_counters` feature).
//!
//! These tests pin the cost shape of change-driven collection. The pass enumerates
//! candidate `(entity, client)` pairs from per-client sources:
//! re-evaluations ([`ClientPending::reevaluate_all`]), visibility changes, unacknowledged mutations
//! ([`ClientPending::entities`]); and per-entity sources (`changed` / `structural` against
//! `EntityHolders`, `new` against its candidate clients) instead of testing every entity
//! against every client. A pair re-enumerated by a second source is deduplicated inside
//! `plan_pair`, which still counts as a pair evaluation plus one ticks lookup but does
//! no per-pair mask lookup; each per-entity source resolves its entity's allow-list
//! entry once in each planning shard that routes one of its candidate clients, counted as a
//! single visibility lookup per source. Each of a source's holders outside the pass is
//! routed to exactly one planning shard and skipped there, counted as
//! `outside_pass_holders`.

use core::num::NonZeroUsize;

use bevy::{
    ecs::{entity_disabling::Disabled, system::RunSystemOnce},
    prelude::*,
    state::app::StatesPlugin,
};
use bevy_replicon::{
    prelude::*,
    server::{
        PlanShards, ReplicationOps,
        visibility::{
            client_visibility::ClientVisibility,
            filters_mask::FilterBit,
            grants::{VisibilityGrants, VisibilityWriter},
            registry::FilterRegistry,
        },
    },
    shared::{backend::channels::ServerChannel, replication::registry::ReplicationRegistry},
    test_app::ServerTestAppExt,
};
use serde::{Deserialize, Serialize};
use test_log::test;

/// Entities each client sees through the manual entity scope.
const VISIBLE: usize = 40;

#[test]
fn spawn_evaluates_every_pair_once() {
    // n = 16 < VISIBLE, so every client sees every entity and every entity is new for it.
    let mut scenario = Scenario::new(16);
    let ops = scenario.send_pass();

    // Each of the 16 clients re-evaluates all 16 entities (`16 * 16` evaluated pairs). The
    // `new` source then enumerates the same pairs again and each is deduplicated, resolving
    // each entity's allow-list entry once (`+ 16` visibility lookups).
    assert_eq!(ops.scanned_entities, 16);
    assert_eq!(ops.pair_evaluations, 2 * 16 * 16);
    assert_eq!(ops.visibility_lookups, 16 * 16 + 16);
    assert_eq!(ops.client_ticks_lookups, 2 * 16 * 16);
    // One snapshot per entity, shared by all clients through the cache.
    assert_eq!(ops.snapshot_serializations, 16);
    assert_eq!(ops.diff_serializations, 0);
    assert_eq!(ops.is_visible_calls, 0);
}

#[test]
fn changes_reach_only_holders() {
    let mut scenario = Scenario::new(16);
    scenario.send_pass();
    scenario.change(25);
    let ops = scenario.send_pass();

    // All 16 entities are scanned, but only the 4 changed ones produce pairs: each is
    // evaluated once per holder, `4 * 16` evaluations in total, and each resolves its
    // allow-list entry once (`4` visibility lookups).
    assert_eq!(ops.scanned_entities, 16);
    assert_eq!(ops.pair_evaluations, 4 * 16);
    assert_eq!(ops.visibility_lookups, 4);
    assert_eq!(ops.client_ticks_lookups, 4 * 16);
    assert_eq!(ops.snapshot_serializations, 4);
    assert_eq!(ops.diff_serializations, 0);
}

#[test]
fn windowed_changes_stay_linear() {
    let counts: Vec<_> = [32, 64, 128]
        .into_iter()
        .map(|n| {
            let mut scenario = FixedWindowScenario::new(n);
            scenario.change_ten_percent();
            let ops = scenario.send_pass();
            assert_eq!(ops.scanned_entities, n as u64);
            assert!(ops.pair_evaluations > 0);
            ops.pair_evaluations
        })
        .collect();

    for pair in counts.windows(2) {
        let ratio = pair[1] as f64 / pair[0] as f64;
        assert!(
            ratio <= 2.2,
            "expected linear scaling across N = 32/64/128, got counts {counts:?} (ratio {ratio:.2})"
        );
    }
}

#[test]
fn idle_pass_scans_without_pairs() {
    let mut scenario = Scenario::new(64);
    scenario.send_pass();
    let ops = scenario.send_pass();

    // The scan still checks every replicated entity, but nothing produces pairs.
    assert_eq!(ops.scanned_entities, 64);
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(ops.visibility_lookups, 0);
    assert_eq!(ops.client_ticks_lookups, 0);
}

#[test]
fn diffs_serialize_once_per_cursor() {
    let mut app = server_app();
    let entity = app.world_mut().spawn((Replicated, Points(Vec::new()))).id();
    for _ in 0..3 {
        app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    }
    app.update();

    app.world_mut()
        .entity_mut(entity)
        .apply_diff::<Points>(AddPoint(1))
        .unwrap();
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();

    // Both snapshots and diffs with the same cursor are cached across clients.
    assert_eq!(ops.snapshot_serializations, 0);
    assert_eq!(ops.diff_serializations, 1);
}

#[test]
fn diffs_serialize_per_distinct_cursor() {
    let mut server = App::new();
    server
        .add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate_diff::<Points>()
        .finish();

    let mut clients = Vec::with_capacity(3);
    for _ in 0..3 {
        let mut client = App::new();
        client
            .add_plugins((
                MinimalPlugins,
                StatesPlugin,
                RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
            ))
            .replicate_diff::<Points>()
            .finish();
        server.connect_client(&mut client);
        clients.push(client);
    }

    let entity = server
        .world_mut()
        .spawn((Replicated, Points(Vec::new())))
        .id();

    // Initial snapshot is serialized once and shared across all 3 clients.
    server.update();
    let ops = *server.world().resource::<ReplicationOps>();
    assert_eq!(ops.snapshot_serializations, 1);
    assert_eq!(ops.diff_serializations, 0);
    exchange_all(&mut server, &mut clients);

    // All 3 clients share the same cursor, so the diff is serialized once.
    server
        .world_mut()
        .entity_mut(entity)
        .apply_diff::<Points>(AddPoint(1))
        .unwrap();
    server.update();
    let ops = *server.world().resource::<ReplicationOps>();
    assert_eq!(ops.snapshot_serializations, 0);
    assert_eq!(ops.diff_serializations, 1);

    // Deliver and ACK only for client 0; drop the packets for clients 1 and 2.
    server.exchange_with_client(&mut clients[0]);
    clients[0].update();
    server.exchange_with_client(&mut clients[0]);
    server
        .world_mut()
        .resource_mut::<ServerMessages>()
        .drain_sent()
        .for_each(drop);

    // Client 0 has the new cursor while clients 1 and 2 share the old cursor:
    // 2 distinct cursors produce 2 diff serializations.
    server
        .world_mut()
        .entity_mut(entity)
        .apply_diff::<Points>(AddPoint(2))
        .unwrap();
    server.update();
    let ops = *server.world().resource::<ReplicationOps>();
    assert_eq!(ops.snapshot_serializations, 0);
    assert_eq!(ops.diff_serializations, 2);
}

#[test]
fn snapshots_dedup_across_sources() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });

    let entity_vis = app.world_mut().spawn((Replicated, Value(0))).id();
    let entity_shared = app.world_mut().spawn((Replicated, Value(0))).id();
    let mut visibility = ClientVisibility::default();
    visibility.set(entity_vis, bit, false);
    let client_existing = app
        .world_mut()
        .spawn((ConnectedClient { max_size: 1200 }, visibility))
        .id();
    app.update();

    // Combine new spawn, visibility regain, changed mutation, and new-client re-evaluation
    // in one pass: 3 distinct `(entity, component)` pairs serialize 3 snapshots total.
    app.world_mut().spawn((Replicated, Value(0)));
    app.world_mut()
        .get_mut::<ClientVisibility>(client_existing)
        .unwrap()
        .set(entity_vis, bit, true);
    app.world_mut().get_mut::<Value>(entity_shared).unwrap().0 = 1;
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    app.update();

    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.snapshot_serializations, 3);
    assert_eq!(ops.diff_serializations, 0);
}

#[test]
fn is_visible_calls_latch_per_pass() {
    let mut app = server_app();
    app.add_visibility_filter::<OwnerOnly>();
    for _ in 0..3 {
        app.world_mut().spawn((Replicated, Value(0), OwnerOnly));
    }
    for _ in 0..2 {
        app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    }

    // Each new client evaluates the filter of every filtered entity before the pass.
    app.update();
    assert_eq!(
        app.world().resource::<ReplicationOps>().is_visible_calls,
        2 * 3
    );

    // No filter evaluations since the previous pass.
    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().is_visible_calls, 0);
}

#[test]
fn grant_writes_latch_per_pass() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    let clients: Vec<_> = (0..3)
        .map(|_| {
            app.world_mut()
                .spawn(ConnectedClient { max_size: 1200 })
                .id()
        })
        .collect();

    app.world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.attach(entity, bit);
            for &client in &clients {
                writer.grant(entity, bit, client);
            }
        })
        .unwrap();

    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().grant_writes, 3);

    // No grant writes since the previous pass.
    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().grant_writes, 0);
}

#[test]
fn signature_mappings() {
    let mut app = server_app();
    let client0 = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    for _ in 1..3 {
        app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    }
    app.world_mut()
        .spawn((Replicated, Signature::from(0).for_client(client0)));
    app.world_mut().spawn((Replicated, Signature::from(1)));

    // First pass: each of the 3 clients re-evaluates both entities, and the `new` source
    // enumerates them again for deduplication (`2 * 3` evaluated, `2 * 3` deduplicated,
    // `2` per-entity allow-list resolutions). Mappings are written while sending,
    // without extra pairs.
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 2);
    assert_eq!(ops.pair_evaluations, 2 * (3 + 3));
    assert_eq!(ops.visibility_lookups, 2 * 3 + 2);
    assert_eq!(ops.client_ticks_lookups, 2 * (3 + 3));

    // Unchanged pass: the entities are scanned but produce no pairs.
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 2);
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(ops.visibility_lookups, 0);
    assert_eq!(ops.client_ticks_lookups, 0);
}

#[test]
fn static_signatures_skip_mappings() {
    let mut app = server_app();
    let client0 = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    for _ in 1..3 {
        app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    }
    app.world_mut()
        .spawn((Replicated, Signature::from(0).for_client(client0)));
    app.world_mut().spawn((Replicated, Signature::from(1)));
    app.update();

    // Mappings are written only when an entity is first sent to a client.
    for _ in 0..10 {
        app.update();
        let ops = *app.world().resource::<ReplicationOps>();
        assert_eq!(ops.pair_evaluations, 0);
    }
}

#[test]
fn despawn_and_component_removal() {
    let mut app = server_app();
    for _ in 0..3 {
        app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    }
    let despawned = app.world_mut().spawn((Replicated, Value(0))).id();
    let component_removed = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().despawn(despawned);
    app.world_mut()
        .entity_mut(component_removed)
        .remove::<Value>();
    app.update();

    let ops = *app.world().resource::<ReplicationOps>();
    // `collect_despawns` and `collect_removals` each visit the 3 holders (`3 + 3`), and
    // `component_removed` lands in `structural` and is evaluated once per holder (`+ 3`).
    // Each of the three per-entity sources resolves the allow-list entry once.
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 3 + 3 + 3);
    assert_eq!(ops.visibility_lookups, 1 + 1 + 1);
    assert_eq!(ops.client_ticks_lookups, 3 + 3 + 3);
    // Nobody hid `despawned`, so `VisibilityGrants` has no entries to clean up.
    assert_eq!(ops.grant_cleanups, 0);
}

#[test]
fn despawn_visits_holders_only() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    for client_index in 0..100 {
        let mut visibility = ClientVisibility::default();
        visibility.set(entity, bit, client_index < 3);
        app.world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, visibility));
    }
    app.update();

    app.world_mut().despawn(entity);
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    // `collect_despawns` evaluates only the 3 holders, resolves the allow-list entry once,
    // and removes only the 3 grant entries from `VisibilityGrants` (`O(g)`), without
    // visiting all 100 clients.
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 3);
    assert_eq!(ops.grant_cleanups, 3);
}

#[test]
fn despawn_without_client_visibility_visits_holders_only() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    let clients: Vec<_> = (0..100)
        .map(|client_index| {
            let mut visibility = ClientVisibility::default();
            visibility.set(entity, bit, client_index < 3);
            app.world_mut()
                .spawn((ConnectedClient { max_size: 1200 }, visibility))
                .id()
        })
        .collect();
    app.update();

    for &client in clients[0..2].iter().chain(&clients[3..53]) {
        app.world_mut()
            .entity_mut(client)
            .remove::<ClientVisibility>();
    }
    app.world_mut().despawn(entity);
    app.update();

    let ops = *app.world().resource::<ReplicationOps>();
    // `collect_despawns` evaluates only the 3 holders, looks up visibility only on the 1 with
    // `ClientVisibility`, releases ticks on all 3, and removes the 1 remaining grant entry
    // (clients 0 and 1 already released theirs via the `on_discard` hook).
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 3);
    assert_eq!(ops.grant_cleanups, 1);

    for &client in &clients[0..2] {
        app.world_mut()
            .entity_mut(client)
            .insert(ClientVisibility::default());
    }
    app.update();

    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(ops.visibility_lookups, 0);
    assert_eq!(ops.client_ticks_lookups, 0);
    assert_eq!(ops.grant_cleanups, 0);
}

#[test]
fn filter_grant_100_clients_stores_only_granted() {
    let mut app = server_app();
    app.add_visibility_filter::<OwnerOnly>();
    for i in 0..100 {
        let mut client = app.world_mut().spawn(ConnectedClient { max_size: 1200 });
        if i < 3 {
            client.insert(Owner);
        }
    }
    // Drain initial `reevaluate_all` so the spawn pass isolates `new` source evaluation.
    app.update();

    let entity = app
        .world_mut()
        .spawn((Replicated, Value(0), OwnerOnly))
        .id();
    app.update();

    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.is_visible_calls, 100);
    assert_eq!(ops.grant_writes, 3);
    assert_eq!(app.world().resource::<VisibilityGrants>().granted_len(), 3);
    // `new` resolves the entity's allow-list entry once and enumerates only the 3 granted
    // clients as candidates.
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 3);
    assert_eq!(
        app.world().resource::<ServerMessages>().iter_sent().count(),
        3
    );

    // Mutating the entity only evaluates the 3 holders.
    app.world_mut()
        .resource_mut::<ServerMessages>()
        .drain_sent()
        .for_each(drop);
    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(
        app.world().resource::<ServerMessages>().iter_sent().count(),
        3
    );
}

#[test]
fn new_source_candidates_follow_scope_lifetimes() {
    let mut app = server_app();
    let (wv, af, ap, wv2, sc) =
        app.world_mut()
            .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    (
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        ),
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::AfterFirstVisibility,
                        ),
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::AlwaysPresent,
                        ),
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        ),
                        filter_registry.register_scope::<SingleComponent<Value>>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        ),
                    )
                })
            });

    // `clients[7]` stays `Disabled`: a granted client outside the pass is still skipped.
    // `clients[8]` has `ClientVisibility` but no `ClientTicks` (and so no `ClientIndex`):
    // it can be granted but is never in the pass.
    let mut clients: Vec<Entity> = (0..8)
        .map(|_| {
            app.world_mut()
                .spawn(ConnectedClient { max_size: 1200 })
                .id()
        })
        .collect();
    app.world_mut().entity_mut(clients[7]).insert(Disabled);
    clients.push(app.world_mut().spawn(ClientVisibility::default()).id());

    // Drain initial `reevaluate_all` so each spawn pass isolates `new` source evaluation.
    app.update();

    fn hide(app: &mut App, clients: &[Entity], entity: Entity, bit: FilterBit, hidden: &[usize]) {
        for &i in hidden {
            app.world_mut()
                .get_mut::<ClientVisibility>(clients[i])
                .unwrap()
                .set(entity, bit, false);
        }
    }

    // Client ordinals that received an update-channel message this pass (spawns and
    // despawns), which also drains `sent_messages` for the next pass.
    let update_recipients = |app: &mut App, clients: &[Entity]| {
        let mut recipients: Vec<usize> = app
            .world_mut()
            .resource_mut::<ServerMessages>()
            .drain_sent()
            .filter(|(_, channel, _)| *channel == usize::from(ServerChannel::Updates))
            .map(|(client, ..)| clients.iter().position(|&c| c == client).unwrap())
            .collect();
        recipients.sort_unstable();
        recipients
    };
    update_recipients(&mut app, &clients);

    // `WhileVisible` grants materialize as "all clients minus the hidden ones"; the
    // granted `Disabled` and index-less clients are skipped, leaving 2 candidates.
    let e_while = app.world_mut().spawn((Replicated, Value(1))).id();
    hide(&mut app, &clients, e_while, wv, &[2, 3, 4, 5, 6]); // grants c0, c1, c7, c8
    app.update();
    let grants = app.world().resource::<VisibilityGrants>();
    assert!(grants.hidden(e_while, clients[7]).is_empty());
    assert!(grants.hidden(e_while, clients[8]).is_empty());
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 2);
    assert_eq!(update_recipients(&mut app, &clients), [0, 1]);

    // `AfterFirstVisibility` is an entity bit too: granted clients are candidates.
    let e_after = app.world_mut().spawn((Replicated, Value(2))).id();
    hide(&mut app, &clients, e_after, af, &[0, 1, 4, 5, 6, 7, 8]); // grants c2, c3
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 2);
    assert_eq!(update_recipients(&mut app, &clients), [2, 3]);

    // `AlwaysPresent` disables candidacy: every in-pass client is evaluated and the
    // hidden client still receives the spawn.
    let e_always = app.world_mut().spawn((Replicated, Value(3))).id();
    hide(&mut app, &clients, e_always, ap, &[0]);
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 7);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 7);
    assert_eq!(update_recipients(&mut app, &clients), [0, 1, 2, 3, 4, 5, 6]);

    // Any `AlwaysPresent` bit in the allow-list disables candidacy for the whole entity.
    // c4 is granted `wv` but hidden by `ap`: it still receives the spawn, while clients
    // granted only `ap` are rejected by `wv`.
    let e_mixed = app.world_mut().spawn((Replicated, Value(4))).id();
    hide(&mut app, &clients, e_mixed, wv, &[0, 1, 2, 3, 5, 6, 7, 8]); // grants c4
    hide(&mut app, &clients, e_mixed, ap, &[0, 4]); // hides c0, c4
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 7);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 7);
    assert_eq!(update_recipients(&mut app, &clients), [4]);

    // Two entity bits: candidates are the union of both grant lists (c0 granted both, c1
    // only `wv2`); c1 is evaluated but rejected by the combined mask.
    let e_cross = app.world_mut().spawn((Replicated, Value(5))).id();
    hide(&mut app, &clients, e_cross, wv2, &[2, 3, 4, 5, 6, 7, 8]); // grants c0, c1
    hide(&mut app, &clients, e_cross, af, &[1, 2, 3, 4, 5, 6, 7, 8]); // grants c0
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 2);
    assert_eq!(update_recipients(&mut app, &clients), [0]);

    // An attached bit with an empty grant list yields no candidates.
    let e_empty = app.world_mut().spawn((Replicated, Value(6))).id();
    hide(
        &mut app,
        &clients,
        e_empty,
        wv,
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
    ); // grants nobody
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 0);
    assert_eq!(update_recipients(&mut app, &clients), []);

    // A components-scope bit is not an entity bit: candidacy stays all in-pass clients
    // and the hidden client still gets the spawn without `Value`.
    let e_comp = app.world_mut().spawn((Replicated, Value(7))).id();
    hide(&mut app, &clients, e_comp, sc, &[0]);
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 7);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 7);
    assert_eq!(update_recipients(&mut app, &clients), [0, 1, 2, 3, 4, 5, 6]);

    // Revoking a `WhileVisible` holder marks the pair `lost` + `changed`, so it is
    // evaluated by `iter_lost`, `drain_lost`, and `visibility.changed`; only the last
    // performs a mask lookup since `lost` entries carry their own filter mask. The
    // entity is despawned for that client.
    let c1 = clients[1];
    app.world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.revoke(e_while, wv, c1);
        })
        .unwrap();
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(update_recipients(&mut app, &clients), [1]);

    // Mutating afterwards reaches the sole remaining holder; the `changed` source
    // resolves the entity's allow-list entry once.
    app.world_mut().get_mut::<Value>(e_while).unwrap().0 += 1;
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 1);
    assert_eq!(
        app.world().resource::<ServerMessages>().iter_sent().count(),
        1
    );
}

#[test]
fn visibility_lost_despawn_and_removal() {
    let mut app = server_app();
    let (entity_bit, value_bit) =
        app.world_mut()
            .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    let entity_bit = filter_registry.register_scope::<Entity>(
                        world,
                        &mut registry,
                        ScopeLifetime::WhileVisible,
                    );
                    let value_bit = filter_registry.register_scope::<SingleComponent<Value>>(
                        world,
                        &mut registry,
                        ScopeLifetime::WhileVisible,
                    );
                    (entity_bit, value_bit)
                })
            });

    let e_entity = app.world_mut().spawn((Replicated, Value(0))).id();
    let e_comp = app.world_mut().spawn((Replicated, Value(0))).id();
    let mut visibility = ClientVisibility::default();
    visibility.set(e_entity, entity_bit, true);
    visibility.set(e_comp, value_bit, true);
    let client = app
        .world_mut()
        .spawn((ConnectedClient { max_size: 1200 }, visibility))
        .id();
    app.update();

    {
        let mut vis = app.world_mut().get_mut::<ClientVisibility>(client).unwrap();
        vis.set(e_entity, entity_bit, false);
        vis.set(e_comp, value_bit, false);
    }
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    // `collect_despawns` (`iter_lost`) evaluates both lost entries and looks up ticks for
    // `e_entity` only. `collect_removals` (`drain_lost`) evaluates both and looks up ticks
    // for `e_comp` only. `collect_changes` evaluates both from `visibility.changed`:
    // `e_entity` exits at the entity-level mask, `e_comp` merges its pending removal.
    assert_eq!(ops.scanned_entities, 2);
    assert_eq!(ops.pair_evaluations, 2 + 2 + 2);
    assert_eq!(ops.visibility_lookups, 2);
    assert_eq!(ops.client_ticks_lookups, 1 + 1 + 2);
}

#[test]
fn deferred_removal() {
    let mut app = server_app();
    let client = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().entity_mut(client).insert(Disabled);
    app.world_mut().entity_mut(entity).remove::<Value>();
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 1);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 1);

    // Re-enabling drains `deferred.removals` (`1` pair, `1` ticks lookup) and marks the
    // client for re-evaluation, which re-evaluates the entity (`1` more evaluated pair).
    app.world_mut().entity_mut(client).remove::<Disabled>();
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 1 + 1);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 1 + 1);
}

#[test]
fn unacked_mutation_stays_pending() {
    let mut app = server_app();
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);

    // The mutation was never acknowledged or merged into an update message, so the pair
    // stays in `ClientPending::entities` and is re-evaluated on every pass.
    for _ in 0..2 {
        app.update();
        let ops = *app.world().resource::<ReplicationOps>();
        assert_eq!(ops.pair_evaluations, 1);
        assert_eq!(ops.visibility_lookups, 1);
        assert_eq!(ops.client_ticks_lookups, 1);
    }
}

#[test]
fn ack_drops_pending_pair() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin {
                track_mutate_messages: true,
                ..ServerPlugin::new(PostUpdate)
            }),
        ))
        .replicate::<Value>()
        .finish();
    }
    server_app.connect_client(&mut client_app);
    let entity = server_app.world_mut().spawn((Replicated, Value(0))).id();
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    server_app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    // The ack only advances `entity_ticks.server_tick`; the pending pair is still
    // evaluated once and dropped when nothing needs to be sent.
    server_app.update();
    let ops = *server_app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);

    server_app.update();
    let ops = *server_app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
}

#[test]
fn update_merge_drops_pending_pair() {
    let mut app = server_app();
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);

    // An insertion merges the unacked mutation into the reliable update message and
    // advances the entity's tick, so the pending pair is evaluated once and dropped.
    app.world_mut()
        .entity_mut(entity)
        .insert(Points(Vec::new()));
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    // `pending` evaluates the pair, `changed`/`structural` enumerate it again for dedup;
    // the pair is deduplicated, but the source resolves the allow-list entry once first.
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 2);

    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
}

#[test]
fn visibility_toggle_keeps_pending_pair() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    let client = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    app.update();

    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().pair_evaluations, 1);

    // Hiding and re-showing in the same tick clears `lost` and leaves `changed` set.
    // `visibility.changed` evaluates the pair and re-pushes it to `pending.entities`,
    // while the previous pass's pending entry is deduplicated without dropping the new one.
    {
        let mut vis = app.world_mut().get_mut::<ClientVisibility>(client).unwrap();
        vis.set(entity, bit, false);
        vis.set(entity, bit, true);
    }
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 2);

    // Still unacknowledged, so the pair remains pending for the next pass.
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 1);
}

#[test]
fn visibility_loss_drops_pending_pair() {
    let mut app = server_app();
    let bit = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    let client = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    app.update();

    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().pair_evaluations, 1);

    // Losing `WhileVisible` releases the holding during despawn collection; the pending
    // entry is lazily dropped the next time it's visited.
    app.world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, bit, false);
    app.update();

    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
}

#[test]
fn despawn_drops_pending_pair() {
    let mut app = server_app();
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    assert_eq!(app.world().resource::<ReplicationOps>().pair_evaluations, 1);

    // The despawn releases the holder; the pending entry is lazily dropped because the
    // entity no longer resolves.
    app.world_mut().despawn(entity);
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 1);

    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 0);
}

#[test]
fn reevaluate_pair_is_not_reevaluated() {
    let mut app = server_app();
    let client = app
        .world_mut()
        .spawn(ConnectedClient { max_size: 1200 })
        .id();
    let entity = app.world_mut().spawn((Replicated, Value(0))).id();
    app.update();

    app.world_mut().entity_mut(client).insert(Disabled);
    app.update();

    // Re-enable and change the entity on the same tick: the re-evaluation evaluates the pair
    // once, and the `changed` source's enumeration is deduplicated (one more pair
    // evaluation and ticks lookup, plus the source's single allow-list resolution).
    app.world_mut().entity_mut(client).remove::<Disabled>();
    app.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 2);
    assert_eq!(ops.client_ticks_lookups, 2);
}

#[test]
fn new_client_scans_all_entities() {
    let mut app = server_app();
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    for _ in 0..2 {
        app.world_mut().spawn((Replicated, Value(0)));
    }
    app.update();

    // The new client re-evaluates every replicated entity; the existing client has no
    // candidate sources and is not evaluated.
    app.world_mut().spawn(ConnectedClient { max_size: 1200 });
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 2);
    assert_eq!(ops.client_ticks_lookups, 2);
}

#[test]
fn idle_acked_tick_evaluates_zero_pairs() {
    let (mut server, mut clients) = connect_clients(4);
    let entities: Vec<_> = (0..4)
        .map(|_| server.world_mut().spawn((Replicated, Value(0))).id())
        .collect();
    server.update();
    exchange_all(&mut server, &mut clients);

    for &entity in &entities {
        server.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    }
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        16
    );
    exchange_all(&mut server, &mut clients);

    // Acks arrive on this tick; each pending pair is evaluated once and dropped.
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        16
    );
    exchange_all(&mut server, &mut clients);

    // Once all clients have acked and nothing changed, the pass evaluates zero pairs.
    server.update();
    let ops = *server.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 4);
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(ops.visibility_lookups, 0);
    assert_eq!(ops.client_ticks_lookups, 0);
    assert_eq!(ops.snapshot_serializations, 0);
}

#[test]
fn unacked_client_does_not_affect_other_clients() {
    let (mut server, mut clients) = connect_clients(4);
    let entities: Vec<_> = (0..4)
        .map(|_| server.world_mut().spawn((Replicated, Value(0))).id())
        .collect();
    server.update();
    exchange_all(&mut server, &mut clients);

    for &entity in &entities[..2] {
        server.world_mut().get_mut::<Value>(entity).unwrap().0 = 1;
    }
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        8
    );

    // Client 0 stops exchanging messages (and thus stops acking).
    exchange_all(&mut server, &mut clients[1..]);

    // Acking clients clear their pending entries; client 0 keeps its 2 unacked pairs.
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        8
    );
    exchange_all(&mut server, &mut clients[1..]);

    // Idle tick: only client 0's 2 unacked pairs are evaluated; the other 3 clients do 0 work.
    server.update();
    let ops = *server.world().resource::<ReplicationOps>();
    assert_eq!(ops.pair_evaluations, 2);
    assert_eq!(ops.visibility_lookups, 2);
    assert_eq!(ops.client_ticks_lookups, 2);

    // Mutate a third entity while client 0 is still unacked: the 3 acking clients evaluate
    // only the newly changed entity (`1` each), while client 0 evaluates its 2 pending + 1 changed.
    server.world_mut().get_mut::<Value>(entities[2]).unwrap().0 = 1;
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        2 + 4
    );
    exchange_all(&mut server, &mut clients[1..]);

    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        3 + 3
    );
    exchange_all(&mut server, &mut clients[1..]);

    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        3
    );

    // Once client 0 resumes and acks, all pending work drains to zero.
    exchange_all(&mut server, &mut clients);
    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        3
    );

    server.update();
    assert_eq!(
        server.world().resource::<ReplicationOps>().pair_evaluations,
        0
    );
}

#[test]
fn sharded_planning_matches_one_shard() {
    // 16 clients in 4 shards of 4; every client sees every entity, so each holder list spans
    // all shards.
    let mut comparison = ShardComparison::new(16, 4);

    // Re-evaluation of every new client and `new` sources against every client.
    let (_, sent) = comparison.pass(|_| ());
    assert!(sent > 0);
    // Changed entities against their holders.
    let (_, sent) = comparison.pass(|scenario| scenario.change(25));
    assert!(sent > 0);
    // Unacknowledged mutations stay pending and are sent again.
    let (ops, sent) = comparison.pass(|_| ());
    assert!(ops.pair_evaluations > 0);
    assert!(sent > 0);
    // Visibility changes on clients in different shards.
    comparison.pass(|scenario| {
        let entity = scenario.entities[0];
        scenario.show(entity, &[1, 6, 11], false);
    });
    comparison.pass(|scenario| {
        let entity = scenario.entities[0];
        scenario.show(entity, &[6], true);
    });
    // A new entity granted to a few clients in different shards.
    comparison.pass(|scenario| {
        let entity = scenario.app.world_mut().spawn((Replicated, Value(0))).id();
        scenario.show(entity, &[0, 9, 15], true);
        scenario.entities.push(entity);
    });
    // A new client re-evaluates every entity.
    comparison.pass(|scenario| {
        let mut visibility = ClientVisibility::default();
        for &entity in &scenario.entities {
            visibility.set(entity, scenario.bit, true);
        }
        let client = scenario
            .app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, visibility))
            .id();
        scenario.clients.push(client);
    });
    comparison.pass(|scenario| {
        let entity = scenario.entities[3];
        scenario.app.world_mut().despawn(entity);
    });
}

#[test]
fn more_shards_than_clients() {
    let mut comparison = ShardComparison::new(5, 8);

    comparison.pass(|_| ());
    comparison.pass(|scenario| scenario.change(40));
}

#[test]
fn sharded_planning_without_clients() {
    let mut comparison = ShardComparison::new(0, 4);

    let (ops, sent) = comparison.pass(|scenario| {
        scenario.app.world_mut().spawn((Replicated, Value(0)));
    });
    assert_eq!(ops.pair_evaluations, 0);
    assert_eq!(sent, 0);
}

#[test]
fn shard_boundary_inside_holders() {
    // 8 clients in 2 shards of 4; every entity is held by all 8.
    let mut comparison = ShardComparison::new(8, 2);
    comparison.pass(|_| ());

    let (ops, _) = comparison.pass(|scenario| {
        let entity = scenario.entities[0];
        scenario.app.world_mut().get_mut::<Value>(entity).unwrap().0 += 1;
    });

    // Each shard routes its half of the holder list: all 8 holders evaluated once, and the
    // entity's allow-list entry counted once.
    assert_eq!(ops.pair_evaluations, 8);
    assert_eq!(ops.visibility_lookups, 1);
}

#[test]
fn sharded_holder_outside_pass() {
    // 6 clients; after removing `ClientVisibility` from clients 0, 1 and 4 they still hold
    // every entity but are outside the pass, which splits clients 2, 3 | 5 into 2 shards.
    // Client 0 sits below the first pass client, so only the first shard's missing lower
    // bound routes it.
    let mut comparison = ShardComparison::new(6, 2);
    comparison.pass(|_| ());

    let (ops, _) = comparison.pass(|scenario| {
        for client in [0, 1, 4] {
            scenario
                .app
                .world_mut()
                .entity_mut(scenario.clients[client])
                .remove::<ClientVisibility>();
        }
        let entity = scenario.entities[0];
        scenario.app.world_mut().get_mut::<Value>(entity).unwrap().0 += 1;
    });

    // Each shard skips the outside holders in its index range: holders 0 and 1 below the
    // first shard's lower bound, holder 4 inside it. A lower bound on the first shard would
    // drop 0 and 1 from the routed set and lower the skip count.
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.outside_pass_holders, 3);
    assert_eq!(ops.visibility_lookups, 1);
}

const FIXED_WINDOW_VISIBLE: usize = 8;

/// `n` clients and `n` replicated entities; each client sees a fixed `k = 8` entities.
struct FixedWindowScenario {
    app: App,
    entities: Vec<Entity>,
}

impl FixedWindowScenario {
    fn new(n: usize) -> Self {
        let mut app = server_app();
        let bit =
            app.world_mut()
                .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                    world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        )
                    })
                });

        let entities: Vec<_> = (0..n)
            .map(|_| app.world_mut().spawn((Replicated, Value(0))).id())
            .collect();
        for client_index in 0..n {
            let mut visibility = ClientVisibility::default();
            for (entity_index, &entity) in entities.iter().enumerate() {
                let visible = (entity_index + n - client_index) % n < FIXED_WINDOW_VISIBLE;
                visibility.set(entity, bit, visible);
            }
            app.world_mut()
                .spawn((ConnectedClient { max_size: 1200 }, visibility));
        }

        app.update();
        Self { app, entities }
    }

    fn change_ten_percent(&mut self) {
        let count = self.entities.len() / 10;
        for &entity in &self.entities[..count] {
            self.app.world_mut().get_mut::<Value>(entity).unwrap().0 += 1;
        }
    }

    fn send_pass(&mut self) -> ReplicationOps {
        self.app.update();
        *self.app.world().resource::<ReplicationOps>()
    }
}

fn connect_clients(count: usize) -> (App, Vec<App>) {
    let mut server = App::new();
    server
        .add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<Value>()
        .finish();

    let mut clients = Vec::with_capacity(count);
    for _ in 0..count {
        let mut client = App::new();
        client
            .add_plugins((
                MinimalPlugins,
                StatesPlugin,
                RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
            ))
            .replicate::<Value>()
            .finish();
        server.connect_client(&mut client);
        clients.push(client);
    }

    (server, clients)
}

fn exchange_all(server: &mut App, clients: &mut [App]) {
    for client in clients {
        server.exchange_with_client(client);
        client.update();
        server.exchange_with_client(client);
    }
}

/// `n` clients and `n` replicated entities; client `c` sees entities `c..c + VISIBLE` (wrapping).
struct Scenario {
    app: App,
    entities: Vec<Entity>,
    clients: Vec<Entity>,
    bit: FilterBit,
}

impl Scenario {
    fn new(n: usize) -> Self {
        let mut app = server_app();
        let bit =
            app.world_mut()
                .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                    world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        )
                    })
                });

        let entities: Vec<_> = (0..n)
            .map(|_| app.world_mut().spawn((Replicated, Value(0))).id())
            .collect();
        let clients = (0..n)
            .map(|client_index| {
                let mut visibility = ClientVisibility::default();
                for (entity_index, &entity) in entities.iter().enumerate() {
                    let visible = (entity_index + n - client_index) % n < VISIBLE;
                    visibility.set(entity, bit, visible);
                }
                app.world_mut()
                    .spawn((ConnectedClient { max_size: 1200 }, visibility))
                    .id()
            })
            .collect();

        Self {
            app,
            entities,
            clients,
            bit,
        }
    }

    /// Like [`Self::new`], with planning forced to `shards` shards.
    fn sharded(n: usize, shards: usize) -> Self {
        let mut scenario = Self::new(n);
        let shards = NonZeroUsize::new(shards).expect("shard count should be positive");
        scenario.app.insert_resource(PlanShards(shards));
        scenario
    }

    /// Sets the entity's visibility for each listed client.
    fn show(&mut self, entity: Entity, clients: &[usize], visible: bool) {
        for &client in clients {
            self.app
                .world_mut()
                .get_mut::<ClientVisibility>(self.clients[client])
                .unwrap()
                .set(entity, self.bit, visible);
        }
    }

    /// Mutates the first `percent`% of the entities.
    fn change(&mut self, percent: usize) {
        let count = self.entities.len() * percent / 100;
        for &entity in &self.entities[..count] {
            self.app.world_mut().get_mut::<Value>(entity).unwrap().0 += 1;
        }
    }

    /// Runs one update (one send pass) and returns its counts.
    fn send_pass(&mut self) -> ReplicationOps {
        self.app.update();
        *self.app.world().resource::<ReplicationOps>()
    }
}

/// The same [`Scenario`] planned with one shard and with more shards.
///
/// The crate's tests run a single-threaded [`ComputeTaskPool`](bevy::tasks::ComputeTaskPool),
/// so the shards run one after another on the test thread, but through the same slicing,
/// `scope` tasks, and count merging as on a multi-threaded pool.
struct ShardComparison {
    one: Scenario,
    many: Scenario,
}

impl ShardComparison {
    fn new(n: usize, shards: usize) -> Self {
        Self {
            one: Scenario::sharded(n, 1),
            many: Scenario::sharded(n, shards),
        }
    }

    /// Applies `step` to both scenarios, runs one send pass in each, and asserts both send the
    /// same `(client, channel, bytes)` messages and count the same operations, apart from
    /// [`ReplicationOps::plan_shards`]: one shard in the first app and, once the pass has at least
    /// two clients, more than one in the second.
    ///
    /// Returns the operation counts and the number of sent messages.
    fn pass(&mut self, step: impl Fn(&mut Scenario)) -> (ReplicationOps, usize) {
        step(&mut self.one);
        step(&mut self.many);
        // Messages name clients by `Entity`, so they are comparable only with equal ids.
        assert_eq!(
            world_entities(&mut self.one.app),
            world_entities(&mut self.many.app),
            "both apps should allocate the same entity ids",
        );

        let ops = self.one.send_pass();
        let mut many = self.many.send_pass();
        assert_eq!(ops.plan_shards, 1);
        if pass_clients(&mut self.many.app) >= 2 {
            assert!(
                many.plan_shards > 1,
                "the sharded app should plan in shards"
            );
        }
        many.plan_shards = ops.plan_shards;
        assert_eq!(many, ops);
        let sent = drain_sent(&mut self.one.app);
        assert_eq!(drain_sent(&mut self.many.app), sent);
        (ops, sent.len())
    }
}

/// Returns the number of clients in the send pass.
fn pass_clients(app: &mut App) -> usize {
    let world = app.world_mut();
    world
        .query_filtered::<(), (With<ConnectedClient>, With<ClientVisibility>)>()
        .iter(world)
        .count()
}

fn world_entities(app: &mut App) -> Vec<Entity> {
    let world = app.world_mut();
    let mut entities: Vec<_> = world.query::<Entity>().iter(world).collect();
    entities.sort_unstable();
    entities
}

fn drain_sent(app: &mut App) -> Vec<(Entity, usize, Vec<u8>)> {
    app.world_mut()
        .resource_mut::<ServerMessages>()
        .drain_sent()
        .map(|(client, channel, bytes)| (client, channel, bytes.to_vec()))
        .collect()
}

fn server_app() -> App {
    let mut app = App::new();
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
    .replicate_diff::<Points>()
    .finish();
    app.world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Running);
    app.update();
    app
}

#[derive(Component, Deserialize, Serialize)]
struct Value(u32);

/// Hides an entity from clients without [`Owner`].
#[derive(Component)]
#[component(immutable)]
struct OwnerOnly;

impl VisibilityFilter for OwnerOnly {
    type ClientComponent = Owner;
    type Scope = Entity;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct Owner;

#[derive(Component, Deserialize, Serialize)]
struct Points(Vec<u32>);

#[derive(Clone, Copy, Deserialize, Serialize)]
struct AddPoint(u32);

impl Diffable for Points {
    type Diff = AddPoint;
    const HISTORY_LEN: usize = 4;

    fn apply_diff(&mut self, diff: &Self::Diff) -> Result<()> {
        self.0.push(diff.0);
        Ok(())
    }
}
