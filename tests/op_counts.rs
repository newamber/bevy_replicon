//! Deterministic operation counts of the server send pass (`op_counters` feature).
//!
//! These tests pin the current cost shape of replication collection. Despawn cleanup visits only the clients holding the
//! entity and signature mappings are written when an entity is first sent to a client, so
//! neither costs pairs for entities a client doesn't hold. The other collection loops still
//! visit every connected client for every replicated entity they look at, so their
//! `(entity, client)` pair evaluations grow with `entities * clients` even when each client
//! sees only a fixed window of entities. A change that reduces these numbers
//! updates the expected values along with it.

use bevy::{ecs::entity_disabling::Disabled, prelude::*, state::app::StatesPlugin};
use bevy_replicon::{
    prelude::*,
    server::{
        ReplicationOps,
        visibility::{client_visibility::ClientVisibility, registry::FilterRegistry},
    },
    shared::replication::registry::ReplicationRegistry,
};
use serde::{Deserialize, Serialize};
use test_log::test;

/// Entities each client sees through the manual entity scope.
const VISIBLE: usize = 40;

#[test]
fn all_visible_spawn() {
    // n = 16 < VISIBLE, so every client sees every entity and every entity is new for it.
    let mut scenario = Scenario::new(16);
    let ops = scenario.send_pass();

    // Per entity: the change pre-check stops at the first client (1 pair), then the
    // insertion pre-scan, the component loop and the tick loop each visit all 16 clients.
    assert_eq!(ops.scanned_entities, 16);
    assert_eq!(ops.pair_evaluations, 16 * (1 + 3 * 16));
    assert_eq!(ops.visibility_lookups, 16 * (1 + 2 * 16));
    assert_eq!(ops.client_ticks_lookups, 16 * (1 + 3 * 16));
    // One snapshot per entity, shared by all clients through the cache.
    assert_eq!(ops.snapshot_serializations, 16);
    assert_eq!(ops.diff_serializations, 0);
    assert_eq!(ops.is_visible_calls, 0);
}

#[test]
fn all_visible_changes() {
    let mut scenario = Scenario::new(16);
    scenario.send_pass();
    scenario.change(25);
    let ops = scenario.send_pass();

    // The change pre-check alone visits every client for each of the 12 unchanged
    // entities: pair evaluations are N^2 even for entities nobody needs.
    let unchanged = 12 * 16;
    // Each of the 4 changed entities costs like a spawn.
    let changed = 4 * (1 + 3 * 16);
    assert_eq!(ops.scanned_entities, 16);
    assert_eq!(ops.pair_evaluations, unchanged + changed);
    assert_eq!(ops.visibility_lookups, 12 * 16 + 4 * (1 + 2 * 16));
    assert_eq!(ops.client_ticks_lookups, unchanged + changed);
    assert_eq!(ops.snapshot_serializations, 4);
    assert_eq!(ops.diff_serializations, 0);
}

#[test]
fn windowed_changes_stay_quadratic() {
    // Each of the 64 clients sees 40 entities, yet every loop still visits all 64 clients.
    let mut scenario = Scenario::new(64);
    scenario.send_pass();
    scenario.change(25);
    let ops = scenario.send_pass();

    // 48 unchanged entities: the pre-check visits all 64 clients and reads the ticks of
    // the 40 that see the entity.
    // 16 changed entities: 1 pre-check pair, then 3 loops over all 64 clients; ticks are
    // read for all 64 in the insertion pre-scan and for the 40 seeing clients in the
    // component and tick loops.
    assert_eq!(ops.scanned_entities, 64);
    assert_eq!(ops.pair_evaluations, 48 * 64 + 16 * (1 + 3 * 64));
    assert_eq!(ops.visibility_lookups, 48 * 64 + 16 * (1 + 2 * 64));
    assert_eq!(
        ops.client_ticks_lookups,
        48 * VISIBLE as u64 + 16 * (1 + 64 + 2 * VISIBLE as u64)
    );
    assert_eq!(ops.snapshot_serializations, 16);
    assert_eq!(ops.diff_serializations, 0);
}

#[test]
fn unchanged_pass_skips_archetypes() {
    let mut scenario = Scenario::new(64);
    scenario.send_pass();
    let ops = scenario.send_pass();

    // The archetype change check skips the whole archetype before any entity is scanned.
    assert_eq!(ops.scanned_entities, 0);
    assert_eq!(ops.pair_evaluations, 0);
}

#[test]
fn diffs_serialize_per_client() {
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

    // Snapshots are cached across clients, diffs are serialized again for every client.
    assert_eq!(ops.snapshot_serializations, 0);
    assert_eq!(ops.diff_serializations, 3);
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

    // First pass: `collect_changes` replicates both empty entities to all 3 clients
    // (`1 + 3 + 3` each) and writes the mappings while sending them, without extra pairs.
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 2);
    assert_eq!(ops.pair_evaluations, 2 * (1 + 3 + 3));
    assert_eq!(ops.visibility_lookups, 2 * (1 + 3));
    assert_eq!(ops.client_ticks_lookups, 2 * (1 + 3 + 3));

    // Unchanged pass: `collect_changes` skips the archetype, and nothing else visits the
    // `Signature` entities.
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 0);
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
    // `collect_despawns` (despawn_buffer) and `collect_removals` (removal_buffer) each visit all
    // 3 clients (`3 + 3`). `component_removed` enters the new `(Replicated)` archetype
    // (`has_pending_replication = true`), so `collect_changes` scans it once (`1 + 3 + 3` pairs).
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 3 + 3 + (1 + 3 + 3));
    assert_eq!(ops.visibility_lookups, 3 + 3 + (1 + 3));
    assert_eq!(ops.client_ticks_lookups, 3 + 3 + (1 + 3 + 3));
    // Nobody hid `despawned`, so the deny entry cleanup over all clients doesn't run.
    assert_eq!(ops.deny_entry_cleanups, 0);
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
    // `collect_despawns` evaluates only the 3 holders.
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 3);
    assert_eq!(ops.client_ticks_lookups, 3);
    // The 97 clients that hide the entity still have deny entries, so the cleanup visits all
    // 100 clients.
    assert_eq!(ops.deny_entry_cleanups, 100);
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
    // `ClientVisibility`, releases ticks on all 3, and skips the 52 clients without
    // `ClientVisibility` during deny cleanup.
    assert_eq!(ops.pair_evaluations, 3);
    assert_eq!(ops.visibility_lookups, 1);
    assert_eq!(ops.client_ticks_lookups, 3);
    assert_eq!(ops.deny_entry_cleanups, 48);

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
    assert_eq!(ops.deny_entry_cleanups, 0);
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
    // `collect_despawns` (`iter_lost`) checks both lost entries and looks up ticks for `e_entity`.
    // `collect_removals` (`drain_lost`) checks both lost entries and looks up ticks for `e_comp`.
    // `collect_changes` re-scans the dirty archetype: `e_entity` stops in `needs_replication`,
    // while `e_comp` enters the three per-client loops because its mask only hides a component.
    assert_eq!(ops.scanned_entities, 2);
    assert_eq!(ops.pair_evaluations, 2 + 2 + 1 + (1 + 3));
    assert_eq!(ops.visibility_lookups, 1 + 4);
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

    // Re-enabling the client drains `deferred.removals` (`1` pair, `1` ticks lookup) and
    // triggers `collect_changes` on the newly created `(Replicated)` archetype (`1 + 1 + 1` pairs).
    app.world_mut().entity_mut(client).remove::<Disabled>();
    app.update();
    let ops = *app.world().resource::<ReplicationOps>();
    assert_eq!(ops.scanned_entities, 1);
    assert_eq!(ops.pair_evaluations, 1 + 3);
    assert_eq!(ops.visibility_lookups, 2);
    assert_eq!(ops.client_ticks_lookups, 1 + 3);
}

/// `n` clients and `n` replicated entities; client `c` sees entities `c..c + VISIBLE` (wrapping).
struct Scenario {
    app: App,
    entities: Vec<Entity>,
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
        for client_index in 0..n {
            let mut visibility = ClientVisibility::default();
            for (entity_index, &entity) in entities.iter().enumerate() {
                let visible = (entity_index + n - client_index) % n < VISIBLE;
                visibility.set(entity, bit, visible);
            }
            app.world_mut()
                .spawn((ConnectedClient { max_size: 1200 }, visibility));
        }

        Self { app, entities }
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
