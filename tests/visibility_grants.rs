use bevy::{
    ecs::{entity_disabling::Disabled, system::RunSystemOnce},
    prelude::*,
    state::app::StatesPlugin,
};
use bevy_replicon::{
    prelude::*,
    server::visibility::{
        client_visibility::ClientVisibility,
        filters_mask::FilterBit,
        grants::{VisibilityGrants, VisibilityWrite, VisibilityWriter},
        registry::FilterRegistry,
    },
    shared::replication::registry::ReplicationRegistry,
    test_app::{ServerTestAppExt, TestClientEntity},
};
use serde::{Deserialize, Serialize};
use test_log::test;

fn setup_apps(client_count: usize) -> (App, Vec<App>) {
    let mut server_app = App::new();
    configure_app(&mut server_app);

    let mut client_apps = Vec::with_capacity(client_count);
    for _ in 0..client_count {
        let mut client_app = App::new();
        configure_app(&mut client_app);
        server_app.connect_client(&mut client_app);
        client_apps.push(client_app);
    }

    (server_app, client_apps)
}

fn configure_app(app: &mut App) {
    app.add_plugins((
        MinimalPlugins,
        StatesPlugin,
        RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
    ))
    .add_visibility_filter::<WhileVisibleFilter>()
    .add_visibility_filter::<AfterFirstFilter>()
    .add_visibility_filter::<AlwaysPresentFilter>()
    .add_visibility_filter::<ComponentOwner>()
    .add_visibility_filter::<AfterFirstComponentOwner>()
    .replicate::<Value>()
    .replicate::<Secret>()
    .finish();
}

fn sync_all(server_app: &mut App, client_apps: &mut [App]) {
    server_app.update();
    for client_app in client_apps {
        server_app.exchange_with_client(client_app);
        client_app.update();
        server_app.exchange_with_client(client_app);
    }
}

fn remote_count(client_app: &mut App) -> usize {
    client_app
        .world_mut()
        .query::<&Remote>()
        .iter(client_app.world())
        .len()
}

fn remote_values(client_app: &mut App) -> Vec<u32> {
    let mut values: Vec<_> = client_app
        .world_mut()
        .query_filtered::<&Value, With<Remote>>()
        .iter(client_app.world())
        .map(|v| v.0)
        .collect();
    values.sort_unstable();
    values
}

fn register_entity_scope(server_app: &mut App, lifetime: ScopeLifetime) -> FilterBit {
    server_app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<Entity>(world, &mut registry, lifetime)
            })
        })
}

fn client_entity(client_app: &App) -> Entity {
    **client_app.world().resource::<TestClientEntity>()
}

#[test]
fn revoke_lifecycle_while_visible_and_after_first() {
    let (mut server_app, mut clients) = setup_apps(1);
    let client = client_entity(&clients[0]);
    server_app.world_mut().entity_mut(client).insert(Access);

    let e_while = server_app
        .world_mut()
        .spawn((Replicated, Value(1), WhileVisibleFilter))
        .id();
    let e_after = server_app
        .world_mut()
        .spawn((Replicated, Value(10), AfterFirstFilter))
        .id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 10]);

    // Revoking `Access` despawns `WhileVisible`, but retains `AfterFirstVisibility`.
    server_app.world_mut().entity_mut(client).remove::<Access>();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![10]);

    // Mutations while hidden are withheld for `AfterFirstVisibility`.
    server_app.world_mut().get_mut::<Value>(e_after).unwrap().0 = 20;
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![10]);

    // Re-granting delivers the latest state for `AfterFirstVisibility` and re-spawns `WhileVisible`.
    server_app.world_mut().get_mut::<Value>(e_while).unwrap().0 = 2;
    server_app.world_mut().entity_mut(client).insert(Access);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![2, 20]);
}

#[test]
fn component_scope_grants_only_owner_and_transfers_on_owner_change() {
    let (mut server_app, mut clients) = setup_apps(2);
    let c1 = client_entity(&clients[0]);
    let c2 = client_entity(&clients[1]);

    let entity = server_app
        .world_mut()
        .spawn((Replicated, Value(1), Secret(42), ComponentOwner(c1)))
        .id();
    sync_all(&mut server_app, &mut clients);

    assert_eq!(remote_count(&mut clients[0]), 1);
    assert_eq!(remote_count(&mut clients[1]), 1);
    assert_eq!(
        clients[0]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[0].world())
            .map(|s| s.0)
            .collect::<Vec<_>>(),
        vec![42]
    );
    assert_eq!(
        clients[1]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[1].world())
            .count(),
        0
    );

    // Changing owner removes `Secret` from `c1` and inserts it on `c2`.
    server_app
        .world_mut()
        .entity_mut(entity)
        .insert(ComponentOwner(c2));
    sync_all(&mut server_app, &mut clients);
    assert_eq!(
        clients[0]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[0].world())
            .count(),
        0
    );
    assert_eq!(
        clients[1]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[1].world())
            .map(|s| s.0)
            .collect::<Vec<_>>(),
        vec![42]
    );
}

#[test]
fn spawn_and_filter_insertion_permutations() {
    let (mut server_app, mut clients) = setup_apps(2);
    let c_granted = client_entity(&clients[0]);
    server_app.world_mut().entity_mut(c_granted).insert(Access);

    // Clients already connected, entity spawns with `(Replicated, Filter)`.
    server_app
        .world_mut()
        .spawn((Replicated, Value(1), WhileVisibleFilter));
    // Filter exists on entity before `Replicated` is inserted.
    let deferred = server_app
        .world_mut()
        .spawn((Value(2), WhileVisibleFilter))
        .id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1]);
    assert!(remote_values(&mut clients[1]).is_empty());

    server_app
        .world_mut()
        .entity_mut(deferred)
        .insert(Replicated);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2]);
    assert!(remote_values(&mut clients[1]).is_empty());
}

#[test]
fn mixed_lifetimes_take_shortest() {
    let (mut server_app, mut clients) = setup_apps(1);

    // `WhileVisible + AlwaysPresent` both hiding: shortest lifetime is `WhileVisible`, so no spawn.
    let e_both = server_app
        .world_mut()
        .spawn((
            Replicated,
            Value(1),
            WhileVisibleFilter,
            AlwaysPresentFilter,
        ))
        .id();
    // Only `AlwaysPresent` hiding: spawns with initial value, but subsequent mutations are withheld.
    let e_always = server_app
        .world_mut()
        .spawn((Replicated, Value(10), AlwaysPresentFilter))
        .id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![10]);

    server_app.world_mut().get_mut::<Value>(e_always).unwrap().0 = 20;
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![10]);
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .attached(e_both)
            .iter()
            .count()
            == 2
    );
}

#[test]
fn empty_initial_grant_list_spawns_for_no_clients() {
    let (mut server_app, mut clients) = setup_apps(2);
    let bit = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);

    let entity = server_app.world_mut().spawn((Replicated, Value(1))).id();
    server_app
        .world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.attach(entity, bit);
        })
        .unwrap();
    sync_all(&mut server_app, &mut clients);

    assert_eq!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted_len(),
        0
    );
    assert_eq!(remote_count(&mut clients[0]), 0);
    assert_eq!(remote_count(&mut clients[1]), 0);
}

#[test]
fn same_tick_hide_and_reveal_cancels_lost() {
    let (mut server_app, mut clients) = setup_apps(1);
    let client = client_entity(&clients[0]);
    let bit = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);

    let e_single = server_app.world_mut().spawn((Replicated, Value(1))).id();
    let e_detach = server_app.world_mut().spawn((Replicated, Value(2))).id();
    let e_batch = server_app.world_mut().spawn((Replicated, Value(3))).id();
    let e_queue = server_app.world_mut().spawn((Replicated, Value(4))).id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2, 3, 4]);

    server_app
        .world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.revoke(e_single, bit, client);
            writer.grant(e_single, bit, client);

            writer.revoke(e_detach, bit, client);
            writer.detach(e_detach, bit);

            writer.write_many([
                VisibilityWrite {
                    entity: e_batch,
                    client,
                    bit,
                    visible: false,
                },
                VisibilityWrite {
                    entity: e_batch,
                    client,
                    bit,
                    visible: true,
                },
            ]);
        })
        .unwrap();
    {
        let mut vis = server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap();
        vis.set(e_queue, bit, false);
        vis.set(e_queue, bit, true);
    }

    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2, 3, 4]);
}

#[test]
fn revoke_and_despawn_same_tick_sends_single_despawn() {
    let (mut server_app, mut clients) = setup_apps(1);
    let client = client_entity(&clients[0]);
    server_app.world_mut().entity_mut(client).insert(Access);

    let entity = server_app
        .world_mut()
        .spawn((Replicated, Value(1), WhileVisibleFilter))
        .id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_count(&mut clients[0]), 1);

    server_app.world_mut().entity_mut(client).remove::<Access>();
    server_app.world_mut().despawn(entity);
    server_app.update();
    assert_eq!(
        server_app
            .world()
            .resource::<ServerMessages>()
            .iter_sent()
            .count(),
        1
    );

    server_app.exchange_with_client(&mut clients[0]);
    clients[0].update();
    assert_eq!(remote_count(&mut clients[0]), 0);
}

#[test]
fn repeated_revoke_on_retained_holder_sends_no_duplicate_wire_messages() {
    let (mut server_app, mut clients) = setup_apps(1);
    let client = client_entity(&clients[0]);
    let bit_entity = register_entity_scope(&mut server_app, ScopeLifetime::AfterFirstVisibility);

    let e_entity = server_app.world_mut().spawn((Replicated, Value(1))).id();
    let e_after_comp = server_app
        .world_mut()
        .spawn((Replicated, Secret(10), AfterFirstComponentOwner(client)))
        .id();
    let e_while_comp = server_app
        .world_mut()
        .spawn((Replicated, Secret(20), ComponentOwner(client)))
        .id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_count(&mut clients[0]), 3);
    assert_eq!(
        clients[0]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[0].world())
            .count(),
        2
    );

    // First revoke: `e_entity` and `e_after_comp`'s `Secret` stay present (`AfterFirstVisibility`),
    // while `e_while_comp`'s `Secret` (`WhileVisible`) is removed from the client.
    server_app
        .world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.revoke(e_entity, bit_entity, client);
        })
        .unwrap();
    server_app
        .world_mut()
        .entity_mut(e_after_comp)
        .insert(AfterFirstComponentOwner(Entity::PLACEHOLDER));
    server_app
        .world_mut()
        .entity_mut(e_while_comp)
        .insert(ComponentOwner(Entity::PLACEHOLDER));
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_count(&mut clients[0]), 3);
    assert_eq!(
        clients[0]
            .world_mut()
            .query::<&Secret>()
            .iter(clients[0].world())
            .map(|s| s.0)
            .collect::<Vec<_>>(),
        vec![10]
    );

    // Second revoke of all three already-hidden scopes produces zero wire messages.
    let after_comp_bit = server_app
        .world()
        .resource::<FilterRegistry>()
        .get_bit::<AfterFirstComponentOwner>()
        .unwrap();
    let while_comp_bit = server_app
        .world()
        .resource::<FilterRegistry>()
        .get_bit::<ComponentOwner>()
        .unwrap();
    server_app
        .world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.revoke(e_entity, bit_entity, client);
            writer.revoke(e_after_comp, after_comp_bit, client);
            writer.revoke(e_while_comp, while_comp_bit, client);
        })
        .unwrap();
    server_app.update();
    assert_eq!(
        server_app
            .world()
            .resource::<ServerMessages>()
            .iter_sent()
            .count(),
        0
    );
    server_app.exchange_with_client(&mut clients[0]);
    clients[0].update();
    assert_eq!(remote_count(&mut clients[0]), 3);
}

#[test]
fn compat_queue_remove_filter_all_true_clear_and_after_first_same_tick_despawn() {
    let (mut server_app, mut clients) = setup_apps(1);
    let client = client_entity(&clients[0]);
    let manual_while = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);
    let manual_after = register_entity_scope(&mut server_app, ScopeLifetime::AfterFirstVisibility);
    server_app.world_mut().entity_mut(client).insert(Access);

    let e_lightyear = server_app
        .world_mut()
        .spawn((Replicated, Value(1), WhileVisibleFilter))
        .id();
    let e_clear = server_app.world_mut().spawn((Replicated, Value(2))).id();
    let e_after_hide = server_app.world_mut().spawn((Replicated, Value(3))).id();
    let e_after_reveal = server_app.world_mut().spawn((Replicated, Value(4))).id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2, 3, 4]);

    // Lightyear style: removing a filter and queueing `set(false)` hides in `ServerSystems::Send`.
    server_app
        .world_mut()
        .entity_mut(e_lightyear)
        .remove::<WhileVisibleFilter>();
    {
        let mut vis = server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap();
        vis.set(e_lightyear, manual_while, false);
        // Hide `e_after_reveal` first so we can test same-tick `set(true)` + despawn below.
        vis.set(e_after_reveal, manual_after, false);
    }
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![2, 3, 4]);

    // All-`true` `clear_retained_visibility_on_despawn` style takes effect before despawn and keeps
    // zero storage for unattached bits.
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(e_clear, manual_after, true);
    server_app.world_mut().despawn(e_clear);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![3, 4]);
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .attached(e_clear)
            .is_empty()
    );

    // Same tick: `set(false)` then despawn on `AfterFirstVisibility` sends NO despawn.
    // Same tick: `set(true)` then despawn on hidden `AfterFirstVisibility` DOES send despawn.
    {
        let mut vis = server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap();
        vis.set(e_after_hide, manual_after, false);
        vis.set(e_after_reveal, manual_after, true);
    }
    server_app.world_mut().despawn(e_after_hide);
    server_app.world_mut().despawn(e_after_reveal);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![3]);
}

#[test]
fn lifecycle_disconnect_replace_reinsert_and_detach() {
    let (mut server_app, mut clients) = setup_apps(2);
    let c1 = client_entity(&clients[0]);
    let c2 = client_entity(&clients[1]);
    let manual_bit = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);

    server_app.world_mut().entity_mut(c1).insert(Access);
    server_app.world_mut().entity_mut(c2).insert(Access);

    let e_filter = server_app
        .world_mut()
        .spawn((Replicated, Value(1), WhileVisibleFilter))
        .id();
    let e_manual = server_app.world_mut().spawn((Replicated, Value(2))).id();
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2]);
    assert_eq!(remote_values(&mut clients[1]), vec![1, 2]);

    // Attach `manual_bit` hiding from `c2` while granting `c1`.
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(c2)
        .unwrap()
        .set(e_manual, manual_bit, false);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[1]), vec![1]);

    // Removing and re-inserting `ClientVisibility` on `c1`:
    // - `on_discard` removes `c1` from `VisibilityGrants`.
    // - `c1` loses `Access` while outside -> re-insertion triggers `WhileVisibleFilter` despawn for `e_filter`.
    // - On the attached `manual_bit`, `c1` becomes default-hidden without receiving a despawn for held `e_manual`.
    server_app.world_mut().entity_mut(c1).remove::<Access>();
    server_app
        .world_mut()
        .entity_mut(c1)
        .remove::<ClientVisibility>();
    server_app.update();
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted(e_manual)
            .next()
            .is_none()
    );

    server_app
        .world_mut()
        .entity_mut(c1)
        .insert(ClientVisibility::default());
    sync_all(&mut server_app, &mut clients);
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .hidden(e_manual, c1)
            .contains(manual_bit)
    );
    assert_eq!(remote_values(&mut clients[0]), vec![2]);

    // Re-grant `c1` on both entities while `c2` has no `Access` (so `e_filter` stays attached
    // instead of auto-detaching when all clients are granted) before replacing `ClientVisibility`.
    server_app.world_mut().entity_mut(c2).remove::<Access>();
    server_app.world_mut().entity_mut(c1).insert(Access);
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(c1)
        .unwrap()
        .set(e_manual, manual_bit, true);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_values(&mut clients[0]), vec![1, 2]);
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted(e_filter)
            .any(|(c, _)| c == c1)
    );
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted(e_manual)
            .any(|(c, _)| c == c1)
    );

    // Removing `Access` revokes `c1`'s `e_filter` grant (despawning `e_filter` on `c1`), while
    // replacing `ClientVisibility` in-place clears `c1`'s `e_manual` grant via `on_discard`
    // (`c2` is despawned so only `c1` remains).
    server_app.world_mut().entity_mut(c1).remove::<Access>();
    server_app
        .world_mut()
        .entity_mut(c1)
        .insert(ClientVisibility::default());
    server_app.world_mut().despawn(c2);
    sync_all(&mut server_app, &mut clients[..1]);
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted(e_filter)
            .next()
            .is_none()
    );
    assert!(
        server_app
            .world()
            .resource::<VisibilityGrants>()
            .granted(e_manual)
            .next()
            .is_none()
    );
    assert_eq!(remote_values(&mut clients[0]), vec![2]);

    // Removing filter restores visible-to-all (`grants` empty for `e_filter`).
    server_app
        .world_mut()
        .entity_mut(e_filter)
        .remove::<WhileVisibleFilter>();
    // Granting all current clients (`c1`) via compat queue auto-detaches `manual_bit`, so a
    // late-joining client sees both entities by default.
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(c1)
        .unwrap()
        .set(e_manual, manual_bit, true);
    sync_all(&mut server_app, &mut clients[..1]);
    assert!(server_app.world().resource::<VisibilityGrants>().is_empty());

    let mut late_client = App::new();
    configure_app(&mut late_client);
    server_app.connect_client(&mut late_client);
    sync_all(&mut server_app, core::slice::from_mut(&mut late_client));
    assert_eq!(remote_values(&mut late_client), vec![1, 2]);
}

#[test]
fn priority_map_cleaned_on_despawn_for_unheld_revoked_and_held_clients() {
    let (mut server_app, mut clients) = setup_apps(2);
    let c_held = client_entity(&clients[0]);
    let c_unheld = client_entity(&clients[1]);
    let bit = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);

    let entity = server_app.world_mut().spawn((Replicated, Value(1))).id();
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(c_unheld)
        .unwrap()
        .set(entity, bit, false);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_count(&mut clients[0]), 1);
    assert_eq!(remote_count(&mut clients[1]), 0);

    for client in [c_held, c_unheld] {
        server_app
            .world_mut()
            .get_mut::<PriorityMap>(client)
            .unwrap()
            .insert(entity, 0.5);
    }

    server_app.world_mut().despawn(entity);
    server_app.update();

    for client in [c_held, c_unheld] {
        assert!(
            !server_app
                .world()
                .get::<PriorityMap>(client)
                .unwrap()
                .contains_key(&entity)
        );
    }
}

#[test]
fn server_stop_reset_clears_grants_and_restores_default_visibility() {
    let (mut server_app, mut clients) = setup_apps(1);
    let c1 = client_entity(&clients[0]);
    let bit = register_entity_scope(&mut server_app, ScopeLifetime::WhileVisible);

    let entity = server_app.world_mut().spawn((Replicated, Value(7))).id();
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(c1)
        .unwrap()
        .set(entity, bit, false);
    sync_all(&mut server_app, &mut clients);
    assert_eq!(remote_count(&mut clients[0]), 0);
    assert!(!server_app.world().resource::<VisibilityGrants>().is_empty());

    server_app
        .world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Stopped);
    server_app.update();
    assert!(server_app.world().resource::<VisibilityGrants>().is_empty());

    server_app
        .world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Running);
    server_app.update();

    let mut new_client = App::new();
    configure_app(&mut new_client);
    server_app.connect_client(&mut new_client);
    sync_all(&mut server_app, core::slice::from_mut(&mut new_client));
    assert_eq!(remote_values(&mut new_client), vec![7]);
}

/// Byte-level regression: planning `new` entities only for granted clients and
/// resolving each source entity's grant entry once must not change what any client
/// receives. The expected bytes were recorded before that change; the scenario covers
/// every `new`-source candidate rule via the compat `set` queue, the `changed` source,
/// `collect_despawns`, and `collect_removals`.
///
/// The scenario entities are spawned at [`WIRE_ENTITY_BASE`] because enabled features
/// allocate different numbers of startup entities (observers are entities), and entity
/// indices are part of the pinned bytes.
#[test]
fn wire_bytes_per_client_are_stable() {
    let mut app = wire_app();
    let wv = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
    let af = register_entity_scope(&mut app, ScopeLifetime::AfterFirstVisibility);
    let ap = register_entity_scope(&mut app, ScopeLifetime::AlwaysPresent);
    let wv2 = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
    let sc = app
        .world_mut()
        .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
            world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                filter_registry.register_scope::<SingleComponent<Secret>>(
                    world,
                    &mut registry,
                    ScopeLifetime::WhileVisible,
                )
            })
        });

    // `clients[6]` stays `Disabled`: a granted client outside the pass is still skipped.
    let clients: Vec<Entity> = (0..7)
        .map(|_| {
            app.world_mut()
                .spawn(ConnectedClient { max_size: 1200 })
                .id()
        })
        .collect();
    app.world_mut().entity_mut(clients[6]).insert(Disabled);

    while app.world_mut().spawn_empty().id().index_u32() + 1 < WIRE_ENTITY_BASE {}

    // One entity per `new`-source candidate rule. The compat queue materializes each
    // allow-list as "all current clients minus the hidden ones" at the send-pass start.
    let e_plain = app.world_mut().spawn((Replicated, Value(0))).id();
    let e_while = app.world_mut().spawn((Replicated, Value(1))).id();
    let e_after = app.world_mut().spawn((Replicated, Value(2))).id();
    let e_always = app.world_mut().spawn((Replicated, Value(3))).id();
    let e_cross = app.world_mut().spawn((Replicated, Value(4))).id();
    let e_secret = app
        .world_mut()
        .spawn((Replicated, Value(5), Secret(7)))
        .id();
    assert_eq!(e_plain.index_u32(), WIRE_ENTITY_BASE);

    let mut hide = |entity: Entity, bit: FilterBit, hidden: &[usize]| {
        for &i in hidden {
            app.world_mut()
                .get_mut::<ClientVisibility>(clients[i])
                .unwrap()
                .set(entity, bit, false);
        }
    };
    hide(e_while, wv, &[0, 2, 4, 5]); // grants c1, c3, c6
    hide(e_after, af, &[0, 1, 3, 4, 5, 6]); // grants c2
    hide(e_always, ap, &[0, 6]); // hides c0 only; `AlwaysPresent` keeps all candidates
    hide(e_cross, wv2, &[0, 2, 3, 5, 6]); // grants c1, c4
    hide(e_cross, af, &[0, 2, 3, 4, 5, 6]); // grants c1
    hide(e_secret, sc, &[0, 1, 2, 3, 4, 6]); // grants c5 on `Secret` only

    app.update();
    let mut wire = drain_wire(&mut app, &clients);

    // Pin the grant lists so every candidate rule is provably exercised.
    let grants = app.world().resource::<VisibilityGrants>();
    assert!(grants.hidden(e_while, clients[1]).is_empty());
    assert!(grants.hidden(e_while, clients[6]).is_empty());
    assert!(grants.hidden(e_while, clients[0]).contains(wv));
    assert!(grants.hidden(e_after, clients[2]).is_empty());
    assert!(grants.hidden(e_always, clients[0]).contains(ap));
    assert!(grants.hidden(e_cross, clients[1]).is_empty());
    assert!(grants.hidden(e_cross, clients[4]).contains(af));
    assert!(grants.hidden(e_secret, clients[5]).is_empty());
    assert!(grants.hidden(e_secret, clients[0]).contains(sc));

    // `changed` source on every `Value`; a revoke (despawn for c1) and a grant (spawn for
    // c4) through `VisibilityWriter`; a component removal through `collect_removals`.
    for entity in [e_plain, e_while, e_after, e_always, e_cross, e_secret] {
        app.world_mut().get_mut::<Value>(entity).unwrap().0 += 10;
    }
    let (c1, c4) = (clients[1], clients[4]);
    app.world_mut()
        .run_system_once(move |mut writer: VisibilityWriter| {
            writer.revoke(e_while, wv, c1);
            writer.grant(e_after, af, c4);
        })
        .unwrap();
    app.world_mut().entity_mut(e_secret).remove::<Secret>();
    app.update();
    wire.extend(drain_wire(&mut app, &clients));

    // `collect_despawns`: the `AlwaysPresent`-hidden c0 is released without a despawn.
    app.world_mut().despawn(e_plain);
    app.world_mut().despawn(e_always);
    app.update();
    wire.extend(drain_wire(&mut app, &clients));

    let expected: &[(usize, usize, &str)] = &[
        // Pass 1: `new` source. c0 gets e_plain + e_always + e_secret; c1/c3 also e_while;
        // c2 also e_after; c4 not e_cross (partial grant); c5 also `Secret` on e_secret.
        (0, 0, "1002c801020000ce01020003d201020005"),
        (
            1,
            0,
            "1002c801020000ca01020001ce01020003d001020004d201020005",
        ),
        (2, 0, "1002c801020000cc01020002ce01020003d201020005"),
        (3, 0, "1002c801020000ca01020001ce01020003d201020005"),
        (4, 0, "1002c801020000ce01020003d201020005"),
        (5, 0, "1002c801020000ce01020003d2010400050107"),
        // Pass 2: `changed` mutations (channel 1), e_while despawn for c1, e_after spawn
        // for c4, `Secret` removal merged into c5's update.
        (0, 1, "0400000203c80102000ad20102000f"),
        (1, 0, "0403ca01"),
        (1, 1, "0400000303c80102000ace0102000dd00102000ed20102000f"),
        (2, 1, "0400000203c80102000acc0102000cce0102000dd20102000f"),
        (3, 1, "0400000203c80102000aca0102000bce0102000dd20102000f"),
        (4, 0, "1003cc0102000c"),
        (4, 1, "0400000303c80102000ace0102000dd20102000f"),
        (5, 0, "180301d2010101d20102000f"),
        (5, 1, "0400000303c80102000ace0102000d"),
        // Pass 3: despawns of e_plain (all) and e_always (granted only, not c0).
        (0, 0, "0404c801"),
        (0, 1, "0401000404d20102000f"),
        (1, 0, "0404c801ce01"),
        (1, 1, "0401000404d00102000ed20102000f"),
        (2, 0, "0404c801ce01"),
        (2, 1, "0401000404cc0102000cd20102000f"),
        (3, 0, "0404c801ce01"),
        (3, 1, "0401000404ca0102000bd20102000f"),
        (4, 0, "0404c801ce01"),
        (4, 1, "0401000404d20102000f"),
        (5, 0, "0404c801ce01"),
    ];
    assert_eq!(
        wire,
        expected
            .iter()
            .map(|&(client, channel, hex)| (client, channel, hex.to_string()))
            .collect::<Vec<_>>()
    );
}

/// First scenario entity index in [`wire_bytes_per_client_are_stable`], above every
/// startup allocation under any feature set.
const WIRE_ENTITY_BASE: u32 = 100;

/// Server-only app for [`wire_bytes_per_client_are_stable`]: authorized clients are spawned
/// directly as `ConnectedClient` entities so `ServerMessages` can be drained per pass.
fn wire_app() -> App {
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
    .replicate::<Secret>()
    .finish();
    app.world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Running);
    app.update();
    app
}

/// Collects sent messages as `(client ordinal, channel, hex)` in send order.
fn drain_wire(app: &mut App, clients: &[Entity]) -> Vec<(usize, usize, String)> {
    app.world_mut()
        .resource_mut::<ServerMessages>()
        .drain_sent()
        .map(|(client, channel, bytes)| {
            (
                clients.iter().position(|&c| c == client).unwrap(),
                channel,
                bytes.iter().map(|b| format!("{b:02x}")).collect(),
            )
        })
        .collect()
}

#[derive(Component, Deserialize, Serialize)]
struct Value(u32);

#[derive(Component, Deserialize, Serialize)]
struct Secret(u32);

#[derive(Component)]
#[component(immutable)]
struct Access;

#[derive(Component)]
#[component(immutable)]
struct WhileVisibleFilter;

impl VisibilityFilter for WhileVisibleFilter {
    type ClientComponent = Access;
    type Scope = Entity;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct AfterFirstFilter;

impl VisibilityFilter for AfterFirstFilter {
    type ClientComponent = Access;
    type Scope = Entity;
    const LIFETIME: ScopeLifetime = ScopeLifetime::AfterFirstVisibility;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct AlwaysPresentFilter;

impl VisibilityFilter for AlwaysPresentFilter {
    type ClientComponent = Access;
    type Scope = Entity;
    const LIFETIME: ScopeLifetime = ScopeLifetime::AlwaysPresent;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct ComponentOwner(Entity);

impl VisibilityFilter for ComponentOwner {
    type ClientComponent = AuthorizedClient;
    type Scope = SingleComponent<Secret>;

    fn is_visible(&self, client: Entity, _component: Option<&Self::ClientComponent>) -> bool {
        self.0 == client
    }
}

#[derive(Component)]
#[component(immutable)]
struct AfterFirstComponentOwner(Entity);

impl VisibilityFilter for AfterFirstComponentOwner {
    type ClientComponent = AuthorizedClient;
    type Scope = SingleComponent<Secret>;
    const LIFETIME: ScopeLifetime = ScopeLifetime::AfterFirstVisibility;

    fn is_visible(&self, client: Entity, _component: Option<&Self::ClientComponent>) -> bool {
        self.0 == client
    }
}
