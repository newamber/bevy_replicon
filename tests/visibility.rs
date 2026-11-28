use bevy::{prelude::*, state::app::StatesPlugin};
use bevy_replicon::{
    prelude::*,
    server::{
        server_tick::ServerTick,
        visibility::{
            client_visibility::ClientVisibility,
            filters_mask::{FilterBit, FiltersMask},
            grants::VisibilityGrants,
            registry::FilterRegistry,
        },
    },
    shared::replication::registry::ReplicationRegistry,
    test_app::{ServerTestAppExt, TestClientEntity},
};
use serde::{Deserialize, Serialize};
use test_log::test;

fn setup_apps() -> (App, App, FilterBit) {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .add_visibility_filter::<OwnerOnly>()
        .replicate::<Marker>()
        .finish();
    }

    let manual_bit =
        server_app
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

    server_app.connect_client(&mut client_app);
    (server_app, client_app, manual_bit)
}

fn sync(server_app: &mut App, client_app: &mut App) {
    server_app.update();
    server_app.exchange_with_client(client_app);
    client_app.update();
    server_app.exchange_with_client(client_app);
}

fn remote_count(client_app: &mut App) -> usize {
    client_app
        .world_mut()
        .query::<&Remote>()
        .iter(client_app.world())
        .len()
}

fn hidden(app: &App, client: Entity, entity: Entity) -> FiltersMask {
    app.world()
        .resource::<VisibilityGrants>()
        .hidden(entity, client)
}

#[test]
fn queued_writes_apply_at_send() {
    let (mut server_app, mut client_app, manual_bit) = setup_apps();
    let client = **client_app.world().resource::<TestClientEntity>();
    let entity = server_app.world_mut().spawn((Replicated, Marker)).id();
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 1);

    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, manual_bit, false);

    // Queued write has not run yet.
    assert!(hidden(&server_app, client, entity).is_empty());

    sync(&mut server_app, &mut client_app);
    assert!(hidden(&server_app, client, entity).contains(manual_bit));
    assert_eq!(remote_count(&mut client_app), 0);
}

#[test]
fn queued_writes_apply_in_order() {
    let (mut server_app, mut client_app, manual_bit) = setup_apps();
    let client = **client_app.world().resource::<TestClientEntity>();
    let entity = server_app.world_mut().spawn((Replicated, Marker)).id();
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 1);

    {
        let mut visibility = server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap();
        visibility.set(entity, manual_bit, false);
        visibility.set(entity, manual_bit, true);
    }
    sync(&mut server_app, &mut client_app);
    assert!(hidden(&server_app, client, entity).is_empty());
    assert_eq!(remote_count(&mut client_app), 1);

    {
        let mut visibility = server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap();
        visibility.set(entity, manual_bit, true);
        visibility.set(entity, manual_bit, false);
    }
    sync(&mut server_app, &mut client_app);
    assert!(hidden(&server_app, client, entity).contains(manual_bit));
    assert_eq!(remote_count(&mut client_app), 0);
}

#[test]
fn lightyear_style_filter_and_manual_bit_order() {
    let (mut server_app, mut client_app, manual_bit) = setup_apps();
    let client = **client_app.world().resource::<TestClientEntity>();
    server_app.world_mut().entity_mut(client).insert(Owner);

    let entity = server_app
        .world_mut()
        .spawn((Replicated, Marker, OwnerOnly))
        .id();
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 1);

    // Filter removal runs immediately in its observer, while manual `set(false)` (like lightyear's
    // `on_replicate_remove`) queues and still hides the entity in `ServerSystems::Send`.
    server_app
        .world_mut()
        .entity_mut(entity)
        .remove::<OwnerOnly>();
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, manual_bit, false);
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 0);

    // Re-inserting `OwnerOnly` without `Owner` on the client immediately blocks the filter bit,
    // so queuing `set(true)` on the manual bit does not reveal the entity until `Owner` returns.
    server_app.world_mut().entity_mut(client).remove::<Owner>();
    server_app.world_mut().entity_mut(entity).insert(OwnerOnly);
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, manual_bit, true);
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 0);

    server_app.world_mut().entity_mut(client).insert(Owner);
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 1);

    // Queued writes on the same bit apply after filter observers from the same send interval.
    let filter_bit = server_app
        .world()
        .resource::<FilterRegistry>()
        .get_bit::<OwnerOnly>()
        .unwrap();
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, filter_bit, false);
    server_app
        .world_mut()
        .entity_mut(entity)
        .remove::<OwnerOnly>();
    // Filter observer immediately saw the removal, before the queued write runs.
    assert!(hidden(&server_app, client, entity).is_empty());
    sync(&mut server_app, &mut client_app);
    assert!(hidden(&server_app, client, entity).contains(filter_bit));
    assert_eq!(remote_count(&mut client_app), 0);
}

#[test]
fn server_stop_clears_queued_writes() {
    let (mut server_app, _client_app, manual_bit) = setup_apps();
    let entity = server_app.world_mut().spawn((Replicated, Marker)).id();
    let detached_client = server_app
        .world_mut()
        .spawn(ClientVisibility::default())
        .id();

    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(detached_client)
        .unwrap()
        .set(entity, manual_bit, false);
    server_app
        .world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Stopped);
    server_app.update();

    server_app
        .world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Running);
    server_app.update();

    assert!(hidden(&server_app, detached_client, entity).is_empty());
}

#[test]
fn queued_writes_persist_across_no_send_frames_and_follow_later_filter_observers() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin {
                tick_schedule: None,
                ..Default::default()
            }),
        ))
        .add_visibility_filter::<OwnerOnly>()
        .replicate::<Marker>()
        .finish();
    }

    server_app.connect_client(&mut client_app);
    let client = **client_app.world().resource::<TestClientEntity>();
    server_app.world_mut().entity_mut(client).insert(Owner);

    let entity = server_app
        .world_mut()
        .spawn((Replicated, Marker, OwnerOnly))
        .id();
    server_app
        .world_mut()
        .resource_mut::<ServerTick>()
        .increment();
    sync(&mut server_app, &mut client_app);
    assert_eq!(remote_count(&mut client_app), 1);

    let filter_bit = server_app
        .world()
        .resource::<FilterRegistry>()
        .get_bit::<OwnerOnly>()
        .unwrap();
    server_app
        .world_mut()
        .get_mut::<ClientVisibility>(client)
        .unwrap()
        .set(entity, filter_bit, false);

    // No-send frame (`ServerTick` unchanged): queued write is not flushed yet.
    server_app.update();
    assert!(hidden(&server_app, client, entity).is_empty());

    // Later frame still before send: filter observer runs immediately, while the earlier queued
    // write stays pending until `ServerTick` changes.
    server_app
        .world_mut()
        .entity_mut(entity)
        .remove::<OwnerOnly>();
    server_app.update();
    assert!(hidden(&server_app, client, entity).is_empty());

    // Next send pass flushes the queued write after the intervening filter observer.
    server_app
        .world_mut()
        .resource_mut::<ServerTick>()
        .increment();
    sync(&mut server_app, &mut client_app);
    assert!(hidden(&server_app, client, entity).contains(filter_bit));
    assert_eq!(remote_count(&mut client_app), 0);
}

#[derive(Component, Deserialize, Serialize)]
struct Marker;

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
