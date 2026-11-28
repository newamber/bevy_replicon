use bevy::{ecs::entity_disabling::Disabled, prelude::*, state::app::StatesPlugin};
use bevy_replicon::{
    prelude::*, server::server_tick::ServerTick, shared::server_entity_map::ServerEntityMap,
    test_app::ServerTestAppExt,
};
use serde::{Deserialize, Serialize};
use test_log::test;

#[test]
fn high_entity_index_replicates_mutations() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    // Warm up one pass so `TickChanges::last_tick` is initialized and mutations take the scan path.
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    // Previously `TickChanges::views` was indexed by `Entity::index`, allocating ~1M slots (~80 MB) here.
    let high_entity = server_app
        .world_mut()
        .entity_allocator()
        .alloc_many(1_000_000)
        .last()
        .unwrap();
    server_app
        .world_mut()
        .spawn_at(high_entity, (Replicated, A(1)))
        .unwrap();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let client_entity = *client_app
        .world()
        .resource::<ServerEntityMap>()
        .to_client()
        .get(&high_entity)
        .unwrap();
    assert_eq!(client_app.world().get::<A>(client_entity).unwrap().0, 1);

    server_app.world_mut().get_mut::<A>(high_entity).unwrap().0 = 2;
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert_eq!(client_app.world().get::<A>(client_entity).unwrap().0, 2);
}

#[test]
fn server_restart_clears_ticks_tracked() {
    let mut server_app = App::new();
    let mut first_client = App::new();
    let mut second_client = App::new();
    for app in [&mut server_app, &mut first_client, &mut second_client] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .replicate::<B>()
        .finish();
    }

    server_app.connect_client(&mut first_client);

    let entity = server_app.world_mut().spawn((Replicated, A(1), B(1))).id();
    for _ in 0..4 {
        server_app.update();
        server_app.exchange_with_client(&mut first_client);
        first_client.update();
        server_app.exchange_with_client(&mut first_client);
    }

    // Mutate `A` so `TicksTracked` records a `ServerTick` higher than the first post-restart tick.
    server_app.world_mut().get_mut::<A>(entity).unwrap().0 = 2;
    server_app.update();
    server_app.exchange_with_client(&mut first_client);
    first_client.update();
    server_app.exchange_with_client(&mut first_client);

    server_app
        .world_mut()
        .resource_mut::<NextState<ServerState>>()
        .set(ServerState::Stopped);
    server_app.update();
    assert_eq!(server_app.world().resource::<ServerTick>().get(), 0);

    server_app.connect_client(&mut second_client);
    server_app.update();
    server_app.exchange_with_client(&mut second_client);
    second_client.update();
    server_app.exchange_with_client(&mut second_client);

    let client_entity = *second_client
        .world()
        .resource::<ServerEntityMap>()
        .to_client()
        .get(&entity)
        .unwrap();
    assert_eq!(second_client.world().get::<A>(client_entity).unwrap().0, 2);
    assert_eq!(second_client.world().get::<B>(client_entity).unwrap().0, 1);

    let a_tick_before = second_client
        .world()
        .entity(client_entity)
        .get_ref::<A>()
        .unwrap()
        .last_changed();

    // Mutate only `B`; `A` must not be spuriously resent from a stale pre-restart `TicksTracked` tick.
    server_app.world_mut().get_mut::<B>(entity).unwrap().0 = 2;
    server_app.update();
    server_app.exchange_with_client(&mut second_client);
    second_client.update();

    assert_eq!(second_client.world().get::<B>(client_entity).unwrap().0, 2);
    assert_eq!(
        second_client
            .world()
            .entity(client_entity)
            .get_ref::<A>()
            .unwrap()
            .last_changed(),
        a_tick_before
    );
}

#[test]
fn disabled_replicated_entity_tracks_changes_without_panic() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .finish();
    }

    server_app.connect_client(&mut client_app);
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let entity = server_app
        .world_mut()
        .spawn((Replicated, A(1), Disabled))
        .id();
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    server_app.world_mut().get_mut::<A>(entity).unwrap().0 = 2;
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    server_app
        .world_mut()
        .entity_mut(entity)
        .remove::<Disabled>();
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let client_entity = *client_app
        .world()
        .resource::<ServerEntityMap>()
        .to_client()
        .get(&entity)
        .unwrap();
    assert_eq!(client_app.world().get::<A>(client_entity).unwrap().0, 2);

    server_app.world_mut().get_mut::<A>(entity).unwrap().0 = 3;
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert_eq!(client_app.world().get::<A>(client_entity).unwrap().0, 3);
}

#[derive(Component, Deserialize, Serialize)]
struct A(u32);

#[derive(Component, Deserialize, Serialize)]
struct B(u32);
