use bevy::{ecs::entity_disabling::Disabled, prelude::*, state::app::StatesPlugin};
use bevy_replicon::{
    client::confirm_history::ConfirmHistory,
    prelude::*,
    server::visibility::client_visibility::ClientVisibility,
    shared::server_entity_map::ServerEntityMap,
    test_app::{ServerTestAppExt, TestClientEntity},
};
use serde::{Deserialize, Serialize};
use test_log::test;

#[test]
fn empty() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .finish();
    }

    server_app.connect_client(&mut client_app);

    let server_entity = server_app.world_mut().spawn(Replicated).id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let client_entity = client_app
        .world_mut()
        .query_filtered::<Entity, With<Remote>>()
        .single(client_app.world())
        .unwrap();

    let entity_map = client_app.world().resource::<ServerEntityMap>();
    assert_eq!(
        entity_map.to_client().get(&server_entity),
        Some(&client_entity),
        "server entity should be mapped to a replicated entity on client"
    );
    assert_eq!(
        entity_map.to_server().get(&client_entity),
        Some(&server_entity),
        "replicated entity on client should be mapped to a server entity"
    );
}

#[test]
fn component() {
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

    server_app.world_mut().spawn((Replicated, A));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut components = client_app.world_mut().query::<(&Remote, &A)>();
    assert_eq!(components.iter(client_app.world()).len(), 1);
}

#[test]
fn multiple_components() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .replicate::<B>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    let before_archetypes = client_app.world().archetypes().len();

    server_app.world_mut().spawn((Replicated, A, B));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut components = client_app.world_mut().query::<(&Remote, &A, &B)>();
    assert_eq!(components.iter(client_app.world()).len(), 1);
    assert_eq!(
        client_app.world().archetypes().len() - before_archetypes,
        1,
        "should cause only a single archetype move"
    );
}

#[test]
fn old_component() {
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

    // Spawn an entity with replicated component, but without a marker.
    let server_entity = server_app.world_mut().spawn(A).id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(remote.iter(client_app.world()).len(), 0);

    // Enable replication for previously spawned entity
    server_app
        .world_mut()
        .entity_mut(server_entity)
        .insert(Replicated);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut components = client_app.world_mut().query::<(&Remote, &A)>();
    assert_eq!(components.iter(client_app.world()).len(), 1);
}

#[test]
fn related() {
    let mut server_app = App::new();
    let mut client_app = App::new();

    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<ChildOf>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    let server_parent = server_app.world_mut().spawn(Replicated).id();
    server_app
        .world_mut()
        .spawn((Replicated, ChildOf(server_parent)));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let mut children = client_app.world_mut().query::<&ChildOf>();
    assert_eq!(children.iter(client_app.world()).len(), 1);

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(remote.iter(client_app.world()).len(), 2);
}

#[test]
fn resource() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate_resource::<R>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    server_app.world_mut().insert_resource(R);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert!(client_app.world().contains_resource::<R>());
}

#[test]
fn empty_before_connection() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .finish();
    }

    // Spawn an entity before client connected.
    server_app.world_mut().spawn(Replicated);

    server_app.update();

    server_app.connect_client(&mut client_app);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(remote.iter(client_app.world()).len(), 1);
}

#[test]
fn before_connection() {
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

    // Spawn an entity before client connected.
    server_app.world_mut().spawn((Replicated, A));

    server_app.update();

    server_app.connect_client(&mut client_app);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut components = client_app.world_mut().query::<(&Remote, &A)>();
    assert_eq!(components.iter(client_app.world()).len(), 1);
}

#[test]
fn with_pause() {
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

    // Insert and remove `Replicated` in the same tick.
    server_app
        .world_mut()
        .spawn((Replicated, A))
        .remove::<Replicated>();

    server_app.update();

    let mut messages = server_app.world_mut().resource_mut::<ServerMessages>();
    assert_eq!(
        messages.drain_sent().len(),
        0,
        "client shouldn't receive spawn with replication pause"
    );
}

#[test]
fn signature() {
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

    let client_entity = client_app.world_mut().spawn(Signature::from(0)).id();
    let server_entity = server_app
        .world_mut()
        .spawn((Replicated, A, Signature::from(0)))
        .id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let entity_map = client_app.world().resource::<ServerEntityMap>();
    assert_eq!(
        entity_map.to_client().get(&server_entity),
        Some(&client_entity),
        "server entity should be mapped to a replicated entity on client"
    );
    assert_eq!(
        entity_map.to_server().get(&client_entity),
        Some(&server_entity),
        "replicated entity on client should be mapped to a server entity"
    );

    let client_entity = client_app.world().entity(client_entity);
    assert!(
        client_entity.contains::<Remote>(),
        "entity should start receive replication"
    );
    assert!(
        client_entity.contains::<ConfirmHistory>(),
        "server should confirm replication of client entity"
    );
    assert!(
        client_entity.contains::<A>(),
        "component from server should be replicated"
    );

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(
        remote.iter(client_app.world()).len(),
        1,
        "new entity shouldn't be spawned on client"
    );
}

#[test]
fn signature_before_connection() {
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

    let client_entity = client_app.world_mut().spawn(Signature::from(0)).id();
    server_app
        .world_mut()
        .spawn((Replicated, A, Signature::from(0)));

    server_app.update();

    server_app.connect_client(&mut client_app);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert!(client_app.world().get::<A>(client_entity).is_some());
}

#[test]
fn signature_before_replication() {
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

    let client_entity = client_app.world_mut().spawn(Signature::from(0)).id();
    let server_entity = server_app.world_mut().spawn(Signature::from(0)).id();

    server_app.update();

    let mut server_messages = server_app.world_mut().resource_mut::<ServerMessages>();
    assert_eq!(server_messages.drain_sent().len(), 0);

    server_app
        .world_mut()
        .entity_mut(server_entity)
        .insert(Replicated);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert!(client_app.world().get::<Remote>(client_entity).is_some());
}

#[test]
fn signature_for_client() {
    let mut server_app = App::new();
    let mut client_app1 = App::new();
    let mut client_app2 = App::new();
    for app in [&mut server_app, &mut client_app1, &mut client_app2] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .finish();
    }

    server_app.connect_client(&mut client_app1);
    server_app.connect_client(&mut client_app2);

    let client1 = **client_app1.world().resource::<TestClientEntity>();

    let client_entity1 = client_app1.world_mut().spawn(Signature::from(0)).id();
    let client_entity2 = client_app2.world_mut().spawn(Signature::from(0)).id();
    server_app
        .world_mut()
        .spawn((Replicated, A, Signature::from(0).for_client(client1)));

    server_app.update();
    server_app.exchange_with_client(&mut client_app1);
    client_app1.update();
    server_app.exchange_with_client(&mut client_app2);
    client_app2.update();

    assert!(client_app1.world().get::<A>(client_entity1).is_some());
    assert!(client_app2.world().get::<A>(client_entity2).is_none());
}

#[test]
fn before_started_replication() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins
                .set(RepliconSharedPlugin {
                    auth_method: AuthMethod::Custom,
                })
                .set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    server_app.world_mut().spawn((Replicated, A));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let mut components = client_app.world_mut().query::<&A>();
    assert_eq!(
        components.iter(client_app.world()).len(),
        0,
        "no entities should have been sent to the client"
    );

    let client = **client_app.world().resource::<TestClientEntity>();
    server_app
        .world_mut()
        .entity_mut(client)
        .insert(AuthorizedClient);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    assert_eq!(components.iter(client_app.world()).len(), 1);
}

#[test]
fn after_started_replication() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins
                .set(RepliconSharedPlugin {
                    auth_method: AuthMethod::Custom,
                })
                .set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    let client = **client_app.world().resource::<TestClientEntity>();
    server_app
        .world_mut()
        .entity_mut(client)
        .insert(AuthorizedClient);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    server_app.world_mut().spawn((Replicated, A));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let mut components = client_app.world_mut().query::<&A>();
    assert_eq!(components.iter(client_app.world()).len(), 1);
}

#[test]
fn visibility_gain() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .add_visibility_filter::<EntityVisibility>()
        .add_visibility_filter::<EntityVisibilityAfterFirst>()
        .add_visibility_filter::<EntityVisibilityAlwaysPresent>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    server_app
        .world_mut()
        .spawn((Replicated, A, EntityVisibility));
    server_app
        .world_mut()
        .spawn((Replicated, A, EntityVisibilityAfterFirst));
    server_app
        .world_mut()
        .spawn((Replicated, A, EntityVisibilityAlwaysPresent));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    let mut components = client_app.world_mut().query::<&A>();
    assert_eq!(
        components.iter(client_app.world()).len(),
        1,
        "client should receive the entity with `AlwaysPresent` lifetime"
    );

    let client = **client_app.world().resource::<TestClientEntity>();
    server_app.world_mut().entity_mut(client).insert((
        EntityVisibility,
        EntityVisibilityAfterFirst,
        EntityVisibilityAlwaysPresent,
    ));

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert_eq!(components.iter(client_app.world()).len(), 3);
}

#[test]
fn visibility_gain_with_signature() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .add_visibility_filter::<EntityVisibility>()
        .finish();
    }

    server_app.connect_client(&mut client_app);

    let client_entity = client_app.world_mut().spawn(Signature::from(0)).id();
    server_app
        .world_mut()
        .spawn((Replicated, EntityVisibility, Signature::from(0), A));

    server_app.update();

    let mut server_messages = server_app.world_mut().resource_mut::<ServerMessages>();
    assert_eq!(server_messages.drain_sent().len(), 0);

    let client = **client_app.world().resource::<TestClientEntity>();
    server_app
        .world_mut()
        .entity_mut(client)
        .insert(EntityVisibility);

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert!(client_app.world().get::<A>(client_entity).is_some());
}

#[test]
fn readmission_preserves_held_entities() {
    let mut server_app = App::new();
    let mut client_app = App::new();
    for app in [&mut server_app, &mut client_app] {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<A>()
        .replicate::<B>()
        .replicate::<Value>()
        .finish();
    }
    client_app.init_resource::<InsertCount>().add_observer(
        |_: On<Insert<A>>, mut count: ResMut<InsertCount>| {
            count.0 += 1;
        },
    );

    server_app.connect_client(&mut client_app);

    let unchanged = server_app
        .world_mut()
        .spawn((Replicated, A, Signature::from(42)))
        .id();
    let mutated = server_app.world_mut().spawn((Replicated, A, Value(1))).id();
    let initial_client_signed = client_app.world_mut().spawn(Signature::from(42)).id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();
    server_app.exchange_with_client(&mut client_app);

    assert_eq!(client_app.world().resource::<InsertCount>().0, 2);
    let client_mutated = *client_app
        .world()
        .resource::<ServerEntityMap>()
        .to_client()
        .get(&mutated)
        .unwrap();
    assert_eq!(
        client_app.world().get::<Value>(client_mutated).unwrap().0,
        1
    );

    // Leave the send pass: unchanged held entities stay held, while mutations, insertions,
    // and newly spawned entities happen while the client is away.
    let client = **client_app.world().resource::<TestClientEntity>();
    server_app
        .world_mut()
        .entity_mut(client)
        .remove::<ClientVisibility>();
    client_app.world_mut().spawn(Signature::from(42));

    server_app.world_mut().get_mut::<Value>(mutated).unwrap().0 = 2;
    server_app.world_mut().entity_mut(mutated).insert(B);
    let newly_spawned = server_app.world_mut().spawn((Replicated, A, Value(3))).id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(remote.iter(client_app.world()).len(), 2);
    assert_eq!(
        client_app.world().get::<Value>(client_mutated).unwrap().0,
        1
    );
    assert!(client_app.world().get::<B>(client_mutated).is_none());

    // Readmission re-evaluates live entities without releasing holdings: unchanged entities
    // are neither re-inserted nor remapped, while missed mutations, insertions, and spawns arrive.
    server_app
        .world_mut()
        .entity_mut(client)
        .insert(ClientVisibility::default());
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert_eq!(client_app.world().resource::<InsertCount>().0, 3);
    assert_eq!(remote.iter(client_app.world()).len(), 3);

    let entity_map = client_app.world().resource::<ServerEntityMap>();
    assert_eq!(
        entity_map.to_client().get(&unchanged),
        Some(&initial_client_signed)
    );
    let client_new = *entity_map.to_client().get(&newly_spawned).unwrap();
    assert_eq!(
        client_app.world().get::<Value>(client_mutated).unwrap().0,
        2
    );
    assert!(client_app.world().get::<B>(client_mutated).is_some());
    assert!(client_app.world().get::<A>(client_new).is_some());
    assert_eq!(client_app.world().get::<Value>(client_new).unwrap().0, 3);

    // Also verify readmission via `Remove<Disabled>`: leave the send pass while disabled,
    // keep held entities un-remapped and un-reinserted, and receive missed changes on return.
    server_app.exchange_with_client(&mut client_app);
    server_app.world_mut().entity_mut(client).insert(Disabled);
    client_app.world_mut().spawn(Signature::from(42));

    server_app
        .world_mut()
        .get_mut::<Value>(newly_spawned)
        .unwrap()
        .0 = 4;
    server_app.world_mut().entity_mut(newly_spawned).insert(B);
    let disabled_spawned = server_app.world_mut().spawn((Replicated, A, Value(5))).id();

    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    let mut remote = client_app.world_mut().query::<&Remote>();
    assert_eq!(remote.iter(client_app.world()).len(), 3);
    assert_eq!(client_app.world().get::<Value>(client_new).unwrap().0, 3);
    assert!(client_app.world().get::<B>(client_new).is_none());

    server_app
        .world_mut()
        .entity_mut(client)
        .remove::<Disabled>();
    server_app.update();
    server_app.exchange_with_client(&mut client_app);
    client_app.update();

    assert_eq!(client_app.world().resource::<InsertCount>().0, 4);
    assert_eq!(remote.iter(client_app.world()).len(), 4);

    let entity_map = client_app.world().resource::<ServerEntityMap>();
    assert_eq!(
        entity_map.to_client().get(&unchanged),
        Some(&initial_client_signed)
    );
    let client_disabled_spawned = *entity_map.to_client().get(&disabled_spawned).unwrap();
    assert_eq!(client_app.world().get::<Value>(client_new).unwrap().0, 4);
    assert!(client_app.world().get::<B>(client_new).is_some());
    assert!(
        client_app
            .world()
            .get::<A>(client_disabled_spawned)
            .is_some()
    );
    assert_eq!(
        client_app
            .world()
            .get::<Value>(client_disabled_spawned)
            .unwrap()
            .0,
        5
    );
}

#[derive(Resource, Default)]
struct InsertCount(usize);

#[derive(Component, Deserialize, Serialize)]
struct Value(u32);

#[derive(Component, Deserialize, Serialize)]
struct A;

#[derive(Component, Deserialize, Serialize)]
struct B;

#[derive(Resource, Deserialize, Serialize)]
struct R;

#[derive(Component)]
#[component(immutable)]
struct EntityVisibility;

impl VisibilityFilter for EntityVisibility {
    type ClientComponent = Self;
    type Scope = Entity;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct EntityVisibilityAfterFirst;

impl VisibilityFilter for EntityVisibilityAfterFirst {
    type ClientComponent = Self;
    type Scope = Entity;
    const LIFETIME: ScopeLifetime = ScopeLifetime::AfterFirstVisibility;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}

#[derive(Component)]
#[component(immutable)]
struct EntityVisibilityAlwaysPresent;

impl VisibilityFilter for EntityVisibilityAlwaysPresent {
    type ClientComponent = Self;
    type Scope = Entity;
    const LIFETIME: ScopeLifetime = ScopeLifetime::AlwaysPresent;

    fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
        component.is_some()
    }
}
