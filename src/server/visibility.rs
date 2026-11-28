pub mod client_visibility;
pub mod filters_mask;
pub mod grants;
pub mod registry;

use bevy::prelude::*;
use log::debug;

use crate::{
    server::allow_disabling::AllowDisabling,
    shared::replication::{
        registry::ReplicationRegistry,
        visibility::{FilterScope, VisibilityFilter},
    },
};
use client_visibility::ClientVisibility;
use grants::{VisibilityWrite, VisibilityWriteQueue, VisibilityWriter};
use registry::FilterRegistry;

/// Remote visibility functions for [`App`].
pub trait AppVisibilityExt {
    /**
    Registers a component as a remote visibility filter.

    This component must be inserted on replicated entities and will be evaluated
    against [`VisibilityFilter::ClientComponent`] on authorized client entities.

    Results are stored in [`VisibilityGrants`](grants::VisibilityGrants) via
    [`VisibilityWriter`]; filters that evaluate to `true` for all current clients keep zero
    per-entity storage.

    If [`VisibilityFilter::is_visible`] returns `false` for this component on a
    client entity, the associated [`VisibilityFilter::Scope`] (entity or components)
    will be hidden for that client.

    If the component is missing on a replicated entity, it is treated as if
    [`VisibilityFilter::is_visible`] would return `false`.

    If multiple filters that affect components overlap on an entity, this will work as logical AND:
    [`VisibilityFilter::is_visible`] should return `true` for all of them, otherwise the component will be hidden.
    If any of the filters hide the entity itself, no components will be replicated.

    If the [`VisibilityFilter::Scope`] was previously visible, it will be despawned (for entities) or
    removed (for components).

    To keep the representation compact, the total number of registered filters cannot exceed [`u32::BITS`].
    But a filter can itself represent multiple flags using a bitmask. See the example in [`VisibilityFilter`].

    See also [`VisibilityWriter`] (and [`VisibilityGrants`](grants::VisibilityGrants)) for manual
    visibility control.

    # Examples

    ```
    # use bevy::state::app::StatesPlugin;
    use bevy::prelude::*;
    use bevy_replicon::prelude::*;
    use serde::{Deserialize, Serialize};

    # let mut app = App::new();
    # app.add_plugins((StatesPlugin, RepliconPlugins));
    app.add_client_event::<JoinGuild>(Channel::Ordered)
        .add_visibility_filter::<Guild>();

    /// Processes a client request to join a guild.
    fn add_to_guild(join: On<FromClient<JoinGuild>>, mut commands: Commands) {
        // The server can see all entities, so in listen-server mode,
        // we check if the sender is a client.
        if let ClientId::Client(client) = join.client_id {
            // Now the sender can see all entities that have a `Guild`
            // component with the same ID.
            commands.entity(client).insert(Guild { id: join.id });
        }
    }

    #[derive(Event, Deref, Serialize, Deserialize)]
    struct JoinGuild {
        id: u32
    };

    #[derive(Component, PartialEq)]
    #[component(immutable)]
    struct Guild {
        id: u32
    }

    impl VisibilityFilter for Guild {
        type ClientComponent = Self;
        type Scope = Entity;

        fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
            component.is_some_and(|c| self == c)
        }
    }
    ```
    */
    fn add_visibility_filter<F: VisibilityFilter>(&mut self) -> &mut Self;
}

impl AppVisibilityExt for App {
    fn add_visibility_filter<F: VisibilityFilter>(&mut self) -> &mut Self {
        debug!("adding visibility filter `{}`", ShortName::of::<F>());

        self.world_mut()
            .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    filter_registry.register_filter::<F>(world, &mut registry);
                })
            });

        self.add_observer(update_for_new_clients::<F>)
            .add_observer(on_insert::<F>)
            .add_observer(on_client_insert::<F>)
            .add_observer(on_remove::<F>)
            .add_observer(on_client_remove::<F>)
    }
}

/// Applies visibility writes queued via [`ClientVisibility::set`].
///
/// Automatically scheduled at the start of [`ServerSystems::Send`](super::ServerSystems::Send),
/// which runs while [`ServerState::Running`](crate::shared::backend::ServerState::Running) when
/// [`ServerTick`](super::server_tick::ServerTick) changes; exiting `Running` clears
/// [`VisibilityGrants`](grants::VisibilityGrants) and discards unflushed queued writes so
/// restarting returns to visible-to-all. Apps or test harnesses without
/// [`ServerPlugin`](super::ServerPlugin) must run this system before reading
/// [`VisibilityGrants`](grants::VisibilityGrants); [`VisibilityGrants`](grants::VisibilityGrants)
/// is initialized by [`ServerPlugin`](super::ServerPlugin),
/// [`FilterRegistry::register_scope`](registry::FilterRegistry::register_scope), and
/// [`AppVisibilityExt::add_visibility_filter`].
pub fn apply_visibility_writes(mut queue: VisibilityWriteQueue) {
    queue.apply();
}

fn update_for_new_clients<F: VisibilityFilter>(
    insert: On<Insert<ClientVisibility>>,
    registry: Res<FilterRegistry>,
    clients: Query<Option<&F::ClientComponent>, (With<ClientVisibility>, AllowDisabling)>,
    entities: Query<(Entity, &F), (Without<ClientVisibility>, AllowDisabling)>,
    mut writer: VisibilityWriter,
) {
    let Ok(client_component) = clients.get(insert.entity) else {
        return;
    };

    let bit = registry.bit::<F>();
    let mut calls = 0;
    writer.write_many(entities.iter().map(|(entity, component)| {
        calls += 1;
        let visible = component.is_visible(insert.entity, client_component);
        debug!(
            "evaluating `{}` for new client `{}` for entity `{entity}` to `{visible}`",
            ShortName::of::<F>(),
            insert.entity,
        );
        VisibilityWrite {
            entity,
            client: insert.entity,
            bit,
            visible,
        }
    }));
    writer.record_is_visible(calls);
}

fn on_insert<F: VisibilityFilter>(
    insert: On<Insert<F>>,
    registry: Res<FilterRegistry>,
    entities: Query<(Entity, &F), (Without<ClientVisibility>, AllowDisabling)>,
    clients: Query<(Entity, Option<&F::ClientComponent>), (With<ClientVisibility>, AllowDisabling)>,
    mut writer: VisibilityWriter,
) {
    // `F` and `F::ClientComponent` could be the same,
    // so we need to ensure that it was not inserted into a client.
    if clients.contains(insert.entity) {
        return;
    }

    let bit = registry.bit::<F>();
    let (entity, component) = entities.get(insert.entity).unwrap();
    let mut calls = 0;
    writer.write_many(clients.iter().map(|(client, client_component)| {
        calls += 1;
        let visible = component.is_visible(client, client_component);
        debug!(
            "evaluating inserted `{}` to entity `{entity}` for client `{client}` to `{visible}`",
            ShortName::of::<F>(),
        );
        VisibilityWrite {
            entity,
            client,
            bit,
            visible,
        }
    }));
    writer.record_is_visible(calls);
}

fn on_client_insert<F: VisibilityFilter>(
    insert: On<Insert<F::ClientComponent>>,
    registry: Res<FilterRegistry>,
    clients: Query<&F::ClientComponent, (With<ClientVisibility>, AllowDisabling)>,
    entities: Query<(Entity, &F), (Without<ClientVisibility>, AllowDisabling)>,
    mut writer: VisibilityWriter,
) {
    let Ok(client_component) = clients.get(insert.entity) else {
        return;
    };

    let bit = registry.bit::<F>();
    let mut calls = 0;
    writer.write_many(entities.iter().map(|(entity, component)| {
        calls += 1;
        let visible = component.is_visible(insert.entity, Some(client_component));
        debug!(
            "evaluating inserted `{}` to client `{}` for entity `{entity}` to `{visible}`",
            ShortName::of::<F>(),
            insert.entity
        );
        VisibilityWrite {
            entity,
            client: insert.entity,
            bit,
            visible,
        }
    }));
    writer.record_is_visible(calls);
}

fn on_remove<F: VisibilityFilter>(
    remove: On<Remove<F>>,
    registry: Res<FilterRegistry>,
    clients: Query<(), (With<ClientVisibility>, AllowDisabling)>,
    mut writer: VisibilityWriter,
) {
    // `F` and `F::ClientComponent` could be the same,
    // so we need to ensure that it wasn't removed from a client.
    if clients.contains(remove.entity) {
        return;
    }

    if remove.trigger().new_archetype.is_none() {
        // The entity was despawned and will be removed from the visibility list
        // during despawn collection. We keep it for now because we need to know
        // whether replication for the entity was paused.
        return;
    }

    let bit = registry.bit::<F>();
    debug!(
        "removing `{}` filter from entity `{}`",
        ShortName::of::<F>(),
        remove.entity
    );
    writer.detach(remove.entity, bit);
}

fn on_client_remove<F: VisibilityFilter>(
    remove: On<Remove<F::ClientComponent>>,
    registry: Res<FilterRegistry>,
    clients: Query<(), (With<ClientVisibility>, AllowDisabling)>,
    entities: Query<(Entity, &F), (Without<ClientVisibility>, AllowDisabling)>,
    mut writer: VisibilityWriter,
) {
    if !clients.contains(remove.entity) {
        return;
    }

    if remove.trigger().new_archetype.is_none() {
        // The entity was despawned and will be removed from the visibility list
        // during despawn collection. We keep it for now because we need to know
        // whether replication for the entity was paused.
        return;
    }

    let bit = registry.bit::<F>();
    let mut calls = 0;
    writer.write_many(entities.iter().map(|(entity, component)| {
        calls += 1;
        let visible = component.is_visible(remove.entity, None);
        debug!(
            "evaluating removed `{}` from client `{}` for entity `{entity}` to `{visible}`",
            ShortName::of::<F>(),
            remove.entity
        );
        VisibilityWrite {
            entity,
            client: remove.entity,
            bit,
            visible,
        }
    }));
    writer.record_is_visible(calls);
}

#[cfg(test)]
mod tests {
    use test_log::test;

    use bevy::ecs::entity_disabling::Disabled;

    use super::*;
    use crate::{
        server::visibility::{filters_mask::FiltersMask, grants::VisibilityGrants},
        shared::replication::visibility::ScopeLifetime,
    };

    fn hidden(app: &App, client: Entity, entity: Entity) -> FiltersMask {
        app.world()
            .resource::<VisibilityGrants>()
            .hidden(entity, client)
    }

    #[test]
    fn after_clients() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let client1 = app
            .world_mut()
            .spawn((ClientVisibility::default(), SelfFilter, ClientFilter))
            .id();
        let client2 = app.world_mut().spawn(ClientVisibility::default()).id();
        let entity1 = app.world_mut().spawn(SelfFilter).id();
        let entity2 = app.world_mut().spawn(EntityFilter).id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(
            !hidden(&app, client1, entity1).hides_entity(registry, ScopeLifetime::WhileVisible)
        );
        assert!(
            !hidden(&app, client1, entity2).hides_entity(registry, ScopeLifetime::WhileVisible)
        );

        assert!(hidden(&app, client2, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client2, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn before_clients() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let entity1 = app.world_mut().spawn(SelfFilter).id();
        let entity2 = app.world_mut().spawn(EntityFilter).id();
        let client1 = app
            .world_mut()
            .spawn((ClientVisibility::default(), SelfFilter, ClientFilter))
            .id();
        let client2 = app.world_mut().spawn(ClientVisibility::default()).id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(
            !hidden(&app, client1, entity1).hides_entity(registry, ScopeLifetime::WhileVisible)
        );
        assert!(
            !hidden(&app, client1, entity2).hides_entity(registry, ScopeLifetime::WhileVisible)
        );

        assert!(hidden(&app, client2, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client2, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn components_before_client_visibility_added() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>();

        let entity = app.world_mut().spawn(SelfFilter).id();
        let client1 = app.world_mut().spawn(SelfFilter).id();
        app.world_mut()
            .entity_mut(client1)
            .insert(ClientVisibility::default());

        let client2 = app.world_mut().spawn_empty().id();
        app.world_mut()
            .entity_mut(client2)
            .insert(ClientVisibility::default());

        let registry = app.world().resource::<FilterRegistry>();
        assert!(!hidden(&app, client1, entity).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client2, entity).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn insert_filter_on_client() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let entity1 = app.world_mut().spawn(SelfFilter).id();
        let entity2 = app.world_mut().spawn(EntityFilter).id();

        let client = app.world_mut().spawn(ClientVisibility::default()).id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(hidden(&app, client, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));

        app.world_mut()
            .entity_mut(client)
            .insert((SelfFilter, ClientFilter));

        let registry = app.world().resource::<FilterRegistry>();
        assert!(!hidden(&app, client, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(!hidden(&app, client, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn remove_filter_from_entity() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let client = app.world_mut().spawn(ClientVisibility::default()).id();
        let entity1 = app
            .world_mut()
            .spawn(SelfFilter)
            .remove::<SelfFilter>()
            .id();
        let entity2 = app
            .world_mut()
            .spawn(EntityFilter)
            .remove::<EntityFilter>()
            .id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(!hidden(&app, client, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(!hidden(&app, client, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn remove_filter_from_client() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let entity1 = app.world_mut().spawn(SelfFilter).id();
        let entity2 = app.world_mut().spawn(EntityFilter).id();
        let client = app
            .world_mut()
            .spawn((ClientVisibility::default(), SelfFilter, ClientFilter))
            .remove::<(SelfFilter, ClientFilter)>()
            .id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(hidden(&app, client, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn multiple_filters() {
        let mut app = App::new();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let client1 = app
            .world_mut()
            .spawn((ClientVisibility::default(), SelfFilter, ClientFilter))
            .id();
        let client2 = app
            .world_mut()
            .spawn((ClientVisibility::default(), SelfFilter))
            .id();
        let entity = app.world_mut().spawn((SelfFilter, EntityFilter)).id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(!hidden(&app, client1, entity).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client2, entity).hides_entity(registry, ScopeLifetime::WhileVisible));

        // Hide entity from the first client too.
        app.world_mut().entity_mut(client1).remove::<ClientFilter>();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(hidden(&app, client1, entity).hides_entity(registry, ScopeLifetime::WhileVisible));

        // Relax visibility constraints to make it visible to both.
        app.world_mut().entity_mut(entity).remove::<EntityFilter>();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(!hidden(&app, client1, entity).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(!hidden(&app, client2, entity).hides_entity(registry, ScopeLifetime::WhileVisible));
    }

    #[test]
    fn disabled() {
        check_disabled::<Disabled>();
    }

    #[test]
    fn custom_disabled() {
        check_disabled::<CustomDisabled>();
    }

    fn check_disabled<D: Component + Default>() {
        let mut app = App::new();
        app.register_disabling_component::<D>();
        app.init_resource::<FilterRegistry>()
            .init_resource::<ReplicationRegistry>()
            .add_visibility_filter::<SelfFilter>()
            .add_visibility_filter::<EntityFilter>();

        let entity1 = app.world_mut().spawn((SelfFilter, D::default())).id();
        let entity2 = app.world_mut().spawn((EntityFilter, D::default())).id();
        let client1 = app
            .world_mut()
            .spawn((
                ClientVisibility::default(),
                SelfFilter,
                ClientFilter,
                D::default(),
            ))
            .id();
        let client2 = app
            .world_mut()
            .spawn((ClientVisibility::default(), D::default()))
            .id();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(
            !hidden(&app, client1, entity1).hides_entity(registry, ScopeLifetime::WhileVisible)
        );
        assert!(
            !hidden(&app, client1, entity2).hides_entity(registry, ScopeLifetime::WhileVisible)
        );

        assert!(hidden(&app, client2, entity1).hides_entity(registry, ScopeLifetime::WhileVisible));
        assert!(hidden(&app, client2, entity2).hides_entity(registry, ScopeLifetime::WhileVisible));

        app.world_mut()
            .entity_mut(client2)
            .insert((SelfFilter, ClientFilter));
        app.world_mut()
            .entity_mut(client1)
            .remove::<(SelfFilter, ClientFilter)>();
        let entity3 = app.world_mut().spawn((SelfFilter, D::default())).id();

        let registry = app.world().resource::<FilterRegistry>();
        for entity in [entity1, entity2, entity3] {
            assert!(
                hidden(&app, client1, entity).hides_entity(registry, ScopeLifetime::WhileVisible)
            );
        }

        for entity in [entity1, entity2, entity3] {
            assert!(
                !hidden(&app, client2, entity).hides_entity(registry, ScopeLifetime::WhileVisible)
            );
        }

        app.world_mut().entity_mut(entity2).remove::<EntityFilter>();

        let registry = app.world().resource::<FilterRegistry>();
        assert!(
            !hidden(&app, client1, entity2).hides_entity(registry, ScopeLifetime::WhileVisible)
        );
    }

    #[derive(Component)]
    #[component(immutable)]
    struct SelfFilter;

    impl VisibilityFilter for SelfFilter {
        type ClientComponent = Self;
        type Scope = Entity;

        fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
            component.is_some()
        }
    }

    #[derive(Component)]
    #[component(immutable)]
    struct EntityFilter;

    impl VisibilityFilter for EntityFilter {
        type ClientComponent = ClientFilter;
        type Scope = Entity;

        fn is_visible(&self, _client: Entity, component: Option<&Self::ClientComponent>) -> bool {
            component.is_some()
        }
    }

    #[derive(Component)]
    #[component(immutable)]
    struct ClientFilter;

    #[derive(Component, Default)]
    struct CustomDisabled;
}
