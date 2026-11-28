//! Dense client slots and the reverse index of the entities each client holds.
//!
//! A client "holds" an entity exactly while the entity is in its `ClientTicks`, which is not the
//! same as visibility: an entity hidden with a lifetime longer than
//! [`ScopeLifetime::WhileVisible`](crate::prelude::ScopeLifetime::WhileVisible) stays held.
//! Despawn cleanup uses [`EntityHolders`] to visit only the clients that hold an entity and
//! [`VisibilityGrants`](super::visibility::grants::VisibilityGrants) to clear grant entries in
//! `O(g)` without visiting all clients.

use core::mem;

use bevy::{
    ecs::{entity::EntityHashMap, lifecycle::HookContext, world::DeferredWorld},
    prelude::*,
};
use smallvec::SmallVec;

use crate::shared::replication::client_ticks::{ClientTicks, EntityTicks};

/// Dense slot of a client that has `ClientTicks`, reused after the client is removed.
///
/// Required by `ClientTicks` (registered in [`ServerPlugin`](super::ServerPlugin)). The value is
/// assigned on insertion from [`ClientSlots`], so the [`Default`] value is never observed.
#[derive(Component, Default, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[component(on_add = occupy_slot, on_remove = release_slot)]
pub(crate) struct ClientIndex(u32);

impl ClientIndex {
    /// Returns the dense slot index as `usize`.
    pub(crate) fn as_usize(self) -> usize {
        self.0 as usize
    }
}

fn occupy_slot(mut world: DeferredWorld, ctx: HookContext) {
    let index = world.resource_mut::<ClientSlots>().occupy(ctx.entity);
    let mut client_index = world
        .get_mut::<ClientIndex>(ctx.entity)
        .expect("hook should run for an entity with the component");
    *client_index = index;
}

fn release_slot(mut world: DeferredWorld, ctx: HookContext) {
    let index = *world
        .get::<ClientIndex>(ctx.entity)
        .expect("hook should run for an entity with the component");
    world.resource_mut::<ClientSlots>().release(index);
}

/// Client entities by [`ClientIndex`]; `None` marks a free slot.
#[derive(Resource, Default)]
pub(crate) struct ClientSlots(Vec<Option<Entity>>);

impl ClientSlots {
    /// Assigns the lowest free slot to the client.
    fn occupy(&mut self, client: Entity) -> ClientIndex {
        let slot = match self.0.iter().position(Option::is_none) {
            Some(slot) => {
                self.0[slot] = Some(client);
                slot
            }
            None => {
                self.0.push(Some(client));
                self.0.len() - 1
            }
        };
        ClientIndex(slot.try_into().expect("client count should fit in `u32`"))
    }

    fn release(&mut self, index: ClientIndex) {
        self.0[index.0 as usize] = None;
    }

    /// Returns the number of allocated client slots.
    pub(crate) fn slot_count(&self) -> usize {
        self.0.len()
    }

    /// Returns whether `index` currently holds a client entity.
    pub(crate) fn is_occupied(&self, index: ClientIndex) -> bool {
        self.0.get(index.0 as usize).copied().flatten().is_some()
    }

    /// Returns the client entity of an occupied slot.
    ///
    /// # Panics
    ///
    /// Panics if the slot is free, which means [`EntityHolders`] drifted from the clients.
    pub(crate) fn client(&self, index: ClientIndex) -> Entity {
        self.0
            .get(index.0 as usize)
            .copied()
            .flatten()
            .unwrap_or_else(|| panic!("`{index:?}` should belong to a client holding entities"))
    }
}

/// Sorted [`ClientIndex`]es of the clients whose `ClientTicks` hold each entity.
///
/// Updated together with `ClientTicks` only through [`Self::hold`] and [`Self::release`], and by
/// the `ClientTicks` removal hook ([`release_holdings`]).
#[derive(Resource, Default)]
pub(crate) struct EntityHolders(EntityHashMap<SmallVec<[ClientIndex; 8]>>);

impl EntityHolders {
    /// Returns the clients holding the entity in ascending order.
    pub(crate) fn get(&self, entity: Entity) -> &[ClientIndex] {
        self.0
            .get(&entity)
            .map_or(&[], |holders| holders.as_slice())
    }

    /// Starts holding an entity for a client: inserts its ticks and records the holder.
    pub(crate) fn hold<'a>(
        &mut self,
        ticks: &'a mut ClientTicks,
        index: ClientIndex,
        entity: Entity,
        entity_ticks: EntityTicks,
    ) -> &'a mut EntityTicks {
        self.add(entity, index);
        ticks.insert_held(entity, entity_ticks)
    }

    /// Stops holding an entity for a client: removes its ticks and, if they existed, the holder.
    ///
    /// Releasing the highest index first removes the last element of the sorted list.
    pub(crate) fn release(
        &mut self,
        ticks: &mut ClientTicks,
        index: ClientIndex,
        entity: Entity,
    ) -> Option<EntityTicks> {
        let Some(entity_ticks) = ticks.remove_held(entity) else {
            debug_assert!(
                self.get(entity).binary_search(&index).is_err(),
                "`{index:?}` is still listed in `EntityHolders` for `{entity}` without `ClientTicks`",
            );
            return None;
        };
        self.remove(entity, index);
        Some(entity_ticks)
    }

    fn add(&mut self, entity: Entity, index: ClientIndex) {
        let holders = self.0.entry(entity).or_default();
        if let Err(position) = holders.binary_search(&index) {
            holders.insert(position, index);
        }
    }

    fn remove(&mut self, entity: Entity, index: ClientIndex) {
        let Some(holders) = self.0.get_mut(&entity) else {
            return;
        };
        if let Ok(position) = holders.binary_search(&index) {
            holders.remove(position);
        }
        if holders.is_empty() {
            self.0.remove(&entity);
        }
    }
}

/// `ClientTicks` removal hook: drops the removed client from the holders of everything it held.
///
/// Registered in [`ServerPlugin`](super::ServerPlugin). Bevy runs all removal hooks before it
/// removes the components, so [`ClientIndex`] is still readable.
pub(crate) fn release_holdings(mut world: DeferredWorld, ctx: HookContext) {
    let Some(&index) = world.get::<ClientIndex>(ctx.entity) else {
        return;
    };
    // Taken out to read the client's ticks while updating the index; an empty map doesn't allocate.
    let mut holders = mem::take(&mut *world.resource_mut::<EntityHolders>());
    let ticks = world
        .get::<ClientTicks>(ctx.entity)
        .expect("hook should run for an entity with the component");
    for entity in ticks.held_entities() {
        holders.remove(entity, index);
    }
    *world.resource_mut::<EntityHolders>() = holders;
}

/// Panics unless [`EntityHolders`] is exactly the reverse of all clients' `ClientTicks` and
/// [`ClientSlots`] maps every [`ClientIndex`] to its client.
///
/// Development-only: runs after every send pass in unit tests and with the `op_counters` feature.
#[cfg(all(debug_assertions, any(test, feature = "op_counters")))]
pub(crate) fn check_entity_holders(
    slots: Res<ClientSlots>,
    holders: Res<EntityHolders>,
    clients: Query<
        (Entity, &ClientIndex, &ClientTicks),
        Allow<bevy::ecs::entity_disabling::Disabled>,
    >,
) {
    let mut expected = EntityHashMap::<SmallVec<[ClientIndex; 8]>>::default();
    let mut clients_count = 0;
    for (client, &index, ticks) in &clients {
        assert_eq!(
            slots.0.get(index.0 as usize).copied().flatten(),
            Some(client),
            "`{index:?}` should map to client `{client}`"
        );
        clients_count += 1;
        for entity in ticks.held_entities() {
            expected.entry(entity).or_default().push(index);
        }
    }
    assert_eq!(
        slots.0.iter().flatten().count(),
        clients_count,
        "every occupied slot should belong to a client"
    );

    for (entity, expected_holders) in &mut expected {
        expected_holders.sort_unstable();
        assert_eq!(
            holders.get(*entity),
            expected_holders.as_slice(),
            "holders of `{entity}` should match the clients' ticks"
        );
    }
    if let Some(entity) = holders
        .0
        .keys()
        .find(|entity| !expected.contains_key(*entity))
    {
        panic!("`{entity}` has holders but no client holds it");
    }
}

#[cfg(all(test, feature = "client"))]
mod tests {
    use bevy::{
        ecs::{entity_disabling::Disabled, system::RunSystemOnce},
        state::app::StatesPlugin,
    };
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::{
        prelude::*,
        server::replication_messages::updates::Updates,
        server::visibility::{
            client_visibility::ClientVisibility, filters_mask::FilterBit, grants::VisibilityGrants,
            registry::FilterRegistry,
        },
        shared::replication::registry::ReplicationRegistry,
        test_app::{ServerTestAppExt, TestClientEntity},
    };

    #[test]
    fn slots_reuse_lowest_free() {
        let mut app = server_app();
        let clients: Vec<_> = (0..3).map(|_| spawn_client(&mut app)).collect();
        assert_eq!(indices(&app, &clients), [0, 1, 2]);

        app.world_mut().despawn(clients[1]);
        let reused = spawn_client(&mut app);
        let appended = spawn_client(&mut app);
        assert_eq!(indices(&app, &[reused, appended]), [1, 3]);

        check(&mut app);
    }

    #[test]
    fn first_send_adds_holder() {
        let mut app = server_app();
        let client = spawn_client(&mut app);
        let entity = app.world_mut().spawn((Replicated, Value(0))).id();
        assert!(holders(&app, entity).is_empty());

        app.update();
        assert_eq!(holders(&app, entity), [index(&app, client)]);

        check(&mut app);
    }

    #[test]
    fn visibility_loss_releases_holder() {
        let mut app = server_app();
        let while_visible = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
        let after_first = register_entity_scope(&mut app, ScopeLifetime::AfterFirstVisibility);
        let client = spawn_client(&mut app);
        let despawned_on_loss = app.world_mut().spawn((Replicated, Value(0))).id();
        let retained_on_loss = app.world_mut().spawn((Replicated, Value(0))).id();
        app.update();

        let mut visibility = app.world_mut().get_mut::<ClientVisibility>(client).unwrap();
        visibility.set(despawned_on_loss, while_visible, false);
        visibility.set(retained_on_loss, after_first, false);
        app.update();

        assert!(holders(&app, despawned_on_loss).is_empty());
        assert_eq!(
            holders(&app, retained_on_loss),
            [index(&app, client)],
            "holding is not visibility: a hidden but retained entity stays held"
        );

        check(&mut app);
    }

    #[test]
    fn despawn_releases_holders() {
        let mut server_app = App::new();
        let mut enabled_app = App::new();
        let mut disabled_app = App::new();
        for app in [&mut server_app, &mut enabled_app, &mut disabled_app] {
            add_plugins(app, AuthMethod::ProtocolCheck);
        }
        server_app.connect_client(&mut enabled_app);
        server_app.connect_client(&mut disabled_app);

        let entity = server_app.world_mut().spawn((Replicated, Value(0))).id();
        server_app.update();
        for client_app in [&mut enabled_app, &mut disabled_app] {
            server_app.exchange_with_client(client_app);
            client_app.update();
        }
        assert_eq!(holders(&server_app, entity).len(), 2);

        let disabled = **disabled_app.world().resource::<TestClientEntity>();
        server_app.world_mut().entity_mut(disabled).insert(Disabled);
        server_app.world_mut().despawn(entity);
        server_app.update();
        assert!(holders(&server_app, entity).is_empty());
        check(&mut server_app);

        server_app
            .world_mut()
            .entity_mut(disabled)
            .remove::<Disabled>();
        server_app.update();
        for client_app in [&mut enabled_app, &mut disabled_app] {
            server_app.exchange_with_client(client_app);
            client_app.update();
            assert_eq!(remote_count(client_app), 0);
        }

        check(&mut server_app);
    }

    #[test]
    fn unreplicated_despawn_releases_holders() {
        let mut app = server_app();
        let bit = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
        let client = spawn_client(&mut app);
        let hider = spawn_client(&mut app);
        let entity = app.world_mut().spawn((Replicated, Value(0))).id();
        app.world_mut()
            .get_mut::<ClientVisibility>(hider)
            .unwrap()
            .set(entity, bit, false);
        app.update();
        assert!(!has_no_visibility_entry(&app, entity));

        app.world_mut().entity_mut(entity).remove::<Replicated>();
        app.world_mut().despawn(entity);
        assert!(holders(&app, entity).is_empty());
        assert!(
            !app.world()
                .get::<ClientTicks>(client)
                .unwrap()
                .holds(entity)
        );
        assert!(has_no_visibility_entry(&app, entity));
        assert!(app.world().resource::<VisibilityGrants>().is_empty());

        check(&mut app);
        #[cfg(debug_assertions)]
        app.world_mut()
            .run_system_once(crate::server::visibility::grants::check_visibility_grants)
            .unwrap();
    }

    #[test]
    fn client_removal_releases_holdings() {
        let mut app = server_app();
        let removed = spawn_client(&mut app);
        let kept = spawn_client(&mut app);
        let entities = [
            app.world_mut().spawn((Replicated, Value(0))).id(),
            app.world_mut().spawn((Replicated, Value(0))).id(),
        ];
        app.update();
        let removed_index = index(&app, removed);

        app.world_mut().despawn(removed);
        for entity in entities {
            assert_eq!(holders(&app, entity), [index(&app, kept)]);
        }
        let slots = app.world().resource::<ClientSlots>();
        assert_eq!(slots.0[removed_index.0 as usize], None);

        check(&mut app);
    }

    #[test]
    fn readmission_sends_missed_despawns() {
        let mut server_app = App::new();
        let mut client_app = App::new();
        for app in [&mut server_app, &mut client_app] {
            add_plugins(app, AuthMethod::ProtocolCheck);
        }
        server_app.connect_client(&mut client_app);
        let client = **client_app.world().resource::<TestClientEntity>();

        let changed = server_app.world_mut().spawn((Replicated, Value(0))).id();
        let despawned = server_app.world_mut().spawn((Replicated, Value(0))).id();
        server_app.update();
        server_app.exchange_with_client(&mut client_app);
        client_app.update();
        let client_index = index(&server_app, client);
        server_app
            .world_mut()
            .get_mut::<PriorityMap>(client)
            .unwrap()
            .insert(despawned, 0.5);

        // Without `ClientVisibility` the client is outside the send pass: despawn releases the
        // holder and queues a deferred despawn without sending packets yet.
        server_app
            .world_mut()
            .entity_mut(client)
            .remove::<ClientVisibility>();
        server_app.world_mut().get_mut::<Value>(changed).unwrap().0 = 1;
        server_app.world_mut().despawn(despawned);
        server_app.update();
        assert_eq!(holders(&server_app, changed), [client_index]);
        assert!(holders(&server_app, despawned).is_empty());
        assert!(
            !server_app
                .world()
                .get::<ClientTicks>(client)
                .unwrap()
                .holds(despawned)
        );
        assert!(
            !server_app
                .world()
                .get::<PriorityMap>(client)
                .unwrap()
                .contains_key(&despawned)
        );
        check(&mut server_app);

        server_app.exchange_with_client(&mut client_app);
        client_app.update();
        assert_eq!(remote_count(&mut client_app), 2);
        assert_eq!(sorted_remote_values(&mut client_app), [0, 0]);

        server_app
            .world_mut()
            .entity_mut(client)
            .insert(ClientVisibility::default());
        server_app.update();
        server_app.exchange_with_client(&mut client_app);
        client_app.update();

        assert_eq!(holders(&server_app, changed), [client_index]);
        assert!(holders(&server_app, despawned).is_empty());
        assert_eq!(sorted_remote_values(&mut client_app), [1]);

        check(&mut server_app);
    }

    #[test]
    fn readmission_sends_despawn_for_retained_hidden_entity() {
        let mut server_app = App::new();
        let mut client_app = App::new();
        for app in [&mut server_app, &mut client_app] {
            add_plugins(app, AuthMethod::ProtocolCheck);
        }
        let after_first =
            register_entity_scope(&mut server_app, ScopeLifetime::AfterFirstVisibility);
        server_app.connect_client(&mut client_app);
        let client = **client_app.world().resource::<TestClientEntity>();

        let entity = server_app.world_mut().spawn((Replicated, Value(0))).id();
        server_app.update();
        server_app.exchange_with_client(&mut client_app);
        client_app.update();

        server_app
            .world_mut()
            .get_mut::<ClientVisibility>(client)
            .unwrap()
            .set(entity, after_first, false);
        server_app.update();
        server_app.exchange_with_client(&mut client_app);
        client_app.update();
        assert_eq!(holders(&server_app, entity), [index(&server_app, client)]);
        assert_eq!(remote_count(&mut client_app), 1);

        server_app
            .world_mut()
            .entity_mut(client)
            .remove::<ClientVisibility>();
        server_app.world_mut().despawn(entity);
        server_app.update();
        assert!(holders(&server_app, entity).is_empty());
        check(&mut server_app);

        server_app
            .world_mut()
            .entity_mut(client)
            .insert(ClientVisibility::default());
        server_app.update();
        server_app.exchange_with_client(&mut client_app);
        client_app.update();
        assert_eq!(remote_count(&mut client_app), 0);

        check(&mut server_app);
    }

    #[test]
    fn readmission_waits_until_enabled_and_visible() {
        let mut server_app = App::new();
        let mut client_a_app = App::new();
        let mut client_b_app = App::new();
        for app in [&mut server_app, &mut client_a_app, &mut client_b_app] {
            add_plugins(app, AuthMethod::ProtocolCheck);
        }
        server_app.connect_client(&mut client_a_app);
        server_app.connect_client(&mut client_b_app);
        let client_a = **client_a_app.world().resource::<TestClientEntity>();
        let client_b = **client_b_app.world().resource::<TestClientEntity>();

        let entity = server_app.world_mut().spawn((Replicated, Value(0))).id();
        server_app.update();
        for client_app in [&mut client_a_app, &mut client_b_app] {
            server_app.exchange_with_client(client_app);
            client_app.update();
            assert_eq!(remote_count(client_app), 1);
        }

        for client in [client_a, client_b] {
            server_app
                .world_mut()
                .entity_mut(client)
                .insert(Disabled)
                .remove::<ClientVisibility>();
        }
        server_app.world_mut().despawn(entity);
        server_app.update();
        assert!(holders(&server_app, entity).is_empty());
        check(&mut server_app);

        // Half-readmitted: `client_a` still lacks `ClientVisibility`, `client_b` is still `Disabled`.
        server_app
            .world_mut()
            .entity_mut(client_a)
            .remove::<Disabled>();
        server_app
            .world_mut()
            .entity_mut(client_b)
            .insert(ClientVisibility::default());
        server_app.update();
        for client_app in [&mut client_a_app, &mut client_b_app] {
            server_app.exchange_with_client(client_app);
            client_app.update();
            assert_eq!(remote_count(client_app), 1);
        }

        // Fully readmitted: both receive the deferred despawn.
        server_app
            .world_mut()
            .entity_mut(client_a)
            .insert(ClientVisibility::default());
        server_app
            .world_mut()
            .entity_mut(client_b)
            .remove::<Disabled>();
        server_app.update();
        for client_app in [&mut client_a_app, &mut client_b_app] {
            server_app.exchange_with_client(client_app);
            client_app.update();
            assert_eq!(remote_count(client_app), 0);
        }

        check(&mut server_app);
    }

    #[test]
    fn despawn_skips_hider_without_client_visibility() {
        let mut app = server_app();
        let bit = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
        let entity = app.world_mut().spawn((Replicated, Value(0))).id();

        let mut vis_kept = ClientVisibility::default();
        vis_kept.set(entity, bit, false);
        let mut vis_unadmitted = ClientVisibility::default();
        vis_unadmitted.set(entity, bit, false);

        let hider_kept = app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, vis_kept))
            .id();
        let hider_unadmitted = app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, vis_unadmitted))
            .id();
        app.update();

        app.world_mut()
            .entity_mut(hider_unadmitted)
            .remove::<ClientVisibility>();
        app.world_mut().despawn(entity);
        app.update();

        assert!(app.world().get::<ClientVisibility>(hider_kept).is_some());
        assert!(has_no_visibility_entry(&app, entity));

        check(&mut app);
    }

    #[test]
    fn hidden_then_despawned_same_tick() {
        let mut app = server_app();
        let bit = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
        let holder = spawn_client(&mut app);
        let entity = app.world_mut().spawn((Replicated, Value(0))).id();
        app.update();

        // The hider joins with the entity hidden and never holds it, so only `holder`'s grant
        // entry needs cleanup when the send pass processes the despawn.
        let mut visibility = ClientVisibility::default();
        visibility.set(entity, bit, false);
        let hider = app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, visibility))
            .id();
        app.world_mut().despawn(entity);
        app.update();

        assert!(!app.world().get::<ClientTicks>(hider).unwrap().holds(entity));
        assert!(app.world().get::<ClientVisibility>(holder).is_some());
        assert!(has_no_visibility_entry(&app, entity));

        check(&mut app);
    }

    fn has_no_visibility_entry(app: &App, entity: Entity) -> bool {
        let grants = app.world().resource::<VisibilityGrants>();
        grants.attached(entity).is_empty() && grants.granted(entity).next().is_none()
    }

    #[test]
    fn signature_sent_once_on_first_send() {
        let mut app = server_app();
        let while_visible = register_entity_scope(&mut app, ScopeLifetime::WhileVisible);
        let always_present = register_entity_scope(&mut app, ScopeLifetime::AlwaysPresent);
        let a = spawn_client(&mut app);
        let b = spawn_client(&mut app);
        let broadcast = app.world_mut().spawn((Replicated, Signature::from(0))).id();
        app.world_mut()
            .spawn((Replicated, Signature::from(1).for_client(a)));
        let present_when_hidden = app.world_mut().spawn((Replicated, Signature::from(2))).id();
        let mut visibility = app.world_mut().get_mut::<ClientVisibility>(b).unwrap();
        visibility.set(present_when_hidden, always_present, false);

        // Hiding with `AlwaysPresent` still replicates the entity, so its mapping is sent too.
        app.update();
        assert_eq!(mappings(&app, [a, b]), [3, 2]);

        for _ in 0..3 {
            app.update();
            assert_eq!(mappings(&app, [a, b]), [0, 0]);
        }

        let mut visibility = app.world_mut().get_mut::<ClientVisibility>(b).unwrap();
        visibility.set(broadcast, while_visible, false);
        app.update();
        assert_eq!(mappings(&app, [a, b]), [0, 0]);

        // Regaining `WhileVisible` visibility sends the entity, and its mapping, again.
        let mut visibility = app.world_mut().get_mut::<ClientVisibility>(b).unwrap();
        visibility.set(broadcast, while_visible, true);
        app.update();
        assert_eq!(mappings(&app, [a, b]), [0, 1]);

        check(&mut app);
    }

    fn add_plugins(app: &mut App, auth_method: AuthMethod) {
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins
                .set(RepliconSharedPlugin { auth_method })
                .set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<Value>()
        .finish();
    }

    /// Server without a client app; clients are spawned directly and authorized immediately.
    fn server_app() -> App {
        let mut app = App::new();
        add_plugins(&mut app, AuthMethod::None);
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();
        app
    }

    fn spawn_client(app: &mut App) -> Entity {
        app.world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id()
    }

    fn register_entity_scope(app: &mut App, lifetime: ScopeLifetime) -> FilterBit {
        app.world_mut()
            .resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    filter_registry.register_scope::<Entity>(world, &mut registry, lifetime)
                })
            })
    }

    fn index(app: &App, client: Entity) -> ClientIndex {
        *app.world().get::<ClientIndex>(client).unwrap()
    }

    fn indices(app: &App, clients: &[Entity]) -> Vec<u32> {
        clients.iter().map(|&client| index(app, client).0).collect()
    }

    fn mappings<const N: usize>(app: &App, clients: [Entity; N]) -> [usize; N] {
        clients.map(|client| app.world().get::<Updates>(client).unwrap().mappings_len())
    }

    fn holders(app: &App, entity: Entity) -> Vec<ClientIndex> {
        app.world().resource::<EntityHolders>().get(entity).to_vec()
    }

    fn remote_count(app: &mut App) -> usize {
        app.world_mut()
            .query_filtered::<(), With<Remote>>()
            .iter(app.world())
            .count()
    }

    fn sorted_remote_values(app: &mut App) -> Vec<u32> {
        let mut query = app.world_mut().query_filtered::<&Value, With<Remote>>();
        let mut values: Vec<_> = query.iter(app.world()).map(|v| v.0).collect();
        values.sort_unstable();
        values
    }

    fn check(app: &mut App) {
        app.world_mut()
            .run_system_once(check_entity_holders)
            .unwrap();
    }

    #[derive(Component, Deserialize, Serialize)]
    struct Value(u32);
}
