mod allow_disabling;
pub(crate) mod entity_holders;
pub mod message;
mod ops;
pub mod related_entities;
pub(super) mod removal_buffer;
pub mod replicated_archetypes;
pub(super) mod replication_messages;
mod replication_query;
pub mod server_tick;
mod spans;
mod tick_changes;
pub mod visibility;

use core::{mem, time::Duration};

use bevy::{
    ecs::{
        archetype::{ArchetypeEntity, Archetypes},
        change_detection::{CheckChangeTicks, Tick},
        entity::{Entities, EntityHashMap, EntityHashSet, EntityLocation},
        entity_disabling::Disabled,
        event::{EntityComponentsTrigger, EntityEvent, EventPattern},
        intern::Interned,
        schedule::ScheduleLabel,
        system::SystemChangeTick,
    },
    platform::collections::HashSet,
    prelude::*,
    tasks::{ComputeTaskPool, TaskPool},
    time::common_conditions::on_timer,
};
use bytes::Buf;
use log::{Level, debug, log_enabled, trace, warn};
use smallvec::SmallVec;

use crate::{
    postcard_utils,
    prelude::*,
    server::{
        replicated_archetypes::{ComponentMetadata, ReplicatedArchetype, ReplicatedArchetypes},
        replication_messages::{mutations::MutationsSplit, serialized_data::ErasedComponent},
        visibility::registry::FilterRegistry,
    },
    shared::{
        backend::channels::ClientChannel,
        message::server_message::message_buffer::MessageBuffer,
        replication::{
            client_ticks::{ClientTicks, EntityTicks},
            receive_markers::ReceiveMarkers,
            registry::{ComponentIndex, FnsId, ReplicationRegistry, ctx::SerializeCtx},
            rules::ReplicationRules,
            storage::ReplicationStorage,
            visibility::VisibilityScope,
        },
    },
};
use allow_disabling::AllowDisabling;
use entity_holders::{ClientIndex, ClientSlots, EntityHolders};
use related_entities::RelatedEntities;
use removal_buffer::RemovalBuffer;
use replication_messages::{
    mutations::Mutations,
    serialized_data::{ComponentRef, SerializedData},
    updates::Updates,
};
use replication_query::ReplicationQuery;
use server_tick::ServerTick;
use tick_changes::{TickChanges, TicksTracked};
use visibility::{
    client_visibility::ClientVisibility,
    filters_mask::FiltersMask,
    grants::{ScopedEntity, VisibilityGrants},
    new_candidate_bits,
};

use ops::{OpsParam, OpsSink, PlanShardsParam, ReplicationOp, forced_shards};
#[cfg(feature = "op_counters")]
pub use ops::{PlanShards, ReplicationOps};
use spans::{PassPhase, pass_span};

pub struct ServerPlugin {
    /// Schedule in which [`ServerTick`] is incremented.
    ///
    /// By default it's set to [`FixedPostUpdate`].
    /// Use [`Self::new`] to avoid calling [`ScheduleLabel::intern`].
    ///
    /// You can also set it to `None` to trigger replication by manually
    /// incrementing [`ServerTick`] or scheduling [`increment_tick`].
    ///
    /// # Examples
    ///
    /// Run every frame.
    ///
    /// ```
    /// use bevy::{ecs::schedule::ScheduleLabel, prelude::*, state::app::StatesPlugin};
    /// use bevy_replicon::prelude::*;
    ///
    /// # let mut app = App::new();
    /// app.add_plugins((
    ///     MinimalPlugins,
    ///     StatesPlugin,
    ///     RepliconPlugins.build().set(ServerPlugin {
    ///         // `ScheduleLabel` needs to be imported to call `intern`.
    ///         tick_schedule: Some(PostUpdate.intern()),
    ///         ..Default::default()
    ///     }),
    /// ));
    /// ```
    pub tick_schedule: Option<Interned<dyn ScheduleLabel>>,

    /// The time after which mutations will be considered lost if an acknowledgment is not received for them.
    ///
    /// In practice mutations will live at least `mutations_timeout`, and at most `2*mutations_timeout`.
    pub mutations_timeout: Duration,

    /// Enables mutate messages tracking.
    ///
    /// Server will start sending mutate messages each tick even if they empty
    /// and include the amount of the messages for each header.
    ///
    /// Client will track the received messages using
    /// [`ServerMutateTicks`](crate::client::server_mutate_ticks::ServerMutateTicks).
    ///
    /// By default set to `false`. Needs to be set by rollback crates to assume that the
    /// entity value didn't change on a tick if all updates were received and
    /// [`ConfirmHistory`](crate::client::confirm_history::ConfirmHistory) don't have this tick confirmed.
    pub track_mutate_messages: bool,
}

impl ServerPlugin {
    /// Creates a plugin with the given [`Self::tick_schedule`].
    pub fn new(tick_schedule: impl ScheduleLabel) -> Self {
        Self {
            tick_schedule: Some(tick_schedule.intern()),
            mutations_timeout: Duration::from_secs(10),
            track_mutate_messages: false,
        }
    }
}

impl Default for ServerPlugin {
    fn default() -> Self {
        Self::new(FixedPostUpdate)
    }
}

/// Server functionality and replication sending.
///
/// Can be disabled for client-only apps.
impl Plugin for ServerPlugin {
    fn build(&self, app: &mut App) {
        #[cfg(feature = "op_counters")]
        app.init_resource::<ReplicationOps>();
        app.init_resource::<DespawnBuffer>()
            .init_resource::<ClientSlots>()
            .init_resource::<EntityHolders>()
            .init_resource::<VisibilityGrants>()
            .init_resource::<RemovalBuffer>()
            .init_resource::<SerializedData>()
            .init_resource::<ServerMessages>()
            .init_resource::<ServerTick>()
            .init_resource::<ServerChangeTick>()
            .init_resource::<TickChanges>()
            .init_resource::<ReplicatedArchetypes>()
            .init_resource::<ReplicationUserdata>()
            .init_resource::<MessageBuffer>()
            .init_resource::<RelatedEntities>()
            .init_resource::<FilterRegistry>()
            .register_required_components::<Replicated, TicksTracked>()
            .register_required_components::<ClientTicks, ClientIndex>()
            .insert_resource(TrackMutateMessages(self.track_mutate_messages))
            .configure_sets(
                PreUpdate,
                (ServerSystems::ReceivePackets, ServerSystems::Receive).chain(),
            )
            .configure_sets(
                PostUpdate,
                (
                    ServerSystems::IncrementTick,
                    ServerSystems::Send,
                    ServerSystems::SendPackets,
                )
                    .chain(),
            )
            .add_observer(handle_connect)
            .add_observer(handle_disconnect)
            .add_observer(check_mutation_ticks)
            .add_observer(mark_reevaluate::<Insert<ClientTicks>>)
            .add_observer(mark_reevaluate::<Insert<ClientVisibility>>)
            .add_observer(mark_reevaluate::<Remove<Disabled>>)
            // Bevy runs the `()` observers only on archetypes with a component observer, hence `Replicated`.
            .add_observer(record_new)
            .add_observer(record_structural::<Add<()>>)
            .add_observer(record_structural::<Remove<()>>)
            .add_observer(buffer_despawn)
            .add_observer(cleanup_unreplicated)
            .add_observer(cleanup_storage)
            .add_systems(
                PreUpdate,
                (
                    receive_acks,
                    cleanup_acks(self.mutations_timeout).run_if(on_timer(self.mutations_timeout)),
                )
                    .chain()
                    .in_set(ServerSystems::Receive)
                    .run_if(in_state(ServerState::Running)),
            )
            .add_systems(OnExit(ServerState::Running), reset)
            .add_systems(
                PostUpdate,
                (
                    visibility::apply_visibility_writes,
                    prepare_messages,
                    collect_despawns,
                    collect_removals,
                    collect_changes,
                    send_messages,
                )
                    .chain()
                    .run_if(resource_changed::<ServerTick>)
                    .in_set(ServerSystems::Send)
                    .run_if(in_state(ServerState::Running)),
            );

        // Registered here instead of on the type because `ClientTicks` lives in `shared`.
        app.world_mut()
            .register_component_hooks::<ClientTicks>()
            .on_remove(entity_holders::release_holdings);
        #[cfg(all(debug_assertions, any(test, feature = "op_counters")))]
        app.add_systems(
            PostUpdate,
            (
                entity_holders::check_entity_holders,
                visibility::grants::check_visibility_grants,
            )
                .after(ServerSystems::Send),
        );

        if let Some(tick_schedule) = self.tick_schedule {
            debug!("using tick schedule `{tick_schedule:?}`");
            app.add_systems(
                tick_schedule,
                increment_tick
                    .in_set(ServerSystems::IncrementTick)
                    .run_if(in_state(ServerState::Running)),
            );
        }

        let auth_method = app.world().resource::<AuthMethod>();
        debug!("using authorization method `{auth_method:?}`");
        match auth_method {
            AuthMethod::ProtocolCheck => {
                app.add_observer(check_protocol);
            }
            AuthMethod::None => {
                app.register_required_components::<ConnectedClient, AuthorizedClient>();
            }
            AuthMethod::Custom => (),
        }

        if log_enabled!(Level::Debug) {
            app.add_systems(OnEnter(ServerState::Running), || debug!("running"))
                .add_systems(OnEnter(ServerState::Stopped), || debug!("stopped"));
        }
    }

    fn finish(&self, app: &mut App) {
        // Multiple rules can include components with the same ID,
        // we collect them here to deduplicate.
        let rules = app.world().resource::<ReplicationRules>();
        let replicated_ids: HashSet<_> = rules
            .iter()
            .flat_map(|rule| &rule.components)
            .map(|component| component.id)
            .collect();

        // Removal observer without any components will trigger on any removal.
        if !replicated_ids.is_empty() {
            let mut remove_observer = Observer::new(buffer_removals);
            for id in replicated_ids {
                remove_observer = remove_observer.with_component(id);
            }
            app.world_mut().spawn(remove_observer);
        }

        app.world_mut()
            .resource_scope(|world, mut messages: Mut<ServerMessages>| {
                let channels = world.resource::<RepliconChannels>();
                messages.setup_client_channels(channels.client_channels().len());
            });
    }
}

fn handle_connect(add: On<Add<ConnectedClient>>, mut message_buffer: ResMut<MessageBuffer>) {
    debug!("client `{}` connected", add.entity);
    message_buffer.exclude_client(add.entity);
}

fn handle_disconnect(remove: On<Remove<ConnectedClient>>, mut messages: ResMut<ServerMessages>) {
    debug!("client `{}` disconnected", remove.entity);
    messages.remove_client(remove.entity);
}

fn check_protocol(
    client_protocol: On<FromClient<ProtocolHash>>,
    mut commands: Commands,
    mut disconnects: MessageWriter<DisconnectRequest>,
    protocol: Res<ProtocolHash>,
) {
    let client = client_protocol
        .client_id
        .entity()
        .expect("protocol hash sent only from clients");

    if **client_protocol == *protocol {
        debug!("marking client `{client}` as authorized");
        commands.entity(client).insert(AuthorizedClient);
    } else {
        debug!(
            "disconnecting client `{client}` due to protocol mismatch (client: `{:?}`, server: `{:?}`)",
            **client_protocol, *protocol
        );
        commands.server_trigger(ToClients {
            targets: SendTargets::Single(client_protocol.client_id),
            message: ProtocolMismatch,
        });
        disconnects.write(DisconnectRequest { client });
    }
}

fn check_mutation_ticks(check: On<CheckChangeTicks>, mut changes: ResMut<TickChanges>) {
    debug!(
        "checking mutation ticks for overflow for {:?}",
        check.present_tick()
    );
    if let Some(last_tick) = &mut changes.last_tick {
        last_tick.check_tick(*check);
    }
}

/// Marks a client for full re-evaluation when it (re)enters the send pass.
///
/// Registered on `Insert<ClientTicks>`, `Insert<ClientVisibility>` and `Remove<Disabled>`:
/// while outside the pass, the client kept its `ClientTicks`, so on readmission it
/// re-evaluates all live replicated entities to send missed mutations, insertions, and spawns
/// without releasing existing holdings.
fn mark_reevaluate<E>(event: On<E>, mut client_pending: Query<&mut ClientPending, Allow<Disabled>>)
where
    E: EventPattern,
    E::Event: EntityEvent + for<'a> Event<Trigger<'a> = EntityComponentsTrigger<'a>>,
{
    // `None` means the entity is being despawned.
    if event.trigger().new_archetype.is_none() {
        return;
    }
    if let Ok(mut pending) = client_pending.get_mut(event.event().event_target()) {
        pending.reevaluate_all = true;
    }
}

/// Records entities that became replicated this tick.
fn record_new(
    add: On<Add<Replicated>>,
    state: Res<State<ServerState>>,
    mut changes: ResMut<TickChanges>,
) {
    if *state == ServerState::Running {
        changes.record_new(add.entity);
    }
}

/// Records replicated entities that gained or lost components this tick.
///
/// Component removals can't be detected by the scan because the component is gone by then;
/// these entities are enumerated so that pending removals can be merged into update messages.
fn record_structural<E>(
    event: On<E>,
    state: Res<State<ServerState>>,
    replicated_archetypes: Res<ReplicatedArchetypes>,
    mut changes: ResMut<TickChanges>,
) where
    E: EventPattern,
    E::Event: EntityEvent + for<'a> Event<Trigger<'a> = EntityComponentsTrigger<'a>>,
{
    if *state != ServerState::Running {
        return;
    }
    if event.trigger().components.is_empty() {
        return;
    }
    // `None` means the entity is being despawned.
    let Some(archetype) = event.trigger().new_archetype else {
        return;
    };
    if archetype.contains(replicated_archetypes.marker_id()) {
        changes.structural.insert(event.event().event_target());
    }
}

/// Increments current server tick which causes the server to replicate this frame.
pub fn increment_tick(mut server_tick: ResMut<ServerTick>) {
    trace!("incrementing `{:?}`", *server_tick);
    server_tick.increment();
}

fn buffer_removals(
    remove: On<Remove<()>>,
    entities: &Entities,
    archetypes: &Archetypes,
    state: Res<State<ServerState>>,
    mut replicated_archetypes: ResMut<ReplicatedArchetypes>,
    rules: Res<ReplicationRules>,
    registry: Option<Res<ReplicationRegistry>>,
    receive_markers: Option<Res<ReceiveMarkers>>,
    mut removals: ResMut<RemovalBuffer>,
) {
    if *state != ServerState::Running {
        return;
    }

    let components = remove.trigger().components;
    if components.contains(&replicated_archetypes.marker_id()) {
        trace!("ignoring removals for despawned `{}`", remove.entity);
        return;
    }

    // Observers can't use run conditions. We return early on the client, but system parameters
    // are validated before the observer runs. Because of this, resources removed during
    // replication receive may not be present, so they need to be optional.
    let registry = registry.expect("registry should always exist on the server");
    let receive_markers =
        receive_markers.expect("receive markers should always exist on the server");

    replicated_archetypes.update(archetypes, &rules, &receive_markers);
    let location = entities.get_spawned(remove.entity).unwrap();
    let Some(archetype) = replicated_archetypes.get(location.archetype_id) else {
        // `Replicated` component is missing.
        trace!(
            "ignoring `{components:?}` removal for non-replicated `{}`",
            remove.entity
        );
        return;
    };

    removals.insert(remove.entity, components, archetype, &registry);
}

fn buffer_despawn(
    despawn: On<Despawn<Replicated>>,
    mut despawn_buffer: ResMut<DespawnBuffer>,
    state: Res<State<ServerState>>,
) {
    if *state == ServerState::Running {
        trace!("buffering despawn of `{}`", despawn.entity);
        despawn_buffer.push(despawn.entity);
    }
}

fn cleanup_unreplicated(
    despawn: On<Despawn<TicksTracked>>,
    state: Res<State<ServerState>>,
    replicated: Query<&Replicated>,
    slots: Res<ClientSlots>,
    mut holders: ResMut<EntityHolders>,
    mut grants: ResMut<VisibilityGrants>,
    mut holders_buffer: Local<Vec<ClientIndex>>,
    mut clients: Query<&mut ClientTicks, Allow<Disabled>>,
) {
    if *state == ServerState::Running && !replicated.contains(despawn.entity) {
        trace!("cleaning up ticks for despawned `{}`", despawn.entity);
        // Highest index first, so each release removes the last holder.
        holders_buffer.extend(holders.get(despawn.entity).iter().rev());
        for index in holders_buffer.drain(..) {
            let mut ticks = clients
                .get_mut(slots.client(index))
                .expect("every holder should have `ClientTicks`");
            holders.release(&mut ticks, index, despawn.entity);
        }
        grants.remove_entity(despawn.entity);
    }
}

fn cleanup_acks(
    mutations_timeout: Duration,
) -> impl FnMut(Query<&mut ClientTicks, Allow<Disabled>>, Res<Time<Real>>) {
    move |mut clients: Query<&mut ClientTicks, Allow<Disabled>>, time: Res<Time<Real>>| {
        let min_timestamp = time.elapsed().saturating_sub(mutations_timeout);
        for mut ticks in &mut clients {
            ticks.cleanup_older_mutations(min_timestamp);
        }
    }
}

fn receive_acks(
    mut messages: ResMut<ServerMessages>,
    mut clients: Query<&mut ClientTicks, Allow<Disabled>>,
) {
    for (client, mut message) in messages.drain_received(ClientChannel::MutationAcks) {
        let Ok(mut ticks) = clients.get_mut(client) else {
            debug!("ignoring acks for disconnected client `{client}`");
            continue;
        };
        while message.has_remaining() {
            match postcard_utils::from_buf(&mut message) {
                Ok(mutate_index) => {
                    ticks.ack_mutate_message(client, mutate_index);
                }
                Err(e) => {
                    debug!("unable to deserialize mutate index from client `{client}`: {e}")
                }
            }
        }
    }
}

fn prepare_messages(
    change_tick: SystemChangeTick,
    mut related_entities: ResMut<RelatedEntities>,
    mut server_change_tick: ResMut<ServerChangeTick>,
    clients: Query<(&mut Updates, &mut Mutations)>,
    mut client_pending: Query<&mut ClientPending, Allow<Disabled>>,
    mut ops: OpsParam,
) {
    ops.begin_send_pass();
    **server_change_tick = change_tick.this_run();
    related_entities.rebuild_graphs();

    // Unheld dedup markers live only for one pass; entries are recorded again
    // as candidate pairs are evaluated.
    for mut pending in &mut client_pending {
        pending.planned_unheld.clear();
    }

    for (mut updates, mut mutations) in clients {
        updates.clear();
        mutations.reset(related_entities.graphs_count());
    }
}

/// Collect entity despawns from this tick into update messages.
fn collect_despawns(
    registry: Res<FilterRegistry>,
    mut despawn_buffer: ResMut<DespawnBuffer>,
    slots: Res<ClientSlots>,
    mut holders: ResMut<EntityHolders>,
    mut grants: ResMut<VisibilityGrants>,
    mut holders_buffer: Local<Vec<ClientIndex>>,
    mut despawned_entities: Local<Vec<Entity>>,
    mut clients: Query<(
        Entity,
        &mut Updates,
        &mut ClientTicks,
        &mut PriorityMap,
        Option<&mut ClientVisibility>,
        &mut DeferredUpdates,
        Has<Disabled>,
        &ClientIndex,
    )>,
    mut ops: OpsParam,
) {
    for (client, mut message, .., visibility, mut deferred, disabled, _) in &mut clients {
        if disabled || visibility.is_none() {
            continue;
        }
        for entity in deferred.despawns.drain(..) {
            trace!("writing deferred despawn for `{entity}` for client `{client}`");
            message.add_despawn(entity);
        }
    }

    despawned_entities.clear();
    for entity in despawn_buffer.drain(..) {
        despawned_entities.push(entity);
        // Highest index first, so each release removes the last holder.
        holders_buffer.extend(holders.get(entity).iter().rev());
        let mut scope = None;
        for index in holders_buffer.drain(..) {
            let Ok((
                client,
                mut message,
                mut ticks,
                _priority,
                visibility,
                mut deferred,
                disabled,
                _,
            )) = clients.get_mut(slots.client(index))
            else {
                continue;
            };
            ops.record(ReplicationOp::PairEvaluation, 1);
            let hidden_lifetime = visibility.as_ref().and_then(|_| {
                let scope = *scope.get_or_insert_with(|| {
                    ops.record(ReplicationOp::VisibilityLookup, 1);
                    grants.scope(entity)
                });
                scope
                    .map_or_default(|scoped| scoped.hidden(client))
                    .hidden_entity_lifetime(&registry)
            });
            ops.record(ReplicationOp::ClientTicksLookup, 1);
            if holders.release(&mut ticks, index, entity).is_some()
                && hidden_lifetime.is_none_or(|l| l == ScopeLifetime::WhileVisible)
            {
                // Write despawn only if the entity was previously sent because spawn and
                // despawn could happen during the same tick. A hidden `WhileVisible` entity
                // still needs its pending visibility-loss despawn. Longer lifetimes
                // intentionally retain hidden entities. Clients outside the send pass
                // (`Disabled` or without `ClientVisibility`) receive the despawn on readmission.
                if disabled || visibility.is_none() {
                    trace!("deferring despawn for `{entity}` for client `{client}`");
                    deferred.despawns.push(entity);
                } else {
                    trace!("writing despawn for `{entity}` for client `{client}`");
                    message.add_despawn(entity);
                }
            }
            if let Some(mut visibility) = visibility {
                visibility.remove_despawned(entity);
            }
        }

        let cleaned = grants.remove_entity(entity);
        ops.record(ReplicationOp::GrantCleanup, cleaned);
    }

    if !despawned_entities.is_empty() {
        for (.., mut priority, _, _, _, _) in &mut clients {
            if priority.is_empty() {
                continue;
            }
            for entity in &*despawned_entities {
                if priority.contains_key(entity) {
                    priority.remove(entity);
                }
            }
        }
        despawned_entities.clear();
    }

    for (client, mut message, mut ticks, mut priority, visibility, _, disabled, &index) in clients {
        let (false, Some(visibility)) = (disabled, visibility) else {
            continue;
        };
        for (entity, filter_mask) in visibility.iter_lost() {
            ops.record(ReplicationOp::PairEvaluation, 1);
            // Skip visibility changes that hide only components.
            if !filter_mask.hides_entity(&registry, ScopeLifetime::WhileVisible) {
                continue;
            }

            ops.record(ReplicationOp::ClientTicksLookup, 1);
            if holders.release(&mut ticks, index, entity).is_some() {
                trace!("writing visibility lost for `{entity}` for client `{client}`");
                message.add_despawn(entity);
            }
            priority.remove(&entity);
        }
    }
}

/// Collects component removals from this tick into update messages.
///
/// The removal buffer will be cleaned later in [`collect_changes`].
fn collect_removals(
    archetypes: &Archetypes,
    entities: &Entities,
    removal_buffer: Res<RemovalBuffer>,
    rules: Res<ReplicationRules>,
    receive_markers: Res<ReceiveMarkers>,
    registry: Res<ReplicationRegistry>,
    filter_registry: Res<FilterRegistry>,
    mut replicated_archetypes: ResMut<ReplicatedArchetypes>,
    slots: Res<ClientSlots>,
    holders: Res<EntityHolders>,
    grants: Res<VisibilityGrants>,
    mut lost_buffer: Local<Vec<ComponentIndex>>,
    mut clients: Query<(
        Entity,
        &mut Updates,
        &mut ClientTicks,
        Option<&mut ClientVisibility>,
        &mut DeferredUpdates,
        Has<Disabled>,
    )>,
    mut ops: OpsParam,
) {
    replicated_archetypes.update(archetypes, &rules, &receive_markers);

    for (client, mut message, ticks, visibility, mut deferred, disabled) in &mut clients {
        if disabled || visibility.is_none() {
            continue;
        }
        for (entity, fns_ids) in deferred.removals.drain() {
            ops.record(ReplicationOp::PairEvaluation, 1);
            ops.record(ReplicationOp::ClientTicksLookup, 1);
            if !ticks.holds(entity) {
                // Despawned or lost visibility while the client was outside the pass.
                continue;
            }
            message.start_entity_removals();
            message.add_removals_entity(entity);
            for fns_id in fns_ids {
                trace!(
                    "writing deferred `{fns_id:?}` removal for `{entity}` for client `{client}`"
                );
                message.add_removal(fns_id);
            }
        }
    }

    for (&entity, remove_ids) in removal_buffer.iter() {
        let mut scope = None;
        for &index in holders.get(entity) {
            let Ok((client, mut message, mut ticks, visibility, mut deferred, disabled)) =
                clients.get_mut(slots.client(index))
            else {
                continue;
            };
            ops.record(ReplicationOp::PairEvaluation, 1);
            let mask = visibility
                .as_ref()
                .map(|_| {
                    let scope = *scope.get_or_insert_with(|| {
                        ops.record(ReplicationOp::VisibilityLookup, 1);
                        grants.scope(entity)
                    });
                    scope.map_or_default(|scoped| scoped.hidden(client))
                })
                .unwrap_or_default();
            ops.record(ReplicationOp::ClientTicksLookup, 1);

            // Only send removals for components that were previously sent
            // because insertion and removal could happen during the same tick.
            // If the entity was despawned or lost visibility, it was removed
            // from ticks earlier during despawn collection.
            let Some(entity_ticks) = ticks.entity_ticks_mut(entity) else {
                continue;
            };

            message.start_entity_removals();
            for &(component_index, fns_id) in remove_ids {
                if mask
                    .hidden_component_lifetime(&filter_registry, component_index)
                    .is_some()
                {
                    // Ignore hidden entities.
                    continue;
                }
                if !entity_ticks.components.contains(component_index) {
                    continue;
                }

                // Clients outside the send pass (`Disabled` or without `ClientVisibility`)
                // receive the removal on readmission.
                if disabled || visibility.is_none() {
                    trace!("deferring `{fns_id:?}` removal for `{entity}` for client `{client}`");
                    deferred.removals.entry(entity).or_default().push(fns_id);
                } else {
                    trace!("writing `{fns_id:?}` removal for `{entity}` for client `{client}`");
                    if !message.removals_entity_added() {
                        message.add_removals_entity(entity);
                    }
                    message.add_removal(fns_id);
                }
                entity_ticks.remove_component(component_index);
            }
        }
    }

    for (client, mut message, mut ticks, visibility, _, disabled) in &mut clients {
        let (false, Some(mut visibility)) = (disabled, visibility) else {
            continue;
        };
        for (entity, filter_mask) in visibility.drain_lost() {
            ops.record(ReplicationOp::PairEvaluation, 1);
            if filter_mask.hides_entity(&filter_registry, ScopeLifetime::WhileVisible) {
                // Was processed earlier during collecting despawns.
                continue;
            }
            ops.record(ReplicationOp::ClientTicksLookup, 1);
            let Some(entity_ticks) = ticks.entity_ticks_mut(entity) else {
                // The client didn't see this entity.
                continue;
            };
            let Ok(location) = entities.get_spawned(entity) else {
                warn!(
                    "`{entity}` was despawned after despawn processing but before sending, \
                     so the despawn will be sent on the next tick; \
                     consider ordering your despawn before `{:?}`",
                    ServerSystems::Send
                );
                continue;
            };
            let archetype = replicated_archetypes
                .get(location.archetype_id)
                .unwrap_or_else(|| {
                    panic!("`{entity}` should be replicated because the client knows about it")
                });

            message.start_entity_removals();

            // Writes a removal for a lost component and drops it from the client's ticks.
            let mut write_lost = |component_index, entity_ticks: &mut EntityTicks| {
                let &(id, _) = registry.get_by_index(component_index).unwrap_or_else(|| {
                    panic!("`{component_index:?}` should've been registered to be marked as lost")
                });
                let rule = archetype.find_rule(id).unwrap_or_else(|| {
                    panic!("`{id:?}` should match a rule since the client knows about it")
                });

                trace!(
                    "writing `{:?}` lost for `{entity}` for client `{client}`",
                    rule.fns_id
                );
                if !message.removals_entity_added() {
                    message.add_removals_entity(entity);
                }
                message.add_removal(rule.fns_id);
                entity_ticks.remove_component(component_index);
            };

            for scope in filter_mask.scopes(&filter_registry, ScopeLifetime::WhileVisible) {
                match scope {
                    VisibilityScope::Entity => {
                        unreachable!("entity filters are processed during despawn collection")
                    }
                    VisibilityScope::Components(mask) => {
                        for component_index in mask.iter() {
                            if entity_ticks.components.contains(component_index) {
                                write_lost(component_index, entity_ticks);
                            }
                        }
                    }
                    VisibilityScope::AllExcept(mask) => {
                        // Buffered to release the borrow before removing.
                        lost_buffer.extend(
                            entity_ticks
                                .components
                                .iter()
                                .filter(|&component_index| !mask.contains(component_index)),
                        );
                        for component_index in lost_buffer.drain(..) {
                            write_lost(component_index, entity_ticks);
                        }
                    }
                }
            }
        }
    }
}

/// Sentinel stored in `positions` for a slot without a client in the current send pass.
const OUTSIDE_PASS: u32 = u32::MAX;

/// How a pair's allow-list entry is obtained inside [`plan_pair`].
enum ScopeResolution<'a> {
    /// Per-entity sources: resolved once per planning shard that routes a candidate client,
    /// counted once per source entity when the sources are built.
    Resolved(Option<&'a ScopedEntity>),
    /// Per-client sources: resolved per pair after deduplication.
    Unresolved,
}

impl ScopeResolution<'_> {
    /// Returns the hidden mask for `client`, counting one
    /// [`ReplicationOp::VisibilityLookup`] only for [`ScopeResolution::Unresolved`].
    fn hidden(
        &self,
        ctx: &PlanCtx,
        ops: &mut OpsSink,
        entity: Entity,
        client: Entity,
    ) -> FiltersMask {
        match self {
            Self::Resolved(scoped) => scoped.map_or_default(|scoped| scoped.hidden(client)),
            Self::Unresolved => {
                ops.record(ReplicationOp::VisibilityLookup, 1);
                ctx.grants.hidden(entity, client)
            }
        }
    }
}

/// Plans and serializes component changes from this tick into update and mutate messages since the last entity tick.
///
/// Instead of testing every replicated entity against every client, the pass enumerates
/// candidate `(entity, client)` pairs:
///
/// 1. The scan fills [`TickChanges::changed`] and per-component change ticks in
///    [`TicksTracked`]; structural observers fill [`TickChanges::structural`] and
///    [`TickChanges::new`] between passes.
/// 2. Per-client sources enumerate pairs for each client in the pass: re-evaluations
///    ([`ClientPending::reevaluate_all`]), visibility changes
///    ([`ClientVisibility::changed`]), and unacknowledged mutations
///    ([`ClientPending::entities`]).
/// 3. Per-entity sources enumerate `changed` and `structural` entities against their
///    [`EntityHolders`] and `new` entities against their candidate clients (see
///    [`new_candidate_bits`]).
///
/// Each pair is deduplicated via [`EntityTicks::visited`] or [`ClientPending::planned_unheld`]
/// and evaluated once by [`plan_pair`]. Steps 2 and 3 write only the evaluated client, so
/// [`plan_pass`] splits the clients into shards planned in parallel on the [`ComputeTaskPool`].
/// Planning finishes with [`serialize_changes`] inside the same system so entities, archetypes,
/// and components cannot change before serialization.
fn collect_changes(
    (archetypes, entities): (&Archetypes, &Entities),
    query: ReplicationQuery,
    (server_tick, change_tick): (Res<ServerTick>, Res<ServerChangeTick>),
    (registry, type_registry, filter_registry): (
        Res<ReplicationRegistry>,
        Res<AppTypeRegistry>,
        Res<FilterRegistry>,
    ),
    (related_entities, rules, receive_markers, grants): (
        Res<RelatedEntities>,
        Res<ReplicationRules>,
        Res<ReceiveMarkers>,
        Res<VisibilityGrants>,
    ),
    (mut replicated_archetypes, mut removal_buffer, mut replication_storage, mut serialized): (
        ResMut<ReplicatedArchetypes>,
        ResMut<RemovalBuffer>,
        ResMut<ReplicationStorage>,
        ResMut<SerializedData>,
    ),
    (mut changes, mut holders): (ResMut<TickChanges>, ResMut<EntityHolders>),
    (slots, signatures, client_indices, tracked, mut ops, plan_shards): (
        Res<ClientSlots>,
        Query<&Signature>,
        Query<'_, '_, &'static ClientIndex>,
        Query<'_, '_, &'static mut TicksTracked, AllowDisabling>,
        OpsParam,
        PlanShardsParam,
    ),
    mut clients: Query<ClientData>,
    (
        mut indices_buffer,
        mut plan_buffers,
        mut positions,
        mut sources,
        mut seen,
        mut planned_entities,
        mut entity_order,
        mut failed_entities,
    ): (
        Local<Vec<ClientIndex>>,
        Local<Vec<PlanBuffers>>,
        Local<Vec<u32>>,
        Local<Vec<SourceEntity>>,
        Local<EntityHashSet>,
        Local<EntityHashMap<SmallVec<[ComponentRef; 4]>>>,
        Local<Vec<Entity>>,
        Local<EntityHashSet>,
    ),
) -> Result<()> {
    let mut tracked = tracked;
    let scan_span = pass_span(PassPhase::Scan);
    replicated_archetypes.update(archetypes, &rules, &receive_markers);
    removal_buffer.clear();

    // The scan records this pass's delta: which entities changed and the server tick at which
    // each component was last seen changing. Before the first scan every replicated entity is
    // treated as new.
    changes.changed.clear();
    let mut component_storages: SmallVec<[ComponentMetadata; 8]> = SmallVec::new();
    for replicated_archetype in replicated_archetypes.iter() {
        // SAFETY: all IDs from replicated archetypes obtained from real archetypes.
        let archetype = unsafe { archetypes.get(replicated_archetype.id).unwrap_unchecked() };

        component_storages.clear();
        component_storages
            .extend(replicated_archetype.iter_components(archetype, &query, &registry));

        let Some(last_tick) = changes.last_tick else {
            changes
                .new
                .extend(archetype.entities().iter().map(|entity| entity.id()));
            continue;
        };
        for entity in archetype.entities() {
            ops.record(ReplicationOp::ScannedEntity, 1);
            let mut components = component_storages.iter();
            let Some(first_changed) = components.find(|component| {
                // SAFETY: entity belongs to the archetype this storage was resolved for.
                let (_, ticks) = unsafe { component.storage.get(entity.id(), entity.table_row()) };
                ticks.is_changed(last_tick, **change_tick)
            }) else {
                continue;
            };
            let mut entity_tracked = tracked
                .get_mut(entity.id())
                .expect("replicated entities always have `TicksTracked`");
            entity_tracked.record_changed(first_changed.component_index, **server_tick);
            for component in components {
                // SAFETY: entity belongs to the archetype this storage was resolved for.
                let (_, ticks) = unsafe { component.storage.get(entity.id(), entity.table_row()) };
                if ticks.is_changed(last_tick, **change_tick) {
                    entity_tracked.record_changed(component.component_index, **server_tick);
                }
            }
            changes.changed.push(entity.id());
        }
    }
    scan_span.exit();

    let sources_span = pass_span(PassPhase::Sources);
    // Entities re-entering replication may still be held from before they left: the
    // scan never saw changes made while they were un-replicated. Drain `pending_release`
    // so stale holdings are released once per re-entry. `collect_removals` already ran,
    // so buffered removals reached the holders first.
    for entity in changes.pending_release.drain() {
        // Highest index first, so each release removes the last holder.
        indices_buffer.extend(holders.get(entity).iter().rev());
        for index in indices_buffer.drain(..) {
            let Ok((_, _, _, mut ticks, _, _, _, _)) = clients.get_mut(slots.client(index)) else {
                continue;
            };
            holders.release(&mut ticks, index, entity);
        }
    }

    // `Archetypes` is not `Sync` (archetype edges hold non-`Sync` required component
    // constructors), so planning tasks get the entity lists instead.
    let replicated_entities: Vec<_> = replicated_archetypes
        .iter()
        .map(|replicated_archetype| {
            // SAFETY: all IDs from replicated archetypes obtained from real archetypes.
            unsafe { archetypes.get(replicated_archetype.id).unwrap_unchecked() }.entities()
        })
        .collect();

    let pass = changes.begin_pass();
    let ctx = PlanCtx {
        entities,
        replicated_entities: &replicated_entities,
        query: &query,
        registry: &registry,
        filter_registry: &filter_registry,
        grants: &grants,
        related_entities: &related_entities,
        replicated_archetypes: &replicated_archetypes,
        tracked: &tracked,
        server_tick: **server_tick,
        pass,
    };

    let mut pass_items: Vec<_> = clients.iter_mut().collect();
    pass_items.sort_unstable_by_key(client_index);

    positions.clear();
    positions.resize(slots.slot_count(), OUTSIDE_PASS);
    for (pos, item) in pass_items.iter().enumerate() {
        positions[client_index(item).as_usize()] = pos as u32;
    }

    // Per-entity sources: changed and structural entities, and new entities. Resolved once here
    // so every shard sees the same order.
    sources.clear();
    if !pass_items.is_empty() {
        seen.clear();
        for entity in changes
            .changed
            .iter()
            .chain(&changes.structural)
            .chain(&changes.new)
            .copied()
        {
            if !seen.insert(entity) {
                continue;
            }
            let Some((location, _)) = ctx.resolve(entity) else {
                continue;
            };
            let is_new = changes.new.contains(&entity);
            // Counted here, once per source that has a candidate client, so the count does not
            // depend on how the clients are sharded: new sources always resolve their allow-list
            // entry, other sources only when a holder is in the pass.
            if cfg!(feature = "op_counters")
                && (is_new
                    || holders
                        .get(entity)
                        .iter()
                        .any(|index| positions[index.as_usize()] != OUTSIDE_PASS))
            {
                ops.record(ReplicationOp::VisibilityLookup, 1);
            }
            sources.push(SourceEntity {
                entity,
                location,
                is_new,
            });
        }
    }

    let pass_sources = PassSources {
        sources: &sources,
        positions: &positions,
        holders: &holders,
        slots: &slots,
        client_indices: &client_indices,
    };
    sources_span.exit();

    let plan_span = pass_span(PassPhase::Plan);
    let pool = ComputeTaskPool::try_get().map(|pool| &**pool);
    let forced = forced_shards(&plan_shards);
    debug_assert!(
        forced.is_none() || pool.is_some(),
        "`PlanShards` needs a `ComputeTaskPool` to shard the send pass",
    );
    let shards = forced.unwrap_or_else(|| pool.map_or(1, TaskPool::thread_num));
    plan_pass(
        &ctx,
        &mut ops,
        &signatures,
        &pass_sources,
        &mut pass_items,
        &mut plan_buffers,
        pool.map(|pool| (pool, shards)),
    );

    drop(pass_items);

    changes.end_pass(**change_tick);
    plan_span.exit();

    // Planning and serialization run inside one system, so planned entities, archetypes,
    // and components cannot change in between.
    serialize_changes(
        archetypes,
        entities,
        &query,
        **server_tick,
        &registry,
        &type_registry,
        &replicated_archetypes,
        &mut replication_storage,
        &mut serialized,
        &mut ops,
        &mut clients,
        &mut planned_entities,
        &mut entity_order,
        &mut failed_entities,
    )
}

/// Plans every client of the pass.
///
/// With `sharding`, the clients are split into that many contiguous runs (fewer when there are
/// fewer clients), each planned by one task of a [`TaskPool::scope`] on that pool. Without it, or
/// when one run would hold every client, the pass is planned on this thread.
///
/// Each shard writes only its own clients, its own [`PlanBuffers`], and its own [`OpsSink`],
/// merged into `ops` after the scope. Each client sees the same [`plan_pair`] calls in the same
/// order for any shard count, so the planned messages do not depend on it.
fn plan_pass(
    ctx: &PlanCtx,
    ops: &mut OpsSink,
    signatures: &Query<&Signature>,
    pass_sources: &PassSources,
    pass_items: &mut [ClientItem],
    buffers: &mut Vec<PlanBuffers>,
    sharding: Option<(&TaskPool, usize)>,
) {
    let Some((pool, shard_len)) = sharding
        .map(|(pool, shards)| (pool, pass_items.len().div_ceil(shards.max(1))))
        .filter(|&(_, shard_len)| shard_len < pass_items.len())
    else {
        buffers.resize_with(1, Default::default);
        let shard = PlanShard {
            items: pass_items,
            offset: 0,
            next_first: None,
            buffers: &mut buffers[0],
        };
        plan_shard(ctx, ops, signatures, pass_sources, shard);
        ops.record_plan_shards(1);
        return;
    };

    buffers.resize_with(pass_items.len().div_ceil(shard_len), Default::default);
    let shard_ops = pool.scope(|scope| {
        let mut chunks = pass_items
            .chunks_mut(shard_len)
            .zip(buffers.iter_mut())
            .peekable();
        let mut offset = 0;
        while let Some((items, buffers)) = chunks.next() {
            let shard = PlanShard {
                offset,
                next_first: chunks.peek().map(|(next, _)| client_index(&next[0])),
                items,
                buffers,
            };
            offset += shard.items.len();
            scope.spawn(async move {
                let mut ops = OpsSink::default();
                plan_shard(ctx, &mut ops, signatures, pass_sources, shard);
                ops
            });
        }
    });
    for shard_ops in &shard_ops {
        ops.accumulate(shard_ops);
    }
    ops.record_plan_shards(shard_ops.len());
}

/// Plans one shard: per-client sources of its clients, then the per-entity sources routed to them.
fn plan_shard(
    ctx: &PlanCtx,
    ops: &mut OpsSink,
    signatures: &Query<&Signature>,
    pass_sources: &PassSources,
    shard: PlanShard,
) {
    // Per-client sources: re-evaluations, visibility changes, and unacknowledged mutations.
    for item in shard.items.iter_mut() {
        let mut pass = ClientPass::new(item);
        collect_client_sources(
            ctx,
            ops,
            signatures,
            &mut pass,
            &mut shard.buffers.entities,
            &mut shard.buffers.pending,
        );
    }

    // Per-entity sources: changed and structural entities against their holders, and new
    // entities against their candidate clients. Their allow-list lookups were counted when
    // `sources` was built.
    let shard_positions = shard.offset..shard.offset + shard.items.len();
    for source in pass_sources.sources {
        let replicated_archetype = ctx
            .replicated_archetypes
            .get(source.location.archetype_id)
            .expect("resolved source should have a replicated archetype");
        if source.is_new {
            let scope = ctx.grants.scope(source.entity);
            // `None` from `new_candidate_bits`: every client in the shard; otherwise the
            // granted clients that are in the shard.
            let candidates = scope.zip(new_candidate_bits(scope, ctx.filter_registry));
            let all = candidates
                .is_none()
                .then_some(0..shard.items.len())
                .into_iter()
                .flatten();
            let granted = candidates
                .into_iter()
                .flat_map(|(scoped, bits)| scoped.granted_any(bits))
                .filter_map(|client| {
                    let index = pass_sources.client_indices.get(client).ok()?;
                    // `OUTSIDE_PASS` is never inside the shard's positions.
                    let pos = pass_sources.positions[index.as_usize()] as usize;
                    shard_positions.contains(&pos).then(|| pos - shard.offset)
                });
            for local in all.chain(granted) {
                let mut pass = ClientPass::new(&mut shard.items[local]);
                plan_pair(
                    ctx,
                    ops,
                    signatures,
                    source.entity,
                    source.location,
                    replicated_archetype,
                    ScopeResolution::Resolved(scope),
                    &mut pass,
                );
            }
        } else {
            let mut scope = None;
            for &index in shard.holders(pass_sources.holders.get(source.entity)) {
                let pos = pass_sources.positions[index.as_usize()];
                if pos == OUTSIDE_PASS {
                    debug_assert!(
                        pass_sources.slots.is_occupied(index),
                        "`{index:?}` should belong to a client holding entities",
                    );
                    ops.record(ReplicationOp::OutsidePassHolder, 1);
                    continue;
                }
                let scope = *scope.get_or_insert_with(|| ctx.grants.scope(source.entity));
                let mut pass = ClientPass::new(&mut shard.items[pos as usize - shard.offset]);
                plan_pair(
                    ctx,
                    ops,
                    signatures,
                    source.entity,
                    source.location,
                    replicated_archetype,
                    ScopeResolution::Resolved(scope),
                    &mut pass,
                );
            }
        }
    }
}

/// Enumerates and evaluates per-client candidate sources.
fn collect_client_sources(
    ctx: &PlanCtx,
    ops: &mut OpsSink,
    signatures: &Query<&Signature>,
    pass: &mut ClientPass,
    entities_buffer: &mut Vec<Entity>,
    pending_buffer: &mut Vec<Entity>,
) {
    // Swap out the previous pass's pending list before running per-client sources so
    // pairs newly pushed into `pass.pending.entities` by re-evaluation or visibility
    // evaluation are preserved for the next pass instead of being consumed and skipped as visited.
    pending_buffer.clear();
    mem::swap(&mut pass.pending.entities, pending_buffer);

    if pass.pending.reevaluate_all {
        for &archetype_entities in ctx.replicated_entities {
            for archetype_entity in archetype_entities {
                let entity = archetype_entity.id();
                let Some((location, resolved_archetype)) = ctx.resolve(entity) else {
                    continue;
                };
                plan_pair(
                    ctx,
                    ops,
                    signatures,
                    entity,
                    location,
                    resolved_archetype,
                    ScopeResolution::Unresolved,
                    pass,
                );
            }
        }
        pass.pending.reevaluate_all = false;
        pass.visibility.changed.clear();
        pending_buffer.clear();
    } else {
        entities_buffer.clear();
        entities_buffer.extend(pass.visibility.changed.drain());
        for &entity in entities_buffer.iter() {
            let Some((location, replicated_archetype)) = ctx.resolve(entity) else {
                continue;
            };
            plan_pair(
                ctx,
                ops,
                signatures,
                entity,
                location,
                replicated_archetype,
                ScopeResolution::Unresolved,
                pass,
            );
        }
        entities_buffer.clear();

        for &entity in pending_buffer.iter() {
            let Some((location, replicated_archetype)) = ctx.resolve(entity) else {
                continue;
            };
            plan_pair(
                ctx,
                ops,
                signatures,
                entity,
                location,
                replicated_archetype,
                ScopeResolution::Unresolved,
                pass,
            );
        }
        pending_buffer.clear();
    }
}

/// Candidate entity resolved once for the per-entity phase of [`collect_changes`].
struct SourceEntity {
    entity: Entity,
    location: EntityLocation,
    is_new: bool,
}

/// Per-entity sources of one pass and the lookups that route them to clients, shared by every
/// [`PlanShard`].
struct PassSources<'a, 'w, 's> {
    sources: &'a [SourceEntity],
    /// Position in the pass by [`ClientIndex`], or [`OUTSIDE_PASS`].
    positions: &'a [u32],
    holders: &'a EntityHolders,
    slots: &'a ClientSlots,
    client_indices: &'a Query<'w, 's, &'static ClientIndex>,
}

/// Contiguous run of the pass clients, sorted by [`ClientIndex`], planned by one task of
/// [`plan_pass`].
struct PlanShard<'s, 'w> {
    items: &'s mut [ClientItem<'w>],
    /// Position of the first item in the pass.
    offset: usize,
    /// [`ClientIndex`] of the next shard's first client; `None` for the last shard.
    next_first: Option<ClientIndex>,
    buffers: &'s mut PlanBuffers,
}

impl PlanShard<'_, '_> {
    /// Returns the part of an entity's sorted holders that this shard routes.
    ///
    /// The shard routes indices from its first client up to the next shard's first client, with
    /// no lower bound for the first shard and no upper bound for the last, so every holder,
    /// including one outside the pass, belongs to exactly one shard.
    fn holders<'h>(&self, holders: &'h [ClientIndex]) -> &'h [ClientIndex] {
        let start = if self.offset == 0 {
            0
        } else {
            let first = client_index(&self.items[0]);
            holders.partition_point(|&index| index < first)
        };
        let end = self.next_first.map_or(holders.len(), |next| {
            holders.partition_point(|&index| index < next)
        });
        &holders[start..end]
    }
}

/// Scratch buffers of one planning shard, kept between passes.
#[derive(Default)]
struct PlanBuffers {
    entities: Vec<Entity>,
    pending: Vec<Entity>,
}

/// Client components borrowed for [`collect_changes`].
type ClientData = (
    Entity,
    &'static mut Updates,
    &'static mut Mutations,
    &'static mut ClientTicks,
    &'static mut PriorityMap,
    &'static mut ClientVisibility,
    &'static mut ClientPending,
    &'static ClientIndex,
);

/// Query item of [`ClientData`].
type ClientItem<'a> = (
    Entity,
    Mut<'a, Updates>,
    Mut<'a, Mutations>,
    Mut<'a, ClientTicks>,
    Mut<'a, PriorityMap>,
    Mut<'a, ClientVisibility>,
    Mut<'a, ClientPending>,
    &'a ClientIndex,
);

/// Returns the [`ClientIndex`] of a [`ClientItem`].
fn client_index(item: &ClientItem) -> ClientIndex {
    *item.7
}

/// A client's replication state borrowed from one client's query item for that client's planning
/// in [`collect_changes`].
///
/// Stores `&mut` via `bypass_change_detection` so cached query items can be reborrowed across
/// pairs without triggering change detection. Nothing queries `Changed` on these internal
/// client replication components, so change-detection tracking is not needed.
struct ClientPass<'a> {
    entity: Entity,
    updates: &'a mut Updates,
    mutations: &'a mut Mutations,
    ticks: &'a mut ClientTicks,
    priority_map: &'a mut PriorityMap,
    visibility: &'a mut ClientVisibility,
    pending: &'a mut ClientPending,
}

impl<'a> ClientPass<'a> {
    fn new(
        (entity, updates, mutations, ticks, priority_map, visibility, pending, _): &'a mut ClientItem<'_>,
    ) -> Self {
        Self {
            entity: *entity,
            updates: updates.bypass_change_detection(),
            mutations: mutations.bypass_change_detection(),
            ticks: ticks.bypass_change_detection(),
            priority_map: priority_map.bypass_change_detection(),
            visibility: visibility.bypass_change_detection(),
            pending: pending.bypass_change_detection(),
        }
    }
}

/// Read-only state shared by every [`plan_pair`] call of one [`collect_changes`] pass.
///
/// Holds only shared references, so planning tasks can share it while each writes its own
/// [`OpsSink`].
struct PlanCtx<'w, 's, 'tw, 'ts, 'a> {
    entities: &'a Entities,
    /// Entities of each replicated archetype, in [`ReplicatedArchetypes`] order.
    replicated_entities: &'a [&'a [ArchetypeEntity]],
    query: &'a ReplicationQuery<'w, 's>,
    registry: &'a ReplicationRegistry,
    filter_registry: &'a FilterRegistry,
    grants: &'a VisibilityGrants,
    related_entities: &'a RelatedEntities,
    replicated_archetypes: &'a ReplicatedArchetypes,
    tracked: &'a Query<'tw, 'ts, &'static mut TicksTracked, AllowDisabling>,
    server_tick: RepliconTick,
    pass: u64,
}

impl<'a> PlanCtx<'_, '_, '_, '_, 'a> {
    /// Resolves a spawned replicated entity's location and replicated archetype, or `None`
    /// when the entity is despawned or no longer replicated.
    fn resolve(&self, entity: Entity) -> Option<(EntityLocation, &'a ReplicatedArchetype)> {
        let location = self.entities.get_spawned(entity).ok()?;
        let replicated_archetype = self.replicated_archetypes.get(location.archetype_id)?;
        Some((location, replicated_archetype))
    }
}

/// Evaluates one `(entity, client)` pair and records its planned insertion, mutation,
/// mapping, and tick-update references, deduplicated across candidate sources by
/// [`EntityTicks::visited`] for held entities and [`ClientPending::planned_unheld`] for unheld ones.
fn plan_pair(
    ctx: &PlanCtx,
    ops: &mut OpsSink,
    signatures: &Query<&Signature>,
    entity: Entity,
    location: EntityLocation,
    replicated_archetype: &ReplicatedArchetype,
    scope: ScopeResolution,
    pass: &mut ClientPass,
) {
    ops.record(ReplicationOp::PairEvaluation, 1);
    ops.record(ReplicationOp::ClientTicksLookup, 1);
    match pass.ticks.entity_ticks_mut(entity) {
        Some(entity_ticks) => {
            if entity_ticks.visited == ctx.pass {
                return;
            }
            entity_ticks.visited = ctx.pass;
        }
        None => {
            if !pass.pending.planned_unheld.insert(entity) {
                return;
            }
        }
    }

    pass.updates.start_entity_changes();
    pass.mutations.start_entity();

    plan_pair_components(
        ctx,
        ops,
        signatures,
        entity,
        location,
        replicated_archetype,
        scope,
        pass,
    );
}

fn plan_pair_components(
    ctx: &PlanCtx,
    ops: &mut OpsSink,
    signatures: &Query<&Signature>,
    entity: Entity,
    location: EntityLocation,
    replicated_archetype: &ReplicatedArchetype,
    scope: ScopeResolution,
    pass: &mut ClientPass,
) {
    let mask = scope.hidden(ctx, ops, entity, pass.entity);
    let hidden_lifetime = mask.hidden_entity_lifetime(ctx.filter_registry);
    if hidden_lifetime == Some(ScopeLifetime::WhileVisible) {
        return;
    }

    let mut needs_pending = false;
    let (new_for_client, has_removals) = {
        let entity_ticks = pass.ticks.entity_ticks(entity);
        let new_for_client = entity_ticks.is_none();
        let has_removals = entity_ticks.is_some_and(|ticks| ticks.has_removals);

        // Insertions must bypass mutation priority to keep entity updates atomic.
        // Detect them up front so component order can't cause mutations to be skipped.
        if let Some(entity_ticks) = entity_ticks
            && replicated_archetype.components.iter().any(|&(rule, _)| {
                let (component_index, ..) = ctx.registry.get(rule.fns_id);
                !entity_ticks.components.contains(component_index)
                    && mask
                        .hidden_component_lifetime(ctx.filter_registry, component_index)
                        .is_none()
            })
        {
            pass.updates.add_changed_entity(entity);
        }

        let mut entity_tracked = None;
        let mut base_priority = None;
        for &(rule, _) in &replicated_archetype.components {
            let (component_index, ..) = ctx.registry.get(rule.fns_id);

            let component_lifetime =
                mask.hidden_component_lifetime(ctx.filter_registry, component_index);
            if component_lifetime == Some(ScopeLifetime::WhileVisible) {
                continue;
            }

            if let Some(entity_ticks) = entity_ticks
                && entity_ticks.components.contains(component_index)
            {
                if component_lifetime.is_some() || rule.mode == ReplicationMode::Once {
                    continue;
                }
                let entity_tracked =
                    *entity_tracked.get_or_insert_with(|| ctx.tracked.get(entity).ok());
                let unacknowledged = entity_tracked
                    .and_then(|tracked| tracked.changed_at(component_index))
                    .is_some_and(|changed_at| changed_at.is_newer(entity_ticks.server_tick));
                if !unacknowledged {
                    continue;
                }

                // This client still needs this change, so the pair stays pending until the
                // mutation is acknowledged or merged into an update message.
                needs_pending = true;
                let base_priority = *base_priority.get_or_insert_with(|| {
                    pass.priority_map
                        .get(&entity)
                        .copied()
                        .or_else(|| ctx.query.get_priority(location))
                        .unwrap_or(1.0)
                });

                let tick_diff = ctx.server_tick - entity_ticks.server_tick;
                if pass.updates.changed_entity_added()
                    || entity_ticks.has_removals
                    || base_priority * tick_diff as f32 >= 1.0
                {
                    trace!(
                        "planning `{:?}` mutation for `{entity}` for client `{}`",
                        rule.fns_id, pass.entity,
                    );

                    if !pass.mutations.entity_added() {
                        let graph_index = ctx.related_entities.graph_index(entity);
                        pass.mutations.add_entity(entity, graph_index);
                    }

                    let component_ref = match entity_ticks.diff_cursor(component_index) {
                        Some(cursor) => ComponentRef::Diff(component_index, cursor),
                        None => ComponentRef::Snapshot(component_index),
                    };
                    pass.mutations.add_component(component_ref);
                }
            } else if component_lifetime
                .is_none_or(|l| l == ScopeLifetime::AlwaysPresent && new_for_client)
            {
                trace!(
                    "planning `{:?}` insertion for `{entity}` for client `{}`",
                    rule.fns_id, pass.entity,
                );

                if !pass.updates.changed_entity_added() {
                    pass.updates.add_changed_entity(entity);
                }
                pass.updates.add_inserted_component(component_index);
            }
        }
        (new_for_client, has_removals)
    };

    let has_insertions = pass.updates.changed_entity_added();
    let starts_replication =
        new_for_client && hidden_lifetime.is_none_or(|l| l == ScopeLifetime::AlwaysPresent);

    if starts_replication && !has_insertions {
        trace!("planning empty `{entity}` for client `{}`", pass.entity);

        // Force-write new entity even if it doesn't have any components.
        pass.updates.add_changed_entity(entity);
    }

    if starts_replication || has_insertions || has_removals {
        // If there is any insertion, removal, or it's a new entity for a client, include all
        // mutations into update message and bump the last acknowledged tick to keep entity
        // updates atomic.
        if pass.mutations.entity_added() {
            trace!(
                "merging mutations for `{entity}` with updates for client `{}`",
                pass.entity
            );
            pass.updates.take_added_entity(pass.mutations);
        }

        pass.updates.add_tick_update(entity);
        needs_pending = false;
    }

    // The mapping goes with the first send of the entity to this client.
    if starts_replication
        && let Ok(signature) = signatures.get(entity)
        && signature
            .client()
            .is_none_or(|target| target == pass.entity)
    {
        let hash = signature.hash();
        trace!(
            "planning mapping `{entity}` to 0x{hash:016x} for client `{}`",
            pass.entity
        );
        pass.updates.add_mapping(entity, hash);
    }

    if needs_pending {
        pass.pending.entities.push(entity);
    }
}

/// Serializes shared values and planned component changes into [`SerializedData`].
fn serialize_changes(
    archetypes: &Archetypes,
    entities: &Entities,
    query: &ReplicationQuery,
    server_tick: RepliconTick,
    registry: &ReplicationRegistry,
    type_registry: &AppTypeRegistry,
    replicated_archetypes: &ReplicatedArchetypes,
    replication_storage: &mut ReplicationStorage,
    serialized: &mut SerializedData,
    ops: &mut OpsSink,
    clients: &mut Query<ClientData>,
    planned_entities: &mut EntityHashMap<SmallVec<[ComponentRef; 4]>>,
    entity_order: &mut Vec<Entity>,
    failed_entities: &mut EntityHashSet,
) -> Result<()> {
    let collect_span = pass_span(PassPhase::SerializeCollect);
    serialized.write_cached_tick(server_tick)?;
    planned_entities.clear();
    entity_order.clear();
    failed_entities.clear();

    for (_, updates, mutations, ..) in clients.iter() {
        updates.serialize_shared(serialized)?;
        for ranges in updates.changes().iter().chain(mutations.iter_entities()) {
            let refs = planned_entities.entry(ranges.entity).or_insert_with(|| {
                entity_order.push(ranges.entity);
                SmallVec::new()
            });
            for &component_ref in &ranges.data {
                if !refs.contains(&component_ref) {
                    refs.push(component_ref);
                }
            }
        }
    }
    collect_span.exit();

    let write_span = pass_span(PassPhase::SerializeWrite);
    let mut first_err = None;
    let mut component_storages: SmallVec<[ComponentMetadata; 8]> = SmallVec::new();
    for &entity in entity_order.iter() {
        serialized.write_cached_entity(entity)?;
        let refs = &planned_entities[&entity];
        if refs.is_empty() {
            continue;
        }

        let location = entities
            .get_spawned(entity)
            .expect("planned entity should remain spawned during serialize pass");
        let replicated_archetype = replicated_archetypes
            .get(location.archetype_id)
            .expect("planned entity should remain replicated during serialize pass");
        let archetype = archetypes
            .get(location.archetype_id)
            .expect("planned entity archetype should exist during serialize pass");

        component_storages.clear();
        component_storages.extend(replicated_archetype.iter_components(archetype, query, registry));

        for &component_ref in refs {
            let component_index = component_ref.component_index();
            let &ComponentMetadata {
                rule,
                component_index,
                component_id,
                storage,
            } = component_storages
                .iter()
                .find(|component| component.component_index == component_index)
                .expect("planned component should belong to entity's replicated archetype");

            // SAFETY: entity belongs to the archetype this storage was resolved for.
            let (ptr, ticks) = unsafe { storage.get(entity, location.table_row) };
            let (.., fns) = registry.get(rule.fns_id);

            // SAFETY: `fns` and `ptr` were created for the same component type.
            let mut component = unsafe { ErasedComponent::new(fns, ptr, rule.fns_id) };

            let mut ctx_serialize = SerializeCtx {
                entity,
                component_id,
                last_changed: ticks.changed,
                server_tick,
                diff_cursor: None,
                type_registry,
                storage: replication_storage,
            };

            let result = match component_ref {
                ComponentRef::Snapshot(_) => serialized
                    .write_cached_component(
                        &mut ctx_serialize,
                        entity,
                        component_index,
                        &mut component,
                    )
                    .map(|(_, fresh)| {
                        ops.record(ReplicationOp::SnapshotSerialization, usize::from(fresh));
                    }),
                ComponentRef::Diff(_, in_cursor) => serialized
                    .write_cached_diff(
                        &mut ctx_serialize,
                        entity,
                        component_index,
                        in_cursor,
                        &mut component,
                    )
                    .map(|(_, fresh)| {
                        ops.record(ReplicationOp::DiffSerialization, usize::from(fresh));
                    }),
            };

            if let Err(err) = result {
                first_err.get_or_insert(err);
                failed_entities.insert(entity);
                break;
            }
        }
    }

    if let Some(err) = first_err {
        for (_, mut updates, mut mutations, _, _, _, mut pending, _) in clients.iter_mut() {
            updates.discard_entities(failed_entities, &mut pending.entities);
            mutations.discard_entities(failed_entities, &mut pending.entities);
        }
        write_span.exit();
        return Err(err);
    }
    write_span.exit();

    Ok(())
}

/// Sends previously constructed [`Updates`] and [`Mutations`] in [`ClientIndex`] order.
fn send_messages(
    mut split_buffer: Local<Vec<MutationsSplit>>,
    mut client_order: Local<Vec<(ClientIndex, Entity)>>,
    time: Res<Time<Real>>,
    server_tick: Res<ServerTick>,
    track_mutate_messages: Res<TrackMutateMessages>,
    userdata: Res<ReplicationUserdata>,
    mut holders: ResMut<EntityHolders>,
    mut serialized: ResMut<SerializedData>,
    mut messages: ResMut<ServerMessages>,
    mut clients: Query<(
        Entity,
        &mut Updates,
        &mut Mutations,
        &ConnectedClient,
        &mut ClientTicks,
        &ClientIndex,
    )>,
) -> Result<()> {
    let server_tick_range = serialized.tick_range(**server_tick);

    client_order.clear();
    client_order.extend(
        clients
            .iter()
            .map(|(client, _, _, _, _, &index)| (index, client)),
    );
    client_order.sort_unstable_by_key(|&(index, _)| index);

    for &(index, client) in client_order.iter() {
        let Ok((_, mut updates, mut mutations, connected, mut ticks, _)) = clients.get_mut(client)
        else {
            continue;
        };
        if !updates.is_empty() {
            ticks.update_tick = **server_tick;

            updates.send(
                &mut messages,
                client,
                &serialized,
                &userdata,
                server_tick_range.clone(),
            )?;
            updates.commit_ticks(&mut holders, &mut ticks, index, **server_tick, &serialized);
        }

        if !mutations.is_empty() || **track_mutate_messages {
            mutations.send(
                &mut messages,
                client,
                &mut ticks,
                &mut split_buffer,
                &serialized,
                **track_mutate_messages,
                &userdata,
                server_tick_range.clone(),
                **server_tick,
                time.elapsed(),
                connected.max_size,
            )?;
        }
    }

    serialized.clear();

    Ok(())
}

// The storage resource may be unavailable while receiving replication, and the
// client may have marked `Replicated` as a required component for `Remote`.
// Cleanup is handled manually in the receive logic.
fn cleanup_storage(remove: On<Remove<Replicated>>, mut storage: If<ResMut<ReplicationStorage>>) {
    storage.entities.remove(&remove.entity);
}

fn reset(
    mut commands: Commands,
    mut messages: ResMut<ServerMessages>,
    mut server_tick: ResMut<ServerTick>,
    mut changes: ResMut<TickChanges>,
    mut related_entities: ResMut<RelatedEntities>,
    mut grants: ResMut<VisibilityGrants>,
    clients: Query<Entity, With<ConnectedClient>>,
    mut visibilities: Query<&mut ClientVisibility, Allow<Disabled>>,
    mut tracked: Query<&mut TicksTracked, AllowDisabling>,
    mut message_buffer: ResMut<MessageBuffer>,
) {
    messages.clear();
    *server_tick = Default::default();
    *changes = TickChanges::default();
    message_buffer.clear();
    related_entities.clear();
    grants.clear();
    for mut visibility in &mut visibilities {
        visibility.clear_queued();
    }
    for mut entity_tracked in &mut tracked {
        entity_tracked.clear();
    }
    for client in &clients {
        commands.entity(client).despawn();
    }
}

/// Set with replication and event systems related to server.
#[derive(SystemSet, Debug, Hash, PartialEq, Eq, Clone, Copy)]
pub enum ServerSystems {
    /// Systems that receive packets from the messaging backend and update [`ServerState`].
    ///
    /// Used by the messaging backend.
    ///
    /// Runs in [`PreUpdate`].
    ReceivePackets,
    /// Systems that read data from [`ServerMessages`].
    ///
    /// Runs in [`PreUpdate`].
    Receive,
    /// Systems that build the initial graph with all related entities registered via
    /// [`SyncRelatedAppExt::sync_related_entities`].
    ///
    /// The graph is kept in sync with observers.
    ///
    /// Runs in [`OnEnter`] for [`ServerState::Running`].
    ReadRelations,
    /// System that increments [`ServerTick`].
    ///
    /// Runs in [`ServerPlugin::tick_schedule`].
    IncrementTick,
    /// Systems that write data to [`ServerMessages`].
    ///
    /// Runs in [`PostUpdate`] if [`ServerTick`] changes.
    Send,
    /// Systems that send packets to the messaging backend.
    ///
    /// Used by the messaging backend.
    ///
    /// Runs in [`PostUpdate`] if [`ServerTick`] changes.
    SendPackets,
}

/// System tick used for change detection as the current tick.
///
/// Set by [`prepare_messages`] and used by [`collect_changes`] for the scan.
#[derive(Resource, Deref, DerefMut, Default)]
struct ServerChangeTick(Tick);

/// Buffer with all despawned entities.
#[derive(Resource, Deref, DerefMut, Default)]
pub(crate) struct DespawnBuffer(Vec<Entity>);

/// Despawns and removals collected while a client has [`Disabled`] or lacks
/// [`ClientVisibility`].
///
/// Written into its [`Updates`] once the client is enabled and has [`ClientVisibility`] again.
/// Stored as a component on the client entity, so despawning the client drops any pending entries.
#[derive(Component, Default)]
struct DeferredUpdates {
    despawns: Vec<Entity>,
    removals: EntityHashMap<SmallVec<[FnsId; 4]>>,
}

/// Send bookkeeping for a client.
///
/// Dedup state for the send pass and the retry list of entities to re-evaluate on the next
/// pass (unacknowledged mutations and failed pairs); kept separate from [`DeferredUpdates`],
/// which buffers messages for clients outside the pass and has a different lifecycle.
#[derive(Component, Default)]
struct ClientPending {
    /// Entities to re-evaluate for this client on the next pass: pairs with unacknowledged
    /// mutations and pairs whose serialization failed in `serialize_changes`.
    ///
    /// May contain duplicates after an error restore; deduplicated within a pass by
    /// [`EntityTicks::visited`] and [`Self::planned_unheld`]. Entries that no longer need
    /// anything are dropped, and pairs with remaining unacknowledged changes are pushed
    /// again by [`plan_pair`].
    entities: Vec<Entity>,

    /// Unheld entities already evaluated this pass.
    ///
    /// Cleared at the start of each pass in [`prepare_messages`] so that stale markers
    /// from a disabled period can't block readmission.
    planned_unheld: EntityHashSet,

    /// Whether the client must re-evaluate every replicated entity.
    ///
    /// Set by [`mark_reevaluate`] when the client (re)enters the pass so missed mutations,
    /// insertions, and spawns are collected without releasing existing holdings.
    reevaluate_all: bool,
}

/// Marker that enables replication and all events for a client.
///
/// Until authorization happened, the client and server can still exchange network events that are marked as
/// independent via [`ServerMessageAppExt::make_message_independent`] or [`ServerEventAppExt::make_event_independent`].
/// **All other events will be ignored**.
///
/// See also [`ConnectedClient`] and [`RepliconSharedPlugin::auth_method`].
#[derive(Component, Reflect, Default)]
#[component(immutable)]
#[require(
    ClientTicks,
    ClientVisibility,
    PriorityMap,
    Updates,
    Mutations,
    DeferredUpdates,
    ClientPending
)]
pub struct AuthorizedClient;

/// Controls how often mutations are sent for a replicated entity.
///
/// Applies to all authorized clients unless overridden by the client's [`PriorityMap`].
///
/// This priority is unrelated to the replication rule priority from methods like [`AppRuleExt::replicate_with_priority`].
///
/// During replication, we multiply the difference between the last acknowledged tick
/// and [`ServerTick`] by the priority. If the result is greater than or equal to 1.0,
/// we send mutations for this entity.
///
/// This means the priority accumulates across server ticks until an entity is acknowledged,
/// at which point its priority is reset. As a result, even low-priority objects eventually
/// reach a high enough priority to be considered for replication.
///
/// For example, if the base priority is 0.5, mutations for an entity will be sent
/// no more often than once every 2 ticks. With the default priority of 1.0,
/// all unacknowledged mutations will be sent every tick.
///
/// Priority is ignored when the entity has any component insertion or removal for the client.
/// In that case, all changes are sent together using
/// [`ServerChannel::Updates`](crate::shared::backend::channels::ServerChannel::Updates)
/// to keep entity updates atomic.
#[derive(Component, Reflect, Deref, DerefMut, Default, Debug, Clone, Copy)]
pub struct ReplicatePriority(pub f32);

/// Controls how often mutations are sent for an authorized client.
///
/// Associates entities with a priority number configurable by the user.
///
/// If the priority is not set, the entity's [`ReplicatePriority`] will be used (if present),
/// otherwise it defaults to 1.0.
///
/// When an entity despawns, its entry is removed from every client by the send pass that
/// processes the despawn.
///
/// During replication, we multiply the difference between the last acknowledged tick
/// and [`ServerTick`] by the priority. If the result is greater than or equal to 1.0,
/// we send mutations for this entity.
///
/// This means the priority accumulates across server ticks until an entity is acknowledged,
/// at which point its priority is reset. As a result, even low-priority objects eventually
/// reach a high enough priority to be considered for replication.
///
/// For example, if the base priority is 0.5, mutations for an entity will be sent
/// no more often than once every 2 ticks. With the default priority of 1.0,
/// all unacknowledged mutations will be sent every tick.
///
/// Priority is ignored when the entity has any component insertion or removal for the client.
/// In that case, all changes are sent together using
/// [`ServerChannel::Updates`](crate::shared::backend::channels::ServerChannel::Updates)
/// to keep entity updates atomic.
#[derive(Component, Reflect, Deref, DerefMut, Default, Debug, Clone)]
pub struct PriorityMap(EntityHashMap<f32>);

/// Value of the [`ServerPlugin::track_mutate_messages`].
#[derive(Resource, Deref, Default, Debug, Clone, Copy)]
struct TrackMutateMessages(bool);

/// User-defined bytes appended to outgoing replication messages.
///
/// When this resource is non-empty, its contents are sent with every replication
/// update and mutate message. When the client applies the message, the bytes are triggered as a
/// [`UserdataReceived`](crate::client::UserdataReceived) before the rest of its contents. A
/// [`ShouldApplyReplication`] observer can inspect the bytes first
/// and defer the entire message.
///
/// This could be useful to store the game tick for prediction/interpolaton.
///
/// The bytes are not cleared after being sent.
#[derive(Resource, Deref, DerefMut, Default)]
pub struct ReplicationUserdata(pub Vec<u8>);

#[cfg(test)]
mod tests {
    use bevy::state::app::StatesPlugin;

    use super::*;

    #[test]
    fn removing_disabled_from_non_client_adds_no_client_pending() {
        let mut app = App::new();
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .finish();
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();

        let entity = app.world_mut().spawn((Replicated, Disabled)).id();
        app.world_mut().entity_mut(entity).remove::<Disabled>();
        app.update();
        assert!(!app.world().entity(entity).contains::<ClientPending>());

        let client = app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, AuthorizedClient))
            .id();
        app.update();

        {
            let mut pending = app.world_mut().get_mut::<ClientPending>(client).unwrap();
            pending.entities.push(entity);
            pending.reevaluate_all = false;
        }
        app.world_mut().entity_mut(client).insert(Disabled);
        app.world_mut().entity_mut(client).remove::<Disabled>();
        let pending = app.world().get::<ClientPending>(client).unwrap();
        assert!(pending.reevaluate_all);
        assert_eq!(pending.entities, vec![entity]);
    }

    #[test]
    fn repeated_replicated_insert_leaves_structural_empty() {
        #[derive(Component)]
        struct Extra;

        let mut app = App::new();
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .finish();
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();

        let entity = app.world_mut().spawn(Replicated).id();
        app.update();

        let changes = app.world().resource::<TickChanges>();
        assert!(changes.structural.is_empty());
        assert!(changes.new.is_empty());

        app.world_mut().entity_mut(entity).insert(Replicated);
        let changes = app.world().resource::<TickChanges>();
        assert!(changes.structural.is_empty());
        assert!(changes.new.is_empty());

        app.world_mut().entity_mut(entity).insert(Extra);
        let changes = app.world().resource::<TickChanges>();
        assert!(changes.structural.contains(&entity));
    }

    #[test]
    fn despawn_reused_index_starts_with_empty_ticks_tracked() {
        #[derive(Component, serde::Deserialize, serde::Serialize)]
        struct TrackedValue(u32);

        let mut app = App::new();
        app.add_plugins((
            MinimalPlugins,
            StatesPlugin,
            RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
        ))
        .replicate::<TrackedValue>()
        .finish();
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();

        let component_index =
            app.world_mut()
                .resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    registry.init_component_fns::<TrackedValue>(world).0
                });

        let old = app.world_mut().spawn((Replicated, TrackedValue(1))).id();
        app.update();
        app.world_mut().get_mut::<TrackedValue>(old).unwrap().0 = 2;
        app.update();
        assert!(
            app.world()
                .get::<TicksTracked>(old)
                .unwrap()
                .changed_at(component_index)
                .is_some()
        );

        app.world_mut().despawn(old);
        // Bevy buffers up to 128 freed entities locally before returning them to the allocator.
        let dummies: Vec<_> = (0..128)
            .map(|_| app.world_mut().spawn_empty().id())
            .collect();
        for dummy in dummies {
            app.world_mut().despawn(dummy);
        }
        let new = (0..128)
            .find_map(|_| {
                let entity = app.world_mut().spawn((Replicated, TrackedValue(10))).id();
                (entity.index_u32() == old.index_u32()).then_some(entity)
            })
            .expect("freed entity index should be reused after flushing local free list");
        assert_ne!(new, old);
        assert_eq!(
            app.world()
                .get::<TicksTracked>(new)
                .unwrap()
                .changed_at(component_index),
            None
        );
    }

    #[test]
    fn send_messages_orders_by_client_index() {
        #[derive(Component, serde::Deserialize, serde::Serialize)]
        struct OrderedValue(u32);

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
        .replicate::<OrderedValue>()
        .finish();
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();

        let c0 = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let c1 = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let c2 = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        app.world_mut().despawn(c0);
        // Reusing slot 0 gives `c3` a lower `ClientIndex` than `c1` and `c2` despite a later spawn.
        let c3 = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        assert_eq!(
            [c3, c1, c2].map(|c| app.world().get::<ClientIndex>(c).unwrap().as_usize()),
            [0, 1, 2]
        );

        let entity = app.world_mut().spawn((Replicated, OrderedValue(1))).id();
        app.update();
        let update_clients: Vec<_> = app
            .world_mut()
            .resource_mut::<ServerMessages>()
            .drain_sent()
            .map(|(client, _, _)| client)
            .collect();
        assert_eq!(update_clients, vec![c3, c1, c2]);

        app.world_mut().get_mut::<OrderedValue>(entity).unwrap().0 = 2;
        app.update();
        let mutation_clients: Vec<_> = app
            .world_mut()
            .resource_mut::<ServerMessages>()
            .drain_sent()
            .map(|(client, _, _)| client)
            .collect();
        assert_eq!(mutation_clients, vec![c3, c1, c2]);
    }

    #[cfg(feature = "op_counters")]
    #[test]
    fn changed_held_entity_evaluates_active_holders_and_preserves_holdings() {
        #[derive(Component, serde::Deserialize, serde::Serialize)]
        struct HeldValue(u32);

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
        .replicate::<HeldValue>()
        .finish();
        app.world_mut()
            .resource_mut::<NextState<ServerState>>()
            .set(ServerState::Running);
        app.update();

        let while_visible =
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

        let entity = app.world_mut().spawn((Replicated, HeldValue(1))).id();
        let holder_a = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let holder_b = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let disabled_holder = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let without_visibility_holder = app
            .world_mut()
            .spawn(ConnectedClient { max_size: 1200 })
            .id();
        let mut hider_visibility = ClientVisibility::default();
        hider_visibility.set(entity, while_visible, false);
        let _hider = app
            .world_mut()
            .spawn((ConnectedClient { max_size: 1200 }, hider_visibility))
            .id();

        app.update();
        app.world_mut()
            .resource_mut::<ServerMessages>()
            .drain_sent()
            .for_each(drop);

        let expected_holders = app.world().resource::<EntityHolders>().get(entity).to_vec();
        assert_eq!(expected_holders.len(), 4);

        app.world_mut().entity_mut(disabled_holder).insert(Disabled);
        app.world_mut()
            .entity_mut(without_visibility_holder)
            .remove::<ClientVisibility>();
        app.world_mut().get_mut::<HeldValue>(entity).unwrap().0 = 2;
        app.update();

        let ops = *app.world().resource::<ReplicationOps>();
        assert_eq!(ops.pair_evaluations, 2);
        // Both in-pass holders share the source's single allow-list resolution.
        assert_eq!(ops.visibility_lookups, 1);
        assert_eq!(ops.client_ticks_lookups, 2);
        assert_eq!(
            app.world().resource::<EntityHolders>().get(entity),
            expected_holders.as_slice()
        );

        let sent_clients: Vec<_> = app
            .world()
            .resource::<ServerMessages>()
            .iter_sent()
            .map(|(client, _, _)| client)
            .collect();
        assert_eq!(sent_clients, vec![holder_a, holder_b]);
    }

    #[cfg(feature = "client")]
    mod client_tests {
        use alloc::sync::Arc;
        use core::sync::atomic::{AtomicBool, Ordering};

        use serde::{Deserialize, Serialize};

        use super::*;
        use crate::{
            shared::{
                replication::registry::rule_fns::{default_deserialize, default_serialize},
                server_entity_map::ServerEntityMap,
            },
            test_app::{ServerTestAppExt, TestClientEntity},
        };

        #[derive(Component, Deserialize, Serialize)]
        struct First(u32);

        #[derive(Component, Deserialize, Serialize)]
        struct FailOnce {
            value: u32,
            #[serde(skip)]
            fail: Arc<AtomicBool>,
        }

        #[derive(Component, Deserialize, Serialize)]
        struct Last(u32);

        #[derive(Component, Deserialize, Serialize)]
        #[component(immutable)]
        struct OnceTag;

        #[derive(Resource, Default)]
        struct InsertCount(usize);

        fn serialize_fail_once(
            ctx: &mut SerializeCtx,
            component: &FailOnce,
            message: &mut Vec<u8>,
        ) -> Result<()> {
            if component.fail.load(Ordering::Relaxed) {
                return Err("injected serialization failure".into());
            }
            default_serialize(ctx, component, message)
        }

        #[test]
        fn serialization_error_rolls_back_partial_entity_and_recovers() {
            let mut server_app = App::new();
            let mut client_app = App::new();
            server_app.set_error_handler(bevy::ecs::error::ignore);
            for app in [&mut server_app, &mut client_app] {
                app.add_plugins((
                    MinimalPlugins,
                    StatesPlugin,
                    RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
                ))
                .replicate::<First>()
                .replicate_with(RuleFns::new(serialize_fail_once, default_deserialize))
                .replicate::<Last>()
                .finish();
            }

            server_app.connect_client(&mut client_app);
            let client = **client_app.world().resource::<TestClientEntity>();
            let fail = Arc::new(AtomicBool::new(false));

            let other = server_app.world_mut().spawn((Replicated, First(10))).id();
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            server_app.exchange_with_client(&mut client_app);

            // Phase 1: fail while inserting a multi-component entity. No partial entity may reach
            // the client, and the next pass recovers the full entity.
            fail.store(true, Ordering::Relaxed);
            let target = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    First(1),
                    FailOnce {
                        value: 2,
                        fail: Arc::clone(&fail),
                    },
                    Last(3),
                ))
                .id();
            server_app.update();
            assert!(
                server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .entities
                    .contains(&target)
            );
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                1,
                "failed insertion must not replicate a partial entity"
            );

            fail.store(false, Ordering::Relaxed);
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            server_app.exchange_with_client(&mut client_app);

            let client_target = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&target)
                .unwrap();
            let client_other = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&other)
                .unwrap();
            assert_eq!(client_app.world().get::<First>(client_target).unwrap().0, 1);
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_target)
                    .unwrap()
                    .value,
                2
            );
            assert_eq!(client_app.world().get::<Last>(client_target).unwrap().0, 3);

            // Phase 2: put both entities into `ClientPending::entities` via packet loss, then fail
            // during mutation serialization. The failing entity must not send partial mutations,
            // and both pending entries must be preserved for the recovery pass.
            server_app.world_mut().get_mut::<First>(other).unwrap().0 = 11;
            server_app
                .world_mut()
                .get_mut::<FailOnce>(target)
                .unwrap()
                .value = 20;
            server_app.update();
            server_app
                .world_mut()
                .resource_mut::<ServerMessages>()
                .drain_sent()
                .for_each(drop);

            fail.store(true, Ordering::Relaxed);
            server_app.world_mut().get_mut::<First>(target).unwrap().0 = 100;
            server_app.world_mut().get_mut::<Last>(target).unwrap().0 = 300;
            server_app.update();

            let pending = &server_app
                .world()
                .get::<ClientPending>(client)
                .unwrap()
                .entities;
            assert!(pending.contains(&target));
            assert!(pending.contains(&other));

            server_app.exchange_with_client(&mut client_app);
            client_app.update();

            assert_eq!(client_app.world().get::<First>(client_target).unwrap().0, 1);
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_target)
                    .unwrap()
                    .value,
                2
            );
            assert_eq!(client_app.world().get::<Last>(client_target).unwrap().0, 3);

            fail.store(false, Ordering::Relaxed);
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();

            assert_eq!(
                client_app.world().get::<First>(client_target).unwrap().0,
                100
            );
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_target)
                    .unwrap()
                    .value,
                20
            );
            assert_eq!(
                client_app.world().get::<Last>(client_target).unwrap().0,
                300
            );
            assert_eq!(client_app.world().get::<First>(client_other).unwrap().0, 11);
        }

        #[test]
        fn new_entity_error_retry_preserves_earlier_holdings() {
            let mut server_app = App::new();
            let mut client_a_app = App::new();
            let mut client_b_app = App::new();
            server_app.set_error_handler(bevy::ecs::error::ignore);
            for app in [&mut server_app, &mut client_a_app, &mut client_b_app] {
                app.add_plugins((
                    MinimalPlugins,
                    StatesPlugin,
                    RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
                ))
                .replicate_once::<OnceTag>()
                .replicate::<First>()
                .replicate_with(RuleFns::new(serialize_fail_once, default_deserialize))
                .replicate::<Last>()
                .finish();
            }
            for client_app in [&mut client_a_app, &mut client_b_app] {
                client_app.init_resource::<InsertCount>().add_observer(
                    |_: On<Insert<OnceTag>>, mut count: ResMut<InsertCount>| {
                        count.0 += 1;
                    },
                );
            }

            server_app.connect_client(&mut client_a_app);
            server_app.connect_client(&mut client_b_app);
            let client_a = **client_a_app.world().resource::<TestClientEntity>();
            let client_b = **client_b_app.world().resource::<TestClientEntity>();

            // Warm up one pass so `TickChanges::last_tick` is initialized.
            server_app.update();
            for client_app in [&mut client_a_app, &mut client_b_app] {
                server_app.exchange_with_client(client_app);
                client_app.update();
                server_app.exchange_with_client(client_app);
            }

            let initial_a = client_a_app.world_mut().spawn(Signature::from(1)).id();
            let initial_b = client_b_app.world_mut().spawn(Signature::from(1)).id();
            let second_initial_a = client_a_app.world_mut().spawn(Signature::from(2)).id();
            let second_initial_b = client_b_app.world_mut().spawn(Signature::from(2)).id();
            let fail = Arc::new(AtomicBool::new(true));

            // Spawn `first` before `second` so its archetype is scanned first.
            let first = server_app
                .world_mut()
                .spawn((Replicated, OnceTag, Signature::from(1)))
                .id();
            let second = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    Signature::from(2),
                    First(1),
                    FailOnce {
                        value: 2,
                        fail: Arc::clone(&fail),
                    },
                    Last(3),
                ))
                .id();

            server_app.update();
            assert_eq!(
                server_app
                    .world()
                    .resource::<EntityHolders>()
                    .get(first)
                    .len(),
                2
            );
            assert!(
                server_app
                    .world()
                    .resource::<EntityHolders>()
                    .get(second)
                    .is_empty()
            );
            for client in [client_a, client_b] {
                assert_eq!(
                    server_app
                        .world()
                        .get::<Updates>(client)
                        .unwrap()
                        .mappings_len(),
                    1
                );
            }

            for (client_app, initial, second_initial) in [
                (&mut client_a_app, initial_a, second_initial_a),
                (&mut client_b_app, initial_b, second_initial_b),
            ] {
                server_app.exchange_with_client(client_app);
                client_app.update();
                server_app.exchange_with_client(client_app);
                assert_eq!(client_app.world().resource::<InsertCount>().0, 1);
                assert_eq!(
                    client_app
                        .world_mut()
                        .query::<&Remote>()
                        .iter(client_app.world())
                        .len(),
                    1
                );
                assert_eq!(
                    client_app
                        .world()
                        .resource::<ServerEntityMap>()
                        .to_client()
                        .get(&first),
                    Some(&initial)
                );
                assert_eq!(
                    client_app
                        .world()
                        .resource::<ServerEntityMap>()
                        .to_client()
                        .get(&second),
                    None,
                    "failed entity must not send mapping before retry"
                );
                assert!(
                    !client_app
                        .world()
                        .entity(second_initial)
                        .contains::<Remote>(),
                    "failed entity's signature target must not gain `Remote` before retry"
                );
                // Fresh signature entity detects any duplicate mapping sent on retry.
                client_app.world_mut().spawn(Signature::from(1));
            }

            fail.store(false, Ordering::Relaxed);
            server_app.update();

            for client in [client_a, client_b] {
                assert_eq!(
                    server_app
                        .world()
                        .get::<Updates>(client)
                        .unwrap()
                        .mappings_len(),
                    1,
                    "retry must send only the recovered second entity's mapping, not resend first"
                );
            }
            assert_eq!(
                server_app
                    .world()
                    .resource::<EntityHolders>()
                    .get(first)
                    .len(),
                2
            );
            assert_eq!(
                server_app
                    .world()
                    .resource::<EntityHolders>()
                    .get(second)
                    .len(),
                2
            );

            for (client_app, initial, second_initial) in [
                (&mut client_a_app, initial_a, second_initial_a),
                (&mut client_b_app, initial_b, second_initial_b),
            ] {
                server_app.exchange_with_client(client_app);
                client_app.update();
                assert_eq!(
                    client_app.world().resource::<InsertCount>().0,
                    1,
                    "retry must not re-insert already-held first entity"
                );
                assert_eq!(
                    client_app
                        .world()
                        .resource::<ServerEntityMap>()
                        .to_client()
                        .get(&first),
                    Some(&initial)
                );
                assert_eq!(
                    client_app
                        .world_mut()
                        .query::<&Remote>()
                        .iter(client_app.world())
                        .len(),
                    2
                );
                let client_second = *client_app
                    .world()
                    .resource::<ServerEntityMap>()
                    .to_client()
                    .get(&second)
                    .unwrap();
                assert_eq!(client_second, second_initial);
                assert!(
                    client_app
                        .world()
                        .entity(client_second)
                        .contains::<Remote>()
                );
                assert_eq!(client_app.world().get::<First>(client_second).unwrap().0, 1);
                assert_eq!(
                    client_app
                        .world()
                        .get::<FailOnce>(client_second)
                        .unwrap()
                        .value,
                    2
                );
                assert_eq!(client_app.world().get::<Last>(client_second).unwrap().0, 3);
            }
        }

        #[test]
        fn reevaluate_all_error_defers_failed_entities_and_recovers() {
            let mut server_app = App::new();
            let mut client_app = App::new();
            server_app.set_error_handler(bevy::ecs::error::ignore);
            for app in [&mut server_app, &mut client_app] {
                app.add_plugins((
                    MinimalPlugins,
                    StatesPlugin,
                    RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
                ))
                .replicate::<First>()
                .replicate_with(RuleFns::new(serialize_fail_once, default_deserialize))
                .replicate::<Last>()
                .finish();
            }

            server_app.connect_client(&mut client_app);
            let client = **client_app.world().resource::<TestClientEntity>();
            let fail = Arc::new(AtomicBool::new(false));

            // Spawn `failing` before `pending_entity` so `reevaluate_all` visits `failing` first.
            let failing = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    First(1),
                    FailOnce {
                        value: 2,
                        fail: Arc::clone(&fail),
                    },
                    Last(3),
                ))
                .id();
            let pending_entity = server_app.world_mut().spawn((Replicated, First(10))).id();
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            server_app.exchange_with_client(&mut client_app);

            // Put `pending_entity` in `ClientPending::entities` via unacknowledged mutation.
            server_app
                .world_mut()
                .get_mut::<First>(pending_entity)
                .unwrap()
                .0 = 11;
            server_app.update();
            server_app
                .world_mut()
                .resource_mut::<ServerMessages>()
                .drain_sent()
                .for_each(drop);
            assert!(
                server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .entities
                    .contains(&pending_entity)
            );

            // While disabled, mutate `failing` and spawn `after_failing` (which leaves `TickChanges::new`
            // on the update while the client is disabled, making it reachable only via `reevaluate_all`).
            server_app.world_mut().entity_mut(client).insert(Disabled);
            server_app.world_mut().get_mut::<First>(failing).unwrap().0 = 100;
            server_app
                .world_mut()
                .get_mut::<FailOnce>(failing)
                .unwrap()
                .value = 20;
            server_app.world_mut().get_mut::<Last>(failing).unwrap().0 = 300;
            let after_failing = server_app.world_mut().spawn((Replicated, Last(99))).id();
            server_app.update();

            fail.store(true, Ordering::Relaxed);
            server_app
                .world_mut()
                .entity_mut(client)
                .remove::<Disabled>();
            server_app.update();

            let pending = server_app.world().get::<ClientPending>(client).unwrap();
            assert!(!pending.reevaluate_all);
            assert!(pending.entities.contains(&failing));

            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            let client_failing = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&failing)
                .unwrap();
            let client_pending = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&pending_entity)
                .unwrap();
            let client_after = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&after_failing)
                .unwrap();
            assert_eq!(
                client_app.world().get::<First>(client_failing).unwrap().0,
                1
            );
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_failing)
                    .unwrap()
                    .value,
                2
            );
            assert_eq!(client_app.world().get::<Last>(client_failing).unwrap().0, 3);
            assert_eq!(
                client_app.world().get::<First>(client_pending).unwrap().0,
                11
            );
            assert_eq!(client_app.world().get::<Last>(client_after).unwrap().0, 99);
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                3
            );

            fail.store(false, Ordering::Relaxed);
            server_app.update();
            assert!(
                !server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .reevaluate_all
            );
            server_app.exchange_with_client(&mut client_app);
            client_app.update();

            assert_eq!(
                client_app.world().get::<First>(client_failing).unwrap().0,
                100
            );
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_failing)
                    .unwrap()
                    .value,
                20
            );
            assert_eq!(
                client_app.world().get::<Last>(client_failing).unwrap().0,
                300
            );
            assert_eq!(
                client_app.world().get::<First>(client_pending).unwrap().0,
                11
            );
            assert_eq!(client_app.world().get::<Last>(client_after).unwrap().0, 99);
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                3
            );
        }

        #[test]
        fn visibility_changed_error_defers_failed_entities_and_recovers() {
            let mut server_app = App::new();
            let mut client_app = App::new();
            server_app.set_error_handler(bevy::ecs::error::ignore);
            for app in [&mut server_app, &mut client_app] {
                app.add_plugins((
                    MinimalPlugins,
                    StatesPlugin,
                    RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
                ))
                .replicate::<First>()
                .replicate_with(RuleFns::new(serialize_fail_once, default_deserialize))
                .replicate::<Last>()
                .finish();
            }
            let bit = server_app.world_mut().resource_scope(
                |world, mut filter_registry: Mut<FilterRegistry>| {
                    world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                        filter_registry.register_scope::<Entity>(
                            world,
                            &mut registry,
                            ScopeLifetime::WhileVisible,
                        )
                    })
                },
            );

            server_app.connect_client(&mut client_app);
            let client = **client_app.world().resource::<TestClientEntity>();
            let fail = Arc::new(AtomicBool::new(false));

            let pending_entity = server_app.world_mut().spawn((Replicated, First(10))).id();
            let vis_a = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    First(1),
                    FailOnce {
                        value: 2,
                        fail: Arc::clone(&fail),
                    },
                    Last(3),
                ))
                .id();
            let vis_b = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    First(4),
                    FailOnce {
                        value: 5,
                        fail: Arc::clone(&fail),
                    },
                    Last(6),
                ))
                .id();

            {
                let mut visibility = server_app
                    .world_mut()
                    .get_mut::<ClientVisibility>(client)
                    .unwrap();
                visibility.set(vis_a, bit, false);
                visibility.set(vis_b, bit, false);
            }
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            server_app.exchange_with_client(&mut client_app);
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                1
            );

            // Put `pending_entity` in `ClientPending::entities` via unacknowledged mutation.
            server_app
                .world_mut()
                .get_mut::<First>(pending_entity)
                .unwrap()
                .0 = 11;
            server_app.update();
            server_app
                .world_mut()
                .resource_mut::<ServerMessages>()
                .drain_sent()
                .for_each(drop);
            assert!(
                server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .entities
                    .contains(&pending_entity)
            );

            // Regaining visibility on both `vis_a` and `vis_b` plans them while serialization
            // fails for both, rolling both back into `pending.entities` without blocking
            // healthy `pending_entity`.
            fail.store(true, Ordering::Relaxed);
            {
                let mut visibility = server_app
                    .world_mut()
                    .get_mut::<ClientVisibility>(client)
                    .unwrap();
                visibility.set(vis_a, bit, true);
                visibility.set(vis_b, bit, true);
            }
            server_app.update();

            let visibility = server_app.world().get::<ClientVisibility>(client).unwrap();
            assert!(visibility.changed.is_empty());
            let pending = &server_app
                .world()
                .get::<ClientPending>(client)
                .unwrap()
                .entities;
            assert!(pending.contains(&vis_a));
            assert!(pending.contains(&vis_b));

            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            let client_pending = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&pending_entity)
                .unwrap();
            assert_eq!(
                client_app.world().get::<First>(client_pending).unwrap().0,
                11
            );
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                1
            );

            fail.store(false, Ordering::Relaxed);
            server_app.update();
            assert!(
                server_app
                    .world()
                    .get::<ClientVisibility>(client)
                    .unwrap()
                    .changed
                    .is_empty()
            );

            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            let entity_map = client_app.world().resource::<ServerEntityMap>().to_client();
            let client_vis_a = *entity_map.get(&vis_a).unwrap();
            let client_vis_b = *entity_map.get(&vis_b).unwrap();
            assert_eq!(client_app.world().get::<First>(client_vis_a).unwrap().0, 1);
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_vis_a)
                    .unwrap()
                    .value,
                2
            );
            assert_eq!(client_app.world().get::<Last>(client_vis_a).unwrap().0, 3);
            assert_eq!(client_app.world().get::<First>(client_vis_b).unwrap().0, 4);
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_vis_b)
                    .unwrap()
                    .value,
                5
            );
            assert_eq!(client_app.world().get::<Last>(client_vis_b).unwrap().0, 6);
            assert_eq!(
                client_app.world().get::<First>(client_pending).unwrap().0,
                11
            );
            assert_eq!(
                client_app
                    .world_mut()
                    .query::<&Remote>()
                    .iter(client_app.world())
                    .len(),
                3
            );
        }

        #[test]
        fn holders_source_error_pushes_pending_and_recovers() {
            let mut server_app = App::new();
            let mut client_app = App::new();
            server_app.set_error_handler(bevy::ecs::error::ignore);
            for app in [&mut server_app, &mut client_app] {
                app.add_plugins((
                    MinimalPlugins,
                    StatesPlugin,
                    RepliconPlugins.set(ServerPlugin::new(PostUpdate)),
                ))
                .replicate::<First>()
                .replicate_with(RuleFns::new(serialize_fail_once, default_deserialize))
                .replicate::<Last>()
                .finish();
            }

            server_app.connect_client(&mut client_app);
            let client = **client_app.world().resource::<TestClientEntity>();
            let fail = Arc::new(AtomicBool::new(false));

            let target = server_app
                .world_mut()
                .spawn((
                    Replicated,
                    First(1),
                    FailOnce {
                        value: 2,
                        fail: Arc::clone(&fail),
                    },
                    Last(3),
                ))
                .id();
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            server_app.exchange_with_client(&mut client_app);

            assert!(
                server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .entities
                    .is_empty()
            );
            let client_target = *client_app
                .world()
                .resource::<ServerEntityMap>()
                .to_client()
                .get(&target)
                .unwrap();

            // Fail inside the per-entity holders loop while `ClientPending::entities` is empty.
            fail.store(true, Ordering::Relaxed);
            server_app.world_mut().get_mut::<First>(target).unwrap().0 = 100;
            server_app
                .world_mut()
                .get_mut::<FailOnce>(target)
                .unwrap()
                .value = 20;
            server_app.world_mut().get_mut::<Last>(target).unwrap().0 = 300;
            server_app.update();

            assert!(
                server_app
                    .world()
                    .get::<ClientPending>(client)
                    .unwrap()
                    .entities
                    .contains(&target)
            );
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            assert_eq!(client_app.world().get::<First>(client_target).unwrap().0, 1);
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_target)
                    .unwrap()
                    .value,
                2
            );
            assert_eq!(client_app.world().get::<Last>(client_target).unwrap().0, 3);

            fail.store(false, Ordering::Relaxed);
            server_app.update();
            server_app.exchange_with_client(&mut client_app);
            client_app.update();
            assert_eq!(
                client_app.world().get::<First>(client_target).unwrap().0,
                100
            );
            assert_eq!(
                client_app
                    .world()
                    .get::<FailOnce>(client_target)
                    .unwrap()
                    .value,
                20
            );
            assert_eq!(
                client_app.world().get::<Last>(client_target).unwrap().0,
                300
            );
        }
    }
}
