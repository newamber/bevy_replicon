use core::{mem, ops::Range};

use bevy::{ecs::entity::EntityHashSet, prelude::*};
use postcard::experimental::serialized_size;
use smallvec::SmallVec;

use super::{
    entity_ranges::EntityRanges,
    mutations::Mutations,
    serialized_data::{ComponentRef, SerializedData},
};
use crate::{
    postcard_utils,
    prelude::*,
    server::{
        ReplicationUserdata,
        entity_holders::{ClientIndex, EntityHolders},
    },
    shared::{
        backend::channels::ServerChannel,
        replication::{
            client_ticks::{ClientTicks, EntityTicks},
            message_flags::UpdateFlags,
            registry::{ComponentIndex, FnsId, component_mask::ComponentMask},
        },
    },
};

/// Entity updates for the current tick.
///
/// Mappings, despawns, removals, and component changes are stored as references and
/// resolved to byte ranges from [`SerializedData`] when packing.
///
/// Can be packed into a message using [`Self::send`].
#[derive(Component, Default)]
pub(crate) struct Updates {
    /// Entity mappings for newly visible server entities and their hashes calculated from the [`Signature`] component.
    ///
    /// Mappings should be processed first, so all referenced entities after it will behave correctly.
    mappings: Vec<(Entity, u64)>,

    /// Despawns that happened in this tick.
    ///
    /// Since clients may see different entities, despawns are collected per client.
    despawns: Vec<Entity>,

    /// Component removals that happened in this tick.
    ///
    /// Stored as an entity reference and a list of [`FnsId`] references.
    removals: Vec<EntityRanges<FnsId>>,

    /// Indicates that an entity has been written since the
    /// last call of [`Self::start_entity_removals`].
    removals_entity_added: bool,

    /// Component insertions or mutations that happened in this tick.
    ///
    /// Stored as an entity reference and a list of [`ComponentRef`] references.
    ///
    /// Usually mutations are stored in [`Mutations`], but if an entity has any insertions or removal,
    /// or the entity just became visible for a client, we include it in the update message to keep entity updates atomic.
    changes: Vec<EntityRanges<ComponentRef>>,

    /// Components written in [`Self::changes`].
    changed_components: ComponentMask,

    /// Reliable tick updates to commit to [`ClientTicks`] when this message is packed.
    ///
    /// Tracked separately from [`Self::changes`] so entities with only removals also advance
    /// their acknowledged ticks and clear `has_removals`.
    tick_updates: Vec<(Entity, ComponentMask)>,

    /// Indicates that an entity has been added since the
    /// last call of [`Self::start_entity_changes`].
    changed_entity_added: bool,
}

impl Updates {
    /// Returns the number of entity mappings added since the last clear.
    #[cfg(all(test, feature = "client"))]
    pub(crate) fn mappings_len(&self) -> usize {
        self.mappings.len()
    }

    pub(crate) fn add_mapping(&mut self, entity: Entity, hash: u64) {
        self.mappings.push((entity, hash));
    }

    pub(crate) fn add_despawn(&mut self, entity: Entity) {
        self.despawns.push(entity);
    }

    /// Updates internal state to start collecting removed components for an entity.
    ///
    /// Entities and their removals are recorded lazily during iteration.
    /// See [`Self::add_removals_entity`] and [`Self::add_removal`].
    pub(crate) fn start_entity_removals(&mut self) {
        self.removals_entity_added = false;
    }

    /// Returns `true` if [`Self::add_removals_entity`] was called since the last
    /// call of [`Self::start_entity_removals`].
    pub(crate) fn removals_entity_added(&mut self) -> bool {
        self.removals_entity_added
    }

    /// Adds an entity reference for removals.
    pub(crate) fn add_removals_entity(&mut self, entity: Entity) {
        self.removals.push(EntityRanges {
            entity,
            data: Default::default(),
        });
        self.removals_entity_added = true;
    }

    /// Adds a removal reference to the last added entity from [`Self::add_removals_entity`].
    pub(crate) fn add_removal(&mut self, fns_id: FnsId) {
        debug_assert!(self.removals_entity_added);
        let removals = self
            .removals
            .last_mut()
            .expect("entity should be written before adding removals");

        removals.data.push(fns_id);
    }

    /// Updates internal state to start collecting changed components for an entity.
    ///
    /// Entities and their components are recorded lazily during the iteration.
    /// See [`Self::add_changed_entity`] and [`Self::add_inserted_component`].
    pub(crate) fn start_entity_changes(&mut self) {
        debug_assert!(
            self.changed_components.is_empty(),
            "changed components should be taken before next entity is written"
        );
        self.changed_entity_added = false;
    }

    /// Returns `true` if [`Self::add_changed_entity`] were called since the last
    /// call of [`Self::start_entity_changes`].
    pub(crate) fn changed_entity_added(&mut self) -> bool {
        self.changed_entity_added
    }

    /// Adds an entity reference for insertions and mutations.
    pub(crate) fn add_changed_entity(&mut self, entity: Entity) {
        self.changes.push(EntityRanges {
            entity,
            data: Default::default(),
        });
        self.changed_entity_added = true;
    }

    /// Adds a component snapshot reference to the last added entity from [`Self::add_changed_entity`].
    pub(crate) fn add_inserted_component(&mut self, component: ComponentIndex) {
        debug_assert!(self.changed_entity_added);
        let changes = self
            .changes
            .last_mut()
            .expect("entity should be written before adding insertions");

        changes.add_data(ComponentRef::Snapshot(component));
        self.changed_components.insert(component);
    }

    /// Takes last mutated entity with its component references from the mutate message.
    pub(crate) fn take_added_entity(&mut self, mutations: &mut Mutations) {
        debug_assert!(mutations.entity_added());
        let entity_mutations = mutations.pop().expect("entity should be written");

        if !self.changed_entity_added {
            self.changes.push(entity_mutations.ranges);
        } else {
            let changes = self.changes.last_mut().expect("entity should be written");
            debug_assert_eq!(entity_mutations.ranges.entity, changes.entity);
            changes.extend(&entity_mutations.ranges);
        }
        self.changed_components |= &entity_mutations.components;
    }

    /// Records the pending component mask for `entity` to commit when packing.
    pub(crate) fn add_tick_update(&mut self, entity: Entity) {
        self.tick_updates
            .push((entity, mem::take(&mut self.changed_components)));
    }

    pub(crate) fn changes(&self) -> &[EntityRanges<ComponentRef>] {
        &self.changes
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.changes.is_empty()
            && self.despawns.is_empty()
            && self.removals.is_empty()
            && self.mappings.is_empty()
    }

    /// Serializes shared mappings, despawns, and removals referenced by this client's updates.
    pub(crate) fn serialize_shared(&self, serialized: &mut SerializedData) -> Result<()> {
        for &(entity, hash) in &self.mappings {
            serialized.write_cached_mapping(entity, hash)?;
        }
        for &entity in &self.despawns {
            serialized.write_cached_entity(entity)?;
        }
        for removals in &self.removals {
            serialized.write_cached_entity(removals.entity)?;
            for &fns_id in &removals.data {
                serialized.write_cached_fns_id(fns_id)?;
            }
        }

        Ok(())
    }

    /// Packs updates into a message.
    ///
    /// Contains tick, mappings, insertions, removals, and despawns that
    /// happened in this tick.
    ///
    /// Sent over [`ServerChannel::Updates`] channel.
    ///
    /// Some data is optional, and their presence is encoded in the [`UpdateFlags`] bitset.
    ///
    /// To know how much data array takes, we serialize it's length. We use `usize`,
    /// but we use variable integer encoding, so they are correctly deserialized even
    /// on a client with a different pointer size. However, if the server sends a value
    /// larger than what a client can fit into `usize` (which is very unlikely), the client will panic.
    /// This is expected, as the client can't have an array of such a size anyway.
    ///
    /// Additionally, we don't serialize the size for the last array and
    /// on deserialization just consume all remaining bytes.
    pub(crate) fn send(
        &self,
        messages: &mut ServerMessages,
        client: Entity,
        serialized: &SerializedData,
        userdata: &ReplicationUserdata,
        server_tick_range: Range<usize>,
    ) -> Result<()> {
        let flags = self.flags(userdata);
        let last_flag = flags.last();

        // Precalculate size first to avoid extra allocations.
        let mut message_size = size_of::<UpdateFlags>() + server_tick_range.len();
        for (_, flag) in flags.iter_names() {
            match flag {
                UpdateFlags::USERDATA => {
                    message_size += serialized_size(&userdata.len())? + userdata.len();
                }
                UpdateFlags::MAPPINGS => {
                    if flag != last_flag {
                        message_size += serialized_size(&self.mappings.len())?;
                    }
                    message_size += self
                        .mappings
                        .iter()
                        .map(|&(entity, _)| serialized.mapping_range(entity).len())
                        .sum::<usize>();
                }
                UpdateFlags::DESPAWNS => {
                    if flag != last_flag {
                        message_size += serialized_size(&self.despawns.len())?;
                    }
                    message_size += self
                        .despawns
                        .iter()
                        .map(|&entity| serialized.entity_range(entity).len())
                        .sum::<usize>();
                }
                UpdateFlags::REMOVALS => {
                    if flag != last_flag {
                        message_size += serialized_size(&self.removals.len())?;
                    }
                    message_size += self
                        .removals
                        .iter()
                        .map(|removals| removals.size(serialized))
                        .sum::<Result<usize>>()?;
                }
                UpdateFlags::CHANGES => {
                    debug_assert_eq!(flag, last_flag);
                    message_size += self
                        .changes
                        .iter()
                        .map(|changes| changes.size(serialized))
                        .sum::<Result<usize>>()?;
                }
                _ => unreachable!("iteration should yield only named flags"),
            }
        }

        let mut message = Vec::with_capacity(message_size);
        postcard_utils::to_extend_mut(&flags, &mut message)?;
        message.extend_from_slice(&serialized[server_tick_range]);
        for (_, flag) in flags.iter_names() {
            match flag {
                UpdateFlags::USERDATA => {
                    postcard_utils::to_extend_mut(&userdata.len(), &mut message)?;
                    message.extend_from_slice(userdata);
                }
                UpdateFlags::MAPPINGS => {
                    if flag != last_flag {
                        postcard_utils::to_extend_mut(&self.mappings.len(), &mut message)?;
                    }
                    for &(entity, _) in &self.mappings {
                        message.extend_from_slice(&serialized[serialized.mapping_range(entity)]);
                    }
                }
                UpdateFlags::DESPAWNS => {
                    if flag != last_flag {
                        postcard_utils::to_extend_mut(&self.despawns.len(), &mut message)?;
                    }
                    for &entity in &self.despawns {
                        message.extend_from_slice(&serialized[serialized.entity_range(entity)]);
                    }
                }
                UpdateFlags::REMOVALS => {
                    if flag != last_flag {
                        postcard_utils::to_extend_mut(&self.removals.len(), &mut message)?;
                    }
                    for removals in &self.removals {
                        message.extend_from_slice(
                            &serialized[serialized.entity_range(removals.entity)],
                        );
                        postcard_utils::to_extend_mut(
                            &removals.data_size(serialized),
                            &mut message,
                        )?;
                        for &fns_id in &removals.data {
                            message.extend_from_slice(&serialized[serialized.fns_id_range(fns_id)]);
                        }
                    }
                }
                UpdateFlags::CHANGES => {
                    // Changes are always last, don't write len for it.
                    for changes in &self.changes {
                        message.extend_from_slice(
                            &serialized[serialized.entity_range(changes.entity)],
                        );
                        postcard_utils::to_extend_mut(
                            &changes.data_size(serialized),
                            &mut message,
                        )?;
                        for &component in &changes.data {
                            let (range, _) = serialized.resolve_ref(changes.entity, component);
                            message.extend_from_slice(&serialized[range]);
                        }
                    }
                }
                _ => unreachable!("iteration should yield only named flags"),
            }
        }

        debug_assert_eq!(message.len(), message_size);

        messages.send(client, ServerChannel::Updates, message);

        Ok(())
    }

    fn flags(&self, userdata: &ReplicationUserdata) -> UpdateFlags {
        let mut flags = UpdateFlags::default();

        if !self.mappings.is_empty() {
            flags |= UpdateFlags::MAPPINGS;
        }
        if !self.despawns.is_empty() {
            flags |= UpdateFlags::DESPAWNS;
        }
        if !self.removals.is_empty() {
            flags |= UpdateFlags::REMOVALS;
        }
        if !self.changes.is_empty() {
            flags |= UpdateFlags::CHANGES;
        }
        if !userdata.is_empty() {
            flags |= UpdateFlags::USERDATA;
        }

        flags
    }

    /// Discards planned changes, mappings, and tick updates for entities in `failed`,
    /// pushing removed entities to `pending` for retry on the next pass.
    pub(crate) fn discard_entities(&mut self, failed: &EntityHashSet, pending: &mut Vec<Entity>) {
        let mut removed: SmallVec<[Entity; 4]> = SmallVec::new();
        self.changes.retain(|changes| {
            if failed.contains(&changes.entity) {
                removed.push(changes.entity);
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.mappings
                .retain(|(entity, _)| !removed.contains(entity));
            self.tick_updates
                .retain(|(entity, _)| !removed.contains(entity));
            pending.extend(removed);
        }
    }

    /// Commits reliable ticks and diff cursors for entities updated in this pass.
    pub(crate) fn commit_ticks(
        &mut self,
        holders: &mut EntityHolders,
        ticks: &mut ClientTicks,
        index: ClientIndex,
        server_tick: RepliconTick,
        serialized: &SerializedData,
    ) {
        for (entity, components) in self.tick_updates.drain(..) {
            let entity_ticks = match ticks.entity_ticks_mut(entity) {
                Some(entity_ticks) => {
                    entity_ticks.server_tick = server_tick;
                    entity_ticks.components |= &components;
                    entity_ticks
                }
                None => holders.hold(
                    ticks,
                    index,
                    entity,
                    EntityTicks::new(server_tick, 0, components),
                ),
            };

            entity_ticks.has_removals = false;
        }

        // Advance diff cursors immediately since update messages are reliable and the client
        // applies this update message before mutations that depend on its tick.
        for changes in &self.changes {
            let entity_ticks = ticks
                .entity_ticks_mut(changes.entity)
                .expect("updated entity should be held after committing tick updates");
            for &component in &changes.data {
                if let (_, Some(cursor)) = serialized.resolve_ref(changes.entity, component) {
                    entity_ticks.set_diff_cursor(component.component_index(), cursor);
                }
            }
        }
    }

    /// Clears all chunks.
    ///
    /// Keeps allocated memory for reuse.
    pub(crate) fn clear(&mut self) {
        self.mappings.clear();
        self.despawns.clear();
        self.changes.clear();
        self.removals.clear();
        self.tick_updates.clear();
        self.changed_components = Default::default();
        self.changed_entity_added = false;
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::shared::replication::registry::ReplicationRegistry;

    #[derive(Component, Deserialize, Serialize)]
    struct Dummy;

    fn test_fns_id() -> FnsId {
        let mut world = World::new();
        let mut registry = ReplicationRegistry::default();
        registry
            .register_rule_fns(&mut world, RuleFns::<Dummy>::default())
            .1
    }

    fn test_entity(index: u32) -> Entity {
        Entity::from_raw_u32(index).unwrap()
    }

    #[test]
    fn shared_values_serialized_once() {
        let fns_id = test_fns_id();
        let mapped = test_entity(1);
        let despawned = test_entity(2);
        let removed = test_entity(3);
        let client_a = test_entity(10);
        let client_b = test_entity(11);

        let mut updates_a = Updates::default();
        let mut updates_b = Updates::default();
        for updates in [&mut updates_a, &mut updates_b] {
            updates.add_mapping(mapped, 0x1234_5678_9abc_def0);
            updates.add_despawn(despawned);
            updates.start_entity_removals();
            updates.add_removals_entity(removed);
            updates.add_removal(fns_id);
        }

        let mut serialized = SerializedData::default();
        let tick_range = serialized.write_cached_tick(RepliconTick::new(1)).unwrap();
        updates_a.serialize_shared(&mut serialized).unwrap();
        let after_first = serialized.len();
        assert!(after_first > tick_range.end);

        updates_b.serialize_shared(&mut serialized).unwrap();
        assert_eq!(serialized.len(), after_first);

        let mut messages = ServerMessages::default();
        let userdata = ReplicationUserdata::default();
        updates_a
            .send(
                &mut messages,
                client_a,
                &serialized,
                &userdata,
                tick_range.clone(),
            )
            .unwrap();
        updates_b
            .send(&mut messages, client_b, &serialized, &userdata, tick_range)
            .unwrap();

        let sent: Vec<_> = messages.drain_sent().collect();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].1, usize::from(ServerChannel::Updates));
        assert_eq!(sent[1].1, usize::from(ServerChannel::Updates));
        assert_eq!(sent[0].2, sent[1].2);
    }

    #[test]
    fn pack_combinations_match_precalculated_size() {
        let fns_id = test_fns_id();
        let e1 = test_entity(1);
        let e2 = test_entity(2);
        let e3 = test_entity(3);
        let client = test_entity(10);

        let mut mappings_only = Updates::default();
        mappings_only.add_mapping(e1, 42);

        let mut despawns_only = Updates::default();
        despawns_only.add_despawn(e2);

        let mut removals_only = Updates::default();
        removals_only.start_entity_removals();
        removals_only.add_removals_entity(e3);
        removals_only.add_removal(fns_id);

        let mut all = Updates::default();
        all.add_mapping(e1, 42);
        all.add_despawn(e2);
        all.start_entity_removals();
        all.add_removals_entity(e3);
        all.add_removal(fns_id);

        let mut serialized = SerializedData::default();
        let tick_range = serialized.write_cached_tick(RepliconTick::new(7)).unwrap();
        all.serialize_shared(&mut serialized).unwrap();

        let mut messages = ServerMessages::default();
        let userdata = ReplicationUserdata::default();
        for updates in [&mappings_only, &despawns_only, &removals_only, &all] {
            updates
                .send(
                    &mut messages,
                    client,
                    &serialized,
                    &userdata,
                    tick_range.clone(),
                )
                .unwrap();
        }

        let sent: Vec<_> = messages.drain_sent().collect();
        assert_eq!(sent.len(), 4);
        for (_, channel, payload) in sent {
            assert_eq!(channel, usize::from(ServerChannel::Updates));
            assert!(!payload.is_empty());
        }
    }
}
