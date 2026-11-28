use core::ops::Range;

use bevy::{ecs::entity::EntityHashMap, platform::collections::HashMap, prelude::*, ptr::Ptr};

use crate::{
    postcard_utils,
    prelude::*,
    shared::replication::registry::{
        ComponentIndex, FnsId, ctx::SerializeCtx, serde_fns::SerdeFns,
    },
};

/// Single continuous buffer that stores serialized data for messages.
///
/// Values written into the buffer are referenced by byte ranges instead of being
/// copied into each message. This allows multiple messages to point to the same
/// serialized data.
///
/// Values that several messages may share, including component snapshots and
/// per-cursor component diffs, are memoized per send pass in the buffer's
/// lookup maps, so each distinct value is serialized only once per pass.
/// Packing reads shared byte ranges back out through `*_range` lookups and
/// resolves planned [`ComponentRef`] entries (bytes and resulting diff cursor)
/// through [`Self::resolve_ref`]. [`Self::clear`] empties the buffer and all
/// memo maps.
///
/// See [`Updates`](super::updates::Updates) and
/// [`Mutations`](super::mutations::Mutations).
#[derive(Resource, Deref, DerefMut, Default)]
pub(crate) struct SerializedData {
    #[deref]
    bytes: Vec<u8>,
    entities: EntityHashMap<Range<usize>>,
    components: HashMap<(Entity, ComponentIndex), CachedComponent>,
    diffs: HashMap<(Entity, ComponentIndex, DiffIndex), CachedComponent>,
    fns_ids: HashMap<FnsId, Range<usize>>,
    ticks: HashMap<RepliconTick, Range<usize>>,
    mappings: EntityHashMap<Range<usize>>,
}

impl SerializedData {
    pub(crate) fn write_cached_mapping(
        &mut self,
        entity: Entity,
        hash: u64,
    ) -> Result<Range<usize>> {
        if let Some(range) = self.mappings.get(&entity) {
            return Ok(range.clone());
        }

        let range = self.write_mapping(entity, hash)?;
        self.mappings.insert(entity, range.clone());
        Ok(range)
    }

    /// Writes a component snapshot, or returns the cached range from this pass.
    ///
    /// Returns the range and whether the component was actually serialized. Any
    /// resulting diff cursor is stored for [`Self::resolve_ref`].
    pub(crate) fn write_cached_component(
        &mut self,
        ctx: &mut SerializeCtx,
        entity: Entity,
        component_index: ComponentIndex,
        component: &mut ErasedComponent,
    ) -> Result<(Range<usize>, bool)> {
        if let Some(cached) = self.components.get(&(entity, component_index)) {
            return Ok((cached.range.clone(), false));
        }

        ctx.diff_cursor = None;
        let range = self.write_component(ctx, component)?;
        self.components.insert(
            (entity, component_index),
            CachedComponent {
                range: range.clone(),
                diff_cursor: ctx.diff_cursor,
            },
        );
        Ok((range, true))
    }

    /// Writes a component diff from `in_cursor`, or returns the cached range from this pass.
    ///
    /// Returns the range and whether the diff was actually serialized. Any
    /// resulting diff cursor is stored for [`Self::resolve_ref`].
    pub(crate) fn write_cached_diff(
        &mut self,
        ctx: &mut SerializeCtx,
        entity: Entity,
        component_index: ComponentIndex,
        in_cursor: DiffIndex,
        component: &mut ErasedComponent,
    ) -> Result<(Range<usize>, bool)> {
        if let Some(cached) = self.diffs.get(&(entity, component_index, in_cursor)) {
            return Ok((cached.range.clone(), false));
        }

        ctx.diff_cursor = Some(in_cursor);
        let range = self.write_component(ctx, component)?;
        self.diffs.insert(
            (entity, component_index, in_cursor),
            CachedComponent {
                range: range.clone(),
                diff_cursor: ctx.diff_cursor,
            },
        );
        Ok((range, true))
    }

    pub(crate) fn write_cached_entity(&mut self, entity: Entity) -> Result<Range<usize>> {
        if let Some(range) = self.entities.get(&entity) {
            return Ok(range.clone());
        }

        let range = self.write_entity(entity)?;
        self.entities.insert(entity, range.clone());
        Ok(range)
    }

    pub(crate) fn write_cached_fns_id(&mut self, fns_id: FnsId) -> Result<Range<usize>> {
        if let Some(range) = self.fns_ids.get(&fns_id) {
            return Ok(range.clone());
        }

        let range = self.write_fns_id(fns_id)?;
        self.fns_ids.insert(fns_id, range.clone());
        Ok(range)
    }

    pub(crate) fn write_cached_tick(&mut self, tick: RepliconTick) -> Result<Range<usize>> {
        if let Some(range) = self.ticks.get(&tick) {
            return Ok(range.clone());
        }

        let range = self.write_tick(tick)?;
        self.ticks.insert(tick, range.clone());
        Ok(range)
    }

    pub(crate) fn mapping_range(&self, entity: Entity) -> Range<usize> {
        self.mappings
            .get(&entity)
            .expect("referenced mapping should be serialized before packing")
            .clone()
    }

    pub(crate) fn entity_range(&self, entity: Entity) -> Range<usize> {
        self.entities
            .get(&entity)
            .expect("referenced entity should be serialized before packing")
            .clone()
    }

    pub(crate) fn fns_id_range(&self, fns_id: FnsId) -> Range<usize> {
        self.fns_ids
            .get(&fns_id)
            .expect("referenced fns ID should be serialized before packing")
            .clone()
    }

    pub(crate) fn tick_range(&self, tick: RepliconTick) -> Range<usize> {
        self.ticks
            .get(&tick)
            .expect("server tick should be serialized before packing")
            .clone()
    }

    /// Resolves a planned [`ComponentRef`] to its serialized byte range and any resulting diff
    /// cursor recorded during serialization.
    pub(crate) fn resolve_ref(
        &self,
        entity: Entity,
        component: ComponentRef,
    ) -> (Range<usize>, Option<DiffIndex>) {
        let cached = match component {
            ComponentRef::Snapshot(component_index) => self
                .components
                .get(&(entity, component_index))
                .expect("referenced component snapshot should be serialized before packing"),
            ComponentRef::Diff(component_index, in_cursor) => self
                .diffs
                .get(&(entity, component_index, in_cursor))
                .expect("referenced component diff should be serialized before packing"),
        };
        (cached.range.clone(), cached.diff_cursor)
    }

    fn write_component(
        &mut self,
        ctx: &mut SerializeCtx,
        component: &mut ErasedComponent,
    ) -> Result<Range<usize>> {
        self.write_with(|bytes| {
            postcard_utils::to_extend_mut(&component.fns_id, bytes)?;

            // SAFETY: `fns` and `ptr` were created for the same component type.
            unsafe {
                component.fns.serialize(ctx, component.ptr, bytes)?;
            }

            Ok(())
        })
    }

    fn write_mapping(&mut self, entity: Entity, hash: u64) -> Result<Range<usize>> {
        self.write_with(|bytes| {
            postcard_utils::entity_to_extend_mut(&entity, bytes)?;
            bytes.extend(hash.to_le_bytes()); // Use fixint encoding because it's more efficient for hashes.
            Ok(())
        })
    }

    fn write_entity(&mut self, entity: Entity) -> Result<Range<usize>> {
        self.write_with(|bytes| {
            postcard_utils::entity_to_extend_mut(&entity, bytes)?;
            Ok(())
        })
    }

    fn write_fns_id(&mut self, fns_id: FnsId) -> Result<Range<usize>> {
        self.write_with(|bytes| {
            postcard_utils::to_extend_mut(&fns_id, bytes)?;
            Ok(())
        })
    }

    fn write_tick(&mut self, tick: RepliconTick) -> Result<Range<usize>> {
        self.write_with(|bytes| {
            postcard_utils::to_extend_mut(&tick, bytes)?;
            Ok(())
        })
    }

    /// Writes data for replication messages and returns a range that points to it.
    fn write_with(
        &mut self,
        write: impl FnOnce(&mut Vec<u8>) -> Result<()>,
    ) -> Result<Range<usize>> {
        let start = self.bytes.len();

        if let Err(err) = write(&mut self.bytes) {
            self.bytes.truncate(start);
            return Err(err);
        }

        let end = self.bytes.len();
        Ok(start..end)
    }

    /// Clears the buffer and all memoized ranges for the next pass.
    ///
    /// Keeps the allocated memory for reuse.
    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.entities.clear();
        self.components.clear();
        self.diffs.clear();
        self.fns_ids.clear();
        self.ticks.clear();
        self.mappings.clear();
    }

    #[cfg(test)]
    pub(crate) fn insert_mock_entity(&mut self, entity: Entity, range: Range<usize>) {
        self.entities.insert(entity, range);
    }

    #[cfg(test)]
    pub(crate) fn insert_mock_component(
        &mut self,
        entity: Entity,
        component_index: ComponentIndex,
        range: Range<usize>,
    ) {
        self.components.insert(
            (entity, component_index),
            CachedComponent {
                range,
                diff_cursor: None,
            },
        );
    }
}

/// Reference to a component serialization planned for an entity during a send pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ComponentRef {
    /// Full component snapshot (no diff base cursor).
    Snapshot(ComponentIndex),
    /// Diff serialization starting from the client's acknowledged cursor.
    Diff(ComponentIndex, DiffIndex),
}

impl ComponentRef {
    pub(crate) fn component_index(self) -> ComponentIndex {
        match self {
            Self::Snapshot(index) | Self::Diff(index, _) => index,
        }
    }
}

/// Cached component snapshot or diff bytes and the resulting diff cursor for tracking delivery.
struct CachedComponent {
    range: Range<usize>,
    diff_cursor: Option<DiffIndex>,
}

/// Wraps a component pointer and its associated functions.
///
/// Allows moving the unsafe precondition to construction.
pub(crate) struct ErasedComponent<'a> {
    fns: SerdeFns<'a>,
    ptr: Ptr<'a>,
    fns_id: FnsId,
}

impl<'a> ErasedComponent<'a> {
    /// Creates a new instance for component data that can be written into a replication message.
    ///
    /// # Safety
    ///
    /// The caller must ensure that `fns` and `ptr` was created for the same type.
    pub(crate) unsafe fn new(fns: SerdeFns<'a>, ptr: Ptr<'a>, fns_id: FnsId) -> Self {
        Self { fns, ptr, fns_id }
    }
}
