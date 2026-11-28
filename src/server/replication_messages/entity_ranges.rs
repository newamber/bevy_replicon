use core::ops::Range;
use smallvec::SmallVec;

use bevy::prelude::*;
use postcard::experimental::serialized_size;

use super::serialized_data::{ComponentRef, SerializedData};
use crate::shared::replication::registry::FnsId;

/// Resolves an item stored in [`EntityRanges`] into its serialized byte range.
pub(crate) trait Resolve {
    fn range(&self, entity: Entity, serialized: &SerializedData) -> Range<usize>;
}

impl Resolve for ComponentRef {
    fn range(&self, entity: Entity, serialized: &SerializedData) -> Range<usize> {
        serialized.resolve_ref(entity, *self).0
    }
}

impl Resolve for FnsId {
    fn range(&self, _entity: Entity, serialized: &SerializedData) -> Range<usize> {
        serialized.fns_id_range(*self)
    }
}

/// Component insertions, mutations, or removals for an entity, stored as
/// symbolic references resolved against [`SerializedData`].
///
/// Used inside [`Updates`](super::updates::Updates) and
/// [`Mutations`](super::mutations::Mutations).
///
/// For data, we serialize the size in bytes rather than the number of elements to
/// allow entities to be skipped during deserialization. For example, received mutations
/// might be outdated, or the entity might have been despawned via client-side prediction.
pub(crate) struct EntityRanges<T> {
    pub(crate) entity: Entity,
    // Entities usually don't have a lot of changed or removed components at the same time.
    pub(crate) data: SmallVec<[T; 4]>,
}

impl<T: Resolve> EntityRanges<T> {
    /// Returns serialized size.
    pub(super) fn size(&self, serialized: &SerializedData) -> Result<usize> {
        let data_size = self.data_size(serialized);
        let len_size = serialized_size(&data_size)?;
        Ok(serialized.entity_range(self.entity).len() + len_size + data_size)
    }

    pub(super) fn data_size(&self, serialized: &SerializedData) -> usize {
        self.data
            .iter()
            .map(|item| item.range(self.entity, serialized).len())
            .sum()
    }
}

impl<T: Clone> EntityRanges<T> {
    pub(super) fn extend(&mut self, other: &Self) {
        self.data.extend(other.data.iter().cloned());
    }
}

impl<T> EntityRanges<T> {
    pub(super) fn add_data(&mut self, data: T) {
        self.data.push(data);
    }
}
