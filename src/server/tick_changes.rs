//! Per-pass record of changed replicated entities.
//!
//! The scan in `collect_changes` records which entities changed and stores the last server tick
//! at which each component was seen changing on [`TicksTracked`], while structural observers
//! record entities that gained or lost replicated components. The send pass then enumerates
//! candidate `(entity, client)` pairs from these sets instead of testing every entity against
//! every client.

use bevy::{
    ecs::{change_detection::Tick, entity::EntityHashSet},
    prelude::*,
};
use smallvec::SmallVec;

use crate::{prelude::*, shared::replication::registry::ComponentIndex};

/// Entities and components changed since the last send pass.
///
/// Structural observers write `structural`, `new`, and `pending_release` between passes;
/// `pending_release` is drained up front in `collect_changes` before candidate evaluation so
/// stale holdings are released once per re-entry. The scan clears and refills `changed` at the
/// start of each pass. When a pass completes, [`Self::end_pass`] records `last_tick` and clears
/// `changed`, `structural`, and `new` (along with `pending_release`). If a pass fails before
/// reaching [`Self::end_pass`], `last_tick` does not advance and `changed`, `structural`, and
/// `new` survive into the retry pass (where `changed` is cleared and rebuilt by the rescan,
/// while `structural` and `new` persist until a pass completes). Per-component last-changed
/// server ticks persist across passes on each entity's [`TicksTracked`] component so clients
/// can compare [`ClientTicks`](crate::shared::replication::client_ticks::ClientTicks)
/// acknowledgment ticks against the tick at which each component last changed.
#[derive(Resource, Default)]
pub(crate) struct TickChanges {
    /// Change-detection tick of the last scan; `None` before the first pass.
    pub(crate) last_tick: Option<Tick>,

    /// Entities whose replicated components changed since the last pass, in archetype order.
    pub(crate) changed: Vec<Entity>,

    /// Entities that gained or lost components since the last pass.
    ///
    /// Component removals can't be observed by the scan because the component is gone; these
    /// entities are enumerated so pending removals can be merged into update messages.
    pub(crate) structural: EntityHashSet,

    /// Entities that gained `Replicated` since the last completed pass.
    ///
    /// Enumerated against all clients in the pass so every client that does not yet hold them
    /// receives them.
    pub(crate) new: EntityHashSet,

    /// Newly replicated entities whose stale holdings still need to be released once before
    /// their first send pass.
    ///
    /// Populated alongside [`Self::new`] when an entity gains `Replicated`, and drained up front
    /// in `collect_changes` so a retry after an error preserves holdings created before the
    /// failure.
    pub(crate) pending_release: EntityHashSet,

    /// Monotonic send-pass counter used to deduplicate `(entity, client)` pairs.
    ///
    /// Starts at `0`; [`Self::begin_pass`] always returns a non-zero value.
    pass: u64,
}

impl TickChanges {
    /// Advances and returns the pass counter used to deduplicate `(entity, client)` pairs.
    ///
    /// Skips `0` on wrap so `0` is never a valid pass number.
    pub(crate) fn begin_pass(&mut self) -> u64 {
        self.pass = self.pass.wrapping_add(1).max(1);
        self.pass
    }

    /// Records that `entity` gained `Replicated` and schedules a one-time release of any
    /// stale holdings from an earlier replication period.
    pub(crate) fn record_new(&mut self, entity: Entity) {
        self.new.insert(entity);
        self.pending_release.insert(entity);
    }

    /// Marks the pass as complete: records the scanned tick and clears per-pass collections.
    ///
    /// Skipped if `collect_changes` returns an error so `last_tick` does not advance and
    /// `structural` and `new` survive for the retry (`changed` is cleared up front before the
    /// next scan).
    pub(crate) fn end_pass(&mut self, last_tick: Tick) {
        self.last_tick = Some(last_tick);
        self.changed.clear();
        self.structural.clear();
        self.new.clear();
        self.pending_release.clear();
    }
}

/// Per-entity record of the last server tick at which each replicated component was seen
/// changing, and marker for entities tracked in
/// [`ClientTicks`](crate::shared::replication::client_ticks::ClientTicks).
///
/// Marked as required for [`Replicated`] by [`ServerPlugin`](super::ServerPlugin). Stored on
/// the entity so memory scales with replicated entities and is freed on despawn.
///
/// Despawned entities with [`Replicated`] are automatically removed from all [`ClientTicks`]
/// during `collect_despawns`. If [`Replicated`] was removed before despawning, the despawn is
/// not replicated, so `Despawn<TicksTracked>` cleans up [`ClientTicks`].
#[derive(Component, Default)]
pub(crate) struct TicksTracked {
    /// Last observed change tick per component, sorted by component index.
    changed_at: SmallVec<[(ComponentIndex, RepliconTick); 4]>,
}

impl TicksTracked {
    /// Records that the scan saw `component` change on this entity, stamped with `server_tick`.
    pub(crate) fn record_changed(&mut self, component: ComponentIndex, server_tick: RepliconTick) {
        match self
            .changed_at
            .binary_search_by_key(&component, |(index, _)| *index)
        {
            Ok(position) => self.changed_at[position].1 = server_tick,
            Err(position) => self.changed_at.insert(position, (component, server_tick)),
        }
    }

    /// Returns the server tick at which the scan last saw `component` change on this entity.
    pub(crate) fn changed_at(&self, component: ComponentIndex) -> Option<RepliconTick> {
        self.changed_at
            .binary_search_by_key(&component, |(index, _)| *index)
            .ok()
            .map(|position| self.changed_at[position].1)
    }

    /// Clears all recorded component change ticks (used when the server stops and resets ticks).
    pub(crate) fn clear(&mut self) {
        self.changed_at.clear();
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};
    use test_log::test;

    use super::*;
    use crate::shared::replication::registry::ReplicationRegistry;

    #[derive(Component, Serialize, Deserialize)]
    struct C0;
    #[derive(Component, Serialize, Deserialize)]
    struct C1;
    #[derive(Component, Serialize, Deserialize)]
    struct C2;
    #[derive(Component, Serialize, Deserialize)]
    struct C3;
    #[derive(Component, Serialize, Deserialize)]
    struct C4;
    #[derive(Component, Serialize, Deserialize)]
    struct C5;

    #[test]
    fn record_and_query_changed_at() {
        let mut world = World::new();
        let mut registry = ReplicationRegistry::default();
        let (i0, _) = registry.init_component_fns::<C0>(&mut world);
        let (i1, _) = registry.init_component_fns::<C1>(&mut world);
        let (i2, _) = registry.init_component_fns::<C2>(&mut world);
        let (i3, _) = registry.init_component_fns::<C3>(&mut world);
        let (i4, _) = registry.init_component_fns::<C4>(&mut world);
        let (i5, _) = registry.init_component_fns::<C5>(&mut world);

        let mut tracked = TicksTracked::default();
        assert_eq!(tracked.changed_at(i0), None);

        // Insert out of order and past the inline capacity of 4.
        tracked.record_changed(i4, RepliconTick::new(40));
        tracked.record_changed(i1, RepliconTick::new(10));
        tracked.record_changed(i3, RepliconTick::new(30));
        tracked.record_changed(i0, RepliconTick::new(5));
        tracked.record_changed(i2, RepliconTick::new(20));

        assert_eq!(tracked.changed_at(i0), Some(RepliconTick::new(5)));
        assert_eq!(tracked.changed_at(i1), Some(RepliconTick::new(10)));
        assert_eq!(tracked.changed_at(i2), Some(RepliconTick::new(20)));
        assert_eq!(tracked.changed_at(i3), Some(RepliconTick::new(30)));
        assert_eq!(tracked.changed_at(i4), Some(RepliconTick::new(40)));
        assert_eq!(tracked.changed_at(i5), None);

        // Overwrite an existing entry.
        tracked.record_changed(i2, RepliconTick::new(99));
        assert_eq!(tracked.changed_at(i2), Some(RepliconTick::new(99)));

        tracked.clear();
        for index in [i0, i1, i2, i3, i4, i5] {
            assert_eq!(tracked.changed_at(index), None);
        }
    }
}
