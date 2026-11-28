//! Per-pass record of changed replicated entities.
//!
//! The scan in `collect_changes` records which entities changed and the last server tick at
//! which each component was seen changing, while structural observers record entities that
//! gained or lost replicated components. The send pass then enumerates candidate
//! `(entity, client)` pairs from these sets instead of testing every entity against every
//! client.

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
/// while `structural` and `new` persist until a pass completes). [`Self::views`] persists across
/// passes so that clients can compare
/// [`ClientTicks`](crate::shared::replication::client_ticks::ClientTicks) acknowledgment ticks
/// against the tick at which each component last changed.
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

    /// Per-entity change views indexed by `Entity::index`; stale slots are reinitialized when
    /// the index is reused by another generation.
    views: Vec<EntityView>,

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

    /// Records that the scan saw `component` changed on `entity`, stamped with `server_tick`.
    pub(crate) fn record_changed(
        &mut self,
        entity: Entity,
        component: ComponentIndex,
        server_tick: RepliconTick,
    ) {
        let index = entity.index_u32() as usize;
        if index >= self.views.len() {
            self.views.resize_with(index + 1, EntityView::default);
        }
        let view = &mut self.views[index];
        if view.entity != entity {
            *view = EntityView::new(entity);
        }
        match view
            .changed_at
            .binary_search_by_key(&component, |(index, _)| *index)
        {
            Ok(position) => view.changed_at[position].1 = server_tick,
            Err(position) => view.changed_at.insert(position, (component, server_tick)),
        }
    }

    /// Returns the server tick at which the scan last saw `component` change on `entity`.
    pub(crate) fn changed_at(
        &self,
        entity: Entity,
        component: ComponentIndex,
    ) -> Option<RepliconTick> {
        let view = self.views.get(entity.index_u32() as usize)?;
        if view.entity != entity {
            return None;
        }
        view.changed_at
            .binary_search_by_key(&component, |(index, _)| *index)
            .ok()
            .map(|position| view.changed_at[position].1)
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

/// Which components the scan last saw change on one entity.
struct EntityView {
    entity: Entity,
    /// Last observed change tick per component, sorted by component index.
    changed_at: SmallVec<[(ComponentIndex, RepliconTick); 4]>,
}

impl EntityView {
    fn new(entity: Entity) -> Self {
        Self {
            entity,
            changed_at: Default::default(),
        }
    }
}

impl Default for EntityView {
    fn default() -> Self {
        Self::new(Entity::PLACEHOLDER)
    }
}
