use alloc::vec::Vec;

use bevy::{
    ecs::entity::{EntityHashMap, EntityHashSet},
    platform::collections::hash_map::Entry,
    prelude::*,
};

use super::{
    filters_mask::{FilterBit, FiltersMask},
    grants::{VisibilityWrite, release_grants},
};

/// Per-client transient visibility state and compatibility write queue.
///
/// Actual per-entity visibility allow-lists are stored in
/// [`VisibilityGrants`](super::grants::VisibilityGrants) and updated by
/// [`VisibilityWriter`](super::grants::VisibilityWriter) (from
/// [`AppVisibilityExt`](super::AppVisibilityExt) observers or manual scopes) and
/// [`super::apply_visibility_writes`].
///
/// Stores only per-pass `changed` and `lost` tracking plus writes queued via [`Self::set`].
/// Removing, replacing, or despawning this component releases the client's grant entries from
/// [`VisibilityGrants`](super::grants::VisibilityGrants) via an `on_discard` hook.
#[derive(Component, Reflect, Default)]
#[component(on_discard = release_grants)]
pub struct ClientVisibility {
    /// Entities and bits that became hidden for a holding client during this tick.
    ///
    /// Serves as the sole per-pass record used to quickly iterate only over entities
    /// with newly hidden data.
    lost: EntityHashMap<FiltersMask>,

    /// Entities whose visibility changed during this tick, including regained visibility.
    ///
    /// Enumerated as a per-client candidate source in `collect_changes`.
    pub(crate) changed: EntityHashSet,

    /// Writes queued via [`Self::set`], applied by [`super::apply_visibility_writes`].
    #[reflect(ignore)]
    queued: Vec<(Entity, FilterBit, bool)>,
}

impl ClientVisibility {
    /// Returns iterator over all entities that lose any visibility during this tick.
    pub(crate) fn iter_lost(&self) -> impl Iterator<Item = (Entity, FiltersMask)> {
        self.lost.iter().map(|(&e, &m)| (e, m))
    }

    /// Clears all entities that lost any visibility during this tick, returning them as an iterator.
    pub(crate) fn drain_lost(&mut self) -> impl Iterator<Item = (Entity, FiltersMask)> {
        self.lost.drain()
    }

    /// Returns the number of queued writes waiting to be applied.
    pub(super) fn queued_len(&self) -> usize {
        self.queued.len()
    }

    /// Drains queued writes for `client` matching `keep` into `out`, preserving call order and
    /// retaining this component's buffer capacity.
    pub(super) fn drain_queued_into(
        &mut self,
        client: Entity,
        out: &mut Vec<VisibilityWrite>,
        mut keep: impl FnMut(Entity) -> bool,
    ) {
        for (entity, bit, visible) in self.queued.drain(..) {
            if keep(entity) {
                out.push(VisibilityWrite {
                    entity,
                    client,
                    bit,
                    visible,
                });
            }
        }
    }

    /// Drops any queued writes that have not been applied yet.
    pub(crate) fn clear_queued(&mut self) {
        self.queued.clear();
    }

    /// Removes a despawned entity tracked by this client's per-pass tables.
    pub(crate) fn remove_despawned(&mut self, entity: Entity) {
        self.lost.remove(&entity);
        self.changed.remove(&entity);
    }

    /**
    Queues a visibility update for a [`VisibilityScope`](crate::shared::replication::visibility::VisibilityScope)
    associated with `bit` on `entity`.

    Prefer [`VisibilityWriter`](super::grants::VisibilityWriter) for manual scopes when you have
    system access; [`Self::set`] is the compatibility queue for callers that only hold
    `&mut ClientVisibility`.

    Queued writes are grouped by `(entity, bit)` and applied in call order per client via the
    shared allow-list merge in [`super::apply_visibility_writes`] at the start of
    [`ServerSystems::Send`](crate::server::ServerSystems::Send). That set runs only while
    [`ServerState::Running`](crate::shared::backend::ServerState::Running) and when
    [`ServerTick`](crate::server::server_tick::ServerTick) changes, so queued writes persist across
    no-send frames until the next send pass. Exiting `ServerState::Running` clears
    [`VisibilityGrants`](super::grants::VisibilityGrants) and discards any unflushed queued writes
    so restarting returns to visible-to-all; writes queued while stopped remain queued until the
    next send pass after returning to `ServerState::Running`. Apps or test harnesses without
    [`ServerPlugin`](crate::server::ServerPlugin) must run [`super::apply_visibility_writes`]
    before reading [`VisibilityGrants`](super::grants::VisibilityGrants).

    When a manual bit is already attached in [`VisibilityGrants`](super::grants::VisibilityGrants)
    with some clients ungranted, newly added clients, including clients whose `ClientVisibility`
    was removed and re-inserted, default to hidden on that bit and do not receive despawns for
    held entities on re-insertion. If a grouped batch grants all current clients on an attached bit,
    the bit is detached so future clients are visible by default. Manual bits written on
    non-replicated entities without `TicksTracked` remain in
    [`VisibilityGrants`](super::grants::VisibilityGrants) until removed or despawned as replicated.

    Registered [`VisibilityFilter`](super::VisibilityFilter)s apply their changes immediately in
    observers via [`VisibilityWriter`](super::grants::VisibilityWriter) instead of using this
    queue, so queued writes always take effect after any filter observers that run before the next
    [`ServerSystems::Send`](crate::server::ServerSystems::Send) pass. Avoid removing and
    re-inserting a component on the same bit while a `false` write is still queued (including
    across no-send frames), as the queued write runs after the re-insertion.

    This method is used to manually control visibility for bits registered via
    [`FilterRegistry::register_scope`](super::registry::FilterRegistry::register_scope).
    This is useful when visibility needs to be updated only for specific entities or clients,
    because re-inserting a filter component would trigger recalculation of
    [`VisibilityFilter::is_visible`](super::VisibilityFilter::is_visible)
    for all affected entities.

    # Examples

    Update visibility based on distance:

    ```
    use bevy::prelude::*;
    use bevy_replicon::{
        prelude::*,
        server::visibility::{
            client_visibility::ClientVisibility, filters_mask::FilterBit, registry::FilterRegistry,
        },
        shared::replication::registry::ReplicationRegistry,
    };
    # let mut app = App::new();
    # app.add_systems(Update, update_range_visibility);

    fn update_range_visibility(
        mid_bit: Res<MidRangeBit>,
        far_bit: Res<FarRangeBit>,
        players: Query<(Entity, Ref<GlobalTransform>, &Owner)>,
        mut clients: Query<&mut ClientVisibility>,
    ) {
        for [
            (player_a, transform_a, &owner_a),
            (player_b, transform_b, &owner_b),
        ] in players.iter_combinations::<2>()
        {
            let [mut visibility_a, mut visibility_b] =
                clients.get_many_mut([*owner_a, *owner_b]).unwrap();

            let distance = transform_a
                .translation()
                .distance(transform_b.translation());

            let mid_range = distance <= 500.0;
            let far_range = distance <= 1000.0;

            visibility_a.set(player_b, **mid_bit, mid_range);
            visibility_b.set(player_a, **mid_bit, mid_range);
            visibility_a.set(player_b, **far_bit, far_range);
            visibility_b.set(player_a, **far_bit, far_range);
        }
    }

    #[derive(Component, Deref, Clone, Copy)]
    struct Owner(Entity);

    /// Visibility for [`Health`] and [`Stats`].
    #[derive(Resource, Deref)]
    struct MidRangeBit(FilterBit);

    impl FromWorld for MidRangeBit {
        fn from_world(world: &mut World) -> Self {
            let bit = world.resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    filter_registry.register_scope::<(Health, Stats)>(world, &mut registry, ScopeLifetime::WhileVisible)
                })
            });
            Self(bit)
        }
    }

    #[derive(Component)]
    struct Health;

    #[derive(Component)]
    struct Stats {
        // ...
    }

    /// Visibility for the entire entity.
    #[derive(Resource, Deref)]
    struct FarRangeBit(FilterBit);

    impl FromWorld for FarRangeBit {
        fn from_world(world: &mut World) -> Self {
            let bit = world.resource_scope(|world, mut filter_registry: Mut<FilterRegistry>| {
                world.resource_scope(|world, mut registry: Mut<ReplicationRegistry>| {
                    filter_registry.register_scope::<Entity>(world, &mut registry, ScopeLifetime::WhileVisible)
                })
            });
            Self(bit)
        }
    }
    ```
    */
    pub fn set(&mut self, entity: Entity, bit: FilterBit, visible: bool) {
        self.queued.push((entity, bit, visible));
    }

    /// Unconditionally records `entity` as changed and marks `bit` as lost in this tick.
    pub(super) fn mark_hidden(&mut self, entity: Entity, bit: FilterBit) {
        self.changed.insert(entity);
        self.lost.entry(entity).or_default().insert(bit);
    }

    /// Unconditionally records `entity` as changed and clears `bit` from lost in this tick.
    pub(super) fn mark_revealed(&mut self, entity: Entity, bit: FilterBit) {
        self.changed.insert(entity);
        if let Entry::Occupied(mut lost_mask) = self.lost.entry(entity) {
            lost_mask.get_mut().remove(bit);
            if lost_mask.get().is_empty() {
                lost_mask.remove();
            }
        }
    }

    /// Returns an empty mask; visibility is now stored in
    /// [`VisibilityGrants`](super::grants::VisibilityGrants).
    ///
    /// Kept for source compatibility with external callers such as `lightyear_replication`'s
    /// `copy_manual_visibility`, which therefore no longer inherits manual scope bits.
    #[deprecated(note = "visibility is stored in VisibilityGrants; use VisibilityGrants::hidden")]
    pub fn get(&self, _entity: Entity) -> FiltersMask {
        FiltersMask::default()
    }
}
