//! Allow-list visibility storage and the system params that write it.
//!
//! [`VisibilityGrants`] stores, per entity, the attached scope bits and the clients granted each
//! of them. [`VisibilityWriter`] changes it directly, and [`VisibilityWriteQueue`] applies the
//! writes queued by [`ClientVisibility::set`] at the start of the send pass.

use alloc::vec::Vec;
use core::{cmp::Ordering, mem};

use bevy::{
    ecs::{
        entity::{Entities, EntityHashMap, EntityHashSet},
        lifecycle::HookContext,
        system::SystemParam,
        world::DeferredWorld,
    },
    platform::collections::hash_map::Entry,
    prelude::*,
};
use log::debug;
use smallvec::SmallVec;

use crate::{
    server::{
        DespawnBuffer,
        allow_disabling::AllowDisabling,
        ops::{OpsParam, OpsSink, ReplicationOp},
        visibility::{
            client_visibility::ClientVisibility,
            filters_mask::{FilterBit, FiltersMask},
        },
    },
    shared::replication::client_ticks::ClientTicks,
};

/// Allow-list visibility: which scope bits are attached to an entity and which clients are
/// granted them.
///
/// Read directly by the server send pass via [`Self::hidden`], updated by [`VisibilityWriter`]
/// (from [`AppVisibilityExt`](super::AppVisibilityExt) filter observers or manual scopes) and by
/// [`super::apply_visibility_writes`] for [`ClientVisibility::set`].
///
/// Each scope bit on an entity is in one of two states:
///
/// - **Unattached**: visible to all clients with zero per-entity storage.
/// - **Attached**: paired with an explicit sorted allow-list of granted clients (which may be
///   empty, hiding the entity from everyone).
///
/// Memory is `O(S + granted entries)` for entity lists plus `O(granted entries)` for the
/// per-client reverse index, where `S` is the number of entities with at least one attached bit:
///
/// - A totally hidden entity (attached bit, empty grant list) still occupies one slot in `S`.
/// - Cross-granted bits on the same `(entity, client)` pair share one entry with both bits set.
/// - Hiding an entity from a small minority of clients stores `C - minority` granted entries,
///   which is larger than a deny list for that entity.
#[derive(Resource, Default)]
pub struct VisibilityGrants {
    entities: EntityHashMap<ScopedEntity>,
    by_client: EntityHashMap<EntityHashSet>,
}

/// An entity's attached scope bits and the sorted allow-list of granted clients.
pub(in crate::server) struct ScopedEntity {
    attached: FiltersMask,
    /// Sorted strictly ascending by client; masks are non-empty subsets of `attached`.
    granted: SmallVec<[(Entity, FiltersMask); 4]>,
}

impl ScopedEntity {
    /// Returns the derived hidden mask (`attached - granted`) for `client` (`O(log g)`).
    pub(in crate::server) fn hidden(&self, client: Entity) -> FiltersMask {
        let mut hidden = self.attached;
        if let Ok(idx) = self.granted.binary_search_by_key(&client, |&(c, _)| c) {
            for bit in self.granted[idx].1.iter() {
                hidden.remove(bit);
            }
        }
        hidden
    }

    /// Returns the scope bits attached to the entity.
    pub(in crate::server) fn attached(&self) -> FiltersMask {
        self.attached
    }

    /// Iterates granted clients whose masks intersect `bits`, in ascending client order (`O(g)`).
    pub(in crate::server) fn granted_any(
        &self,
        bits: FiltersMask,
    ) -> impl Iterator<Item = Entity> + '_ {
        self.granted
            .iter()
            .filter(move |&(_, mask)| mask.intersects(bits))
            .map(|&(client, _)| client)
    }
}

impl VisibilityGrants {
    /// Returns the derived hidden mask (`attached - granted`) for `entity` and `client`.
    pub fn hidden(&self, entity: Entity, client: Entity) -> FiltersMask {
        self.entities
            .get(&entity)
            .map_or_default(|scoped| scoped.hidden(client))
    }

    /// Returns the entity's allow-list entry for per-entity resolution in the send pass.
    pub(in crate::server) fn scope(&self, entity: Entity) -> Option<&ScopedEntity> {
        self.entities.get(&entity)
    }

    /// Returns the scope bits currently attached to `entity`.
    pub fn attached(&self, entity: Entity) -> FiltersMask {
        self.entities
            .get(&entity)
            .map_or_default(|scoped| scoped.attached)
    }

    /// Iterates over `(client, granted_mask)` entries for `entity` in ascending client order.
    pub fn granted(&self, entity: Entity) -> impl Iterator<Item = (Entity, FiltersMask)> {
        self.entities
            .get(&entity)
            .into_iter()
            .flat_map(|scoped| scoped.granted.iter().copied())
    }

    /// Returns the total number of `(entity, client)` granted entries across all entities (`O(S)`).
    pub fn granted_len(&self) -> usize {
        self.entities.values().map(|s| s.granted.len()).sum()
    }

    /// Returns `true` if no entities currently have attached scope bits.
    pub fn is_empty(&self) -> bool {
        self.entities.is_empty()
    }

    fn is_granted(&self, entity: Entity, client: Entity, bit: FilterBit) -> bool {
        self.entities.get(&entity).is_some_and(|scoped| {
            scoped
                .granted
                .binary_search_by_key(&client, |&(c, _)| c)
                .is_ok_and(|idx| scoped.granted[idx].1.contains(bit))
        })
    }

    fn is_granted_to_all(&self, entity: Entity, bit: FilterBit, sorted_clients: &[Entity]) -> bool {
        let Some(scoped) = self.entities.get(&entity) else {
            return false;
        };
        if !scoped.attached.contains(bit) || scoped.granted.len() < sorted_clients.len() {
            return false;
        }
        let mut granted = scoped.granted.iter();
        for &client in sorted_clients {
            loop {
                let Some(&(g_client, g_mask)) = granted.next() else {
                    return false;
                };
                match g_client.cmp(&client) {
                    Ordering::Less => continue,
                    Ordering::Equal => {
                        if !g_mask.contains(bit) {
                            return false;
                        }
                        break;
                    }
                    Ordering::Greater => return false,
                }
            }
        }
        true
    }

    fn attach_bit(&mut self, entity: Entity, bit: FilterBit) -> bool {
        match self.entities.entry(entity) {
            Entry::Occupied(mut entry) => {
                let scoped = entry.get_mut();
                if scoped.attached.contains(bit) {
                    return false;
                }
                scoped.attached.insert(bit);
                true
            }
            Entry::Vacant(entry) => {
                entry.insert(ScopedEntity {
                    attached: bit_mask(bit),
                    granted: SmallVec::new(),
                });
                true
            }
        }
    }

    fn write_granted(
        &mut self,
        entity: Entity,
        client: Entity,
        bit: FilterBit,
        granted: bool,
    ) -> bool {
        let Some(scoped) = self.entities.get_mut(&entity) else {
            return false;
        };
        if !scoped.attached.contains(bit) {
            return false;
        }

        match scoped.granted.binary_search_by_key(&client, |&(c, _)| c) {
            Ok(idx) => {
                let mask = &mut scoped.granted[idx].1;
                if granted {
                    if mask.contains(bit) {
                        return false;
                    }
                    mask.insert(bit);
                } else {
                    if !mask.contains(bit) {
                        return false;
                    }
                    mask.remove(bit);
                    if mask.is_empty() {
                        scoped.granted.remove(idx);
                        Self::remove_reverse_entry(&mut self.by_client, client, entity);
                    }
                }
                true
            }
            Err(idx) => {
                if !granted {
                    return false;
                }
                scoped.granted.insert(idx, (client, bit_mask(bit)));
                self.by_client.entry(client).or_default().insert(entity);
                true
            }
        }
    }

    fn detach_bit(&mut self, entity: Entity, bit: FilterBit) -> usize {
        let Entry::Occupied(mut entry) = self.entities.entry(entity) else {
            return 0;
        };
        let scoped = entry.get_mut();
        if !scoped.attached.contains(bit) {
            return 0;
        }
        scoped.attached.remove(bit);

        let mut changed = 0;
        let by_client = &mut self.by_client;
        scoped.granted.retain(|(client, mask)| {
            if mask.contains(bit) {
                changed += 1;
                mask.remove(bit);
                if mask.is_empty() {
                    Self::remove_reverse_entry(by_client, *client, entity);
                    return false;
                }
            }
            true
        });

        if scoped.attached.is_empty() {
            debug_assert!(scoped.granted.is_empty());
            entry.remove();
        }
        changed
    }

    /// Rebuilds the allow-list of `bit` on `entity` in one sorted merge (`O(g + w)`, or
    /// `O(C + w)` when materializing from `base_all`). Returns the number of entries whose
    /// granted mask changed.
    fn merge_bit(
        &mut self,
        entity: Entity,
        bit: FilterBit,
        base_all: Option<&[Entity]>,
        finals: &[(Entity, bool)],
    ) -> usize {
        let Some(scoped) = self.entities.get_mut(&entity) else {
            return 0;
        };
        debug_assert!(scoped.attached.contains(bit));

        let old_granted = mem::take(&mut scoped.granted);
        let mut old_iter = old_granted.into_iter().peekable();
        let mut base_iter = base_all.into_iter().flatten().copied().peekable();
        let mut finals_iter = finals.iter().copied().peekable();
        let mut changed = 0;

        loop {
            let next_old = old_iter.peek().map(|&(c, _)| c);
            let next_base = base_iter.peek().copied();
            let next_final = finals_iter.peek().map(|&(c, _)| c);
            let Some(client) = [next_old, next_base, next_final]
                .into_iter()
                .flatten()
                .min()
            else {
                break;
            };

            let old_mask = old_iter.next_if(|&(c, _)| c == client).map(|(_, m)| m);
            let in_base = base_iter.next_if(|&c| c == client).is_some();
            let final_write = finals_iter.next_if(|&(c, _)| c == client).map(|(_, v)| v);

            let grant_bit =
                final_write.unwrap_or_else(|| in_base || old_mask.is_some_and(|m| m.contains(bit)));
            let mut mask = old_mask.unwrap_or_default();
            if grant_bit {
                mask.insert(bit);
            } else {
                mask.remove(bit);
            }

            let mask_changed = match old_mask {
                Some(old) => old != mask,
                None => !mask.is_empty(),
            };
            if mask_changed {
                changed += 1;
            }

            match (old_mask.is_some(), mask.is_empty()) {
                (false, false) => {
                    self.by_client.entry(client).or_default().insert(entity);
                }
                (true, true) => {
                    Self::remove_reverse_entry(&mut self.by_client, client, entity);
                }
                _ => {}
            }

            if !mask.is_empty() {
                scoped.granted.push((client, mask));
            }
        }

        changed
    }

    /// Removes `entity` and all of its grant entries (`O(g)`), returning the number of removed
    /// `(entity, client)` entries.
    pub(crate) fn remove_entity(&mut self, entity: Entity) -> usize {
        let Some(scoped) = self.entities.remove(&entity) else {
            return 0;
        };
        for (client, _) in &scoped.granted {
            Self::remove_reverse_entry(&mut self.by_client, *client, entity);
        }
        scoped.granted.len()
    }

    /// Removes `client` from every entity's grant list using the reverse index (`O(V_c * g)`).
    ///
    /// Attached bits remain attached even when their grant list becomes empty.
    fn remove_client(&mut self, client: Entity) {
        let Some(entities) = self.by_client.remove(&client) else {
            return;
        };
        for entity in entities {
            let Some(scoped) = self.entities.get_mut(&entity) else {
                continue;
            };
            if let Ok(idx) = scoped.granted.binary_search_by_key(&client, |&(c, _)| c) {
                scoped.granted.remove(idx);
            }
        }
    }

    /// Clears all attached scope bits, grant lists, and reverse-index entries.
    pub(crate) fn clear(&mut self) {
        self.entities.clear();
        self.by_client.clear();
    }

    fn remove_reverse_entry(
        by_client: &mut EntityHashMap<EntityHashSet>,
        client: Entity,
        entity: Entity,
    ) {
        if let Entry::Occupied(mut entities) = by_client.entry(client) {
            entities.get_mut().remove(&entity);
            if entities.get().is_empty() {
                entities.remove();
            }
        }
    }
}

/// `on_discard` hook for [`ClientVisibility`] that releases the client's grant entries.
pub(super) fn release_grants(mut world: DeferredWorld, ctx: HookContext) {
    if let Some(mut grants) = world.get_resource_mut::<VisibilityGrants>() {
        grants.remove_client(ctx.entity);
    }
}

/// A single visibility write for [`VisibilityWriter::write_many`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VisibilityWrite {
    /// Target entity whose visibility is updated.
    pub entity: Entity,
    /// Client entity receiving the update.
    pub client: Entity,
    /// Registered visibility scope bit.
    pub bit: FilterBit,
    /// `true` to grant visibility, `false` to revoke it.
    pub visible: bool,
}

#[derive(Default)]
pub(super) struct WriteScratch {
    clients: Vec<Entity>,
    writes: Vec<VisibilityWrite>,
    finals: Vec<(Entity, bool)>,
}

pub(super) type ClientVisQuery<'w, 's> = Query<
    'w,
    's,
    (
        Entity,
        &'static mut ClientVisibility,
        Option<&'static ClientTicks>,
    ),
    AllowDisabling,
>;

/// Single write entry point for [`VisibilityGrants`] and its `changed`/`lost` side effects on
/// [`ClientVisibility`].
///
/// The server send pass reads [`VisibilityGrants::hidden`] directly; [`ClientVisibility::set`] is
/// the compatibility queue that feeds into the same grouped merge at the start of
/// [`ServerSystems::Send`](crate::server::ServerSystems::Send).
///
/// When a manual bit is already attached with some clients ungranted, newly added clients,
/// including clients whose [`ClientVisibility`] was removed and re-inserted, default to hidden
/// on that bit. [`Self::write_many`] detaches an attached bit once all current clients are
/// granted, making future clients visible by default.
///
/// Writes whose `client` lacks [`ClientVisibility`] are discarded and logged at `debug` level
/// so no orphaned client entries remain.
#[derive(SystemParam)]
pub struct VisibilityWriter<'w, 's> {
    grants: ResMut<'w, VisibilityGrants>,
    clients: ClientVisQuery<'w, 's>,
    scratch: Local<'s, WriteScratch>,
    #[cfg(feature = "op_counters")]
    ops: OpsParam<'w>,
    #[cfg(not(feature = "op_counters"))]
    ops: OpsParam<'s>,
}

/// System parameter for [`apply_visibility_writes`](super::apply_visibility_writes) that drains
/// queued [`ClientVisibility::set`] writes into [`VisibilityGrants`].
///
/// Drops writes targeting entities that are neither alive nor buffered for despawn in this send
/// pass, so stale writes from earlier ticks do not leak dead entity entries while same-tick
/// despawns still apply before despawn collection cleans them up. If [`VisibilityGrants`] is
/// absent, queued writes are discarded and logged once at `debug` level.
#[derive(SystemParam)]
pub struct VisibilityWriteQueue<'w, 's> {
    grants: Option<ResMut<'w, VisibilityGrants>>,
    clients: ClientVisQuery<'w, 's>,
    scratch: Local<'s, WriteScratch>,
    entities: &'w Entities,
    despawn_buffer: Option<Res<'w, DespawnBuffer>>,
    #[cfg(feature = "op_counters")]
    ops: Option<ResMut<'w, crate::server::ReplicationOps>>,
    #[cfg(not(feature = "op_counters"))]
    ops: OpsParam<'s>,
}

impl VisibilityWriteQueue<'_, '_> {
    pub(super) fn apply(&mut self) {
        let Some(grants) = self.grants.as_deref_mut() else {
            let mut discarded = 0usize;
            for (_, mut visibility, _) in &mut self.clients {
                if visibility.queued_len() == 0 {
                    continue;
                }
                discarded += visibility.queued_len();
                visibility.clear_queued();
            }
            if discarded > 0 {
                debug!(
                    "discarding {discarded} queued visibility writes because `VisibilityGrants` is absent"
                );
            }
            return;
        };

        self.scratch.writes.clear();
        let mut dropped_missing = 0usize;
        for (client, mut visibility, _) in &mut self.clients {
            if visibility.queued_len() == 0 {
                continue;
            }
            visibility.drain_queued_into(client, &mut self.scratch.writes, |entity| {
                let alive_or_despawning = self.entities.contains(entity)
                    || self
                        .despawn_buffer
                        .as_deref()
                        .is_some_and(|buf| buf.contains(&entity));
                if !alive_or_despawning {
                    dropped_missing += 1;
                }
                alive_or_despawning
            });
        }
        if dropped_missing > 0 {
            debug!("discarded {dropped_missing} queued visibility writes for despawned entities");
        }

        #[cfg(feature = "op_counters")]
        let ops = self.ops.as_deref_mut();
        #[cfg(not(feature = "op_counters"))]
        let ops = Some(&mut *self.ops);

        apply_grouped_writes(grants, &mut self.clients, &mut self.scratch, ops);
    }
}

impl VisibilityWriter<'_, '_> {
    pub(crate) fn record_is_visible(&mut self, count: usize) {
        self.ops.record(ReplicationOp::IsVisibleCall, count);
    }
    /// Attaches `bit` to `entity` with an empty allow-list (hidden from everyone).
    ///
    /// Does nothing if `bit` is already attached. Produces no `changed`/`lost` effects for
    /// existing holders; for an already-held entity, follow up with [`Self::revoke`] or use
    /// [`Self::write_many`].
    pub fn attach(&mut self, entity: Entity, bit: FilterBit) {
        self.grants.attach_bit(entity, bit);
    }

    /// Grants `client` access to `bit` on `entity` (`O(g)` in the entity's grant list).
    ///
    /// Does nothing if `bit` is not attached to `entity`, or if `client` already has `bit`.
    /// Unlike [`Self::write_many`], granting the last remaining client does not detach `bit` so
    /// single writes stay `O(g)` instead of `O(C)`.
    pub fn grant(&mut self, entity: Entity, bit: FilterBit, client: Entity) {
        let Ok((_, mut visibility, _)) = self.clients.get_mut(client) else {
            debug!("ignoring visibility grant for entity `{entity}` on non-client `{client}`");
            return;
        };
        if !self.grants.attached(entity).contains(bit) {
            return;
        }
        if self.grants.write_granted(entity, client, bit, true) {
            visibility.mark_revealed(entity, bit);
            self.ops.record(ReplicationOp::GrantWrite, 1);
        }
    }

    /// Revokes `client`'s access to `bit` on `entity`.
    ///
    /// Takes `O(g)` when `bit` is already attached. If `bit` is unattached, materializes it with
    /// all other current clients granted (`O(C log C)`). Unconditionally marks `changed` and
    /// `lost` if `client` currently holds `entity`.
    pub fn revoke(&mut self, entity: Entity, bit: FilterBit, client: Entity) {
        if !self.clients.contains(client) {
            debug!("ignoring visibility revoke for entity `{entity}` on non-client `{client}`");
            return;
        }

        if self.grants.attached(entity).contains(bit) {
            if self.grants.write_granted(entity, client, bit, false) {
                self.ops.record(ReplicationOp::GrantWrite, 1);
            }
        } else {
            fill_sorted_clients(&self.clients, &mut self.scratch.clients);
            self.grants.attach_bit(entity, bit);
            let changed =
                self.grants
                    .merge_bit(entity, bit, Some(&self.scratch.clients), &[(client, false)]);
            self.ops.record(ReplicationOp::GrantWrite, changed);
        }

        if let Ok((_, mut visibility, ticks)) = self.clients.get_mut(client)
            && ticks.is_some_and(|t| t.holds(entity))
        {
            visibility.mark_hidden(entity, bit);
        }
    }

    /// Detaches `bit` from `entity`, making it visible to all clients again (`O(C)`).
    ///
    /// Marks all previously ungranted clients as revealed so non-holders receive the spawn.
    pub fn detach(&mut self, entity: Entity, bit: FilterBit) {
        if !self.grants.attached(entity).contains(bit) {
            return;
        }
        for (client, mut visibility, _) in &mut self.clients {
            if !self.grants.is_granted(entity, client, bit) {
                visibility.mark_revealed(entity, bit);
            }
        }
        let changed = self.grants.detach_bit(entity, bit);
        self.ops.record(ReplicationOp::GrantWrite, changed);
    }

    /// Applies a batch of visibility writes grouped by `(entity, bit)`.
    ///
    /// Writes for the same `(entity, bit, client)` replay effects in call order before merging
    /// into storage (`O(w log w)` worst case, plus `O(C log C)` once if any group materializes or
    /// checks whether all current clients are now granted so the bit can be detached).
    pub fn write_many(&mut self, writes: impl IntoIterator<Item = VisibilityWrite>) {
        self.scratch.writes.clear();
        for write in writes {
            if self.clients.contains(write.client) {
                self.scratch.writes.push(write);
            } else {
                debug!(
                    "ignoring visibility write for entity `{}` on non-client `{}`",
                    write.entity, write.client
                );
            }
        }
        apply_grouped_writes(
            &mut self.grants,
            &mut self.clients,
            &mut self.scratch,
            Some(&mut self.ops),
        );
    }
}

fn apply_grouped_writes(
    grants: &mut VisibilityGrants,
    clients: &mut ClientVisQuery<'_, '_>,
    scratch: &mut WriteScratch,
    mut ops: Option<&mut OpsSink>,
) {
    if scratch.writes.is_empty() {
        return;
    }

    // Stable sort groups by `(entity, *bit, client)` while keeping per-client call order.
    scratch.writes.sort_by_key(|w| (w.entity, *w.bit, w.client));
    let mut clients_ready = false;

    for group in scratch
        .writes
        .chunk_by(|a, b| a.entity == b.entity && a.bit == b.bit)
    {
        let entity = group[0].entity;
        let bit = group[0].bit;
        let was_attached = grants.attached(entity).contains(bit);

        scratch.finals.clear();
        let mut has_final_false = false;

        for client_writes in group.chunk_by(|a, b| a.client == b.client) {
            let client = client_writes[0].client;
            let Ok((_, mut visibility, ticks)) = clients.get_mut(client) else {
                continue;
            };
            let holds = ticks.is_some_and(|t| t.holds(entity));
            let mut current_visible = !was_attached || grants.is_granted(entity, client, bit);

            for &write in client_writes {
                if write.visible {
                    if !current_visible {
                        visibility.mark_revealed(entity, bit);
                        current_visible = true;
                    }
                } else {
                    if holds {
                        visibility.mark_hidden(entity, bit);
                    }
                    current_visible = false;
                }
            }

            if !current_visible {
                has_final_false = true;
            }
            scratch.finals.push((client, current_visible));
        }

        if was_attached {
            let changed = grants.merge_bit(entity, bit, None, &scratch.finals);
            if let Some(ops) = ops.as_deref_mut() {
                ops.record(ReplicationOp::GrantWrite, changed);
            }
            if !has_final_false {
                ensure_sorted_clients(clients, &mut scratch.clients, &mut clients_ready);
                if grants.is_granted_to_all(entity, bit, &scratch.clients) {
                    let detached = grants.detach_bit(entity, bit);
                    if let Some(ops) = ops.as_deref_mut() {
                        ops.record(ReplicationOp::GrantWrite, detached);
                    }
                }
            }
        } else if has_final_false {
            ensure_sorted_clients(clients, &mut scratch.clients, &mut clients_ready);
            grants.attach_bit(entity, bit);
            let changed = grants.merge_bit(entity, bit, Some(&scratch.clients), &scratch.finals);
            if let Some(ops) = ops.as_deref_mut() {
                ops.record(ReplicationOp::GrantWrite, changed);
            }
        }
    }
}

fn fill_sorted_clients(clients: &ClientVisQuery<'_, '_>, out: &mut Vec<Entity>) {
    out.clear();
    out.extend(clients.iter().map(|(entity, _, _)| entity));
    out.sort_unstable();
}

fn ensure_sorted_clients(
    clients: &ClientVisQuery<'_, '_>,
    out: &mut Vec<Entity>,
    ready: &mut bool,
) {
    if !*ready {
        fill_sorted_clients(clients, out);
        *ready = true;
    }
}

fn bit_mask(bit: FilterBit) -> FiltersMask {
    let mut mask = FiltersMask::default();
    mask.insert(bit);
    mask
}

/// Panics unless [`VisibilityGrants`] satisfies its internal invariants.
///
/// Development-only: runs after every send pass in unit tests and with the `op_counters` feature.
#[cfg(all(debug_assertions, any(test, feature = "op_counters")))]
pub(in crate::server) fn check_visibility_grants(
    grants: Res<VisibilityGrants>,
    clients: Query<(), (With<ClientVisibility>, AllowDisabling)>,
) {
    let mut expected_by_client: EntityHashMap<EntityHashSet> = EntityHashMap::default();

    for (&entity, scoped) in &grants.entities {
        assert!(
            !scoped.attached.is_empty(),
            "entity `{entity}` in `VisibilityGrants` must have at least one attached bit"
        );
        let mut prev_client: Option<Entity> = None;
        for &(client, mask) in &scoped.granted {
            assert!(
                clients.contains(client),
                "granted client `{client}` for `{entity}` is missing `ClientVisibility`"
            );
            if let Some(prev) = prev_client {
                assert!(
                    prev < client,
                    "granted clients for `{entity}` are not strictly sorted: `{prev}` >= `{client}`"
                );
            }
            prev_client = Some(client);
            assert!(
                !mask.is_empty(),
                "granted mask for (`{entity}`, `{client}`) must be non-empty"
            );
            for bit in mask.iter() {
                assert!(
                    scoped.attached.contains(bit),
                    "granted bit `{bit:?}` for (`{entity}`, `{client}`) is not attached on `{entity}`"
                );
            }
            assert!(
                expected_by_client.entry(client).or_default().insert(entity),
                "duplicate client `{client}` in granted list for `{entity}`"
            );
        }
    }

    assert_eq!(
        grants.by_client.len(),
        expected_by_client.len(),
        "`by_client` client count does not match granted entries"
    );
    for (&client, entities) in &grants.by_client {
        assert!(
            clients.contains(client),
            "`by_client` client `{client}` is missing `ClientVisibility`"
        );
        assert!(
            !entities.is_empty(),
            "`by_client` contains an empty set for client `{client}`"
        );
        let expected = expected_by_client
            .get(&client)
            .unwrap_or_else(|| panic!("`by_client` has unexpected client `{client}`"));
        assert_eq!(
            entities, expected,
            "`by_client` entities for client `{client}` do not match granted entries"
        );
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use bevy::ecs::{entity_disabling::Disabled, system::RunSystemOnce};

    use super::*;
    use crate::{prelude::RepliconTick, shared::replication::client_ticks::EntityTicks};

    #[test]
    fn derived_masks() {
        let mut world = test_world();
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);
        let entity = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        {
            let grants = world.resource::<VisibilityGrants>();
            assert!(grants.is_empty());
            assert_eq!(grants.granted_len(), 0);
            assert!(grants.hidden(entity, c1).is_empty());
            assert!(grants.attached(entity).is_empty());
        }

        write(&mut world, move |w| w.attach(entity, bit0));
        {
            let grants = world.resource::<VisibilityGrants>();
            assert!(!grants.is_empty());
            assert_eq!(grants.granted_len(), 0);
            assert_eq!(grants.attached(entity), bit_mask(bit0));
            assert!(grants.hidden(entity, c1).contains(bit0));
            assert!(grants.hidden(entity, c2).contains(bit0));
        }

        write(&mut world, move |w| w.grant(entity, bit0, c1));
        {
            let grants = world.resource::<VisibilityGrants>();
            assert_eq!(grants.granted_len(), 1);
            assert!(grants.hidden(entity, c1).is_empty());
            assert!(grants.hidden(entity, c2).contains(bit0));
        }

        // Cross-granting a second bit on the same `(entity, client)` reuses the single entry.
        write(&mut world, move |w| {
            w.attach(entity, bit1);
            w.grant(entity, bit1, c1);
        });
        let grants = world.resource::<VisibilityGrants>();
        assert_eq!(grants.granted_len(), 1);
        let mut expected_mask = bit_mask(bit0);
        expected_mask.insert(bit1);
        assert_eq!(
            grants.granted(entity).collect::<Vec<_>>(),
            vec![(c1, expected_mask)]
        );
        assert!(grants.hidden(entity, c1).is_empty());
        assert_eq!(grants.hidden(entity, c2), expected_mask);
    }

    #[test]
    fn materialization() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let clients: Vec<_> = (0..4).map(|_| spawn_client(&mut world)).collect();

        // Granting an unattached bit allocates zero storage.
        let c0 = clients[0];
        write(&mut world, move |w| w.grant(entity, bit, c0));
        assert!(world.resource::<VisibilityGrants>().is_empty());
        assert_eq!(world.resource::<VisibilityGrants>().granted_len(), 0);
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 0);

        // Revoking 1 of C clients materializes the allow-list with C - 1 entries.
        let revoked = clients[1];
        write(&mut world, move |w| w.revoke(entity, bit, revoked));
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 3);

        let grants = world.resource::<VisibilityGrants>();
        assert_eq!(grants.granted_len(), 3);
        assert!(grants.hidden(entity, revoked).contains(bit));
        for &c in &clients {
            if c != revoked {
                assert!(grants.hidden(entity, c).is_empty());
            }
        }
    }

    #[test]
    fn detach_reveals_ungranted_and_clears_entity() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let granted_holder = spawn_holder(&mut world, entity);
        let ungranted_holder = spawn_holder(&mut world, entity);
        let ungranted_non_holder = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, granted_holder);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 1);
        clear_effects(
            &mut world,
            &[granted_holder, ungranted_holder, ungranted_non_holder],
        );

        write(&mut world, move |w| w.detach(entity, bit));
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 1);

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.is_empty());
        assert!(grants.attached(entity).is_empty());
        assert!(grants.by_client.is_empty());

        for client in [ungranted_holder, ungranted_non_holder] {
            let vis = world.get::<ClientVisibility>(client).unwrap();
            assert!(vis.changed.contains(&entity));
            assert!(vis.iter_lost().next().is_none());
        }
        assert!(
            !world
                .get::<ClientVisibility>(granted_holder)
                .unwrap()
                .changed
                .contains(&entity)
        );
    }

    #[test]
    fn write_many_detaches_when_all_granted_but_single_grant_keeps_attached() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let e_batch = world.spawn_empty().id();
        let e_single = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(e_batch, bit);
            w.grant(e_batch, bit, c1);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 1);

        write(&mut world, move |w| {
            w.write_many([VisibilityWrite {
                entity: e_batch,
                client: c2,
                bit,
                visible: true,
            }]);
        });
        // 1 entry updated by `merge_bit` (`c2`) + 2 entries cleared by `detach_bit` (`c1`, `c2`).
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 3);

        write(&mut world, move |w| {
            w.attach(e_single, bit);
            w.grant(e_single, bit, c1);
            w.grant(e_single, bit, c2);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 2);

        // A newly joined client sees `e_batch` (detached) but not `e_single` (still attached).
        let newcomer = spawn_client(&mut world);
        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.attached(e_batch).is_empty());
        assert!(grants.hidden(e_batch, newcomer).is_empty());
        assert!(grants.attached(e_single).contains(bit));
        assert!(grants.hidden(e_single, newcomer).contains(bit));
    }

    #[test]
    fn write_many_redundant_true_auto_detaches_and_counts_writes() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, c1);
            w.grant(entity, bit, c2);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 2);

        // Redundant `true` write triggers auto-detach; `detach_bit` removes both entries.
        write(&mut world, move |w| {
            w.write_many([VisibilityWrite {
                entity,
                client: c1,
                bit,
                visible: true,
            }]);
        });

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.is_empty());
        assert_eq!(grants.granted_len(), 0);
        assert!(grants.attached(entity).is_empty());
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 2);
    }

    #[test]
    fn redundant_writes_are_no_ops() {
        let mut world = test_world();
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);
        let entity = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit0);
            w.grant(entity, bit0, c1);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 1);
        clear_effects(&mut world, &[c1, c2]);

        write(&mut world, move |w| {
            w.attach(entity, bit0);
            w.grant(entity, bit0, c1);
            w.detach(entity, bit1);
        });

        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 0);

        let grants = world.resource::<VisibilityGrants>();
        assert_eq!(grants.attached(entity), bit_mask(bit0));
        assert_eq!(grants.granted_len(), 1);
        assert!(grants.hidden(entity, c1).is_empty());
        assert!(grants.hidden(entity, c2).contains(bit0));

        for client in [c1, c2] {
            let vis = world.get::<ClientVisibility>(client).unwrap();
            assert!(!vis.changed.contains(&entity));
            assert!(vis.iter_lost().next().is_none());
        }
    }

    #[test]
    fn write_many_preserves_other_attached_bits() {
        let mut world = test_world();
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);
        let mut both = bit_mask(bit0);
        both.insert(bit1);
        let entity = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);
        let c3 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit0);
            w.attach(entity, bit1);
            w.grant(entity, bit0, c1);
            w.grant(entity, bit1, c1);
            w.grant(entity, bit1, c2);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 3);

        // Merging `bit0` keeps `bit1` on both `c1` (removing `bit0`) and `c2` (adding `bit0`).
        write(&mut world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity,
                    client: c1,
                    bit: bit0,
                    visible: false,
                },
                VisibilityWrite {
                    entity,
                    client: c2,
                    bit: bit0,
                    visible: true,
                },
            ]);
        });
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 2);

        let grants = world.resource::<VisibilityGrants>();
        assert_eq!(grants.attached(entity), both);
        assert_eq!(grants.granted_len(), 2);
        let mut expected = vec![(c1, bit_mask(bit1)), (c2, both)];
        expected.sort_by_key(|&(client, _)| client);
        assert_eq!(grants.granted(entity).collect::<Vec<_>>(), expected);
        assert_eq!(grants.hidden(entity, c1), bit_mask(bit0));
        assert!(grants.hidden(entity, c2).is_empty());
        assert_eq!(grants.hidden(entity, c3), both);

        // Auto-detaching `bit0` removes it from all entries while keeping `bit1` intact.
        write(&mut world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity,
                    client: c1,
                    bit: bit0,
                    visible: true,
                },
                VisibilityWrite {
                    entity,
                    client: c3,
                    bit: bit0,
                    visible: true,
                },
            ]);
        });
        // 2 entries updated by `merge_bit` (`c1`, `c3`) + 3 entries cleared by `detach_bit`.
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 5);

        let grants = world.resource::<VisibilityGrants>();
        assert_eq!(grants.attached(entity), bit_mask(bit1));
        assert_eq!(grants.granted_len(), 2);
        let mut expected = vec![(c1, bit_mask(bit1)), (c2, bit_mask(bit1))];
        expected.sort_by_key(|&(client, _)| client);
        assert_eq!(grants.granted(entity).collect::<Vec<_>>(), expected);
        assert!(grants.hidden(entity, c1).is_empty());
        assert!(grants.hidden(entity, c2).is_empty());
        assert_eq!(grants.hidden(entity, c3), bit_mask(bit1));
    }

    #[test]
    fn effects_only_for_holders() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);
        let non_holder = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, holder);
            w.grant(entity, bit, non_holder);
        });
        clear_effects(&mut world, &[holder, non_holder]);

        write(&mut world, move |w| {
            w.revoke(entity, bit, holder);
            w.revoke(entity, bit, non_holder);
        });

        let holder_vis = world.get::<ClientVisibility>(holder).unwrap();
        assert!(holder_vis.changed.contains(&entity));
        assert_eq!(
            holder_vis.iter_lost().collect::<Vec<_>>(),
            vec![(entity, bit_mask(bit))]
        );

        let non_holder_vis = world.get::<ClientVisibility>(non_holder).unwrap();
        assert!(!non_holder_vis.changed.contains(&entity));
        assert!(non_holder_vis.iter_lost().next().is_none());

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.hidden(entity, holder).contains(bit));
        assert!(grants.hidden(entity, non_holder).contains(bit));
    }

    #[test]
    fn repeated_revoke_on_holder() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);

        write(&mut world, move |w| w.revoke(entity, bit, holder));
        #[cfg(feature = "op_counters")]
        let _ = take_grant_writes(&mut world);
        clear_effects(&mut world, &[holder]);

        write(&mut world, move |w| w.revoke(entity, bit, holder));

        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 0);
        assert_eq!(world.resource::<VisibilityGrants>().granted_len(), 0);

        let vis = world.get::<ClientVisibility>(holder).unwrap();
        assert!(vis.changed.contains(&entity));
        assert_eq!(
            vis.iter_lost().collect::<Vec<_>>(),
            vec![(entity, bit_mask(bit))]
        );
    }

    #[test]
    fn lost_cancellation() {
        let bit = FilterBit::new(0);

        // 1. `revoke` then `grant` on a holder.
        let mut world = test_world();
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);
        let _other = spawn_client(&mut world);
        write(&mut world, move |w| {
            w.revoke(entity, bit, holder);
            w.grant(entity, bit, holder);
        });
        assert_lost_cleared_and_changed(&world, holder, entity);
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, holder)
                .is_empty()
        );
        assert_eq!(world.resource::<VisibilityGrants>().granted_len(), 2);

        // 2. `revoke` then `detach` on a holder.
        let mut world = test_world();
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);
        write(&mut world, move |w| {
            w.revoke(entity, bit, holder);
            w.detach(entity, bit);
        });
        assert_lost_cleared_and_changed(&world, holder, entity);
        assert!(world.resource::<VisibilityGrants>().is_empty());

        // 3a. `write_many` `false -> true` when unattached (zero net storage, `changed` still set).
        let mut world = test_world();
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);
        write(&mut world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity,
                    client: holder,
                    bit,
                    visible: false,
                },
                VisibilityWrite {
                    entity,
                    client: holder,
                    bit,
                    visible: true,
                },
            ]);
        });
        assert_lost_cleared_and_changed(&world, holder, entity);
        assert!(world.resource::<VisibilityGrants>().is_empty());

        // 3b. `write_many` `false -> true` when attached.
        let mut world = test_world();
        let entity = world.spawn_empty().id();
        let holder = spawn_holder(&mut world, entity);
        let ungranted = spawn_client(&mut world);
        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, holder);
        });
        clear_effects(&mut world, &[holder, ungranted]);
        write(&mut world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity,
                    client: holder,
                    bit,
                    visible: false,
                },
                VisibilityWrite {
                    entity,
                    client: holder,
                    bit,
                    visible: true,
                },
            ]);
        });
        assert_lost_cleared_and_changed(&world, holder, entity);
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, holder)
                .is_empty()
        );
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, ungranted)
                .contains(bit)
        );
    }

    #[test]
    fn reverse_index_and_invariants() {
        let mut world = test_world();
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);
        let e1 = world.spawn_empty().id();
        let e2 = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(e1, bit0);
            w.attach(e2, bit1);
            w.grant(e1, bit0, c1);
            w.grant(e1, bit0, c2);
            w.grant(e2, bit1, c1);
        });
        write(&mut world, move |w| {
            w.revoke(e1, bit0, c1);
            w.revoke(e1, bit0, c2);
            w.detach(e2, bit1);
        });

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.by_client.is_empty());
        assert_eq!(grants.granted_len(), 0);
        assert!(grants.attached(e1).contains(bit0));
        assert!(grants.attached(e2).is_empty());
    }

    #[test]
    fn write_many_grouping_and_order() {
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);

        // Compare interleaved `write_many` against sequential `grant`/`revoke`.
        let mut batch_world = test_world();
        let mut seq_world = test_world();
        let b_e1 = batch_world.spawn_empty().id();
        let b_e2 = batch_world.spawn_empty().id();
        let b_c1 = spawn_holder(&mut batch_world, b_e1);
        let b_c2 = spawn_holder(&mut batch_world, b_e2);
        let b_c3 = spawn_client(&mut batch_world);

        let s_e1 = seq_world.spawn_empty().id();
        let s_e2 = seq_world.spawn_empty().id();
        let s_c1 = spawn_holder(&mut seq_world, s_e1);
        let s_c2 = spawn_holder(&mut seq_world, s_e2);
        let s_c3 = spawn_client(&mut seq_world);

        write(&mut batch_world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c1,
                    bit: bit0,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e2,
                    client: b_c2,
                    bit: bit1,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c3,
                    bit: bit0,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e2,
                    client: b_c1,
                    bit: bit1,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c2,
                    bit: bit0,
                    visible: true,
                },
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c2,
                    bit: bit0,
                    visible: false,
                },
            ]);
        });
        write(&mut seq_world, move |w| {
            w.revoke(s_e1, bit0, s_c1);
            w.revoke(s_e2, bit1, s_c2);
            w.revoke(s_e1, bit0, s_c3);
            w.revoke(s_e2, bit1, s_c1);
            w.grant(s_e1, bit0, s_c2);
            w.revoke(s_e1, bit0, s_c2);
        });

        let bg = batch_world.resource::<VisibilityGrants>();
        let sg = seq_world.resource::<VisibilityGrants>();
        assert_eq!(bg.granted_len(), sg.granted_len());
        for ((be, bc), (se, sc)) in [
            ((b_e1, b_c1), (s_e1, s_c1)),
            ((b_e1, b_c2), (s_e1, s_c2)),
            ((b_e1, b_c3), (s_e1, s_c3)),
            ((b_e2, b_c1), (s_e2, s_c1)),
            ((b_e2, b_c2), (s_e2, s_c2)),
            ((b_e2, b_c3), (s_e2, s_c3)),
        ] {
            assert_eq!(bg.hidden(be, bc), sg.hidden(se, sc));
        }

        // `true -> false` ends hidden with `lost` and `changed`; `false -> true` ends visible with
        // empty `lost` and `changed`.
        write(&mut batch_world, move |w| {
            w.write_many([
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c1,
                    bit: bit0,
                    visible: true,
                },
                VisibilityWrite {
                    entity: b_e1,
                    client: b_c1,
                    bit: bit0,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e2,
                    client: b_c2,
                    bit: bit1,
                    visible: false,
                },
                VisibilityWrite {
                    entity: b_e2,
                    client: b_c2,
                    bit: bit1,
                    visible: true,
                },
            ]);
        });
        assert!(
            batch_world
                .resource::<VisibilityGrants>()
                .hidden(b_e1, b_c1)
                .contains(bit0)
        );
        assert!(
            batch_world
                .resource::<VisibilityGrants>()
                .hidden(b_e2, b_c2)
                .is_empty()
        );
        let c1_vis = batch_world.get::<ClientVisibility>(b_c1).unwrap();
        assert!(c1_vis.changed.contains(&b_e1));
        assert_eq!(
            c1_vis.iter_lost().collect::<Vec<_>>(),
            vec![(b_e1, bit_mask(bit0))]
        );
        assert_lost_cleared_and_changed(&batch_world, b_c2, b_e2);
    }

    #[test]
    fn non_client_writes_discarded() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let not_a_client = world.spawn_empty().id();

        write(&mut world, move |w| {
            w.grant(entity, bit, not_a_client);
            w.revoke(entity, bit, not_a_client);
            w.write_many([VisibilityWrite {
                entity,
                client: not_a_client,
                bit,
                visible: false,
            }]);
        });

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.is_empty());
        assert_eq!(grants.granted_len(), 0);
        #[cfg(feature = "op_counters")]
        assert_eq!(take_grant_writes(&mut world), 0);
    }

    #[test]
    fn disabled_client_included() {
        let mut world = test_world();
        let disabled_id = world.register_component::<Disabled>();
        world
            .get_resource_or_init::<bevy::ecs::entity_disabling::DefaultQueryFilters>()
            .register_disabling_component(disabled_id);
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let enabled = spawn_client(&mut world);
        let disabled = world.spawn((ClientVisibility::default(), Disabled)).id();
        let mut ticks = ClientTicks::default();
        ticks.insert_held(
            entity,
            EntityTicks::new(RepliconTick::default(), 0, Default::default()),
        );
        world.entity_mut(disabled).insert(ticks);

        // Materialization on `revoke(enabled)` includes the disabled client in the grant list.
        write(&mut world, move |w| w.revoke(entity, bit, enabled));
        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.hidden(entity, disabled).is_empty());
        assert!(grants.hidden(entity, enabled).contains(bit));

        // Batch write revoking the disabled holder marks its `changed` and `lost`.
        write(&mut world, move |w| {
            w.write_many([VisibilityWrite {
                entity,
                client: disabled,
                bit,
                visible: false,
            }]);
        });
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, disabled)
                .contains(bit)
        );
        let vis = world.get::<ClientVisibility>(disabled).unwrap();
        assert!(vis.changed.contains(&entity));
        assert_eq!(
            vis.iter_lost().collect::<Vec<_>>(),
            vec![(entity, bit_mask(bit))]
        );
    }

    #[test]
    fn queued_applied_in_order() {
        let mut world = test_world();
        world.init_resource::<DespawnBuffer>();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let client = spawn_holder(&mut world, entity);

        {
            let mut visibility = world.get_mut::<ClientVisibility>(client).unwrap();
            visibility.set(entity, bit, false);
            visibility.set(entity, bit, true);
        }
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, client)
                .is_empty()
        );
        {
            let vis = world.get::<ClientVisibility>(client).unwrap();
            assert!(vis.iter_lost().next().is_none());
            assert!(vis.changed.is_empty());
        }

        apply_queue(&mut world);
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, client)
                .is_empty()
        );
        assert_lost_cleared_and_changed(&world, client, entity);

        clear_effects(&mut world, &[client]);
        {
            let mut visibility = world.get_mut::<ClientVisibility>(client).unwrap();
            visibility.set(entity, bit, true);
            visibility.set(entity, bit, false);
        }
        apply_queue(&mut world);
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, client)
                .contains(bit)
        );
        let vis = world.get::<ClientVisibility>(client).unwrap();
        assert!(vis.iter_lost().any(|(e, m)| e == entity && m.contains(bit)));
        assert!(vis.changed.contains(&entity));
    }

    #[test]
    fn remove_entity_clears_grants_and_reverse_index() {
        let mut world = test_world();
        let bit0 = FilterBit::new(0);
        let bit1 = FilterBit::new(1);
        let entity = world.spawn_empty().id();
        let c1 = spawn_client(&mut world);
        let c2 = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit0);
            w.attach(entity, bit1);
            w.grant(entity, bit0, c1);
            w.grant(entity, bit1, c2);
        });
        assert_eq!(world.resource::<VisibilityGrants>().granted_len(), 2);

        let removed = world
            .resource_mut::<VisibilityGrants>()
            .remove_entity(entity);
        assert_eq!(removed, 2);
        assert!(world.resource::<VisibilityGrants>().is_empty());
        assert!(world.resource::<VisibilityGrants>().by_client.is_empty());
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();
    }

    #[test]
    fn on_discard_releases_client_on_replace_remove_and_despawn() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let c_replace = spawn_client(&mut world);
        let c_remove = spawn_client(&mut world);
        let c_despawn = spawn_client(&mut world);
        let c_kept = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, c_replace);
            w.grant(entity, bit, c_remove);
            w.grant(entity, bit, c_despawn);
            w.grant(entity, bit, c_kept);
        });

        // 1. Replace `ClientVisibility`.
        world
            .entity_mut(c_replace)
            .insert(ClientVisibility::default());
        assert_eq!(
            world
                .resource::<VisibilityGrants>()
                .granted(entity)
                .map(|(c, _)| c)
                .collect::<Vec<_>>(),
            {
                let mut expected = vec![c_remove, c_despawn, c_kept];
                expected.sort_unstable();
                expected
            }
        );
        assert!(
            world
                .resource::<VisibilityGrants>()
                .hidden(entity, c_replace)
                .contains(bit)
        );
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();

        // 2. Remove `ClientVisibility`.
        world.entity_mut(c_remove).remove::<ClientVisibility>();
        assert!(
            !world
                .resource::<VisibilityGrants>()
                .by_client
                .contains_key(&c_remove)
        );
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();

        // 3. Despawn client.
        world.despawn(c_despawn);
        assert_eq!(
            world
                .resource::<VisibilityGrants>()
                .granted(entity)
                .map(|(c, _)| c)
                .collect::<Vec<_>>(),
            vec![c_kept]
        );
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();
    }

    #[test]
    fn apply_visibility_writes_missing_grants_discards_queue() {
        let mut world = World::new();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let client = spawn_client(&mut world);

        world
            .get_mut::<ClientVisibility>(client)
            .unwrap()
            .set(entity, bit, false);
        assert_eq!(
            world.get::<ClientVisibility>(client).unwrap().queued_len(),
            1
        );

        world
            .run_system_once(super::super::apply_visibility_writes)
            .unwrap();
        assert_eq!(
            world.get::<ClientVisibility>(client).unwrap().queued_len(),
            0
        );
    }

    #[test]
    fn apply_visibility_writes_drops_dead_entities_unless_in_despawn_buffer() {
        let mut world = test_world();
        world.init_resource::<DespawnBuffer>();
        let bit = FilterBit::new(0);
        let dead = world.spawn_empty().id();
        let despawning = world.spawn_empty().id();
        let client = spawn_client(&mut world);

        world.despawn(dead);
        world.despawn(despawning);
        world.resource_mut::<DespawnBuffer>().push(despawning);

        {
            let mut vis = world.get_mut::<ClientVisibility>(client).unwrap();
            vis.set(dead, bit, false);
            vis.set(despawning, bit, false);
        }
        apply_queue(&mut world);

        let grants = world.resource::<VisibilityGrants>();
        assert!(grants.attached(dead).is_empty());
        assert!(grants.hidden(despawning, client).contains(bit));
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "is missing `ClientVisibility`")]
    fn check_visibility_grants_panics_for_granted_client_without_component() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let client = spawn_client(&mut world);

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, client);
        });

        // Remove `VisibilityGrants` before removing `ClientVisibility` so `on_discard` is skipped.
        let grants = world.remove_resource::<VisibilityGrants>().unwrap();
        world.entity_mut(client).remove::<ClientVisibility>();
        world.insert_resource(grants);

        world.run_system_once(check_visibility_grants).unwrap();
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "`by_client` client")]
    fn check_visibility_grants_panics_for_by_client_without_component() {
        let mut world = test_world();
        let bit = FilterBit::new(0);
        let entity = world.spawn_empty().id();
        let client = spawn_client(&mut world);
        let non_client = world.spawn_empty().id();

        write(&mut world, move |w| {
            w.attach(entity, bit);
            w.grant(entity, bit, client);
        });

        let mut grants = world.resource_mut::<VisibilityGrants>();
        let entries = grants.by_client.remove(&client).unwrap();
        grants.by_client.insert(non_client, entries);

        world.run_system_once(check_visibility_grants).unwrap();
    }

    fn apply_queue(world: &mut World) {
        world
            .run_system_once(super::super::apply_visibility_writes)
            .unwrap();
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();
    }

    fn test_world() -> World {
        let mut world = World::new();
        world.init_resource::<VisibilityGrants>();
        #[cfg(feature = "op_counters")]
        world.init_resource::<crate::server::ReplicationOps>();
        world
    }

    fn spawn_client(world: &mut World) -> Entity {
        world.spawn(ClientVisibility::default()).id()
    }

    fn spawn_holder(world: &mut World, held: Entity) -> Entity {
        let mut ticks = ClientTicks::default();
        ticks.insert_held(
            held,
            EntityTicks::new(RepliconTick::default(), 0, Default::default()),
        );
        world.spawn((ClientVisibility::default(), ticks)).id()
    }

    fn write(world: &mut World, f: impl FnOnce(&mut VisibilityWriter) + Send + Sync + 'static) {
        let mut f = Some(f);
        world
            .run_system_once(move |mut writer: VisibilityWriter| {
                if let Some(f) = f.take() {
                    f(&mut writer);
                }
            })
            .unwrap();
        #[cfg(debug_assertions)]
        world.run_system_once(check_visibility_grants).unwrap();
    }

    fn clear_effects(world: &mut World, clients: &[Entity]) {
        for &client in clients {
            let mut vis = world.get_mut::<ClientVisibility>(client).unwrap();
            vis.changed.clear();
            let _ = vis.drain_lost().count();
        }
    }

    fn assert_lost_cleared_and_changed(world: &World, client: Entity, entity: Entity) {
        let vis = world.get::<ClientVisibility>(client).unwrap();
        assert!(vis.changed.contains(&entity));
        assert!(vis.iter_lost().next().is_none());
    }

    #[cfg(feature = "op_counters")]
    fn take_grant_writes(world: &mut World) -> u64 {
        let mut ops = world.resource_mut::<crate::server::ReplicationOps>();
        ops.begin_send_pass();
        ops.grant_writes
    }
}
