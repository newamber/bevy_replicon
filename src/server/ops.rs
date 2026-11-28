//! Deterministic operation counts for the server send pass.
//!
//! The real counters exist only with the development-only `op_counters` feature; without it the
//! systems take a zero-sized `NoReplicationOps` whose `record` compiles to nothing.

use bevy::prelude::*;

/// One countable replication operation, see the matching [`ReplicationOps`] field.
#[derive(Clone, Copy)]
pub(crate) enum ReplicationOp {
    PairEvaluation,
    VisibilityLookup,
    ClientTicksLookup,
    SnapshotSerialization,
    DiffSerialization,
    ScannedEntity,
    IsVisibleCall,
    GrantCleanup,
    GrantWrite,
}

/// Operation counts of the last server send pass ([`ServerSystems::Send`](super::ServerSystems::Send)).
///
/// Development-only (`op_counters` feature, rejected in release builds). Tests read it after an
/// update to assert the complexity of replication collection with deterministic numbers instead
/// of timings.
///
/// The send pass resets the collection counters when it starts. [`Self::is_visible_calls`] counts
/// the [`VisibilityFilter::is_visible`](crate::prelude::VisibilityFilter::is_visible) calls made
/// by the visibility observers since the previous send pass; they run outside the pass, so the
/// pass latches them when it starts.
#[cfg(feature = "op_counters")]
#[derive(Resource, Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationOps {
    /// `(entity, client)` pairs whose visibility or tick state is evaluated by the collection
    /// systems, including the clients checked by the change pre-check.
    pub pair_evaluations: u64,
    /// Allow-list resolutions in
    /// [`VisibilityGrants`](super::visibility::grants::VisibilityGrants): once per source
    /// entity for per-entity sources, once per evaluated pair for per-client sources.
    pub visibility_lookups: u64,
    /// Entity lookups in a client's `ClientTicks` table.
    pub client_ticks_lookups: u64,
    /// Full component serializations (snapshots); cache hits are not counted.
    pub snapshot_serializations: u64,
    /// Component diff serializations against a client's diff cursor.
    pub diff_serializations: u64,
    /// Replicated entities scanned for changes.
    pub scanned_entities: u64,
    /// `VisibilityFilter::is_visible` calls since the previous send pass.
    pub is_visible_calls: u64,
    /// Grant entries removed from [`VisibilityGrants`](super::visibility::grants::VisibilityGrants)
    /// when despawning entities (the entity's grant list length `g`); not counted as pair
    /// evaluations.
    pub grant_cleanups: u64,
    /// Allow-list entry mask updates applied via
    /// [`VisibilityWriter`](super::visibility::grants::VisibilityWriter) since the previous send
    /// pass.
    ///
    /// Counts every `(entity, client)` entry whose stored granted mask changed in a storage
    /// operation (including materialization,
    /// [`VisibilityWriter::detach`](super::visibility::grants::VisibilityWriter::detach), and
    /// [`VisibilityWriter::write_many`](super::visibility::grants::VisibilityWriter::write_many)
    /// auto-detach). No-ops that leave all stored granted masks unchanged (such as `attach`,
    /// duplicate `attach`, redundant `grant` or `revoke`, and `detach` of an unattached bit)
    /// contribute 0.
    pub grant_writes: u64,
    pending_is_visible_calls: u64,
    pending_grant_writes: u64,
}

#[cfg(feature = "op_counters")]
impl ReplicationOps {
    /// Resets the counters for a new send pass and latches the `is_visible` calls and
    /// allow-list grant writes made since the previous one.
    pub(crate) fn begin_send_pass(&mut self) {
        let is_visible_calls = self.pending_is_visible_calls;
        let grant_writes = self.pending_grant_writes;
        *self = Self {
            is_visible_calls,
            grant_writes,
            ..Default::default()
        };
    }

    pub(crate) fn record(&mut self, op: ReplicationOp, count: usize) {
        let count = count as u64;
        let counter = match op {
            ReplicationOp::PairEvaluation => &mut self.pair_evaluations,
            ReplicationOp::VisibilityLookup => &mut self.visibility_lookups,
            ReplicationOp::ClientTicksLookup => &mut self.client_ticks_lookups,
            ReplicationOp::SnapshotSerialization => &mut self.snapshot_serializations,
            ReplicationOp::DiffSerialization => &mut self.diff_serializations,
            ReplicationOp::ScannedEntity => &mut self.scanned_entities,
            ReplicationOp::IsVisibleCall => &mut self.pending_is_visible_calls,
            ReplicationOp::GrantCleanup => &mut self.grant_cleanups,
            ReplicationOp::GrantWrite => &mut self.pending_grant_writes,
        };
        *counter += count;
    }
}

/// Counter sink used without the `op_counters` feature.
#[cfg(not(feature = "op_counters"))]
#[derive(Default)]
pub(crate) struct NoReplicationOps;

#[cfg(not(feature = "op_counters"))]
impl NoReplicationOps {
    #[inline(always)]
    pub(crate) fn begin_send_pass(&mut self) {}

    #[inline(always)]
    pub(crate) fn record(&mut self, _op: ReplicationOp, _count: usize) {}
}

/// Counter sink passed to helper functions.
#[cfg(feature = "op_counters")]
pub(crate) type OpsSink = ReplicationOps;
#[cfg(not(feature = "op_counters"))]
pub(crate) type OpsSink = NoReplicationOps;

/// System parameter giving access to the [`OpsSink`].
#[cfg(feature = "op_counters")]
pub(crate) type OpsParam<'w> = ResMut<'w, ReplicationOps>;
#[cfg(not(feature = "op_counters"))]
pub(crate) type OpsParam<'s> = Local<'s, NoReplicationOps>;
