//! Deterministic operation counts for the server send pass, and the shard override that makes
//! them comparable across planning shard counts.
//!
//! The real counters exist only with the development-only `op_counters` feature; without it the
//! systems take a zero-sized `NoReplicationOps` whose `record` compiles to nothing.

#[cfg(feature = "op_counters")]
use core::num::NonZeroUsize;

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
    OutsidePassHolder,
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
    /// [`VisibilityGrants`](super::visibility::grants::VisibilityGrants), once per evaluated pair
    /// for per-client sources. A per-entity source resolves its entry once in each planning shard
    /// that routes one of its candidate clients but counts once per source entity, so the count
    /// does not depend on the shard count.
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
    /// Planning shards the send pass used: 1 when it planned on the calling thread, more when it
    /// split the clients across [`ComputeTaskPool`](bevy::tasks::ComputeTaskPool) tasks.
    pub plan_shards: u64,
    /// Entity holders a planning shard routed and skipped because their client is outside the
    /// pass. Every holder belongs to exactly one shard, so the count does not depend on the
    /// shard count.
    pub outside_pass_holders: u64,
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
            ReplicationOp::OutsidePassHolder => &mut self.outside_pass_holders,
        };
        *counter += count;
    }

    /// Records that the send pass planned with `shards` shards.
    pub(crate) fn record_plan_shards(&mut self, shards: usize) {
        self.plan_shards = self.plan_shards.max(shards as u64);
    }

    /// Adds every counter of `other`, merging the counts of one planning task into the pass;
    /// [`Self::plan_shards`] keeps the larger of the two.
    ///
    /// Destructures `other` without `..`, so a new counter field does not compile until it is
    /// added here too.
    pub(crate) fn accumulate(&mut self, other: &Self) {
        let Self {
            pair_evaluations,
            visibility_lookups,
            client_ticks_lookups,
            snapshot_serializations,
            diff_serializations,
            scanned_entities,
            is_visible_calls,
            grant_cleanups,
            grant_writes,
            plan_shards,
            outside_pass_holders,
            pending_is_visible_calls,
            pending_grant_writes,
        } = *other;
        self.pair_evaluations += pair_evaluations;
        self.visibility_lookups += visibility_lookups;
        self.client_ticks_lookups += client_ticks_lookups;
        self.snapshot_serializations += snapshot_serializations;
        self.diff_serializations += diff_serializations;
        self.scanned_entities += scanned_entities;
        self.is_visible_calls += is_visible_calls;
        self.grant_cleanups += grant_cleanups;
        self.grant_writes += grant_writes;
        self.record_plan_shards(plan_shards as usize);
        self.outside_pass_holders += outside_pass_holders;
        self.pending_is_visible_calls += pending_is_visible_calls;
        self.pending_grant_writes += pending_grant_writes;
    }

    /// The pass's counters as `(name, count)` pairs for metrics export, in field order.
    /// The `pending_*` fields are between-pass accumulators and are not exported.
    ///
    /// Destructures without `..`, so a new counter field does not compile until it is
    /// named here too.
    pub fn counters(&self) -> [(&'static str, u64); 11] {
        let Self {
            pair_evaluations,
            visibility_lookups,
            client_ticks_lookups,
            snapshot_serializations,
            diff_serializations,
            scanned_entities,
            is_visible_calls,
            grant_cleanups,
            grant_writes,
            plan_shards,
            outside_pass_holders,
            pending_is_visible_calls: _,
            pending_grant_writes: _,
        } = *self;
        [
            ("pair_evaluations", pair_evaluations),
            ("visibility_lookups", visibility_lookups),
            ("client_ticks_lookups", client_ticks_lookups),
            ("snapshot_serializations", snapshot_serializations),
            ("diff_serializations", diff_serializations),
            ("scanned_entities", scanned_entities),
            ("is_visible_calls", is_visible_calls),
            ("grant_cleanups", grant_cleanups),
            ("grant_writes", grant_writes),
            ("plan_shards", plan_shards),
            ("outside_pass_holders", outside_pass_holders),
        ]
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

    #[inline(always)]
    pub(crate) fn record_plan_shards(&mut self, _shards: usize) {}

    #[inline(always)]
    pub(crate) fn accumulate(&mut self, _other: &Self) {}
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

/// Forces the number of planning shards in the server send pass.
///
/// Development-only (`op_counters` feature, rejected in release builds). Without it the send pass
/// plans with one shard per [`ComputeTaskPool`](bevy::tasks::ComputeTaskPool) thread. Tests
/// insert it to run the sharded path regardless of the machine: on a single-threaded pool the
/// shards are still separate tasks of one `scope`, run one after another on the calling thread,
/// so their output can be compared across shard counts without depending on thread scheduling.
#[cfg(feature = "op_counters")]
#[derive(Resource, Debug, Clone, Copy)]
pub struct PlanShards(pub NonZeroUsize);

/// System parameter giving access to [`PlanShards`].
#[cfg(feature = "op_counters")]
pub(crate) type PlanShardsParam<'w> = Option<Res<'w, PlanShards>>;
#[cfg(not(feature = "op_counters"))]
pub(crate) type PlanShardsParam = ();

/// Returns the shard count forced by [`PlanShards`], if any.
#[cfg(feature = "op_counters")]
pub(crate) fn forced_shards(shards: &PlanShardsParam) -> Option<usize> {
    shards.as_deref().map(|shards| shards.0.get())
}

/// Returns `None`: shard counts are forced only with `op_counters`.
#[cfg(not(feature = "op_counters"))]
#[inline(always)]
pub(crate) fn forced_shards(_shards: &PlanShardsParam) -> Option<usize> {
    None
}

#[cfg(all(test, feature = "op_counters"))]
mod tests {
    use super::*;

    #[test]
    fn accumulate_adds_every_counter() {
        let ops = [
            ReplicationOp::PairEvaluation,
            ReplicationOp::VisibilityLookup,
            ReplicationOp::ClientTicksLookup,
            ReplicationOp::SnapshotSerialization,
            ReplicationOp::DiffSerialization,
            ReplicationOp::ScannedEntity,
            ReplicationOp::IsVisibleCall,
            ReplicationOp::GrantCleanup,
            ReplicationOp::GrantWrite,
            ReplicationOp::OutsidePassHolder,
        ];
        let mut shard = ReplicationOps {
            is_visible_calls: 100,
            grant_writes: 200,
            ..Default::default()
        };
        shard.record_plan_shards(3);
        for (count, &op) in ops.iter().enumerate() {
            shard.record(op, count + 1);
        }

        let mut total = shard;
        total.accumulate(&shard);

        let mut expected = shard;
        for (count, &op) in ops.iter().enumerate() {
            expected.record(op, count + 1);
        }
        expected.is_visible_calls *= 2;
        expected.grant_writes *= 2;
        assert_eq!(total, expected);
        assert_eq!(total.plan_shards, 3);

        let mut larger = ReplicationOps::default();
        larger.record_plan_shards(5);
        total.accumulate(&larger);
        assert_eq!(total.plan_shards, 5);
        total.accumulate(&shard);
        assert_eq!(total.plan_shards, 5);
    }
}
