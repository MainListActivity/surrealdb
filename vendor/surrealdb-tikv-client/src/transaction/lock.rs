// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use fail::fail_point;
use log::debug;
use log::error;
use log::warn;
use tokio::sync::RwLock;
use tokio::time::sleep;

use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::backoff::OPTIMISTIC_BACKOFF;
use crate::kv::HexRepr;
use crate::pd::PdClient;
use crate::Key;

use crate::proto::kvrpcpb;
use crate::proto::kvrpcpb::TxnInfo;
use crate::proto::pdpb::Timestamp;
use crate::region::RegionVerId;
use crate::request::plan::handle_region_error;
use crate::request::plan::is_grpc_error;
use crate::request::CollectSingle;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::store::RegionStore;
use crate::timestamp::TimestampExt;
use crate::transaction::requests;
use crate::transaction::requests::new_check_secondary_locks_request;
use crate::transaction::requests::new_check_txn_status_request;
use crate::transaction::requests::CollectSecondaryLocks;
use crate::transaction::requests::SecondaryLocksStatus;
use crate::transaction::requests::TransactionStatus;
use crate::transaction::requests::TransactionStatusKind;
use crate::Error;
use crate::Result;

pub(crate) fn format_key_for_log(key: &[u8]) -> String {
    let prefix_len = key.len().min(16);
    format!("len={}, prefix={}", key.len(), HexRepr(&key[..prefix_len]))
}

/// _Resolves_ the given locks. Returns locks still live. When there is no live locks, all the given locks are resolved.
///
/// If a key has a lock, the latest status of the key is unknown. We need to "resolve" the lock,
/// which means the key is finally either committed or rolled back, before we read the value of
/// the key. We first use `CheckTxnStatus` to get the transaction's final status (committed or
/// rolled back), then use `ResolveLock` to resolve the remaining locks in the transaction.
///
/// An expired async-commit lock needs an extra step in between: TiKV refuses to roll it back
/// via `CheckTxnStatus`, so the transaction's final status is first recovered from all of its
/// secondary locks (`CheckSecondaryLocks`), and then every lock of the transaction is resolved.
pub async fn resolve_locks(
    locks: Vec<kvrpcpb::LockInfo>,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
) -> Result<Vec<kvrpcpb::LockInfo> /* live_locks */> {
    debug!("resolving locks");
    let ts = pd_client.clone().get_timestamp().await?;
    // This vendored client's plans carry no caller timestamp. Zero is TiKV's "do not push the
    // lock's min_commit_ts" value, so a live lock is waited for rather than read past.
    let caller_start_ts = 0;
    let current_ts = ts.version();

    let mut live_locks = Vec::new();
    // Final transaction statuses are cached in the resolver's context, so a transaction met
    // through several locks is queried (or recovered) only once.
    let mut lock_resolver = LockResolver::new(ResolveLocksContext::default());
    // Regions already swept by ResolveLock, per transaction.
    let mut clean_regions: HashMap<u64, HashSet<RegionVerId>> = HashMap::new();
    // We must check txn status for *all* locks, not only TTL-expired ones.
    //
    // TTL only indicates whether a lock is *possibly* orphaned; it does not mean the transaction
    // is still running. A transaction may already be committed/rolled back while its locks are
    // still visible (e.g. cleanup/resolve hasn't finished, retries after region errors, etc.).
    // If we only resolve TTL-expired locks, we can unnecessarily sleep/backoff until TTL even
    // though `CheckTxnStatus` would already report `Committed`/`RolledBack`.
    //
    // This matches the client-go `LockResolver.ResolveLocksWithOpts` flow: query txn status for
    // each encountered lock, then resolve immediately when the status is final.
    for lock in locks {
        let (commit_version, keys) = match lock_resolver
            .action_for_lock(
                &lock,
                caller_start_ts,
                current_ts,
                pd_client.clone(),
                keyspace,
            )
            .await?
        {
            LockAction::Resolve {
                commit_version,
                keys,
            } => (commit_version, keys),
            LockAction::Live(primary_lock) => {
                live_locks.push(primary_lock);
                continue;
            }
            LockAction::Done => continue,
        };
        let regions = clean_regions.entry(lock.lock_version).or_default();
        for key in keys.iter().chain([&lock.key]) {
            resolve_lock_with_retry(
                key.into(),
                lock.lock_version,
                commit_version,
                pd_client.clone(),
                keyspace,
                OPTIMISTIC_BACKOFF,
                regions,
            )
            .await?;
        }
    }
    Ok(live_locks)
}

/// What `resolve_locks` has to do about one encountered lock.
enum LockAction {
    /// The transaction's fate is known: resolve its locks with `commit_version` (zero rolls
    /// back) in the regions of `keys` and of the encountered lock itself.
    Resolve {
        commit_version: u64,
        keys: Vec<Vec<u8>>,
    },
    /// The transaction is still alive; its primary lock is reported back to the caller.
    Live(kvrpcpb::LockInfo),
    /// The lock has been dealt with on its own (a stale pessimistic lock rolled back by
    /// itself) and nothing else needs resolving.
    Done,
}

impl LockAction {
    /// The action for a transaction whose `CheckTxnStatus` answer is taken as is.
    fn from_status(status: &TransactionStatus) -> Self {
        match &status.kind {
            TransactionStatusKind::Committed(ts) => LockAction::Resolve {
                commit_version: ts.version(),
                keys: Vec::new(),
            },
            TransactionStatusKind::RolledBack => LockAction::Resolve {
                commit_version: 0,
                keys: Vec::new(),
            },
            TransactionStatusKind::Locked(_, primary_lock) => {
                LockAction::Live(primary_lock.clone())
            }
        }
    }
}

/// Roll back one pessimistic lock, leaving the rest of its transaction alone. This is
/// client-go's `resolvePessimisticLock`.
async fn pessimistic_rollback_lock(
    lock: &kvrpcpb::LockInfo,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
) -> Result<()> {
    if lock.key == lock.primary_lock {
        // The lock is its transaction's primary: the CheckTxnStatus just sent to this very
        // key, with `resolving_pessimistic_lock` set, has already unlocked it if it had
        // expired. If TiKV reported a different primary instead, the lock at this key has
        // been re-acquired by the transaction and is legitimate.
        return Ok(());
    }
    let for_update_ts = if lock.lock_for_update_ts == 0 {
        u64::MAX
    } else {
        lock.lock_for_update_ts
    };
    let req = requests::new_pessimistic_rollback_request(
        vec![lock.key.clone()],
        lock.lock_version,
        for_update_ts,
    );
    let plan = crate::request::PlanBuilder::new(pd_client, keyspace, req)
        .retry_multi_region(DEFAULT_REGION_BACKOFF)
        .extract_error()
        .plan();
    plan.execute().await?;
    Ok(())
}

/// Resolve every lock of transaction `start_version` in the region holding `key`, unless that
/// region is already in `clean_regions`. ResolveLock sweeps the whole region, so one successful
/// request per region is enough no matter how many of the transaction's keys point to it.
#[allow(clippy::too_many_arguments)]
async fn resolve_lock_with_retry(
    key: &Key,
    start_version: u64,
    commit_version: u64,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    mut backoff: Backoff,
    clean_regions: &mut HashSet<RegionVerId>,
) -> Result<()> {
    debug!("resolving locks with retry");
    let mut attempt = 0;
    loop {
        attempt += 1;
        debug!("resolving locks: attempt {}", attempt);
        let store = pd_client.clone().store_for_key(key).await?;
        let ver_id = store.region_with_leader.ver_id();
        if clean_regions.contains(&ver_id) {
            return Ok(());
        }
        let request = requests::new_resolve_lock_request(start_version, commit_version);
        let plan_builder =
            match crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
                .single_region_with_store(store.clone())
                .await
            {
                Ok(plan_builder) => plan_builder,
                Err(Error::LeaderNotFound { region }) => {
                    pd_client.invalidate_region_cache(region.clone()).await;
                    match backoff.next_delay_duration() {
                        Some(duration) => {
                            sleep(duration).await;
                            continue;
                        }
                        None => return Err(Error::LeaderNotFound { region }),
                    }
                }
                Err(err) => return Err(err),
            };
        let plan = plan_builder.extract_error().plan();
        match plan.execute().await {
            Ok(_) => {
                clean_regions.insert(ver_id);
                return Ok(());
            }
            // Retry on region error
            Err(Error::ExtractedErrors(mut errors)) => {
                // ResolveLockResponse can have at most 1 error
                match errors.pop() {
                    Some(Error::RegionError(e)) => match backoff.next_delay_duration() {
                        Some(duration) => {
                            let region_error_resolved =
                                handle_region_error(pd_client.clone(), *e, store.clone()).await?;
                            if !region_error_resolved {
                                sleep(duration).await;
                            }
                            continue;
                        }
                        None => return Err(Error::RegionError(e)),
                    },
                    Some(Error::KeyError(key_err)) => {
                        // Keyspace is not truncated here because we need full key info for logging.
                        error!(
                            "resolve_lock error, unexpected resolve err: {:?}, lock: {{key: {}, start_version: {}, commit_version: {}}}",
                            key_err,
                            format_key_for_log(key.into()),
                            start_version,
                            commit_version,
                        );
                        return Err(Error::KeyError(key_err));
                    }
                    Some(e) => return Err(e),
                    None => unreachable!(),
                }
            }
            Err(e) if is_grpc_error(&e) => match backoff.next_delay_duration() {
                Some(duration) => {
                    pd_client.invalidate_region_cache(ver_id.clone()).await;
                    if let Ok(store_id) = store.region_with_leader.get_store_id() {
                        pd_client.invalidate_store_cache(store_id).await;
                    }
                    sleep(duration).await;
                    continue;
                }
                None => return Err(e),
            },
            Err(e) => return Err(e),
        }
    }
}

#[derive(Default, Clone)]
pub struct ResolveLocksContext {
    // Record the status of each transaction.
    pub(crate) resolved: Arc<RwLock<HashMap<u64, Arc<TransactionStatus>>>>,
    pub(crate) clean_regions: Arc<RwLock<HashMap<u64, HashSet<RegionVerId>>>>,
}

#[derive(Clone, Copy, Debug)]
pub struct ResolveLocksOptions {
    pub async_commit_only: bool,
    pub batch_size: u32,
}

impl Default for ResolveLocksOptions {
    fn default() -> Self {
        Self {
            async_commit_only: false,
            batch_size: 1024,
        }
    }
}

impl ResolveLocksContext {
    pub async fn get_resolved(&self, txn_id: u64) -> Option<Arc<TransactionStatus>> {
        self.resolved.read().await.get(&txn_id).cloned()
    }

    pub async fn save_resolved(&mut self, txn_id: u64, txn_status: Arc<TransactionStatus>) {
        self.resolved.write().await.insert(txn_id, txn_status);
    }

    pub async fn is_region_cleaned(&self, txn_id: u64, region: &RegionVerId) -> bool {
        self.clean_regions
            .read()
            .await
            .get(&txn_id)
            .map(|regions| regions.contains(region))
            .unwrap_or(false)
    }

    pub async fn save_cleaned_region(&mut self, txn_id: u64, region: RegionVerId) {
        self.clean_regions
            .write()
            .await
            .entry(txn_id)
            .or_insert_with(HashSet::new)
            .insert(region);
    }
}

pub struct LockResolver {
    ctx: ResolveLocksContext,
}

impl LockResolver {
    pub fn new(ctx: ResolveLocksContext) -> Self {
        Self { ctx }
    }

    /// Decide what `resolve_locks` has to do about `lock`: query its transaction's status and,
    /// for an expired async-commit transaction, recover that status from the secondary locks.
    /// This is the per-lock decision of client-go's `LockResolver.resolveLocks`.
    async fn action_for_lock(
        &mut self,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        current_ts: u64,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
    ) -> Result<LockAction> {
        let status = match self
            .get_txn_status_from_lock(
                lock,
                caller_start_ts,
                current_ts,
                false,
                pd_client.clone(),
                keyspace,
            )
            .await
        {
            Ok(status) => status,
            Err(Error::KeyError(key_err))
                if key_err.primary_mismatch.is_some()
                    && lock.lock_type == kvrpcpb::Op::PessimisticLock as i32 =>
            {
                // The encountered pessimistic lock points at a stale primary: the transaction
                // changed its primary after writing this lock (pingcap/tidb#42937). Roll back
                // only this stale lock — the transaction itself may still be alive, and a
                // region-wide ResolveLock could roll back its other, legitimate locks.
                pessimistic_rollback_lock(lock, pd_client, keyspace).await?;
                return Ok(LockAction::Done);
            }
            Err(err) => return Err(err),
        };

        let primary_lock = match &status.kind {
            TransactionStatusKind::Locked(_, primary_lock)
                if status.is_expired && primary_lock.use_async_commit =>
            {
                primary_lock
            }
            TransactionStatusKind::Locked(..) => return Ok(LockAction::from_status(&status)),
            _ if lock.lock_type == kvrpcpb::Op::PessimisticLock as i32 => {
                // The primary named by this pessimistic lock is gone, but that does not settle
                // the transaction's fate: when resolving a pessimistic lock TiKV deliberately
                // writes no rollback record (`LockNotExistDoNothing`,
                // `TtlExpirePessimisticRollback`), because a pessimistic transaction may have
                // moved its primary and still be alive. Whatever the answer, only the
                // encountered lock itself may be removed — a region-wide ResolveLock could roll
                // back the transaction's legitimate locks, prewrite locks included. Pessimistic
                // locks never block reads, so nothing else is waiting on this region either.
                pessimistic_rollback_lock(lock, pd_client, keyspace).await?;
                return Ok(LockAction::Done);
            }
            _ => return Ok(LockAction::from_status(&status)),
        };

        // TiKV will not roll back an expired async-commit primary: the transaction's decision
        // has to be recovered from its secondaries instead.
        let secondary_status = self
            .check_all_secondaries(
                pd_client.clone(),
                keyspace,
                primary_lock.secondaries.clone(),
                lock.lock_version,
            )
            .await?;
        if secondary_status.fallback_2pc {
            // A secondary fell back to plain 2PC, so the primary decides after all. Ask again,
            // this time letting TiKV roll back the expired primary.
            let status = self
                .get_txn_status_from_lock(
                    lock,
                    caller_start_ts,
                    current_ts,
                    true,
                    pd_client,
                    keyspace,
                )
                .await?;
            return Ok(LockAction::from_status(&status));
        }

        let commit_version =
            secondary_status.resolved_commit_version(primary_lock.min_commit_ts)?;
        // The recovered status is final: cache it so further locks of this transaction skip
        // the recovery, as client-go's `resolveAsyncCommitLock` does with `saveResolved`.
        self.ctx
            .save_resolved(
                lock.lock_version,
                Arc::new(TransactionStatus::from_commit_version(commit_version)),
            )
            .await;
        // Every lock of the transaction is resolved, not only the encountered one.
        let mut keys = primary_lock.secondaries.clone();
        keys.push(primary_lock.key.clone());
        Ok(LockAction::Resolve {
            commit_version,
            keys,
        })
    }

    /// _Cleanup_ the given locks. Returns whether all the given locks are resolved.
    ///
    /// Note: Will rollback RUNNING transactions. ONLY use in GC.
    pub async fn cleanup_locks(
        &mut self,
        store: RegionStore,
        locks: Vec<kvrpcpb::LockInfo>,
        pd_client: Arc<impl PdClient>, // TODO: make pd_client a member of LockResolver
        keyspace: Keyspace,
    ) -> Result<()> {
        if locks.is_empty() {
            return Ok(());
        }

        fail_point!("before-cleanup-locks", |_| { Ok(()) });

        let region = store.region_with_leader.ver_id();

        let mut txn_infos = HashMap::new();
        for l in locks {
            let txn_id = l.lock_version;
            if txn_infos.contains_key(&txn_id) || self.ctx.is_region_cleaned(txn_id, &region).await
            {
                continue;
            }

            // Use currentTS = math.MaxUint64 means rollback the txn, no matter the lock is expired or not!
            let mut status = self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    txn_id,
                    l.primary_lock.clone(),
                    0,
                    u64::MAX,
                    true,
                    false,
                    l.lock_type == kvrpcpb::Op::PessimisticLock as i32,
                )
                .await?;

            // If the transaction uses async commit, check_txn_status will reject rolling back the primary lock.
            // Then we need to check the secondary locks to determine the final status of the transaction.
            if let TransactionStatusKind::Locked(_, lock_info) = &status.kind {
                let secondary_status = self
                    .check_all_secondaries(
                        pd_client.clone(),
                        keyspace,
                        lock_info.secondaries.clone(),
                        txn_id,
                    )
                    .await?;
                debug!(
                    "secondary status, txn_id:{}, commit_ts:{:?}, min_commit_version:{}, fallback_2pc:{}",
                    txn_id,
                    secondary_status.commit_ts,
                    secondary_status.min_commit_ts,
                    secondary_status.fallback_2pc,
                );

                if secondary_status.fallback_2pc {
                    debug!("fallback to 2pc, txn_id:{}, check_txn_status again", txn_id);
                    status = self
                        .check_txn_status(
                            pd_client.clone(),
                            keyspace,
                            txn_id,
                            l.primary_lock,
                            0,
                            u64::MAX,
                            true,
                            true,
                            l.lock_type == kvrpcpb::Op::PessimisticLock as i32,
                        )
                        .await?;
                } else {
                    let commit_ts =
                        secondary_status.resolved_commit_version(lock_info.min_commit_ts)?;
                    txn_infos.insert(txn_id, commit_ts);
                    continue;
                }
            }

            match &status.kind {
                TransactionStatusKind::Locked(_, lock_info) => {
                    error!(
                        "cleanup_locks fail to clean locks, this result is not expected. txn_id:{}",
                        txn_id
                    );
                    return Err(Error::ResolveLockError(vec![lock_info.clone()]));
                }
                TransactionStatusKind::Committed(ts) => txn_infos.insert(txn_id, ts.version()),
                TransactionStatusKind::RolledBack => txn_infos.insert(txn_id, 0),
            };
        }

        debug!(
            "batch resolve locks, region:{:?}, txn:{:?}",
            store.region_with_leader.ver_id(),
            txn_infos
        );
        let mut txn_ids = Vec::with_capacity(txn_infos.len());
        let mut txn_info_vec = Vec::with_capacity(txn_infos.len());
        for (txn_id, commit_ts) in txn_infos.into_iter() {
            txn_ids.push(txn_id);
            let mut txn_info = TxnInfo::default();
            txn_info.txn = txn_id;
            txn_info.status = commit_ts;
            txn_info_vec.push(txn_info);
        }
        let cleaned_region = self
            .batch_resolve_locks(pd_client.clone(), keyspace, store.clone(), txn_info_vec)
            .await?;
        for txn_id in txn_ids {
            self.ctx
                .save_cleaned_region(txn_id, cleaned_region.clone())
                .await;
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn check_txn_status(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        txn_id: u64,
        primary: Vec<u8>,
        caller_start_ts: u64,
        current_ts: u64,
        rollback_if_not_exist: bool,
        force_sync_commit: bool,
        resolving_pessimistic_lock: bool,
    ) -> Result<Arc<TransactionStatus>> {
        if let Some(txn_status) = self.ctx.get_resolved(txn_id).await {
            return Ok(txn_status);
        }

        // CheckTxnStatus may meet the following cases:
        // 1. LOCK
        // 1.1 Lock expired -- orphan lock, fail to update TTL, crash recovery etc.
        // 1.2 Lock TTL -- active transaction holding the lock.
        // 2. NO LOCK
        // 2.1 Txn Committed
        // 2.2 Txn Rollbacked -- rollback itself, rollback by others, GC tomb etc.
        // 2.3 No lock -- pessimistic lock rollback, concurrence prewrite.
        let req = new_check_txn_status_request(
            primary,
            txn_id,
            caller_start_ts,
            current_ts,
            rollback_if_not_exist,
            force_sync_commit,
            resolving_pessimistic_lock,
        );
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, req)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .merge(CollectSingle)
            .extract_error()
            .post_process_default()
            .plan();
        let mut status: TransactionStatus = match plan.execute().await {
            Ok(status) => status,
            Err(Error::ExtractedErrors(mut errors)) | Err(Error::MultipleKeyErrors(mut errors)) => {
                match errors.pop() {
                    Some(Error::KeyError(key_err)) => {
                        if let Some(txn_not_found) = key_err.txn_not_found {
                            return Err(Error::TxnNotFound(txn_not_found));
                        }
                        // A PrimaryMismatch error propagates to `resolve_locks`, which rolls
                        // back the stale pessimistic lock it was reported for.
                        return Err(Error::KeyError(key_err));
                    }
                    Some(err) => return Err(err),
                    None => unreachable!(),
                }
            }
            Err(err) => return Err(err),
        };

        let current = pd_client.clone().get_timestamp().await?;
        status.check_ttl(current);
        let res = Arc::new(status);
        if res.is_cacheable() {
            self.ctx.save_resolved(txn_id, res.clone()).await;
        }
        Ok(res)
    }

    async fn check_all_secondaries(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keys: Vec<Vec<u8>>,
        txn_id: u64,
    ) -> Result<SecondaryLocksStatus> {
        let req = new_check_secondary_locks_request(keys, txn_id);
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, req)
            .preserve_shard()
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .extract_error()
            .merge(CollectSecondaryLocks {
                start_version: txn_id,
            })
            .plan();
        plan.execute().await
    }

    async fn batch_resolve_locks(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        store: RegionStore,
        txn_infos: Vec<TxnInfo>,
    ) -> Result<RegionVerId> {
        let ver_id = store.region_with_leader.ver_id();
        let request = requests::new_batch_resolve_lock_request(txn_infos.clone());
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
            .single_region_with_store(store.clone())
            .await?
            .extract_error()
            .plan();
        let _ = plan.execute().await?;
        Ok(ver_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_txn_status_from_lock(
        &mut self,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        current_ts: u64,
        force_sync_commit: bool,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
    ) -> Result<Arc<TransactionStatus>> {
        let current_ts = if lock.lock_ttl == 0 {
            // NOTE: lock_ttl = 0 is a special protocol!!!
            // When the pessimistic txn prewrite meets locks of a txn, it should resolve the lock **unconditionally**.
            // In this case, TiKV use lock TTL = 0 to notify client, and client should resolve the lock!
            // Set current_ts to max uint64 to make the lock expired.
            u64::MAX
        } else {
            current_ts
        };

        let mut rollback_if_not_exist = false;
        loop {
            match self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    lock.lock_version,
                    lock.primary_lock.clone(),
                    caller_start_ts,
                    current_ts,
                    rollback_if_not_exist,
                    force_sync_commit,
                    lock.lock_type == kvrpcpb::Op::PessimisticLock as i32,
                )
                .await
            {
                Ok(status) => return Ok(status),
                Err(Error::TxnNotFound(_)) => {
                    let current = pd_client.clone().get_timestamp().await?;
                    if lock_until_expired_ms(lock.lock_version, lock.lock_ttl, current) <= 0 {
                        warn!(
                            "lock txn not found, lock has expired, lock {:?}, caller_start_ts {}, current_ts {}",
                            lock, caller_start_ts, current_ts
                        );
                        rollback_if_not_exist = true;
                        continue;
                    }
                    // The primary has not been written yet. Upstream waits here for it; this copy
                    // reports the lock as live instead, so that the caller reads the key again
                    // after each wait and notices when the lock itself is gone.
                    return Ok(Arc::new(TransactionStatus {
                        kind: TransactionStatusKind::Locked(lock.lock_ttl, lock.clone()),
                        action: kvrpcpb::Action::NoAction,
                        is_expired: false,
                    }));
                }
                Err(err) => return Err(err),
            }
        }
    }
}

pub trait HasLocks {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        Vec::new()
    }
}

// Return duration in milliseconds until lock expired.
// If the lock has expired, return a negative value.
pub fn lock_until_expired_ms(lock_version: u64, ttl: u64, current: Timestamp) -> i64 {
    Timestamp::from_version(lock_version).physical + ttl as i64 - current.physical
}

// Upstream's in-crate test module depends on the dropped serial_test / rstest dev-deps. The
// cases below cover the async-commit decisions this file makes, without either.
#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Mutex;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;

    const TXN: u64 = 7;
    const PRIMARY: &[u8] = &[1];
    const SECOND: &[u8] = &[20];
    const THIRD: &[u8] = &[251];

    fn lock(key: &[u8], ttl: u64, min_commit_ts: u64) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            key: key.to_vec(),
            primary_lock: PRIMARY.to_vec(),
            lock_version: TXN,
            lock_ttl: ttl,
            use_async_commit: true,
            min_commit_ts,
            secondaries: if key == PRIMARY {
                vec![SECOND.to_vec(), THIRD.to_vec()]
            } else {
                vec![]
            },
            ..Default::default()
        }
    }

    /// What the mock store holds, and the version each `ResolveLock` carried.
    struct Store {
        primary_ttl: u64,
        /// `Ok(min_commit_ts)` for a key still locked, `Err(commit_ts)` for one that is not.
        secondaries: [std::result::Result<u64, u64>; 2],
        secondary_is_async: bool,
        primary_missing: bool,
        resolved: Mutex<Vec<u64>>,
        forced: Mutex<bool>,
    }

    impl Store {
        fn new(primary_ttl: u64, secondaries: [std::result::Result<u64, u64>; 2]) -> Self {
            Store {
                primary_ttl,
                secondaries,
                secondary_is_async: true,
                primary_missing: false,
                resolved: Mutex::default(),
                forced: Mutex::default(),
            }
        }

        fn answer(&self, req: &dyn Any) -> Result<Box<dyn Any>> {
            if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                if self.primary_missing {
                    let error = (!req.rollback_if_not_exist).then(|| kvrpcpb::KeyError {
                        txn_not_found: Some(kvrpcpb::TxnNotFound::default()),
                        ..Default::default()
                    });
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        action: kvrpcpb::Action::LockNotExistRollback as i32,
                        error,
                        ..Default::default()
                    }));
                }
                if req.force_sync_commit {
                    *self.forced.lock().unwrap() = true;
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }));
                }
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: self.primary_ttl,
                    lock_info: Some(lock(PRIMARY, self.primary_ttl, 80)),
                    ..Default::default()
                }));
            }
            if let Some(req) = req.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>() {
                let mut resp = kvrpcpb::CheckSecondaryLocksResponse::default();
                for key in &req.keys {
                    match self.secondaries[usize::from(key == THIRD)] {
                        Ok(min_commit_ts) => resp.locks.push(kvrpcpb::LockInfo {
                            use_async_commit: self.secondary_is_async,
                            ..lock(key, 0, min_commit_ts)
                        }),
                        Err(commit_ts) => resp.commit_ts = commit_ts,
                    }
                }
                return Ok(Box::new(resp));
            }
            if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                self.resolved.lock().unwrap().push(req.commit_version);
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()));
            }
            panic!("a request that decides a transaction from one key alone");
        }
    }

    /// Meets the lock on `SECOND`, whose own TTL is `ttl`, as a reader does.
    async fn meet(store: Store, ttl: u64) -> (usize, Vec<u64>, bool) {
        let store = Arc::new(store);
        let answers = store.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| answers.answer(req),
        )));
        let live = resolve_locks(vec![lock(SECOND, ttl, 70)], client, Keyspace::Disable)
            .await
            .unwrap();
        let resolved = store.resolved.lock().unwrap().clone();
        let forced = *store.forced.lock().unwrap();
        (live.len(), resolved, forced)
    }

    #[tokio::test]
    async fn every_lock_present_commits_at_the_largest_min_commit_ts() {
        let (live, resolved, _) = meet(Store::new(0, [Ok(70), Ok(90)]), 0).await;
        assert_eq!(live, 0);
        // One request per region the transaction touched, all with the same version.
        assert_eq!(resolved, vec![90, 90, 90]);
    }

    #[tokio::test]
    async fn a_committed_secondary_decides() {
        let (_, resolved, _) = meet(Store::new(0, [Ok(70), Err(95)]), 0).await;
        assert_eq!(resolved, vec![95, 95, 95]);
    }

    #[tokio::test]
    async fn a_secondary_never_locked_rolls_everything_back() {
        let (_, resolved, _) = meet(Store::new(0, [Ok(70), Err(0)]), 0).await;
        assert_eq!(resolved, vec![0, 0, 0]);
    }

    #[tokio::test]
    async fn a_live_primary_protects_a_secondary_past_its_own_ttl() {
        // The heartbeat renews only the primary, so the lock a reader meets can look expired.
        let (live, resolved, _) = meet(Store::new(20_000, [Ok(70), Ok(90)]), 0).await;
        assert_eq!(live, 1);
        assert!(resolved.is_empty());
    }

    #[tokio::test]
    async fn a_secondary_without_async_commit_leaves_the_decision_to_the_primary() {
        let mut store = Store::new(0, [Ok(70), Ok(90)]);
        store.secondary_is_async = false;
        let (_, resolved, forced) = meet(store, 0).await;
        assert!(forced);
        assert_eq!(resolved, vec![0]);
    }

    #[tokio::test]
    async fn an_unwritten_primary_is_live_until_the_lock_expires() {
        let missing = || Store {
            primary_missing: true,
            ..Store::new(0, [Ok(70), Ok(90)])
        };
        let (live, resolved, _) = meet(missing(), 20_000).await;
        assert_eq!(live, 1);
        assert!(resolved.is_empty());
        let (live, resolved, _) = meet(missing(), 0).await;
        assert_eq!((live, resolved), (0, vec![0]));
    }
}
