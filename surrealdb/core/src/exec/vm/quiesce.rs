//! The write quiescence maintenance operation behind `ALTER SYSTEM QUIESCE WRITES`
//! and `ALTER SYSTEM UNQUIESCE`.
//!
//! A quiescence is the datastore's write barrier raised as an operator primitive:
//! once armed, every write commit is refused with a non-retryable error until the
//! lease lapses or `UNQUIESCE` releases it, and the statement answers only once
//! no write transaction that opened before it began can still land a commit —
//! including a commit abandoned mid-flight, which the datastore keeps counting
//! as under way while the storage may still land it. That is the consistency
//! precondition of a backup export; the network fence around it is a client
//! courtesy, this is the enforcement.

use anyhow::{Result, bail};
use surrealdb_catalog::node::Node;
use surrealdb_datastore::factory::TransactionFactory;
use surrealdb_datastore::sequences::Sequences;

use crate::catalog::providers::NodeProvider;
use crate::exec::ExecutionContext;
use crate::kvs::TransactionType;
use crate::kvs::write_barrier::exclude_after;
use crate::val::Value;

/// How long a drain waits for the writes older than it when the statement
/// carries no `TIMEOUT`.
const DEFAULT_QUIESCE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long writes stay refused when the statement carries no `LEASE`: long
/// enough for the maintenance the quiescence covers, short enough that an
/// operator crash cannot refuse writes past it.
const DEFAULT_QUIESCE_LEASE: std::time::Duration = std::time::Duration::from_secs(900);

/// How often a drain polls the commits under way.
const DRAIN_POLL: std::time::Duration = std::time::Duration::from_millis(10);

/// How long the node membership read may take before the arming refuses: long
/// enough for a healthy store, short enough that a wedged one tells the
/// operator rather than hanging the maintenance.
const NODE_CHECK_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

/// `QUIESCE WRITES [TIMEOUT t] [LEASE l]`: arm the barrier and wait out the
/// drain. A timeout is fail-closed: the barrier stays armed — writes remain
/// refused — and the error says so, because a backup must not run on a store
/// writes may still reach, and the operator regains writes either by
/// `UNQUIESCE` or by the lease lapsing.
///
/// The statement answers the activation's token: the epoch it began the drain
/// through in the low bits, the process generation in the high bits. Every
/// activation advances the epoch, so no two share a token, and a restart can
/// never re-issue one either — its generation differs however the epochs
/// collide. Re-issuing the statement while one is armed renews the lease
/// under the same token — a reader that finds the same token at the start
/// and the
/// end of the maintenance the quiescence covers has found one uninterrupted
/// barrier; a release, a lapsed lease, a second writer joining or a
/// re-activation all change it.
/// Read the node membership and the store's commit bound, bounded: a store too
/// slow to answer cannot be verified single-node, and the closed side of that
/// failure is to arm or answer nothing rather than a backup lying.
async fn scan_nodes(
	factory: &TransactionFactory,
	sequences: Sequences,
) -> Result<(std::sync::Arc<[Node]>, std::time::Duration)> {
	match common::time::timeout(NODE_CHECK_BOUND, async {
		let tx = factory.transaction(TransactionType::Read, sequences).await?;
		let nodes = catch!(tx, tx.all_nodes().await);
		let commit_bound = tx.write_commit_bound();
		tx.cancel().await?;
		Ok::<_, anyhow::Error>((nodes, commit_bound))
	})
	.await
	{
		Ok(inside) => inside,
		Err(_) => bail!(
			"the node membership read did not answer within {NODE_CHECK_BOUND:?}; whether 			 other live nodes write this store is unknown"
		),
	}
}

/// How often a drain re-verifies that no second writer has joined the store
/// since the activation: the membership read costs a store round-trip, and a
/// writer that joins between two reads heartbeats into the next one — the
/// verification at the answer, which every path passes, closes the rest.
const WRITER_VERIFY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

pub(crate) async fn quiesce(
	ctx: &ExecutionContext,
	timeout: Option<std::time::Duration>,
	lease: Option<std::time::Duration>,
) -> Result<Value> {
	let timeout = timeout.unwrap_or(DEFAULT_QUIESCE_TIMEOUT);
	let lease = lease.unwrap_or(DEFAULT_QUIESCE_LEASE);
	if lease < timeout {
		bail!(
			"a quiescence lease {lease:?} shorter than its drain timeout {timeout:?} would \
			 release writes while the drain is still waiting"
		);
	}
	let factory = ctx.ctx().try_get_transaction_factory()?;
	let sequences = ctx.ctx().try_get_sequences()?.clone();

	// The barrier covers this datastore's commits. On a store other nodes write
	// too, their commits are not this datastore's to refuse, so the drain could
	// answer while a write of theirs still lands: refuse to arm at all while a
	// live node besides this one answers for the store. The wall clock is taken
	// before the read, so a heartbeat the read shows cannot postdate the
	// activation it will be measured against.
	let now_ms = web_time::SystemTime::now()
		.duration_since(web_time::UNIX_EPOCH)
		.unwrap_or_default()
		.as_millis() as u64;
	let (nodes, commit_bound) = scan_nodes(factory, sequences.clone()).await?;
	let excluded_before = now_ms.saturating_sub(exclude_after(commit_bound).as_millis() as u64);
	let own = ctx.ctx().node_id();
	for node in nodes.iter() {
		if node.id != own && node.heartbeat.value >= excluded_before {
			bail!(
				"a live node {} besides this one writes the store; a write quiescence \
				 covers one datastore's commits and cannot still the store",
				node.id
			);
		}
	}

	let live = factory.live_writes();
	// Re-issuing while one is armed does not arm a second one: it renews the
	// armed activation's lease under its own token, waits through its drain and
	// answers the token — re-arming would replace the token a reader of
	// continuity holds, and skipping the drain would answer before the writes
	// older than the barrier have settled. The
	// check-and-arm is serialised inside, so concurrent activations cannot
	// advance the epoch twice over one barrier.
	let token = live.arm_quiesce(lease, now_ms);
	let drain_epoch = live.quiesce_epoch().unwrap_or(token & 0xFFFF_FFFF);
	let activated_wall_ms = live.quiesce_activated_wall_ms();
	let began = web_time::Instant::now();
	let mut verified: Option<web_time::Instant> = None;
	loop {
		// The drain answers for one activation only. If the barrier it armed is
		// gone — released, or its lease lapsed — the writes the drain was
		// counting are no longer the boundary the answer would claim: writes
		// flow again regardless of what the drain settles. Answer nothing.
		if live.quiesce_token() != Some(token) {
			bail!(
				"the quiescence was released or its lease lapsed while the drain waited; \
				 no answer is made — fail-closed, the maintenance this covers must not \
				 run on a token that no longer names an armed barrier"
			);
		}
		// The single-writer condition the activation verified must still hold at
		// the answer: a second writer joining mid-drain writes past the barrier this
		// node arms, because the barrier covers this datastore's commits only. A
		// joiner heartbeats the membership it writes, so any other node dated at or
		// after the activation — less the margin clocks may disagree by, the same
		// margin the arming liveness window uses — is a writer the barrier does
		// not cover: the quiescence is invalidated outright, the drain answers
		// nothing, and the token a continuity reader holds is retired.
		if verified.is_none_or(|at| at.elapsed() >= WRITER_VERIFY_INTERVAL) {
			verified = Some(web_time::Instant::now());
			let (nodes, commit_bound) = scan_nodes(factory, sequences.clone()).await?;
			let margin = exclude_after(commit_bound).as_millis() as u64;
			let joined_after = activated_wall_ms.saturating_sub(margin);
			for node in nodes.iter() {
				if node.id != own && node.heartbeat.value >= joined_after {
					live.release_quiesce();
					bail!(
						"node {} heartbeats this store since the quiescence was activated; \
						 the single-writer condition no longer holds, so the barrier is \
						 invalidated — fail-closed, no answer is made",
						node.id
					);
				}
			}
		}
		// Commits whose outcome the store could not report hold their count
		// until a probe proves finality. The probe reads the commit's primary:
		// once the lock's TTL has run the read forces its resolution — committed
		// or rolled back, either way fixed — or finds nothing the dead driver
		// could still land. A read that cannot conclude — the store degraded,
		// the TTL not yet run — proves nothing, and the count stays held: the
		// drain does not pass on an unknown outcome, it waits for proof or the
		// timeout fails closed.
		for (key, ready) in live.pending_finality() {
			if !ready {
				continue;
			}
			let probe = async {
				let tx = factory.transaction(TransactionType::Read, sequences.clone()).await?;
				let verdict = tx.get(key.clone().into(), None).await;
				tx.cancel().await?;
				verdict
			};
			if let Ok(Ok(_)) = common::time::timeout(NODE_CHECK_BOUND, probe).await {
				live.prove_finality(&key);
			}
		}
		// A commit counted itself as under way before it read the armed
		// quiescence, and the quiescence was armed before this read: one of the
		// two sees the other, so `commits_settled` passing means no write of
		// before the quiescence can still land, and every later one is refused.
		if live.commits_settled(drain_epoch) {
			// Re-verify before answering: the wait above can span a release and
			// even a re-activation, and the counts do not say so — only the
			// token does. The answer claims this activation's barrier is armed
			// and drained; it must be true at the answer, not only mid-wait.
			if live.quiesce_token() != Some(token) {
				bail!(
					"the quiescence was released or its lease lapsed before the drain \
					 answered; no answer is made — fail-closed, the maintenance this \
					 covers must not run on a token that no longer names an armed barrier"
				);
			}
			return Ok(Value::from(token as i64));
		}
		if began.elapsed() >= timeout {
			bail!(
				"the write drain did not settle within {timeout:?}; writes remain quiesced \
				 until the lease lapses or `ALTER SYSTEM UNQUIESCE` runs — fail-closed, \
				 the maintenance this covers must not run"
			);
		}
		common::time::sleep(DRAIN_POLL).await;
	}
}

/// `UNQUIESCE`: release the barrier now. Idempotent — with none armed this is
/// a no-op — so a recovering operator cannot fail it.
pub(crate) async fn unquiesce(ctx: &ExecutionContext) -> Result<Value> {
	let factory = ctx.ctx().try_get_transaction_factory()?;
	factory.live_writes().release_quiesce();
	Ok(Value::None)
}
