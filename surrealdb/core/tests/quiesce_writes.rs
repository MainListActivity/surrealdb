//! Contract tests of `ALTER SYSTEM QUIESCE WRITES` against the backends the
//! primitive must hold on: once the drain answers, no write commit may land
//! while the quiescence holds — under write pressure, with reads unaffected —
//! and releasing it is idempotent. TiKV requires the disposable loopback
//! cluster of `scripts/native-quota/disposable_tikv_ci.sh` and the destructive
//! opt-in, as the quota backend contracts do.
#![recursion_limit = "256"]
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use uuid::Uuid;

fn db_session() -> Session {
	Session::owner().with_ns("tenant").with_db("app")
}

async fn setup(ds: &Datastore) {
	ds.execute("DEFINE NAMESPACE tenant", &Session::owner(), None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();
	ds.execute("DEFINE DATABASE app", &Session::owner().with_ns("tenant"), None)
		.await
		.unwrap()
		.remove(0)
		.result
		.unwrap();
}

async fn run(ds: &Datastore, sql: &str, session: &Session) -> Result<(), String> {
	match ds.execute(sql, session, None).await {
		Ok(responses) => {
			for response in responses {
				if let Err(error) = response.result {
					return Err(error.to_string());
				}
			}
			Ok(())
		}
		Err(error) => Err(error.to_string()),
	}
}

/// Run one statement and answer its value as an integer token: the quiescence
/// activation's epoch. The token certifies one uninterrupted barrier — every
/// activation advances the epoch, so no two activations answer the same one.
async fn run_token(ds: &Datastore, sql: &str, session: &Session) -> i64 {
	let mut responses = ds.execute(sql, session, None).await.unwrap();
	let value = responses.remove(0).result.unwrap();
	match value {
		surrealdb_types::Value::Number(n) => n.to_int().unwrap(),
		other => panic!("a quiescence must answer its token, got {other:?}"),
	}
}

async fn row_count(ds: &Datastore) -> i64 {
	let mut responses =
		ds.execute("SELECT count() FROM t GROUP ALL", &db_session(), None).await.unwrap();
	let surrealdb_types::Value::Array(rows) = responses.remove(0).result.unwrap() else {
		panic!("count query did not return an array");
	};
	let Some(surrealdb_types::Value::Object(row)) = rows.first() else {
		return 0;
	};
	let Some(surrealdb_types::Value::Number(count)) = row.get("count") else {
		panic!("count query did not return a numeric count");
	};
	count.to_int().unwrap()
}

/// The contract every backend certifies: write pressure before and across the
/// quiescence, and once the drain answers no commit lands while it holds.
async fn quiesce_contract(ds: Arc<Datastore>) {
	let session = db_session();

	// Writers hammer the store until the barrier releases them.
	let stop = Arc::new(AtomicBool::new(false));
	let committed = Arc::new(AtomicU64::new(0));
	let refused = Arc::new(AtomicU64::new(0));
	let mut writers = Vec::new();
	for _ in 0..4 {
		let ds = Arc::clone(&ds);
		let session = session.clone();
		let stop = Arc::clone(&stop);
		let committed = Arc::clone(&committed);
		let refused = Arc::clone(&refused);
		writers.push(tokio::spawn(async move {
			while !stop.load(Ordering::Relaxed) {
				match run(&ds, "CREATE t SET n = 1", &session).await {
					Ok(()) => {
						committed.fetch_add(1, Ordering::Relaxed);
					}
					Err(_) => {
						refused.fetch_add(1, Ordering::Relaxed);
					}
				}
			}
		}));
	}

	// Let the pressure reach the store, then quiesce. The first write against a
	// fresh store also creates the table catalog entry, which is far slower on a
	// loaded machine than any fixed sleep can cover: arming the barrier before
	// one commit lands would refuse every write and leave the table absent, so
	// the contract waits for evidence of pressure instead of a wall-clock guess.
	let deadline = web_time::Instant::now() + Duration::from_secs(30);
	while committed.load(Ordering::Relaxed) == 0 {
		assert!(web_time::Instant::now() < deadline, "writers landed nothing in 30s");
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	let token =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 30s LEASE 120s", &Session::owner())
			.await;

	// The token certifies continuity: re-issuing while the same activation is
	// armed is a no-op answering the same token — a backup that reads the same
	// token at its start and its end held one uninterrupted barrier.
	let again =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 30s LEASE 120s", &Session::owner())
			.await;
	assert_eq!(token, again, "re-issuing an armed quiescence must answer the same token");

	// The drain has answered: no commit may land while the quiescence holds.
	// A late commit would be one a write admitted before the barrier still
	// lands after it — the count moving here is exactly that.
	let settled = row_count(&ds).await;
	tokio::time::sleep(Duration::from_millis(500)).await;
	let after = row_count(&ds).await;
	assert_eq!(settled, after, "a write commit landed after the drain answered");

	// Reads answer while writes are refused.
	assert!(run(&ds, "SELECT * FROM t LIMIT 1", &session).await.is_ok(), "reads must flow");

	// Writes are refused — fast. The barrier holds for minutes at a time, so
	// rerunning the statement internally would either hold the connection for
	// the whole lease or land the write after it lapses: the refusal must reach
	// the caller at once, and retrying is the caller's decision. A wall-clock
	// bound is the regression guard: internal retries cost seconds each.
	let started = std::time::Instant::now();
	let error = run(&ds, "CREATE t SET n = 1", &session).await.unwrap_err();
	assert!(
		started.elapsed() < Duration::from_secs(5),
		"a refused write must answer at once, not after internal retries: {:?}",
		started.elapsed()
	);
	assert!(error.contains("writes are quiesced"), "a refused write must say why: {error}");

	// Releasing is idempotent: a second release is a no-op.
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();

	// Writes flow again once released.
	let before = committed.load(Ordering::Relaxed);
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert!(committed.load(Ordering::Relaxed) > before, "writes did not resume after UNQUIESCE");
	assert!(
		refused.load(Ordering::Relaxed) > 0,
		"no write was ever refused, so the pressure never tested the barrier"
	);

	// A re-activation is a new barrier: its token must differ from the one the
	// released activation answered, or a continuity check could not tell one
	// uninterrupted barrier from two.
	let second =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 30s LEASE 120s", &Session::owner())
			.await;
	assert_ne!(token, second, "a re-activation must answer a new token");
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();

	stop.store(true, Ordering::Relaxed);
	for writer in writers {
		writer.await.unwrap();
	}
}

/// A lease that lapses releases writes on its own: an operator that crashes
/// after arming cannot refuse writes past the lease it asked for.
async fn lease_lapse_contract(ds: Arc<Datastore>) {
	run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 1s LEASE 2s", &Session::owner())
		.await
		.unwrap_or_else(|error| panic!("the drain did not answer: {error}"));
	assert!(
		run(&ds, "CREATE t SET n = 1", &db_session()).await.is_err(),
		"a write flowed while the lease held"
	);
	tokio::time::sleep(Duration::from_millis(2600)).await;
	run(&ds, "CREATE t SET n = 1", &db_session())
		.await
		.unwrap_or_else(|error| panic!("writes did not resume as the lease lapsed: {error}"));
}

/// A principal beneath root cannot arm or release the quiescence, and a
/// refused attempt arms nothing: writes keep flowing.
async fn non_root_contract(ds: Arc<Datastore>) {
	// A record user: any principal beneath root must be refused, and the
	// refusal must leave nothing armed.
	let record_user = Session::for_record(
		"tenant",
		"app",
		"user",
		surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new("user", "1")),
	);
	let error = run(&ds, "ALTER SYSTEM QUIESCE WRITES", &record_user).await.unwrap_err();
	assert!(!error.contains("parse"), "the failure must be permission, not syntax: {error}");
	run(&ds, "CREATE t SET n = 1", &db_session())
		.await
		.unwrap_or_else(|error| panic!("a refused arming still armed the barrier: {error}"));
	let error = run(&ds, "ALTER SYSTEM UNQUIESCE", &record_user).await.unwrap_err();
	assert!(!error.contains("parse"), "the failure must be permission, not syntax: {error}");
}

/// Concurrent activations arm one barrier: every one of them answers the same
/// token. The check-and-arm is serialised inside the datastore — without that,
/// two activations racing the None read would advance the epoch twice and the
/// loser's drain would answer a token the barrier no longer reports: a backup
/// comparing its start and end tokens would fail closed on nothing, and the
/// epochs the two drains wait through would disagree about which writes count.
async fn concurrent_activation_contract(ds: Arc<Datastore>) {
	let mut arms = Vec::new();
	for _ in 0..8 {
		let ds = Arc::clone(&ds);
		arms.push(tokio::spawn(async move {
			run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 60s", &Session::owner())
				.await
		}));
	}
	let mut tokens = Vec::new();
	for arm in arms {
		tokens.push(arm.await.unwrap());
	}
	assert!(
		tokens.windows(2).all(|pair| pair[0] == pair[1]),
		"concurrent activations answered different tokens: {tokens:?}"
	);
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
}

/// A drain whose barrier is released while it waits answers nothing: the
/// counts settling say nothing about whether the token still names an armed
/// barrier, and an answer made after the release would certify continuity the
/// store no longer enforces. The drain must notice — before the answer, and
/// even mid-wait — and fail closed.
async fn release_mid_drain_contract(ds: Arc<Datastore>) {
	// A commit that settles only once released by hand: the drain parks on it
	// long enough for the release below to land mid-wait.
	let (epoch, shard) = ds.live_writes_for_test().hold_commit_for_test();
	let drained = {
		let ds = Arc::clone(&ds);
		tokio::spawn(async move {
			run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 30s LEASE 60s", &Session::owner()).await
		})
	};
	// Let the drain arm and park on the phantom commit.
	tokio::time::sleep(Duration::from_millis(300)).await;
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	// Now the counts can settle: if the drain answered here, its token would
	// name a barrier already gone — the exact lie the re-verification exists
	// to refuse.
	ds.live_writes_for_test().release_commit_for_test(epoch, shard);
	let outcome = drained.await.unwrap();
	let error = outcome.expect_err("the drain answered after its barrier was released");
	assert!(
		error.contains("released") || error.contains("lapsed"),
		"the refusal must say the barrier is gone: {error}"
	);
}

/// A lapsed lease never names a barrier again: after the lapse, re-issuing the
/// statement arms a new activation — with a token the epoch advance makes
/// different — rather than reporting the dead one. A re-report would let a
/// continuity check read the same token across the lapse and pass over the
/// writes it let through. The clock the lease is read against is monotonic, so
/// no wall-clock correction can move the deadline back into the future either.
async fn lease_irreversible_contract(ds: Arc<Datastore>) {
	let first =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 1s LEASE 2s", &Session::owner()).await;
	tokio::time::sleep(Duration::from_millis(2600)).await;
	// Writes flow again — the barrier is truly gone, not just unreported.
	run(&ds, "CREATE t SET n = 1", &db_session())
		.await
		.unwrap_or_else(|error| panic!("writes did not resume as the lease lapsed: {error}"));
	// Re-issuing after the lapse must arm anew: same token would mean the dead
	// barrier is still being reported.
	let second =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 5s LEASE 30s", &Session::owner()).await;
	assert_ne!(first, second, "a lapsed token was re-reported — the lapse is reversible");
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
}

/// A commit whose outcome the store could not report holds its count until a
/// probe of its primary key proves finality — released by evidence, not by a
/// fixed wait. Here the key never lands (the dead driver's commit never
/// reached the store), the TTL is short, and the drain must wait out the TTL
/// and then pass promptly: proof-driven, neither instant nor the timeout.
async fn finality_probe_release_contract(ds: Arc<Datastore>) {
	let (epoch, shard) = ds.live_writes_for_test().hold_commit_for_test();
	ds.live_writes_for_test().release_commit_for_test(epoch, shard);
	let key = b"finality-probe-key-never-written".to_vec();
	ds.live_writes_for_test().hold_commit_until_proven(epoch, shard, key, Duration::from_secs(1));
	let start = std::time::Instant::now();
	let token =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 8s LEASE 60s", &Session::owner()).await;
	let elapsed = start.elapsed();
	assert!(
		elapsed >= Duration::from_millis(800),
		"the drain passed in {elapsed:?} — before the probe could conclude, so the count was not held"
	);
	assert!(
		elapsed < Duration::from_secs(6),
		"the drain took {elapsed:?} — the proof did not release it; only the timeout would"
	);
	assert!(token > 0, "the drain must answer its token once finality is proven");
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
}

/// Finality that cannot be decided inside the drain's timeout fails closed:
/// the drain does not answer, so the maintenance it guards must not start.
async fn finality_undecidable_fails_closed_contract(ds: Arc<Datastore>) {
	let (epoch, shard) = ds.live_writes_for_test().hold_commit_for_test();
	ds.live_writes_for_test().release_commit_for_test(epoch, shard);
	let key = b"finality-undecidable-key".to_vec();
	ds.live_writes_for_test().hold_commit_until_proven(
		epoch,
		shard,
		key.clone(),
		Duration::from_secs(30),
	);
	let outcome =
		run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 2s LEASE 60s", &Session::owner()).await;
	let error = outcome.expect_err("the drain answered while finality was still undecidable");
	assert!(error.contains("did not settle"), "the undecidable drain must fail closed: {error}");
	ds.live_writes_for_test().prove_finality(&key);
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
}

/// The token names one barrier of one process generation: re-activation in the
/// same process shares the generation bits and advances the epoch bits, while a
/// different instance — what a restart is to the barrier — answers a token whose
/// generation bits differ, so a continuity reader comparing tokens across a
/// restart can never mistake two barriers for one.
async fn generation_in_token_contract(ds: Arc<Datastore>) {
	let first =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 5s LEASE 30s", &Session::owner()).await;
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	let second =
		run_token(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 5s LEASE 30s", &Session::owner()).await;
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	assert_eq!(
		first >> 32,
		second >> 32,
		"two activations of one process must share the generation bits"
	);
	assert_ne!(first, second, "two activations must never share a token");

	// The restart probe deliberately uses a memory-backed instance whatever the
	// contract's backend: it only needs a distinct process generation, and an
	// isolated engine cannot interfere with the backend under test. Running
	// these contracts therefore requires the kv-mem feature alongside the
	// backend feature.
	let restarted = Datastore::builder()
		.without_maintenance_tasks()
		.with_id(Uuid::new_v4())
		.build_with_path("memory")
		.await
		.unwrap();
	setup(&restarted).await;
	let foreign = run_token(
		&restarted,
		"ALTER SYSTEM QUIESCE WRITES TIMEOUT 5s LEASE 30s",
		&Session::owner(),
	)
	.await;
	run(&restarted, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	assert_ne!(
		first >> 32,
		foreign >> 32,
		"a different process generation must not answer the same generation bits"
	);
}

async fn all_contracts(ds: Arc<Datastore>) {
	quiesce_contract(Arc::clone(&ds)).await;
	lease_lapse_contract(Arc::clone(&ds)).await;
	concurrent_activation_contract(Arc::clone(&ds)).await;
	release_mid_drain_contract(Arc::clone(&ds)).await;
	finality_probe_release_contract(Arc::clone(&ds)).await;
	finality_undecidable_fails_closed_contract(Arc::clone(&ds)).await;
	generation_in_token_contract(Arc::clone(&ds)).await;
	lease_irreversible_contract(Arc::clone(&ds)).await;
	non_root_contract(ds).await;
}

#[cfg(feature = "kv-mem")]
mod mem {
	use super::*;

	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn quiesce_writes_contracts() {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(Uuid::new_v4())
			.build_with_path("memory")
			.await
			.unwrap();
		setup(&ds).await;
		all_contracts(ds).await;
	}
}

#[cfg(feature = "kv-tikv")]
mod tikv {
	use surrealdb_kvs::TransactionType;

	use super::*;
	const ENDPOINT: &str = "tikv:127.0.0.1:2379";

	async fn reset_store() {
		assert_eq!(
			std::env::var("SURREAL_TIKV_TEST_ALLOW_DESTRUCTIVE").as_deref(),
			Ok("1"),
			"TiKV quiescence contracts require a disposable cluster and explicit opt-in"
		);
		assert_eq!(
			std::env::var("SURREAL_TIKV_TEST_ENDPOINT").as_deref(),
			Ok("127.0.0.1:2379"),
			"this focused runner accepts only its disposable loopback PD"
		);
		let mut backends = surrealdb_kvs_any::Backends::community();
		backends.register(surrealdb_kvs_tikv::TikvProvider);
		let builder = backends
			.new_transaction_builder(
				ENDPOINT,
				tokio_util::sync::CancellationToken::new(),
				surrealdb_cnf::ConfigMap::empty(),
			)
			.await
			.unwrap();
		let tx = builder.new_transaction(TransactionType::Write).await.unwrap().0;
		tx.delr((vec![0u8]..vec![0xffu8]).into()).await.unwrap();
		tx.commit().await.unwrap();
		drop(tx);
		builder.shutdown().await.unwrap();
	}

	/// One sequential test per disposable store: the contracts share the
	/// keyspace, so running them in parallel tests would reset the store under
	/// each other.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn quiesce_writes_contracts() {
		reset_store().await;
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(Uuid::new_v4())
			.build_with_path(ENDPOINT)
			.await
			.unwrap();
		setup(&ds).await;
		all_contracts(Arc::clone(&ds)).await;
		timeout_fail_closed_contract(Arc::clone(&ds)).await;
		second_writer_invalidates_contract(Arc::clone(&ds)).await;

		// Shutdown has no finality probe. A hold left by an unknown commit
		// must survive shutdown without consuming the 60s node timeout.
		let live = ds.live_writes_for_test();
		let (epoch, shard) = live.hold_commit_for_test();
		live.hold_commit_until_proven(
			epoch,
			shard,
			b"shutdown-primary".to_vec(),
			Duration::from_secs(30),
		);
		live.release_commit_for_test(epoch, shard);
		tokio::time::timeout(Duration::from_secs(30), ds.shutdown())
			.await
			.expect("shutdown exceeded the service stop budget")
			.unwrap();
		assert!(!live.ended_since(epoch));
		assert!(!live.quiesce_drained(epoch));
	}

	/// The barrier covers one datastore's commits; a second writer joining the
	/// store mid-drain writes past it, so the drain must invalidate the
	/// quiescence the moment the joiner's heartbeat shows — answering nothing,
	/// retiring the token, and refusing every later activation while the store
	/// stays shared.
	async fn second_writer_invalidates_contract(ds: Arc<Datastore>) {
		// A stranded commit holds the drain open, so the activation is armed and
		// waiting when the second writer joins — the join lands inside the drain,
		// not before it.
		let (epoch, shard) = ds.live_writes_for_test().hold_commit_for_test();
		let activation = {
			let ds = Arc::clone(&ds);
			tokio::spawn(async move {
				run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 10s LEASE 60s", &Session::owner())
					.await
			})
		};
		// Wait for the arm itself, not a guess at its timing: the join must land
		// inside the drain, after the activation's own membership check has passed.
		for _ in 0..100 {
			if ds.live_writes_for_test().quiesce_token().is_some() {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
		assert!(ds.live_writes_for_test().quiesce_token().is_some(), "the activation never armed");

		// A second writer comes online mid-drain: another datastore on the same
		// endpoint heartbeats the shared membership, as booting one does.
		let second = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(Uuid::new_v4())
			.build_with_path(ENDPOINT)
			.await
			.unwrap();
		second.update_node().await.unwrap();

		let error = activation
			.await
			.unwrap()
			.expect_err("the drain answered with a second writer live in the store");
		assert!(error.contains("single-writer"), "the violation must be named: {error}");

		// The token is retired — the barrier is invalidated, not merely
		// unanswered: later writes are no longer refused, which is safe because
		// the maintenance relying on continuity reads the invalidation from the
		// missing or mismatched token and discards its work.
		assert!(
			ds.live_writes_for_test().quiesce_token().is_none(),
			"the barrier must be invalidated once the single-writer condition breaks"
		);
		ds.live_writes_for_test().release_commit_for_test(epoch, shard);

		// Re-activating while the second writer is live refuses outright.
		let outcome =
			run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 5s LEASE 60s", &Session::owner()).await;
		assert!(outcome.is_err(), "a new activation must refuse while the second writer is live");
	}

	/// The drain timeout is fail-closed while a commit is still landing: a
	/// commit counted as under way that never settles is exactly what a storage
	/// engine too slow to land it looks like to the datastore — the injection
	/// below holds one — so the drain must time out with the barrier still
	/// armed rather than answer early. A drain that answered while a write
	/// could still land would be the backup-corrupting lie this test exists
	/// to catch.
	async fn timeout_fail_closed_contract(ds: Arc<Datastore>) {
		// Writers hammering keep the store hot, as the drain must not be fooled
		// by an idle moment either.
		let stop = Arc::new(AtomicBool::new(false));
		let mut writers = Vec::new();
		for _ in 0..8 {
			let ds = Arc::clone(&ds);
			let stop = Arc::clone(&stop);
			writers.push(tokio::spawn(async move {
				while !stop.load(Ordering::Relaxed) {
					let _ = run(&ds, "CREATE t SET n = 1", &db_session()).await;
				}
			}));
		}
		tokio::time::sleep(Duration::from_millis(200)).await;

		// A commit that never settles: what the drain sees when the storage
		// engine strands a commit it has already admitted.
		let (epoch, shard) = ds.live_writes_for_test().hold_commit_for_test();
		let outcome =
			run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 1s LEASE 60s", &Session::owner()).await;
		let error = outcome.expect_err("the drain answered while a commit was still landing");
		assert!(
			error.contains("did not settle") && error.contains("fail-closed"),
			"the timeout must say the drain failed closed: {error}"
		);

		// Armed still: a write is refused even though the store answers.
		stop.store(true, Ordering::Relaxed);
		for writer in writers {
			writer.await.unwrap();
		}
		assert!(
			run(&ds, "CREATE t SET n = 1", &db_session()).await.is_err(),
			"a write flowed after the fail-closed timeout"
		);

		// Once the stranded commit lands and the quiescence is released, writes
		// flow again.
		ds.live_writes_for_test().release_commit_for_test(epoch, shard);
		run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
		run(&ds, "CREATE t SET n = 1", &db_session()).await.unwrap();
	}
}
