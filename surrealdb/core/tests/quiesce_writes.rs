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

	// Let the pressure reach the store, then quiesce.
	tokio::time::sleep(Duration::from_millis(200)).await;
	run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 30s LEASE 120s", &Session::owner())
		.await
		.unwrap_or_else(|error| panic!("the drain did not answer: {error}"));

	// The drain has answered: no commit may land while the quiescence holds.
	// A late commit would be one a write admitted before the barrier still
	// lands after it — the count moving here is exactly that.
	let settled = row_count(&ds).await;
	tokio::time::sleep(Duration::from_millis(500)).await;
	let after = row_count(&ds).await;
	assert_eq!(settled, after, "a write commit landed after the drain answered");

	// Reads answer while writes are refused.
	assert!(run(&ds, "SELECT * FROM t LIMIT 1", &session).await.is_ok(), "reads must flow");

	// Writes are refused, and their error is the retryable conflict.
	let error = run(&ds, "CREATE t SET n = 1", &session).await.unwrap_err();
	assert!(
		error.contains("writes are quiesced") && error.contains("can be retried"),
		"a refused write must carry the retryable conflict: {error}"
	);

	// Releasing is idempotent: a second release is a no-op.
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
	run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();

	// Writes flow again once released.
	let before = committed.load(Ordering::Relaxed);
	tokio::time::sleep(Duration::from_millis(300)).await;
	assert!(
		committed.load(Ordering::Relaxed) > before,
		"writes did not resume after UNQUIESCE"
	);
	assert!(refused.load(Ordering::Relaxed) > 0, "no write was ever refused, so the pressure never tested the barrier");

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

async fn all_contracts(ds: Arc<Datastore>) {
	setup(&ds).await;
	quiesce_contract(Arc::clone(&ds)).await;
	lease_lapse_contract(Arc::clone(&ds)).await;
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

	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn quiesce_writes_contracts() {
		reset_store().await;
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(Uuid::new_v4())
			.build_with_path(ENDPOINT)
			.await
			.unwrap();
		all_contracts(ds).await;
	}

	/// The drain timeout is fail-closed while a commit is still landing: stop
	/// the TiKV server mid-commit so the commit cannot settle, and the drain
	/// must time out with the barrier still armed rather than answer early.
	/// The store resumes when the server does, and `UNQUIESCE` then releases
	/// writes. A drain that answered while a write could still land would be
	/// the backup-corrupting lie this test exists to catch.
	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn quiesce_timeout_fail_closed_with_slow_commit() {
		reset_store().await;
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(Uuid::new_v4())
			.build_with_path(ENDPOINT)
			.await
			.unwrap();
		setup(&ds).await;
		let pids = tikv_pids();
		assert!(!pids.is_empty(), "no tikv-server process found to stop");

		// Writers hammering the store keep a commit in flight at every instant,
		// so one is counted as landing when the drain begins.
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

		// Issue the quiescence, then stop the store underneath it: the node
		// membership read has answered by then, the drain has begun, and the
		// commits it waits for cannot settle. The drain must time out
		// fail-closed rather than answer while a write can still land. Rarely
		// no commit is in flight at the arming instant and the drain answers
		// before the store stops; that attempt certifies nothing, so the
		// scenario retries.
		let mut certified = false;
		for _attempt in 0..5 {
			let quiesce = {
				let ds = Arc::clone(&ds);
				tokio::spawn(async move {
					run(&ds, "ALTER SYSTEM QUIESCE WRITES TIMEOUT 2s LEASE 60s", &Session::owner())
						.await
				})
			};
			tokio::time::sleep(Duration::from_millis(100)).await;
			for pid in &pids {
				std::process::Command::new("kill").args(["-STOP", pid]).status().unwrap();
			}
			let outcome = tokio::time::timeout(Duration::from_secs(20), quiesce).await;
			for pid in &pids {
				std::process::Command::new("kill").args(["-CONT", pid]).status().unwrap();
			}
			let outcome = outcome
				.unwrap_or_else(|_| panic!("the quiescence outlived its own timeout by 18s"))
				.unwrap();
			match outcome {
				Ok(()) => {
					// The drain answered before the store stopped: nothing was
					// in flight to strand. Release and try again.
					run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
					continue;
				}
				Err(error) => {
					assert!(
						error.contains("did not settle") && error.contains("fail-closed"),
						"the timeout must say the drain failed closed: {error}"
					);
					certified = true;
					break;
				}
			}
		}
		assert!(certified, "five attempts never stranded a commit in the drain");

		// Armed still: a write is refused even though the store answers again.
		stop.store(true, Ordering::Relaxed);
		for writer in writers {
			writer.await.unwrap();
		}
		assert!(
			run(&ds, "CREATE t SET n = 1", &db_session()).await.is_err(),
			"a write flowed after the fail-closed timeout"
		);
		run(&ds, "ALTER SYSTEM UNQUIESCE", &Session::owner()).await.unwrap();
		run(&ds, "CREATE t SET n = 1", &db_session()).await.unwrap();
	}

	/// The pids of the disposable cluster's servers, by scanning /proc for
	/// the process name — the harness owns no handle to them.
	fn tikv_pids() -> Vec<String> {
		let mut pids = Vec::new();
		for entry in std::fs::read_dir("/proc").unwrap() {
			let entry = entry.unwrap();
			let name = entry.file_name().to_string_lossy().to_string();
			if !name.chars().all(|c| c.is_ascii_digit()) {
				continue;
			}
			if let Ok(comm) = std::fs::read_to_string(entry.path().join("comm")) {
				if comm.trim() == "tikv-server" {
					pids.push(name);
				}
			}
		}
		pids
	}
}
