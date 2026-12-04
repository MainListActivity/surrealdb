use std::sync::Arc;

use surrealdb_kvs::TransactionType;
use surrealdb_strand::TableName;
use tokio::sync::Barrier;
use uuid::Uuid;

use super::{CreateDs, QuotaTransactionTestExt};
use crate::catalog::QuotaUsageState;
use crate::catalog::providers::DatabaseProvider;
use crate::dbs::Session;
use crate::kvs::Datastore;
use crate::kvs::quota::QuotaUsageSnapshot;
use crate::kvs::testing::{QuotaFaultSite, inject_quota_fault};

async fn setup(new_ds: impl CreateDs, node_id: Uuid) -> std::sync::Arc<Datastore> {
	let (ds, _) = new_ds.create_ds(node_id).await;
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
	ds
}

fn namespace_owner() -> Session {
	Session::owner().with_ns("tenant")
}

fn database_owner() -> Session {
	Session::owner().with_ns("tenant").with_db("app")
}

async fn statement_result(ds: &Datastore, sql: &str, session: &Session) -> anyhow::Result<()> {
	match ds.execute(sql, session, None).await {
		Ok(responses) => {
			for response in responses {
				response.result?;
			}
			Ok(())
		}
		Err(error) => Err(error.into()),
	}
}

async fn statement_error(ds: &Datastore, sql: &str, session: &Session) -> String {
	statement_result(ds, sql, session).await.unwrap_err().to_string()
}

async fn database_ids(ds: &Datastore) -> (crate::catalog::NamespaceId, crate::catalog::DatabaseId) {
	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	let ids = (db.namespace_id, db.database_id);
	tx.cancel().await.unwrap();
	ids
}

async fn record_count(ds: &Datastore, table: &str) -> u64 {
	let (ns, db) = database_ids(ds).await;
	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let count = tx.quota_usage(ns, db).record_count(&TableName::from(table)).await.unwrap();
	tx.cancel().await.unwrap();
	count
}

async fn field_count(ds: &Datastore, table: &str) -> u64 {
	let (ns, db) = database_ids(ds).await;
	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let count = tx.quota_usage(ns, db).field_count(&TableName::from(table)).await.unwrap();
	tx.cancel().await.unwrap();
	count
}

async fn table_bucket_count(ds: &Datastore, generation: u64, rule: &str) -> u64 {
	let (ns, db) = database_ids(ds).await;
	let tx = ds.transaction(TransactionType::Read).await.unwrap();
	let count = tx.quota_usage(ns, db).table_bucket_count(generation, rule).await.unwrap();
	tx.cancel().await.unwrap();
	count
}

async fn physical_record_count(ds: &Datastore, table: &str) -> i64 {
	let sql = format!("SELECT count() FROM {table} GROUP ALL");
	let mut responses = ds.execute(&sql, &database_owner(), None).await.unwrap();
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

fn is_expected_contention(error: &anyhow::Error) -> bool {
	let message = error.to_string();
	message.contains("Transaction conflict")
		|| message.contains("failed transaction")
		|| message.contains("Quota admission conflicted")
		|| message.contains("Condition not met")
}

pub async fn no_policy_metering_and_regex_contract(new_ds: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let ns_owner = namespace_owner();
	let db_owner = database_owner();

	statement_result(
		&ds,
		"DEFINE TABLE ent_user SCHEMAFULL; \
		 DEFINE FIELD name ON ent_user TYPE string; \
		 CREATE ent_user:one SET name = 'one'",
		&db_owner,
	)
	.await
	.unwrap();
	assert_eq!(field_count(&ds, "ent_user").await, 1);
	assert_eq!(record_count(&ds, "ent_user").await, 1);

	statement_result(
		&ds,
		"DEFINE QUOTA ON DATABASE app \
		 RULE ent_tables FOR TABLE MATCH REGEX /^ent_/ LIMIT 2 \
		 RULE exact_user_table FOR TABLE MATCH EXACT ent_user LIMIT 1 \
		 RULE ent_fields FOR FIELD MATCH REGEX /^ent_/ LIMIT 2 \
		 RULE exact_user_records FOR RECORD MATCH EXACT ent_user LIMIT 2 \
		 RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 3",
		&ns_owner,
	)
	.await
	.unwrap();

	statement_result(&ds, "DEFINE FIELD email ON ent_user TYPE string MIGRATE EXISTING ROWS AS add_email USING 'unknown@example.test'", &db_owner).await.unwrap();
	let field_error = statement_error(
		&ds,
		"DEFINE FIELD phone ON ent_user TYPE string MIGRATE EXISTING ROWS AS add_phone USING 'unknown'",
		&db_owner,
	)
	.await;
	assert!(field_error.contains("ent_fields"), "{field_error}");

	statement_result(
		&ds,
		"INSERT INTO ent_user { id: ent_user:two, name: 'two', email: 'two@example.test' }",
		&db_owner,
	)
	.await
	.unwrap();
	let record_error = statement_error(
		&ds,
		"INSERT INTO ent_user [\
		 { id: ent_user:three, name: 'three', email: 'three@example.test' }, \
		 { id: ent_user:four, name: 'four', email: 'four@example.test' }]",
		&db_owner,
	)
	.await;
	assert!(record_error.contains("exact_user_records"), "{record_error}");

	statement_result(&ds, "DEFINE TABLE ent_order", &db_owner).await.unwrap();
	let table_error = statement_error(&ds, "DEFINE TABLE ent_invoice", &db_owner).await;
	assert!(table_error.contains("ent_tables"), "{table_error}");

	assert_eq!(table_bucket_count(&ds, 1, "exact_user_table").await, 1);
	assert_eq!(table_bucket_count(&ds, 1, "ent_tables").await, 2);
	assert_eq!(field_count(&ds, "ent_user").await, 2);
	assert_eq!(record_count(&ds, "ent_user").await, 2);
	assert_eq!(physical_record_count(&ds, "ent_user").await, 2);
}

pub async fn multi_node_mixed_contention_contract(new_ds: impl CreateDs) {
	const LIMIT: usize = 24;
	const CLIENTS: usize = 72;

	let primary_id = Uuid::new_v4();
	let primary = setup(new_ds, primary_id).await;
	let secondary = Arc::new(primary.fork_for_test_with_node_id(Uuid::new_v4()));
	let ns_owner = namespace_owner();
	let db_owner = database_owner();
	statement_result(
		&primary,
		&format!(
			"DEFINE QUOTA ON DATABASE app \
			 RULE mixed_records FOR RECORD MATCH EXACT ent_mix LIMIT {LIMIT}"
		),
		&ns_owner,
	)
	.await
	.unwrap();
	statement_result(&primary, "DEFINE TABLE ent_mix", &db_owner).await.unwrap();

	let barrier = Arc::new(Barrier::new(CLIENTS + 1));
	let mut clients = Vec::with_capacity(CLIENTS);
	for index in 0..CLIENTS {
		let ds = if index % 2 == 0 {
			Arc::clone(&primary)
		} else {
			Arc::clone(&secondary)
		};
		let barrier = Arc::clone(&barrier);
		let session = db_owner.clone();
		clients.push(tokio::spawn(async move {
			let sql = match index % 3 {
				0 => format!("CREATE ent_mix:row_{index} SET source = 'create'"),
				1 => format!("INSERT INTO ent_mix {{ id: ent_mix:row_{index}, source: 'insert' }}"),
				_ => format!("UPSERT ent_mix:row_{index} SET source = 'upsert'"),
			};
			barrier.wait().await;
			for _ in 0..512 {
				match statement_result(&ds, &sql, &session).await {
					Ok(()) => return true,
					Err(error) if error.to_string().contains("mixed_records") => return false,
					Err(error) if is_expected_contention(&error) => {
						tokio::task::yield_now().await;
					}
					Err(error) => panic!("unexpected mixed contention error: {error:#}"),
				}
			}
			panic!("mixed multi-node quota admission did not converge");
		}));
	}
	barrier.wait().await;

	let mut successes = 0;
	for client in clients {
		successes += usize::from(client.await.unwrap());
	}
	let ledger_count = record_count(&primary, "ent_mix").await;
	let physical_count = physical_record_count(&primary, "ent_mix").await;
	assert_eq!(successes, LIMIT, "ledger_count={ledger_count}, physical_count={physical_count}");
	assert_eq!(ledger_count, LIMIT as u64);
	assert_eq!(physical_count, LIMIT as i64);
}

async fn execute_in_transaction(
	ds: &Datastore,
	sql: &str,
) -> (Arc<crate::kvs::Transaction>, anyhow::Result<()>) {
	let tx = Arc::new(ds.transaction(TransactionType::Write).await.unwrap());
	let result =
		match ds.execute_with_transaction(sql, &database_owner(), None, Arc::clone(&tx)).await {
			Ok(responses) => {
				let mut result = Ok(());
				for response in responses {
					if let Err(error) = response.result {
						result = Err(error.into());
						break;
					}
				}
				result
			}
			Err(error) => Err(error.into()),
		};
	(tx, result)
}

#[cfg(all(feature = "test-hooks", any(feature = "kv-mem", feature = "kv-tikv")))]
pub async fn independent_writes_on_quota_metadata(new_ds: impl CreateDs, expect_conflict: bool) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	statement_result(
		&ds,
		"CREATE left_table:one SET n = 0; CREATE right_table:one SET n = 0",
		&database_owner(),
	)
	.await
	.unwrap();

	let (left, result) = execute_in_transaction(&ds, "UPDATE left_table:one SET n = 1").await;
	result.unwrap();
	let (right, result) = execute_in_transaction(&ds, "UPDATE right_table:one SET n = 1").await;
	result.unwrap();
	left.commit().await.unwrap();
	let result = right.commit().await;
	if expect_conflict {
		let error = result.unwrap_err().to_string();
		assert!(error.contains("Transaction conflict") && error.contains("!qm"), "{error}");
	} else {
		result.unwrap();
	}

	for table in ["left_table", "right_table"] {
		assert_eq!(record_count(&ds, table).await, 1);
	}
}

#[cfg(all(feature = "test-hooks", feature = "kv-tikv"))]
pub async fn independent_record_creates_and_deletes(new_ds: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let db_owner = database_owner();
	statement_result(&ds, "CREATE concurrent:one; CREATE concurrent:two", &db_owner).await.unwrap();

	let (create, result) = execute_in_transaction(&ds, "CREATE concurrent:three").await;
	result.unwrap();
	let (delete, result) = execute_in_transaction(&ds, "DELETE concurrent:one").await;
	result.unwrap();
	let (other_create, result) = execute_in_transaction(&ds, "CREATE concurrent:four").await;
	result.unwrap();
	let (other_delete, result) = execute_in_transaction(&ds, "DELETE concurrent:two").await;
	result.unwrap();
	create.commit().await.unwrap();
	other_create.commit().await.unwrap();
	assert_eq!(record_count(&ds, "concurrent").await, 4);
	delete.commit().await.unwrap();
	other_delete.commit().await.unwrap();
	assert_eq!(record_count(&ds, "concurrent").await, 2);
	assert_eq!(physical_record_count(&ds, "concurrent").await, 2);
	let (ns, db) = database_ids(&ds).await;
	let old = ds.transaction(TransactionType::Read).await.unwrap();
	let table = TableName::from("concurrent");
	let epoch = old.quota_usage(ns, db).meta().await.unwrap().active_epoch.unwrap();
	let pending = surrealdb_datastore::key::schema::QuotaRecordDeltaGroupRoot {
		ns,
		db,
		epoch,
		table: std::borrow::Cow::Borrowed(&table),
		generation: 0,
	};
	assert_eq!(old.getr_raw(pending.range().unwrap(), None).await.unwrap().len(), 6);
	let fold = ds.transaction(TransactionType::Write).await.unwrap();
	fold.quota_usage(ns, db).compact_record_deltas().await.unwrap();
	fold.commit().await.unwrap();
	let read = ds.transaction(TransactionType::Read).await.unwrap();
	assert!(read.getr_raw(pending.range().unwrap(), None).await.unwrap().is_empty());
	assert_eq!(read.quota_usage(ns, db).record_count(&table).await.unwrap(), 2);
	assert_eq!(old.quota_usage(ns, db).record_count(&table).await.unwrap(), 2);
	read.cancel().await.unwrap();
	old.cancel().await.unwrap();
	ds.shutdown().await.unwrap();
}

#[cfg(all(feature = "test-hooks", feature = "kv-tikv"))]
pub async fn policy_change_drains_old_generation(new_ds: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let (ns, db) = database_ids(&ds).await;
	let db_owner = database_owner();
	statement_result(&ds, "CREATE metered:one", &db_owner).await.unwrap();
	let (pending, result) = execute_in_transaction(&ds, "CREATE metered:two").await;
	result.unwrap();

	let defining = tokio::spawn({
		let ds = Arc::clone(&ds);
		async move {
			statement_result(
				&ds,
				"DEFINE QUOTA ON DATABASE app RULE hard FOR RECORD MATCH EXACT metered LIMIT 2",
				&namespace_owner(),
			)
			.await
		}
	});
	tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			let read = ds.transaction(TransactionType::Read).await.unwrap();
			let meta = read.quota_usage(ns, db).meta().await.unwrap();
			read.cancel().await.unwrap();
			if meta.state == QuotaUsageState::Rebuilding {
				break;
			}
			assert!(!defining.is_finished(), "policy changed before the old writer ended");
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	})
	.await
	.expect("policy change did not install its fence");
	let error = statement_error(&ds, "DELETE metered:one", &db_owner).await;
	assert!(error.contains("ledger is rebuilding"), "{error}");
	pending.commit().await.unwrap();
	tokio::time::timeout(std::time::Duration::from_secs(10), defining)
		.await
		.expect("policy change did not finish after the old writer ended")
		.unwrap()
		.unwrap();
	assert_eq!(record_count(&ds, "metered").await, 2);
	let error = statement_error(&ds, "CREATE metered:three", &db_owner).await;
	assert!(error.contains("hard"), "{error}");
	assert!(
		statement_result(
			&ds,
			"BEGIN READ ONLY; REMOVE QUOTA ON DATABASE app EXPECT GENERATION 1; COMMIT",
			&namespace_owner(),
		)
		.await
		.is_err()
	);
	assert!(statement_error(&ds, "CREATE metered:three", &db_owner).await.contains("hard"));
	statement_result(&ds, "DELETE metered:one", &db_owner).await.unwrap();
	statement_result(&ds, "CREATE metered:three", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "metered").await, 2);

	statement_result(
		&ds,
		"ALTER QUOTA ON DATABASE app EXPECT GENERATION 1 \
		 SET RULE hard FOR RECORD MATCH EXACT metered LIMIT 3",
		&namespace_owner(),
	)
	.await
	.unwrap();
	statement_result(&ds, "REMOVE QUOTA ON DATABASE app EXPECT GENERATION 2", &namespace_owner())
		.await
		.unwrap();
	statement_result(&ds, "CREATE metered:four", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "metered").await, 3);
	assert_eq!(physical_record_count(&ds, "metered").await, 3);
	ds.shutdown().await.unwrap();
}

#[cfg(all(feature = "test-hooks", any(feature = "kv-mem", feature = "kv-tikv")))]
pub async fn rebuild_interleaved_with_writer(
	new_ds: impl CreateDs,
	join: impl CreateDs,
	expect_drain: bool,
) {
	let writer = setup(new_ds, Uuid::new_v4()).await;
	let (ns, db) = database_ids(&writer).await;
	statement_result(
		&writer,
		"DEFINE TABLE rebuild_item; DEFINE FIELD name ON rebuild_item TYPE string",
		&database_owner(),
	)
	.await
	.unwrap();
	if expect_drain {
		statement_result(
			&writer,
			"CREATE rebuild_item:old_a SET name = 'old'; CREATE rebuild_item:old_b SET name = 'old'",
			&database_owner(),
		)
		.await
		.unwrap();
	}
	let (pending, result) =
		execute_in_transaction(&writer, "CREATE rebuild_item:one SET name = 'before'").await;
	result.unwrap();
	let pending_delete = if expect_drain {
		let (delete, result) =
			execute_in_transaction(&writer, "DELETE rebuild_item:old_a; DELETE rebuild_item:old_b")
				.await;
		result.unwrap();
		Some(delete)
	} else {
		None
	};
	let (rebuilder, _) = join.create_ds(Uuid::new_v4()).await;
	let (release_activation, activation_allowed) = tokio::sync::oneshot::channel();
	if !expect_drain {
		let triggers = Arc::clone(rebuilder.commit_triggers());
		rebuilder.commit_triggers().set_before_commit_hook(Box::new(move || {
			Box::pin(async move {
				triggers.set_before_commit_hook(Box::new(move || {
					Box::pin(async move {
						activation_allowed.await.unwrap();
					})
				}));
			})
		}));
	}
	let rebuilding = tokio::spawn({
		let rebuilder = Arc::clone(&rebuilder);
		async move {
			statement_result(&rebuilder, "REBUILD QUOTA ON DATABASE app", &namespace_owner()).await
		}
	});
	let ready = tokio::time::timeout(std::time::Duration::from_secs(10), async {
		loop {
			let tx = writer.transaction(TransactionType::Read).await.unwrap();
			let meta = tx.quota_usage(ns, db).meta().await.unwrap();
			tx.cancel().await.unwrap();
			if meta.state == QuotaUsageState::Rebuilding {
				break;
			}
			assert!(!rebuilding.is_finished(), "rebuild finished before the pending writer");
			tokio::time::sleep(std::time::Duration::from_millis(10)).await;
		}
	});
	ready.await.expect("rebuild did not commit its fence");
	let (after_fence, result) =
		execute_in_transaction(&writer, "CREATE rebuild_item:late SET name = 'after'").await;
	let error = result.unwrap_err().to_string();
	assert!(error.contains("ledger is rebuilding"), "{error}");
	after_fence.cancel().await.unwrap();
	assert!(!rebuilding.is_finished(), "rebuild must not pass the pending writer");
	let committed = match pending.commit().await {
		Ok(()) => 1,
		Err(error) if is_expected_contention(&error) => 0,
		Err(error) => panic!("unexpected pending writer error: {error}"),
	};
	if expect_drain {
		assert_eq!(committed, 1, "the TiKV writer must commit and be included in the scan");
		assert!(!rebuilding.is_finished(), "rebuild must not pass the pending delete");
		pending_delete.unwrap().commit().await.unwrap();
	} else {
		release_activation.send(()).unwrap();
	}
	tokio::time::timeout(std::time::Duration::from_secs(10), rebuilding)
		.await
		.expect("rebuild did not finish after the pending writer ended")
		.unwrap()
		.unwrap();
	let expected = committed;
	assert_eq!(record_count(&writer, "rebuild_item").await, expected);
	assert_eq!(physical_record_count(&writer, "rebuild_item").await, expected as i64);
	if expect_drain {
		let read = writer.transaction(TransactionType::Read).await.unwrap();
		let epoch = read.quota_usage(ns, db).meta().await.unwrap().active_epoch.unwrap();
		let count = read
			.get_key(
				&surrealdb_datastore::key::schema::QuotaRecordUsageKey {
					ns,
					db,
					epoch,
					table: std::borrow::Cow::Owned(TableName::from("rebuild_item")),
				},
				None,
			)
			.await
			.unwrap();
		assert_eq!(count, Some(expected), "the rebuilt base must include both mutations");
		read.cancel().await.unwrap();
	}
	assert_eq!(field_count(&writer, "rebuild_item").await, 1);
	statement_result(&writer, "CREATE rebuild_item:later SET name = 'ready'", &database_owner())
		.await
		.unwrap();
	assert_eq!(record_count(&writer, "rebuild_item").await, expected + 1);
	assert_eq!(physical_record_count(&writer, "rebuild_item").await, expected as i64 + 1);
	if !Arc::ptr_eq(&writer, &rebuilder) {
		rebuilder.shutdown().await.unwrap();
	}
	writer.shutdown().await.unwrap();
}

#[cfg(all(feature = "test-hooks", feature = "kv-tikv"))]
pub async fn rebuild_refuses_unanswered_node(new_ds: impl CreateDs, join: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let (unanswered, _) = join.create_ds(Uuid::new_v4()).await;
	unanswered.insert_node().await.unwrap();
	let error = statement_error(&ds, "REBUILD QUOTA ON DATABASE app", &namespace_owner()).await;
	assert!(error.contains("cannot answer the quota rebuild write barrier"), "{error}");
	let error = statement_error(&ds, "CREATE fenced:record", &database_owner()).await;
	assert!(error.contains("ledger is rebuilding"), "{error}");
	unanswered.shutdown().await.unwrap();
	ds.shutdown().await.unwrap();
}

pub async fn atomic_fault_and_commit_unknown_contract(new_ds: impl CreateDs) {
	let node_id = Uuid::new_v4();
	let ds = setup(new_ds, node_id).await;
	statement_result(
		&ds,
		"DEFINE QUOTA ON DATABASE app \
		 RULE fault_records FOR RECORD MATCH EXACT ent_fault LIMIT 20",
		&namespace_owner(),
	)
	.await
	.unwrap();
	statement_result(&ds, "DEFINE TABLE ent_fault", &database_owner()).await.unwrap();

	for (index, site) in
		[QuotaFaultSite::BeforeBusinessMutation, QuotaFaultSite::AfterBusinessMutation]
			.into_iter()
			.enumerate()
	{
		let _fault = inject_quota_fault(site, node_id);
		let (tx, result) =
			execute_in_transaction(&ds, &format!("CREATE ent_fault:business_{index}")).await;
		assert!(result.unwrap_err().to_string().contains("injected quota fault"));
		tx.cancel().await.unwrap();
		assert_eq!(record_count(&ds, "ent_fault").await, 0);
		assert_eq!(physical_record_count(&ds, "ent_fault").await, 0);
	}

	for (index, site) in [
		QuotaFaultSite::BeforeCounterWrite,
		QuotaFaultSite::AfterCounterWrite,
		QuotaFaultSite::BeforeCommit,
	]
	.into_iter()
	.enumerate()
	{
		let (tx, result) =
			execute_in_transaction(&ds, &format!("CREATE ent_fault:commit_{index}")).await;
		result.unwrap();
		let _fault = inject_quota_fault(site, node_id);
		let error = tx.commit().await.unwrap_err().to_string();
		assert!(error.contains("injected quota fault"), "{error}");
		assert_eq!(record_count(&ds, "ent_fault").await, 0);
		assert_eq!(physical_record_count(&ds, "ent_fault").await, 0);
	}

	let (tx, result) =
		execute_in_transaction(&ds, "INSERT INTO ent_fault { id: ent_fault:unknown, attempt: 1 }")
			.await;
	result.unwrap();
	let _fault = inject_quota_fault(QuotaFaultSite::CommitOutcomeUnknown, node_id);
	let error = tx.commit().await.unwrap_err().to_string();
	assert!(error.contains("injected quota fault"), "{error}");
	assert_eq!(record_count(&ds, "ent_fault").await, 1);
	assert_eq!(physical_record_count(&ds, "ent_fault").await, 1);

	statement_result(
		&ds,
		"INSERT INTO ent_fault { id: ent_fault:unknown, attempt: 2 } \
		 ON DUPLICATE KEY UPDATE attempt = $input.attempt",
		&database_owner(),
	)
	.await
	.unwrap();
	assert_eq!(record_count(&ds, "ent_fault").await, 1);
	assert_eq!(physical_record_count(&ds, "ent_fault").await, 1);
}

pub async fn generation_and_rebuild_epoch_contract(new_ds: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let ns_owner = namespace_owner();
	let db_owner = database_owner();
	statement_result(
		&ds,
		"DEFINE QUOTA ON DATABASE app \
		 RULE generation_records FOR RECORD MATCH EXACT ent_generation LIMIT 10",
		&ns_owner,
	)
	.await
	.unwrap();
	statement_result(&ds, "DEFINE TABLE ent_generation", &db_owner).await.unwrap();

	let writer = Arc::new(ds.transaction(TransactionType::Write).await.unwrap());
	let responses = ds
		.execute_with_transaction(
			"CREATE ent_generation:stale",
			&db_owner,
			None,
			Arc::clone(&writer),
		)
		.await
		.unwrap();
	for response in responses {
		response.result.unwrap();
	}
	statement_result(
		&ds,
		"ALTER QUOTA ON DATABASE app EXPECT GENERATION 1 \
		 SET RULE generation_records FOR RECORD MATCH EXACT ent_generation LIMIT 0",
		&ns_owner,
	)
	.await
	.unwrap();
	assert!(writer.commit().await.is_err());
	drop(writer);
	assert_eq!(record_count(&ds, "ent_generation").await, 0);
	assert_eq!(physical_record_count(&ds, "ent_generation").await, 0);

	let (ns, db) = database_ids(&ds).await;
	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let quota = tx.quota_usage(ns, db);
	assert_eq!(quota.begin_rebuild().await.unwrap(), 2);
	quota.set_staged_record_count(&TableName::from("ent_generation"), 7).await.unwrap();
	tx.commit().await.unwrap();
	drop(tx);

	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let quota = tx.quota_usage(ns, db);
	let mut expected = QuotaUsageSnapshot::default();
	expected.set_record_count(&TableName::from("ent_generation"), 7);
	let validated = quota.validate_staged_epoch(&expected).await.unwrap();
	quota.activate_validated_epoch(validated).await.unwrap();
	tx.cancel().await.unwrap();

	drop(tx);
	let restarted =
		Arc::try_unwrap(ds).ok().expect("all datastore handles released before restart").restart();
	let tx = restarted.transaction(TransactionType::Read).await.unwrap();
	let quota = tx.quota_usage(ns, db);
	let meta = quota.meta().await.unwrap();
	assert_eq!(meta.state, QuotaUsageState::Rebuilding);
	assert_eq!(meta.active_epoch, Some(1));
	assert_eq!(meta.staged_epoch, Some(2));
	assert_eq!(quota.record_count(&TableName::from("ent_generation")).await.unwrap(), 0);
	tx.cancel().await.unwrap();
	let fenced = statement_error(&restarted, "CREATE ent_generation:fenced", &db_owner).await;
	assert!(fenced.contains("ledger is rebuilding"), "{fenced}");

	statement_result(&restarted, "REBUILD QUOTA ON DATABASE app", &ns_owner).await.unwrap();
	let tx = restarted.transaction(TransactionType::Read).await.unwrap();
	let quota = tx.quota_usage(ns, db);
	let meta = quota.meta().await.unwrap();
	assert_eq!(meta.state, QuotaUsageState::Ready);
	assert_eq!(meta.staged_epoch, None);
	assert_eq!(quota.record_count(&TableName::from("ent_generation")).await.unwrap(), 0);
	tx.cancel().await.unwrap();
}

pub async fn extended_record_semantics_contract(new_ds: impl CreateDs) {
	let ds = setup(new_ds, Uuid::new_v4()).await;
	let ns_owner = namespace_owner();
	let db_owner = database_owner();
	statement_result(
		&ds,
		"DEFINE QUOTA ON DATABASE app \
		 RULE edge_records FOR RECORD MATCH EXACT ent_edge LIMIT 1 \
		 RULE view_records FOR RECORD MATCH EXACT ent_view LIMIT 1 \
		 RULE import_records FOR RECORD MATCH EXACT ent_import LIMIT 1 \
		 RULE range_records FOR RECORD MATCH EXACT ent_range LIMIT 5",
		&ns_owner,
	)
	.await
	.unwrap();

	statement_result(
		&ds,
		"CREATE ent_node:a; CREATE ent_node:b; CREATE ent_node:c; \
		 RELATE ent_node:a -> ent_edge:one -> ent_node:b SET weight = 1",
		&db_owner,
	)
	.await
	.unwrap();
	let edge_error =
		statement_error(&ds, "RELATE ent_node:a -> ent_edge:two -> ent_node:c", &db_owner).await;
	assert!(edge_error.contains("edge_records"), "{edge_error}");
	statement_result(&ds, "DELETE ent_node:a", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "ent_edge").await, 0);
	statement_result(&ds, "RELATE ent_node:b -> ent_edge:two -> ent_node:c", &db_owner)
		.await
		.unwrap();
	assert_eq!(record_count(&ds, "ent_edge").await, 1);

	statement_result(
		&ds,
		"CREATE ent_source:one SET score = 1; \
		 DEFINE TABLE ent_view AS SELECT score FROM ent_source",
		&db_owner,
	)
	.await
	.unwrap();
	assert_eq!(record_count(&ds, "ent_view").await, 1);
	let view_error = statement_error(&ds, "CREATE ent_source:two SET score = 2", &db_owner).await;
	assert!(view_error.contains("view_records"), "{view_error}");
	assert_eq!(physical_record_count(&ds, "ent_source").await, 1);

	let responses = ds
		.import(
			"OPTION IMPORT; \
			 INSERT INTO ent_import { id: ent_import:one, score: 1 }; \
			 INSERT INTO ent_import { id: ent_import:two, score: 2 };",
			&db_owner,
		)
		.await
		.unwrap();
	let import_errors =
		responses.into_iter().filter_map(|response| response.result.err()).collect::<Vec<_>>();
	assert_eq!(import_errors.len(), 1);
	assert!(import_errors[0].to_string().contains("import_records"));
	assert_eq!(record_count(&ds, "ent_import").await, 1);
	assert_eq!(physical_record_count(&ds, "ent_import").await, 1);

	statement_result(&ds, "CREATE |ent_range:1..=5|", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "ent_range").await, 5);
	statement_result(&ds, "DELETE |ent_range:2..=4|", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "ent_range").await, 2);
	statement_result(&ds, "CREATE |ent_range:6..=8|", &db_owner).await.unwrap();
	assert_eq!(record_count(&ds, "ent_range").await, 5);
	assert_eq!(physical_record_count(&ds, "ent_range").await, 5);
}

macro_rules! define_tests {
	($new_ds:ident) => {
		#[tokio::test]
		async fn quota_no_policy_metering_and_regex_contract() {
			super::quota_backend_contract::no_policy_metering_and_regex_contract($new_ds).await;
		}

		#[tokio::test(flavor = "multi_thread")]
		async fn quota_multi_node_mixed_contention_contract() {
			super::quota_backend_contract::multi_node_mixed_contention_contract($new_ds).await;
		}

		#[tokio::test]
		async fn quota_atomic_fault_and_commit_unknown_contract() {
			super::quota_backend_contract::atomic_fault_and_commit_unknown_contract($new_ds).await;
		}

		#[tokio::test]
		async fn quota_generation_and_rebuild_epoch_contract() {
			super::quota_backend_contract::generation_and_rebuild_epoch_contract($new_ds).await;
		}

		#[tokio::test]
		async fn quota_extended_record_semantics_contract() {
			super::quota_backend_contract::extended_record_semantics_contract($new_ds).await;
		}
	};
}

pub(crate) use define_tests;
