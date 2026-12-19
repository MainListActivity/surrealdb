use surrealdb_kvs::TransactionType;
use surrealdb_types::{ToSql, Value};

use crate::catalog::providers::DatabaseProvider;
use crate::dbs::Session;
use crate::iam::{Level, Role};
use crate::kvs::Datastore;

async fn query_value(ds: &Datastore, sql: &str, session: &Session) -> Value {
	ds.execute(sql, session, None)
		.await
		.expect("quota fixture operation must succeed")
		.remove(0)
		.result
		.expect("quota fixture operation must succeed")
}

async fn statement_error(ds: &Datastore, sql: &str, session: &Session) -> String {
	match ds.execute(sql, session, None).await {
		Ok(mut responses) => {
			responses.remove(0).result.expect_err("quota fixture operation must fail").to_string()
		}
		Err(error) => error.to_string(),
	}
}

#[tokio::test]
async fn rebuild_quota_backfills_legacy_usage_and_reopens_writes() {
	let ds = Datastore::builder().build_with_path("memory").await.unwrap();
	let root = Session::owner();
	let namespace_owner = Session::for_level(Level::Namespace("tenant".into()), Role::Owner);
	let database_owner =
		Session::for_level(Level::Database("tenant".into(), "app".into()), Role::Owner);
	ds.execute("DEFINE NAMESPACE tenant", &root, None).await.unwrap();
	ds.execute("DEFINE DATABASE app", &namespace_owner, None).await.unwrap();
	ds.execute(
		"DEFINE QUOTA ON DATABASE app \
		 RULE ent_fields FOR FIELD MATCH REGEX /^ent_/ LIMIT 5 \
		 RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 5 \
		 RULE ent_tables FOR TABLE MATCH REGEX /^ent_/ LIMIT 5",
		&namespace_owner,
		None,
	)
	.await
	.unwrap();
	ds.execute(
		"DEFINE TABLE ent_user SCHEMAFULL; \
		 DEFINE FIELD name ON ent_user TYPE string; \
		 CREATE ent_user:one SET name = 'A'; \
		 CREATE ent_user:two SET name = 'B'",
		&database_owner,
		None,
	)
	.await
	.unwrap();

	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	tx.quota_usage(db.namespace_id, db.database_id)
		.begin_external_write_maintenance()
		.await
		.unwrap();
	tx.commit().await.unwrap();

	let result = query_value(&ds, "REBUILD QUOTA ON DATABASE app", &namespace_owner).await;
	let Value::Object(result) = result else {
		panic!("expected rebuild result object");
	};
	assert_eq!(result.get("format_version").unwrap().to_sql(), "1");
	assert_eq!(result.get("operation").unwrap().to_sql(), "'rebuild_quota'");
	assert_eq!(result.get("changed").unwrap().to_sql(), "true");
	assert_eq!(result.get("database").unwrap().to_sql(), "'app'");
	assert!(result.get("operation_id").is_some());
	let Value::Object(scanned) = result.get("scanned").unwrap() else {
		panic!("expected scan counts");
	};
	assert_eq!(scanned.get("table").unwrap().to_sql(), "1");
	assert_eq!(scanned.get("field").unwrap().to_sql(), "1");
	assert_eq!(scanned.get("record").unwrap().to_sql(), "2");

	let info = query_value(&ds, "INFO FOR QUOTA ON DATABASE app STRUCTURE", &namespace_owner).await;
	let info = info.to_sql();
	assert!(info.contains("state: 'ready'"), "{info}");
	assert!(info.contains("used: 2"), "{info}");

	query_value(&ds, "CREATE ent_user:three SET name = 'C'", &database_owner).await;
}

#[tokio::test]
async fn rebuild_if_needed_is_a_ready_noop_and_normal_rebuild_recovers_a_crash() {
	let ds = Datastore::builder().build_with_path("memory").await.unwrap();
	let root = Session::owner();
	let namespace_owner = Session::for_level(Level::Namespace("tenant".into()), Role::Owner);
	let database_owner =
		Session::for_level(Level::Database("tenant".into(), "app".into()), Role::Owner);
	ds.execute("DEFINE NAMESPACE tenant", &root, None).await.unwrap();
	ds.execute("DEFINE DATABASE app", &namespace_owner, None).await.unwrap();

	let denied = statement_error(&ds, "REBUILD QUOTA ON DATABASE app", &database_owner).await;
	assert!(denied.contains("permissions"), "{denied}");

	let noop = query_value(&ds, "REBUILD QUOTA IF NEEDED ON DATABASE app", &namespace_owner).await;
	let Value::Object(noop) = noop else {
		panic!("expected rebuild result object");
	};
	assert_eq!(noop.get("changed").unwrap().to_sql(), "false");
	assert!(noop.get("before").unwrap().to_sql().contains("active_epoch: 1"));
	assert!(noop.get("after").unwrap().to_sql().contains("active_epoch: 1"));

	let rebuilt = query_value(&ds, "REBUILD QUOTA ON DATABASE app", &namespace_owner).await;
	let rebuilt = rebuilt.to_sql();
	assert!(rebuilt.contains("active_epoch: 2"), "{rebuilt}");

	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	assert_eq!(tx.quota_usage(db.namespace_id, db.database_id).begin_rebuild().await.unwrap(), 3);
	tx.commit().await.unwrap();

	// The production shape: root with the database selected, so the statement
	// passes the executor write-fence preflight that a namespace-scoped
	// session skips.
	let db_scoped_root = Session::owner().with_ns("tenant").with_db("app");
	let recovered = query_value(&ds, "REBUILD QUOTA ON DATABASE app", &db_scoped_root).await;
	let recovered = recovered.to_sql();
	assert!(recovered.contains("ledger_state: 'rebuilding'"), "{recovered}");
	assert!(recovered.contains("active_epoch: 4"), "{recovered}");
	assert!(recovered.contains("ledger_state: 'ready'"), "{recovered}");
}

#[tokio::test]
async fn live_queries_register_and_kill_while_usage_maintenance_refuses_writes() {
	let (send, _recv) = async_channel::bounded(100);
	let ds = Datastore::builder().with_notify(send).build_with_path("memory").await.unwrap();
	let root = Session::owner();
	let namespace_owner = Session::for_level(Level::Namespace("tenant".into()), Role::Owner);
	let database_owner =
		Session::for_level(Level::Database("tenant".into(), "app".into()), Role::Owner)
			.with_rt(true);
	ds.execute("DEFINE NAMESPACE tenant", &root, None).await.unwrap();
	ds.execute("DEFINE DATABASE app", &namespace_owner, None).await.unwrap();
	ds.execute(
		"DEFINE QUOTA ON DATABASE app RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 5",
		&namespace_owner,
		None,
	)
	.await
	.unwrap();
	ds.execute("DEFINE TABLE ent_user SCHEMALESS", &database_owner, None).await.unwrap();

	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	tx.quota_usage(db.namespace_id, db.database_id)
		.begin_external_write_maintenance()
		.await
		.unwrap();
	tx.commit().await.unwrap();

	let error = statement_error(&ds, "CREATE ent_user:one", &database_owner).await;
	assert!(error.to_lowercase().contains("quota"), "{error}");

	let live = query_value(&ds, "LIVE SELECT * FROM ent_user", &database_owner).await;
	assert!(matches!(live, Value::Uuid(_)), "expected a live query id, got {}", live.to_sql());
	query_value(&ds, &format!("KILL {}", live.to_sql()), &database_owner).await;
}

#[tokio::test]
async fn a_timed_out_policy_fence_is_taken_over_by_the_next_define() {
	let ds = Datastore::builder()
		.with_config(
			surrealdb_cnf::ConfigMap::empty().with_key_value("quota_write_fence_drain", "true"),
		)
		.build_with_path("memory")
		.await
		.unwrap();
	let root = Session::owner();
	let namespace_owner = Session::for_level(Level::Namespace("tenant".into()), Role::Owner);
	ds.execute("DEFINE NAMESPACE tenant", &root, None).await.unwrap();
	ds.execute("DEFINE DATABASE app", &namespace_owner, None).await.unwrap();
	ds.execute(
		"DEFINE QUOTA ON DATABASE app RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 5",
		&namespace_owner,
		None,
	)
	.await
	.unwrap();

	// What a policy change that timed out after committing its maintenance
	// fence leaves behind: the ledger rebuilding, every write refused, no
	// owner coming back to finish or undo it.
	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	tx.quota_usage(db.namespace_id, db.database_id).begin_rebuild().await.unwrap();
	tx.commit().await.unwrap();
	let read = ds.transaction(TransactionType::Read).await.unwrap();
	let stuck = read.quota_usage(db.namespace_id, db.database_id).meta().await.unwrap();
	read.cancel().await.unwrap();
	assert_eq!(stuck.state, crate::catalog::QuotaUsageState::Rebuilding);

	// The next policy change takes the fence over: it finishes the interrupted
	// rebuild rather than failing the database read-only forever.
	let db_scoped_root = Session::owner().with_ns("tenant").with_db("app");
	ds.execute(
		"ALTER QUOTA ON DATABASE app EXPECT GENERATION 1 		 SET RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 7",
		&db_scoped_root,
		None,
	)
	.await
	.unwrap();

	// A rebuild interrupted again is recoverable by REBUILD itself in drain
	// mode: the fence may not refuse the statement whose purpose is repairing
	// it.
	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	tx.quota_usage(db.namespace_id, db.database_id).begin_rebuild().await.unwrap();
	tx.commit().await.unwrap();
	let recovered =
		query_value(&ds, "REBUILD QUOTA ON DATABASE app", &db_scoped_root).await.to_sql();
	assert!(recovered.contains("ledger_state: 'ready'"), "{recovered}");
	let read = ds.transaction(TransactionType::Read).await.unwrap();
	let healed = read.quota_usage(db.namespace_id, db.database_id).meta().await.unwrap();
	read.cancel().await.unwrap();
	assert_eq!(healed.state, crate::catalog::QuotaUsageState::Ready, "{healed:?}");
	assert!(healed.staged_epoch.is_none(), "{healed:?}");
}

#[tokio::test]
async fn the_fence_bypass_extends_no_further_than_the_statement_permission() {
	let ds = Datastore::builder()
		.with_config(
			surrealdb_cnf::ConfigMap::empty().with_key_value("quota_write_fence_drain", "true"),
		)
		.build_with_path("memory")
		.await
		.unwrap();
	let root = Session::owner();
	let namespace_owner = Session::for_level(Level::Namespace("tenant".into()), Role::Owner);
	ds.execute("DEFINE NAMESPACE tenant", &root, None).await.unwrap();
	ds.execute("DEFINE DATABASE app", &namespace_owner, None).await.unwrap();
	ds.execute(
		"DEFINE QUOTA ON DATABASE app RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 5",
		&namespace_owner,
		None,
	)
	.await
	.unwrap();

	let tx = ds.transaction(TransactionType::Write).await.unwrap();
	let db = tx.get_db_by_name("tenant", "app", None).await.unwrap().unwrap();
	tx.quota_usage(db.namespace_id, db.database_id).begin_rebuild().await.unwrap();
	tx.commit().await.unwrap();

	// A database-scoped session without the quota edit permission must still be
	// refused by the statement's own authorization: the bypass exists so that
	// maintenance can repair the fence, not so that more sessions can run it.
	let database_editor =
		Session::for_level(Level::Database("tenant".into(), "app".into()), Role::Editor);
	for sql in [
		"DEFINE QUOTA OVERWRITE ON DATABASE app RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 5",
		"ALTER QUOTA ON DATABASE app EXPECT GENERATION 1 SET RULE ent_records FOR RECORD MATCH REGEX /^ent_/ LIMIT 7",
		"REMOVE QUOTA ON DATABASE app",
		"REBUILD QUOTA ON DATABASE app",
	] {
		// The statement must be refused — by its own authorization or by the
		// fence the bypass no longer skips for it — and the ledger must stay
		// exactly as interrupted: no session without the quota permission may
		// move it in either direction.
		let denied = statement_error(&ds, sql, &database_editor).await;
		assert!(!denied.is_empty(), "{sql}");
	}
	let read = ds.transaction(TransactionType::Read).await.unwrap();
	let stuck = read.quota_usage(db.namespace_id, db.database_id).meta().await.unwrap();
	read.cancel().await.unwrap();
	assert_eq!(stuck.state, crate::catalog::QuotaUsageState::Rebuilding);
}
