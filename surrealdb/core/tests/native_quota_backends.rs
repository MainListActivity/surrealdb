//! Focused backend certification using the existing contract assertions.
//! TiKV requires explicit destructive opt-in and accepts only loopback PD.
#![recursion_limit = "256"]
use std::future::Future;
use std::sync::Arc;

use surrealdb_catalog as catalog;
#[cfg(any(feature = "kv-mem", feature = "kv-tikv"))]
use surrealdb_cnf::ConfigMap;
use surrealdb_core::dbs;
use uuid::Uuid;
mod kvs {
	pub use surrealdb_core::kvs::*;
	pub use surrealdb_datastore::{quota, testing};
}
use kvs::Datastore;
#[path = "../src/kvs/tests/quota_backend_contract.rs"]
mod quota_backend_contract;
#[cfg(feature = "kv-rocksdb")]
#[path = "../src/kvs/tests/quota_rocksdb_certification.rs"]
mod quota_rocksdb_certification;
trait CreateDs {
	async fn create_ds(&self, id: Uuid) -> (Arc<Datastore>, ());
}

#[cfg(feature = "kv-mem")]
mod mem {
	use super::*;
	async fn new_ds(id: Uuid) -> (Arc<Datastore>, ()) {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(id)
			.build_with_path("memory")
			.await
			.unwrap();
		(ds, ())
	}
	quota_backend_contract::define_tests!(new_ds);

	#[tokio::test]
	async fn quota_independent_writes_do_not_conflict_on_quota_metadata() {
		quota_backend_contract::independent_writes_on_quota_metadata(new_ds, false).await;
	}

	#[tokio::test]
	async fn quota_rebuild_interleaved_with_writer() {
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_config(ConfigMap::empty().with_key_value("quota_write_fence_drain", "true"))
			.build_with_path("memory")
			.await
			.unwrap();
		quota_backend_contract::rebuild_interleaved_with_writer(
			|_| async { (Arc::clone(&ds), ()) },
			|_| async { (Arc::clone(&ds), ()) },
			false,
		)
		.await;
	}
}
impl<F, Fut> CreateDs for F
where
	F: Fn(Uuid) -> Fut,
	Fut: Future<Output = (Arc<Datastore>, ())>,
{
	async fn create_ds(&self, id: Uuid) -> (Arc<Datastore>, ()) {
		self(id).await
	}
}
trait QuotaTransactionTestExt {
	async fn execute_with_transaction(
		&self,
		sql: &str,
		session: &dbs::Session,
		vars: Option<surrealdb_types::Variables>,
		transaction: std::sync::Arc<kvs::Transaction>,
	) -> Result<Vec<surrealdb_rpc::query::QueryResult>, surrealdb_types::Error>;
}
impl QuotaTransactionTestExt for kvs::Datastore {
	async fn execute_with_transaction(
		&self,
		sql: &str,
		session: &dbs::Session,
		vars: Option<surrealdb_types::Variables>,
		transaction: std::sync::Arc<kvs::Transaction>,
	) -> Result<Vec<surrealdb_rpc::query::QueryResult>, surrealdb_types::Error> {
		self.run(
			kvs::QueryRequest::new(sql, session).with_variables(vars).with_transaction(transaction),
		)
		.await
	}
}

#[cfg(feature = "kv-rocksdb")]
mod rocksdb {
	use super::*;
	#[tokio::test]
	async fn provider_opens_genuine_rocksdb() {
		let directory = temp_dir::TempDir::new().unwrap();
		let path = format!("rocksdb:{}", directory.path().display());
		let ds =
			Datastore::builder().without_maintenance_tasks().build_with_path(&path).await.unwrap();
		let tx = ds.transaction(surrealdb_kvs::TransactionType::Read).await.unwrap();
		assert_eq!(tx.kind(), "rocksdb");
		tx.cancel().await.unwrap();
		assert!(directory.path().join("CURRENT").is_file(), "native RocksDB manifest pointer");
		ds.shutdown().await.unwrap();
	}
	async fn new_ds(id: Uuid) -> (Arc<Datastore>, ()) {
		// Each UUID names a new directory under the disposable test root.
		let root = std::env::temp_dir().join("surrealdb-backend-certification");
		std::fs::create_dir_all(&root).unwrap();
		let path = format!("rocksdb:{}", root.join(id.to_string()).display());
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_id(id)
			.build_with_path(&path)
			.await
			.unwrap();
		(ds, ())
	}
	quota_backend_contract::define_tests!(new_ds);
}
#[cfg(feature = "kv-tikv")]
mod tikv {
	use surrealdb_kvs::TransactionType;

	use super::*;
	const ENDPOINT: &str = "tikv:127.0.0.1:2379";

	async fn open(id: Uuid, drain: bool) -> (Arc<Datastore>, ()) {
		let config = if drain {
			ConfigMap::empty().with_key_value("quota_write_fence_drain", "true")
		} else {
			ConfigMap::empty()
		};
		let ds = Datastore::builder()
			.without_maintenance_tasks()
			.with_config(config)
			.with_id(id)
			.build_with_path(ENDPOINT)
			.await
			.unwrap();
		(ds, ())
	}

	async fn new_ds(id: Uuid) -> (Arc<Datastore>, ()) {
		reset_store().await;
		open(id, false).await
	}

	async fn reset_store() {
		assert_eq!(
			std::env::var("SURREAL_TIKV_TEST_ALLOW_DESTRUCTIVE").as_deref(),
			Ok("1"),
			"TiKV backend contracts require a disposable cluster and explicit opt-in"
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
	quota_backend_contract::define_tests!(new_ds);

	#[cfg(feature = "maintenance-tasks")]
	async fn opted_in_node(id: Uuid) -> (Arc<Datastore>, ()) {
		let (ds, ()) = open(id, true).await;
		ds.insert_node().await.unwrap();
		ds.start_maintenance_tasks_checked().await.unwrap();
		(ds, ())
	}

	#[tokio::test]
	async fn quota_independent_writes_do_not_conflict_on_quota_metadata() {
		reset_store().await;
		quota_backend_contract::independent_writes_on_quota_metadata(|id| open(id, true), false)
			.await;
	}

	#[tokio::test]
	async fn quota_independent_writes_still_conflict_without_opt_in() {
		quota_backend_contract::independent_writes_on_quota_metadata(new_ds, true).await;
	}

	#[tokio::test]
	async fn quota_same_table_creates_and_deletes_do_not_conflict() {
		reset_store().await;
		quota_backend_contract::independent_record_creates_and_deletes(|id| open(id, true)).await;
	}

	#[tokio::test]
	async fn quota_policy_change_drains_old_generation() {
		reset_store().await;
		quota_backend_contract::policy_change_drains_old_generation(|id| open(id, true)).await;
	}

	#[tokio::test]
	async fn quota_rebuild_drains_pending_creates_and_deletes() {
		reset_store().await;
		let (ds, ()) = open(Uuid::new_v4(), true).await;
		quota_backend_contract::rebuild_interleaved_with_writer(
			|_| async { (Arc::clone(&ds), ()) },
			|_| async { (Arc::clone(&ds), ()) },
			true,
		)
		.await;
	}

	#[cfg(feature = "maintenance-tasks")]
	#[tokio::test]
	async fn quota_rebuild_drains_writer_when_rebuilder_joins_late() {
		reset_store().await;
		quota_backend_contract::rebuild_interleaved_with_writer(opted_in_node, opted_in_node, true)
			.await;
	}

	#[tokio::test]
	async fn quota_rebuild_refuses_unanswered_node() {
		reset_store().await;
		quota_backend_contract::rebuild_refuses_unanswered_node(
			|id| open(id, true),
			|id| open(id, true),
		)
		.await;
	}
}
