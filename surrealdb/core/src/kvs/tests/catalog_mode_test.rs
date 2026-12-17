//! The runtime catalog-mode switch (`Datastore::set_catalog_mode`): which
//! reading new transactions open with, the drain of the sole-writer reading,
//! the refusal while another node is live, and the cache drop that keeps a
//! sole-writer reading re-enabled after multi-writer overlap from answering
//! epochs the catalog has left behind.

use surrealdb_kvs::TransactionType::{Read, Write};
use uuid::Uuid;

use crate::catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
use crate::catalog::{DatabaseDefinition, DatabaseId, NamespaceDefinition, NamespaceId};
use crate::dbs::{Capabilities, Session};
use crate::kvs::Datastore;

async fn ds_with_ns_db() -> std::sync::Arc<Datastore> {
	let ds = Datastore::builder()
		.with_capabilities(Capabilities::all())
		.without_maintenance_tasks()
		.build_with_path("memory")
		.await
		.unwrap();
	let tx = ds.transaction(Write).await.unwrap();
	tx.put_ns(NamespaceDefinition {
		namespace_id: NamespaceId(1),
		name: "test".into(),
		comment: None,
	})
	.await
	.unwrap();
	tx.put_db(
		"test",
		DatabaseDefinition {
			namespace_id: NamespaceId(1),
			database_id: DatabaseId(1),
			name: "test".into(),
			strict: false,
			compatibility: Default::default(),
			comment: None,
			changefeed: None,
		},
	)
	.await
	.unwrap();
	tx.commit().await.unwrap();
	ds
}

async fn table_count(ds: &std::sync::Arc<Datastore>) -> usize {
	let tx = ds.transaction(Read).await.unwrap();
	let count = tx.all_tb(NamespaceId(1), DatabaseId(1), None).await.unwrap().len();
	tx.cancel().await.unwrap();
	count
}

#[tokio::test]
async fn catalog_mode_override_governs_epoch_trust_and_drain() {
	let ds = ds_with_ns_db().await;
	// The memory backend writes its store alone, so transactions open trusting
	// a catalog epoch until the override says otherwise.
	let tx = ds.transaction(Read).await.unwrap();
	assert!(tx.catalog_epoch().is_some(), "the boot configuration is the sole-writer reading");
	tx.cancel().await.unwrap();
	drop(tx);
	assert_eq!(ds.sole_epoch_open(), 0, "a closed transaction no longer counts");

	// Switching to the multi-writer reading takes effect for the next
	// transaction; one already open finishes under the reading it opened with
	// and the drain count says it is still open.
	let held = ds.transaction(Read).await.unwrap();
	assert!(held.catalog_epoch().is_some());
	ds.set_catalog_mode(false).await.unwrap();
	assert_eq!(ds.sole_epoch_open(), 1, "the pre-switch transaction still counts");
	let tx = ds.transaction(Read).await.unwrap();
	assert!(tx.catalog_epoch().is_none(), "a new transaction names no epoch");
	tx.cancel().await.unwrap();
	drop(tx);
	drop(held);
	assert_eq!(ds.sole_epoch_open(), 0, "the sole-writer reading has drained");

	// Switching back without another live node succeeds, and transactions open
	// trusting a catalog epoch again.
	ds.set_catalog_mode(true).await.unwrap();
	let tx = ds.transaction(Read).await.unwrap();
	assert!(tx.catalog_epoch().is_some());
	tx.cancel().await.unwrap();
	drop(tx);
	assert_eq!(ds.catalog_mode_override(), Some(true));
}

#[tokio::test]
async fn catalog_mode_refuses_sole_while_a_peer_is_live() {
	let ds = ds_with_ns_db().await;
	ds.insert_node().await.unwrap();
	let peer = ds.fork_for_test_as_sole_peer(Uuid::new_v4());
	peer.insert_node().await.unwrap();
	ds.set_catalog_mode(false).await.unwrap();
	assert!(
		ds.set_catalog_mode(true).await.is_err(),
		"a live peer forbids the sole-writer reading"
	);
	assert_ne!(ds.catalog_mode_override(), Some(true), "the refused switch keeps the override off");
}

#[tokio::test]
async fn catalog_mode_reenabling_sole_drops_stale_epoch_entries() {
	let ds = ds_with_ns_db().await;
	let owner = Session::owner().with_ns("test").with_db("test");
	ds.execute("DEFINE TABLE alpha", &owner, None).await.unwrap();
	// Read the table listing into the epoch cache under the epoch the writing
	// commit left.
	assert_eq!(table_count(&ds).await, 1);

	// A peer whose catalog commits this datastore's count never sees adds a
	// table while this datastore reads the catalog the multi-writer way. The
	// peer never registers as a node, so nothing forbids switching back.
	let peer = ds.fork_for_test_as_sole_peer(Uuid::new_v4());
	ds.set_catalog_mode(false).await.unwrap();
	peer.execute("DEFINE TABLE bravo", &owner, None).await.unwrap();

	ds.set_catalog_mode(true).await.unwrap();
	// The listing cached before the overlap must not answer again: entries of
	// the epoch it was read in predate the peer's commit, which this
	// datastore's count did not move for.
	assert_eq!(
		table_count(&ds).await,
		2,
		"the re-enabled sole-writer reading must see the peer's table"
	);
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_mode_concurrent_ddl_never_reads_a_stale_listing() {
	let ds = ds_with_ns_db().await;
	let owner = Session::owner().with_ns("test").with_db("test");
	let writer = ds.fork_for_test_as_sole_peer(Uuid::new_v4());
	writer.execute("DEFINE TABLE before", &owner, None).await.unwrap();
	ds.set_catalog_mode(false).await.unwrap();
	assert_eq!(table_count(&ds).await, 1, "the multi-writer reading sees the peer's table");

	// DDL from the peer committed while this datastore reads the catalog the
	// multi-writer way, then the switch back runs: every listing the switching
	// datastore reads either predates the flip and names no epoch, or postdates
	// it and was read after the cache was dropped — so the table committed
	// during the overlap is never invisible once the flip has returned.
	writer.execute("DEFINE TABLE during", &owner, None).await.unwrap();
	ds.set_catalog_mode(true).await.unwrap();
	assert!(
		table_count(&ds).await >= 2,
		"the listing after the switch must not miss the concurrently committed table"
	);
}

#[tokio::test]
async fn multiwriter_layouts_track_a_peers_committed_catalog_writes() {
	let ds = ds_with_ns_db().await;
	let owner = Session::owner().with_ns("test").with_db("test");
	let peer = ds.fork_for_test_as_another_process(Uuid::new_v4());
	for res in
		ds.execute("DEFINE TABLE t SCHEMAFULL; DEFINE FIELD a ON t;", &owner, None).await.unwrap()
	{
		res.result.unwrap();
	}
	// The multi-writer reading answers a table's layouts across transactions
	// from a cache keyed by the table's catalog version. Writing and reading a
	// row here fills that cache with the layouts of the first version.
	ds.set_catalog_mode(false).await.unwrap();
	for res in ds.execute("CREATE t SET a = 1; SELECT * FROM t;", &owner, None).await.unwrap() {
		res.result.unwrap();
	}
	// The peer's field definition mints a generation and stamps a new catalog
	// version in its commit; its row is written in that generation.
	for res in peer.execute("DEFINE FIELD b ON t;", &owner, None).await.unwrap() {
		res.result.unwrap();
	}
	for res in peer.execute("CREATE t SET a = 2, b = 5;", &owner, None).await.unwrap() {
		res.result.unwrap();
	}
	// A transaction of this datastore reads the version the peer stamped, so
	// the layouts cached under the first version do not answer it: served the
	// first version, the peer's row would fail as written in a generation the
	// layouts do not list, and the field would never read back.
	let mut res = ds.execute("SELECT * FROM t WHERE a = 2;", &owner, None).await.unwrap();
	let json = res.remove(0).result.unwrap().into_json_value().to_string();
	assert!(json.contains("\"b\":5"), "the peer's row reads back through the new layouts: {json}");
}

#[tokio::test(flavor = "multi_thread")]
async fn multiwriter_concurrent_ddl_and_writes_never_serve_stale_layouts() {
	let ds = ds_with_ns_db().await;
	let owner = Session::owner().with_ns("test").with_db("test");
	let peer = std::sync::Arc::new(ds.fork_for_test_as_another_process(Uuid::new_v4()));
	for res in
		ds.execute("DEFINE TABLE t SCHEMAFULL; DEFINE FIELD a ON t;", &owner, None).await.unwrap()
	{
		res.result.unwrap();
	}
	ds.set_catalog_mode(false).await.unwrap();

	// One task commits field definitions from the peer while the other writes
	// and reads rows here. Every write transaction must plan against the
	// catalog versions in commit order: a read served layouts from before a
	// committed mint fails to decode the rows written since.
	let ddl = {
		let peer = std::sync::Arc::clone(&peer);
		let owner = owner.clone();
		tokio::spawn(async move {
			for round in 0..20 {
				let sql = format!("DEFINE FIELD f{round} ON t;");
				for res in peer.execute(&sql, &owner, None).await.unwrap() {
					res.result.unwrap();
				}
			}
		})
	};
	let writes = {
		let ds = std::sync::Arc::clone(&ds);
		let owner = owner.clone();
		tokio::spawn(async move {
			for round in 0..20 {
				let sql = format!("CREATE t SET a = {round};");
				for res in ds.execute(&sql, &owner, None).await.unwrap() {
					res.result.unwrap();
				}
				let mut res = ds.execute("SELECT * FROM t;", &owner, None).await.unwrap();
				res.remove(0).result.unwrap();
			}
		})
	};
	ddl.await.unwrap();
	writes.await.unwrap();
	let mut res = ds.execute("SELECT * FROM t;", &owner, None).await.unwrap();
	let json = res.remove(0).result.unwrap().into_json_value().to_string();
	for round in 0..20 {
		assert!(json.contains(&format!("\"a\":{round}")), "every committed row reads back: {json}");
	}
}
