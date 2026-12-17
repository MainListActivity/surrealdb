//! Operator inspection and repair for durable live-query registrations.

use std::borrow::Cow;
use std::collections::BTreeMap;

use anyhow::Result;
use serde::Serialize;
use surrealdb_catalog::providers::{DatabaseProvider, NamespaceProvider, TableProvider};
use surrealdb_kvs::TransactionType::{Read, Write};
use uuid::Uuid;

use crate::catalog::{NodeLiveQuery, StoredSubscriptionDefinition};
use crate::key::schema::{
	NodeKey, NodeLiveQueryKey, NodePrefix, SubscriptionKey, SubscriptionPrefix,
};
use crate::key::{KVKeyDecode, KVValue, Resumable};
use crate::kvs::{Datastore, Direction, NORMAL_BATCH_SIZE};
use crate::val::TableName;

const REPORT_ENTRIES: usize = 100;
const REPAIR_BATCH: usize = 100;

#[derive(Clone, Debug, Serialize)]
pub struct LiveQueryRepairEntry {
	pub namespace: String,
	pub database: String,
	pub table: String,
	pub live_query: String,
	pub node: String,
	pub node_state: String,
	pub reverse_index: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct LiveQueryRepairReport {
	pub mode: String,
	pub tables_scanned: usize,
	pub subscriptions_scanned: usize,
	pub undecodable_subscriptions: usize,
	pub reverse_missing: usize,
	pub reverse_mismatched: usize,
	pub reverse_undecodable: usize,
	pub reverse_written: usize,
	pub dead_subscriptions: usize,
	pub removed_subscriptions: usize,
	pub skipped_active_nodes: usize,
	pub entries_truncated: bool,
	pub entries: Vec<LiveQueryRepairEntry>,
}

impl LiveQueryRepairReport {
	fn new(mode: &str) -> Self {
		Self {
			mode: mode.to_owned(),
			tables_scanned: 0,
			subscriptions_scanned: 0,
			undecodable_subscriptions: 0,
			reverse_missing: 0,
			reverse_mismatched: 0,
			reverse_undecodable: 0,
			reverse_written: 0,
			dead_subscriptions: 0,
			removed_subscriptions: 0,
			skipped_active_nodes: 0,
			entries_truncated: false,
			entries: Vec::new(),
		}
	}
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeState {
	Active,
	Archived,
	Missing,
}

impl NodeState {
	fn as_str(self) -> &'static str {
		match self {
			Self::Active => "active",
			Self::Archived => "archived",
			Self::Missing => "missing",
		}
	}
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReverseState {
	Matched,
	Missing,
	Mismatched,
	Undecodable,
}

impl ReverseState {
	fn as_str(self) -> &'static str {
		match self {
			Self::Matched => "matched",
			Self::Missing => "missing",
			Self::Mismatched => "mismatched",
			Self::Undecodable => "undecodable",
		}
	}
}

#[derive(Clone)]
struct Registration {
	namespace: String,
	database: String,
	ns: crate::catalog::NamespaceId,
	db: crate::catalog::DatabaseId,
	table: TableName,
	lq: Uuid,
	node: Uuid,
	node_state: NodeState,
	reverse: ReverseState,
}

impl Registration {
	fn entry(&self) -> LiveQueryRepairEntry {
		LiveQueryRepairEntry {
			namespace: self.namespace.clone(),
			database: self.database.clone(),
			table: self.table.to_string(),
			live_query: self.lq.to_string(),
			node: self.node.to_string(),
			node_state: self.node_state.as_str().to_owned(),
			reverse_index: self.reverse.as_str().to_owned(),
		}
	}

	fn table_key(&self) -> SubscriptionKey<'_> {
		SubscriptionKey {
			ns: self.ns,
			db: self.db,
			tb: Cow::Borrowed(&self.table),
			lq: self.lq,
		}
	}

	fn node_key(&self) -> NodeLiveQueryKey {
		NodeLiveQueryKey {
			nd: self.node,
			lq: self.lq,
		}
	}

	fn node_value(&self) -> NodeLiveQuery {
		NodeLiveQuery {
			ns: self.ns,
			db: self.db,
			tb: self.table.clone(),
		}
	}
}

/// Scan every durable table subscription, classify its owning node, and check
/// whether the node reverse key exists and points back at the same table.
async fn scan_registrations(ds: &Datastore) -> Result<(Vec<Registration>, LiveQueryRepairReport)> {
	let txn = ds.transaction(Read).await?;
	let mut report = LiveQueryRepairReport::new("scan");
	let mut registrations = Vec::new();
	let result: Result<()> = async {
		let mut nodes = BTreeMap::new();
		let mut node_range = NodePrefix {}.range()?;
		loop {
			let page = txn.batch_keys_vals(node_range.clone(), NORMAL_BATCH_SIZE, None).await?;
			if page.result.is_empty() {
				break;
			}
			let last_key = page.result[page.result.len() - 1].0.clone();
			let more = page.next.is_some();
			for (_, value) in page.result {
				let node = crate::catalog::node::Node::kv_decode_value(&value, ())?;
				nodes.insert(
					node.id,
					if node.is_active() {
						NodeState::Active
					} else {
						NodeState::Archived
					},
				);
			}
			if !more {
				break;
			}
			node_range = node_range.resume_after(&last_key, Direction::Forward);
		}
		for namespace in txn.all_ns(None).await?.iter() {
			for database in txn.all_db(namespace.namespace_id, None).await?.iter() {
				for table in
					txn.all_tb(database.namespace_id, database.database_id, None).await?.iter()
				{
					report.tables_scanned += 1;
					let mut range = SubscriptionPrefix {
						ns: database.namespace_id,
						db: database.database_id,
						tb: Cow::Borrowed(&table.name),
					}
					.range()?;
					loop {
						let page =
							txn.batch_keys_vals(range.clone(), NORMAL_BATCH_SIZE, None).await?;
						if page.result.is_empty() {
							break;
						}
						let last_key = page.result[page.result.len() - 1].0.clone();
						let more = page.next.is_some();
						for (key, value) in page.result {
							let key = SubscriptionKey::decode_key(&key)?;
							report.subscriptions_scanned += 1;
							let Ok(stored) =
								StoredSubscriptionDefinition::kv_decode_value(&value, ())
							else {
								report.undecodable_subscriptions += 1;
								continue;
							};
							registrations.push(Registration {
								namespace: namespace.name.to_string(),
								database: database.name.to_string(),
								ns: database.namespace_id,
								db: database.database_id,
								table: table.name.clone(),
								lq: key.lq,
								node: stored.node,
								node_state: nodes
									.get(&stored.node)
									.copied()
									.unwrap_or(NodeState::Missing),
								reverse: ReverseState::Missing,
							});
						}
						if !more {
							break;
						}
						range = range.resume_after(&last_key, Direction::Forward);
					}
				}
			}
		}
		Ok(())
	}
	.await;
	if let Err(error) = result {
		let _ = txn.cancel().await;
		return Err(error);
	}

	for chunk in registrations.chunks_mut(REPAIR_BATCH) {
		let keys = chunk.iter().map(|registration| registration.node_key()).collect::<Vec<_>>();
		let values = txn.getm_raw(keys, None).await?;
		for (registration, value) in chunk.iter_mut().zip(values) {
			registration.reverse = match value {
				None => ReverseState::Missing,
				Some(value) => match NodeLiveQuery::kv_decode_value(&value, ()) {
					Ok(reverse)
						if reverse.ns == registration.ns
							&& reverse.db == registration.db
							&& reverse.tb == registration.table =>
					{
						ReverseState::Matched
					}
					Ok(_) => ReverseState::Mismatched,
					Err(_) => ReverseState::Undecodable,
				},
			};
			match registration.reverse {
				ReverseState::Missing => report.reverse_missing += 1,
				ReverseState::Mismatched => report.reverse_mismatched += 1,
				ReverseState::Undecodable => report.reverse_undecodable += 1,
				ReverseState::Matched => {}
			}
		}
	}
	txn.cancel().await?;
	Ok((registrations, report))
}

fn push_entries(
	report: &mut LiveQueryRepairReport,
	registrations: impl Iterator<Item = Registration>,
) {
	for registration in registrations {
		if report.entries.len() < REPORT_ENTRIES {
			report.entries.push(registration.entry());
		} else {
			report.entries_truncated = true;
		}
	}
}

/// Validate the table-subscription-to-node reverse index, writing every missing
/// or wrong reverse row. This only writes keys that live-query registration
/// itself writes; it neither removes dead subscriptions nor changes their rows.
pub(crate) async fn validate_reverse_indexes(ds: &Datastore) -> Result<LiveQueryRepairReport> {
	let (registrations, scan) = scan_registrations(ds).await?;
	let mut report = LiveQueryRepairReport::new("validate");
	report.tables_scanned = scan.tables_scanned;
	report.subscriptions_scanned = scan.subscriptions_scanned;
	report.undecodable_subscriptions = scan.undecodable_subscriptions;
	report.reverse_missing = scan.reverse_missing;
	report.reverse_mismatched = scan.reverse_mismatched;
	report.reverse_undecodable = scan.reverse_undecodable;
	let broken = registrations
		.into_iter()
		.filter(|registration| {
			matches!(
				registration.reverse,
				ReverseState::Missing | ReverseState::Mismatched | ReverseState::Undecodable
			)
		})
		.collect::<Vec<_>>();
	let broken_count = broken.len();
	push_entries(&mut report, broken.iter().cloned());
	for chunk in broken.chunks(REPAIR_BATCH) {
		let txn = ds.transaction(Write).await?;
		let result: Result<()> = async {
			for registration in chunk {
				txn.replace_key(&registration.node_key(), &registration.node_value()).await?;
			}
			Ok(())
		}
		.await;
		if let Err(error) = result {
			let _ = txn.cancel().await;
			return Err(error);
		}
		txn.commit().await?;
		report.reverse_written += chunk.len();
	}
	report.entries_truncated = broken_count > REPORT_ENTRIES;
	Ok(report)
}

/// Remove durable subscriptions owned by nodes whose cluster row is absent or
/// archived. With `apply` false this only reports what would be removed.
pub(crate) async fn repair_dead(ds: &Datastore, apply: bool) -> Result<LiveQueryRepairReport> {
	let (registrations, scan) = scan_registrations(ds).await?;
	let mut report = LiveQueryRepairReport::new(if apply {
		"apply"
	} else {
		"dry-run"
	});
	report.tables_scanned = scan.tables_scanned;
	report.subscriptions_scanned = scan.subscriptions_scanned;
	report.undecodable_subscriptions = scan.undecodable_subscriptions;
	report.reverse_missing = scan.reverse_missing;
	report.reverse_mismatched = scan.reverse_mismatched;
	report.reverse_undecodable = scan.reverse_undecodable;
	let dead = registrations
		.into_iter()
		.filter(|registration| registration.node_state != NodeState::Active)
		.collect::<Vec<_>>();
	report.dead_subscriptions = dead.len();
	push_entries(&mut report, dead.iter().cloned());
	if !apply {
		return Ok(report);
	}
	for chunk in dead.chunks(REPAIR_BATCH) {
		let txn = ds.transaction(Write).await?;
		let mut removed = 0usize;
		let result: Result<()> = async {
			for registration in chunk {
				let node_key = NodeKey {
					nd: registration.node,
				};
				if txn
					.get_key(&node_key, None)
					.await?
					.is_some_and(|node: crate::catalog::node::Node| node.is_active())
				{
					report.skipped_active_nodes += 1;
					continue;
				}
				txn.clr_key(&registration.table_key()).await?;
				txn.clr_key(&registration.node_key()).await?;
				txn.bump_table_lives_cache(registration.ns, registration.db, &registration.table)
					.await?;
				removed += 1;
			}
			Ok(())
		}
		.await;
		if let Err(error) = result {
			let _ = txn.cancel().await;
			return Err(error);
		}
		txn.commit().await?;
		report.removed_subscriptions += removed;
	}
	Ok(report)
}

#[cfg(test)]
mod tests {
	use surrealdb_catalog::providers::DatabaseProvider;
	use surrealdb_kvs::TransactionType::{Read, Write};

	use super::*;
	use crate::catalog::{ExprText, StoredSubscriptionFields};
	use crate::dbs::Session;

	async fn define_table(
		ds: &Datastore,
	) -> Result<(crate::catalog::NamespaceId, crate::catalog::DatabaseId)> {
		for res in ds.execute("DEFINE NAMESPACE test", &Session::owner(), None).await? {
			res.result?;
		}
		let owner = Session::owner().with_ns("test").with_db("test");
		for res in ds.execute("DEFINE DATABASE test; DEFINE TABLE tb;", &owner, None).await? {
			res.result?;
		}
		let txn = ds.transaction(Read).await?;
		let db = txn.get_db_by_name("test", "test", None).await?.expect("test database");
		txn.cancel().await?;
		Ok((db.namespace_id, db.database_id))
	}

	fn stored_subscription(id: Uuid, node: Uuid) -> StoredSubscriptionDefinition {
		StoredSubscriptionDefinition {
			id,
			node,
			fields: StoredSubscriptionFields::Diff,
			what: ExprText::from_raw("tb"),
			cond: None,
			fetch: None,
			auth: None,
			session: None,
			vars: Default::default(),
			watermark: 0,
		}
	}

	async fn put_orphaned_subscription(
		ds: &Datastore,
		ns: crate::catalog::NamespaceId,
		db: crate::catalog::DatabaseId,
		node: Uuid,
		lq: Uuid,
	) -> Result<()> {
		let txn = ds.transaction(Write).await?;
		let table = TableName::from("tb");
		txn.replace_key(
			&SubscriptionKey {
				ns,
				db,
				tb: Cow::Borrowed(&table),
				lq,
			},
			&stored_subscription(lq, node),
		)
		.await?;
		txn.commit().await?;
		Ok(())
	}

	#[tokio::test]
	async fn validation_rewrites_a_missing_reverse_index() -> Result<()> {
		let ds = Datastore::new("memory").await?;
		let (ns, db) = define_table(&ds).await?;
		let node = Uuid::from_u128(7);
		let lq = Uuid::from_u128(8);
		put_orphaned_subscription(&ds, ns, db, node, lq).await?;

		let report = validate_reverse_indexes(&ds).await?;
		assert_eq!(report.reverse_missing, 1);
		assert_eq!(report.reverse_written, 1);

		let txn = ds.transaction(Read).await?;
		let reverse: Option<NodeLiveQuery> = txn
			.get_key(
				&NodeLiveQueryKey {
					nd: node,
					lq,
				},
				None,
			)
			.await?;
		assert_eq!(reverse.map(|x| (x.ns, x.db, x.tb)), Some((ns, db, TableName::from("tb"))));
		txn.cancel().await?;
		Ok(())
	}

	#[tokio::test]
	async fn dry_run_reports_and_apply_removes_a_dead_node_subscription() -> Result<()> {
		let ds = Datastore::new("memory").await?;
		let (ns, db) = define_table(&ds).await?;
		let node = Uuid::from_u128(17);
		let lq = Uuid::from_u128(18);
		put_orphaned_subscription(&ds, ns, db, node, lq).await?;

		let dry = repair_dead(&ds, false).await?;
		assert_eq!(dry.dead_subscriptions, 1);
		assert_eq!(dry.removed_subscriptions, 0);
		assert_eq!(dry.entries.len(), 1);

		let applied = repair_dead(&ds, true).await?;
		assert_eq!(applied.dead_subscriptions, 1);
		assert_eq!(applied.removed_subscriptions, 1);

		let txn = ds.transaction(Read).await?;
		let table = TableName::from("tb");
		let subscription: Option<StoredSubscriptionDefinition> = txn
			.get_key(
				&SubscriptionKey {
					ns,
					db,
					tb: Cow::Borrowed(&table),
					lq,
				},
				None,
			)
			.await?;
		assert!(subscription.is_none());
		txn.cancel().await?;
		Ok(())
	}
}
