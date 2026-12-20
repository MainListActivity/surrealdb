//! Auth revocation writes and reads.
//!
//! A revocation is written by `auth::revoke_record` / `auth::revoke_subject` inside the transaction
//! that carries the business change (the member's `disabled_at`, the employee's
//! status, the credential rotation), so the two commit or roll back together.
//! Each revocation mints a fresh random generation beside the principal, queues
//! one time-ordered outbox entry at the root for cross-node delivery, and
//! blind-writes the frontier — the dirty flag a heartbeat reads to learn that
//! something changed.
//!
//! Ordinary read and write transactions never touch these keys. The per
//! revocation cost is bounded by the number of principals revoked plus the
//! outbox prune, which visits entries older than the retention only.

use anyhow::Result;
use surrealdb_catalog::{DatabaseId, NamespaceId};
use surrealdb_kvs::Direction;
use surrealdb_kvs::key::{KVKey, Resumable};
use uuid::Uuid;

use crate::key::schema::{
	AuthRevocationFrontierKey, AuthRevocationKey, AuthRevocationOutboxKey,
	AuthRevocationOutboxPrefix,
};
use crate::tx::Transaction;
use crate::values::auth_revocation::{
	AUTH_REVOCATION_OUTBOX_RETENTION_MS, AuthRevocationFact, AuthRevocationState,
};

impl Transaction {
	/// The revocation state of `principal` within `(ns, db)`, or `None` when
	/// the principal has never been revoked. Read at authentication time only.
	pub async fn auth_revocation_state(
		&self,
		ns: NamespaceId,
		db: DatabaseId,
		principal: &str,
	) -> Result<Option<AuthRevocationState>> {
		let key = AuthRevocationKey {
			ns,
			db,
			principal: std::borrow::Cow::Borrowed(principal),
		};
		self.get_key(&key, None).await
	}

	/// The frontier as it stands in this transaction's snapshot.
	pub async fn auth_revocation_frontier(&self) -> Result<Option<Uuid>> {
		Ok(self
			.get_key(&AuthRevocationFrontierKey {}, None)
			.await?
			.and_then(|bytes| Uuid::from_slice(&bytes).ok()))
	}

	/// The outbox entries after `after` (exclusive), in write order.
	///
	/// Bounded by the outbox's retention, which writers enforce: this scan is
	/// the heartbeat fallback's one detail read per detected change, never a
	/// periodic cost.
	pub async fn auth_revocation_outbox_after(
		&self,
		after: Option<Uuid>,
	) -> Result<Vec<AuthRevocationFact>> {
		let prefix = AuthRevocationOutboxPrefix {};
		let mut range = prefix.range()?;
		if let Some(after) = after {
			let key = AuthRevocationOutboxKey {
				uid: after,
			};
			let encoded = key.encode_key()?;
			range = range.resume_after(encoded.as_ref(), Direction::Forward);
		}
		let rows = self.getr::<AuthRevocationFact>(range, None).await?;
		Ok(rows.into_iter().map(|(_, fact)| fact).collect())
	}

	/// Revoke `principal` within `(ns, db)`: mint a fresh generation beside
	/// the principal, queue the fact at the root, advance the frontier, and
	/// prune the outbox behind the retention. The fact is remembered in the
	/// transaction and published once the commit lands, so a rolled-back
	/// revocation never reaches a connection.
	///
	/// `ns_name` and `db_name` are the names the session layer knows, which is
	/// what connections are matched by; they are carried in the fact rather
	/// than resolved again by every receiver.
	pub async fn revoke_auth_principal(
		&self,
		ns: NamespaceId,
		db: DatabaseId,
		ns_name: &str,
		db_name: &str,
		principal: &str,
		revoked_at_ms: u64,
	) -> Result<AuthRevocationFact> {
		let id = Uuid::now_v7();
		let generation = Uuid::now_v7();
		let state = AuthRevocationState {
			generation,
			revoked_at_ms,
			revocation: id,
		};
		let state_key = AuthRevocationKey {
			ns,
			db,
			principal: std::borrow::Cow::Borrowed(principal),
		};
		self.set_key(&state_key, &state).await?;
		let fact = AuthRevocationFact {
			id,
			ns: ns_name.to_owned(),
			db: db_name.to_owned(),
			principal: principal.to_owned(),
			generation,
			revoked_at_ms,
		};
		let outbox_key = AuthRevocationOutboxKey {
			uid: id,
		};
		self.prune_auth_revocation_outbox(revoked_at_ms).await?;
		self.set_key(&outbox_key, &fact).await?;
		self.set_key(&AuthRevocationFrontierKey {}, &id.as_bytes().to_vec()).await?;
		self.trigger_auth_revocation.store(true, std::sync::atomic::Ordering::Relaxed);
		self.pending_auth_revocations.lock().push(fact.clone());
		Ok(fact)
	}

	/// Write the revocation a database-user deletion implies, in the same
	/// transaction: the credential's removal and the fact enforcing it share
	/// one fate, however the deletion was reached. The fact carries the
	/// catalog names because session matching compares against what sessions
	/// spell; the ids the key carries are resolved against the catalog the
	/// transaction already reads.
	pub async fn revoke_db_user_credential(
		&self,
		ns: crate::catalog::NamespaceId,
		db: crate::catalog::DatabaseId,
		user: &str,
	) -> Result<()> {
		// The name resolution reads the catalog at write time — a runtime load
		// the storage layer makes, not a compilation input, so it is declared
		// unsealed the way `layout_tb`'s reads are. A program running sealed
		// (the speculative pass of a removal statement) reaches this hook the
		// same as the real pass; both write into their own transaction and only
		// the real one commits.
		crate::catalog_reads::sealed(false, self.revoke_db_user_credential_body(ns, db, user)).await
	}

	async fn revoke_db_user_credential_body(
		&self,
		ns: crate::catalog::NamespaceId,
		db: crate::catalog::DatabaseId,
		user: &str,
	) -> Result<()> {
		let Some(ns_def) = crate::catalog::providers::NamespaceProvider::all_ns(self, None)
			.await?
			.iter()
			.find(|def| def.namespace_id == ns)
			.cloned()
		else {
			// The namespace is gone in the same transaction — its databases
			// and sessions go with it, so there is nothing left to enforce.
			return Ok(());
		};
		let Some(db_def) = crate::catalog::providers::DatabaseProvider::all_db(self, ns, None)
			.await?
			.iter()
			.find(|def| def.database_id == db)
			.cloned()
		else {
			return Ok(());
		};
		let now_ms = web_time::SystemTime::now()
			.duration_since(web_time::SystemTime::UNIX_EPOCH)
			.map(|d| d.as_millis() as u64)
			.unwrap_or(0);
		let principal = format!("u:{user}");
		self.revoke_auth_principal(ns, db, &ns_def.name, &db_def.name, &principal, now_ms).await?;
		Ok(())
	}

	/// Delete the outbox entries older than the retention. Bounded by the
	/// number of expired entries, which the retention caps regardless of how
	/// many revocations accumulate: every write prunes what its own clock
	/// says is old, so the range cannot grow without bound.
	async fn prune_auth_revocation_outbox(&self, now_ms: u64) -> Result<()> {
		let cutoff = now_ms.saturating_sub(AUTH_REVOCATION_OUTBOX_RETENTION_MS);
		let prefix = AuthRevocationOutboxPrefix {};
		let range = prefix.range()?;
		let rows = self.getr::<AuthRevocationFact>(range, None).await?;
		for (key, fact) in rows {
			let (secs, nanos) = fact.id.get_timestamp().map(|ts| ts.to_unix()).unwrap_or((0, 0));
			let written_ms = secs.saturating_mul(1000) + u64::from(nanos) / 1_000_000;
			if written_ms < cutoff {
				self.del(key.as_slice().into()).await?;
			}
		}
		Ok(())
	}
}
