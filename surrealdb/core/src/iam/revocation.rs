//! Auth revocation: principal encoding, session stamping and the
//! authentication-time checks.
//!
//! A revocation is scoped to `(ns, db)` and names a principal by a canonical
//! string:
//!
//! - `r:<record-sql>` — a record identity, covering participant, employee and service record access
//!   sessions. `user:abc` renders one string however the holder authenticated, so a revocation
//!   matches credential sessions and token sessions of the same record alike.
//! - `s:<access>:<subject>` — a JWT subject within one access method, covering the `admin` access
//!   whose sessions carry no record id, and covering role changes of one method without touching
//!   the same subject's sessions of another.
//!
//! At authentication time the session is stamped with the generation of every
//! principal it can be matched by, and the revocation time is compared with
//! the token's `iat`: a token that cannot provably have been issued after the
//! revocation is refused. Generations are random, so a session authenticated
//! after the revocation carries the new generation and is neither refused nor
//! closed by late or duplicated deliveries of the old one.

use anyhow::Result;
use surrealdb_types::ToSql;

use crate::dbs::Session;
use crate::iam::Error as AuthError;
use crate::kvs::Datastore;
use crate::kvs::TransactionType::Read;
use crate::types::PublicValue;

/// The canonical principal string of a record identity.
pub fn record_principal(record_sql: &str) -> String {
	format!("r:{record_sql}")
}

/// The canonical principal string of a JWT subject within one access method.
pub fn subject_principal(access: &str, subject: &str) -> String {
	format!("s:{access}:{subject}")
}

/// The canonical principal string of a credential user within its level.
pub fn user_principal(user: &str) -> String {
	format!("u:{user}")
}

/// The principals `session` can be matched by: its record identity where it
/// has one, and its subject within its access method where the token carries
/// `sub`. Computed rather than stored, so a session re-authenticated as a
/// different principal answers for the new one only.
pub(crate) fn session_principals(session: &Session) -> Vec<String> {
	let mut out = Vec::new();
	if let Some(PublicValue::RecordId(rid)) = &session.rd {
		out.push(record_principal(&rid.to_sql()));
	}
	if let Some(access) = &session.ac
		&& let Some(sub) = session_token_subject(session)
	{
		out.push(subject_principal(access, &sub));
	}
	// A credential signin carries no access method: its token's `ID` claim
	// (the JWT claim names are upper-case) is the user name it authenticated
	// with, so the removal of that user answers for the session.
	if session.ac.is_none()
		&& let Some(PublicValue::Object(claims)) = &session.tk
		&& let Some(PublicValue::String(id)) = claims.get("ID")
	{
		out.push(user_principal(id));
	}
	out
}

/// The `sub` claim of the token the session carries, where it carries one.
fn session_token_subject(session: &Session) -> Option<String> {
	match &session.tk {
		Some(PublicValue::Object(claims)) => match claims.get("sub") {
			Some(PublicValue::String(sub)) => Some(sub.clone()),
			_ => None,
		},
		_ => None,
	}
}

/// What the token presented at authentication says about its issue time.
#[derive(Clone, Copy, Debug)]
pub(crate) enum IssueTime {
	/// The authentication is not token-bound — a credential signin, which is
	/// itself fresh proof. No revocation-time check applies; the revocation
	/// closes the existing sessions and the credential or status check
	/// refuses a re-signin the product has revoked.
	NotApplicable,
	/// The token carries no `iat`: nothing proves it was issued after any
	/// revocation, so a revocation of its principal refuses it.
	Missing,
	/// The token's `iat`, in seconds since the UNIX epoch by the issuer's
	/// clock.
	At(i64),
}

/// Stamp `session` with the revocation generations of its principals and
/// refuse the authentication where the token predates a revocation.
///
/// The comparison rejects `iat * 1000 <= revoked_at_ms`: a token is accepted
/// only when its whole one-second `iat` window begins after the revocation.
/// Both clocks are compared as they are — the issuer's for `iat`, the database
/// host's for the revocation — and a skewed issuer clock moves the boundary it
/// is compared against: an issuer lagging the database delays re-authentication
/// by its lag (a fresh token reads as issued before the revocation), and an
/// issuer leading it widens the window an old token is accepted in by its
/// lead. The deployment keeps both under NTP, where the skew is noise beside
/// the one-second granularity the comparison already rounds to.
pub(crate) async fn stamp_session(
	kvs: &Datastore,
	session: &mut Session,
	issue: IssueTime,
) -> Result<()> {
	session.auth_revocations.clear();
	let (Some(ns), Some(db)) = (session.ns.clone(), session.db.clone()) else {
		return Ok(());
	};
	let principals = session_principals(session);
	if principals.is_empty() {
		return Ok(());
	}
	let txn = kvs.transaction(Read).await?;
	let outcome = stamp_session_with(&txn, session, &ns, &db, &principals, issue).await;
	let _ = txn.cancel().await;
	outcome
}

async fn stamp_session_with(
	txn: &surrealdb_datastore::Transaction,
	session: &mut Session,
	ns: &str,
	db: &str,
	principals: &[String],
	issue: IssueTime,
) -> Result<()> {
	use crate::catalog::providers::{DatabaseProvider, NamespaceProvider};
	let ns_id = match txn.get_ns_by_name(ns, None).await? {
		Some(def) => def.namespace_id,
		// The namespace is gone: no revocation of it can exist, and the
		// authentication itself has worse problems than stamping.
		None => return Ok(()),
	};
	let db_id = match txn.get_db_by_name(ns, db, None).await? {
		Some(def) => def.database_id,
		None => return Ok(()),
	};
	for principal in principals {
		let Some(state) = txn.auth_revocation_state(ns_id, db_id, principal).await? else {
			continue;
		};
		let refuse = match issue {
			IssueTime::NotApplicable => false,
			IssueTime::Missing => true,
			// `iat` has one-second granularity: the token may have been issued
			// anywhere inside its second, so only a second beginning after the
			// revocation proves the token postdates it.
			IssueTime::At(iat) => iat.saturating_mul(1000) <= state.revoked_at_ms as i64,
		};
		if refuse {
			return Err(AuthError::InvalidAuth.into());
		}
		session.auth_revocations.push((principal.clone(), state.generation));
	}
	Ok(())
}

/// Whether the generations `session` was stamped with still are its
/// principals' generations, checked against a fresh snapshot without
/// re-stamping.
///
/// This is the registration-side half of the close-without-miss argument.
/// The scan of a committed revocation either runs while the session is
/// already visible on its connection — in which case it reads the final,
/// write-lock-protected stamped state and closes on a mismatch — or it ran
/// before the session appeared. In the second case this verification, made
/// after registration, reads a snapshot newer than the scan's, so a
/// revocation the scan could not have seen in the session is seen here. The
/// stamping itself must not be repeated: re-stamping would adopt the
/// revocation's new generation and launder a pre-revocation session into a
/// post-revocation one.
pub async fn verify_session_stamp(kvs: &Datastore, session: &Session) -> Result<bool> {
	let (Some(ns), Some(db)) = (session.ns.clone(), session.db.clone()) else {
		return Ok(true);
	};
	let principals = session_principals(session);
	if principals.is_empty() {
		return Ok(true);
	}
	use crate::catalog::providers::{DatabaseProvider, NamespaceProvider};
	let txn = kvs.transaction(Read).await?;
	let outcome = async {
		let ns_id = match txn.get_ns_by_name(&ns, None).await? {
			Some(def) => def.namespace_id,
			None => return Ok(true),
		};
		let db_id = match txn.get_db_by_name(&ns, &db, None).await? {
			Some(def) => def.database_id,
			None => return Ok(true),
		};
		for principal in &principals {
			let Some(state) = txn.auth_revocation_state(ns_id, db_id, principal).await? else {
				continue;
			};
			let stamped = session
				.auth_revocations
				.iter()
				.find(|(p, _)| p == principal)
				.map(|(_, generation)| *generation);
			if stamped != Some(state.generation) {
				return Ok(false);
			}
		}
		Ok(true)
	}
	.await;
	let _ = txn.cancel().await;
	outcome
}

/// Whether a live session matches a revocation fact and must be closed: the
/// fact's database is the session's, the principal is one of the session's,
/// and the generation the session was stamped with is not the revocation's —
/// including a session never stamped, which is what sessions predating the
/// feature look like. Scoped per database, so revoking a person in one
/// workspace never closes their connections in another.
pub fn session_matches_revocation(
	session: &Session,
	fact: &surrealdb_datastore::values::auth_revocation::AuthRevocationFact,
) -> bool {
	if session.ns.as_deref() != Some(fact.ns.as_str())
		|| session.db.as_deref() != Some(fact.db.as_str())
	{
		return false;
	}
	if !session_principals(session).iter().any(|p| p == &fact.principal) {
		return false;
	}
	let stamped = session
		.auth_revocations
		.iter()
		.find(|(principal, _)| principal == &fact.principal)
		.map(|(_, generation)| *generation);
	stamped != Some(fact.generation)
}

/// Whether `session` authenticated after the latest revocation of `principal`:
/// it carries the generation the store holds now.
///
/// [`session_matches_revocation`] compares with one fact. When a principal is
/// revoked twice, a replay of the first fact mismatches a session stamped by
/// the second, although that session postdates both. Only the store tells such
/// a session apart from one the replayed fact must close, so a match is
/// confirmed here before the connection is ended. A session without a stamp,
/// or a principal the store holds no state for, is never current.
pub async fn session_postdates_revocations(
	kvs: &Datastore,
	session: &Session,
	principal: &str,
) -> Result<bool> {
	use crate::catalog::providers::{DatabaseProvider, NamespaceProvider};
	let (Some(ns), Some(db)) = (session.ns.as_deref(), session.db.as_deref()) else {
		return Ok(false);
	};
	let Some(stamped) =
		session.auth_revocations.iter().find(|(p, _)| p == principal).map(|(_, g)| *g)
	else {
		return Ok(false);
	};
	let txn = kvs.transaction(Read).await?;
	let outcome = async {
		let Some(ns_def) = txn.get_ns_by_name(ns, None).await? else {
			return Ok(false);
		};
		let Some(db_def) = txn.get_db_by_name(ns, db, None).await? else {
			return Ok(false);
		};
		let state =
			txn.auth_revocation_state(ns_def.namespace_id, db_def.database_id, principal).await?;
		Ok(state.is_some_and(|state| state.generation == stamped))
	}
	.await;
	let _ = txn.cancel().await;
	outcome
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::dbs::Session;
	use crate::kvs::Datastore;
	use crate::kvs::TransactionType::Write;
	use crate::types::PublicValue;

	async fn datastore_with_schema() -> std::sync::Arc<Datastore> {
		let ds = Datastore::new("memory").await.unwrap();
		let owner = Session::owner().with_ns("test").with_db("test");
		ds.execute(
			r#"
			DEFINE ACCESS user ON DATABASE TYPE RECORD
				SIGNIN ( SELECT * FROM user WHERE name = $user AND crypto::argon2::compare(pass, $pass) )
				DURATION FOR SESSION 2h;
			CREATE user:one CONTENT { name: 'one', pass: crypto::argon2::generate('pass') };
			"#,
			&owner,
			None,
		)
		.await
		.unwrap();
		ds
	}

	/// Revoke `principal` in `test`/`test` through the same write path the
	/// builtin uses, answering the committed fact.
	async fn revoke(
		ds: &Datastore,
		principal: &str,
	) -> surrealdb_datastore::values::auth_revocation::AuthRevocationFact {
		use crate::catalog::providers::{DatabaseProvider, NamespaceProvider};
		let txn = ds.transaction(Write).await.unwrap();
		let ns_id = txn.get_ns_by_name("test", None).await.unwrap().unwrap().namespace_id;
		let db_id = txn.get_db_by_name("test", "test", None).await.unwrap().unwrap().database_id;
		let fact = txn
			.revoke_auth_principal(ns_id, db_id, "test", "test", principal, 1_700_000_000_000)
			.await
			.unwrap();
		txn.commit().await.unwrap();
		fact
	}

	fn record_session() -> Session {
		Session::for_record(
			"test",
			"test",
			"user",
			PublicValue::RecordId(surrealdb_types::RecordId::new("user", "one")),
		)
	}

	#[test]
	fn credential_session_principal_reads_the_uppercase_id_claim() {
		// The claims object a credential signin stores on the session spells
		// the JWT claims upper-case — `ID`, not `id`. A session built that way
		// must yield its user principal, or the removal of the user answers
		// for nothing.
		let session = Session {
			ns: Some("test".to_string()),
			db: Some("test".to_string()),
			tk: Some(PublicValue::Object(surrealdb_types::Object::from(
				std::collections::BTreeMap::from([(
					"ID",
					PublicValue::String("victim".to_string()),
				)]),
			))),
			..Session::default()
		};
		let principals = session_principals(&session);
		assert!(
			principals.contains(&user_principal("victim")),
			"credential session must yield u:victim, got {principals:?}"
		);
		// A root session carries no `ID`: no user principal.
		let root = Session::default();
		assert!(!session_principals(&root).iter().any(|p| p.starts_with("u:")));
	}

	#[test]
	fn principal_encoding() {
		assert_eq!(record_principal("user:abc"), "r:user:abc");
		assert_eq!(subject_principal("admin", "google|1"), "s:admin:google|1");
	}

	#[test]
	fn matching_is_scoped_and_generation_exact() {
		use surrealdb_datastore::values::auth_revocation::AuthRevocationFact;
		let fact = AuthRevocationFact {
			id: uuid::Uuid::now_v7(),
			ns: "test".to_string(),
			db: "test".to_string(),
			principal: record_principal("user:one"),
			generation: uuid::Uuid::now_v7(),
			revoked_at_ms: 0,
		};
		let mut session = record_session();
		// Never stamped: matches, since nothing proves the session postdates
		// the revocation.
		assert!(session_matches_revocation(&session, &fact));
		// Stamped with the revocation's own generation: does not match — this
		// is the pause/resume case, where a session authenticated after the
		// revocation must survive late or duplicate deliveries of it.
		session.auth_revocations.push((fact.principal.clone(), fact.generation));
		assert!(!session_matches_revocation(&session, &fact));
		// Stamped with an older generation: matches again.
		session.auth_revocations[0].1 = uuid::Uuid::now_v7();
		assert!(session_matches_revocation(&session, &fact));
		// Another database never matches, however the principal compares.
		session.auth_revocations.clear();
		session.db = Some("other".to_string());
		assert!(!session_matches_revocation(&session, &fact));
		// An unrelated principal never matches.
		session.db = Some("test".to_string());
		let other = AuthRevocationFact {
			principal: record_principal("user:two"),
			..fact
		};
		assert!(!session_matches_revocation(&session, &other));
	}

	#[tokio::test]
	async fn revoked_token_is_refused_by_iat_and_accepted_after() {
		let ds = datastore_with_schema().await;
		let principal = record_principal("user:one");
		let fact = revoke(&ds, &principal).await;
		let mut session = record_session();

		// iat inside the revocation's wall-clock past: refused. The state was
		// written at 1_700_000_000_000 ms.
		let before = (fact.revoked_at_ms / 1000) as i64;
		let outcome = stamp_session(&ds, &mut session, IssueTime::At(before)).await;
		assert!(outcome.is_err(), "a token not newer than the revocation is refused");

		// No iat at all: refused, since nothing proves the token postdates
		// the revocation.
		let outcome = stamp_session(&ds, &mut session, IssueTime::Missing).await;
		assert!(outcome.is_err());

		// iat provably after the revocation: accepted and stamped with the
		// revocation's generation, so the scan of that revocation does not
		// close the session.
		let after = (fact.revoked_at_ms / 1000) as i64 + 1;
		stamp_session(&ds, &mut session, IssueTime::At(after)).await.unwrap();
		assert_eq!(session.auth_revocations.len(), 1);
		assert!(!session_matches_revocation(&session, &fact));

		// A credential signin carries no token time: it is fresh proof in
		// itself, so the revocation time is no reason to refuse it.
		let mut credential = record_session();
		stamp_session(&ds, &mut credential, IssueTime::NotApplicable).await.unwrap();
		assert_eq!(credential.auth_revocations.len(), 1);
	}

	#[tokio::test]
	async fn registration_recheck_catches_a_revocation_the_scan_missed() {
		let ds = datastore_with_schema().await;
		// A session stamped before any revocation exists carries no stamp.
		let mut session = record_session();
		stamp_session(&ds, &mut session, IssueTime::NotApplicable).await.unwrap();
		assert!(session.auth_revocations.is_empty());
		// The revocation commits while the session is mid-registration; the
		// scan of it cannot see the session, so the registration-side check is
		// what must catch it.
		revoke(&ds, &record_principal("user:one")).await;
		assert_eq!(verify_session_stamp(&ds, &session).await.unwrap(), false);
	}

	#[tokio::test]
	async fn a_second_revocation_retargets_sessions_stamped_by_the_first() {
		let ds = datastore_with_schema().await;
		let principal = record_principal("user:one");
		let first = revoke(&ds, &principal).await;
		let mut session = record_session();
		stamp_session(&ds, &mut session, IssueTime::NotApplicable).await.unwrap();
		assert!(!session_matches_revocation(&session, &first));
		// The member is removed again after a resume: sessions the first
		// revocation spared are the second revocation's targets.
		let second = revoke(&ds, &principal).await;
		assert_ne!(first.generation, second.generation);
		assert!(session_matches_revocation(&session, &second));
		assert_eq!(verify_session_stamp(&ds, &session).await.unwrap(), false);
		assert_eq!(session_postdates_revocations(&ds, &session, &principal).await.unwrap(), false);
		// A session authenticated after both mismatches the first fact, but
		// the store still vouches for it.
		let mut renewed = record_session();
		stamp_session(&ds, &mut renewed, IssueTime::NotApplicable).await.unwrap();
		assert!(session_matches_revocation(&renewed, &first));
		assert_eq!(session_postdates_revocations(&ds, &renewed, &principal).await.unwrap(), true);
		// Nothing vouches for a session that carries no stamp.
		assert_eq!(
			session_postdates_revocations(&ds, &record_session(), &principal).await.unwrap(),
			false
		);
	}

	#[tokio::test]
	async fn builtin_writes_the_revocation_inside_the_callers_transaction() {
		let ds = datastore_with_schema().await;
		// A root owner may revoke both shapes of principal through the SQL
		// surface. The explicit transaction is the caller's shape anyway:
		// the revocation rides the business change's transaction, and a bare
		// `RETURN` is planned read-only — exactly as `sequence::nextval`
		// already requires a writing context.
		let owner = Session::owner().with_ns("test").with_db("test");
		let results = ds
			.execute(
				"BEGIN; RETURN auth::revoke_record('user:one'); RETURN auth::revoke_subject('admin', 'google|1'); COMMIT;",
				&owner,
				None,
			)
			.await
			.unwrap();
		for result in &results {
			assert!(result.result.is_ok(), "statement failed: {:?}", result.result);
		}
		let facts = ds.auth_revocation_outbox_scan(None).await.unwrap();
		assert_eq!(facts.len(), 2);
		assert_eq!(facts[0].principal, record_principal("user:one"));
		assert_eq!(facts[1].principal, subject_principal("admin", "google|1"));

		// A record principal may never revoke, however broad its table
		// permissions: the authority check is an engine rule, not a
		// permission clause.
		let record = record_session();
		let err =
			ds.execute("RETURN auth::revoke_record('user:two')", &record, None).await.unwrap();
		let failed = err.into_iter().any(|r| r.result.is_err());
		assert!(failed, "a record principal must not reach the revocation write");
	}

	#[tokio::test]
	async fn signin_stamps_the_session_through_the_real_path() {
		let ds = datastore_with_schema().await;
		revoke(&ds, &record_principal("user:one")).await;
		let mut session = Session::default();
		let mut vars = crate::types::PublicVariables::new();
		vars.insert("ns", "test");
		vars.insert("db", "test");
		vars.insert("ac", "user");
		vars.insert("user", "one");
		vars.insert("pass", "pass");
		crate::iam::signin::signin(&ds, &mut session, vars).await.expect("credential signin");
		assert_eq!(
			session.auth_revocations.len(),
			1,
			"the signin chokepoint stamps the session it issues"
		);
		assert_eq!(verify_session_stamp(&ds, &session).await.unwrap(), true);
	}

	#[tokio::test]
	async fn heartbeat_fallback_reaches_a_node_the_push_cannot() {
		// Two nodes of one store: the revoking node and a node its push never
		// reaches, modelled as another process — separate triggers, so no
		// broadcast crosses between them.
		let ds = datastore_with_schema().await;
		let peer = ds.fork_for_test_as_another_process(uuid::Uuid::new_v4());
		let mut peer_signals = peer.subscribe_auth_revocations();

		let fact = revoke(&ds, &record_principal("user:one")).await;

		// No fast-path signal crosses: the peer learns nothing by broadcast.
		assert!(peer_signals.try_recv().is_err());

		// The peer's heartbeat point-reads the frontier in its own transaction;
		// the change fires exactly one rescan signal.
		let txn = peer.transaction(Write).await.unwrap();
		peer.auth_revocation_heartbeat_check(&txn).await.unwrap();
		txn.commit().await.unwrap();
		let signal = peer_signals.try_recv().expect("the heartbeat observes the moved frontier");
		assert!(matches!(signal, surrealdb_datastore::triggers::AuthRevocationSignal::Rescan));

		// The rescan the signal asks for reads the committed fact.
		let facts = peer.auth_revocation_outbox_scan(None).await.unwrap();
		assert_eq!(facts.len(), 1);
		assert_eq!(facts[0].id, fact.id);
		assert_eq!(facts[0].generation, fact.generation);

		// A heartbeat over an unchanged frontier stays quiet: the fallback
		// costs one point read per heartbeat and nothing more.
		let txn = peer.transaction(Write).await.unwrap();
		peer.auth_revocation_heartbeat_check(&txn).await.unwrap();
		txn.commit().await.unwrap();
		assert!(peer_signals.try_recv().is_err());
	}

	#[tokio::test]
	async fn outbox_scan_orders_by_writing_and_pruning_drops_the_old() {
		let ds = datastore_with_schema().await;
		let one = revoke(&ds, &record_principal("user:one")).await;
		let two = revoke(&ds, &subject_principal("admin", "google|1")).await;
		let facts = ds.auth_revocation_outbox_scan(None).await.unwrap();
		assert_eq!(facts.len(), 2);
		assert_eq!(facts[0].id, one.id, "time-ordered keys scan in commit order");
		assert_eq!(facts[1].id, two.id);
		// The cursor resume reads strictly after the first fact.
		let rest = ds.auth_revocation_outbox_scan(Some(one.id)).await.unwrap();
		assert_eq!(rest.len(), 1);
		assert_eq!(rest[0].id, two.id);
	}

	#[tokio::test]
	async fn revocation_scans_isolate_databases() {
		let ds = datastore_with_schema().await;
		// `test/other` does not exist in this fixture; the point is the match
		// itself, which is scoped by name at the session layer.
		let fact = revoke(&ds, &record_principal("user:one")).await;
		let mut elsewhere = record_session();
		elsewhere.db = Some("other".to_string());
		assert!(!session_matches_revocation(&elsewhere, &fact));
	}

	fn uuidv7_at_ms(ms: u64) -> uuid::Uuid {
		let ts = uuid::Timestamp::from_unix(
			uuid::NoContext,
			ms / 1000,
			((ms % 1000) * 1_000_000) as u32,
		);
		uuid::Uuid::new_v7(ts)
	}

	#[tokio::test]
	async fn outbox_pruning_drops_expired_entries_and_frontier_stays_single_key() {
		use surrealdb_datastore::key::schema::{
			AuthRevocationFrontierKey, AuthRevocationOutboxKey,
		};
		use surrealdb_datastore::values::auth_revocation::{
			AUTH_REVOCATION_OUTBOX_RETENTION_MS, AuthRevocationFact,
		};
		use surrealdb_kvs::key::RawRange;

		let ds = datastore_with_schema().await;
		let now_ms = web_time::SystemTime::now()
			.duration_since(web_time::SystemTime::UNIX_EPOCH)
			.map(|d| d.as_millis() as u64)
			.unwrap();
		let old_ms = now_ms.saturating_sub(AUTH_REVOCATION_OUTBOX_RETENTION_MS + 60_000);
		let recent_ms = now_ms.saturating_sub(60_000);
		let old_id = uuidv7_at_ms(old_ms);
		let recent_id = uuidv7_at_ms(recent_ms);

		let txn = ds.transaction(Write).await.unwrap();
		for (id, ms, principal) in [(old_id, old_ms, "u:old"), (recent_id, recent_ms, "u:recent")] {
			let fact = AuthRevocationFact {
				id,
				ns: "test".to_string(),
				db: "test".to_string(),
				principal: principal.to_string(),
				generation: uuid::Uuid::now_v7(),
				revoked_at_ms: ms,
			};
			txn.set_key(
				&AuthRevocationOutboxKey {
					uid: id,
				},
				&fact,
			)
			.await
			.unwrap();
		}
		txn.commit().await.unwrap();

		let owner = Session::owner().with_ns("test").with_db("test");
		let results = ds
			.execute(
				"DEFINE USER doomed ON DATABASE PASSWORD 'secret' ROLES OWNER; REMOVE USER doomed ON DATABASE;",
				&owner,
				None,
			)
			.await
			.unwrap();
		for result in results {
			result.result.expect("DEFINE/REMOVE USER succeeded");
		}

		let facts = ds.auth_revocation_outbox_scan(None).await.unwrap();
		assert!(
			!facts.iter().any(|fact| fact.id == old_id),
			"expired outbox entry must be pruned on the next revocation write: {facts:?}"
		);
		assert!(
			facts.iter().any(|fact| fact.id == recent_id),
			"unexpired outbox entry must be kept: {facts:?}"
		);
		let doomed = facts
			.iter()
			.find(|fact| fact.principal == user_principal("doomed"))
			.expect("REMOVE USER writes a u:doomed outbox entry");

		let txn = ds.transaction(Read).await.unwrap();
		let keys = txn.keys_raw(RawRange::every_key(), 1000, 0, None).await.unwrap();
		let frontier_keys: Vec<_> = keys.into_iter().filter(|k| k.starts_with(b"/!rv")).collect();
		assert_eq!(frontier_keys.len(), 1, "frontier must remain a single key");
		let frontier = txn.get_key(&AuthRevocationFrontierKey {}, None).await.unwrap();
		txn.cancel().await.unwrap();
		assert_eq!(frontier, Some(doomed.id.as_bytes().to_vec()));
	}

	#[tokio::test]
	async fn remove_db_user_revokes_credential_session_on_peer_node() {
		let ds_a = datastore_with_schema().await;
		let ds_b = ds_a.fork_for_test_as_another_process(uuid::Uuid::new_v4());

		let owner = Session::owner().with_ns("test").with_db("test");
		let setup = ds_a
			.execute(
				"DEFINE USER victim ON DATABASE PASSWORD 'secret' ROLES OWNER; DEFINE USER bystander ON DATABASE PASSWORD 'secret' ROLES OWNER;",
				&owner,
				None,
			)
			.await
			.unwrap();
		for result in setup {
			result.result.expect("user setup succeeded");
		}

		let signin_user = |user: &'static str| {
			let mut vars = crate::types::PublicVariables::new();
			vars.insert("ns", "test");
			vars.insert("db", "test");
			vars.insert("user", user);
			vars.insert("pass", "secret");
			vars
		};
		let mut victim_session = Session::default();
		crate::iam::signin::signin(&ds_b, &mut victim_session, signin_user("victim"))
			.await
			.expect("victim signs in on peer");
		let mut bystander_session = Session::default();
		crate::iam::signin::signin(&ds_b, &mut bystander_session, signin_user("bystander"))
			.await
			.expect("bystander signs in on peer");
		assert!(session_principals(&victim_session).contains(&user_principal("victim")));
		assert!(session_principals(&bystander_session).contains(&user_principal("bystander")));
		assert_eq!(verify_session_stamp(&ds_b, &victim_session).await.unwrap(), true);
		assert_eq!(verify_session_stamp(&ds_b, &bystander_session).await.unwrap(), true);

		let mut local_signals = ds_a.subscribe_auth_revocations();
		let mut peer_signals = ds_b.subscribe_auth_revocations();

		let remove = ds_a.execute("REMOVE USER victim ON DATABASE;", &owner, None).await.unwrap();
		for result in remove {
			result.result.expect("REMOVE USER succeeded");
		}

		match local_signals.try_recv().expect("local node broadcasts revocation fact") {
			surrealdb_datastore::triggers::AuthRevocationSignal::Facts(facts) => {
				assert!(facts.iter().any(|f| {
					f.ns == "test" && f.db == "test" && f.principal == user_principal("victim")
				}));
			}
			other @ (surrealdb_datastore::triggers::AuthRevocationSignal::Rescan
			| surrealdb_datastore::triggers::AuthRevocationSignal::HeartbeatOk) => {
				panic!("expected Facts signal on local node, got {other:?}")
			}
		}
		assert!(peer_signals.try_recv().is_err(), "no broadcast crosses processes");

		let txn = ds_b.transaction(Write).await.unwrap();
		ds_b.auth_revocation_heartbeat_check(&txn).await.unwrap();
		txn.commit().await.unwrap();
		let signal = peer_signals.try_recv().expect("peer heartbeat observes moved frontier");
		assert!(matches!(signal, surrealdb_datastore::triggers::AuthRevocationSignal::Rescan));

		let facts = ds_b.auth_revocation_outbox_scan(None).await.unwrap();
		let victim_fact = facts
			.iter()
			.find(|f| f.principal == user_principal("victim"))
			.expect("peer reads victim revocation fact");
		assert!(session_matches_revocation(&victim_session, victim_fact));
		assert!(!session_matches_revocation(&bystander_session, victim_fact));
		assert_eq!(verify_session_stamp(&ds_b, &victim_session).await.unwrap(), false);
		assert_eq!(verify_session_stamp(&ds_b, &bystander_session).await.unwrap(), true);

		let mut retry_victim = Session::default();
		assert!(
			crate::iam::signin::signin(&ds_b, &mut retry_victim, signin_user("victim"))
				.await
				.is_err()
		);
		let mut retry_bystander = Session::default();
		assert!(
			crate::iam::signin::signin(&ds_b, &mut retry_bystander, signin_user("bystander"))
				.await
				.is_ok()
		);
	}
}
