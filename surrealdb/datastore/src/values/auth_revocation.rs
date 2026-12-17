//! Auth revocation state: the per-principal generation stored under `!ar` in
//! each database, the outbox entries stored under `!ro` at the root, and the
//! frontier stored under `!rv`.
//!
//! A revocation writes a fresh random generation beside the principal it
//! revokes, in the transaction that carries the business change. Sessions
//! stamped with an older generation — or with none — match the revocation and
//! their connections are closed; a session authenticated after it carries the
//! new generation and does not match, so revoking is idempotent across
//! pause/resume cycles and retried deliveries.
//!
//! The outbox exists for cross-node delivery only: connections never survive
//! the restart of the node that holds them, so entries are needed only for
//! nodes that are up and missed the push. They are time-ordered and pruned on
//! a short retention by the writer of each new revocation.

use revision::revisioned;
use surrealdb_kvs::impl_kv_value_revisioned;
use uuid::Uuid;

/// The revocation state of one principal within one database.
///
/// Keyed by the principal's canonical string (see the engine's
/// `iam::revocation`): `r:<record-sql>` for a record identity, or
/// `s:<access>:<subject>` for a JWT subject within one access method.
#[revisioned(revision = 1)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthRevocationState {
	/// The generation minted by the newest revocation of this principal.
	/// Random rather than sequential, so a rolled-back revocation cannot
	/// collide with a later one.
	pub generation: Uuid,
	/// When the newest revocation committed, in milliseconds since the UNIX
	/// epoch by the database host's clock. Tokens whose `iat` is not later
	/// than this time are refused at authentication.
	pub revoked_at_ms: u64,
	/// The revocation event that minted this generation, for idempotent
	/// delivery.
	pub revocation: Uuid,
}

impl_kv_value_revisioned!(AuthRevocationState);

/// One revocation event, queued at the root for cross-node delivery.
///
/// The key is a fresh time-ordered uuid, so a scan reads events in the order
/// they were written and a node's cursor is simply the last key it applied.
#[revisioned(revision = 1)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthRevocationFact {
	/// The revocation event id, which is also the outbox key's uuid.
	pub id: Uuid,
	/// The namespace and database the revocation is scoped to, by name as the
	/// session layer knows them. Connections in any other database never
	/// match, however the principal strings compare.
	pub ns: String,
	pub db: String,
	/// The canonical principal string, as in [`AuthRevocationState`].
	pub principal: String,
	/// The generation minted by this revocation.
	pub generation: Uuid,
	/// When the revocation committed, as in [`AuthRevocationState`].
	pub revoked_at_ms: u64,
}

impl_kv_value_revisioned!(AuthRevocationFact);

/// How long an outbox entry is kept. Entries exist only to reach nodes that
/// are up but missed the push; a node that restarts holds no connections older
/// than its boot, so nothing older than this can still be needed. One hour is
/// far beyond the heartbeat fallback's seconds-scale delivery.
pub const AUTH_REVOCATION_OUTBOX_RETENTION_MS: u64 = 60 * 60 * 1000;
