use surrealdb_types::{SqlFormat, ToSql, write_sql};

use crate::expr::Expr;
use crate::expr::statements::alter::AlterKind;

#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
/// Alters system-wide settings and maintenance operations.
///
/// Supported operations:
/// - `query_timeout`: set/drop a global query timeout which is enforced across queries. The value
///   is evaluated as a `Duration` expression at runtime.
/// - `compact`: runs a storage compaction across the entire datastore.
/// - `compatibility`: sets the compatibility level a database created without one takes. Databases
///   that already exist keep theirs.
/// - `quiesce_writes`: refuses every write commit until the lease lapses and answers once no write
///   of before the quiescence can still land. `[timeout, lease]`, each optional.
/// - `unquiesce`: releases a write quiescence now; idempotent.
pub struct AlterSystemStatement {
	/// Global query timeout alteration. `Set` evaluates an expression to a
	/// `Duration`; `Drop` clears the timeout; `None` leaves it unchanged.
	pub query_timeout: AlterKind<Expr>,
	/// When true, triggers a datastore-wide compaction.
	pub compact: bool,
	/// The store's default compatibility level for new databases.
	pub compatibility: Option<u8>,
	/// `QUIESCE WRITES [TIMEOUT t] [LEASE l]`: `[timeout, lease]` as literals.
	pub quiesce_writes: Option<(Option<std::time::Duration>, Option<std::time::Duration>)>,
	/// `UNQUIESCE`.
	pub unquiesce: bool,
}

impl AlterSystemStatement {
	/// Whether the statement holds only write-quiescence operations. Those write
	/// nothing through the statement's transaction — the barrier is the datastore's
	/// own in-memory state — so the statement runs in a read-only transaction: its
	/// commit is no write the quiescence itself would refuse, which a write
	/// transaction's would be.
	pub fn quiesce_only(&self) -> bool {
		(self.quiesce_writes.is_some() || self.unquiesce)
			&& matches!(self.query_timeout, AlterKind::None)
			&& !self.compact
			&& self.compatibility.is_none()
	}
}

impl ToSql for AlterSystemStatement {
	fn fmt_sql(&self, f: &mut String, fmt: SqlFormat) {
		write_sql!(f, fmt, "ALTER SYSTEM");
		match &self.query_timeout {
			AlterKind::None => {}
			AlterKind::Set(duration) => {
				write_sql!(f, fmt, " QUERY_TIMEOUT {}", duration);
			}
			AlterKind::Drop => {
				write_sql!(f, fmt, " DROP QUERY_TIMEOUT");
			}
		}
		if self.compact {
			write_sql!(f, fmt, " COMPACT");
		}
		if let Some(level) = self.compatibility {
			write_sql!(f, fmt, " COMPATIBILITY {level}");
		}
		if let Some((timeout, lease)) = &self.quiesce_writes {
			write_sql!(f, fmt, " QUIESCE WRITES");
			if let Some(timeout) = timeout {
				write_sql!(f, fmt, " TIMEOUT {}", crate::val::Duration(*timeout));
			}
			if let Some(lease) = lease {
				write_sql!(f, fmt, " LEASE {}", crate::val::Duration(*lease));
			}
		}
		if self.unquiesce {
			write_sql!(f, fmt, " UNQUIESCE");
		}
	}
}
