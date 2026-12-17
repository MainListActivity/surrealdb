//! `auth::revoke_record` and `auth::revoke_subject`: write an auth revocation
//! in the caller's transaction.
//!
//! The functions are how the control plane revokes a principal inside the
//! transaction that carries the business change, so the two commit or roll
//! back together. Both require a root or database owner of the session's
//! namespace and database: a workspace administrator reaches them through the
//! backend, and no record principal can invoke them directly, however broad
//! the table permissions it holds are.

use anyhow::{Result, bail};
use surrealdb_types::ToSql;

use crate::ctx::FrozenContext;
use crate::dbs::Options;
use crate::expr::Error;
use crate::iam::Level;
use crate::val::Value;

/// Whether the caller may revoke principals in the session's namespace and
/// database: a root owner, or an owner of that database. A record principal
/// never qualifies, including one the schema's permissions otherwise trust.
fn check_revoke_authority(opt: &Options) -> Result<()> {
	let auth = opt.auth.as_ref();
	let scoped = match auth.level() {
		Level::Root => true,
		Level::Database(ns, db) => match opt.ns_db() {
			Ok((sns, sdb)) => ns.as_str() == sns && db.as_str() == sdb,
			Err(_) => false,
		},
		Level::No | Level::Namespace(_) | Level::Record(..) => false,
	};
	let allowed = auth.has_owner_role() && scoped;
	if !allowed {
		bail!(Error::InvalidFunctionArguments {
			name: "auth::revoke".to_string(),
			message: "requires a root or database owner".to_string(),
		});
	}
	Ok(())
}

async fn revoke((ctx, opt): (&FrozenContext, &Options), principal: String) -> Result<Value> {
	check_revoke_authority(opt)?;
	let (ns, db) = ctx.expect_ns_db_ids(opt).await?;
	let (ns_name, db_name) = opt.ns_db()?.to_owned();
	let now_ms = web_time::SystemTime::now()
		.duration_since(web_time::SystemTime::UNIX_EPOCH)
		.map(|d| d.as_millis() as u64)
		.unwrap_or(0);
	let txn = ctx.tx();
	let fact = txn.revoke_auth_principal(ns, db, ns_name, db_name, &principal, now_ms).await?;
	Ok(Value::from(
		[
			("id".to_string(), fact.id.to_string().into()),
			("principal".to_string(), fact.principal.clone().into()),
			("generation".to_string(), fact.generation.to_string().into()),
			("revoked_at".to_string(), (fact.revoked_at_ms as i64).into()),
		]
		.into_iter()
		.collect::<crate::val::Object>(),
	))
}

/// Revoke a record identity: `auth::revoke_record('user:abc')` closes and
/// refuses the sessions of that record in the session's database.
pub async fn revoke_record(
	(ctx, opt): (&FrozenContext, &Options),
	(record,): (Value,),
) -> Result<Value> {
	let sql = match record {
		Value::RecordId(rid) => rid.to_sql(),
		Value::String(s) => s.to_string(),
		Value::None
		| Value::Null
		| Value::Bool(_)
		| Value::Number(_)
		| Value::Duration(_)
		| Value::Datetime(_)
		| Value::Uuid(_)
		| Value::Array(_)
		| Value::Set(_)
		| Value::Object(_)
		| Value::Geometry(_)
		| Value::Bytes(_)
		| Value::Table(_)
		| Value::File(_)
		| Value::Regex(_)
		| Value::Range(_)
		| Value::Closure(_)
		| Value::Date(_)
		| Value::Time(_)
		| Value::Timestamp(_)
		| Value::Interval(_) => {
			bail!(Error::InvalidFunctionArguments {
				name: "auth::revoke_record".to_string(),
				message: "expects a record id".to_string(),
			})
		}
	};
	revoke((ctx, opt), crate::iam::revocation::record_principal(&sql)).await
}

/// Revoke a JWT subject within one access method:
/// `auth::revoke_subject('admin', 'google|123')` closes and refuses the
/// sessions that subject holds through that access method in the session's
/// database.
pub async fn revoke_subject(
	(ctx, opt): (&FrozenContext, &Options),
	(access, subject): (String, String),
) -> Result<Value> {
	revoke((ctx, opt), crate::iam::revocation::subject_principal(&access, &subject)).await
}
