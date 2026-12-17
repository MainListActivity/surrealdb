//! `auth::revoke_record` / `auth::revoke_subject`: write an auth revocation
//! in the caller's transaction. The implementation and its authority rule
//! live in `fnc::auth_revoke`; here is the registry-facing shape, which the
//! planner reads to keep the call out of read-only transactions and
//! speculative replays.

use anyhow::Result;

use crate::err::EngineError;
use crate::exec::EvalContext;
use crate::exec::function::{ScalarFunction, Signature};
use crate::exec::ir::iface::Fallibility;
use crate::expr::Kind;
use crate::expr::logical::EffectSet;
use crate::fnc::args::FromArgs;
use crate::val::Value;

fn auth_revoke_effects() -> EffectSet {
	// Writes through the transaction (the revocation keys), reads the catalog
	// to resolve the database the revocation is scoped to, and reads the
	// clock for the revocation time a token's `iat` is later compared
	// against.
	EffectSet::WRITES_DATA.union(EffectSet::READS_CATALOG).union(EffectSet::CLOCK)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct AuthRevokeRecord;

impl ScalarFunction for AuthRevokeRecord {
	fn name(&self) -> &'static str {
		"auth::revoke_record"
	}

	fn fallibility(&self) -> Fallibility {
		Fallibility::DATA
	}

	fn effects(&self) -> EffectSet {
		auth_revoke_effects()
	}

	fn signature(&self) -> Signature {
		Signature::new().arg("record", Kind::Any).returns(Kind::Object)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for auth::revoke_record".to_string()
				))
			})?;
			let args = FromArgs::from_args("auth::revoke_record", args)?;
			crate::fnc::auth_revoke::revoke_record((frozen, opt), args).await
		})
	}
}

#[derive(Debug, Clone, Copy, Default)]
pub struct AuthRevokeSubject;

impl ScalarFunction for AuthRevokeSubject {
	fn name(&self) -> &'static str {
		"auth::revoke_subject"
	}

	fn fallibility(&self) -> Fallibility {
		Fallibility::DATA
	}

	fn effects(&self) -> EffectSet {
		auth_revoke_effects()
	}

	fn signature(&self) -> Signature {
		Signature::new()
			.arg("access", Kind::String)
			.arg("subject", Kind::String)
			.returns(Kind::Object)
	}

	fn is_pure(&self) -> bool {
		false
	}

	fn is_async(&self) -> bool {
		true
	}

	fn invoke(&self, _args: Vec<Value>) -> Result<Value> {
		Err(anyhow::anyhow!("Function '{}' requires async execution", self.name()))
	}

	fn invoke_async<'a>(
		&'a self,
		ctx: &'a EvalContext<'_>,
		args: Vec<Value>,
	) -> crate::exec::BoxFut<'a, Result<Value>> {
		Box::pin(async move {
			let frozen = ctx.exec_ctx.ctx();
			let opt = ctx.exec_ctx.options().ok_or_else(|| {
				anyhow::anyhow!(EngineError::Internal(
					"No options available for auth::revoke_subject".to_string()
				))
			})?;
			let args = FromArgs::from_args("auth::revoke_subject", args)?;
			crate::fnc::auth_revoke::revoke_subject((frozen, opt), args).await
		})
	}
}

/// The `auth::*` scalar builtins.
pub(super) const SCALARS: &[&dyn ScalarFunction] = &[&AuthRevokeRecord, &AuthRevokeSubject];
