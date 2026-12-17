use axum::routing::get;
use axum::{Extension, Json, Router};
use serde::Serialize;

use super::AppState;
use crate::cnf::{PKG_NAME, PKG_VERSION};

pub const PATH: &str = "/_internal/features";

pub fn router<S>() -> Router<S>
where
	S: Clone + Send + Sync + 'static,
{
	Router::new().route(PATH, get(handler))
}

/// What this binary supports beyond the upstream feature set, machine-readable
/// so dependents can gate their use of it: a build that does not answer this
/// route — anything before it existed — supports none of it. Separate from the
/// native-quota capability document, whose contract is pinned downstream.
#[derive(Serialize)]
struct Features {
	version: String,
	/// `auth::revoke_record` / `auth::revoke_subject` (false in this build), the close of the
	/// principal's sessions and live queries within seconds of the revocation
	/// committing, and the refusal of tokens issued at or before it.
	auth_revocation: bool,
	/// `/_internal/catalog-mode`: the runtime switch between the sole-writer
	/// and multi-writer readings of the catalog.
	catalog_mode: bool,
	/// `surreal fix` reads the storage backend's environment configuration —
	/// TiKV's mTLS paths among it — the way `surreal start` does.
	fix_environment_config: bool,
}

async fn handler(Extension(_state): Extension<AppState>) -> Json<Features> {
	Json(Features {
		version: format!("{PKG_NAME}-{}", *PKG_VERSION),
		auth_revocation: true,
		catalog_mode: true,
		fix_environment_config: true,
	})
}
