use std::sync::Arc;
use std::time::Duration;

use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use http::{HeaderMap, StatusCode, header};
use serde::Serialize;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_iam::Role;

use super::AppState;
use crate::rpc::RpcState;

pub(crate) const PATH: &str = "/_internal/catalog-mode";

pub(crate) fn router() -> Router<Arc<RpcState>> {
	Router::new().route(PATH, get(status).post(switch))
}

#[derive(Serialize)]
struct CatalogModeStatus {
	/// The effective reading transactions now open with: `true` the
	/// sole-writer one, `false` the multi-writer one.
	effective: bool,
	/// What the backend's startup configuration reported, once observed.
	boot: Option<bool>,
	/// The runtime override in force, or `None` where the startup
	/// configuration governs. A restart returns to the startup configuration.
	overridden: Option<bool>,
	/// How many transactions that trust a catalog epoch are still open.
	sole_epoch_open: usize,
	/// Whether the sole-writer reading has fully drained: no transaction that
	/// opened under it is still open.
	drained: bool,
}

async fn status(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	headers: HeaderMap,
) -> Result<Json<CatalogModeStatus>, StatusCode> {
	authorize(&session, &headers)?;
	Ok(Json(snapshot(&app.datastore)))
}

async fn switch(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	headers: HeaderMap,
	Json(request): Json<SwitchRequest>,
) -> Response {
	if let Err(code) = authorize(&session, &headers) {
		return code.into_response();
	}
	// The wait budget the switch may spend retrying a refused enable or
	// awaiting the drain of the reading being left, capped so a caller cannot
	// pin a connection open indefinitely. The blocker a stopped node leaves
	// expires within NODE_LIVENESS of its last heartbeat — tens of seconds —
	// so the cap is well above the worst legitimate wait.
	let budget = Duration::from_millis(request.wait_ms.unwrap_or(0).min(120_000));
	let started = std::time::Instant::now();
	loop {
		match app.datastore.set_catalog_mode(request.sole).await {
			Ok(()) => break,
			Err(error) => {
				let remaining = budget.checked_sub(started.elapsed());
				if request.sole && remaining.is_some_and(|left| left > Duration::ZERO) {
					tokio::time::sleep(Duration::from_millis(500)).await;
					continue;
				}
				let retry_after_seconds = app.datastore.catalog_mode_sole_blocker_seconds().await;
				return (
					StatusCode::CONFLICT,
					Json(SwitchRefusal {
						error: error.to_string(),
						retry_after_seconds,
					}),
				)
					.into_response();
			}
		}
	}
	if !request.sole {
		// Transactions already open finish under the sole-writer reading they
		// opened with; the switching script needs to know when the last of
		// them has closed before it may start a second writer.
		while app.datastore.sole_epoch_open() > 0 {
			let remaining = budget.checked_sub(started.elapsed());
			if !remaining.is_some_and(|left| left > Duration::ZERO) {
				break;
			}
			tokio::time::sleep(Duration::from_millis(100).min(remaining.unwrap_or_default())).await;
		}
	}
	Json(snapshot(&app.datastore)).into_response()
}

#[derive(serde::Deserialize)]
struct SwitchRequest {
	/// `true` switches to the sole-writer reading, `false` to the multi-writer
	/// one.
	sole: bool,
	/// How long the switch may wait for the reading being enabled to become
	/// permissible or the reading being left to drain, in milliseconds.
	wait_ms: Option<u64>,
}

#[derive(Serialize)]
struct SwitchRefusal {
	error: String,
	/// The seconds until the newest other live node's heartbeat expires: how
	/// long a retry is certain to keep being refused for if that node has
	/// already stopped. `None` where nothing forbids the switch any longer.
	retry_after_seconds: Option<u64>,
}

fn snapshot(datastore: &Datastore) -> CatalogModeStatus {
	let overridden = datastore.catalog_mode_override();
	let boot = datastore.catalog_mode_boot();
	let effective = overridden.or(boot).unwrap_or(false);
	let sole_epoch_open = datastore.sole_epoch_open();
	CatalogModeStatus {
		effective,
		boot,
		overridden,
		sole_epoch_open,
		drained: sole_epoch_open == 0,
	}
}

fn authorize(session: &Session, headers: &HeaderMap) -> Result<(), StatusCode> {
	// SECURITY: The catalog mode is a node-wide switch between consistency
	// readings. No cookie or unauthenticated access.
	if session.au.is_anon()
		|| !headers.contains_key(header::AUTHORIZATION)
		|| headers.contains_key(header::COOKIE)
	{
		return Err(StatusCode::UNAUTHORIZED);
	}
	if !session.au.is_root() || !session.au.has_role(Role::Owner) {
		return Err(StatusCode::FORBIDDEN);
	}
	Ok(())
}
