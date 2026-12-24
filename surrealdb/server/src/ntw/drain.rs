use std::sync::Arc;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use http::{HeaderMap, StatusCode, header};
use serde::Serialize;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_iam::Role;

use super::AppState;
use super::error::Error;
use crate::rpc::RpcState;

const PATH: &str = "/_internal/drain";

pub(super) fn router() -> Router<Arc<RpcState>> {
	Router::new().route(PATH, get(status).post(start).delete(cancel))
}

pub(super) async fn admission(
	State(datastore): State<Arc<Datastore>>,
	request: Request,
	next: Next,
) -> Response {
	if datastore.is_draining() && !control_route(request.uri().path()) {
		return Error::Draining.into_response();
	}
	next.run(request).await
}

fn control_route(path: &str) -> bool {
	matches!(
		path,
		PATH | crate::live_peer::PATH
			| crate::ntw::catalog_mode::PATH
			| crate::ntw::capabilities_endpoint::PATH
			| "/ready"
			| "/health"
			| "/status"
			| "/metrics"
	)
}

/// Wraps the outermost response, including compression and trailing frames. See [`in_flight`].
///
/// [`in_flight`]: super::in_flight
pub(super) async fn track_http(
	State(ds): State<Arc<Datastore>>,
	request: Request,
	next: Next,
) -> Response {
	let path = request.uri().path();
	if path == PATH {
		return next.run(request).await;
	}
	let user_route = !control_route(path);
	super::in_flight::track(ds.drain_tracker(), user_route, request, next).await
}

/// What this node still has under way, as `/_internal/drain` answers it.
///
/// Every count is a number, except that `write_transactions_committing` is `null` when the
/// outcome of a commit was lost (its answer never came, or its caller went away): the write may
/// or may not have applied. `null` is unknown, not zero. It stays for the life of the process,
/// through a cancelled and restarted drain, and a restarted process counts from zero again.
#[derive(Serialize)]
struct DrainStatus {
	draining: bool,
	websockets: usize,
	pending_live: usize,
	http_in_flight: usize,
	write_transactions_open: usize,
	write_transactions_committing: Option<usize>,
	maintenance_tasks_in_flight: usize,
}

async fn status(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	State(rpc): State<Arc<RpcState>>,
	headers: HeaderMap,
) -> Result<Json<DrainStatus>, StatusCode> {
	authorize(&session, &headers)?;
	Ok(snapshot(&app, &rpc).await)
}

async fn start(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	State(rpc): State<Arc<RpcState>>,
	headers: HeaderMap,
) -> Result<Json<DrainStatus>, StatusCode> {
	authorize(&session, &headers)?;
	app.datastore.set_draining(true);
	Ok(snapshot(&app, &rpc).await)
}

async fn cancel(
	Extension(app): Extension<AppState>,
	Extension(session): Extension<Session>,
	State(rpc): State<Arc<RpcState>>,
	headers: HeaderMap,
) -> Result<Json<DrainStatus>, StatusCode> {
	authorize(&session, &headers)?;
	app.datastore.set_draining(false);
	Ok(snapshot(&app, &rpc).await)
}

fn authorize(session: &Session, headers: &HeaderMap) -> Result<(), StatusCode> {
	// SECURITY: Drain is a node-wide operation. No cookie or unauthenticated access.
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

async fn snapshot(app: &AppState, rpc: &RpcState) -> Json<DrainStatus> {
	let sockets = rpc.web_sockets.read().await.len();
	let work = app.datastore.drain_tracker().snapshot();
	Json(DrainStatus {
		draining: work.draining,
		websockets: sockets.max(work.websockets),
		http_in_flight: work.http,
		write_transactions_open: work.writers,
		write_transactions_committing: work.commits,
		maintenance_tasks_in_flight: work.maintenance,
		pending_live: app.datastore.pending_live_deliveries(),
	})
}

#[cfg(test)]
mod tests {
	use http::HeaderValue;

	use super::*;

	/// Operators tell an unknown commit outcome from none: the field stays, as `null`.
	#[test]
	fn an_unknown_commit_count_is_null_and_not_zero() {
		let status = |committing| {
			serde_json::to_value(DrainStatus {
				draining: true,
				websockets: 0,
				pending_live: 0,
				http_in_flight: 0,
				write_transactions_open: 0,
				write_transactions_committing: committing,
				maintenance_tasks_in_flight: 0,
			})
			.unwrap()
		};
		assert_eq!(
			status(None).get("write_transactions_committing"),
			Some(&serde_json::Value::Null)
		);
		assert_eq!(status(Some(0))["write_transactions_committing"], 0);
	}

	#[test]
	fn drain_requires_explicit_root_owner_credentials() {
		let mut headers = HeaderMap::new();
		assert_eq!(authorize(&Session::owner(), &headers), Err(StatusCode::UNAUTHORIZED));
		headers.insert(header::AUTHORIZATION, HeaderValue::from_static("Basic fixture"));
		assert_eq!(authorize(&Session::default(), &headers), Err(StatusCode::UNAUTHORIZED));
		assert_eq!(authorize(&Session::viewer(), &headers), Err(StatusCode::FORBIDDEN));
		assert_eq!(authorize(&Session::owner(), &headers), Ok(()));
		headers.insert(header::COOKIE, HeaderValue::from_static("fixture=1"));
		assert_eq!(authorize(&Session::owner(), &headers), Err(StatusCode::UNAUTHORIZED));
	}
}
