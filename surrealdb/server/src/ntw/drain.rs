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
	if datastore.is_draining()
		&& !matches!(
			request.uri().path(),
			PATH | crate::live_peer::PATH
				| crate::ntw::catalog_mode::PATH
				| crate::ntw::capabilities_endpoint::PATH
				| "/ready" | "/health"
				| "/status" | "/metrics"
		) {
		return Error::Draining.into_response();
	}
	next.run(request).await
}

#[derive(Serialize)]
struct DrainStatus {
	draining: bool,
	websockets: usize,
	pending_live: usize,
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
	Json(DrainStatus {
		draining: app.datastore.is_draining(),
		websockets: rpc.web_sockets.read().await.len(),
		pending_live: app.datastore.pending_live_deliveries(),
	})
}

#[cfg(test)]
mod tests {
	use http::HeaderValue;

	use super::*;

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
