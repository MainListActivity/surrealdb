use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use http::{HeaderMap, StatusCode, header};
use http_body::{Body as HttpBody, Frame, SizeHint};
use serde::Serialize;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::{Datastore, DrainPermit};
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

// Wrap the outermost response, including compression and trailing frames. Dropping a
// handler future or body releases the same permit; headers alone do not complete it.
pub(super) async fn track_http(
	State(ds): State<Arc<Datastore>>,
	request: Request,
	next: Next,
) -> Response {
	let path = request.uri().path();
	if path == PATH {
		return next.run(request).await;
	}
	let permit = ds.drain_tracker().http(!control_route(path));
	let response = next.run(request).await;
	response.map(|body| Body::new(TrackedBody::new(body, permit)))
}

struct TrackedBody {
	body: Body,
	permit: Option<DrainPermit>,
}

impl TrackedBody {
	fn new(body: Body, permit: DrainPermit) -> Self {
		let permit = (!body.is_end_stream()).then_some(permit);
		Self {
			body,
			permit,
		}
	}
}

impl HttpBody for TrackedBody {
	type Data = Bytes;
	type Error = axum::Error;

	fn poll_frame(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
		let frame = Pin::new(&mut self.body).poll_frame(cx);
		if matches!(&frame, Poll::Ready(None | Some(Err(_)))) || self.body.is_end_stream() {
			self.permit.take();
		}
		frame
	}

	fn is_end_stream(&self) -> bool {
		self.body.is_end_stream()
	}

	fn size_hint(&self) -> SizeHint {
		self.body.size_hint()
	}
}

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

	#[tokio::test]
	async fn streaming_response_is_counted_through_eof_and_disconnect() {
		use std::future::poll_fn;

		use surrealdb_core::kvs::DrainTracker;
		let tracker = Arc::new(DrainTracker::default());
		let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(2);
		let body = Body::from_stream(futures::stream::unfold(rx, |mut rx| async move {
			rx.recv().await.map(|frame| (frame, rx))
		}));
		let mut body = TrackedBody::new(body, tracker.http(true));
		tx.send(Ok(Bytes::from_static(b"first"))).await.unwrap();
		let first = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
			.await
			.unwrap()
			.unwrap()
			.into_data()
			.unwrap();
		assert_eq!(first.as_ref(), b"first");
		assert_eq!(tracker.snapshot().http, 1);
		drop(tx);
		assert!(poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await.is_none());
		assert_eq!(tracker.snapshot().http, 0);
		let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
		let pending = TrackedBody::new(body, tracker.http(true));
		assert_eq!(tracker.snapshot().http, 1);
		drop(pending);
		assert_eq!(tracker.snapshot().http, 0);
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
