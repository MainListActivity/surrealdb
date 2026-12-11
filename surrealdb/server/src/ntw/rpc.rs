use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, State};
use axum::response::IntoResponse;
use axum::routing::options;
use axum::{Extension, Router};
use axum_extra::TypedHeader;
use axum_extra::headers::Header;
use bytes::Bytes;
use http::HeaderMap;
use http::header::SEC_WEBSOCKET_PROTOCOL;
use surrealdb_core::dbs::Session;
use surrealdb_core::kvs::Datastore;
use surrealdb_core::mem::RefusalSite;
use surrealdb_core::rpc::format::{Format, PROTOCOLS};
use surrealdb_rpc::DbResponse;

use surrealdb_rpc::capabilities::RouteTarget;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::request_id::RequestId;
use uuid::Uuid;

use super::AppState;
use super::error::ResponseError;
use super::headers::{Accept, ContentType, SurrealId};
use crate::cnf;
use crate::cnf::HTTP_MAX_RPC_BODY_SIZE;
use crate::ntw::error::Error as NetError;
use crate::rpc::RpcState;

use crate::rpc::format::HttpFormat;
use crate::rpc::socket::{RpcSocket, RpcUpgrade};
use crate::rpc::websocket::Websocket;

/// Aggregation window for the missing-protocol warning: a client that never
/// sets the header connects several times a minute in production, and each
/// connection used to log three lines.
const PROTOCOL_WARN_WINDOW: Duration = Duration::from_secs(300);

static PROTOCOL_WARN_GATE: Mutex<ProtocolWarnGate> = Mutex::new(ProtocolWarnGate::new());

/// Time-windowed aggregation for one repeated warning class. `hit` returns
/// `Some(suppressed)` exactly once per window — on the first hit of a fresh
/// window — carrying the number of hits swallowed during the window that just
/// ended; every other hit returns `None` and stays silent. The lock is a
/// std mutex because the critical section is a few integer compares and never
/// crosses an await.
struct ProtocolWarnGate {
	window_start: Option<web_time::Instant>,
	suppressed: u64,
}

impl ProtocolWarnGate {
	const fn new() -> Self {
		Self {
			window_start: None,
			suppressed: 0,
		}
	}

	fn hit(&mut self, now: web_time::Instant) -> Option<u64> {
		match self.window_start {
			Some(start) if now.duration_since(start) < PROTOCOL_WARN_WINDOW => {
				self.suppressed += 1;
				None
			}
			_ => {
				let suppressed = self.suppressed;
				self.window_start = Some(now);
				self.suppressed = 0;
				Some(suppressed)
			}
		}
	}
}


pub fn router() -> Router<Arc<RpcState>> {
	Router::new()
		.route("/rpc", options(|| async {}).get(get_handler).post(post_handler))
		.route_layer(DefaultBodyLimit::disable())
		.layer(RequestBodyLimitLayer::new(*HTTP_MAX_RPC_BODY_SIZE))
}

async fn get_handler(
	ws: RpcUpgrade,
	Extension(state): Extension<AppState>,
	Extension(id): Extension<RequestId>,
	Extension(mut session): Extension<Session>,
	cookie_policy: Option<Extension<super::auth::CookiePolicy>>,
	State(rpc_state): State<Arc<RpcState>>,
	headers: HeaderMap,
) -> Result<impl IntoResponse, impl IntoResponse> {
	// Get the datastore reference
	let db = &state.datastore;
	// Check if capabilities allow querying the requested HTTP route
	if !db.allows_http_route(&RouteTarget::Rpc) {
		warn!("Capabilities denied HTTP route request attempt, target: '{}'", &RouteTarget::Rpc);
		return Err(NetError::ForbiddenRoute(RouteTarget::Rpc.to_string()));
	}
	// Enforce the configured origin allow-list on WebSocket upgrades from
	// browsers or requests carrying an explicit Origin header.
	if let Some(Extension(cookie_policy)) = cookie_policy
		&& !cookie_policy.origins.is_empty()
		&& !cookie_policy.origins.iter().any(|o| o.as_bytes() == b"*")
	{
		let gate = super::auth::browser_origin_allowed(&headers, &cookie_policy.origins);
		if gate == super::auth::Gate::Denied
			|| (gate == super::auth::Gate::NotBrowser && headers.contains_key(http::header::ORIGIN))
		{
			return Err(NetError::ForbiddenOrigin);
		}
	}
	// Check that a valid header has been specified
	if headers.get(SEC_WEBSOCKET_PROTOCOL).is_none() {
		// Clients that never set the protocol header hit this on every
		// connection, so the warning is aggregated over a time window: the
		// first hit in a window logs one line carrying the number of hits
		// suppressed during the window before it, and the rest of the window
		// stays silent. No peer addresses or query content are recorded.
		let suppressed = PROTOCOL_WARN_GATE
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner())
			.hit(web_time::Instant::now());
		if let Some(suppressed) = suppressed {
			warn!(
				"A connection was made without a specified protocol; automatic inference of the protocol format is deprecated since SurrealDB 2.0 and will be removed in SurrealDB 3.0, upgrade clients to specify the connection format ({suppressed} further occurrences suppressed in the last {}s)",
				PROTOCOL_WARN_WINDOW.as_secs(),
			);
		}
	}
	// Check if there is a connection id header specified
	let id = match headers.get(SurrealId::name()) {
		// Use the specific SurrealDB id header when provided
		Some(id) => {
			match id.to_str() {
				Ok(id) => {
					// Attempt to parse the request id as a UUID
					match Uuid::from_str(id) {
						// The specified request id was a valid UUID
						Ok(id) => id,
						// The specified request id was not a UUID
						Err(_) => return Err(NetError::Request),
					}
				}
				Err(_) => return Err(NetError::Request),
			}
		}
		// Otherwise, use the generic WebSocket connection id header
		None => match id.header_value().is_empty() {
			// No request id was specified so create a new id
			true => Uuid::new_v4(),
			// A request id was specified to try to parse it
			false => match id.header_value().to_str() {
				// Attempt to parse the request id as a UUID
				Ok(id) => match Uuid::from_str(id) {
					// The specified request id was a valid UUID
					Ok(id) => id,
					// The specified request id was not a UUID
					Err(_) => return Err(NetError::Request),
				},
				// The request id contained invalid characters
				Err(_) => return Err(NetError::Request),
			},
		},
	};
	// This session supports live queries
	session.rt = true;
	// Store the connection id in session
	session.id = Some(id);
	// Check if a connection with this id already exists
	if rpc_state.web_sockets.read().await.contains_key(&id) {
		return Err(NetError::Request);
	}
	// The WebSocket's limits and buffers
	let config = WebSocketConfig::default()
		// The largest frame accepted, to prevent oversized frames
		.max_frame_size(Some(*cnf::WEBSOCKET_MAX_MESSAGE_SIZE))
		// The largest message accepted, to prevent memory exhaustion
		.max_message_size(Some(*cnf::WEBSOCKET_MAX_MESSAGE_SIZE))
		// The read buffer for incoming data
		.read_buffer_size(*cnf::WEBSOCKET_READ_BUFFER_SIZE)
		// The write buffer for outgoing data
		.write_buffer_size(*cnf::WEBSOCKET_WRITE_BUFFER_SIZE)
		// The write buffer past which backpressure applies
		.max_write_buffer_size(*cnf::WEBSOCKET_MAX_WRITE_BUFFER_SIZE);
	// Now let's upgrade the WebSocket connection
	Ok(ws
		// Set the potential WebSocket protocols (JSON, CBOR, etc.)
		.protocols(PROTOCOLS)
		// Handle the WebSocket upgrade and process messages
		.on_upgrade(
			config,
			// Handle WebSocket upgrade failures with appropriate logging
			|err| warn!("Failed to upgrade WebSocket connection: {err}"),
			move |socket| {
				handle_socket(Arc::clone(&state.datastore), rpc_state, socket, session, id)
			},
		))
}

async fn handle_socket(
	datastore: Arc<Datastore>,
	state: Arc<RpcState>,
	ws: RpcSocket,
	session: Session,
	id: Uuid,
) {
	// Check if there is a WebSocket protocol specified
	let format = match ws.protocol().and_then(|h| h.to_str().ok()) {
		// Any selected protocol will always be a valid value
		Some(protocol) => protocol.into(),
		// No protocol format was specified
		_ => Format::Json,
	};
	// Serve the socket connection requests
	Websocket::serve(id, ws, format, session, datastore, state).await;
}

async fn post_handler(
	Extension(state): Extension<AppState>,
	Extension(session): Extension<Session>,
	State(rpc_state): State<Arc<RpcState>>,
	accept: Option<TypedHeader<Accept>>,
	TypedHeader(content_type): TypedHeader<ContentType>,
	body: Bytes,
) -> Result<impl IntoResponse, ResponseError> {
	// Get the datastore reference
	let db = &state.datastore;
	// Check if capabilities allow querying the requested HTTP route
	if !db.allows_http_route(&RouteTarget::Rpc) {
		warn!("Capabilities denied HTTP route request attempt, target: '{}'", &RouteTarget::Rpc);
		return Err(NetError::ForbiddenRoute(RouteTarget::Rpc.to_string()).into());
	}

	let rec_limit = db.parser_config().max_object_parsing_depth as usize;
	// Get the input format from the Content-Type header
	let in_fmt: Format = (&content_type).into();
	// Check that the input format is a valid format
	if matches!(in_fmt, Format::Unsupported) {
		return Err(NetError::InvalidType.into());
	}
	// Get the output format from the Accept header
	let out: Option<Format> = accept.as_deref().map(Into::into);
	// Check that the input format and the output format match. A shaped response answers a
	// CBOR request: shaped is CBOR with result rows as shaped blocks.
	if let Some(out) = out
		&& in_fmt != out
		&& !matches!(
			(in_fmt, out),
			(Format::Cbor, Format::Cbor2 | Format::Shaped)
				| (Format::Cbor2, Format::Cbor2 | Format::Shaped)
		) {
		return Err(NetError::InvalidType.into());
	}
	let out_fmt = out.unwrap_or(in_fmt);
	// Check to see available memory
	if crate::ntw::memory_guard::admit(RefusalSite::Http).is_some() {
		return Err(NetError::ServerOverloaded.into());
	}
	// Parse the HTTP request body
	let req = in_fmt.req_http(body, rec_limit)?;
	// Echo back the request id and client-supplied session id (if any) so
	// HTTP responses match the WebSocket convention.
	let req_id = req.id;
	let client_session: Option<Uuid> = req.session_id.map(Into::into);
	// The shared transport answers this request in `out_fmt`.
	let res = surrealdb_core::rpc::with_response_format(
		out_fmt.row_format(),
		rpc_state.http.handle(
			session,
			req.txn.map(Into::into),
			client_session,
			req.method,
			req.params,
		),
	)
	.await;
	let db_response = match res {
		Ok(result) => DbResponse::success(req_id, client_session, result),
		Err(err) => DbResponse::failure(req_id, client_session, err),
	};
	Ok(out_fmt.res_http(db_response)?)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn first_hit_logs_immediately() {
		let mut gate = ProtocolWarnGate::new();
		let now = web_time::Instant::now();
		assert_eq!(gate.hit(now), Some(0));
	}

	#[test]
	fn hits_inside_window_are_suppressed_and_counted() {
		let mut gate = ProtocolWarnGate::new();
		let start = web_time::Instant::now();
		assert_eq!(gate.hit(start), Some(0));
		for i in 1..=4 {
			let at = start + Duration::from_secs(i * 10);
			assert_eq!(gate.hit(at), None);
		}
		// The first hit of the next window reports the four swallowed hits.
		let at = start + PROTOCOL_WARN_WINDOW + Duration::from_secs(1);
		assert_eq!(gate.hit(at), Some(4));
		// The new window starts clean.
		assert_eq!(gate.hit(at + Duration::from_secs(1)), None);
	}

	#[test]
	fn sparse_hits_log_every_window_without_carryover() {
		let mut gate = ProtocolWarnGate::new();
		let start = web_time::Instant::now();
		assert_eq!(gate.hit(start), Some(0));
		// One hit per window: every hit is the first of a fresh window and
		// therefore logs, with nothing suppressed.
		let mut at = start;
		for _ in 0..5 {
			at = at + PROTOCOL_WARN_WINDOW + Duration::from_secs(1);
			assert_eq!(gate.hit(at), Some(0));
		}
	}
}
