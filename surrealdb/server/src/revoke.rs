//! Cluster-wide enforcement of auth revocations.
//!
//! A revocation commits inside the transaction that carries the business
//! change (see `auth::revoke_record` / `auth::revoke_subject`). Enforcement
//! here is three-layered, fastest first:
//!
//! - **Push**: the committing process's broadcast carries the facts to this node, which closes the
//!   matching connections and forwards the facts to every live peer over `POST
//!   /_internal/auth-revoke/v1`.
//! - **Heartbeat fallback**: each node's membership heartbeat point-reads the frontier key in the
//!   same transaction; a change signals a rescan of the outbox. A node the push never reached
//!   therefore converges within one heartbeat interval without any polling loop — the point read
//!   rides the heartbeat the node writes anyway.
//! - **Failsafe**: a successful heartbeat commit proves the node can reach the shared store. When
//!   no heartbeat has committed for `SURREAL_AUTH_REVOCATION_FAILSAFE` (default 9s — three refresh
//!   intervals), the node cannot learn of revocations, so it closes every user connection rather
//!   than serve sessions it can no longer vouch for.
//!
//! Closing a connection cancels its in-flight and streaming queries, and its
//! LIVE queries die with the connection's teardown, so nothing the revoked
//! principal was receiving keeps flowing. The worst-case time from revocation
//! commit to close is the failsafe bound; the expected case is the push's
//! sub-second delivery, and a fully partitioned node self-closes within the
//! failsafe window.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Result, anyhow};
use axum::Router;
use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, close_code};
use axum::extract::{Extension, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::post;
use serde_json::json;
use surrealdb_catalog::providers::NodeProvider;
use surrealdb_core::iam::revocation::{session_matches_revocation, session_postdates_revocations};
use surrealdb_core::kvs::Datastore;
use surrealdb_datastore::triggers::AuthRevocationSignal;
use surrealdb_datastore::values::auth_revocation::AuthRevocationFact;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::ntw::AppState;
use crate::rpc::RpcState;

pub(crate) const PATH: &str = "/_internal/auth-revoke/v1";
pub(crate) const SECRET_HEADER: &str = "x-surreal-auth-revoke-key";

/// The close reason a revoked connection carries.
const REVOKED_REASON: &str = "The authentication for this connection was revoked";
/// The close reason the failsafe mass-close carries.
const FAILSAFE_REASON: &str =
	"This node cannot reach the cluster store and is closing user connections";

/// How long the peer push waits for one node before giving up on it. The
/// heartbeat fallback covers a missed push within seconds, so the push does
/// not retry: it exists for speed, not for correctness.
const PEER_PUSH_TIMEOUT: Duration = Duration::from_secs(2);
/// How many fact ids the dedupe window holds. Revocations are operator-rate
/// events; this is far beyond any plausible burst.
const RECEIPT_WINDOW: usize = 65536;

struct Config {
	key: Option<HeaderValue>,
	failsafe_after: Duration,
}

static CONFIG: OnceLock<Config> = OnceLock::new();

/// Parse the revocation enforcement environment. Always safe to call once at
/// startup; the watcher runs even with no peer key, since local closing, the
/// heartbeat fallback and the failsafe need no configuration.
///
/// - `SURREAL_AUTH_REVOCATION_PEER_ENDPOINT`: this node's internal endpoint, published in the node
///   catalog so peers can push revocations to it. Shared with the LIVE peer endpoint publication.
/// - `SURREAL_AUTH_REVOCATION_PEER_KEY`: the 64-hex shared secret peers must present. Unset
///   disables pushing and the endpoint answers NOT_FOUND.
/// - `SURREAL_AUTH_REVOCATION_FAILSAFE`: how long without a committed heartbeat before this node
///   closes all user connections. Default 9s.
pub(crate) fn configure() -> Result<Option<String>> {
	let key = match std::env::var("SURREAL_AUTH_REVOCATION_PEER_KEY") {
		Ok(raw) => {
			if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
				return Err(anyhow!(
					"SURREAL_AUTH_REVOCATION_PEER_KEY must be 64 hexadecimal characters"
				));
			}
			Some(HeaderValue::from_str(&raw)?)
		}
		Err(_) => None,
	};
	let failsafe_after = match std::env::var("SURREAL_AUTH_REVOCATION_FAILSAFE") {
		Ok(raw) => std::time::Duration::from(surrealdb_core::syn::duration(&raw)?),
		Err(_) => Duration::from_secs(9),
	};
	CONFIG
		.set(Config {
			key,
			failsafe_after,
		})
		.map_err(|_| anyhow!("auth revocation already configured"))?;
	Ok(std::env::var("SURREAL_AUTH_REVOCATION_PEER_ENDPOINT").ok())
}

fn config() -> &'static Config {
	// Embedded routers can reach the watcher without the CLI's configure()
	// having run; the unconfigured default still enforces locally.
	CONFIG.get_or_init(|| Config {
		key: None,
		failsafe_after: Duration::from_secs(9),
	})
}

pub(crate) fn router() -> Router<Arc<RpcState>> {
	Router::new()
		.route(PATH, post(receive))
		.layer(axum::extract::DefaultBodyLimit::max(1024 * 1024))
}

fn valid_key(supplied: Option<&HeaderValue>, expected: &HeaderValue) -> bool {
	let Some(supplied) = supplied.filter(|value| value.len() == expected.len()) else {
		return false;
	};
	supplied.as_bytes().iter().zip(expected.as_bytes()).fold(0, |diff, (a, b)| diff | (a ^ b)) == 0
}

/// The dedupe window for pushed facts, shared between the endpoint and the
/// forwarding path so a fact is applied once per node however many times it
/// arrives.
static RECEIPTS: OnceLock<Mutex<Receipts>> = OnceLock::new();

struct Receipts {
	seen: std::collections::HashSet<Uuid>,
	order: std::collections::VecDeque<Uuid>,
}

impl Receipts {
	fn new() -> Self {
		Self {
			seen: Default::default(),
			order: Default::default(),
		}
	}

	/// Whether this id is new to the window, remembering it when it is.
	fn admit(&mut self, id: Uuid) -> bool {
		if self.seen.contains(&id) {
			return false;
		}
		self.seen.insert(id);
		self.order.push_back(id);
		while self.order.len() > RECEIPT_WINDOW {
			if let Some(evicted) = self.order.pop_front() {
				self.seen.remove(&evicted);
			}
		}
		true
	}
}

fn receipts() -> &'static Mutex<Receipts> {
	RECEIPTS.get_or_init(|| Mutex::new(Receipts::new()))
}

fn fact_to_json(fact: &AuthRevocationFact) -> serde_json::Value {
	json!({
		"id": fact.id.to_string(),
		"ns": fact.ns,
		"db": fact.db,
		"principal": fact.principal,
		"generation": fact.generation.to_string(),
		"revoked_at_ms": fact.revoked_at_ms,
	})
}

fn fact_from_json(value: &serde_json::Value) -> Option<AuthRevocationFact> {
	Some(AuthRevocationFact {
		id: Uuid::parse_str(value.get("id")?.as_str()?).ok()?,
		ns: value.get("ns")?.as_str()?.to_string(),
		db: value.get("db")?.as_str()?.to_string(),
		principal: value.get("principal")?.as_str()?.to_string(),
		generation: Uuid::parse_str(value.get("generation")?.as_str()?).ok()?,
		revoked_at_ms: value.get("revoked_at_ms")?.as_u64()?,
	})
}

async fn receive(
	Extension(app): Extension<AppState>,
	State(rpc): State<Arc<RpcState>>,
	headers: HeaderMap,
	body: Bytes,
) -> StatusCode {
	receive_with_key(app, rpc, headers, body, config().key.as_ref()).await
}

async fn receive_with_key(
	app: AppState,
	rpc: Arc<RpcState>,
	headers: HeaderMap,
	body: Bytes,
	expected_key: Option<&HeaderValue>,
) -> StatusCode {
	let Some(key) = expected_key else {
		return StatusCode::NOT_FOUND;
	};
	if !valid_key(headers.get(SECRET_HEADER), key) {
		return StatusCode::UNAUTHORIZED;
	}
	let Ok(body) = serde_json::from_slice::<serde_json::Value>(&body) else {
		return StatusCode::BAD_REQUEST;
	};
	let Some(values) = body.get("facts").and_then(|facts| facts.as_array()) else {
		return StatusCode::BAD_REQUEST;
	};
	let mut facts = Vec::with_capacity(values.len());
	for value in values {
		let Some(fact) = fact_from_json(value) else {
			return StatusCode::BAD_REQUEST;
		};
		facts.push(fact);
	}
	let mut fresh = Vec::new();
	{
		let mut receipts = receipts().lock().await;
		for fact in facts {
			if receipts.admit(fact.id) {
				fresh.push(fact);
			}
		}
	}
	if !fresh.is_empty() {
		apply_facts(&app.datastore, &rpc, &fresh).await;
	}
	StatusCode::NO_CONTENT
}

/// Close every connection carrying a session the fact matches, answering how
/// many connections were closed.
///
/// The heartbeat rescan replays facts that were already pushed, so a fact may
/// have been superseded by a later revocation of the same principal. A session
/// authenticated after that later revocation is spared. The store is asked
/// outside the connection locks, and an answer it cannot give closes the
/// connection.
async fn close_matching(
	ds: &Arc<Datastore>,
	rpc: &Arc<RpcState>,
	fact: &AuthRevocationFact,
) -> usize {
	let mut candidates = Vec::new();
	{
		let connections = rpc.web_sockets.read().await;
		for ws in connections.values() {
			let mut matched = Vec::new();
			for (_, session) in ws.sessions.to_vec() {
				let session = session.read().await;
				if session_matches_revocation(&session, fact) {
					matched.push(session.clone());
				}
			}
			if !matched.is_empty() {
				candidates.push((Arc::clone(ws), matched));
			}
		}
	}
	let mut targets = Vec::new();
	for (ws, sessions) in candidates {
		for session in &sessions {
			let spared = session_postdates_revocations(ds, session, &fact.principal)
				.await
				.unwrap_or_else(|err| {
					warn!(error = %err, "auth revocation: cannot confirm a session, closing it");
					false
				});
			if !spared {
				targets.push(ws);
				break;
			}
		}
	}
	let count = targets.len();
	for ws in targets {
		close_connection(&ws, REVOKED_REASON).await;
	}
	count
}

/// End a connection from the revocation path: a close frame naming the cause
/// when the outbound queue can still take it, then the cancel that stops
/// in-flight and streaming queries and tears the connection down — LIVE
/// queries included, since they live and die with it. A full queue is not
/// waited on: the connection is ending either way.
async fn close_connection(ws: &Arc<crate::rpc::websocket::Websocket>, reason: &'static str) {
	let frame = CloseFrame {
		code: close_code::POLICY,
		reason: reason.into(),
	};
	let _ = ws.channel.try_send(Message::Close(Some(frame)));
	ws.cancel_all();
}

/// Close every user connection on this node — the failsafe answer when the
/// node can no longer prove it hears revocations.
async fn close_all(rpc: &Arc<RpcState>) {
	let connections: Vec<_> = rpc.web_sockets.read().await.values().cloned().collect();
	for ws in &connections {
		close_connection(ws, FAILSAFE_REASON).await;
	}
	error!(
		connections = connections.len(),
		"auth revocation failsafe fired: no heartbeat committed in the failsafe window, \
		 closed all user connections"
	);
}

/// Apply facts on this node: close the matching connections. Push delivery is
/// the fast path; the heartbeat-triggered rescan lands here too.
async fn apply_facts(ds: &Arc<Datastore>, rpc: &Arc<RpcState>, facts: &[AuthRevocationFact]) {
	for fact in facts {
		let closed = close_matching(ds, rpc, fact).await;
		info!(
			revocation = %fact.id,
			ns = %fact.ns,
			db = %fact.db,
			principal = %fact.principal,
			closed,
			"applied auth revocation"
		);
	}
}

/// Push facts to every live peer. One attempt per peer: the heartbeat
/// fallback corrects a miss within seconds, and blocking the revoking node on
/// a peer that is down would punish the wrong node.
async fn forward_to_peers(ds: &Arc<Datastore>, key: &HeaderValue, facts: &[AuthRevocationFact]) {
	let txn = match ds.transaction(surrealdb_datastore::TransactionType::Read).await {
		Ok(txn) => txn,
		Err(err) => {
			warn!(error = %err, "auth revocation push: cannot open node scan");
			return;
		}
	};
	let nodes = txn.all_nodes().await;
	let _ = txn.cancel().await;
	let nodes = match nodes {
		Ok(nodes) => nodes,
		Err(err) => {
			warn!(error = %err, "auth revocation push: cannot read node catalog");
			return;
		}
	};
	let client = match reqwest::Client::builder()
		.timeout(PEER_PUSH_TIMEOUT)
		.redirect(reqwest::redirect::Policy::none())
		.build()
	{
		Ok(client) => client,
		Err(err) => {
			warn!(error = %err, "auth revocation push: cannot build client");
			return;
		}
	};
	let body = json!({
		"facts": facts.iter().map(fact_to_json).collect::<Vec<_>>(),
	});
	for node in nodes.iter() {
		if node.id == ds.id() || !node.is_active() {
			continue;
		}
		let Some(endpoint) = node.http_endpoint.as_deref() else {
			continue;
		};
		let Ok(url) = reqwest::Url::parse(endpoint).and_then(|base| base.join(PATH)) else {
			warn!(endpoint, "auth revocation push: peer endpoint does not parse");
			continue;
		};
		// Peer endpoints are loopback or internal addresses by deployment
		// contract; the shared secret is what authorises the call, exactly as
		// the LIVE peer relay does it.
		let result = client.post(url).header(SECRET_HEADER, key).json(&body).send().await;
		match result {
			Ok(response) if response.status().is_success() => {}
			Ok(response) => {
				warn!(
					status = %response.status(),
					node = %node.id,
					"auth revocation push refused by peer; heartbeat fallback will cover it"
				);
			}
			Err(err) => {
				warn!(
					error = %err,
					node = %node.id,
					"auth revocation push failed; heartbeat fallback will cover it"
				);
			}
		}
	}
}

/// The revocation enforcement task. Runs for the process's lifetime: even
/// unconfigured (no peer key) it performs local closing, the heartbeat
/// fallback and the failsafe.
pub(crate) async fn watch(ds: Arc<Datastore>, rpc: Arc<RpcState>, canceller: CancellationToken) {
	let mut signals = ds.subscribe_auth_revocations();
	// The startup rescan catches revocations committed while this node was
	// down. Connections can only be younger than the node, so nothing older
	// than boot can match — but outbox entries younger than boot can, and the
	// rescan costs one scan at startup.
	let mut cursor: Option<Uuid> = None;
	match ds.auth_revocation_outbox_scan(None).await {
		Ok(facts) => {
			if let Some(last) = facts.last() {
				cursor = Some(last.id);
			}
			if !facts.is_empty() {
				info!(count = facts.len(), "auth revocation startup rescan");
				apply_facts(&ds, &rpc, &facts).await;
			}
		}
		Err(err) => {
			warn!(error = %err, "auth revocation startup rescan failed; heartbeat will retry");
		}
	}
	// The failsafe starts generous: the first heartbeat has not committed yet,
	// and judging the node before its first chance would close connections for
	// nothing. After the first HeartbeatOk the window is the configured one.
	let failsafe_after = config().failsafe_after;
	let mut failsafe = tokio::time::Instant::now() + failsafe_after * 4;
	let mut armed = false;
	loop {
		let sleep = tokio::time::sleep_until(failsafe);
		tokio::select! {
			_ = canceller.cancelled() => break,
			signal = signals.recv() => {
				match signal {
					Ok(AuthRevocationSignal::Facts(facts)) => {
						apply_facts(&ds, &rpc, &facts).await;
						if let Some(key) = config().key.as_ref() {
							forward_to_peers(&ds, key, &facts).await;
						}
					}
					Ok(AuthRevocationSignal::Rescan) => {
						match ds.auth_revocation_outbox_scan(cursor).await {
							Ok(facts) => {
								if let Some(last) = facts.last() {
									cursor = Some(last.id);
								}
								if !facts.is_empty() {
									info!(count = facts.len(), "auth revocation rescan applied facts");
									apply_facts(&ds, &rpc, &facts).await;
								}
							}
							Err(err) => {
								debug!(error = %err, "auth revocation rescan failed");
							}
						}
					}
					Ok(AuthRevocationSignal::HeartbeatOk) => {
						failsafe = tokio::time::Instant::now() + failsafe_after;
						armed = true;
					}
					Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
						// A lagged receiver cannot know what it missed; the
						// answer is the same rescan the heartbeat fallback
						// uses, which is exact because it reads the outbox.
						warn!(skipped, "auth revocation signal receiver lagged; rescanning");
						if let Ok(facts) = ds.auth_revocation_outbox_scan(cursor).await {
							if let Some(last) = facts.last() {
								cursor = Some(last.id);
							}
							if !facts.is_empty() {
								apply_facts(&ds, &rpc, &facts).await;
							}
						}
					}
					Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
				}
			}
			_ = sleep => {
				// Only fire once at least one heartbeat has committed: before
				// that the node is still proving it can reach the store at
				// all, and startup is not evidence of a partition.
				if armed {
					// Distinguish why no heartbeat has committed. A store that
					// will not take the probe write is unreachable: every user
					// operation is failing on its own, queries are refused at
					// the fence once it lapses, and a mass-close would only
					// charge a reconnection storm against the recovery. A store
					// that takes the probe while the heartbeat task commits
					// nothing is the failure this failsafe exists for — the
					// revocation channel is wedged on a live store — and the
					// node closes every connection it cannot vouch for.
					match ds.auth_revocation_probe().await {
						Ok(()) => {
							close_all(&rpc).await;
						}
						Err(err) => {
							warn!(error = %err, "auth revocation failsafe probe failed: store unreachable, connections kept");
						}
					}
					// Rearm rather than fire once: connections established
					// during the outage must not outlive it either.
					failsafe = tokio::time::Instant::now() + failsafe_after;
				} else {
					failsafe = tokio::time::Instant::now() + failsafe_after * 4;
				}
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use dashmap::DashMap;
	use surrealdb_core::dbs::Session;
	use surrealdb_core::kvs::Datastore;
	use surrealdb_datastore::values::auth_revocation::AuthRevocationFact;
	use surrealdb_types::HashMap;
	use tokio::sync::RwLock;
	use tokio::sync::mpsc::channel;
	use tokio_util::sync::CancellationToken;
	use uuid::Uuid;

	use super::*;
	use crate::rpc::RpcState;
	use crate::rpc::websocket::Websocket;

	async fn connection(
		ds: &Arc<Datastore>,
		state: &Arc<RpcState>,
		session: Session,
	) -> (Arc<Websocket>, tokio::sync::mpsc::Receiver<Message>) {
		let id = Uuid::new_v4();
		let (tx, rx) = channel::<Message>(8);
		let (notifier, _n) = channel::<Message>(8);
		let (closer, _c) = channel::<Message>(1);
		let ws = Arc::new(Websocket {
			id,
			format: surrealdb_core::rpc::format::Format::Json,
			live_event_ids: false,
			state: Arc::clone(state),
			datastore: Arc::clone(ds),
			sessions: HashMap::new(),
			transactions: DashMap::new(),
			counters: DashMap::new(),
			streams: DashMap::new(),
			stream_slots: std::sync::atomic::AtomicUsize::new(0),
			shutdown: CancellationToken::new(),
			cancel: surrealdb_core::ctx::CancelHandle::new(),
			channel: tx,
			notifications: notifier,
			lagging_close: closer,
			live_shapes: Default::default(),
		});
		ws.sessions.insert(id, Arc::new(RwLock::new(session)));
		state.web_sockets.write().await.insert(id, Arc::clone(&ws));
		(ws, rx)
	}

	fn revoked_session(db: &str, generation: Option<Uuid>) -> Session {
		let mut session = Session::for_record(
			"test",
			db,
			"user",
			surrealdb_types::Value::RecordId(surrealdb_types::RecordId::new("user", "one")),
		);
		if let Some(generation) = generation {
			session.auth_revocations.push(("r:user:one".to_string(), generation));
		}
		session
	}

	fn fact(generation: Uuid) -> AuthRevocationFact {
		AuthRevocationFact {
			id: Uuid::now_v7(),
			ns: "test".to_string(),
			db: "test".to_string(),
			principal: "r:user:one".to_string(),
			generation,
			revoked_at_ms: 0,
		}
	}

	#[tokio::test]
	async fn apply_closes_the_revoked_and_spares_the_rest() {
		let ds = Datastore::new("memory").await.unwrap();
		let state = Arc::new(RpcState::new(Arc::clone(&ds)));
		let generation = Uuid::now_v7();
		let fact = fact(generation);

		// A pre-revocation session in the revoked database: closed.
		let (old, mut old_rx) = connection(&ds, &state, revoked_session("test", None)).await;
		// A session stamped with the revocation's own generation — the
		// pause/resume survivor: spared.
		let (new, _new_rx) =
			connection(&ds, &state, revoked_session("test", Some(generation))).await;
		// The same person in another workspace's database: spared.
		let (elsewhere, _e_rx) = connection(&ds, &state, revoked_session("other", None)).await;

		apply_facts(&ds, &state, std::slice::from_ref(&fact)).await;

		assert!(old.cancel.is_cancelled(), "the revoked connection is cancelled");
		match old_rx.try_recv() {
			Ok(Message::Close(Some(frame))) => {
				assert_eq!(frame.code, close_code::POLICY);
			}
			other => panic!("expected a policy close frame, got {other:?}"),
		}
		assert!(!new.cancel.is_cancelled(), "a post-revocation session is spared");
		assert!(!elsewhere.cancel.is_cancelled(), "another database is untouched");
	}

	#[tokio::test]
	async fn replayed_revocation_spares_a_session_authenticated_after_a_later_one() {
		let ds = Datastore::new("memory").await.unwrap();
		let owner = Session::owner().with_ns("test").with_db("test");
		for result in
			ds.execute("DEFINE NAMESPACE test; DEFINE DATABASE test;", &owner, None).await.unwrap()
		{
			result.result.expect("setup succeeded");
		}
		let revoke = || async {
			for result in ds
				.execute("BEGIN; RETURN auth::revoke_record('user:one'); COMMIT;", &owner, None)
				.await
				.unwrap()
			{
				result.result.expect("revocation succeeded");
			}
		};
		revoke().await;
		revoke().await;
		let facts = ds.auth_revocation_outbox_scan(None).await.unwrap();
		assert_eq!(facts.len(), 2);

		let state = Arc::new(RpcState::new(Arc::clone(&ds)));
		let (fresh, _fresh_rx) =
			connection(&ds, &state, revoked_session("test", Some(facts[1].generation))).await;
		let (between, _between_rx) =
			connection(&ds, &state, revoked_session("test", Some(facts[0].generation))).await;
		let (old, _old_rx) = connection(&ds, &state, revoked_session("test", None)).await;

		// What the heartbeat rescan does: every recent fact, oldest first.
		apply_facts(&ds, &state, &facts).await;
		assert!(!fresh.cancel.is_cancelled(), "a session newer than both revocations is spared");
		assert!(between.cancel.is_cancelled(), "a session older than the second one is closed");
		assert!(old.cancel.is_cancelled(), "a session older than both is closed");

		// A third revocation still reaches the session the replay spared.
		revoke().await;
		let facts = ds.auth_revocation_outbox_scan(Some(facts[1].id)).await.unwrap();
		assert_eq!(facts.len(), 1);
		apply_facts(&ds, &state, &facts).await;
		assert!(fresh.cancel.is_cancelled(), "a later revocation closes it");
	}

	#[tokio::test]
	async fn remove_user_pushes_revocation_and_closes_peer_node_connection() {
		use std::sync::atomic::AtomicBool;

		use surrealdb_core::dbs::node::{Node, Timestamp};
		use surrealdb_datastore::TransactionType;
		use surrealdb_datastore::key::schema::NodeKey;

		use crate::ntw::Readiness;
		use crate::ntw::client_ip::ClientIp;

		let test_key = HeaderValue::from_static(
			"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		);
		let owner = Session::owner().with_ns("test").with_db("test");
		let setup_sql = "DEFINE NAMESPACE test; DEFINE DATABASE test; \
			DEFINE USER victim ON DATABASE PASSWORD 'secret' ROLES OWNER; \
			DEFINE USER bystander ON DATABASE PASSWORD 'secret' ROLES OWNER;";

		// Node B: real loopback HTTP revocation receiver holding live WebSocket sessions.
		let ds_b = Datastore::new("memory").await.unwrap();
		for result in ds_b.execute(setup_sql, &owner, None).await.unwrap() {
			result.result.expect("node B user setup succeeded");
		}
		let rpc_b = Arc::new(RpcState::new(Arc::clone(&ds_b)));
		let app_b = AppState {
			client_ip: ClientIp::None,
			datastore: Arc::clone(&ds_b),
			metrics_observer: None,
			readiness: Readiness {
				ready: Arc::new(AtomicBool::new(true)),
				max_heartbeat_age: None,
			},
		};
		let key_for_route = test_key.clone();
		let router = Router::new()
			.route(
				PATH,
				post(
					move |Extension(app): Extension<AppState>,
					      State(rpc): State<Arc<RpcState>>,
					      headers: HeaderMap,
					      body: Bytes| {
						let expected = key_for_route.clone();
						async move { receive_with_key(app, rpc, headers, body, Some(&expected)).await }
					},
				),
			)
			.layer(Extension(app_b))
			.with_state(Arc::clone(&rpc_b));
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let addr_b = listener.local_addr().unwrap();
		let server = tokio::spawn(async move {
			let _ = axum::serve(listener, router).await;
		});

		let signin_vars = |user: &'static str| {
			let mut vars = surrealdb_types::Variables::new();
			vars.insert("ns", "test");
			vars.insert("db", "test");
			vars.insert("user", user);
			vars.insert("pass", "secret");
			vars
		};
		let mut victim_session = Session::default();
		surrealdb_core::iam::signin::signin(&ds_b, &mut victim_session, signin_vars("victim"))
			.await
			.expect("victim signs in on node B");
		let mut bystander_session = Session::default();
		surrealdb_core::iam::signin::signin(
			&ds_b,
			&mut bystander_session,
			signin_vars("bystander"),
		)
		.await
		.expect("bystander signs in on node B");
		let (victim_ws, mut victim_rx) = connection(&ds_b, &rpc_b, victim_session).await;
		let (bystander_ws, _bystander_rx) = connection(&ds_b, &rpc_b, bystander_session).await;

		// Node A: registers Node B in its node catalog and executes REMOVE USER.
		let ds_a = Datastore::new("memory").await.unwrap();
		for result in ds_a.execute(setup_sql, &owner, None).await.unwrap() {
			result.result.expect("node A user setup succeeded");
		}
		let txn = ds_a.transaction(TransactionType::Write).await.unwrap();
		txn.set_key(
			&NodeKey {
				nd: ds_b.id(),
			},
			&Node::new_with_endpoint(
				ds_b.id(),
				Timestamp::default(),
				false,
				Some(format!("http://{addr_b}")),
			),
		)
		.await
		.unwrap();
		txn.commit().await.unwrap();

		let mut signals = ds_a.subscribe_auth_revocations();
		for result in ds_a.execute("REMOVE USER victim ON DATABASE;", &owner, None).await.unwrap() {
			result.result.expect("REMOVE USER succeeded on node A");
		}
		let facts = match signals.try_recv().expect("node A emits revocation facts") {
			AuthRevocationSignal::Facts(facts) => facts,
			other @ (AuthRevocationSignal::Rescan | AuthRevocationSignal::HeartbeatOk) => {
				panic!("expected Facts signal on node A, got {other:?}")
			}
		};
		forward_to_peers(&ds_a, &test_key, &facts).await;

		server.abort();

		assert!(victim_ws.cancel.is_cancelled(), "peer victim connection must be cancelled");
		match victim_rx.try_recv().expect("expected a close frame for victim") {
			Message::Close(Some(frame)) => {
				assert_eq!(frame.code, close_code::POLICY);
			}
			other @ (Message::Text(_)
			| Message::Binary(_)
			| Message::Ping(_)
			| Message::Pong(_)
			| Message::Close(None)) => {
				panic!("expected a policy close frame for victim, got {other:?}")
			}
		}
		assert!(!bystander_ws.cancel.is_cancelled(), "peer bystander connection must remain open");
	}
}
