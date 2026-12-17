use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::routing::post;
use axum::{Extension, Router};
use http::{HeaderMap, HeaderValue, StatusCode};
use surrealdb_core::channel::Sender;
use surrealdb_core::dbs::{BrokerRoutingContext, LiveDelivery, MessageBroker, RoutedNotification};
use surrealdb_core::lq::external::PeerLiveChange;
use surrealdb_types::Notification;
use uuid::Uuid;

use crate::ntw::AppState;
use crate::rpc::{RpcState, dispatch_live_notification};

pub(crate) const PATH: &str = "/_internal/live-peer/v1";
pub(crate) const SECRET_HEADER: &str = "x-surreal-live-peer-key";
const MAX_BODY: usize = 16 * 1024 * 1024;
const RECEIPT_LIMIT: usize = 65_536;
static SECRET: OnceLock<HeaderValue> = OnceLock::new();

pub(crate) fn configure(
	storage: &str,
	local: Sender<Notification>,
) -> Result<Option<(String, Arc<dyn MessageBroker>)>> {
	let enabled = match std::env::var("SURREAL_LIVE_PEER_FORWARD").as_deref() {
		Ok("true" | "1") => true,
		Ok("false" | "0") | Err(std::env::VarError::NotPresent) => false,
		_ => anyhow::bail!("SURREAL_LIVE_PEER_FORWARD must be true or false"),
	};
	if !enabled {
		return Ok(None);
	}
	ensure!(storage.starts_with("tikv://"), "LIVE peer forwarding requires TiKV");
	let address = std::env::var("SURREAL_LIVE_PEER_ENDPOINT")
		.context("SURREAL_LIVE_PEER_ENDPOINT is required")?;
	ensure!(endpoint(&address).is_some(), "the LIVE peer endpoint must be http://127.0.0.1:<port>");
	let key =
		std::env::var("SURREAL_LIVE_PEER_KEY").context("SURREAL_LIVE_PEER_KEY is required")?;
	ensure!(
		key.len() == 64 && key.bytes().all(|v| v.is_ascii_hexdigit()),
		"SURREAL_LIVE_PEER_KEY must be a 32-byte hex secret"
	);
	let mut key = HeaderValue::from_str(&key)?;
	key.set_sensitive(true);
	let client = reqwest::Client::builder()
		.no_proxy()
		.redirect(reqwest::redirect::Policy::none())
		.timeout(Duration::from_secs(2))
		.build()?;
	SECRET.set(key.clone()).map_err(|_| anyhow::anyhow!("LIVE peer already configured"))?;
	Ok(Some((
		address,
		Arc::new(PeerBroker {
			local,
			client,
			key,
			routing: OnceLock::new(),
		}),
	)))
}

fn endpoint(source: &str) -> Option<reqwest::Url> {
	let port = source.strip_prefix("http://127.0.0.1:")?.parse::<u16>().ok()?;
	if port == 0 {
		return None;
	}
	reqwest::Url::parse(&format!("http://127.0.0.1:{port}{PATH}")).ok()
}

struct PeerBroker {
	local: Sender<Notification>,
	client: reqwest::Client,
	key: HeaderValue,
	routing: OnceLock<BrokerRoutingContext>,
}

impl fmt::Debug for PeerBroker {
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		formatter.write_str("PeerBroker")
	}
}

impl MessageBroker for PeerBroker {
	fn forwards_record_changes(&self) -> bool {
		true
	}

	fn should_emit(&self, node: [u8; 16], owner: [u8; 16]) -> Result<bool> {
		Ok(node == owner)
	}

	fn attach_routing_context(&self, context: BrokerRoutingContext) {
		let _ = self.routing.set(context);
	}

	fn send(&self, item: RoutedNotification) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
		Box::pin(async move {
			let target = item.target_node_bytes();
			match item.into_payload() {
				LiveDelivery::Notification(notification) => {
					let _ = self.local.send(notification).await;
				}
				LiveDelivery::PeerChange(change) => {
					let Ok(body) = serde_json::to_vec(&change) else {
						tracing::warn!("Could not serialize LIVE peer change");
						return;
					};
					if body.len() > MAX_BODY {
						tracing::warn!("LIVE peer change exceeds the message size limit");
						return;
					}
					let Some(routing) = self.routing.get() else {
						tracing::warn!("No routing context for LIVE peer change");
						return;
					};
					// An archived node can never acknowledge: its subscriptions are
					// the repair tooling's to remove, so delivery is not attempted,
					// retried, or logged per event. Anything else may be a live node
					// whose endpoint publication or network is briefly behind.
					let mut archived = false;
					for attempt in 0..3 {
						if attempt > 0 {
							tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
						}
						match routing.endpoint_resolver.resolve(target).await {
							surrealdb_core::dbs::NodeEndpointResolution::Archived => {
								archived = true;
								break;
							}
							surrealdb_core::dbs::NodeEndpointResolution::Absent => {
								continue;
							}
							surrealdb_core::dbs::NodeEndpointResolution::Endpoint(address) => {
								let Some(url) = endpoint(&address) else {
									continue;
								};
								if self
									.client
									.post(url)
									.header(SECRET_HEADER, &self.key)
									.body(body.clone())
									.send()
									.await
									.is_ok_and(|response| {
										response.status() == StatusCode::NO_CONTENT
									}) {
									return;
								}
							}
						}
					}
					if !archived {
						tracing::warn!(target_node = %change.target, "LIVE peer delivery was not acknowledged");
					}
				}
			}
		})
	}
}

#[derive(Default)]
pub(crate) struct Receipts {
	ids: HashSet<Uuid>,
	fifo: VecDeque<Uuid>,
}

impl Receipts {
	fn insert(&mut self, id: Uuid) {
		self.ids.insert(id);
		self.fifo.push_back(id);
		if self.fifo.len() > RECEIPT_LIMIT
			&& let Some(oldest) = self.fifo.pop_front()
		{
			self.ids.remove(&oldest);
		}
	}
}

pub(crate) fn router() -> Router<Arc<RpcState>> {
	Router::new().route(PATH, post(receive)).layer(DefaultBodyLimit::max(MAX_BODY))
}

fn valid_key(supplied: Option<&HeaderValue>, expected: &HeaderValue) -> bool {
	let Some(supplied) = supplied.filter(|value| value.len() == expected.len()) else {
		return false;
	};
	supplied.as_bytes().iter().zip(expected.as_bytes()).fold(0, |diff, (a, b)| diff | (a ^ b)) == 0
}

async fn receive(
	Extension(app): Extension<AppState>,
	State(rpc): State<Arc<RpcState>>,
	headers: HeaderMap,
	body: Bytes,
) -> StatusCode {
	let Some(key) = SECRET.get() else {
		return StatusCode::NOT_FOUND;
	};
	if !valid_key(headers.get(SECRET_HEADER), key) {
		return StatusCode::UNAUTHORIZED;
	}
	let Ok(change) = serde_json::from_slice::<PeerLiveChange>(&body) else {
		return StatusCode::BAD_REQUEST;
	};
	if change.target != app.datastore.id() {
		return StatusCode::CONFLICT;
	}
	let id = change.id;
	let mut receipts = rpc.peer_receipts.lock().await;
	if receipts.ids.contains(&id) {
		return StatusCode::NO_CONTENT;
	}
	let Ok(events) = app.datastore.peer_live_notifications(change).await else {
		return StatusCode::SERVICE_UNAVAILABLE;
	};
	for event in events {
		dispatch_live_notification(event, Arc::clone(&rpc)).await;
	}
	receipts.insert(id);
	StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_direct_loopback_peer_endpoints_are_accepted() {
		assert!(endpoint("http://127.0.0.1:18000").is_some());
		for candidate in [
			"http://localhost:18000",
			"http://127.0.0.1:0",
			"https://127.0.0.1:18000",
			"http://127.0.0.1:18000@other",
			"http://127.0.0.1:18000/",
		] {
			assert!(endpoint(candidate).is_none(), "{candidate}");
		}
	}

	#[test]
	fn authorization_matches_exact_secret() {
		let key = HeaderValue::from_static("fixture");
		assert!(valid_key(Some(&key), &key));
		assert!(!valid_key(None, &key));
		assert!(!valid_key(Some(&HeaderValue::from_static("fixTure")), &key));
	}

	#[test]
	fn receipts_keep_recent_ids_and_evict_oldest() {
		let mut receipts = Receipts::default();
		for id in 0..=RECEIPT_LIMIT as u128 {
			receipts.insert(Uuid::from_u128(id));
		}
		assert_eq!(receipts.ids.len(), RECEIPT_LIMIT);
		assert!(!receipts.ids.contains(&Uuid::nil()));
		assert!(receipts.ids.contains(&Uuid::from_u128(RECEIPT_LIMIT as u128)));
	}
}
