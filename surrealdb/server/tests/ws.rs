//! End-to-end tests for the WebSocket streaming protocol (`query_stream`).
//!
//! Each test serves the real community router -- the same tree, middleware
//! and `axum_server` setup the `surreal start` path builds -- on an ephemeral
//! port, and drives it with a raw WebSocket client rather than an SDK. The
//! raw client is the point: what is under test is the wire protocol itself --
//! the frame envelopes, their ordering, their correlation by request id -- as
//! any SDK would observe them, without an SDK's own accumulation in between.

// TODO: Remove once this crate no longer needs it; see `absolute_paths` in the workspace lints.
#![allow(clippy::absolute_paths)]
// Proving the served router's futures `Send` walks the engine's lowering of a
// function body, which nests deeper than the default limit, as the server
// crate's own root does.
#![recursion_limit = "256"]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use surrealdb_core::CommunityComposer;
use surrealdb_core::kvs::Datastore;
use surrealdb_rpc::capabilities::Capabilities;
use surrealdb_server::ntw::{InFlightAcceptor, RouterOptions, SurrealRouter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tokio_util::sync::CancellationToken;

const USER: &str = "root";
const PASS: &str = "root";

/// How long any single read may take before the test is called stuck.
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// A server serving the community router on an ephemeral port, shut down when
/// dropped.
struct TestServer {
	address: SocketAddr,
	canceller: CancellationToken,
	handle: axum_server::Handle<SocketAddr>,
}

impl Drop for TestServer {
	fn drop(&mut self) {
		self.canceller.cancel();
		self.handle.shutdown();
	}
}

impl TestServer {
	async fn start() -> Self {
		let (send, recv) = surrealdb_core::channel::bounded(128);
		let datastore = Datastore::builder()
			.with_capabilities(Capabilities::all())
			.with_notify(send)
			.with_auth(true)
			.build_with_path("memory")
			.await
			.expect("datastore");
		datastore.initialise_credentials(USER, PASS).await.expect("root credentials");
		let datastore = Arc::new(datastore);

		let canceller = CancellationToken::new();
		let router = SurrealRouter::build::<CommunityComposer>(
			RouterOptions::default(),
			Arc::clone(&datastore),
			recv,
			canceller.clone(),
			(),
		)
		.await
		.expect("router");
		router.spawn_notifications();

		let handle = axum_server::Handle::new();
		let app = router.into_router();
		tokio::spawn({
			let handle = handle.clone();
			async move {
				axum_server::bind("127.0.0.1:0".parse().expect("address"))
					.acceptor(InFlightAcceptor::new(axum_server::accept::NoDelayAcceptor::new()))
					.handle(handle)
					.serve(app.into_make_service_with_connect_info::<SocketAddr>())
					.await
					.ok();
			}
		});
		let address = handle.listening().await.expect("the server to bind");
		Self {
			address,
			canceller,
			handle,
		}
	}

	/// Connects a raw Json-format WebSocket client, authenticated as root
	/// against the `test`/`test` namespace and database.
	async fn connect(&self) -> WsClient {
		self.connect_with_query("").await
	}

	async fn connect_with_query(&self, query: &str) -> WsClient {
		let mut request = format!("ws://{}/rpc{query}", self.address)
			.into_client_request()
			.expect("a websocket request");
		request
			.headers_mut()
			.insert("Sec-WebSocket-Protocol", "json".parse().expect("a protocol header"));
		let (stream, _) = connect_async(request).await.expect("connect");
		let mut client = WsClient {
			stream,
		};
		client
			.request(serde_json::json!({
				"id": "auth",
				"method": "signin",
				"params": [{ "user": USER, "pass": PASS }],
			}))
			.await;
		client
			.request(serde_json::json!({
				"id": "use",
				"method": "use",
				"params": ["test", "test"],
			}))
			.await;
		client
	}
}

/// A raw WebSocket RPC client speaking the Json format.
struct WsClient {
	stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl WsClient {
	async fn send(&mut self, body: serde_json::Value) {
		self.stream.send(Message::Text(body.to_string().into())).await.expect("send");
	}

	/// The next data message, decoded. Control frames are skipped.
	async fn recv(&mut self) -> serde_json::Value {
		loop {
			let msg = tokio::time::timeout(READ_TIMEOUT, self.stream.next())
				.await
				.expect("a message within the read timeout")
				.expect("an open connection")
				.expect("a websocket message");
			match msg {
				Message::Text(text) => {
					return serde_json::from_str(&text).expect("valid response json");
				}
				Message::Binary(bytes) => {
					return serde_json::from_slice(&bytes).expect("valid response json");
				}
				Message::Ping(_) | Message::Pong(_) | Message::Close(_) | Message::Frame(_) => {
					continue;
				}
			}
		}
	}

	/// Send a request and return its response, skipping unrelated messages.
	async fn request(&mut self, body: serde_json::Value) -> serde_json::Value {
		let id = body["id"].clone();
		self.send(body).await;
		loop {
			let msg = self.recv().await;
			if msg["id"] == id {
				return msg;
			}
		}
	}

	/// Send a `query_stream` request and collect every frame through `end`.
	async fn stream(&mut self, id: &str, sql: &str) -> Vec<serde_json::Value> {
		self.send(serde_json::json!({
			"id": id,
			"method": "query_stream",
			"params": [sql],
		}))
		.await;
		let mut frames = Vec::new();
		loop {
			let msg = self.recv().await;
			if msg["id"] != id {
				continue;
			}
			let done = frame_tag(&msg) == Some("end") || msg.get("error").is_some();
			frames.push(msg);
			if done {
				return frames;
			}
		}
	}
}

/// The frame tag of a message, when it is a stream frame.
fn frame_tag(msg: &serde_json::Value) -> Option<&str> {
	msg.get("result")?.get("stream")?.as_str()
}

/// Run a test body on a dedicated OS thread + multi-threaded runtime with a
/// 24 MiB stack. The server runs in-process here, and the executor and parser
/// carry large stack frames in debug builds that overflow tokio's default
/// 2 MiB worker stack; same pattern as the `rpc::websocket` unit tests.
fn with_big_stack<F, Fut>(body: F)
where
	F: FnOnce() -> Fut + Send + 'static,
	Fut: std::future::Future<Output = ()>,
{
	std::thread::Builder::new()
		.stack_size(24 * 1024 * 1024)
		.spawn(move || {
			let runtime = tokio::runtime::Builder::new_multi_thread()
				.enable_all()
				.worker_threads(2)
				.thread_stack_size(24 * 1024 * 1024)
				.build()
				.expect("test runtime");
			runtime.block_on(body());
		})
		.expect("spawn test thread")
		.join()
		.expect("test thread");
}

/// Rebuild each statement's value from its frames, as an SDK's accumulator
/// would: rows concatenate into an array, a `single` statement is its bare
/// value, and an errored statement is its error message.
fn reconstruct(frames: &[serde_json::Value]) -> Vec<serde_json::Value> {
	let mut rows: std::collections::BTreeMap<i64, Vec<serde_json::Value>> = Default::default();
	let mut singles: std::collections::BTreeMap<i64, serde_json::Value> = Default::default();
	let mut results: std::collections::BTreeMap<i64, serde_json::Value> = Default::default();
	for msg in frames {
		let frame = &msg["result"];
		let index = || frame["index"].as_i64().expect("a statement index");
		match frame_tag(msg) {
			Some("rows") => rows
				.entry(index())
				.or_default()
				.extend(frame["values"].as_array().expect("a values array").iter().cloned()),
			Some("value") => {
				singles.insert(index(), frame["value"].clone());
			}
			Some("finished") => {
				let index = index();
				let value = if let Some(error) = frame.get("error") {
					rows.remove(&index);
					singles.remove(&index);
					error["message"].clone()
				} else if frame["single"] == true {
					singles.remove(&index).expect("a single statement sent its value")
				} else {
					serde_json::Value::Array(rows.remove(&index).unwrap_or_default())
				};
				results.insert(index, value);
			}
			_ => {}
		}
	}
	results.into_values().collect()
}

/// The streamed answer must be the buffered answer, delivered as frames: the
/// same statements, the same values, in the same order.
#[test]
fn streamed_results_match_the_buffered_response() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let seeded = client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["CREATE |wide:100| SET n = rand::int(0, 9) RETURN NONE"],
			}))
			.await;
		assert!(seeded.get("error").is_none(), "seeding succeeds: {seeded}");

		let sql = "SELECT * FROM wide ORDER BY id; RETURN 42; SELECT count() FROM wide GROUP ALL;";
		let buffered = client
			.request(serde_json::json!({ "id": "q", "method": "query", "params": [sql] }))
			.await;
		let buffered: Vec<serde_json::Value> = buffered["result"]
			.as_array()
			.expect("a buffered result per statement")
			.iter()
			.map(|r| r["result"].clone())
			.collect();

		let frames = client.stream("s", sql).await;
		assert_eq!(frame_tag(&frames[0]), Some("begin"));
		assert_eq!(frames[0]["result"]["statements"], 3);
		let streamed = reconstruct(&frames);

		assert_eq!(streamed, buffered, "the stream carries exactly the buffered answer");
		let end = &frames[frames.len() - 1];
		assert_eq!(frame_tag(end), Some("end"));
		assert_eq!(end["result"]["results"], 3);
	});
}

/// The first rows must arrive while the query is still executing. A trailing
/// `SLEEP` pins the stream open long after the first statement's rows are
/// produced, so the gap between the first rows frame and the end frame proves
/// delivery happened mid-query rather than after it.
#[test]
fn rows_arrive_before_the_query_finishes_over_websocket() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["CREATE |wide:50| SET n = 1 RETURN NONE"],
			}))
			.await;

		client
			.send(serde_json::json!({
				"id": "s",
				"method": "query_stream",
				"params": ["SELECT * FROM wide; SLEEP 1s;"],
			}))
			.await;
		let mut first_rows = None;
		let end;
		loop {
			let msg = client.recv().await;
			if msg["id"] != "s" {
				continue;
			}
			match frame_tag(&msg) {
				Some("rows") if first_rows.is_none() => {
					first_rows = Some(tokio::time::Instant::now());
				}
				Some("end") => {
					end = tokio::time::Instant::now();
					break;
				}
				_ => {}
			}
		}
		let first_rows = first_rows.expect("rows were streamed");
		assert!(
			end.duration_since(first_rows) >= Duration::from_millis(800),
			"the first rows must precede the query's completion by the sleep",
		);
	});
}

/// A `LIVE SELECT` registered through a stream delivers notifications over
/// the same connection, exactly as one registered through the buffered path.
#[test]
fn a_streamed_live_select_delivers_notifications() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		client
			.request(serde_json::json!({
				"id": "seed",
				"method": "query",
				"params": ["DEFINE TABLE thing"],
			}))
			.await;

		let frames = client.stream("live", "LIVE SELECT * FROM thing;").await;
		let lqid = frames
			.iter()
			.find(|m| frame_tag(m) == Some("value"))
			.expect("the live query id arrives as a value frame")["result"]["value"]
			.as_str()
			.expect("a live query id")
			.to_string();

		// A write from a second connection produces a notification on this one.
		let mut writer = server.connect().await;
		writer
			.request(serde_json::json!({
				"id": "w",
				"method": "query",
				"params": ["CREATE thing:1 SET x = 1"],
			}))
			.await;

		loop {
			let msg = client.recv().await;
			// Live notifications carry no request id.
			if msg.get("id").is_none()
				&& msg["result"]["action"] == "CREATE"
				&& msg["result"]["id"] == lqid.as_str()
			{
				return;
			}
		}
	});
}

/// `query_cancel` reaches an in-flight stream over the wire and the stream
/// still ends cleanly, well before the query would have finished on its own.
#[test]
fn a_stream_cancelled_over_the_wire_ends_promptly() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let started = tokio::time::Instant::now();

		client
			.send(serde_json::json!({
				"id": "c",
				"method": "query_stream",
				"params": ["SLEEP 30s; RETURN 1;"],
			}))
			.await;
		loop {
			let msg = client.recv().await;
			if msg["id"] == "c" && frame_tag(&msg) == Some("begin") {
				break;
			}
		}

		let cancelled = client
			.request(serde_json::json!({
				"id": "k",
				"method": "query_cancel",
				"params": ["c"],
			}))
			.await;
		assert!(cancelled.get("error").is_none(), "the cancel succeeds: {cancelled}");

		loop {
			let msg = client.recv().await;
			if msg["id"] == "c" && frame_tag(&msg) == Some("end") {
				break;
			}
		}
		assert!(started.elapsed() < Duration::from_secs(20), "the cancel interrupts the sleep");
	});
}

/// The unknown-method answer is what an SDK's transparent fallback keys on: a
/// server that does not recognise a method must answer that request — id
/// echoed — with the Method-not-found wire code, leaving the connection
/// usable.
#[test]
fn an_unknown_method_answers_with_method_not_found() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let response = client
			.request(serde_json::json!({
				"id": "probe",
				"method": "query_stream_and_a_suffix_no_server_knows",
				"params": [],
			}))
			.await;
		assert_eq!(response["error"]["code"], -32601, "the wire code SDK fallbacks key on");
		assert_eq!(response["error"]["message"], "Method not found");

		// The connection survives the probe.
		let alive = client
			.request(
				serde_json::json!({ "id": "after", "method": "query", "params": ["RETURN 1"] }),
			)
			.await;
		assert!(alive.get("error").is_none(), "the connection is still usable: {alive}");
	});
}

#[test]
fn live_event_ids_match_across_subscriptions_and_differ_across_writes() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut first = server.connect_with_query("?live_event_ids=1").await;
		let mut second = server.connect_with_query("?live_event_ids=1").await;
		let mut writer = server.connect().await;
		for client in [&mut first, &mut second] {
			let response = client
				.request(serde_json::json!({
					"id": "live", "method": "query",
					"params": ["DEFINE TABLE IF NOT EXISTS live_identity; LIVE SELECT * FROM live_identity;"],
				}))
				.await;
			assert_eq!(response["result"][1]["status"], "OK", "{response}");
		}
		let mut ids = Vec::new();
		for value in [0, 1, 2, 1] {
			let response = writer
				.request(serde_json::json!({
					"id": "write", "method": "query",
					"params": [format!("UPSERT live_identity:one SET value = {value};")],
				}))
				.await;
			assert_eq!(response["result"][0]["status"], "OK", "{response}");
			let a = first.recv().await;
			let b = second.recv().await;
			assert_eq!(a["result"]["result"], b["result"]["result"]);
			assert_eq!(
				a["result"]["action"],
				if value == 0 {
					"CREATE"
				} else {
					"UPDATE"
				}
			);
			let payload = &a["result"]["result"];
			assert_eq!(payload[1]["value"], value);
			ids.push(payload[0].as_str().expect("event id").to_owned());
		}
		assert_ne!(ids[1], ids[3]);
	});
}

/// What the drain endpoint reports for HTTP requests in flight.
async fn http_in_flight(http: &reqwest::Client, address: SocketAddr) -> u64 {
	let answer = http
		.get(format!("http://{address}/_internal/drain"))
		.basic_auth(USER, Some(PASS))
		.send()
		.await
		.expect("drain status");
	let counts: serde_json::Value =
		serde_json::from_slice(&answer.bytes().await.expect("drain body")).expect("drain JSON");
	counts["http_in_flight"].as_u64().expect("a count")
}

async fn nothing_in_flight(http: &reqwest::Client, address: SocketAddr) {
	tokio::time::timeout(READ_TIMEOUT, async {
		while http_in_flight(http, address).await != 0 {
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.expect("the request stayed in flight");
}

/// Sends a request and reads only the start of its answer, with a receive buffer far smaller than
/// the rest.
async fn slow_client(address: SocketAddr, method: &str, path: &str, body: &str) -> TcpStream {
	let socket = TcpSocket::new_v4().expect("socket");
	socket.set_recv_buffer_size(4096).expect("receive buffer");
	let mut stream = socket.connect(address).await.expect("connect");
	let length = body.len();
	let request = format!(
		"{method} {path} HTTP/1.1\r\nHost: t\r\nAuthorization: Basic cm9vdDpyb290\r\n\
		 Accept: application/json\r\nSurreal-NS: test\r\nSurreal-DB: test\r\n\
		 Content-Length: {length}\r\n\r\n{body}"
	);
	stream.write_all(request.as_bytes()).await.expect("request");
	let mut start = [0; 100];
	stream.read_exact(&mut start).await.expect("the start of the answer");
	assert!(start.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&start));
	stream
}

/// A drain that reads zero while a client still waits for most of its answer would let the node
/// be stopped under it.
#[test]
fn drain_counts_an_answer_until_a_slow_client_has_it() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let address = server.address;
		let mut client = server.connect().await;
		for _ in 0..30 {
			let written = client
				.request(serde_json::json!({
					"id": "fill", "method": "query",
					"params": ["CREATE big SET v = string::repeat('x', 1000000) RETURN NONE;"],
				}))
				.await;
			assert_eq!(written["result"][0]["status"], "OK", "{written}");
		}
		let http = reqwest::Client::new();
		for (method, path, body) in [("POST", "/sql", "SELECT * FROM big;"), ("GET", "/export", "")]
		{
			for finishes in [true, false] {
				let mut slow = slow_client(address, method, path, body).await;
				for _ in 0..40 {
					assert_eq!(http_in_flight(&http, address).await, 1, "{path}");
					tokio::time::sleep(Duration::from_millis(25)).await;
				}
				if finishes {
					// The connection is kept alive: the answer ends, the client does not.
					let mut left = vec![0; 1 << 20];
					let mut read = 0;
					while read < 30_000_000 {
						read += slow.read(&mut left).await.expect("the rest of the answer");
					}
					while let Ok(more) =
						tokio::time::timeout(Duration::from_millis(500), slow.read(&mut left)).await
					{
						assert_ne!(more.expect("the end of the answer"), 0, "closed by the server");
					}
					nothing_in_flight(&http, address).await;
					// The same connection serves another request.
					slow.write_all(b"GET /version HTTP/1.1\r\nHost: t\r\n\r\n").await.unwrap();
					assert_ne!(slow.read(&mut left).await.expect("a second answer"), 0);
				} else {
					drop(slow);
				}
				nothing_in_flight(&http, address).await;
			}
		}
	});
}

#[test]
fn drain_refuses_new_admission_but_preserves_existing_live_delivery() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;
		let http = reqwest::Client::new();
		let url = format!("http://{}", server.address);
		let drain = format!("{url}/_internal/drain");
		let active = client
			.request(serde_json::json!({
				"id": "live",
				"method": "query",
				"params": ["DEFINE TABLE draining_demo; LIVE SELECT * FROM draining_demo;"],
			}))
			.await;
		assert_eq!(active["result"][1]["status"], "OK", "{active}");

		let denied = http.post(&drain).send().await.expect("anonymous drain response");
		assert_eq!(denied.status(), reqwest::StatusCode::UNAUTHORIZED);
		let started =
			http.post(&drain).basic_auth(USER, Some(PASS)).send().await.expect("start drain");
		assert_eq!(started.status(), reqwest::StatusCode::OK);
		let counts: serde_json::Value =
			serde_json::from_slice(&started.bytes().await.unwrap()).unwrap();
		assert_eq!(counts["draining"], true);
		assert_eq!(counts["websockets"], 1);
		assert_eq!(counts["http_in_flight"], 0, "the drain request must not count itself");
		for name in [
			"write_transactions_open",
			"write_transactions_committing",
			"maintenance_tasks_in_flight",
		] {
			assert!(counts[name].is_u64(), "missing drain count: {name}");
		}
		for path in ["/ready", "/health"] {
			let probe = http.get(format!("{url}{path}")).send().await.expect("draining probe");
			assert_eq!(probe.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE, "{path}");
		}
		let listening = http.get(format!("{url}/status")).send().await.expect("liveness");
		assert_eq!(listening.status(), reqwest::StatusCode::OK);
		assert!(matches!(
			connect_async(format!("ws://{}/rpc", server.address)).await,
			Err(tokio_tungstenite::tungstenite::Error::Http(response))
				if response.status() == 503
		));
		let version =
			client.request(serde_json::json!({ "id": "version", "method": "version" })).await;
		assert!(version["result"].as_str().expect("version").ends_with("draining"));
		let rejected = client
			.request(serde_json::json!({
				"id": "rejected",
				"method": "query",
				"params": ["LIVE SELECT * FROM draining_demo;"],
			}))
			.await;
		assert_eq!(rejected["result"][0]["status"], "ERR", "{rejected}");
		client
			.send(serde_json::json!({
				"id": "write",
				"method": "query",
				"params": ["CREATE draining_demo:one;"],
			}))
			.await;
		let mut wrote = false;
		let mut notified = false;
		for _ in 0..2 {
			let msg = client.recv().await;
			if msg["id"] == "write" {
				wrote = msg["result"][0]["status"] == "OK";
			} else {
				notified = msg["result"]["action"] == "CREATE";
			}
		}
		assert!(wrote && notified);
		let resumed =
			http.delete(&drain).basic_auth(USER, Some(PASS)).send().await.expect("cancel drain");
		assert_eq!(resumed.status(), reqwest::StatusCode::OK);
		let mut restored = server.connect().await;
		let version =
			restored.request(serde_json::json!({ "id": "version", "method": "version" })).await;
		assert!(!version["result"].as_str().expect("version").ends_with("draining"));
	});
}

/// An ordinary buffered `query` and live notifications keep flowing while a
/// stream occupies the connection: frames interleave rather than block.
#[test]
fn a_stream_does_not_block_the_connection() {
	with_big_stack(|| async {
		let server = TestServer::start().await;
		let mut client = server.connect().await;

		client
			.send(serde_json::json!({
				"id": "bg",
				"method": "query_stream",
				"params": ["SLEEP 2s; RETURN 'done';"],
			}))
			.await;
		loop {
			let msg = client.recv().await;
			if msg["id"] == "bg" && frame_tag(&msg) == Some("begin") {
				break;
			}
		}

		// A buffered query on the same connection answers while the stream is
		// mid-SLEEP.
		let response = client
			.request(serde_json::json!({ "id": "fg", "method": "query", "params": ["RETURN 7"] }))
			.await;
		assert!(response.get("error").is_none(), "the interleaved query succeeds: {response}");
		assert_eq!(response["result"][0]["result"], 7);

		// And the stream still completes normally afterwards.
		loop {
			let msg = client.recv().await;
			if msg["id"] == "bg" && frame_tag(&msg) == Some("end") {
				let end = &msg["result"];
				assert!(end.get("error").is_none(), "the stream ends cleanly: {msg}");
				break;
			}
		}
	});
}
