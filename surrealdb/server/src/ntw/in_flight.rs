//! Keeps an HTTP request counted in flight until its connection has written the whole response.
//!
//! A response body is finished long before its bytes are: the protocol layer takes a frame of any
//! size at once and writes it as the client reads. So the count follows the bytes instead. The
//! body and every frame it yielded share one [`InFlight`], which goes when the last of them is
//! dropped: written, or given up because the stream or the connection ended. What was copied
//! rather than kept (a head, the end of a chunked body, a small or a TLS write) may still wait in
//! the protocol layer then, so the permit is handed to the connection, which releases it once it
//! has flushed its stream.
//!
//! "Written" means handed to the operating system, which goes on delivering it when the process
//! exits.
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};

use axum::Extension;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::middleware::{AddExtension, Next};
use axum::response::Response;
use axum_server::accept::Accept;
use http::StatusCode;
use http_body::{Body as HttpBody, Frame, SizeHint};
use surrealdb_core::kvs::{DrainPermit, DrainTracker};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tower::Layer;

/// Runs `request`, counted by `tracker` until its response is written.
pub(super) async fn track(
	tracker: &Arc<DrainTracker>,
	user_route: bool,
	request: Request,
	next: Next,
) -> Response {
	let mut in_flight = InFlight {
		permit: Some(tracker.http(user_route)),
		connection: request.extensions().get::<Connection>().cloned(),
	};
	let response = next.run(request).await;
	if response.status() == StatusCode::SWITCHING_PROTOCOLS {
		// The connection stops being HTTP, and may stay silent. A WebSocket has a count of its own.
		in_flight.permit.take();
	}
	let in_flight = Arc::new(in_flight);
	response.map(|body| {
		Body::new(TrackedBody {
			body,
			in_flight,
		})
	})
}

/// One counted request. Without a tracked connection, as in an embedder serving the router with
/// an acceptor of its own, the permit is released as soon as nothing holds a byte of the response.
struct InFlight {
	permit: Option<DrainPermit>,
	connection: Option<Connection>,
}

impl Drop for InFlight {
	fn drop(&mut self) {
		if let (Some(permit), Some(connection)) = (self.permit.take(), &self.connection) {
			connection.release_when_flushed(permit);
		}
	}
}

struct TrackedBody {
	body: Body,
	in_flight: Arc<InFlight>,
}

/// The bytes of one frame, counted for as long as any view of them is held.
struct TrackedBytes {
	bytes: Bytes,
	_in_flight: Arc<InFlight>,
}

impl AsRef<[u8]> for TrackedBytes {
	fn as_ref(&self) -> &[u8] {
		&self.bytes
	}
}

impl HttpBody for TrackedBody {
	type Data = Bytes;
	type Error = axum::Error;

	fn poll_frame(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
	) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
		let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
		Poll::Ready(frame.map(|frame| {
			frame.map(|frame| {
				frame.map_data(|bytes| {
					if bytes.is_empty() {
						return bytes;
					}
					Bytes::from_owner(TrackedBytes {
						bytes,
						_in_flight: Arc::clone(&self.in_flight),
					})
				})
			})
		}))
	}

	fn is_end_stream(&self) -> bool {
		self.body.is_end_stream()
	}

	fn size_hint(&self) -> SizeHint {
		self.body.size_hint()
	}
}

/// The responses a connection was given and may not have written yet.
#[derive(Clone, Default)]
pub struct Connection(Arc<Mutex<Unflushed>>);

#[derive(Default)]
struct Unflushed {
	closed: bool,
	/// Handed over since the last flush.
	queued: Vec<DrainPermit>,
	/// Handed over before the last flush, which may have begun before the last of the response
	/// reached the protocol layer: an HTTP/2 response is produced by a task of its own. The next
	/// flush covers it.
	flushing: Vec<DrainPermit>,
	/// The task driving the connection, which flushes its stream each time it runs.
	task: Option<Waker>,
}

impl Connection {
	fn lock(&self) -> MutexGuard<'_, Unflushed> {
		self.0.lock().unwrap_or_else(PoisonError::into_inner)
	}

	fn release_when_flushed(&self, permit: DrainPermit) {
		let mut state = self.lock();
		if state.closed {
			return;
		}
		state.queued.push(permit);
		// An idle connection would otherwise not flush again until its next request.
		let task = state.task.clone();
		drop(state);
		if let Some(task) = task {
			task.wake();
		}
	}

	fn driven_by(&self, task: &Waker) {
		let mut state = self.lock();
		if !state.task.as_ref().is_some_and(|known| known.will_wake(task)) {
			state.task = Some(task.clone());
		}
	}

	fn flushed(&self) {
		let mut state = self.lock();
		if state.flushing.is_empty() && state.queued.is_empty() {
			return;
		}
		let queued = std::mem::take(&mut state.queued);
		let written = std::mem::replace(&mut state.flushing, queued);
		let again = state.task.clone().filter(|_| !state.flushing.is_empty());
		drop(state);
		drop(written);
		if let Some(task) = again {
			task.wake();
		}
	}

	fn closed(&self) {
		let mut state = self.lock();
		state.closed = true;
		let left = (std::mem::take(&mut state.queued), std::mem::take(&mut state.flushing));
		drop(state);
		drop(left);
	}
}

/// A connection's stream, telling [`Connection`] when it is flushed and when it is gone.
pub struct TrackedStream<I> {
	stream: I,
	connection: Connection,
}

impl<I> Drop for TrackedStream<I> {
	fn drop(&mut self) {
		self.connection.closed();
	}
}

impl<I: AsyncRead + Unpin> AsyncRead for TrackedStream<I> {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.stream).poll_read(cx, buf)
	}
}

impl<I: AsyncWrite + Unpin> AsyncWrite for TrackedStream<I> {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.stream).poll_write(cx, buf)
	}

	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
	}

	fn is_write_vectored(&self) -> bool {
		self.stream.is_write_vectored()
	}

	// Both protocols flush the stream only after writing out everything they buffered.
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.connection.driven_by(cx.waker());
		ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
		self.connection.flushed();
		Poll::Ready(Ok(()))
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.stream).poll_shutdown(cx)
	}
}

fn attach<I, S>(stream: I, service: S) -> (TrackedStream<I>, AddExtension<S, Connection>) {
	let connection = Connection::default();
	let service = Extension(connection.clone()).layer(service);
	let stream = TrackedStream {
		stream,
		connection,
	};
	(stream, service)
}

/// Accepts connections whose requests count as in flight, for `/_internal/drain`, until their
/// responses are written. Wraps the acceptor that yields the stream HTTP is spoken on, so a TLS
/// acceptor goes inside.
#[derive(Clone, Debug)]
pub struct InFlightAcceptor<A>(A);

impl<A> InFlightAcceptor<A> {
	pub fn new(inner: A) -> Self {
		Self(inner)
	}
}

impl<A, I, S> Accept<I, S> for InFlightAcceptor<A>
where
	A: Accept<I, S>,
	A::Future: Send + 'static,
{
	type Stream = TrackedStream<A::Stream>;
	type Service = AddExtension<A::Service, Connection>;
	type Future = Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Self::Service)>> + Send>>;

	fn accept(&self, stream: I, service: S) -> Self::Future {
		let accepted = self.0.accept(stream, service);
		Box::pin(async move {
			let (stream, service) = accepted.await?;
			Ok(attach(stream, service))
		})
	}
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use axum::Router;
	use axum::middleware::from_fn;
	use axum::routing::get;
	use hyper_util::rt::{TokioExecutor, TokioIo};
	use hyper_util::server::conn::auto;
	use hyper_util::service::TowerToHyperService;
	use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};

	use super::*;

	const LARGE: usize = 200_000;

	/// A server end that can refuse vectored writes, as TLS streams do and to which HTTP/1 then
	/// writes copies, and can break after a number of bytes.
	struct Wire {
		stream: DuplexStream,
		vectored: bool,
		breaks_after: usize,
	}

	impl AsyncRead for Wire {
		fn poll_read(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			buf: &mut ReadBuf<'_>,
		) -> Poll<io::Result<()>> {
			Pin::new(&mut self.stream).poll_read(cx, buf)
		}
	}

	impl AsyncWrite for Wire {
		fn poll_write(
			mut self: Pin<&mut Self>,
			cx: &mut Context<'_>,
			buf: &[u8],
		) -> Poll<io::Result<usize>> {
			if self.breaks_after == 0 {
				return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
			}
			let most = buf.len().min(self.breaks_after);
			let wrote = ready!(Pin::new(&mut self.stream).poll_write(cx, &buf[..most]))?;
			self.breaks_after -= wrote;
			Poll::Ready(Ok(wrote))
		}
		fn is_write_vectored(&self) -> bool {
			self.vectored
		}
		fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.stream).poll_flush(cx)
		}
		fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
			Pin::new(&mut self.stream).poll_shutdown(cx)
		}
	}

	fn chunks(parts: Vec<io::Result<Bytes>>) -> Body {
		Body::from_stream(futures::stream::iter(parts))
	}

	/// Serves one connection the way the server does, and returns the client's end.
	fn serve(
		tracker: &Arc<DrainTracker>,
		buffer: usize,
		vectored: bool,
		breaks_after: usize,
	) -> DuplexStream {
		let tracker = Arc::clone(tracker);
		let app = Router::new()
			.route("/block", get(|| async { vec![b'x'; LARGE] }))
			.route(
				"/stream",
				get(|| async {
					chunks(vec![
						Ok(vec![b'x'; 5000].into()),
						Ok(vec![b'y'; 700].into()),
						Ok("end".into()),
					])
				}),
			)
			.route("/empty", get(|| async { StatusCode::NO_CONTENT }))
			.route(
				"/fails",
				get(|| async { chunks(vec![Ok("some".into()), Err(io::ErrorKind::Other.into())]) }),
			)
			.layer(from_fn(move |request, next| {
				let tracker = Arc::clone(&tracker);
				async move { track(&tracker, true, request, next).await }
			}));
		let (client, stream) = duplex(buffer);
		let wire = Wire {
			stream,
			vectored,
			breaks_after,
		};
		let (stream, service) = attach(wire, app);
		tokio::spawn(async move {
			let _ = auto::Builder::new(TokioExecutor::new())
				.serve_connection_with_upgrades(
					TokioIo::new(stream),
					TowerToHyperService::new(service),
				)
				.await;
		});
		client
	}

	async fn send(client: &mut DuplexStream, path: &str, connection: &str) {
		let request = format!("GET {path} HTTP/1.1\r\nhost: t\r\nconnection: {connection}\r\n\r\n");
		client.write_all(request.as_bytes()).await.unwrap();
	}

	async fn stays(tracker: &DrainTracker, count: usize) {
		for _ in 0..30 {
			assert_eq!(tracker.snapshot().http, count);
			tokio::time::sleep(Duration::from_millis(5)).await;
		}
	}

	async fn reaches_zero(tracker: &DrainTracker) {
		tokio::time::timeout(Duration::from_secs(10), async {
			while tracker.snapshot().http != 0 {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		})
		.await
		.expect("the request stayed counted");
		stays(tracker, 0).await;
	}

	#[tokio::test]
	async fn a_response_is_counted_until_its_last_byte_is_written() {
		for vectored in [true, false] {
			for path in ["/block", "/stream", "/empty"] {
				let tracker = Arc::new(DrainTracker::default());
				let mut client = serve(&tracker, 16, vectored, usize::MAX);
				send(&mut client, path, "close").await;
				let mut whole = Vec::new();
				client.read_to_end(&mut whole).await.unwrap();
				reaches_zero(&tracker).await;

				// The same response again. The pipe holds 16 bytes, so this leaves the server one.
				let mut client = serve(&tracker, 16, vectored, usize::MAX);
				send(&mut client, path, "close").await;
				let mut most = vec![0; 1];
				client.read_exact(&mut most).await.unwrap();
				stays(&tracker, 1).await;
				let mut most = vec![0; whole.len() - 1 - 17];
				client.read_exact(&mut most).await.unwrap();
				stays(&tracker, 1).await;
				let mut rest = Vec::new();
				client.read_to_end(&mut rest).await.unwrap();
				assert_eq!(rest.len(), 17, "{path}");
				reaches_zero(&tracker).await;
			}
		}
	}

	#[tokio::test]
	async fn an_idle_kept_alive_connection_counts_nothing() {
		for vectored in [true, false] {
			let tracker = Arc::new(DrainTracker::default());
			let mut client = serve(&tracker, 1024, vectored, usize::MAX);
			for path in ["/block", "/empty", "/stream", "/block"] {
				send(&mut client, path, "keep-alive").await;
				let mut read = Vec::new();
				loop {
					assert_ne!(client.read_buf(&mut read).await.unwrap(), 0, "{path}");
					let written = match path {
						"/block" => read.iter().filter(|byte| **byte == b'x').count() == LARGE,
						"/stream" => read.ends_with(b"\r\nend\r\n0\r\n\r\n"),
						_ => read.ends_with(b"\r\n\r\n"),
					};
					if written {
						break;
					}
					if path == "/block" && read.len() < LARGE / 2 {
						assert_eq!(tracker.snapshot().http, 1, "after {} bytes", read.len());
					}
				}
				reaches_zero(&tracker).await;
			}
			// Still open: it answers again.
			send(&mut client, "/empty", "keep-alive").await;
			assert_ne!(client.read(&mut [0; 512]).await.unwrap(), 0);
			reaches_zero(&tracker).await;
		}
	}

	#[tokio::test]
	async fn a_lost_client_a_broken_stream_and_a_failed_body_end_the_count() {
		for path in ["/block", "/stream"] {
			let tracker = Arc::new(DrainTracker::default());
			let mut client = serve(&tracker, 16, true, usize::MAX);
			send(&mut client, path, "keep-alive").await;
			client.read_exact(&mut [0; 40]).await.unwrap();
			stays(&tracker, 1).await;
			drop(client);
			reaches_zero(&tracker).await;

			// The write fails while the client is still there.
			let mut client = serve(&tracker, 1 << 20, true, 300);
			send(&mut client, path, "keep-alive").await;
			let mut read = Vec::new();
			client.read_to_end(&mut read).await.unwrap();
			assert_eq!(read.len(), 300);
			reaches_zero(&tracker).await;
		}
		let tracker = Arc::new(DrainTracker::default());
		let mut client = serve(&tracker, 1024, true, usize::MAX);
		send(&mut client, "/fails", "keep-alive").await;
		client.read_to_end(&mut Vec::new()).await.unwrap();
		reaches_zero(&tracker).await;
	}

	#[tokio::test]
	async fn an_http2_response_is_counted_while_flow_control_holds_it() {
		let tracker = Arc::new(DrainTracker::default());
		let client = serve(&tracker, 1 << 20, true, usize::MAX);
		let (mut requests, connection) =
			hyper::client::conn::http2::Builder::new(TokioExecutor::new())
				.initial_stream_window_size(1024)
				.handshake::<_, Body>(TokioIo::new(client))
				.await
				.unwrap();
		tokio::spawn(connection);
		let request = |path: &str| {
			http::Request::builder().uri(format!("http://t{path}")).body(Body::empty()).unwrap()
		};
		// The stream is flushed and idle: only the client's window holds the body back.
		let held = requests.send_request(request("/block")).await.unwrap();
		stays(&tracker, 1).await;
		// Another response ending on the same connection leaves this one counted.
		let empty = requests.send_request(request("/empty")).await.unwrap();
		assert_eq!(empty.status(), StatusCode::NO_CONTENT);
		tokio::time::timeout(Duration::from_secs(10), async {
			while tracker.snapshot().http != 1 {
				tokio::time::sleep(Duration::from_millis(1)).await;
			}
		})
		.await
		.unwrap();
		stays(&tracker, 1).await;
		let body = axum::body::to_bytes(Body::new(held.into_body()), usize::MAX).await.unwrap();
		assert_eq!(body.len(), LARGE);
		reaches_zero(&tracker).await;
		let body = requests.send_request(request("/stream")).await.unwrap().into_body();
		assert_eq!(axum::body::to_bytes(Body::new(body), usize::MAX).await.unwrap().len(), 5703);
		reaches_zero(&tracker).await;
		// A response the client gives up, on a connection that stays.
		let reset = requests.send_request(request("/block")).await.unwrap();
		stays(&tracker, 1).await;
		drop(reset);
		reaches_zero(&tracker).await;
		assert!(requests.send_request(request("/empty")).await.is_ok());
		reaches_zero(&tracker).await;
		let lost = requests.send_request(request("/block")).await.unwrap();
		stays(&tracker, 1).await;
		drop((requests, lost));
		reaches_zero(&tracker).await;
	}
}
