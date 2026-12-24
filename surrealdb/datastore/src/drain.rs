//! Per-process work visible to graceful drain; nothing here is written to storage.
use std::sync::Arc;

use parking_lot::Mutex;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Counts {
	draining: bool,
	http: usize,
	client_http: usize,
	websockets: usize,
	writers: usize,
	commits: usize,
	indeterminate: bool,
	jobs: usize,
	coordination: usize,
}

#[derive(Default, Debug)]
pub struct DrainTracker(Mutex<Counts>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DrainSnapshot {
	pub draining: bool,
	pub http: usize,
	pub websockets: usize,
	/// Includes transactions currently committing.
	pub writers: usize,
	/// None means a submitted commit lost its definitive outcome.
	pub commits: Option<usize>,
	pub maintenance: usize,
}

#[derive(Clone, Copy)]
enum Kind {
	ClientHttp,
	Http,
	WebSocket,
	Job,
	Coordinator,
}

#[must_use]
pub struct DrainPermit(Arc<DrainTracker>, Kind);

impl DrainTracker {
	pub fn set_draining(&self, value: bool) {
		self.0.lock().draining = value;
	}

	pub fn snapshot(&self) -> DrainSnapshot {
		let c = self.0.lock();
		DrainSnapshot {
			draining: c.draining,
			http: c.http,
			websockets: c.websockets,
			writers: c.writers,
			commits: (!c.indeterminate).then_some(c.commits),
			maintenance: c.jobs + c.coordination,
		}
	}

	pub fn is_draining(&self) -> bool {
		self.0.lock().draining
	}

	pub fn http(self: &Arc<Self>, user_route: bool) -> DrainPermit {
		let mut c = self.0.lock();
		c.http += 1;
		let k = if user_route && !c.draining {
			c.client_http += 1;
			Kind::ClientHttp
		} else {
			Kind::Http
		};
		DrainPermit(Arc::clone(self), k)
	}

	/// Covers the handoff from HTTP upgrade until the socket task finishes.
	pub fn websocket(self: &Arc<Self>) -> DrainPermit {
		self.0.lock().websockets += 1;
		DrainPermit(Arc::clone(self), Kind::WebSocket)
	}

	/// The admission decision and increment share the drain transition lock.
	pub fn try_maintenance(self: &Arc<Self>) -> Option<DrainPermit> {
		let mut c = self.0.lock();
		if c.draining {
			return None;
		}
		c.jobs += 1;
		Some(DrainPermit(Arc::clone(self), Kind::Job))
	}

	/// A continuation of work already admitted, acquired before detaching its child.
	pub fn maintenance_continuation(self: &Arc<Self>) -> DrainPermit {
		self.0.lock().jobs += 1;
		DrainPermit(Arc::clone(self), Kind::Job)
	}

	/// Membership, write barriers and LIVE delivery can be needed by admitted work.
	/// Neither drain polling nor another coordinator alone reopens admission.
	pub fn coordination(self: &Arc<Self>, pending_live: usize) -> Option<DrainPermit> {
		let mut c = self.0.lock();
		if c.draining
			&& c.client_http == 0
			&& c.websockets == 0
			&& c.writers == 0
			&& c.jobs == 0
			&& pending_live == 0
		{
			return None;
		}
		c.coordination += 1;
		Some(DrainPermit(Arc::clone(self), Kind::Coordinator))
	}

	pub(crate) fn writer(self: &Arc<Self>) -> Box<DrainWriter> {
		self.0.lock().writers += 1;
		Box::new(DrainWriter {
			tracker: Arc::clone(self),
			open: Mutex::new(true),
		})
	}
}

impl Drop for DrainPermit {
	fn drop(&mut self) {
		let mut c = self.0.0.lock();
		match self.1 {
			Kind::ClientHttp => {
				c.client_http -= 1;
				c.http -= 1;
			}
			Kind::Http => c.http -= 1,
			Kind::WebSocket => c.websockets -= 1,
			Kind::Job => c.jobs -= 1,
			Kind::Coordinator => c.coordination -= 1,
		}
	}
}

pub(crate) struct DrainWriter {
	tracker: Arc<DrainTracker>,
	open: Mutex<bool>,
}

impl DrainWriter {
	pub(crate) fn close(&self) {
		let mut open = self.open.lock();
		if *open {
			self.tracker.0.lock().writers -= 1;
			*open = false;
		}
	}

	pub(crate) fn committing(&self) -> CommitGuard<'_> {
		self.tracker.0.lock().commits += 1;
		CommitGuard {
			tracker: &self.tracker,
			known: false,
		}
	}
}

impl Drop for DrainWriter {
	fn drop(&mut self) {
		self.close();
	}
}

pub(crate) struct CommitGuard<'a> {
	tracker: &'a DrainTracker,
	known: bool,
}

impl CommitGuard<'_> {
	pub(crate) fn returned(mut self, known: bool) {
		self.known = known;
	}
}

impl Drop for CommitGuard<'_> {
	fn drop(&mut self) {
		let mut c = self.tracker.0.lock();
		c.commits -= 1;
		// A cancelled committing future or an unknown backend result is not zero.
		// The condition is local and sticky across a cancelled/restarted drain.
		c.indeterminate |= !self.known;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn an_admitted_job_finishes_but_drain_blocks_further_claims() {
		let t = Arc::new(DrainTracker::default());
		let job = t.try_maintenance().unwrap();
		t.set_draining(true);
		assert!(t.try_maintenance().is_none());
		let child = t.maintenance_continuation();
		drop(job);
		assert_eq!(t.snapshot().maintenance, 1);
		drop(child);
		assert_eq!(t.snapshot().maintenance, 0);
		assert!(t.coordination(0).is_none());
		t.set_draining(false);
		assert!(t.try_maintenance().is_some());
	}

	#[test]
	fn committing_is_a_subset_of_open_and_unknown_is_not_zero() {
		let t = Arc::new(DrainTracker::default());
		let w = t.writer();
		assert_eq!((t.snapshot().writers, t.snapshot().commits), (1, Some(0)));
		let guard = w.committing();
		assert_eq!((t.snapshot().writers, t.snapshot().commits), (1, Some(1)));
		guard.returned(true);
		w.close();
		w.close();
		assert_eq!((t.snapshot().writers, t.snapshot().commits), (0, Some(0)));
		let other = t.writer();
		drop(other.committing());
		drop(other);
		t.set_draining(false);
		t.set_draining(true);
		assert_eq!(t.snapshot().commits, None);
	}

	#[test]
	fn only_existing_clients_or_pending_deliveries_keep_coordination_alive() {
		let t = Arc::new(DrainTracker::default());
		let client = t.http(true);
		let socket = t.websocket();
		t.set_draining(true);
		let probe = t.http(false);
		let coord = t.coordination(0).unwrap();
		drop(client);
		assert!(t.coordination(0).is_some());
		drop(socket);
		assert!(t.coordination(0).is_none());
		assert!(t.coordination(1).is_some());
		drop((probe, coord));
		assert_eq!((t.snapshot().http, t.snapshot().maintenance), (0, 0));
	}
}
