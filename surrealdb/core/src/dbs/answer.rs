//! Row batches retained for a whole answer. A real stream, including a
//! database export, does not accumulate these bytes. This measures payloads,
//! leaving headroom for scan buffers, concatenation and transport copies.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::exec::config::ExecConfig;
use crate::expr::{ControlFlow, FlowResult};
use crate::kvs::DatastoreError;

#[derive(Debug)]
pub(super) struct Answer {
	max: usize,
	shared: usize,
	total: Arc<AtomicUsize>,
	held: usize,
}

impl Answer {
	pub(super) fn new(config: &ExecConfig) -> Self {
		Self {
			max: config.answer_max_bytes,
			shared: config.answers_max_bytes,
			total: Arc::clone(&config.answer_bytes),
			held: 0,
		}
	}

	pub(super) fn enabled(&self) -> bool {
		self.max != 0 || self.shared != 0
	}

	pub(super) fn held(&self) -> usize {
		self.held
	}

	// Keep the first MiB of each request independent so a full pool of
	// large reads cannot block a small query. Scale down for small pools.
	fn pooled(&self, bytes: usize) -> usize {
		bytes.saturating_sub((self.shared / 64).min(1 << 20))
	}

	pub(super) fn charge(&mut self, bytes: usize) -> FlowResult<()> {
		let refuse = || ControlFlow::Err(DatastoreError::QueryBeyondMemoryThreshold.into());
		let next = self.held.checked_add(bytes).ok_or_else(refuse)?;
		if self.max != 0 && next > self.max {
			return Err(refuse());
		}
		if self.shared != 0 {
			let delta = self.pooled(next) - self.pooled(self.held);
			if delta != 0 {
				self.total
					.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
						n.checked_add(delta).filter(|&v| v <= self.shared)
					})
					.map_err(|_| refuse())?;
			}
		}
		self.held = next;
		Ok(())
	}

	pub(super) fn restore(&mut self, held: usize) {
		if self.shared != 0 {
			let delta = self.pooled(self.held) - self.pooled(held);
			if delta != 0 {
				self.total.fetch_sub(delta, Ordering::Relaxed);
			}
		}
		self.held = held;
	}
}

impl Drop for Answer {
	fn drop(&mut self) {
		self.restore(0);
	}
}

#[test]
fn answer_limits_are_atomic_and_returned_on_retry_and_drop() {
	let config = ExecConfig {
		answer_max_bytes: 100,
		answers_max_bytes: 128,
		..Default::default()
	};
	let mut first = Answer::new(&config);
	let mut second = Answer::new(&config);
	assert!(first.charge(100).is_ok());
	assert!(first.charge(1).is_err());
	assert!(second.charge(32).is_ok());
	assert!(second.charge(1).is_err());
	assert!(Answer::new(&config).charge(2).is_ok());
	first.restore(50);
	assert!(second.charge(50).is_ok());
	drop(first);
	assert!(second.charge(18).is_ok());
	drop(second);
	assert_eq!(config.answer_bytes.load(Ordering::Relaxed), 0);
}
