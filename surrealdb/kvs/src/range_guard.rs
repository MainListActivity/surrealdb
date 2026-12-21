//! Per-site, process-local empty range observations. Never accept key material.

use std::sync::Mutex;
use std::time::Duration;

use web_time::Instant;

/// One static per guard, shared across transactions and threads.
#[derive(Default)]
pub struct RangeGuard(Mutex<(u64, Option<Instant>)>);

impl RangeGuard {
	/// Record even suppressed hits. Never fail a query on a poisoned diagnostics lock.
	pub fn hit(&self, site: &'static str, path: &'static str) {
		if let Some(total) = self.record(Instant::now()) {
			tracing::warn!(parent: None, site, path, total, "empty range guarded");
		}
	}

	fn record(&self, now: Instant) -> Option<u64> {
		let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
		state.0 = state.0.saturating_add(1);
		if state.1.is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(60))
		{
			return None;
		}
		state.1 = Some(now);
		Some(state.0)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn range_guard_counts_suppressed_hits_and_limits_each_site_independently() {
		let a = RangeGuard::default();
		let b = RangeGuard::default();
		let now = Instant::now();
		assert_eq!(a.record(now), Some(1));
		assert_eq!(a.record(now + Duration::from_millis(59999)), None);
		assert_eq!(b.record(now), Some(1));
		assert_eq!(a.record(now + Duration::from_secs(60)), Some(3));
	}

	#[test]
	fn range_guard_has_one_winner_across_threads() {
		let guard = RangeGuard::default();
		let now = Instant::now();
		std::thread::scope(|s| {
			let jobs: Vec<_> = (0..8).map(|_| s.spawn(|| guard.record(now))).collect();
			assert_eq!(jobs.into_iter().filter_map(|j| j.join().unwrap()).count(), 1);
		});
		assert_eq!(guard.record(now + Duration::from_secs(60)), Some(9));
	}
}
