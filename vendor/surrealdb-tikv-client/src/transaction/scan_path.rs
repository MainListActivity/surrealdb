// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

//! Fixed labels only. The scope follows the future, not the executor thread.

use std::future::Future;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanPath {
    IndexScan,
    Continuation,
    HealthProbe,
    Unclassified,
}

tokio::task_local! {
    static PATH: ScanPath;
}

impl ScanPath {
    pub async fn scope<F: Future>(self, future: F) -> F::Output {
        PATH.scope(self, future).await
    }

    fn current() -> Self {
        PATH.try_with(|path| *path).unwrap_or(Self::Unclassified)
    }
}

// The standalone client cannot depend on its consumer's KVS diagnostics.
#[derive(Default)]
struct Counter(Mutex<(u64, Option<Instant>)>);

impl Counter {
    fn record(&self, now: Instant) -> Option<u64> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.0 = state.0.saturating_add(1);
        if state
            .1
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(60))
        {
            return None;
        }
        state.1 = Some(now);
        Some(state.0)
    }
}

pub(super) fn guarded() {
    static HITS: std::sync::OnceLock<Counter> = std::sync::OnceLock::new();
    if let Some(total) = HITS.get_or_init(Counter::default).record(Instant::now()) {
        log::warn!(
            "empty range guarded site=tikv.scan_and_fetch path={:?} total={}",
            ScanPath::current(),
            total
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_guard_rate_limit_includes_suppressed_calls() {
        let hits = Counter::default();
        let now = Instant::now();
        assert_eq!(hits.record(now), Some(1));
        assert_eq!(hits.record(now + Duration::from_millis(59999)), None);
        assert_eq!(hits.record(now + Duration::from_secs(60)), Some(3));
    }

    #[test]
    fn range_guard_restores_nested_paths() {
        futures::executor::block_on(ScanPath::IndexScan.scope(async {
            let path = ScanPath::Continuation
                .scope(async { ScanPath::current() })
                .await;
            assert_eq!(path, ScanPath::Continuation);
            assert_eq!(ScanPath::current(), ScanPath::IndexScan);
        }));
        assert_eq!(ScanPath::current(), ScanPath::Unclassified);
    }
}
