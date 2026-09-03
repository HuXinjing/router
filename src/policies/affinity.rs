//! Session affinity with a load-aware fallback.

use super::{
    hash_key, LoadBalancingPolicy, PowerOfTwoPolicy, RendezvousHashPolicy, RequestHeaders,
};
use crate::core::Worker;
use std::sync::Arc;

/// Uses rendezvous hashing when a stable session/user key is present and
/// power-of-two choices otherwise.
#[derive(Debug, Default)]
pub struct AffinityPolicy {
    affinity: RendezvousHashPolicy,
    fallback: PowerOfTwoPolicy,
}

impl AffinityPolicy {
    pub fn new() -> Self {
        Self::default()
    }
}

impl LoadBalancingPolicy for AffinityPolicy {
    fn select_worker_with_headers(
        &self,
        workers: &[Arc<dyn Worker>],
        request_text: Option<&str>,
        headers: Option<&RequestHeaders>,
    ) -> Option<usize> {
        let has_affinity_key = headers
            .and_then(hash_key::extract_hash_key_from_headers)
            .or_else(|| hash_key::extract_hash_key_from_body(request_text))
            .is_some();
        if has_affinity_key {
            self.affinity
                .select_worker_with_headers(workers, request_text, headers)
        } else {
            self.fallback
                .select_worker_with_headers(workers, request_text, headers)
        }
    }

    fn name(&self) -> &'static str {
        "affinity"
    }

    fn needs_request_text(&self) -> bool {
        true
    }

    fn needs_headers(&self) -> bool {
        true
    }

    fn update_loads(&self, loads: &std::collections::HashMap<String, isize>) {
        self.fallback.update_loads(loads);
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{BasicWorker, WorkerType};

    fn workers() -> Vec<Arc<dyn Worker>> {
        vec![
            Arc::new(BasicWorker::new(
                "http://a:8000".into(),
                WorkerType::Regular,
            )),
            Arc::new(BasicWorker::new(
                "http://b:8000".into(),
                WorkerType::Regular,
            )),
        ]
    }

    #[test]
    fn session_header_is_sticky() {
        let policy = AffinityPolicy::new();
        let workers = workers();
        let headers = RequestHeaders::from([("x-session-id".into(), "session-1".into())]);
        let first = policy.select_worker_with_headers(&workers, None, Some(&headers));
        for _ in 0..20 {
            assert_eq!(
                policy.select_worker_with_headers(&workers, None, Some(&headers)),
                first
            );
        }
    }

    #[test]
    fn no_affinity_key_prefers_lower_load() {
        let policy = AffinityPolicy::new();
        let workers = workers();
        for _ in 0..10 {
            workers[0].increment_load();
        }
        for _ in 0..20 {
            assert_eq!(policy.select_worker(&workers, None), Some(1));
        }
    }
}
