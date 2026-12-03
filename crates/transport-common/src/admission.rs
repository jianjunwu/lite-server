//! P-FLOW (§4.0.9): global in-flight admission control.
//!
//! A process-wide cap on concurrently-admitted *inference* requests, used to
//! shed load before memory/CPU saturate. Health and admin traffic is exempt
//! (probes must stay reachable under load) — the exemption is enforced by the
//! callers (HTTP middleware / gRPC handler), which classify the endpoint and
//! only acquire for inference.
//!
//! The exemption is a named priority classification ([`AdmissionPriority`]),
//! highest headroom first:
//!
//! 1. `System` — health probes and the admin control plane. Never counted
//!    against the inference budget: a saturated server must still answer
//!    /livez//readyz (or Kubernetes kills the pod mid-saturation) and must
//!    still serve the admin RPCs (an operator must be able to inspect and
//!    drain it). On gRPC this tier holds by construction: health and admin
//!    are separate tonic services that never call `acquire_admission`.
//! 2. `Inference` — normal dataplane traffic; the only tier counted against
//!    the `max_inflight` cap.
//! 3. `Background` — reserved for bulk/maintenance work (no producer today);
//!    when one appears it yields to both tiers above rather than sharing the
//!    inference budget.
//!
//! `cap == 0` means unlimited (the default): `try_acquire` always succeeds and
//! the returned guard is a no-op, so behaviour is unchanged when the operator
//! has not configured a cap.

use engine::access_control::EndpointClass;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Headroom tier for the global in-flight cap — see the module comment for
/// the full classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionPriority {
    /// Health probes and the admin control plane: never counted against the
    /// inference budget, so saturation cannot starve them.
    System,
    /// Normal inference traffic: the tier the `max_inflight` cap bounds.
    Inference,
    /// Reserved for bulk/maintenance work (no producer today); yields to both
    /// tiers above.
    Background,
}

impl AdmissionPriority {
    /// Whether this tier is counted against the global inference cap. Only
    /// the Inference tier is: System bypasses it (the headroom guarantee) and
    /// Background would carry its own, stricter budget.
    pub const fn counted_against_inference_cap(self) -> bool {
        matches!(self, Self::Inference)
    }
}

impl From<EndpointClass> for AdmissionPriority {
    /// Health and admin endpoints share the System tier: both must stay
    /// reachable while inference admission is rejecting.
    fn from(class: EndpointClass) -> Self {
        match class {
            EndpointClass::Health | EndpointClass::Admin => Self::System,
            EndpointClass::Inference => Self::Inference,
        }
    }
}

#[derive(Clone)]
pub struct AdmissionCounter {
    inner: Arc<Inner>,
}

struct Inner {
    current: AtomicUsize,
    cap: usize,
}

impl AdmissionCounter {
    /// `cap == 0` → unlimited (always admits).
    pub fn new(cap: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                current: AtomicUsize::new(0),
                cap,
            }),
        }
    }

    /// Configured cap; 0 = unlimited.
    pub fn cap(&self) -> usize {
        self.inner.cap
    }

    /// Currently-admitted count.
    pub fn current(&self) -> usize {
        self.inner.current.load(Ordering::Relaxed)
    }

    /// Try to admit one request. Returns a guard on success (drop it to
    /// release the slot) or `None` if the cap is saturated.
    pub fn try_acquire(&self) -> Option<AdmissionGuard> {
        let cap = self.inner.cap;
        if cap == 0 {
            return Some(AdmissionGuard { inner: None });
        }
        loop {
            let c = self.inner.current.load(Ordering::Acquire);
            if c >= cap {
                return None;
            }
            if self
                .inner
                .current
                .compare_exchange_weak(c, c + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(AdmissionGuard {
                    inner: Some(self.inner.clone()),
                });
            }
        }
    }
}

/// RAII slot: dropping releases the admission slot (no-op when cap is 0).
pub struct AdmissionGuard {
    inner: Option<Arc<Inner>>,
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        if let Some(inner) = &self.inner {
            inner.current.fetch_sub(1, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_zero_is_unlimited_and_does_not_count() {
        let ac = AdmissionCounter::new(0);
        let g1 = ac.try_acquire().expect("cap 0 always admits");
        let g2 = ac.try_acquire().expect("cap 0 always admits");
        // unlimited → no counting observed
        assert_eq!(ac.current(), 0);
        drop(g1);
        drop(g2);
        assert_eq!(ac.current(), 0);
    }

    #[test]
    fn admits_up_to_cap_then_rejects() {
        let ac = AdmissionCounter::new(2);
        let g1 = ac.try_acquire().expect("first admit");
        assert_eq!(ac.current(), 1);
        let g2 = ac.try_acquire().expect("second admit");
        assert_eq!(ac.current(), 2);
        assert!(ac.try_acquire().is_none(), "third admit rejected at cap");
        assert_eq!(ac.current(), 2);
        drop(g1);
        assert_eq!(ac.current(), 1);
        // slot freed → admit succeeds again
        let g3 = ac.try_acquire().expect("re-admit after release");
        assert_eq!(ac.current(), 2);
        drop(g2);
        drop(g3);
        assert_eq!(ac.current(), 0);
    }

    #[test]
    fn guard_release_is_idempotent_via_drop_only() {
        // Dropping both guards returns the counter exactly to 0 (no over-decrement).
        let ac = AdmissionCounter::new(1);
        let g = ac.try_acquire().expect("admit");
        drop(g);
        assert_eq!(ac.current(), 0);
        assert!(
            ac.try_acquire().is_some(),
            "slot reusable after clean release"
        );
    }

    #[test]
    fn concurrent_admits_never_exceed_cap() {
        let ac = AdmissionCounter::new(8);
        let ac = std::sync::Arc::new(ac);
        let guards = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        std::thread::scope(|s| {
            for _ in 0..64 {
                let ac = ac.clone();
                let guards = guards.clone();
                s.spawn(move || {
                    while let Some(g) = ac.try_acquire() {
                        guards.lock().unwrap().push(g);
                    }
                });
            }
        });
        // Exactly `cap` slots were acquired (others rejected); the counter never
        // exceeded the cap.
        assert_eq!(ac.current(), 8);
        assert_eq!(guards.lock().unwrap().len(), 8);
    }

    #[test]
    fn endpoint_class_maps_to_the_documented_priority_tier() {
        // Health probes and the admin control plane share the System headroom
        // tier; only Inference is counted against the cap.
        assert_eq!(
            AdmissionPriority::from(EndpointClass::Health),
            AdmissionPriority::System
        );
        assert_eq!(
            AdmissionPriority::from(EndpointClass::Admin),
            AdmissionPriority::System
        );
        assert_eq!(
            AdmissionPriority::from(EndpointClass::Inference),
            AdmissionPriority::Inference
        );
        assert!(!AdmissionPriority::System.counted_against_inference_cap());
        assert!(AdmissionPriority::Inference.counted_against_inference_cap());
        assert!(!AdmissionPriority::Background.counted_against_inference_cap());
    }
}
