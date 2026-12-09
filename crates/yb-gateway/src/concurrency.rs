//! Per-deployment in-flight concurrency limiter.
//!
//! Each deployment that sets `max_concurrency` gets a [`tokio::sync::Semaphore`]
//! keyed by its deployment identity. Deployments with `max_concurrency = None`
//! bypass the map altogether (no lock contention).
//!
//! Dispatch uses two passes:
//! 1. [`DeploymentConcurrency::try_acquire`] tries each candidate without
//!    blocking, so a busy replica spills over to another eligible deployment.
//! 2. [`DeploymentConcurrency::acquire_any`] waits across any busy candidates
//!    and hands back whichever frees a slot first.
//!
//! Permits are [`OwnedSemaphorePermit`] values held for the full upstream
//! response lifecycle (including streaming and background responses) and
//! released as soon as the upstream stream ends or the client disconnects.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures::future::select_all;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use yb_core::Deployment;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SlotKey {
    model_id: String,
    provider_id: String,
    upstream_model: String,
    api_base: Option<String>,
}

impl SlotKey {
    fn from_deployment(d: &Deployment) -> Self {
        Self {
            model_id: d.model_id.clone(),
            provider_id: d.provider_id.clone(),
            upstream_model: d.upstream_model.clone(),
            api_base: d.api_base.clone(),
        }
    }
}

/// Process-local concurrency gates indexed by deployment identity.
#[derive(Default)]
pub(crate) struct DeploymentConcurrency {
    slots: Mutex<HashMap<SlotKey, (u32, Arc<Semaphore>)>>,
}

impl DeploymentConcurrency {
    fn semaphore_for(&self, deployment: &Deployment) -> Option<Arc<Semaphore>> {
        let limit = deployment.max_concurrency.filter(|&n| n > 0)?;
        let key = SlotKey::from_deployment(deployment);
        let mut map = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((current_limit, sem)) = map.get(&key) {
            if *current_limit == limit {
                return Some(Arc::clone(sem));
            }
        }
        // New deployment or updated ceiling after hot-reload: replace the
        // semaphore so new callers enforce the updated limit while in-flight
        // permits from the previous one finish cleanly.
        let sem = Arc::new(Semaphore::new(limit as usize));
        map.insert(key, (limit, Arc::clone(&sem)));
        Some(sem)
    }

    /// Try to acquire a slot on `deployment` without waiting.
    ///
    /// - `Ok(None)` — deployment has no concurrency limit.
    /// - `Ok(Some(permit))` — slot acquired immediately.
    /// - `Err(())` — deployment is currently at its concurrency limit.
    pub(crate) fn try_acquire(
        &self,
        deployment: &Deployment,
    ) -> Result<Option<OwnedSemaphorePermit>, ()> {
        let Some(sem) = self.semaphore_for(deployment) else {
            return Ok(None);
        };
        sem.try_acquire_owned().map(Some).map_err(|_| ())
    }

    /// Wait until any deployment in `deployments` has a free slot, returning
    /// its index and acquired permit.
    ///
    /// Uses `tokio::sync::Semaphore::acquire_owned`, which is cancel-safe: any
    /// competing futures dropped when one wins return their permits if already
    /// granted.
    pub(crate) async fn acquire_any<'a>(
        &self,
        deployments: impl IntoIterator<Item = &'a Deployment>,
    ) -> (usize, Option<OwnedSemaphorePermit>) {
        let sems: Vec<Option<Arc<Semaphore>>> = deployments
            .into_iter()
            .map(|d| self.semaphore_for(d))
            .collect();
        debug_assert!(!sems.is_empty(), "acquire_any called with empty list");

        // Fast path: if any entry is unbounded (e.g. limit cleared concurrently),
        // proceed immediately without waiting.
        if let Some(idx) = sems.iter().position(Option::is_none) {
            return (idx, None);
        }

        if sems.len() == 1 {
            let sem = sems.into_iter().next().flatten().unwrap();
            let permit = sem.acquire_owned().await.ok();
            return (0, permit);
        }

        let waiters: Vec<_> = sems
            .into_iter()
            .enumerate()
            .map(|(idx, sem)| {
                let sem = sem.unwrap();
                Box::pin(async move { (idx, sem.acquire_owned().await.ok()) })
            })
            .collect();
        let ((idx, permit), _, _) = select_all(waiters).await;
        (idx, permit)
    }
}
