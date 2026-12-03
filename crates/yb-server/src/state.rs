//! The shared application state threaded through every handler.
//!
//! [`AppState`] bundles the adapter trait objects (`Store`, `Encryptor`,
//! `PasswordHasher`), the orchestration [`Gateway`], the in-process rate
//! [`Limiter`], and the static configuration the HTTP surface needs (deployment
//! mode, feature toggles, session signing secret). It is cheap to clone — every
//! owned field is an [`Arc`] or a small value — so axum can hand a fresh copy to
//! each request without contention.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use yb_core::config::{AuthConfig, DeploymentMode};
use yb_core::crypto::{Encryptor, PasswordHasher};
use yb_core::ratelimit::Limiter;
use yb_core::{LogControl, Observer, RequestLogger, Store};
use yb_gateway::{DeploymentRouter, Gateway};

use crate::sso::{SsoClient, SsoIdentity};

/// Process-wide state shared by all routes. Clone is `Arc`-cheap.
#[derive(Clone)]
pub struct AppState {
    /// Persistence (keys, users, teams, telemetry, spend, budgets).
    pub store: Arc<dyn Store>,
    /// The request-orchestration service (parse → route → dispatch → translate).
    pub gateway: Arc<Gateway>,
    /// The live routing table, swapped in place when `/admin/v1/models` mutates
    /// the database. Shares the same instance the [`Gateway`] resolves against.
    pub router: Arc<DeploymentRouter>,
    /// In-process token-bucket rate limiter.
    pub limiter: Arc<Limiter>,
    /// BYOK secret-at-rest encryptor (used by external-key admin flows).
    pub encryptor: Arc<dyn Encryptor>,
    /// Password hasher for user login.
    pub hasher: Arc<dyn PasswordHasher>,
    /// Observability sink; `GET /metrics` renders its Prometheus view when
    /// enabled (`NullObserver` renders nothing → the route 404s).
    pub observer: Arc<dyn Observer>,
    /// Deployment mode; the admin surface mounts only under `Selfhosted`.
    pub mode: DeploymentMode,
    /// Enabled admin-console login methods + their settings.
    pub auth: Arc<AuthConfig>,
    /// External IdP client for the `sso` login provider — `Some` iff `sso` is
    /// enabled and configured. Built once from `auth.sso`.
    pub sso: Option<Arc<SsoClient>>,
    /// The gateway's SPIFFE identity the `sso` client presents — `Some` iff `sso`
    /// is. Owned here for the life of the process; the binary shuts it down
    /// after the listener stops, which invalidates the client.
    pub identity: Option<Arc<SsoIdentity>>,
    /// When false, budget enforcement on the inference path is skipped.
    pub budgets_enabled: bool,
    /// When false, rate-limit enforcement on the inference path is skipped.
    pub ratelimit_enabled: bool,
    /// Where captured turns go, and are read back from for export.
    pub request_log: Arc<dyn RequestLogger>,
    /// Changes how much the running process logs.
    pub logging: Arc<dyn LogControl>,
    /// Held while a runtime setting is kept and applied, so the two agree.
    pub settings: Arc<tokio::sync::Mutex<()>>,
    /// Per-API-key throttle for asynchronous `last_used_at` updates on the
    /// inference hot path so concurrent requests don't serialize on the same
    /// `api_keys` row lock.
    pub last_used_marked: Arc<Mutex<HashMap<String, Instant>>>,
}

/// Minimum interval between `mark_api_key_used` writes for the same key.
const LAST_USED_THROTTLE: Duration = Duration::from_secs(30);

impl AppState {
    /// Returns `true` if `key_id` has not had its `last_used_at` timestamp
    /// refreshed within the throttle window, recording the current instant so
    /// concurrent callers skip redundant database writes.
    pub fn should_mark_key_used(&self, key_id: &str) -> bool {
        let now = Instant::now();
        let Ok(mut map) = self.last_used_marked.lock() else {
            return false;
        };
        if let Some(prev) = map.get(key_id) {
            if now.duration_since(*prev) < LAST_USED_THROTTLE {
                return false;
            }
        }
        if map.len() > 10_000 {
            map.retain(|_, ts| now.duration_since(*ts) < LAST_USED_THROTTLE);
        }
        map.insert(key_id.to_string(), now);
        true
    }

    /// Rebuild the in-memory routing table from the current database
    /// deployments. Call after any `/admin/v1/models` mutation.
    pub async fn reload_models(&self) -> yb_core::Result<()> {
        let deployments = self.store.list_deployments().await?;
        let aliases = self
            .store
            .list_aliases()
            .await?
            .into_iter()
            .map(|a| (a.alias, a.target))
            .collect();
        self.router.reload(&deployments, aliases);
        Ok(())
    }
}
