//! FORGE as a library service: [`start`] builds everything the `forge`
//! binary used to build in `main`, and returns a [`Forge`] handle the host
//! serves.
//!
//! ```ignore
//! let config = ForgeConfig::load()?;
//! let token = CancellationToken::new();
//! let forge = forge::start(config, token.clone()).await?;
//! axum::serve(listener, forge.router()).with_graceful_shutdown(token.clone().cancelled_owned()).await?;
//! token.cancel();
//! forge.wait().await?;
//! ```
//!
//! The shape matches ORACLE's `Oracle`. FORGE never binds a socket here and
//! never installs a tracing subscriber; the host does both, so
//! [`ForgeConfig::bind_address`] is only read by the `forge` binary.
//!
//! # Startup
//!
//! ```text
//!   storage::open (SQLite: lock file; Postgres: advisory lock, migrations, pool)
//!     ─► CheckpointStore + ChangelogReader::open
//!     ─► LensClient ─► WebhookService::start ─► AlertEngine (handle taken, run spawned)
//!     ─► release_final(committed Final slot) ─► AppState
//! ```
//!
//! # Lifecycle
//!
//! FORGE runs on a **child** of the host's token. Supervision is fail-stop:
//! the alert engine ending while FORGE is meant to be running (a panic, or
//! a normal exit) is a failure. It is recorded and FORGE's own token is
//! cancelled, which [`Forge::stopped`] reports, so the host can stop
//! serving: a FORGE that answers requests but evaluates no alerts would look
//! healthy. The host's token is never cancelled by FORGE.
//!
//! Once FORGE's token is cancelled the engine stops and the webhook
//! dispatcher is shut down. [`Forge::wait`] waits for both and returns the
//! first failure.
//!
//! # Several instances
//!
//! On PostgreSQL any number of FORGE instances may run against one
//! database, each started exactly like this. Every one serves the API and
//! runs a webhook dispatcher; the alert engine evaluates on one of them at
//! a time, the holder of the `alert_engine` lease (see
//! [`crate::coordination`] and `alerts/`). When that instance stops, its
//! [`Coordinator`] releases the lease and another takes over at once; when
//! it dies, another takes over within one lease TTL. All instances must see
//! the same change log at `FORGE_CHANGELOG_PATH`.
//!
//! # The registry lock
//!
//! The [`AppState`] holds the registry, and every router holds a clone of
//! the state, so the database lock (the SQLite lock file, or the PostgreSQL
//! instance lock) is held as long as the [`Forge`] or any router built by
//! [`Forge::router`] is alive. [`Forge::wait`] consumes
//! the handle; a host that wants the lock released drops its routers too.
//!
//! Dropping a [`Forge`] without calling `wait` cancels its token.

use std::sync::Arc;

use axum::Router;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::api::{self, AppState};
use crate::config::{ForgeConfig, ForgeError, ForgeResult};
use crate::metrics;
use crate::coordination::Coordinator;
use crate::registry::postgres_registry::ALERT_ENGINE_LEASE;
use crate::storage::{self, StorageBackend};
use crate::{AlertEngine, ChangelogReader, CheckpointStore, LensApi, LensClient, WebhookService};

/// This service's `role` in the `instances` table.
pub const INSTANCE_ROLE: &str = "forge";

/// The alert engine's task name, in [`ForgeError::TaskFailed`].
pub const ALERT_ENGINE_TASK: &str = "alert_engine";

/// [`Forge::start`].
pub async fn start(config: ForgeConfig, token: CancellationToken) -> ForgeResult<Forge> {
    Forge::start(config, token).await
}

/// A running FORGE. See the [module docs](self).
pub struct Forge {
    state: AppState,
    /// FORGE's own token, a child of the host's.
    token: CancellationToken,
    /// Cancels `token` if the handle is dropped without [`Forge::wait`].
    guard: Option<DropGuard>,
    supervisor: JoinHandle<ForgeResult<()>>,
}

impl std::fmt::Debug for Forge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Forge")
            .field("state", &self.state)
            .field("stopping", &self.token.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl Forge {
    /// Build every part in the [documented order](self#startup) and spawn
    /// the alert engine. Must be called inside a Tokio runtime.
    pub async fn start(config: ForgeConfig, token: CancellationToken) -> ForgeResult<Self> {
        let config = Arc::new(config);
        // Blocking, but brief; the Postgres backend runs its calls off the
        // runtime itself.
        let storage = storage::open(&config)?;
        let registry = storage.registry.clone();
        // PostgreSQL: this may be one of several instances. A coordinator
        // keeps its heartbeat and competes for the engine's lease, and the
        // change-log checkpoint is a row only the lease holder touches, so
        // the reader is positioned on promotion, not here.
        let coordinator = match config.storage().backend {
            StorageBackend::Sqlite => None,
            StorageBackend::Postgres => Some(Coordinator::new(
                registry.leases(),
                registry.instance_id(),
                INSTANCE_ROLE,
                config.storage().coordination,
            )),
        };
        let shared_checkpoint =
            coordinator.as_ref().and_then(|c| registry.shared_checkpoint(&c.claim(ALERT_ENGINE_LEASE)));
        let reader = match shared_checkpoint {
            Some(backend) => ChangelogReader::open_deferred(config.changelog_path(), CheckpointStore::shared(backend)),
            None => ChangelogReader::open(&config, CheckpointStore::for_config(&config))?,
        };
        let committed_final = reader.highest_final_slot();
        let lens: Arc<dyn LensApi> = Arc::new(LensClient::new(&config)?);
        let webhook = Arc::new(WebhookService::start(&config, storage.handle.clone())?);

        let engine = match AlertEngine::new(registry.clone(), reader, lens.clone(), webhook.clone(), &config) {
            Ok(engine) => match &coordinator {
                Some(coordinator) => engine.with_leadership(coordinator.clone(), ALERT_ENGINE_LEASE),
                None => engine,
            },
            Err(err) => {
                webhook.shutdown().await;
                return Err(err);
            }
        };
        if let Some(coordinator) = &coordinator {
            coordinator.start().await;
        }
        let handle = engine.handle();

        // A child: a failure of ours never cancels the host.
        let token = token.child_token();
        let engine_task = tokio::spawn({
            let token = token.clone();
            async move { engine.run(token).await }
        });

        // Deliveries held for slots the committed change log already
        // finalized, in case the last run stopped between the two.
        if committed_final > 0 {
            match webhook.release_final(committed_final) {
                Ok(released) => tracing::info!(final_slot = committed_final, released, "released held deliveries"),
                Err(err) => tracing::warn!(final_slot = committed_final, error = %err, "cannot release held deliveries"),
            }
        }

        let state = AppState::new(registry, lens, webhook.clone(), handle, Arc::clone(&config));
        let state = match &coordinator {
            Some(coordinator) => state.with_coordinator(coordinator.clone()),
            None => state,
        };
        // Best-effort: it only keeps `/metrics` fresh. Awaited on the way out,
        // as it holds the state (and with it the registry lock).
        let refresher = metrics::spawn_refresher(Arc::clone(&state.health), token.clone(), {
            let state = state.clone();
            move || {
                let state = state.clone();
                async move { api::probe(&state).await }
            }
        });
        let supervisor = tokio::spawn(supervise(engine_task, webhook, refresher, coordinator, token.clone()));
        let db_path = match config.storage().backend {
            StorageBackend::Sqlite => config.db_path().display().to_string(),
            // Never the connection string.
            StorageBackend::Postgres => "-".to_owned(),
        };
        tracing::info!(
            storage = %config.storage().backend,
            db_path = %db_path,
            changelog_path = %config.changelog_path().display(),
            lens_url = config.lens_url(),
            "FORGE started"
        );
        Ok(Self { state, guard: Some(token.clone().drop_guard()), token, supervisor })
    }

    /// The HTTP API. Every call builds a new router over the same state;
    /// each one keeps the registry lock alive while it is.
    pub fn router(&self) -> Router {
        api::router(self.state.clone())
    }

    /// The state the API reads.
    pub fn state(&self) -> &AppState {
        &self.state
    }

    /// Resolves once FORGE is stopping: the host cancelled its token, or the
    /// alert engine stopped on its own.
    pub async fn stopped(&self) {
        self.token.cancelled().await;
    }

    /// Wait for FORGE to stop. Cancels nothing: returns once the host has
    /// cancelled its token (or the engine has failed), the engine has
    /// stopped and the webhook dispatcher has shut down. `Ok(())`, or the
    /// first failure.
    pub async fn wait(mut self) -> ForgeResult<()> {
        let result = match (&mut self.supervisor).await {
            Ok(result) => result,
            Err(err) => Err(ForgeError::task_failed("supervisor", join_reason(err))),
        };
        if let Some(guard) = self.guard.take() {
            guard.disarm();
        }
        tracing::info!("FORGE stopped");
        result
    }
}

/// Fail-stop supervision; see the [module docs](self#lifecycle).
async fn supervise(
    mut engine: JoinHandle<()>,
    webhook: Arc<WebhookService>,
    refresher: JoinHandle<()>,
    coordinator: Option<Coordinator>,
    token: CancellationToken,
) -> ForgeResult<()> {
    let mut failure = None;
    let mut engine_done = false;
    tokio::select! {
        // Checked first: once FORGE is told to stop, the engine stopping is
        // the expected outcome, not a failure, even if both are ready.
        biased;
        () = token.cancelled() => {}
        joined = &mut engine => {
            engine_done = true;
            let reason = match joined {
                Ok(()) => "exited unexpectedly".to_owned(),
                Err(err) => join_reason(err),
            };
            let err = ForgeError::task_failed(ALERT_ENGINE_TASK, reason);
            tracing::error!(kind = err.kind(), error = %err, "FORGE task failed");
            failure = Some(err);
        }
    }
    token.cancel();
    webhook.shutdown().await;
    let _ = refresher.await;
    if !engine_done {
        if let Err(err) = engine.await {
            let err = ForgeError::task_failed(ALERT_ENGINE_TASK, join_reason(err));
            tracing::error!(kind = err.kind(), error = %err, "FORGE task failed");
            failure.get_or_insert(err);
        }
    }
    // Last: the engine has stopped, so nothing of ours is mid-write. A
    // clean stop hands the leases over at once instead of after a TTL.
    if let Some(coordinator) = coordinator {
        coordinator.shutdown().await;
    }
    failure.map_or(Ok(()), Err)
}

/// Why a task's join failed, in words.
fn join_reason(err: JoinError) -> String {
    if err.is_panic() {
        let payload = err.into_panic();
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or("non-string panic payload");
        format!("panicked: {message}")
    } else {
        "was cancelled".to_owned()
    }
}
