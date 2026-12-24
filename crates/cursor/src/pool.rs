//! One `cursor-sdk-bridge` process per live agent, behind a fair semaphore.
//!
//! The pool owns the callback server and API relay. A completion prepares
//! its [`Session`] before waiting for one of `max_agents` slots, so invalid
//! workspaces and grants fail early.
//!
//! A [`Lease`] contains:
//!
//! - A permit for one slot.
//! - A worker started inside the completion's session.
//! - A callback token that routes to that worker's agent.
//!
//! The pool holds the permit, the token, and the worker's relay secret until
//! the worker exits. Dropping the lease requests shutdown while keeping its
//! slot and callback route occupied.

use std::fmt;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use omnia_wasi_model::ToolHost;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::callback::{Callback, Registration, Route};
use crate::relay::Relay;
use crate::worker::Worker;
use crate::{Session, elapsed_ms};

pub struct Pool {
    permits: Arc<Semaphore>,
    callback: Callback,
    relay: Relay,
    max_agents: usize,
    log_output: bool,
}

impl Pool {
    // Nothing is spawned until the first lease, so a missing or broken
    // binary surfaces as that lease's failure.
    pub async fn connect(max_agents: usize, backend_url: &str, log_output: bool) -> Result<Self> {
        Ok(Self {
            permits: Arc::new(Semaphore::new(max_agents.min(Semaphore::MAX_PERMITS))),
            callback: Callback::bind().await?,
            relay: Relay::bind(backend_url).await?,
            max_agents,
            log_output,
        })
    }

    // Wait for a slot, in arrival order, then for the worker to run on,
    // spawned inside `session`.
    pub async fn acquire(&self, session: &Session) -> Result<Lease> {
        let queued = Instant::now();
        let permit =
            Arc::clone(&self.permits).acquire_owned().await.context("the agent pool is closed")?;

        let wait_ms = elapsed_ms(queued);
        if wait_ms > 0 {
            tracing::debug!(wait_ms, "agent slot acquired");
        }

        let registration = Arc::new(self.callback.register()?);
        let pass = self.relay.register()?;
        let spawned = Worker::spawn(pass.url(), session, self.log_output)?;

        // slot, token and relay pass are held until the process is gone, however the lease ends
        let exited = spawned.exited();
        let token = Arc::clone(&registration);

        tokio::spawn(async move {
            exited.await;
            drop(permit);
            drop(token);
            drop(pass);
        });

        let worker = spawned.handshake(&registration).await?;
        Ok(Lease { worker, registration })
    }
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("max_agents", &self.max_agents)
            .field("log_output", &self.log_output)
            .finish_non_exhaustive()
    }
}

// One agent slot with its worker handshaken; dropping the lease asks the
// worker to go.
#[derive(Debug)]
pub struct Lease {
    worker: Worker,
    registration: Arc<Registration>,
}

impl Lease {
    pub const fn worker(&self) -> &Worker {
        &self.worker
    }

    pub fn attach(
        &self, agent_id: String, tool_host: Arc<dyn ToolHost>, declared: Vec<String>,
    ) -> Route {
        self.registration.attach(agent_id, tool_host, declared)
    }
}
