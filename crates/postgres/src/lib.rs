#![doc = include_str!("../README.md")]

mod sql;
mod types;

use std::collections::HashMap;
use std::env::{self, VarError};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, Result};
use deadpool_postgres::{
    Manager, ManagerConfig, Pool, PoolConfig, QueueMode, RecyclingMethod, Runtime, Timeouts,
};
use omnia::Connect;
use rustls::crypto::{CryptoProvider, aws_lc_rs};
use rustls::{ClientConfig, RootCertStore};
use tokio::time::timeout;
use tokio_postgres::config::SslMode;
use tokio_postgres::{CancelToken, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::instrument;
use webpki_roots::TLS_SERVER_ROOTS;

/// `PostgreSQL` backend client managing one or more named connection pools.
#[derive(Clone)]
pub struct Client(HashMap<String, Database>);

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("pools", &self.0.keys()).finish_non_exhaustive()
    }
}

#[derive(Clone)]
struct Database {
    pool: Pool,
    tls: Tls,
}

// The connector a pool's connections use, which a cancel request opens its
// own connection with.
#[derive(Clone)]
enum Tls {
    Rustls(MakeRustlsConnect),
    None,
}

impl Tls {
    // The statement's caller fails either way, so a cancel that fails is only
    // logged.
    async fn cancel(&self, token: &CancelToken) {
        let sent = match self {
            Self::Rustls(tls) => timeout(CREATE_TIMEOUT, token.cancel_query(tls.clone())).await,
            Self::None => timeout(CREATE_TIMEOUT, token.cancel_query(NoTls)).await,
        };
        match sent {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!("failed to cancel a statement: {err}"),
            Err(_elapsed) => tracing::warn!("failed to cancel a statement: timed out"),
        }
    }
}

impl fmt::Debug for Tls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Rustls(_) => "Rustls",
            Self::None => "None",
        })
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        let mut databases = HashMap::new();
        let mut rustls: Option<MakeRustlsConnect> = None;

        for entry in std::iter::once(&options.default_pool).chain(&options.additional_pools) {
            let mut pg_config: tokio_postgres::Config =
                entry.uri.parse().context("parsing Postgres URI")?;
            pg_config.keepalives_idle(KEEPALIVE_IDLE);
            let dbname = pg_config.get_dbname().unwrap_or_default().to_owned();
            let use_tls = matches!(pg_config.get_ssl_mode(), SslMode::Require | SslMode::Prefer);

            let manager_config = ManagerConfig {
                recycling_method: RecyclingMethod::Verified,
            };
            let (manager, tls) = if use_tls {
                let tls = match &rustls {
                    Some(tls) => tls.clone(),
                    None => rustls.insert(tls_connector()?).clone(),
                };
                (Manager::from_config(pg_config, tls.clone(), manager_config), Tls::Rustls(tls))
            } else {
                (Manager::from_config(pg_config, NoTls, manager_config), Tls::None)
            };
            let pool = Pool::builder(manager)
                .config(PoolConfig {
                    max_size: entry.pool_size,
                    timeouts: Timeouts {
                        wait: Some(WAIT_TIMEOUT),
                        create: Some(CREATE_TIMEOUT),
                        recycle: Some(RECYCLE_TIMEOUT),
                    },
                    queue_mode: QueueMode::Lifo,
                })
                .runtime(Runtime::Tokio1)
                .build()
                .with_context(|| format!("failed to create postgres pool '{}'", entry.name))?;

            // check the pool is usable
            let _cnn = pool
                .get()
                .await
                .with_context(|| format!("failed to get connection from pool '{}'", entry.name))?;

            tracing::info!(
                "connected to Postgres database {dbname:?}, with pool name '{}', tls '{use_tls}'",
                entry.name
            );
            reap_idle(&pool);
            databases.insert(entry.name.to_ascii_uppercase(), Database { pool, tls });
        }

        Ok(Self(databases))
    }
}

// A connection idles no longer than a cloud NAT gateway tolerates (about four
// minutes on Azure), and a held one is probed well inside that window.
const REAP_INTERVAL: Duration = Duration::from_secs(30);
const MAX_IDLE: Duration = Duration::from_secs(60);
const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);

// A checkout pays up to `RECYCLE_TIMEOUT` per unresponsive idle connection it
// discards, then `CREATE_TIMEOUT` for the replacement; a shorter recycle limit
// would close healthy connections on a slow round trip.
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const CREATE_TIMEOUT: Duration = Duration::from_secs(5);
const RECYCLE_TIMEOUT: Duration = Duration::from_secs(2);

// Holds a weak handle so the task ends once every `Client` clone is dropped.
fn reap_idle(pool: &Pool) {
    let weak = pool.weak();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(REAP_INTERVAL).await;
            let Some(pool) = weak.upgrade() else { break };
            pool.retain(|_, metrics| metrics.last_used() < MAX_IDLE);
        }
    });
}

// Another backend may have installed the process crypto provider first,
// and any installed default serves this connector.
fn tls_connector() -> Result<MakeRustlsConnect> {
    if CryptoProvider::get_default().is_none() {
        let _ = aws_lc_rs::default_provider().install_default();
    }
    let provider = CryptoProvider::get_default()
        .map_or_else(|| Arc::new(aws_lc_rs::default_provider()), Arc::clone);
    let mut roots = RootCertStore::empty();
    roots.extend(TLS_SERVER_ROOTS.iter().cloned());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("the crypto provider supports no default TLS version")?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

/// A named connection pool entry.
#[derive(Clone)]
pub struct PoolEntry {
    /// Pool name, matched case-insensitively for ASCII letters.
    pub name: String,
    /// `PostgreSQL` connection URI.
    pub uri: String,
    /// Maximum number of connections in the pool.
    pub pool_size: usize,
}

impl fmt::Debug for PoolEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolEntry")
            .field("name", &self.name)
            .field("uri", &"<redacted>")
            .field("pool_size", &self.pool_size)
            .finish()
    }
}

/// Connection options for the `PostgreSQL` backend.
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    /// Default connection pool (from `POSTGRES_URL`).
    pub default_pool: PoolEntry,
    /// Additional named pools discovered from `POSTGRES_POOLS`.
    pub additional_pools: Vec<PoolEntry>,
}

impl omnia::FromEnv for ConnectOptions {
    fn load_env() -> Result<Self> {
        // default pool (required)
        let default = PoolEntry {
            name: "default".to_ascii_uppercase(),
            uri: env::var("POSTGRES_URL").context("POSTGRES_URL must be set")?,
            pool_size: pool_size("POSTGRES_POOL_SIZE", 10)?,
        };

        // optional extra pools: POSTGRES_POOLS=eventstore
        let extras = env::var("POSTGRES_POOLS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| -> anyhow::Result<PoolEntry> {
                let name = name.to_ascii_uppercase();
                let uri_key = format!("POSTGRES_URL__{name}");
                let size_key = format!("POSTGRES_POOL_SIZE__{name}");

                let uri = env::var(&uri_key)
                    .with_context(|| format!("missing {uri_key} for pool {name}"))?;
                let pool_size = pool_size(&size_key, default.pool_size)?;

                Ok(PoolEntry { name, uri, pool_size })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            default_pool: default,
            additional_pools: extras,
        })
    }
}

fn pool_size(key: &str, default: usize) -> Result<usize> {
    match env::var(key) {
        Ok(value) => value.parse().with_context(|| format!("{key} must be an unsigned integer")),
        Err(VarError::NotPresent) => Ok(default),
        Err(err) => Err(err).with_context(|| format!("reading {key}")),
    }
}
