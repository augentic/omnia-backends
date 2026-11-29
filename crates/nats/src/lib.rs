#![doc = include_str!("../README.md")]

mod blobstore;
mod keyvalue;
mod messaging;

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use async_nats::{AuthError, jetstream};
use omnia::{Connect, FromEnv};
use tracing::instrument;

/// NATS backend client for messaging, key-value, and blobstore.
#[derive(Clone)]
pub struct Client {
    inner: async_nats::Client,
    jetstream: jetstream::Context,
    topics: Option<Vec<String>>,
    topic_prefix: String,
    kv_max_age: Option<Duration>,
    kv_buckets: keyvalue::Buckets,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("topics", &self.topics)
            .field("topic_prefix", &self.topic_prefix)
            .field("kv_max_age", &self.kv_max_age)
            .field("kv_buckets", &self.kv_buckets)
            .finish_non_exhaustive()
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        ensure!(
            options.jwt.is_some() == options.seed.is_some(),
            "NATS_JWT and NATS_SEED must be set together"
        );
        ensure!(
            !carries_credentials(&options.address),
            "NATS_ADDR carries a user name or password, which were never used to sign in: \
             remove them, and sign in with NATS_JWT and NATS_SEED"
        );
        let kv_buckets = keyvalue::Buckets::declare(options.buckets)?;
        let mut nats_opts = async_nats::ConnectOptions::new();

        if let Some(jwt) = &options.jwt
            && let Some(seed) = &options.seed
        {
            let key_pair = nkeys::KeyPair::from_seed(seed).context("creating KeyPair")?;
            let key_pair = Arc::new(key_pair);
            nats_opts = nats_opts.jwt(jwt.clone(), move |nonce| {
                let key_pair = Arc::clone(&key_pair);
                async move { key_pair.sign(&nonce).map_err(AuthError::new) }
            });
        }

        let client = nats_opts.connect(&options.address).await.context("connecting to NATS")?;
        let jetstream = jetstream::new(client.clone());

        Ok(Self {
            inner: client,
            jetstream,
            topics: options.topics,
            topic_prefix: options.topic_prefix.unwrap_or_default(),
            kv_max_age: options.kv_max_age_secs.map(Duration::from_secs),
            kv_buckets,
        })
    }
}

// async-nats never signs in with an address's user information, and prints
// the address whole as it dials, wherever in a list of servers that
// information sits. A NATS address needs an `@` for nothing else.
fn carries_credentials(address: &str) -> bool {
    address.contains('@')
}

/// Connection options for the NATS backend.
#[derive(Clone, FromEnv)]
#[env(crate = omnia)]
pub struct ConnectOptions {
    /// NATS server address.
    ///
    /// It carries no user name or password: [`jwt`](Self::jwt) and
    /// [`seed`](Self::seed) sign in.
    #[env(from = "NATS_ADDR", default = "demo.nats.io")]
    pub address: String,
    /// Optional topics for subscription mode.
    #[env(from = "NATS_TOPICS", with = omnia::env::list)]
    pub topics: Option<Vec<String>>,
    /// Optional prefix prepended to every published and subscribed topic,
    /// and stripped from each delivered message's subject before it reaches
    /// the host.
    #[env(from = "NATS_TOPIC_PREFIX")]
    pub topic_prefix: Option<String>,
    /// Optional JWT used for NATS authentication.
    #[env(from = "NATS_JWT")]
    pub jwt: Option<String>,
    /// Optional `NKey` seed used to sign server nonce challenges.
    #[env(from = "NATS_SEED")]
    pub seed: Option<String>,
    /// Bucket-wide max age in seconds, applied to each JetStream KV bucket
    /// this client creates (`NATS_KV_MAX_AGE_SECS`, default none).
    #[env(from = "NATS_KV_MAX_AGE_SECS")]
    pub kv_max_age_secs: Option<u64>,
    /// Key-value buckets a guest may open, comma-separated.
    #[env(from = "KEYVALUE_BUCKETS", default = "default", with = omnia::env::list)]
    pub buckets: Vec<String>,
}

impl fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("address", &without_user_info(&self.address))
            .field("topics", &self.topics)
            .field("topic_prefix", &self.topic_prefix)
            .field("jwt", &self.jwt.as_ref().map(|_| "<redacted>"))
            .field("seed", &self.seed.as_ref().map(|_| "<redacted>"))
            .field("kv_max_age_secs", &self.kv_max_age_secs)
            .field("buckets", &self.buckets)
            .finish()
    }
}

// The address without everything up to its last `@`, where a URL's user
// information ends, keeping a scheme that comes before any `@`. The span
// prints it before the address is checked, so a list of servers is cut the
// same way, whichever of them carries user information.
fn without_user_info(address: &str) -> Cow<'_, str> {
    let (Some(first), Some(last)) = (address.find('@'), address.rfind('@')) else {
        return Cow::Borrowed(address);
    };
    let start = address.find("://").filter(|&scheme| scheme < first).map_or(0, |scheme| scheme + 3);
    Cow::Owned(format!("{}{}", &address[..start], &address[last + 1..]))
}
