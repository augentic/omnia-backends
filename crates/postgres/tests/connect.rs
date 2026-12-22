//! Postgres pool configuration from the environment, without a server.

use std::env;
use std::sync::Mutex;

use anyhow::Result;
use omnia::FromEnv as _;
use omnia_postgres::ConnectOptions;

#[test]
fn pool_size() {
    let err = load(&[("POSTGRES_POOL_SIZE", "ten")]).expect_err("invalid default pool size");
    assert!(err.to_string().contains("POSTGRES_POOL_SIZE"), "{err}");
}

#[expect(unsafe_code, reason = "the backend reads its environment from the process")]
fn load(vars: &[(&str, &str)]) -> Result<ConnectOptions> {
    static ENV: Mutex<()> = Mutex::new(());
    let _guard = ENV.lock().expect("environment lock");

    // SAFETY: every test in this binary holds the same lock through setup and load_env.
    unsafe {
        env::set_var("POSTGRES_URL", "postgres://localhost/default");
        env::set_var("POSTGRES_POOLS", "extra");
        env::set_var("POSTGRES_URL__EXTRA", "postgres://localhost/extra");
        env::remove_var("POSTGRES_POOL_SIZE");
        env::remove_var("POSTGRES_POOL_SIZE__EXTRA");
        for (key, value) in vars {
            env::set_var(key, value);
        }
    }
    ConnectOptions::load_env()
}

#[test]
fn named_pool_size() {
    let err = load(&[("POSTGRES_POOL_SIZE__EXTRA", "x")]).expect_err("invalid named pool size");
    assert!(err.to_string().contains("POSTGRES_POOL_SIZE__EXTRA"), "{err}");
}

#[test]
fn unset_pool_sizes() -> Result<()> {
    let options = load(&[])?;
    assert_eq!(options.default_pool.pool_size, 10);
    assert_eq!(options.additional_pools[0].pool_size, 10);
    Ok(())
}

#[test]
fn inherited_pool_size() -> Result<()> {
    let options = load(&[("POSTGRES_POOL_SIZE", "7")])?;
    assert_eq!(options.additional_pools[0].pool_size, 7);
    Ok(())
}
