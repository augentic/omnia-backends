//! Connecting the NATS backend: what loading [`ConnectOptions`] and
//! [`Client::connect_with`] refuse before anything dials, and what the
//! backend logs on the way. No server is needed, so the suite runs in CI.

mod support;

use omnia::Connect as _;
use omnia_nats::{Client, ConnectOptions};
use support::Captured;

#[test]
fn no_address() {
    let err = ConnectOptions::load_from(|_| None).expect_err("options without an address load");
    assert!(format!("{err:#}").contains("NATS_ADDR"), "{err:#}");
}

// Each address names a server nothing answers, so a client that dialled would
// print it as it failed there instead. async-nats reads a list of servers as
// one address, so the lists put the password in its path, and before the only
// scheme in it.
#[tokio::test]
async fn address_credentials() {
    const SECRET: &str = "omniaNatsSecret42";
    let captured = Captured::install();
    let single = format!("nats://omnia:{SECRET}@127.0.0.1:1");
    let in_path = format!("nats://127.0.0.1,nats://omnia:{SECRET}@127.0.0.1:1");
    let before_scheme = format!("omnia:{SECRET}@127.0.0.1:1,nats://127.0.0.1:1");
    for address in [single, in_path, before_scheme] {
        let options =
            ConnectOptions::load_from(|name| (name == "NATS_ADDR").then(|| address.clone()))
                .expect("the options load");
        let err =
            Client::connect_with(options).await.expect_err("an address with a password connects");
        assert!(format!("{err:#}").contains("NATS_ADDR"), "{address}: {err:#}");
    }

    let records = captured.records();
    let span = records.iter().find(|record| record.starts_with("connect_with: "));
    let span = span.unwrap_or_else(|| panic!("the connect span was recorded: {records:#?}"));
    assert!(span.contains(r#"address: "nats://127.0.0.1:1""#), "{span}");
    for record in &records {
        assert!(!record.contains(SECRET), "the password reached a log: {record}");
    }
}
