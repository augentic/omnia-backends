//! Connecting the Kafka backend: what [`Client::connect_with`] refuses before
//! it opens a client. No broker is needed, so the suite runs in CI.

use omnia::Connect as _;
use omnia_kafka::{Client, ConnectOptions};

// Nothing answers here. librdkafka creates its clients, and records a
// subscription, without reaching a broker.
const BROKERS: &str = "127.0.0.1:1";

#[tokio::test]
async fn no_group() {
    for group in [None, Some("")] {
        let options = ConnectOptions::load_from(|name| match name {
            "KAFKA_BROKERS" => Some(BROKERS.to_owned()),
            "KAFKA_TOPICS" => Some("orders".to_owned()),
            "KAFKA_CONSUMER_GROUP" => group.map(str::to_owned),
            _ => None,
        })
        .expect("the options load");
        let err =
            Client::connect_with(options).await.expect_err("a consumer without a group connects");
        assert!(format!("{err:#}").contains("KAFKA_CONSUMER_GROUP"), "{group:?}: {err:#}");
    }
}

#[tokio::test]
async fn producer_only() {
    let options =
        ConnectOptions::load_from(|name| (name == "KAFKA_BROKERS").then(|| BROKERS.to_owned()))
            .expect("the options load");
    assert!(options.consumer.is_none(), "{options:?}");
    Client::connect_with(options).await.expect("a producer-only client");
}
