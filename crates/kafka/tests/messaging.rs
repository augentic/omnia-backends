//! The Kafka backend's `omnia:messaging` contract where it answers without a
//! broker, so the suite runs in CI.

use omnia::Connect as _;
use omnia_kafka::{Client, ConnectOptions};
use omnia_wasi_messaging::{Error, Message, MessagingClient};

// Nothing answers here. librdkafka creates its producer without reaching a
// broker.
const BROKERS: &str = "127.0.0.1:1";

#[tokio::test]
async fn request() {
    let options =
        ConnectOptions::load_from(|name| (name == "KAFKA_BROKERS").then(|| BROKERS.to_owned()))
            .expect("the options load");
    let client = Client::connect_with(options).await.expect("a producer-only client");
    let endpoint = MessagingClient::endpoint(&client).await.expect("an endpoint");

    let message = Message::new(br#"{"hello":"request"}"#.to_vec());
    let err = endpoint
        .request("orders".to_owned(), message, None)
        .await
        .expect_err("a request-reply call is answered");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Unsupported(_))), "{err:#}");
}
