use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context as _, anyhow};
use futures::future::FutureExt;
use omnia::FutureResult;
use omnia_wasi_messaging::{Endpoint, Error, Handler, Message, MessagingClient, Metadata};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders, ToBytes};
use rdkafka::producer::BaseRecord;

use crate::{KafkaProducer, consume};

// One retry, long enough for a full queue to drain a slot.
const QUEUE_RETRY: Duration = Duration::from_millis(20);

impl MessagingClient for crate::Client {
    fn endpoint(&self) -> FutureResult<Arc<dyn Endpoint>> {
        let client = self.clone();
        async move { Ok(Arc::new(client) as Arc<dyn Endpoint>) }.boxed()
    }
}

impl Endpoint for crate::Client {
    // A client consumes once: the loop ends at the handler's stop or with a
    // record it could not deliver, and the next process replays from the
    // committed offset.
    fn consume(&self, handler: Arc<dyn Handler>) -> FutureResult<()> {
        let client = self.clone();

        async move {
            let Some(consumer) = &client.inner.consumer else {
                return Err(anyhow!("no topics to consume: the client has no consumer"));
            };
            if client.inner.consuming.swap(true, Ordering::AcqRel) {
                return Err(anyhow!("already consuming"));
            }
            let shared = Arc::clone(&client.inner.shared);
            let registry = client.inner.registry.clone();
            let topic_prefix = client.inner.topic_prefix.clone();
            consume::run(consume::records(consumer), shared, registry, topic_prefix, handler).await
        }
        .boxed()
    }

    fn send(&self, topic: String, message: Message) -> FutureResult<()> {
        let client = self.clone();

        async move {
            let topic = format!("{}{topic}", client.inner.topic_prefix);
            let payload = match &client.inner.registry {
                Some(registry) => match registry.encode(&topic, message.payload).await {
                    Ok(payload) => payload,
                    Err(rejection) => {
                        tracing::info!(
                            monotonic_counter.publish_refused = 1,
                            topic = %topic,
                            reason = rejection.reason()
                        );
                        return Err(anyhow!("send to {topic} refused: {rejection}"));
                    }
                },
                None => message.payload,
            };
            let metadata = message.metadata.unwrap_or_default();
            let key = metadata.get("key").map(String::as_str);

            let id = client.inner.shared.next_send_id();
            let record = BaseRecord::with_opaque_to(&topic, id.get())
                .payload(&payload)
                .headers(headers(&metadata));
            // `.key()` changes the record's type, so each arm enqueues its own
            let queued = match key {
                Some(key) => enqueue(&client.inner.producer, record.key(key)).await,
                None => enqueue(&client.inner.producer, record).await,
            };
            if queued.is_ok() {
                id.queued();
            } else {
                tracing::info!(monotonic_counter.publish_refused = 1, topic = %topic, reason = "refused");
            }
            queued.with_context(|| format!("send to {topic} refused"))
        }
        .boxed()
    }

    fn request(
        &self, _topic: String, _message: Message, _timeout: Option<Duration>,
    ) -> FutureResult<Message> {
        let unsupported =
            Error::Unsupported("the Kafka backend serves no request-reply".to_owned());
        async move { Err(unsupported.into()) }.boxed()
    }
}

// Every entry but `key`, which is the record's key.
fn headers(metadata: &Metadata) -> OwnedHeaders {
    let mut headers = OwnedHeaders::new_with_capacity(metadata.len());
    for (name, value) in metadata.iter().filter(|(name, _)| name.as_str() != "key") {
        headers = headers.insert(Header {
            key: name,
            value: Some(value),
        });
    }
    headers
}

// A full queue hands the record back with the error, so the retry sends the
// very same one.
async fn enqueue<K, P>(
    producer: &KafkaProducer, record: BaseRecord<'_, K, P, usize>,
) -> Result<(), KafkaError>
where
    K: ToBytes + Sync + ?Sized,
    P: ToBytes + Sync + ?Sized,
{
    let record = match producer.send(record) {
        Ok(()) => return Ok(()),
        Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), record)) => record,
        Err((error, _)) => return Err(error),
    };
    tokio::time::sleep(QUEUE_RETRY).await;
    producer.send(record).map_err(|(error, _)| error)
}
