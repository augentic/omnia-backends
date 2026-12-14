use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow};
use async_nats::{HeaderMap, HeaderName, HeaderValue, RequestError, RequestErrorKind};
use futures::future::FutureExt;
use futures::stream::{self, StreamExt};
use omnia::FutureResult;
use omnia_wasi_messaging::{
    Endpoint, Error, Handler, Message, MessagingClient, Metadata, dispatch,
};

use crate::Client;

impl MessagingClient for Client {
    fn endpoint(&self) -> FutureResult<Arc<dyn Endpoint>> {
        let client = self.clone();
        async move { Ok(Arc::new(client) as Arc<dyn Endpoint>) }.boxed()
    }
}

impl Endpoint for Client {
    // NATS core has no acknowledgement: a message is finished with once the
    // handler returns, whatever it returned
    fn consume(&self, handler: Arc<dyn Handler>) -> FutureResult<()> {
        let client = self.clone();

        async move {
            let Some(topics) = client.topics else {
                return Err(anyhow!("No topics specified"));
            };

            let mut subscribers = Vec::with_capacity(topics.len());
            for topic in &topics {
                subscribers
                    .push(client.inner.subscribe(format!("{}{topic}", client.topic_prefix)).await?);
            }
            tracing::info!("subscribed to {topics:?} topics");

            let prefix = client.topic_prefix;
            let stream = stream::select_all(subscribers)
                .filter_map(move |msg| std::future::ready(from_nats(msg, &prefix)));
            dispatch(Box::pin(stream), handler).await
        }
        .boxed()
    }

    fn send(&self, topic: String, message: Message) -> FutureResult<()> {
        let client = self.inner.clone();
        let topic = format!("{}{topic}", self.topic_prefix);
        async move {
            match &message.metadata {
                None => client
                    .publish(topic, message.payload.into())
                    .await
                    .context("failed to publish")?,
                Some(metadata) => client
                    .publish_with_headers(topic, nats_headers(metadata)?, message.payload.into())
                    .await
                    .context("failed to publish")?,
            }

            Ok(())
        }
        .boxed()
    }

    fn request(
        &self, topic: String, message: Message, timeout: Option<Duration>,
    ) -> FutureResult<Message> {
        let client = self.inner.clone();
        let subject = format!("{}{topic}", self.topic_prefix);

        async move {
            let headers =
                message.metadata.as_ref().map(nats_headers).transpose()?.unwrap_or_default();

            // leave the client's default timeout in place when the guest sets none
            let mut request =
                async_nats::Request::new().payload(message.payload.into()).headers(headers);
            if let Some(timeout) = timeout {
                request = request.timeout(Some(timeout));
            }

            let nats_msg = client
                .send_request(subject, request)
                .await
                .map_err(|err| request_failure(err, &topic))?;
            Ok(from_nats(nats_msg, "").expect("empty prefix matches every subject"))
        }
        .boxed()
    }
}

// `unavailable` when nothing answered; any other failure stays `other`
fn request_failure(err: RequestError, topic: &str) -> anyhow::Error {
    match err.kind() {
        RequestErrorKind::TimedOut | RequestErrorKind::NoResponders => {
            Error::Unavailable(format!("no reply to a request on `{topic}`: {err}")).into()
        }
        _ => anyhow::Error::new(err).context(format!("requesting on `{topic}`")),
    }
}

fn from_nats(msg: async_nats::Message, prefix: &str) -> Option<Message> {
    let topic = msg.subject.strip_prefix(prefix)?.to_owned();
    let metadata = msg.headers.as_ref().map(|headers| {
        let mut md = HashMap::new();
        for (k, v) in headers.iter() {
            let v_str = v.iter().map(ToString::to_string).collect::<Vec<String>>().join(", ");
            md.insert(k.to_string(), v_str);
        }
        md
    });

    let mut message = Message::new(msg.payload.to_vec());
    message.topic = topic;
    message.metadata = metadata;
    message.reply = msg.reply.map(|r| r.to_string());
    Some(message)
}

// The client accepts an empty name, but the HTTP/1 header format requires
// at least one character. Keep values out of errors because they may be secret.
fn nats_headers(metadata: &Metadata) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    for (name, value) in metadata {
        if name.is_empty() {
            return Err(Error::Unsupported(format!("empty metadata name {name:?}")));
        }

        let header_name = HeaderName::from_str(name)
            .map_err(|_invalid| Error::Unsupported(format!("invalid NATS header name {name:?}")))?;
        let header_value = HeaderValue::from_str(value).map_err(|_line_break| {
            Error::Unsupported(format!(
                "metadata entry {name:?} contains a carriage return or line feed"
            ))
        })?;
        headers.insert(header_name, header_value);
    }
    Ok(headers)
}
