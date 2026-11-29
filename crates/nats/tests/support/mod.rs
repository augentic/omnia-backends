//! The lines and span fields a test reads back, from the crates under test.
//!
//! A test that installs a [`Captured`] owns the process's subscriber, which
//! nextest grants by running each test in a process of its own. omnia's own
//! crates are left out, so a test here does not depend on what they log.

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;

const TARGETS: [&str; 2] = ["omnia_nats", "async_nats"];

/// Every line's and span's fields, flattened to `name=value ` text.
#[derive(Clone, Default)]
pub struct Captured(Arc<Mutex<Vec<String>>>);

impl Captured {
    /// Installs a fresh capture as the process's global subscriber.
    pub fn install() -> Self {
        let captured = Self::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(captured.clone()),
        )
        .expect("this test owns the process's subscriber");
        captured
    }

    /// Every line and span field captured so far.
    pub fn records(&self) -> Vec<String> {
        self.0.lock().expect("captured lock").clone()
    }

    fn push(&self, metadata: &Metadata<'_>, record: impl FnOnce(&mut Flatten<'_>)) {
        if !TARGETS.iter().any(|target| metadata.target().starts_with(target)) {
            return;
        }
        let mut text = format!("{}: ", metadata.name());
        record(&mut Flatten(&mut text));
        self.0.lock().expect("captured lock").push(text);
    }
}

impl<S> Layer<S> for Captured
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
        self.push(attrs.metadata(), |flatten| attrs.record(flatten));
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(metadata) = ctx.metadata(id) {
            self.push(metadata, |flatten| values.record(flatten));
        }
    }

    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        self.push(event.metadata(), |flatten| event.record(flatten));
    }
}

struct Flatten<'a>(&'a mut String);

impl tracing::field::Visit for Flatten<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}
