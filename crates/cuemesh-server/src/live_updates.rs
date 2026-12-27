//! Transport pacing is distinct from task lease renewal and durable event IDs.
use crate::AppState;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::{stream, Stream, StreamExt};
use serde_json::{json, Value};
use std::{convert::Infallible, time::Duration};

pub(crate) fn session_interval(state: &AppState) -> Duration {
    state
        .store
        .event_topics()
        .map_or(Duration::from_secs(30), |topics| topics.keepalive())
}

pub(crate) fn sse(
    stream: impl Stream<Item = Result<Event, Infallible>> + Send + 'static,
    interval: Duration,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // Reconnecting an active viewer should not take a full idle heartbeat.
    // No ID on this control frame: clients resume after the last ledger row.
    let config = stream::once(async move {
        Ok(Event::default()
            .event("live.config")
            .retry(interval / 15)
            .data(json!({"keepalive_ms": interval.as_millis()}).to_string()))
    });
    Sse::new(config.chain(stream))
        .keep_alive(KeepAlive::new().interval(interval).text("keep-alive"))
}

/// Optional hint from a bridge's successful subscription acknowledgement.
/// Preserve the legacy cadence for peers that do not advertise one.
pub(crate) fn bridge_interval(ack: &Value) -> Duration {
    let ms = ack
        .pointer("/body/keepalive_ms")
        .or_else(|| ack.get("keepalive_ms"))
        .and_then(Value::as_u64)
        .filter(|ms| *ms != 0)
        .unwrap_or(30_000);
    Duration::from_millis(ms.clamp(5_000, 60_000))
}

pub(crate) fn bridge_heartbeat(interval: Duration) -> tokio::time::Interval {
    let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    timer
}
