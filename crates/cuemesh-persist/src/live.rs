//! Process-local, reference-counted live topics. Durable cursors remain authoritative.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;

pub struct Topics<T> {
    inner: Arc<Mutex<Registry<T>>>,
}

struct Registry<T> {
    entries: HashMap<String, Entry<T>>,
    viewers: usize,
}

struct Entry<T> {
    sender: broadcast::Sender<T>,
    viewers: usize,
}

impl<T> Clone for Topics<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Default for Topics<T> {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Registry {
                entries: HashMap::new(),
                viewers: 0,
            })),
        }
    }
}

impl<T: Clone> Topics<T> {
    pub fn subscribe(&self, topic: String) -> Subscription<T> {
        let mut topics = self.inner.lock().expect("live topics lock");
        topics.viewers += 1;
        let entry = topics
            .entries
            .entry(topic.clone())
            .or_insert_with(|| Entry {
                sender: broadcast::channel(128).0,
                viewers: 0,
            });
        entry.viewers += 1;
        Subscription {
            receiver: entry.sender.subscribe(),
            topics: self.clone(),
            topic,
        }
    }

    pub fn publish(&self, topic: &str, payload: T) {
        // Do not hold the registry lock while notifying receivers on a hot topic.
        let sender = self
            .inner
            .lock()
            .expect("live topics lock")
            .entries
            .get(topic)
            .map(|entry| entry.sender.clone());
        if let Some(sender) = sender {
            let _ = sender.send(payload);
        }
    }

    pub fn viewers(&self) -> usize {
        self.inner.lock().expect("live topics lock").viewers
    }

    /// Keep idle connections cheap under load without delaying write notifications.
    pub fn keepalive(&self) -> Duration {
        Duration::from_secs(match self.viewers() {
            0..=63 => 15,
            64..=255 => 30,
            _ => 60,
        })
    }
}

pub struct Subscription<T> {
    receiver: broadcast::Receiver<T>,
    topics: Topics<T>,
    topic: String,
}

impl<T: Clone> Subscription<T> {
    pub async fn recv(&mut self) -> Result<T, broadcast::error::RecvError> {
        self.receiver.recv().await
    }
}

impl Subscription<()> {
    /// Skip earlier wakes before reading the authoritative durable cursor. A
    /// continuous writer must not keep us in a drain loop and starve the read.
    pub fn drain(&mut self) {
        if !self.receiver.is_empty() {
            self.receiver = self.receiver.resubscribe();
        }
    }
}

impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        let mut topics = self.topics.inner.lock().expect("live topics lock");
        if let Some(entry) = topics.entries.get_mut(&self.topic) {
            entry.viewers -= 1;
            if entry.viewers == 0 {
                topics.entries.remove(&self.topic);
            }
            topics.viewers -= 1;
        }
    }
}

pub fn event_topic(session: &str, run: Option<&str>) -> String {
    // JSON avoids collisions between arbitrary session/run identifiers.
    serde_json::to_string(&(session, run)).expect("string topic")
}

#[cfg(test)]
mod tests;
