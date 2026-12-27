//! A queue write is not a transport receipt. Match the platform reply to the
//! connection that accepted this notification and release waiters on reconnect.

use crate::{wecom_connection_key, AppState};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

pub(crate) async fn send(
    state: &AppState,
    channel_id: &str,
    sender: &mpsc::UnboundedSender<Value>,
    request_id: &str,
    frame: Value,
) -> bool {
    let key = wecom_connection_key(&state.account_id, channel_id);
    let (ack, response) = oneshot::channel();
    {
        let mut connections = state.wecom_connections.lock().await;
        let Some(connection) = connections
            .get_mut(&key)
            .filter(|c| c.sender.same_channel(sender))
        else {
            return false;
        };
        if connection.pending_notifications.contains_key(request_id) || sender.send(frame).is_err()
        {
            return false;
        }
        connection
            .pending_notifications
            .insert(request_id.to_owned(), ack);
    }
    // Drop a timed-out receiver before checking for a still-pending sender.
    let received = tokio::time::timeout(Duration::from_secs(10), response).await;
    match received {
        Ok(Ok(accepted)) => accepted,
        Ok(Err(_)) => false,
        Err(_) => {
            let mut connections = state.wecom_connections.lock().await;
            if let Some(connection) = connections
                .get_mut(&key)
                .filter(|c| c.sender.same_channel(sender))
            {
                if connection
                    .pending_notifications
                    .get(request_id)
                    .is_some_and(oneshot::Sender::is_closed)
                {
                    connection.pending_notifications.remove(request_id);
                }
            }
            false
        }
    }
}

pub(crate) async fn acknowledge(
    state: &AppState,
    channel_id: &str,
    sender: &mpsc::UnboundedSender<Value>,
    request_id: &str,
    accepted: bool,
) {
    let key = wecom_connection_key(&state.account_id, channel_id);
    let mut connections = state.wecom_connections.lock().await;
    if let Some(ack) = connections
        .get_mut(&key)
        .filter(|c| c.sender.same_channel(sender))
        .and_then(|c| c.pending_notifications.remove(request_id))
    {
        let _ = ack.send(accepted);
    }
}
