//! A provider transcript and its client echo may arrive in either order.
//! Store a second source receipt without a second run. Independent client
//! events with the same words remain independent requests.
use super::*;
use tokio::sync::watch;

type Receipt = Option<Value>;

struct Recent {
    at: Instant,
    key: String,
    digest: String,
    result: watch::Receiver<Receipt>,
}

#[derive(Default)]
pub(super) struct Window(Mutex<HashMap<String, Recent>>);

pub(super) struct Ticket {
    hash: String,
    result: watch::Sender<Receipt>,
}

pub(super) enum Admission {
    Fresh(Ticket),
    Duplicate(Value),
}

impl Window {
    pub(super) async fn admit(
        &self,
        state: &AppState,
        call: &ActiveCall,
        req: &UtteranceRequest,
        principal: &cuemesh_core::platform::Principal,
    ) -> Result<Admission, LiveCallError> {
        let hash = conversations::digest(&json!([
            principal.subject_id,
            req.text.trim().to_lowercase()
        ]));
        let digest = reconnect::digest(req);
        let (mut result, same_key) = {
            let mut entries = self.0.lock().await;
            entries.retain(|_, entry| entry.at.elapsed() < Duration::from_secs(6));
            if let Some(entry) = entries.get(&hash).filter(|e| {
                e.key == req.utterance_id
                    || e.key.starts_with("srv_")
                    || req.utterance_id.starts_with("srv_")
            }) {
                let same = entry.key == req.utterance_id;
                if same && entry.digest != digest {
                    return Err(LiveCallError::TaskConflict(
                        "utterance ID already reserved".into(),
                    ));
                }
                (entry.result.clone(), same)
            } else {
                let (tx, rx) = watch::channel(None);
                entries.insert(
                    hash.clone(),
                    Recent {
                        at: Instant::now(),
                        key: req.utterance_id.clone(),
                        digest,
                        result: rx,
                    },
                );
                return Ok(Admission::Fresh(Ticket { hash, result: tx }));
            }
        };
        // A duplicate that races admission waits for its actual receipt.
        if !matches!(
            timeout(Duration::from_secs(6), result.changed()).await,
            Ok(Ok(()))
        ) {
            return Err(LiveCallError::ServiceUnavailable(
                "original utterance was not admitted".into(),
            ));
        }
        let receipt = result.borrow().clone();
        let Some(mut response) = receipt else {
            return Ok(Admission::Duplicate(
                json!({"accepted":true,"deduplicated":true}),
            ));
        };
        if let Some(run) = response["runId"].as_str().filter(|_| !same_key) {
            state
                .store
                .bind_voice_echo(&call.session_id, &req.utterance_id, &digest, run)
                .await?;
            response["deduplicated"] = json!(true);
        } else if let Some(kind) = response["control"].as_str().filter(|_| !same_key) {
            // Remember the second transport ID too. Replaying a peer's echo
            // on a replacement call must not stop or approve unrelated work.
            let (_, Json(mut duplicate)) = controls::Control::new(call, req, principal)
                .apply(state, call, kind, async {
                    Ok((StatusCode::ACCEPTED, Json(response.clone())))
                })
                .await?;
            duplicate["deduplicated"] = json!(true);
            return Ok(Admission::Duplicate(duplicate));
        }
        Ok(Admission::Duplicate(response))
    }

    pub(super) async fn finish(
        &self,
        ticket: Ticket,
        outcome: &Result<(StatusCode, Json<Value>), LiveCallError>,
    ) {
        if let Ok((_, Json(response))) = outcome {
            let mut receipt = response.clone();
            if let Some(data) = receipt.as_object_mut() {
                data.remove("recovery");
            }
            ticket.result.send_replace(Some(receipt));
        } else {
            let mut entries = self.0.lock().await;
            if entries
                .get(&ticket.hash)
                .is_some_and(|entry| entry.result.same_channel(&ticket.result.subscribe()))
            {
                entries.remove(&ticket.hash);
            }
        }
    }
}
