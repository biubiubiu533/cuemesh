//! One in-flight video negotiation per account session. The guard is never
//! waited on across provider I/O. A failed or cancelled handshake releases it
//! without consuming the generation.
use super::*;
use tokio::sync::OwnedMutexGuard;

type Generations = HashMap<String, u64>;

// Fail closed under excessive identifier churn. Evicting an arbitrary old ID
// would allow a stale client to reuse a previously granted generation.
const MAX_SHARE_IDS_PER_SESSION: usize = 1024;

#[derive(Default)]
pub(crate) struct BindingRegistry {
    sessions: Mutex<HashMap<String, Arc<Mutex<Generations>>>>,
}

pub(crate) struct Reservation {
    generations: OwnedMutexGuard<Generations>,
    share_id: String,
    generation: u64,
}

impl BindingRegistry {
    pub(crate) async fn reserve(
        &self,
        session_id: &str,
        request: Option<&LiveVideoNegotiation>,
    ) -> Result<Option<Reservation>, LiveCallError> {
        let Some(req) = request else { return Ok(None) };
        let session = self
            .sessions
            .lock()
            .await
            .entry(session_id.into())
            .or_default()
            .clone();
        let generations = session.try_lock_owned().map_err(|_| {
            LiveCallError::CallInProgress("live video negotiation is already in progress".into())
        })?;
        if let Some(high_water) = generations.get(&req.share_id) {
            if req.generation <= *high_water {
                return Err(LiveCallError::LiveVideoBindingExpired(
                    "use a fresh shareId or a higher liveVideo generation".into(),
                ));
            }
        } else if generations.len() >= MAX_SHARE_IDS_PER_SESSION {
            return Err(LiveCallError::RateLimited(
                "too many share IDs in this session; advance an existing generation".into(),
            ));
        }
        Ok(Some(Reservation {
            generations,
            share_id: req.share_id.clone(),
            generation: req.generation,
        }))
    }
}

impl Reservation {
    /// Called under the same lock as call registration, never on rejection.
    pub(crate) fn commit(mut self) {
        self.generations.insert(self.share_id, self.generation);
    }
}
