//! Local command consent lives with one verified native thread. A provider
//! receives only an ordinary one-shot decision. No rule is written to disk.
use super::*;

use run_approvals::{SESSION_COMMAND_OPTION as OPTION, SESSION_COMMAND_SCOPE as SCOPE};

#[derive(Default)]
pub(super) struct Consent {
    previous: Option<String>,
    revision: Option<u64>,
}

impl Consent {
    pub(super) fn begin(&mut self, revision: Option<u64>) {
        if revision.is_none() {
            self.previous = None;
        }
        self.revision = revision;
    }

    // Check the raw provider values before a UI projection can trim, redact
    // or collapse distinct commands. Never cache a retry or extra capability.
    pub(super) fn available(&self, params: &Value) -> bool {
        let Some(command) = params["command"].as_str() else {
            return false;
        };
        let Some(cwd) = params["cwd"].as_str() else {
            return false;
        };
        self.revision.is_some()
            && !command.is_empty()
            && command.chars().count() <= 320
            && command.trim() == command
            && !command.chars().any(char::is_control)
            && redact_secrets(command) == command
            && std::path::Path::new(cwd).is_absolute()
            && !cwd.chars().any(char::is_control)
            && params["approvalId"].is_null()
            && params["additionalPermissions"].is_null()
            && params["networkApprovalContext"].is_null()
            && params["proposedNetworkPolicyAmendments"].is_null()
            && (params["environmentId"].is_null()
                || params["environmentId"]
                    .as_str()
                    .is_some_and(|id| !id.trim().is_empty() && id.len() <= 128))
            && params["availableDecisions"]
                .as_array()
                .is_some_and(|items| items.iter().any(|v| v == "accept"))
    }

    fn key(&self, params: &Value) -> Option<String> {
        if !self.available(params) {
            return None;
        }
        let mut fields = params.as_object()?.clone();
        for field in ["turnId", "itemId", "startedAtMs"] {
            fields.remove(field);
        }
        Some(digest(&Value::Object(fields)))
    }

    async fn verify(&self, sink: DeltaSink<'_>) -> Result<(), ServerError> {
        let session = sink
            .task
            .session_id
            .as_deref()
            .ok_or(ServerError::Forbidden)?;
        let policy = runtime_policy::ensure_session_not_revoked(
            sink.store,
            session,
            accounts::DEFAULT_ACCOUNT_ID,
        )
        .await?
        .ok_or(ServerError::Forbidden)?;
        if Some(policy.revision) != self.revision
            || policy.provider != runtime_policy::PolicyProvider::CodexAppServer
            || policy.sync_state != runtime_policy::PolicySyncState::Effective
            || !policy.effective.as_ref().is_some_and(|p| {
                p.approval_policy.as_deref() == Some("on-request")
                    && matches!(p.sandbox.as_deref(), Some("workspace-write" | "read-only"))
            })
        {
            return Err(ServerError::Conflict("Session permissions changed".into()));
        }
        Ok(())
    }

    pub(super) async fn check_before_send(&self, sink: DeltaSink<'_>) -> Result<(), ServerError> {
        if self.previous.is_some() {
            self.verify(sink).await?;
        }
        Ok(())
    }

    pub(super) async fn decide(
        &mut self,
        sink: DeltaSink<'_>,
        params: &Value,
        request: &Value,
    ) -> Result<Option<String>, ServerError> {
        let key = if request["command_execution"]["session_scope"] == SCOPE {
            self.key(params)
        } else {
            None
        };
        if key != self.previous {
            self.previous = None;
        }
        if self.previous.is_some() {
            run_control::wait_for_runtime(sink.store, sink.task).await?;
            self.verify(sink).await?;
            let session = sink
                .task
                .session_id
                .as_deref()
                .ok_or(ServerError::Forbidden)?;
            let reused = event(
                session,
                "prompt.approval.reused",
                json!({
                    "session_id":session,"run_id":sink.task.id,"attempt":sink.task.attempts,
                    "option_id":OPTION,"session_scope":SCOPE,"thread_id":params["threadId"],
                    "turn_id":params["turnId"],"item_id":params["itemId"]
                }),
            );
            if !sink.store.append_prompt_delta(sink.task, &reused).await? {
                return Err(ServerError::Forbidden);
            }
            return Ok(Some("accept".into()));
        }
        let result = run_approvals::request_codex_permission(sink, request).await?;
        let selected = result
            .as_ref()
            .filter(|v| v["outcome"] == "selected")
            .and_then(|v| v["optionId"].as_str());
        if selected == Some(OPTION) {
            self.verify(sink).await?;
            self.previous = Some(key.ok_or(ServerError::Forbidden)?);
            return Ok(Some("accept".into()));
        }
        Ok(selected.map(str::to_owned))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_ephemeral_callback_ids_can_change_between_identical_commands() {
        let mut grants = Consent::default();
        let base = json!({
            "command":"fixture read", "cwd":std::env::current_dir().unwrap(),
            "threadId":"thread", "turnId":"one", "itemId":"item", "environmentId":"a",
            "availableDecisions":["accept","cancel"], "startedAtMs":1
        });
        assert!(grants.key(&base).is_none());
        grants.begin(Some(1));
        let key = grants.key(&base).unwrap();
        for (field, changed) in [
            ("threadId", json!("other")),
            ("environmentId", json!("b")),
            ("command", json!("fixture  read")),
            ("command", json!("fixture read ")),
            ("command", json!("x".repeat(321))),
            ("cwd", json!(std::env::temp_dir().join("other"))),
            ("cwd", json!("relative")),
            ("networkApprovalContext", json!({})),
            ("approvalId", json!("retry")),
            ("additionalPermissions", json!({})),
            ("availableDecisions", json!(["cancel"])),
        ] {
            let mut next = base.clone();
            next[field] = changed;
            assert_ne!(grants.key(&next).as_ref(), Some(&key), "{field}");
        }
        let mut next = base;
        next["turnId"] = json!("two");
        next["itemId"] = json!("next");
        next["startedAtMs"] = json!(2);
        assert_eq!(grants.key(&next), Some(key));
    }
}
