//! The registry is private application state. Attached repositories and new
//! project directories must satisfy the separate execution workspace policy.
use super::*;
use std::path::{Path, PathBuf};

impl Scope {
    /// Revalidate after any lock or asynchronous lookup. In particular, do
    /// not wait for a user takeover while holding the project registry lock.
    pub(super) async fn check_project_action(&self, name: &str) -> Result<(), ServerError> {
        let session = self.session_id.as_deref().ok_or(ServerError::Forbidden)?;
        let current = crate::ensure_session(&self.state, session).await?;
        if current.status != "open" || current.agent_id != self.agent {
            return Err(ServerError::Forbidden);
        }
        crate::runtime_policy::ensure_session_not_revoked(
            self.state.store.as_ref(),
            session,
            &self.state.account_id,
        )
        .await?;
        let policy = self.state.policy()?;
        if matches!(policy.operation(SERVER_KEY, name), Operation::Change)
            && self.state.store.taken_over(&self.run).await?
        {
            return Err(ServerError::Conflict(
                "Project action paused by takeover".into(),
            ));
        }
        if self.live_task().await?.kind != "prompt" {
            return Err(ServerError::Forbidden);
        }
        self.require_tool(name)
    }
}

#[cfg(test)]
pub(super) async fn claimed(state: AppState, session: &str) -> Scope {
    use crate::context_recall::tests as fixture;
    fixture::session(&state, session, "buddy").await;
    let mut input = fixture::task(&format!("run_{session}"), session, "buddy");
    input.status = "queued".into();
    state.store.upsert_task(&input).await.unwrap();
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(300), "project-test")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, input.id);
    Scope {
        state,
        agent: task.agent_id,
        run: task.id,
        session_id: task.session_id,
        lease_generation: task.lease_generation,
        active: Arc::new(AtomicBool::new(true)),
        session_meta: Arc::new(std::sync::Mutex::new(SessionMeta::default())),
    }
}

pub(super) struct Boundary {
    home: Option<crate::isolation::RuntimeHome>,
    root: PathBuf,
    confined: bool,
}

impl Boundary {
    pub(super) fn new(state: &AppState, agent: &str) -> Result<Self, ServerError> {
        let home = state.runtime_home()?;
        let root = match &home {
            Some(home) => strip_windows_verbatim(home.workspace.clone()),
            None => {
                let root = workspace_root(state, agent);
                if state.account_id != accounts::DEFAULT_ACCOUNT_ID {
                    project_registry::check_location(&root)?;
                }
                resolve_canonical_path(&root)?
            }
        };
        let confined = home.is_some() || state.account_id != accounts::DEFAULT_ACCOUNT_ID;
        Ok(Self {
            home,
            root,
            confined,
        })
    }

    pub(super) fn creation_root(&self, requested: Option<&str>) -> Result<PathBuf, ServerError> {
        if requested.is_some_and(|value| value.split(['/', '\\']).any(|part| part == "..")) {
            return Err(invalid("Project root may not contain parent traversal"));
        }
        let raw = requested
            .map(PathBuf::from)
            .unwrap_or_else(|| self.root.join("projects"));
        self.candidate(&raw)
    }

    pub(super) fn candidate(&self, path: &Path) -> Result<PathBuf, ServerError> {
        let resolved = match &self.home {
            Some(home) => strip_windows_verbatim(
                home.project_path(
                    path.to_str()
                        .ok_or_else(|| invalid("Invalid project path"))?,
                    false,
                )?,
            ),
            None => resolve_canonical_path(path)?,
        };
        if !is_path_within(&resolved, &self.root) {
            return Err(invalid(
                "Project directory must be within the authorized agent workspace",
            ));
        }
        Ok(resolved)
    }

    pub(super) fn create_parents(&self, path: &Path) -> Result<(), ServerError> {
        let checked = self.candidate(path)?;
        if let Some(home) = &self.home {
            let created = home.project_path(&checked.to_string_lossy(), true)?;
            if strip_windows_verbatim(created) != checked {
                return Err(invalid("Project root was redirected"));
            }
        } else {
            std::fs::create_dir_all(checked)
                .map_err(|e| invalid(format!("Failed to create projects root: {e}")))?;
        }
        Ok(())
    }

    pub(super) fn existing(&self, raw: &str) -> Result<String, ServerError> {
        let resolved = match &self.home {
            Some(home) => strip_windows_verbatim(home.resolve("project_dir", raw)?.into()),
            None => resolve_canonical_path(Path::new(raw))?,
        };
        if !resolved.is_dir() || (self.confined && !is_path_within(&resolved, &self.root)) {
            return Err(invalid(
                "Project is missing or outside this account's workspace",
            ));
        }
        resolved
            .into_os_string()
            .into_string()
            .map_err(|_| invalid("Invalid project path"))
    }

    pub(super) fn registered(&self, project: &RegisteredProject) -> Result<(), ServerError> {
        let checked = self.existing(&project.path)?;
        if !paths_equal(&project.path, &checked)
            || project.kind != "local_workspace"
            || stable_project_id(&project.kind, &project.path) != project.id
        {
            return Err(invalid(
                "Project location is missing or changed. Reattach the intended folder.",
            ));
        }
        Ok(())
    }

    pub(super) fn thread(&self, raw: String) -> Result<String, ServerError> {
        if self.confined {
            self.existing(&raw)
        } else {
            Ok(raw)
        }
    }
}
