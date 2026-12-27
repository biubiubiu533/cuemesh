//! The registry is private application state. Attached repositories and new
//! project directories must satisfy the separate execution workspace policy.
use super::*;
use std::path::{Path, PathBuf};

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
            None => resolve_canonical_path(&workspace_root(state, agent))?,
        };
        let confined = home.is_some() || state.account_id != accounts::DEFAULT_ACCOUNT_ID;
        Ok(Self {
            home,
            root,
            confined,
        })
    }

    pub(super) fn creation_root(&self, requested: Option<&str>) -> Result<PathBuf, ServerError> {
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
