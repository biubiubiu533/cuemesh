//! Server-owned workspace and runtime state. The configured base is trusted.
//! Children below it must be real directories, including on subsequent uses.
use super::{accounts, AppState, ServerError};
use std::fs;
use std::path::{Component, Path, PathBuf};
use tokio::process::Command;

#[derive(Clone)]
pub(super) struct Isolation(PathBuf);

/// A preview is read-only. Only an actual insertion may pin its selected project.
pub(super) struct SessionWorkspace {
    pub(super) cwd: Option<String>,
    pub(super) selected: Option<String>,
    pub(super) bound: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RuntimeHome {
    pub(super) workspace: PathBuf,
    pub(super) home: PathBuf,
}

fn unavailable() -> ServerError {
    ServerError::Unavailable("account runtime directory is unavailable or redirected".into())
}

fn create_dir(path: &Path, recursive: bool) -> Result<(), ServerError> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.recursive(recursive).create(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(_) => Err(unavailable()),
    }
}

fn verify_directory(path: &Path) -> Result<(), ServerError> {
    let meta = path.symlink_metadata().map_err(|_| unavailable())?;
    if !meta.is_dir() || meta.is_symlink() {
        return Err(unavailable());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(unavailable());
        }
    }
    if path.canonicalize().map_err(|_| unavailable())? != path {
        return Err(unavailable());
    }
    Ok(())
}

/// Only used with individual server-generated path segments. Check each
/// ancestor before creating a descendant, never create through a symlink.
fn child(parent: &Path, name: &str) -> Result<PathBuf, ServerError> {
    let path = parent.join(name);
    if matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound) {
        create_dir(&path, false)?;
    }
    verify_directory(&path)?;
    Ok(path)
}

impl Isolation {
    pub(super) fn new(path: PathBuf) -> Result<Self, ServerError> {
        if !path.is_absolute() {
            return Err(ServerError::InvalidRequest(
                "CUEMESH_ISOLATION_ROOT must be absolute".into(),
            ));
        }
        create_dir(&path, true)?;
        let base = path.canonicalize().map_err(|_| unavailable())?;
        verify_directory(&base)?;
        if base.to_str().is_none() {
            return Err(unavailable());
        }
        Ok(Self(base))
    }

    pub(super) fn for_account(&self, account: &str) -> Result<RuntimeHome, ServerError> {
        if account != accounts::DEFAULT_ACCOUNT_ID {
            accounts::validate_account_id(account)?;
        }
        verify_directory(&self.0)?;
        // The fixed prefix avoids Windows reserved names such as AUX.
        let root = child(&self.0, &format!("account-{account}"))?;
        let workspace = child(&root, "work")?;
        let home = child(&root, "home")?;
        Ok(RuntimeHome { workspace, home })
    }

    pub(super) fn worktree_root(&self, account: &str) -> PathBuf {
        self.0
            .join(format!("account-{account}"))
            .join("work")
            .join(".cuemesh-worktrees")
    }
}

impl RuntimeHome {
    fn verify(&self) -> Result<(), ServerError> {
        verify_directory(self.home.parent().ok_or_else(unavailable)?)?;
        verify_directory(&self.home)?;
        verify_directory(&self.workspace)
    }

    /// Both relative and absolute directories are permitted. Keep paths in
    /// session metadata as supplied so every later use resolves symlinks anew.
    fn candidate(&self, field: &str, raw: &str) -> Result<PathBuf, ServerError> {
        self.verify()?;
        let invalid = || {
            ServerError::InvalidRequest(format!(
                "{field} must be an existing directory inside the account workspace, without '..'"
            ))
        };
        let raw = raw.trim();
        let path = Path::new(raw);
        if raw.is_empty()
            || raw.split(['/', '\\']).any(|part| part == "..")
            || path.components().any(|c| matches!(c, Component::ParentDir))
        {
            return Err(invalid());
        }
        #[cfg(windows)]
        {
            use std::path::Prefix;
            if let Some(Component::Prefix(prefix)) = path.components().next() {
                if !path.is_absolute()
                    || !matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_))
                {
                    return Err(invalid());
                }
            } else if path.has_root() {
                return Err(invalid());
            }
        }
        Ok(self.workspace.join(path))
    }

    pub(super) fn resolve(&self, field: &str, raw: &str) -> Result<String, ServerError> {
        let invalid = || {
            ServerError::InvalidRequest(format!(
                "{field} must be an existing directory inside the account workspace, without '..'"
            ))
        };
        let dir = self
            .candidate(field, raw)?
            .canonicalize()
            .map_err(|_| invalid())?;
        if !dir.starts_with(&self.workspace) || !dir.is_dir() {
            return Err(invalid());
        }
        dir.into_os_string().into_string().map_err(|_| invalid())
    }

    /// Check the nearest existing ancestor, including dangling links, before
    /// creating any directory. Re-check each child as we descend.
    pub(super) fn project_path(
        &self,
        raw: &str,
        create_parents: bool,
    ) -> Result<PathBuf, ServerError> {
        let mut path = self.candidate("project", raw)?;
        let mut missing = Vec::new();
        loop {
            match path.symlink_metadata() {
                Ok(_) => break,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let name = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .ok_or_else(unavailable)?;
                    #[cfg(windows)]
                    if name.contains(':') || name.ends_with(['.', ' ']) {
                        return Err(unavailable());
                    }
                    missing.push(name.to_owned());
                    if !path.pop() {
                        return Err(unavailable());
                    }
                }
                Err(_) => return Err(unavailable()),
            }
        }
        let mut checked =
            PathBuf::from(self.resolve("project", path.to_str().ok_or_else(unavailable)?)?);
        for name in missing.into_iter().rev() {
            checked = if create_parents {
                child(&checked, &name)?
            } else {
                checked.join(name)
            };
        }
        Ok(checked)
    }

    /// Some native clients (including Node's fs.realpathSync) cannot read
    /// Windows verbatim paths. Only send a plain path if it resolves to the
    /// exact same directory. Keep the internal identity canonical.
    pub(super) fn runtime_cwd(&self, raw: &str) -> Result<String, ServerError> {
        let canonical = self.resolve("cwd", raw)?;
        let path = Path::new(&canonical);
        let native = crate::worktree_reclaim::git_path(path).ok_or_else(unavailable)?;
        if native != canonical
            && Path::new(native)
                .canonicalize()
                .map_err(|_| unavailable())?
                != path
        {
            return Err(unavailable());
        }
        Ok(native.to_owned())
    }

    /// Git normally searches all ancestors and accepts linked metadata.
    /// Confine that search to this workspace before any worktree commands.
    pub(super) fn git_checkout(&self, path: &Path) -> Result<bool, ServerError> {
        self.verify()?;
        let outside = || {
            ServerError::AccessDenied(
                "Git checkout or metadata escapes the account workspace".into(),
            )
        };
        let canonical = path.canonicalize().map_err(|_| outside())?;
        if !canonical.starts_with(&self.workspace) {
            return Err(outside());
        }
        for dir in canonical
            .ancestors()
            .take_while(|p| p.starts_with(&self.workspace))
        {
            let marker = dir.join(".git");
            match marker.symlink_metadata() {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(outside()),
                Ok(_) => {}
            }
            let resolve = |candidate: &Path| -> Result<PathBuf, ServerError> {
                let target = candidate.canonicalize().map_err(|_| outside())?;
                if target.starts_with(&self.workspace) {
                    Ok(target)
                } else {
                    Err(outside())
                }
            };
            let marker = resolve(&marker)?;
            let git_dir = if marker.is_file() {
                let text = read_git_link(&marker)?;
                let pointer = text.trim().strip_prefix("gitdir: ").ok_or_else(outside)?;
                resolve(&dir.join(pointer))?
            } else {
                marker
            };
            let common = git_dir.join("commondir");
            if common.try_exists().map_err(|_| outside())? {
                let text = read_git_link(&resolve(&common)?)?;
                resolve(&git_dir.join(text.trim()))?;
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn prepare_worktree(&self, target: &Path) -> Result<(), ServerError> {
        self.verify()?;
        let root = child(&self.workspace, ".cuemesh-worktrees")?;
        if target.parent() != Some(root.as_path()) {
            return Err(unavailable());
        }
        match target.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            _ => verify_directory(target),
        }
    }

    pub(super) fn pi_session(&self, name: &str) -> Result<PathBuf, ServerError> {
        self.verify()?;
        child(&child(&self.home, "pi-sessions")?, name)
    }

    /// Start from a small operating-system environment. Inheriting arbitrary
    /// provider credentials, keyring sockets or profile overrides would undo
    /// the isolation even with HOME set correctly.
    pub(super) fn configure(&self, command: &mut Command) -> Result<(), ServerError> {
        self.verify()?;
        command.env_clear();
        for key in [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "COMSPEC",
            "PATHEXT",
            "SystemDrive",
            "ProgramFiles",
            "ProgramFiles(x86)",
            "ProgramData",
            "LANG",
            "LC_ALL",
            "LC_CTYPE",
            "TZ",
            "TERM",
            "SSL_CERT_DIR",
            "SSL_CERT_FILE",
        ] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        command
            .env("HOME", &self.home)
            .env("USERPROFILE", &self.home)
            .env("CUEMESH_WORKSPACE", &self.workspace)
            .current_dir(&self.workspace);
        for (key, name) in [
            ("CUEMESH_HOME", ".cuemesh"),
            ("CODEX_HOME", ".codex"),
            ("CLAUDE_CONFIG_DIR", ".claude"),
            ("XDG_CONFIG_HOME", ".config"),
            ("XDG_CACHE_HOME", ".cache"),
            ("XDG_DATA_HOME", ".data"),
            ("XDG_STATE_HOME", ".state"),
            ("XDG_RUNTIME_DIR", ".runtime"),
            ("APPDATA", "Roaming"),
            ("LOCALAPPDATA", "Local"),
            ("CUEMESH_MCP_DIR", "mcp"),
            ("CUEMESH_SECRETS_DIR", "secrets"),
            ("PI_CODING_AGENT_DIR", ".pi"),
        ] {
            command.env(key, child(&self.home, name)?);
        }
        let tmp = child(&self.home, "tmp")?;
        command
            .env("TMP", &tmp)
            .env("TEMP", &tmp)
            .env("TMPDIR", tmp);
        Ok(())
    }
}

fn read_git_link(path: &Path) -> Result<String, ServerError> {
    use std::io::Read;
    let file = fs::File::open(path).map_err(|_| unavailable())?;
    if !file
        .metadata()
        .is_ok_and(|m| m.is_file() && m.len() <= 32_768)
    {
        return Err(unavailable());
    }
    let mut content = String::new();
    file.take(32_769)
        .read_to_string(&mut content)
        .map_err(|_| unavailable())?;
    if content.len() > 32_768 {
        return Err(unavailable());
    }
    Ok(content)
}

impl AppState {
    /// Host manifests describe programs, but a scoped copy decides where
    /// runtime-specific configuration and model catalogs are resolved.
    pub(super) fn scope_entrypoints(
        &self,
        set: &mut cuemesh_manifest::ManifestSet,
    ) -> Result<bool, ServerError> {
        let Some(home) = self.runtime_home()? else {
            return Ok(false);
        };
        for agent in &mut set.team.agents {
            let Some(entry) = agent.entrypoints.get_mut("acp") else {
                continue;
            };
            if entry.command.is_none() {
                continue;
            }
            entry
                .extra
                .insert("cwd".into(), serde_json::json!(home.workspace));
            entry.extra.remove("env");
            if super::codex_app_server::matches(entry) {
                entry.extra.insert(
                    "codex_home".into(),
                    serde_json::json!(child(&home.home, ".codex")?),
                );
            }
            if super::is_claude_cli(entry) {
                entry.extra.insert(
                    "claude_config_dir".into(),
                    serde_json::json!(child(&home.home, ".claude")?),
                );
            }
        }
        Ok(true)
    }

    /// Opt in to per-account workspace confinement and clean process homes.
    pub fn with_isolation_root(mut self, base: PathBuf) -> Result<Self, ServerError> {
        self.isolation = Some(Isolation::new(base)?);
        Ok(self)
    }

    pub(super) fn runtime_home(&self) -> Result<Option<RuntimeHome>, ServerError> {
        self.isolation
            .as_ref()
            .map(|i| i.for_account(&self.scope.account_id))
            .transpose()
    }

    pub(super) fn check_session_paths(
        &self,
        project: Option<&str>,
        worktree: Option<&str>,
    ) -> Result<(), ServerError> {
        if let Some(home) = self.runtime_home()? {
            for (field, value) in [("project_dir", project), ("worktree_path", worktree)] {
                if let Some(path) = value.filter(|p| !p.trim().is_empty()) {
                    home.resolve(field, path)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn check_conversation_paths(
        &self,
        agent: &str,
        project: Option<&str>,
        worktree: Option<&str>,
    ) -> Result<(), ServerError> {
        self.check_session_paths(project, worktree)?;
        if self.isolation.is_none() && self.account_id != accounts::DEFAULT_ACCOUNT_ID {
            for path in [project, worktree]
                .into_iter()
                .flatten()
                .filter(|path| !path.trim().is_empty())
            {
                super::automation_mcp::validated_directory(self, agent, path)?;
            }
        }
        Ok(())
    }

    pub(super) async fn session_workspace(
        &self,
        id: &str,
        agent_id: &str,
        default: Option<String>,
    ) -> Result<SessionWorkspace, ServerError> {
        let home = self.runtime_home()?;
        let (_, map) = super::load_session_threads_meta(self).await?;
        let invalid = || {
            ServerError::Conflict(
                "Session project is unavailable or changed. Rebind it explicitly.".into(),
            )
        };
        if !map.is_object() || map.get(id).is_some_and(|meta| !meta.is_object()) {
            return Err(invalid());
        }
        let meta = &map[id];
        if meta["deleted"] == true {
            return Err(ServerError::NotFound(id.into()));
        }
        let mut cwd = None;
        for field in ["worktree_path", "project_dir"] {
            if meta[field].is_null() {
                continue;
            }
            let path = meta[field]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)?;
            let checked = super::automation_mcp::validated_directory(self, agent_id, path)?;
            if field == "project_dir"
                && !meta["project_id"].is_null()
                && meta["project_id"] != super::automation_mcp::local_project_id(&checked)
            {
                return Err(invalid());
            }
            cwd.get_or_insert(checked);
        }
        if !meta["project_id"].is_null() && meta["project_dir"].is_null() {
            return Err(invalid());
        }
        if cwd.is_some() {
            return Ok(SessionWorkspace {
                cwd,
                selected: None,
                bound: true,
            });
        }
        if let Some(path) =
            super::automation_mcp::active_project_dir_for_agent(self, agent_id).await?
        {
            return Ok(SessionWorkspace {
                selected: Some(super::automation_mcp::local_project_id(&path)),
                cwd: Some(path),
                bound: true,
            });
        }
        let cwd = match home {
            Some(home) => Some(home.resolve("workspace", ".")?),
            None => default,
        };
        Ok(SessionWorkspace {
            cwd,
            selected: None,
            bound: false,
        })
    }
}
