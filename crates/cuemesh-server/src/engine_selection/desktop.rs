//! Trusted, in-process opt-in for Desktop's own local launchers. These values
//! are never constructed from an HTTP request, an agent profile or discovery.
use super::Driver;
#[cfg(windows)]
use super::{incompatible, Resolved};
use crate::AppState;
#[cfg(windows)]
use crate::{isolation, ServerError};
#[cfg(windows)]
use sha2::Sha256;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

/// A host-verified native runtime and its locally declared or cached models.
/// Supply the provider's own home directory, never a credential or command line.
#[derive(Clone)]
pub struct DesktopEngine {
    pub engine_id: String,
    pub command: Vec<PathBuf>,
    pub models: Vec<String>,
    pub login_home: PathBuf,
}

#[derive(Default)]
pub(crate) struct Defaults {
    agents: Vec<String>,
    engines: Vec<Registration>,
}

impl AppState {
    /// Enable native choices on the listed host-owned agents only. No discovery,
    /// login file access, mutations or subprocesses occur during registration.
    pub fn with_desktop_engine_defaults(
        mut self,
        agent_ids: Vec<String>,
        engines: Vec<DesktopEngine>,
    ) -> Self {
        self.desktop_engines = Arc::new(Defaults {
            agents: agent_ids,
            engines: engines.into_iter().map(Registration::new).collect(),
        });
        self
    }
}

pub(super) fn local_path(path: &Path) -> bool {
    if !path.is_absolute() || path.components().any(|c| c == Component::ParentDir) {
        return false;
    }
    #[cfg(windows)]
    {
        use std::path::Prefix;
        matches!(path.components().next(), Some(Component::Prefix(p))
            if matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)))
    }
    #[cfg(not(windows))]
    {
        true
    }
}

struct Registration {
    binding: DesktopEngine,
    // Tauri validates publisher/signature before calling the trusted builder.
    // Pin its exact native image here. A script interpreter is not a signed driver.
    image: Option<[u8; 32]>,
}

impl Registration {
    fn new(binding: DesktopEngine) -> Self {
        #[cfg(windows)]
        let image = native_exe(&binding)
            .and_then(|path| login::Image::pin(path).ok())
            .map(|image| image.digest);
        #[cfg(not(windows))]
        let image = None;
        Self { binding, image }
    }
}

fn native_exe(binding: &DesktopEngine) -> Option<&Path> {
    let [exe] = binding.command.as_slice() else {
        return None;
    };
    let expected = match binding.engine_id.as_str() {
        "codex" => "codex.exe",
        "claude-code" => "claude.exe",
        _ => return None,
    };
    (local_path(exe) && exe.file_name()?.eq_ignore_ascii_case(expected)).then_some(exe.as_path())
}

impl Defaults {
    pub(super) fn driver(&self, agent: &str, engine: &str) -> Result<Option<Driver>, &'static str> {
        if !self.agents.iter().any(|id| id == agent) {
            return Ok(None);
        }
        let mut matches = self
            .engines
            .iter()
            .filter(|e| e.binding.engine_id == engine);
        let Some(registered) = matches.next() else {
            // An explicitly opted-in host must not inherit a manifest fallback.
            return Err("not_configured");
        };
        if matches.next().is_some() {
            return Err("ambiguous_binding");
        }
        if !cfg!(windows) {
            return Err("login_isolation_unavailable");
        }
        let binding = &registered.binding;
        let folder = if engine == "codex" {
            ".codex"
        } else {
            ".claude"
        };
        if native_exe(binding).is_none()
            || !local_path(&binding.login_home)
            || !binding.login_home.ends_with(folder)
        {
            return Err("unsupported_binding");
        }
        let image = registered.image.ok_or("unverified_driver")?;
        let command = binding
            .command
            .iter()
            .map(|p| p.to_str().map(String::from).ok_or("invalid_binding"))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Driver {
            command,
            models: binding.models.clone(),
            text_only: true,
            login_home: Some(binding.login_home.clone()),
            image: Some(image),
        }))
    }
}

#[cfg(windows)]
mod login;
#[cfg(all(windows, test))]
pub(super) use login::{pin_login, Image};

/// Keep launch authority private to the registry. The adapter can publish
/// only after process containment and a fresh check of the session grant.
#[cfg(windows)]
pub(crate) struct LaunchGuard {
    login: login::LoginGuard,
    _image: login::Image,
}

#[cfg(windows)]
impl LaunchGuard {
    pub(crate) fn publish(&mut self) -> Result<(), ServerError> {
        self.login.publish()
    }
}

#[cfg(windows)]
impl Resolved {
    pub(crate) fn pin_launch(
        &self,
        home: &isolation::RuntimeHome,
    ) -> Result<Option<LaunchGuard>, ServerError> {
        let Some(source) = self.driver.login_home.as_deref() else {
            return Ok(None);
        };
        let [program] = self.driver.command.as_slice() else {
            return Err(incompatible());
        };
        let image = login::Image::pin(Path::new(program))?;
        if Some(image.digest) != self.driver.image {
            return Err(incompatible());
        }
        let login = login::pin_login(source, home, &self.choice.engine_id)?;
        Ok(Some(LaunchGuard {
            login,
            _image: image,
        }))
    }
}
