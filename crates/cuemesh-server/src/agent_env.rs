//! The environment that CueMesh passes to agent and runtime processes.
//!
//! Local agents inherit the service environment so that their own credentials and
//! tooling keep working. CueMesh withholds its own credentials, so a tool call
//! that prints the environment cannot expose them, and its lifecycle bindings,
//! so a nested CueMesh does not claim this service's owner or supervisor.

use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use tokio::process::Command;

/// Explicit per-launch inputs also used by the background model catalog and
/// discovery probes. Never modify the service process's environment.
#[derive(Clone, Default)]
pub(super) struct Launch {
    pub(super) home: Option<super::isolation::RuntimeHome>,
    pub(super) cwd: Option<String>,
    pub(super) contract: Option<std::sync::Arc<super::deployment::Contract>>,
    pub(super) policy: super::resource_access::Source,
    pub(super) protected_tokens: Vec<String>,
}

impl super::AppState {
    pub(super) fn runtime_launch(&self) -> Result<Launch, super::ServerError> {
        Ok(Launch {
            home: self.runtime_home()?,
            cwd: None,
            contract: self.deployment.clone(),
            policy: self.resource_policy.clone(),
            protected_tokens: self
                .directory
                .team()
                .catalogs
                .mcp_servers
                .iter()
                .filter_map(|server| server.extra.get("token_env")?.as_str())
                .filter(|key| cuemesh_manifest::is_valid_env_var_name(key))
                .map(str::to_owned)
                .collect(),
        })
    }
}

impl Launch {
    pub(super) fn configure_base(&self, command: &mut Command) -> Result<(), super::ServerError> {
        if let Some(home) = &self.home {
            home.configure(command)?;
        } else {
            withhold_service_environment(command);
        }
        for name in &self.protected_tokens {
            command.env_remove(name);
        }
        Ok(())
    }

    pub(super) fn configure(
        &self,
        command: &mut Command,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<(), super::ServerError> {
        self.configure_base(command)?;
        if self.home.is_none() {
            augment_dccmcp_path(command);
            if let Some(vars) = entry
                .extra
                .get("env")
                .and_then(serde_json::Value::as_object)
            {
                for (key, value) in vars {
                    let name = key.trim();
                    if !name.is_empty() && !withheld(name) {
                        if let Some(value) = value.as_str() {
                            command.env(name, value);
                        }
                    }
                }
            }
        }
        for token in &self.protected_tokens {
            command.env_remove(token);
        }
        if let Some(contract) = &self.contract {
            command.env(
                "CUEMESH_DEPLOYMENT_CONTRACT",
                serde_json::to_string(contract.as_ref())?,
            );
        } else {
            command.env_remove("CUEMESH_DEPLOYMENT_CONTRACT");
        }
        Ok(())
    }

    pub(super) fn set_cwd(
        &self,
        command: &mut Command,
        cwd: Option<&str>,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<(), super::ServerError> {
        if let Some(home) = &self.home {
            command.current_dir(home.resolve("execution_dir", cwd.unwrap_or("."))?);
        } else if let Some(dir) = cwd
            .map(str::to_owned)
            .or_else(|| super::entrypoint_cwd(entry))
        {
            command.current_dir(dir);
        }
        Ok(())
    }
}

const SERVICE_VARIABLES: &[&str] = &[
    "CUEMESH_DCC_BUDDY_AUTOMATION_ADDR",
    "CUEMESH_ACCOUNTS_DIR",
    "CUEMESH_EXECUTION_NODES_FILE",
    "CUEMESH_ISOLATION_ROOT",
    "CUEMESH_RESOURCE_POLICY",
    "CUEMESH_DEPLOYMENT_CONTRACT",
    "CUEMESH_TOKEN",
    super::accounts::ACCOUNTS_KEY_ENV,
    "CUEMESH_DATABASE_URL",
    "CUEMESH_MEMBERS_FILE",
    "CUEMESH_IDENTITY_FILE",
    "CUEMESH_OWNER_PID",
    "CUEMESH_SUPERVISOR_PID",
    "CUEMESH_FEISHU_APP_SECRET",
    "CUEMESH_FEISHU_ENCRYPT_KEY",
    "CUEMESH_FEISHU_VERIFICATION_TOKEN",
    "CUEMESH_WECOM_SECRET",
    "CUEMESH_MONICA_TOKEN",
    "DCC_MCP_DESKTOP_CUEMESH_TOKEN",
];

const SERVICE_PREFIXES: [&str; 8] = [
    "CUEMESH_COLLABORATION_",
    "CUEMESH_ACCOUNT_",
    "CUEMESH_MCP_CREDENTIAL_",
    "CUEMESH_OPENMAUSBOT_",
    "CUEMESH_WEBHOOK_",
    "CUEMESH_MULTICA_",
    "CUEMESH_SUBSCRIPTION_",
    "CUEMESH_SYNC_",
];

pub(crate) fn memory_credential(name: &str) -> bool {
    name.starts_with("CUEMESH_MEMORY_")
        || matches!(name, "CUEMESH_MEM0_TOKEN" | "CUEMESH_TENCENTDB_TOKEN")
}

pub(crate) fn withheld(name: &str) -> bool {
    let name = name.to_ascii_uppercase();
    SERVICE_VARIABLES.contains(&name.as_str())
        || memory_credential(&name)
        || SERVICE_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub(crate) fn withhold_service_environment(command: &mut Command) {
    for name in SERVICE_VARIABLES {
        command.env_remove(name);
    }
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(withheld) {
            command.env_remove(name);
        }
    }
}

/// Collect official installed `dccmcp` CLI directories (such as
/// `%LOCALAPPDATA%\dcc-mcp\bin` and `~/.local/bin`) that exist on this machine.
fn dccmcp_path_dirs() -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
        let dir1 = PathBuf::from(&local_app).join("dcc-mcp").join("bin");
        if dir1.is_dir() {
            dirs.push(dir1);
        }
        let dir2 = PathBuf::from(&local_app).join("dcc-mcp Desktop");
        if dir2.is_dir() {
            dirs.push(dir2);
        }
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        let local_bin = PathBuf::from(home).join(".local").join("bin");
        if local_bin.is_dir() {
            dirs.push(local_bin);
        }
    }
    dirs
}

/// Append missing `extra_dirs` to the existing PATH, preserving the caller's
/// search order. Official CLI directories must never shadow tools the user
/// placed earlier on PATH (for example a different `python` installation):
/// they are only a fallback for when `dccmcp` is not otherwise discoverable.
fn path_with_appended(current: &OsStr, extra_dirs: &[PathBuf]) -> Option<OsString> {
    let mut paths: Vec<PathBuf> = std::env::split_paths(current).collect();
    let mut changed = false;
    for dir in extra_dirs {
        if !paths.iter().any(|p| p == dir) {
            paths.push(dir.clone());
            changed = true;
        }
    }
    changed.then(|| std::env::join_paths(paths).ok()).flatten()
}

/// Ensure official installed `dccmcp` CLI directories are present on the
/// spawned agent's `PATH` without changing the relative order of existing
/// entries.
pub(crate) fn augment_dccmcp_path(command: &mut Command) {
    let extra_dirs = dccmcp_path_dirs();
    if extra_dirs.is_empty() {
        return;
    }
    let current = std::env::var_os("PATH").unwrap_or_default();
    if let Some(joined) = path_with_appended(&current, &extra_dirs) {
        command.env("PATH", joined);
    }
}

/// Propagate anti-recursion call lineage (`CUEMESH_CALL_DEPTH` and `CUEMESH_CALL_CHAIN`)
/// into spawned child runtimes so external agents (Codex, WorkBuddy, Claude Code) calling
/// back into CueMesh cannot form unbounded delegation loops.
pub(crate) fn apply_call_lineage(command: &mut Command, depth: u32, chain: &[String]) {
    command.env("CUEMESH_CALL_DEPTH", depth.to_string());
    if !chain.is_empty() {
        command.env("CUEMESH_CALL_CHAIN", chain.join(","));
    }
}

/// Pin the actual interpreter for simulated CLI peers. A launcher can
/// report a version and still fail when the child's working directory or
/// environment is different from the test harness.
#[cfg(test)]
pub(crate) fn fixture_python() -> &'static str {
    static PYTHON: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PYTHON.get_or_init(|| {
        let programs = if cfg!(windows) {
            ["python", "python3"]
        } else {
            ["python3", "python"]
        };
        for candidate in programs {
            let mut command = std::process::Command::new(candidate);
            #[cfg(windows)]
            {
                use std::os::windows::process::CommandExt;
                command.creation_flags(0x0800_0000);
            }
            let Ok(out) = command
                .args([
                    "-I",
                    "-B",
                    "-c",
                    "import sys; sys.stdout.buffer.write(sys.executable.encode('utf-8'))",
                ])
                .output()
            else {
                continue;
            };
            if out.status.success() {
                if let Ok(path) = String::from_utf8(out.stdout) {
                    if std::path::Path::new(&path).is_file() {
                        return path;
                    }
                }
            }
        }
        panic!("Python 3 is required for the offline runtime fixtures")
    })
}

#[cfg(test)]
mod tests {
    use super::{path_with_appended, withheld};
    use std::ffi::{OsStr, OsString};
    use std::path::PathBuf;

    fn paths(value: &OsStr) -> Vec<PathBuf> {
        std::env::split_paths(value).collect()
    }

    /// Resolve `program` the same way `find_command` does: first executable
    /// match in PATH order. Used to prove which directory a child would pick.
    fn first_match_in(search_path: &OsStr, program: &str) -> Option<PathBuf> {
        paths(search_path)
            .into_iter()
            .filter(|dir| !dir.as_os_str().is_empty())
            .find_map(|dir| {
                let candidate = dir.join(program);
                candidate.is_file().then_some(candidate)
            })
    }

    #[test]
    fn appended_dirs_preserve_existing_search_order() {
        let current: OsString = std::env::join_paths([
            PathBuf::from("first"),
            PathBuf::from("second"),
            PathBuf::from("third"),
        ])
        .unwrap();
        let extra = [PathBuf::from("official"), PathBuf::from("local")];
        let result = path_with_appended(&current, &extra).unwrap();
        assert_eq!(
            paths(&result),
            vec![
                PathBuf::from("first"),
                PathBuf::from("second"),
                PathBuf::from("third"),
                PathBuf::from("official"),
                PathBuf::from("local"),
            ]
        );
    }

    #[test]
    fn appended_dir_is_reachable_but_never_shadows_existing_tools() {
        // Build a throwaway tree: the user dir holds its own `python`, the
        // official dir holds `dccmcp`. PATH resolution must keep picking the
        // user's `python` while still finding `dccmcp` from the official dir.
        let root = std::env::temp_dir().join(format!("cuemesh-path-test-{}", std::process::id()));
        let user_bin = root.join("user-bin");
        let official_bin = root.join("official-bin");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&user_bin).unwrap();
        std::fs::create_dir_all(&official_bin).unwrap();
        let user_python = user_bin.join("python");
        let official_python = official_bin.join("python");
        let official_dccmcp = official_bin.join("dccmcp");
        std::fs::write(&user_python, b"").unwrap();
        std::fs::write(&official_python, b"").unwrap();
        std::fs::write(&official_dccmcp, b"").unwrap();

        let current: OsString = std::env::join_paths([user_bin.clone()]).unwrap();
        let result = path_with_appended(&current, std::slice::from_ref(&official_bin)).unwrap();

        // User directory stays first, so a same-named tool keeps winning.
        assert_eq!(first_match_in(&result, "python"), Some(user_python));
        // dccmcp is absent from the original PATH but still discoverable.
        assert_eq!(first_match_in(&result, "dccmcp"), Some(official_dccmcp));

        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn existing_dirs_are_not_duplicated_or_reordered() {
        let current: OsString =
            std::env::join_paths([PathBuf::from("official"), PathBuf::from("user-bin")]).unwrap();
        let result = path_with_appended(&current, &[PathBuf::from("official")]);
        assert!(
            result.is_none(),
            "PATH must be unchanged when dirs already exist"
        );
        assert_eq!(
            paths(&current),
            vec![PathBuf::from("official"), PathBuf::from("user-bin")]
        );
    }

    #[test]
    fn service_credentials_and_bindings_are_withheld() {
        for name in [
            "CUEMESH_TOKEN",
            crate::accounts::ACCOUNTS_KEY_ENV,
            "CUEMESH_ACCOUNT_TEAM_PRIVATE",
            "CUEMESH_ACCOUNTS_DIR",
            "CUEMESH_EXECUTION_NODES_FILE",
            "CUEMESH_MCP_CREDENTIAL_DEADBEEF",
            "CUEMESH_MEMORY_TOKEN",
            "CUEMESH_MEM0_TOKEN",
            "CUEMESH_TENCENTDB_TOKEN",
            "cuemesh_database_url",
            "CUEMESH_MEMBERS_FILE",
            "CUEMESH_IDENTITY_FILE",
            "CUEMESH_ACCOUNTS_KEY",
            "CUEMESH_OWNER_PID",
            "CUEMESH_OPENMAUSBOT_KEY",
            "cuemesh_account_team_cuemesh_openmausbot_key",
            "CUEMESH_WEBHOOK_GITHUB",
            "CUEMESH_MULTICA_INSTANCES",
            "cuemesh_multica_token_studio",
            "CUEMESH_COLLABORATION_PROFILES",
            "CUEMESH_DCC_BUDDY_AUTOMATION_ADDR",
            "cuemesh_collaboration_token_studio",
            "CUEMESH_SUBSCRIPTION_GRANTS_FILE",
            "cuemesh_subscription_relay_token",
            "CUEMESH_SYNC_NODE_TOKEN",
            "CUEMESH_SYNC_HUB_URL",
            "cuemesh_sync_nodes_file",
            "DCC_MCP_DESKTOP_CUEMESH_TOKEN",
        ] {
            assert!(withheld(name), "{name}");
        }
    }

    #[test]
    fn agent_configuration_is_passed_through() {
        for name in [
            "CUEMESH_WORKSPACE",
            "CUEMESH_HOME",
            "CUEMESH_DCC_MCP_URL",
            "DCC_MCP_RUNTIME_SURFACE",
            "DCC_MCP_SIDEBAR_BROWSER",
            "DCC_MCP_SIDEBAR_BROWSER_MCP",
            "DCC_MCP_SIDEBAR_BROWSER_TOKEN",
            "PROVIDER_API_KEY",
            "PATH",
            "MY_PLUGIN_TOKEN",
        ] {
            assert!(!withheld(name), "{name}");
        }
    }
}
