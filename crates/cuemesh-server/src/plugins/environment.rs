//! Credentials for one process launch. Never put resolved values in a
//! manifest, command argument, diagnostic representation or persisted config.
use super::*;
use cuemesh_manifest::Entrypoint;

#[derive(Default)]
pub(crate) struct Environment(BTreeMap<String, Option<String>>);

impl Environment {
    /// Remove the host's plugin credentials before applying this grant. This
    /// includes disabled bindings and credentials for other accounts' agents.
    pub(crate) fn masked(directory: &Directory) -> Self {
        let mut env = Self::default();
        for entry in &directory.team().catalogs.mcp_servers {
            if let Some(name) = entry.extra.get("token_env").and_then(Value::as_str) {
                if entry.transport.as_deref() == Some(REMOTE_TRANSPORT) && valid_token_env(name) {
                    env.0.insert(name.into(), None);
                }
            }
        }
        env
    }

    pub(super) fn grant(&mut self, scope: &accounts::AccountScope, name: &str) -> Option<String> {
        let token = resolve_token(scope, name)?;
        // Scoped values may never replace e.g. PATH or another host variable
        // nominated by a manifest. Give them a process-local reference.
        let key = if scope.account_id == accounts::DEFAULT_ACCOUNT_ID {
            name.to_owned()
        } else {
            format!("CUEMESH_MCP_CREDENTIAL_{}", hex::encode_upper(name))
        };
        self.0.insert(key.clone(), Some(token));
        Some(key)
    }

    pub(super) fn bearer(&self, name: &str) -> Option<&str> {
        self.0.get(name)?.as_deref()
    }

    pub(crate) fn launch<'a>(&'a self, entry: &'a Entrypoint) -> Launch<'a> {
        Launch {
            entry,
            env: Some(self),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Launch<'a> {
    pub(crate) entry: &'a Entrypoint,
    env: Option<&'a Environment>,
}

impl<'a> From<&'a Entrypoint> for Launch<'a> {
    fn from(entry: &'a Entrypoint) -> Self {
        Self { entry, env: None }
    }
}

impl Launch<'_> {
    pub(crate) fn with_entry<'a>(&'a self, entry: &'a Entrypoint) -> Launch<'a> {
        Launch {
            entry,
            env: self.env,
        }
    }

    pub(crate) fn apply(&self, process: &mut tokio::process::Command) {
        if let Some(env) = self.env {
            for (key, value) in &env.0 {
                match value {
                    Some(token) => process.env(key, token),
                    None => process.env_remove(key),
                };
            }
        }
    }

    /// Warm Codex processes must not keep using a credential after rotation.
    /// Only the in-memory reuse key depends on the credential value.
    pub(crate) fn reuse_key(&self, contract: String) -> String {
        let Some(env) = self.env.filter(|e| !e.0.is_empty()) else {
            return contract;
        };
        let mut hash = Sha256::new();
        hash.update(contract);
        for (key, value) in &env.0 {
            hash.update(key);
            hash.update([0]);
            hash.update(value.as_deref().unwrap_or_default());
            hash.update([0]);
        }
        hex::encode(hash.finalize())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_credentials_are_ephemeral_and_invalidate_warm_processes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: reader
      transport: streamable-http
      endpoint: http://127.0.0.1:10001/mcp
      token_env: FIXTURE_PRIVATE
agents:
  - id: test
    type: generic
    mcpServers:
      items: [{ref: reader}]
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let scope = accounts::AccountScope::new_root(
            Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap()),
            Uuid::new_v4(),
            "guest",
        );
        scope.set_inherits_host_secrets(false);
        let entry = Entrypoint::default();
        let resolve = |enabled| {
            Projection::resolve(
                &scope,
                &directory,
                directory.agent("test").unwrap(),
                &BTreeMap::from([("reader".into(), enabled)]),
            )
            .unwrap()
        };

        let first = Uuid::new_v4().simple().to_string();
        scope
            .account_secrets
            .write()
            .unwrap()
            .insert("FIXTURE_PRIVATE".into(), first.clone());
        let projection = resolve(true);
        let claude = projection.claude_config().unwrap();
        let codex = projection.codex_config_args().unwrap().join(" ");
        assert!(!claude.contains(&first) && !codex.contains(&first));
        let key = format!(
            "CUEMESH_MCP_CREDENTIAL_{}",
            hex::encode_upper("FIXTURE_PRIVATE")
        );
        assert!(claude.contains(&key) && codex.contains(&key));
        let headers = projection.acp_http_servers().unwrap();
        assert!(headers[0]["headers"][0]["value"] == format!("Bearer {first}"));
        let mut cmd = tokio::process::Command::new("unused");
        let launch = projection.env.launch(&entry);
        launch.apply(&mut cmd);
        let env: BTreeMap<_, _> = cmd.as_std().get_envs().collect();
        assert!(env[std::ffi::OsStr::new("FIXTURE_PRIVATE")].is_none());
        assert!(env[std::ffi::OsStr::new(&key)] == Some(std::ffi::OsStr::new(&first)));

        let before = launch.reuse_key("contract".into());
        scope
            .account_secrets
            .write()
            .unwrap()
            .insert("FIXTURE_PRIVATE".into(), Uuid::new_v4().to_string());
        assert_ne!(
            before,
            resolve(true)
                .env
                .launch(&entry)
                .reuse_key("contract".into())
        );
        let disabled = resolve(false);
        assert!(disabled.acp_http_servers().unwrap().is_empty());
        assert!(disabled.codex_config_args().unwrap().is_empty());
        assert!(disabled.env.bearer(&key).is_none());
    }
}
