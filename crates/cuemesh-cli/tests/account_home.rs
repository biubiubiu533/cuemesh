//! Exercise registry discovery through the real CLI, including a restart
//! without CUEMESH_ACCOUNTS_DIR. All profile fallbacks point at a test home.
use serde_json::{json, Value};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Service(Child, String);

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

const OWNER: &str = "local-account-test-owner";

impl Service {
    async fn start(root: &Path, profile: &Path, override_dir: Option<&Path>) -> Self {
        let manifest = root.join("manifests");
        std::fs::create_dir_all(&manifest).unwrap();
        std::fs::write(manifest.join("cuemesh.json"), r#"{"apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"accounts"},"agents":[{"id":"test","type":"generic"}]}"#).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cuemesh"));
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("CUEMESH_") {
                cmd.env_remove(key);
            }
        }
        for var in ["HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA"] {
            cmd.env(var, profile);
        }
        if let Some(dir) = override_dir {
            cmd.env("CUEMESH_ACCOUNTS_DIR", dir);
        }
        #[cfg(windows)]
        std::os::windows::process::CommandExt::creation_flags(&mut cmd, 0x0800_0000);
        let child = cmd
            .args(["serve", "--mode", "remote", "--bind", "127.0.0.1:0"])
            .env("CUEMESH_HOME", root)
            .env("CUEMESH_PERSONAL_DIR", root.join("personal"))
            .env("CUEMESH_ARTIFACTS_DIR", root.join("artifacts"))
            .env("CUEMESH_AUTO_UPGRADE", "off")
            .env("CUEMESH_TOKEN", OWNER)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut service = Self(child, String::new());
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            assert!(service.0.try_wait().unwrap().is_none(), "service exited");
            if let Some(record) = std::fs::read(root.join("run/cuemesh.endpoint.json"))
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            {
                if record["pid"] == service.0.id() {
                    let addr: std::net::SocketAddr =
                        record["bind"].as_str().unwrap().parse().unwrap();
                    assert!(addr.ip().is_loopback());
                    service.1 = format!("http://{addr}/api/v1/accounts");
                    return service;
                }
            }
            assert!(
                Instant::now() < deadline,
                "service did not publish its endpoint"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn provision(&self) -> String {
        let resp = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(&self.1)
            .bearer_auth(OWNER)
            .json(&json!({"id":"fixture"}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 201);
        resp.json::<Value>().await.unwrap()["token"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn check(&self, token: &str, expected: u16) {
        let resp = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("{}/me", self.1))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), expected);
    }

    async fn rotate(&self) -> reqwest::Response {
        reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/fixture/rotate-token", self.1))
            .bearer_auth(OWNER)
            .send()
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn stale_service_cannot_overwrite_another_services_rotation() {
    let tmp = tempfile::tempdir().unwrap();
    let shared = tmp.path().join("shared-accounts");
    let profile = tmp.path().join("profile");
    let active = Service::start(&tmp.path().join("active"), &profile, Some(&shared)).await;
    let original = active.provision().await;
    let stale = Service::start(&tmp.path().join("stale"), &profile, Some(&shared)).await;
    stale.check(&original, 200).await;
    let result = active.rotate().await;
    assert_eq!(result.status(), 200);
    let current = result.json::<Value>().await.unwrap();
    assert_eq!(stale.rotate().await.status(), 409);
    drop(active);
    drop(stale);
    let restarted = Service::start(&tmp.path().join("check"), &profile, Some(&shared)).await;
    restarted.check(&original, 401).await;
    restarted
        .check(current["token"].as_str().unwrap(), 200)
        .await;
}

#[tokio::test]
async fn restart_keeps_accounts_private_to_the_selected_home_and_respects_override() {
    let tmp = tempfile::tempdir().unwrap();
    let profile = tmp.path().join("profile");
    let legacy = profile.join(".cuemesh/accounts");
    std::fs::create_dir_all(&legacy).unwrap();
    let sentinel = legacy.join("accounts.json");
    std::fs::write(&sentinel, b"[]").unwrap();
    let first = tmp.path().join("one");
    let second = tmp.path().join("two");
    let explicit = tmp.path().join("explicit");
    let token = Service::start(&first, &profile, None)
        .await
        .provision()
        .await;
    assert!(first.join("accounts/accounts.json").is_file());
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"[]");
    let restarted = Service::start(&first, &profile, None).await;
    restarted.check(&token, 200).await;
    let other = Service::start(&second, &profile, None).await;
    other.check(&token, 401).await;
    let second_token = other.provision().await;
    restarted.check(&second_token, 401).await;
    drop(other);
    let custom = Service::start(&second, &profile, Some(&explicit)).await;
    custom.check(&second_token, 401).await;
    let custom_token = custom.provision().await;
    assert!(explicit.join("accounts.json").is_file());
    drop(custom);
    Service::start(&second, &profile, Some(&explicit))
        .await
        .check(&custom_token, 200)
        .await;
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"[]");
}
