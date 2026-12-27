//! Read-only provider operations plus Flow's script credential exchange.
//! All paths are fixed or made from validated single segments. Upstream error
//! bodies, request URLs, headers and raw JSON never cross the adapter boundary.
use super::profiles::{Access, Provider};
use super::{Failure, Result};
use reqwest::{redirect::Policy, Client, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;
use uuid::Uuid;

const RESPONSE_LIMIT: usize = 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Identity {
    GithubUser {
        id: u64,
        login: String,
    },
    ShotgridScript {
        name: String,
    },
    // Plugin API v1 authenticates the installation, not an individual user.
    // Pin the canonical probe UUID so a reassigned issue key cannot verify it.
    MulticaInstallation {
        workspace_id: String,
        probe_issue_id: Uuid,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Resolution {
    identity: Identity,
    canonical_project_id: String,
}

#[derive(Serialize)]
pub(super) struct Item {
    external_id: String,
    title: String,
    status: String,
}

#[derive(Clone, Copy)]
pub(super) enum Read<'a> {
    Probe,
    List(usize),
    Get(&'a str),
}

fn text(value: &Value, max: usize) -> Result<&str> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= max && !s.chars().any(char::is_control))
        .ok_or(Failure::InvalidResponse)
}

fn id(value: &Value) -> Result<u64> {
    value
        .as_u64()
        .filter(|v| *v > 0)
        .ok_or(Failure::InvalidResponse)
}

fn item(external_id: String, title: &Value, status: &Value) -> Result<Item> {
    Ok(Item {
        external_id,
        title: crate::redact_secrets(text(title, 4096)?)
            .chars()
            .take(256)
            .collect(),
        status: crate::redact_secrets(text(status, 128)?),
    })
}

fn includes_secret(value: &Value, secret: &str) -> bool {
    match value {
        Value::String(s) => s.contains(secret),
        Value::Array(array) => array.iter().any(|v| includes_secret(v, secret)),
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k.contains(secret) || includes_secret(v, secret)),
        _ => false,
    }
}

async fn exchange(request: RequestBuilder, oauth: bool) -> Result<Value> {
    let mut response = request
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| Failure::Unreachable)?;
    match response.status() {
        StatusCode::OK => {}
        StatusCode::BAD_REQUEST if oauth => return Err(Failure::MissingAuthorization),
        StatusCode::UNAUTHORIZED => return Err(Failure::MissingAuthorization),
        StatusCode::FORBIDDEN
            if response
                .headers()
                .get("x-ratelimit-remaining")
                .is_some_and(|remaining| remaining == "0") =>
        {
            return Err(Failure::RateLimited)
        }
        StatusCode::FORBIDDEN => return Err(Failure::InsufficientPermissions),
        // Providers can conceal private resources behind a 404.
        StatusCode::NOT_FOUND => return Err(Failure::ProjectUnavailable),
        StatusCode::TOO_MANY_REQUESTS => return Err(Failure::RateLimited),
        status if status.is_server_error() => return Err(Failure::Unreachable),
        _ => return Err(Failure::InvalidResponse),
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Failure::Unreachable)? {
        if chunk.len() > RESPONSE_LIMIT - bytes.len() {
            return Err(Failure::InvalidResponse);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| Failure::InvalidResponse)
}

struct Session<'a> {
    access: Access<'a>,
    client: Client,
    access_token: Option<String>,
}

impl Session<'_> {
    async fn get(&self, request: RequestBuilder) -> Result<Value> {
        self.access.check().await?;
        let bearer = self
            .access_token
            .as_deref()
            .unwrap_or(&self.access.credential);
        let value = exchange(request.bearer_auth(bearer), false).await?;
        if includes_secret(&value, &self.access.credential)
            || self.access_token.is_some() && includes_secret(&value, bearer)
        {
            return Err(Failure::InvalidResponse);
        }
        Ok(value)
    }

    fn github_repo(&self) -> String {
        let t = &self.access.profile.target;
        format!(
            "{}/repos/{}/{}",
            self.access.profile.origin, t.workspace_id, t.project_id
        )
    }

    async fn github(&self) -> Result<Resolution> {
        let user = self
            .get(
                self.client
                    .get(format!("{}/user", self.access.profile.origin)),
            )
            .await?;
        let login = text(&user["login"], 128)?;
        if !login
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_[]".contains(&c))
        {
            return Err(Failure::InvalidResponse);
        }
        let identity = Identity::GithubUser {
            id: id(&user["id"])?,
            login: login.to_owned(),
        };
        let repo = self.get(self.client.get(self.github_repo())).await?;
        let t = &self.access.profile.target;
        let expected = format!("{}/{}", t.workspace_id, t.project_id);
        if !text(&repo["full_name"], 256)?.eq_ignore_ascii_case(&expected) {
            return Err(Failure::ScopeMismatch);
        }
        if repo["has_issues"] != true
            || repo.pointer("/permissions/pull").and_then(Value::as_bool) == Some(false)
        {
            return Err(Failure::InsufficientPermissions);
        }
        Ok(Resolution {
            identity,
            canonical_project_id: id(&repo["id"])?.to_string(),
        })
    }

    async fn github_items(&self, limit: usize) -> Result<Vec<Item>> {
        let repo = self.github_repo();
        let body = self
            .get(
                self.client
                    .get(format!("{repo}/issues"))
                    .query(&[("per_page", limit)]),
            )
            .await?;
        let rows = body.as_array().ok_or(Failure::InvalidResponse)?;
        let mut items = Vec::new();
        for row in rows {
            if !text(&row["repository_url"], 512)?.eq_ignore_ascii_case(&repo) {
                return Err(Failure::ScopeMismatch);
            }
            // GitHub's issue collection also includes pull requests.
            if row.get("pull_request").is_none() {
                items.push(item(
                    id(&row["number"])?.to_string(),
                    &row["title"],
                    &row["state"],
                )?);
            }
        }
        items.truncate(limit);
        Ok(items)
    }

    async fn shotgrid(&mut self) -> Result<Resolution> {
        self.access.check().await?;
        let name = self
            .access
            .profile
            .script_name
            .as_deref()
            .ok_or(Failure::Configuration)?;
        let origin = &self.access.profile.origin;
        let token = exchange(
            self.client
                .post(format!("{origin}/api/v1/auth/access_token"))
                .form(&[
                    ("grant_type", "client_credentials"),
                    ("client_id", name),
                    ("client_secret", self.access.credential.as_str()),
                ]),
            true,
        )
        .await?;
        let bearer = text(&token["access_token"], 8192)?;
        if !text(&token["token_type"], 32)?.eq_ignore_ascii_case("bearer")
            || !bearer.bytes().all(|b| b.is_ascii_graphic())
            || bearer.len() < 8
            || includes_secret(&token, &self.access.credential)
        {
            return Err(Failure::InvalidResponse);
        }
        self.access_token = Some(bearer.to_owned());
        let project = &self.access.profile.target.project_id;
        let body = self
            .get(
                self.client
                    .get(format!("{origin}/api/v1/entity/projects/{project}"))
                    .query(&[("fields", "name")]),
            )
            .await?;
        let data = &body["data"];
        if data["type"] != "Project" || id(&data["id"])?.to_string() != *project {
            return Err(Failure::ScopeMismatch);
        }
        Ok(Resolution {
            identity: Identity::ShotgridScript {
                name: name.to_owned(),
            },
            canonical_project_id: project.clone(),
        })
    }

    async fn shotgrid_items(&self, limit: usize) -> Result<Vec<Item>> {
        let project = &self.access.profile.target.project_id;
        let request = self
            .client
            .get(format!(
                "{}/api/v1/entity/tasks",
                self.access.profile.origin
            ))
            .query(&[
                ("filter[project.id]", project.as_str()),
                ("fields", "content,sg_status_list,project"),
                ("page[size]", &limit.to_string()),
            ]);
        let body = self.get(request).await?;
        let rows = body["data"].as_array().ok_or(Failure::InvalidResponse)?;
        let mut items = Vec::new();
        for row in rows {
            let related = &row["relationships"]["project"]["data"];
            if row["type"] != "Task"
                || related["type"] != "Project"
                || id(&related["id"])?.to_string() != *project
            {
                return Err(Failure::ScopeMismatch);
            }
            let attrs = &row["attributes"];
            items.push(item(
                format!("Task:{}", id(&row["id"])?),
                &attrs["content"],
                &attrs["sg_status_list"],
            )?);
        }
        items.truncate(limit);
        Ok(items)
    }

    async fn multica_issue(&self, reference: &str) -> Result<(Uuid, Item)> {
        if !crate::multica_feed::issue_ref(reference) {
            return Err(Failure::InvalidInput);
        }
        let request = self.client.get(format!(
            "{}/v1/issues/{reference}",
            self.access.profile.origin
        ));
        let row = self.get(request).await?;
        let issue = Uuid::parse_str(text(&row["id"], 36)?).map_err(|_| Failure::InvalidResponse)?;
        let identifier = text(&row["identifier"], 32)?;
        let t = &self.access.profile.target;
        if issue.is_nil()
            || !crate::multica_feed::issue_ref(identifier)
            || (reference != identifier && reference != issue.to_string())
            || row["workspace_id"] != t.workspace_id
            || row["project_id"] != t.project_id
        {
            return Err(Failure::ScopeMismatch);
        }
        Ok((
            issue,
            item(issue.to_string(), &row["title"], &row["status"])?,
        ))
    }
}

pub(super) async fn inspect(
    access: Access<'_>,
    check: Option<(&Resolution, Read<'_>)>,
) -> Result<(Resolution, Vec<Item>)> {
    let profile = access.profile;
    let read = check.map(|(_, read)| read);
    if matches!(
        (profile.target.provider, read),
        (Provider::Multica, Some(Read::List(_)))
            | (Provider::Github | Provider::Shotgrid, Some(Read::Get(_)))
    ) {
        return Err(Failure::Unsupported);
    }
    let client = Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .user_agent("CueMesh-Collaboration")
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(6))
        .build()
        .map_err(|_| Failure::Unreachable)?;
    let mut session = Session {
        access,
        client,
        access_token: None,
    };
    let operation = async {
        let t = &profile.target;
        let resolved = match t.provider {
            Provider::Github => session.github().await?,
            Provider::Shotgrid => session.shotgrid().await?,
            Provider::Multica => {
                let reference = profile
                    .probe_issue
                    .as_deref()
                    .ok_or(Failure::Configuration)?;
                let (probe_issue_id, _) = session.multica_issue(reference).await?;
                Resolution {
                    identity: Identity::MulticaInstallation {
                        workspace_id: t.workspace_id.clone(),
                        probe_issue_id,
                    },
                    canonical_project_id: t.project_id.clone(),
                }
            }
        };
        if check.is_some_and(|(expected, _)| expected != &resolved) {
            return Err(Failure::IdentityChanged);
        }
        let items = match (t.provider, read) {
            (_, None) | (Provider::Multica, Some(Read::Probe)) => vec![],
            (Provider::Github, Some(Read::Probe)) => session.github_items(1).await?,
            (Provider::Shotgrid, Some(Read::Probe)) => session.shotgrid_items(1).await?,
            (Provider::Github, Some(Read::List(limit))) => session.github_items(limit).await?,
            (Provider::Shotgrid, Some(Read::List(limit))) => session.shotgrid_items(limit).await?,
            (Provider::Multica, Some(Read::Get(reference))) => {
                vec![session.multica_issue(reference).await?.1]
            }
            _ => return Err(Failure::Unsupported),
        };
        // Discard even a successful response if access changed during I/O.
        session.access.check().await?;
        Ok((resolved, items))
    };
    tokio::time::timeout(Duration::from_secs(12), operation)
        .await
        .map_err(|_| Failure::Unreachable)?
}
