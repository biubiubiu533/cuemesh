//! One cache per configured issuer. No URLs or keys come from JWT headers.
use super::{policy::Provider, unavailable};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cuemesh_core::platform::AuthError;
use jsonwebtoken::{jwk::Jwk, Algorithm, DecodingKey};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

const MAX_BYTES: usize = 256 * 1024;
const MAX_KEYS: usize = 128;
const REFRESH_COOLDOWN: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct KeyCache(Mutex<Cache>);

#[derive(Default)]
struct Cache {
    keys: HashMap<String, (Algorithm, DecodingKey)>,
    expires: Option<Instant>,
    retry_after: Option<Instant>,
    last_miss: Option<Instant>,
}

impl KeyCache {
    pub async fn key(
        &self,
        client: &reqwest::Client,
        provider: &Provider,
        kid: &str,
        algorithm: Algorithm,
    ) -> Result<DecodingKey, AuthError> {
        // Serialize fetches for this issuer only. A random kid must not trigger
        // a separate outbound request for every concurrent caller.
        let mut cache = self.0.lock().await;
        let now = Instant::now();
        let fresh = cache.expires.is_some_and(|at| at > now);
        if fresh && cache.keys.contains_key(kid) {
            return cache.lookup(kid, algorithm);
        }
        if cache.retry_after.is_some_and(|at| at > now) {
            return Err(unavailable());
        }
        if fresh
            && cache
                .last_miss
                .is_some_and(|at| now - at < REFRESH_COOLDOWN)
        {
            return Err(AuthError::Unauthorized);
        }
        let Ok(keys) = fetch(client, &provider.jwks_url).await else {
            // Do not serve stale keys after a required refresh failed.
            *cache = Cache {
                retry_after: Some(Instant::now() + REFRESH_COOLDOWN),
                ..Default::default()
            };
            return Err(unavailable());
        };
        let now = Instant::now();
        *cache = Cache {
            last_miss: (fresh || !keys.contains_key(kid)).then_some(now),
            keys,
            expires: Some(now + Duration::from_secs(provider.jwks_ttl_seconds)),
            retry_after: None,
        };
        cache.lookup(kid, algorithm)
    }
}

impl Cache {
    fn lookup(&self, kid: &str, algorithm: Algorithm) -> Result<DecodingKey, AuthError> {
        self.keys
            .get(kid)
            .filter(|(alg, _)| *alg == algorithm)
            .map(|(_, key)| key.clone())
            .ok_or(AuthError::Unauthorized)
    }
}

#[derive(Deserialize)]
struct Document {
    keys: Vec<Value>,
}

async fn fetch(
    client: &reqwest::Client,
    url: &str,
) -> Result<HashMap<String, (Algorithm, DecodingKey)>, ()> {
    let mut response = client.get(url).send().await.map_err(|_| ())?;
    if !response.status().is_success()
        || response
            .content_length()
            .is_some_and(|n| n > MAX_BYTES as u64)
    {
        return Err(());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
        if chunk.len() > MAX_BYTES - bytes.len() {
            return Err(());
        }
        bytes.extend_from_slice(&chunk);
    }
    let document: Document = serde_json::from_slice(&bytes).map_err(|_| ())?;
    if document.keys.len() > MAX_KEYS {
        return Err(());
    }
    let mut keys = HashMap::new();
    for raw in document.keys {
        let Some(kid) = raw["kid"].as_str().filter(|id| valid_kid(id)) else {
            continue;
        };
        let Some(key) = signing_key(&raw) else {
            continue;
        };
        if keys.insert(kid.to_owned(), key).is_some() {
            // Never choose between two signing keys with the same id.
            return Err(());
        }
    }
    if keys.is_empty() {
        return Err(());
    }
    Ok(keys)
}

pub(super) fn valid_kid(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && id.trim() == id && !id.chars().any(char::is_control)
}

fn signing_key(raw: &Value) -> Option<(Algorithm, DecodingKey)> {
    if raw.get("use").is_some_and(|v| v != "sig")
        || raw.get("key_ops").is_some_and(|v| {
            !v.as_array()
                .is_some_and(|ops| ops.iter().any(|op| op == "verify"))
        })
    {
        return None;
    }
    // Some issuers omit alg. Pin the key family and curve independently
    // and reject contradictory metadata, encryption keys and symmetric keys.
    let algorithm = match raw["kty"].as_str()? {
        "RSA" => {
            let n = URL_SAFE_NO_PAD.decode(raw["n"].as_str()?).ok()?;
            if !(256..=1024).contains(&n.len()) || n[0] == 0 || (n.len() == 256 && n[0] < 128) {
                return None;
            }
            Algorithm::RS256
        }
        "EC" if raw["crv"] == "P-256" => Algorithm::ES256,
        _ => return None,
    };
    if raw
        .get("alg")
        .is_some_and(|v| serde_json::from_value::<Algorithm>(v.clone()).ok() != Some(algorithm))
    {
        return None;
    }
    let jwk: Jwk = serde_json::from_value(raw.clone()).ok()?;
    Some((algorithm, DecodingKey::from_jwk(&jwk).ok()?))
}
