//! Verify an ordinary OIDC JWT or a short-lived gateway assertion with
//! exactly the keys and audience pinned for the configured issuer.
use super::{jwks, policy::Policy};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::Utc;
use cuemesh_core::platform::{AuthError, AuthMethod, Principal};
use jsonwebtoken::{decode, decode_header, Validation};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

const GATEWAY_MAX_SECONDS: i64 = 300;

#[derive(Deserialize)]
struct Hint {
    iss: String,
}

// Missing optional times are allowed for OIDC. A present time must be an
// integer, never null or a string that a permissive decoder could ignore.
fn timestamp<'de, D: Deserializer<'de>>(de: D) -> Result<Option<i64>, D::Error> {
    i64::deserialize(de).map(Some)
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    sub: String,
    aud: Value,
    exp: i64,
    #[serde(default, deserialize_with = "timestamp")]
    iat: Option<i64>,
    #[serde(default, deserialize_with = "timestamp")]
    nbf: Option<i64>,
    #[serde(flatten)]
    attributes: Value,
}

impl Claims {
    fn valid_at(&self, now: i64, kind: &AuthMethod) -> bool {
        self.exp > now
            && self.nbf.is_none_or(|start| start <= now)
            && self.iat.is_none_or(|issued| (0..=now).contains(&issued))
            && (self.aud.is_string()
                || self
                    .aud
                    .as_array()
                    .is_some_and(|a| a.iter().all(Value::is_string)))
            && (*kind != AuthMethod::ExternalGateway
                || self
                    .iat
                    .is_some_and(|issued| self.exp - issued <= GATEWAY_MAX_SECONDS))
    }
}

pub(super) async fn verify(
    policy: &Policy,
    client: &reqwest::Client,
    token: &str,
) -> Result<(Principal, Option<i64>), AuthError> {
    let header = decode_header(token).map_err(|_| AuthError::Unauthorized)?;
    let kid = header
        .kid
        .as_deref()
        .filter(|id| jwks::valid_kid(id))
        .ok_or(AuthError::Unauthorized)?;
    if header.crit.is_some() {
        return Err(AuthError::Unauthorized);
    }
    // This untrusted hint can only index the operator's static issuer list.
    // No subject, roles, key location or account is accepted at this stage.
    let payload = token.split('.').nth(1).ok_or(AuthError::Unauthorized)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| AuthError::Unauthorized)?;
    let hint: Hint = serde_json::from_slice(&bytes).map_err(|_| AuthError::Unauthorized)?;
    let issuer = policy.issuer(&hint.iss).ok_or(AuthError::Unauthorized)?;
    let provider = &issuer.provider;
    if !provider.algorithms.contains(&header.alg) {
        return Err(AuthError::Unauthorized);
    }

    let key = issuer.cache.key(client, provider, kid, header.alg).await?;
    let mut validation = Validation::new(header.alg);
    validation.set_issuer(&[&provider.issuer]);
    validation.set_audience(&[&provider.audience]);
    validation.set_required_spec_claims(&["iss", "sub", "aud", "exp"]);
    validation.validate_nbf = true;
    validation.leeway = 0;
    let claims = decode::<Claims>(token, &key, &validation)
        .map_err(|_| AuthError::Unauthorized)?
        .claims;
    if claims.iss != provider.issuer || !claims.valid_at(Utc::now().timestamp(), &provider.kind) {
        return Err(AuthError::Unauthorized);
    }
    let principal = issuer
        .principal(&claims.sub, &claims.attributes)
        .ok_or(AuthError::Unauthorized)?;
    Ok((principal, claims.iat))
}
