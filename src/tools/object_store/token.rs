//! Google access tokens for the GCS backend.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use gcp_auth::{CustomServiceAccount, TokenProvider};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::auth::Credentials;
use super::config_error;
use super::payload::file_error;
use crate::auth::GcpAuth;
use crate::error::ToolError;
use crate::http_endpoint::{check_endpoint, is_google_api_host};
use crate::redact::Secret;

const SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";
/// Service accounts whose provider (and token) is kept.
const MAX_ACCOUNTS: usize = 64;

/// Token providers of one tool instance.  Service accounts are cached by a
/// hash of the key, never by alias: two tenants can use the same alias.
#[derive(Default)]
pub(super) struct Tokens {
    adc: GcpAuth,
    accounts: Mutex<VecDeque<([u8; 32], Arc<CustomServiceAccount>)>>,
}

impl Tokens {
    /// The bearer token for `credentials`; `None` when anonymous.
    pub(super) async fn bearer(
        &self,
        credentials: &Credentials,
    ) -> Result<Option<Secret>, ToolError> {
        let account = match credentials {
            Credentials::Bearer(token) => return Ok(Some(token.clone())),
            Credentials::GcpAdc => {
                let token = self
                    .adc
                    .get_token(&[SCOPE])
                    .await
                    .map_err(|_| token_error())?;
                return Ok(Some(Secret::new(token)));
            }
            Credentials::ServiceAccountJson(key) => self.account(key.expose())?,
            Credentials::ServiceAccountFile(path) => self.account(&read_key(path).await?)?,
            Credentials::Anonymous | Credentials::Static(_) | Credentials::Env(_) => {
                return Ok(None)
            }
        };
        let token = account.token(&[SCOPE]).await.map_err(|_| token_error())?;
        Ok(Some(Secret::new(token.as_str())))
    }

    fn account(&self, key: &str) -> Result<Arc<CustomServiceAccount>, ToolError> {
        let id: [u8; 32] = Sha256::digest(key.as_bytes()).into();
        let mut accounts = self.accounts.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, account)) = accounts.iter().find(|(known, _)| *known == id) {
            return Ok(account.clone());
        }
        check_key(key)?;
        let account = Arc::new(CustomServiceAccount::from_json(key).map_err(|_| key_error())?);
        if accounts.len() == MAX_ACCOUNTS {
            accounts.pop_front();
        }
        accounts.push_back((id, account.clone()));
        Ok(account)
    }
}

/// Read the key once, so the text that is checked is the text that is used.
async fn read_key(path: &Path) -> Result<String, ToolError> {
    tokio::fs::read_to_string(path)
        .await
        .map_err(|e| file_error("'auth.service_account_file' cannot be read", &e))
}

/// The key may come from a tenant, and a signed assertion is posted to its
/// `token_uri`, so that must be a Google host over https.
fn check_key(key: &str) -> Result<(), ToolError> {
    let key: Value = serde_json::from_str(key).map_err(|_| key_error())?;
    if key.get("type").and_then(Value::as_str) != Some("service_account") {
        return Err(key_error());
    }
    let trusted = key
        .get("token_uri")
        .and_then(Value::as_str)
        .and_then(|uri| check_endpoint(uri).ok())
        .is_some_and(|url| {
            let host = url.host_str().unwrap_or_default();
            url.scheme() == "https"
                && url.port().is_none()
                && (is_google_api_host(host) || host == "accounts.google.com")
        });
    if trusted {
        Ok(())
    } else {
        Err(config_error(
            "the service-account key's 'token_uri' must be an https URL on *.googleapis.com or \
             accounts.google.com",
        ))
    }
}

fn key_error() -> ToolError {
    config_error("the service-account key is not usable (not echoed)")
}

fn token_error() -> ToolError {
    ToolError::Auth("object_store[gcs] could not obtain a Google access token".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_uri_must_be_google_over_https() {
        let check = |uri: &str| {
            check_key(&serde_json::json!({"type": "service_account", "token_uri": uri}).to_string())
        };
        assert!(check("https://oauth2.googleapis.com/token").is_ok());
        assert!(check("https://accounts.google.com/o/oauth2/token").is_ok());
        for bad in [
            "http://oauth2.googleapis.com/token",
            "https://evil.example/token",
            "https://oauth2.googleapis.com.evil.example/token",
            "https://oauth2.googleapis.com@evil.example/token",
            "https://oauth2.googleapis.com:8443/token",
            "",
        ] {
            let e = check(bad).unwrap_err().to_string();
            assert!(!e.contains("evil"), "{e}");
        }
        assert!(check_key(r#"{"type": "authorized_user"}"#).is_err());
        assert!(check_key("S3NTINEL").is_err());
    }

    #[tokio::test]
    async fn anonymous_and_literal_tokens_need_no_lookup() {
        let tokens = Tokens::default();
        assert_eq!(tokens.bearer(&Credentials::Anonymous).await.unwrap(), None);
        let literal = Credentials::Bearer(Secret::new("tenant_b"));
        assert_eq!(
            tokens.bearer(&literal).await.unwrap(),
            Some(Secret::new("tenant_b"))
        );
        let missing = Credentials::ServiceAccountFile("/nonexistent/S3NTINEL.json".into());
        let e = tokens.bearer(&missing).await.unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)));
        assert!(!e.to_string().contains("S3NTINEL"));
    }
}
