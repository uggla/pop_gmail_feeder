use crate::config::GmailConfig;
use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::Once;
use tokio::time::{sleep, Duration};
use tracing::debug;
use yup_oauth2::authenticator::Authenticator;
use yup_oauth2::client::{DefaultHyperClientBuilder, HyperClientBuilder};
use yup_oauth2::{read_application_secret, InstalledFlowAuthenticator, InstalledFlowReturnMethod};

const DEFAULT_BASE_URL: &str = "https://gmail.googleapis.com/gmail/v1";

#[async_trait::async_trait]
trait TokenProvider: Send + Sync {
    async fn token(&self) -> Result<String>;
}

type OAuthAuthenticator =
    Authenticator<<DefaultHyperClientBuilder as HyperClientBuilder>::Connector>;

struct OAuthTokenProvider {
    auth: Arc<OAuthAuthenticator>,
}

#[async_trait::async_trait]
impl TokenProvider for OAuthTokenProvider {
    async fn token(&self) -> Result<String> {
        let scopes = [
            "https://www.googleapis.com/auth/gmail.modify",
            "https://www.googleapis.com/auth/gmail.insert",
        ];
        let token: yup_oauth2::AccessToken = self.auth.token(&scopes).await?;
        let token = token
            .token()
            .ok_or_else(|| anyhow!("missing access token"))?;
        Ok(token.to_string())
    }
}

struct StaticTokenProvider {
    token: String,
}

#[async_trait::async_trait]
impl TokenProvider for StaticTokenProvider {
    async fn token(&self) -> Result<String> {
        Ok(self.token.clone())
    }
}

#[derive(Clone)]
pub struct GmailClient {
    client: Client,
    base_url: String,
    token_provider: Arc<dyn TokenProvider>,
}

impl GmailClient {
    pub async fn new_from_oauth(config: &GmailConfig) -> Result<Self> {
        install_rustls_ring_provider();
        let secret = read_application_secret(&config.oauth_client_secret_path).await?;
        let auth = InstalledFlowAuthenticator::builder(secret, InstalledFlowReturnMethod::HTTPRedirect)
            .persist_tokens_to_disk(&config.oauth_token_cache_path)
            .build()
            .await?;

        let base_url = config
            .base_url
            .clone()
            .unwrap_or_else(|| DEFAULT_BASE_URL.to_string());

        Ok(Self {
            client: Client::new(),
            base_url,
            token_provider: Arc::new(OAuthTokenProvider {
                auth: Arc::new(auth),
            }),
        })
    }

    pub fn new_with_token(base_url: String, token: String) -> Self {
        install_rustls_ring_provider();
        Self {
            client: Client::new(),
            base_url,
            token_provider: Arc::new(StaticTokenProvider { token }),
        }
    }

    pub async fn ensure_label(&self, label_name: &str) -> Result<String> {
        let labels = self.list_labels().await?;
        if let Some(label) = labels
            .into_iter()
            .find(|label| label.name.as_deref() == Some(label_name))
        {
            return Ok(label.id);
        }

        let created = self.create_label(label_name).await?;
        Ok(created.id)
    }

    pub async fn import_message(&self, raw: &[u8]) -> Result<String> {
        let raw_b64 = URL_SAFE_NO_PAD.encode(raw);
        let req = ImportRequest { raw: raw_b64 };

        let url = format!("{}/users/me/messages/import", self.base_url);
        let resp: ImportResponse = self
            .request_with_retry(|| {
                self.client
                    .post(&url)
                    .json(&req)
                    .query(&[("internalDateSource", "dateHeader")])
            })
            .await?;

        Ok(resp.id)
    }

    pub async fn add_labels(&self, msg_id: &str, label_ids: &[&str]) -> Result<()> {
        let url = format!("{}/users/me/messages/{}/modify", self.base_url, msg_id);
        let req = ModifyRequest {
            add_label_ids: label_ids.iter().map(|label_id| (*label_id).to_string()).collect(),
        };

        let _: serde_json::Value = self
            .request_with_retry(|| self.client.post(&url).json(&req))
            .await?;
        Ok(())
    }

    async fn list_labels(&self) -> Result<Vec<GmailLabel>> {
        let url = format!("{}/users/me/labels", self.base_url);
        let resp: LabelsResponse = self.request_with_retry(|| self.client.get(&url)).await?;
        Ok(resp.labels)
    }

    async fn create_label(&self, label_name: &str) -> Result<GmailLabel> {
        let url = format!("{}/users/me/labels", self.base_url);
        let req = CreateLabelRequest {
            name: label_name.to_string(),
        };
        let resp: GmailLabel = self
            .request_with_retry(|| self.client.post(&url).json(&req))
            .await?;
        Ok(resp)
    }

    async fn request_with_retry<T, F>(&self, build: F) -> Result<T>
    where
        T: for<'de> Deserialize<'de>,
        F: Fn() -> reqwest::RequestBuilder,
    {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let token = self.token_provider.token().await?;
            let resp = build()
                .bearer_auth(&token)
                .send()
                .await
                .context("request failed")?;

            if resp.status() == StatusCode::UNAUTHORIZED && attempt == 1 {
                debug!("token unauthorized, retrying once");
                continue;
            }

            if (resp.status() == StatusCode::TOO_MANY_REQUESTS || resp.status().is_server_error())
                && attempt <= 4
            {
                let backoff = 2u64.pow(attempt - 1);
                sleep(Duration::from_secs(backoff)).await;
                continue;
            }

            if !resp.status().is_success() {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                return Err(anyhow!("gmail api error {}: {}", status, body));
            }

            let parsed = resp.json::<T>().await?;
            return Ok(parsed);
        }
    }
}

fn install_rustls_ring_provider() {
    static INIT: Once = Once::new();

    INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[derive(Debug, Deserialize)]
struct LabelsResponse {
    #[serde(default)]
    labels: Vec<GmailLabel>,
}

#[derive(Debug, Deserialize)]
struct GmailLabel {
    id: String,
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Serialize)]
struct CreateLabelRequest {
    name: String,
}

#[derive(Debug, Serialize)]
struct ImportRequest {
    raw: String,
}

#[derive(Debug, Deserialize)]
struct ImportResponse {
    id: String,
}

#[derive(Debug, Serialize)]
struct ModifyRequest {
    #[serde(rename = "addLabelIds")]
    add_label_ids: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::GmailClient;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn ensure_label_creates_when_missing() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/gmail/v1/users/me/labels"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "labels": []
            })))
            .mount(&server)
            .await;

        Mock::given(method("POST"))
            .and(path("/gmail/v1/users/me/labels"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "label1",
                "name": "Imported/Free"
            })))
            .mount(&server)
            .await;

        let client = GmailClient::new_with_token(format!("{}/gmail/v1", server.uri()), "token".into());
        let label_id = client.ensure_label("Imported/Free").await.unwrap();
        assert_eq!(label_id, "label1");
    }

    #[tokio::test]
    async fn add_labels_sends_all_requested_labels() {
        let server = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/gmail/v1/users/me/messages/msg1/modify"))
            .and(body_json(serde_json::json!({
                "addLabelIds": ["label1", "UNREAD", "INBOX"]
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;

        let client = GmailClient::new_with_token(format!("{}/gmail/v1", server.uri()), "token".into());
        client
            .add_labels("msg1", &["label1", "UNREAD", "INBOX"])
            .await
            .unwrap();
    }
}
