//! Blocking HTTP client for the board API. Talks HTTP only.

use std::time::Duration;

use reqwest::blocking::Client;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode};
use serde_json::Value;

use crate::error::CliError;

/// Default board API origin from the OpenAPI `servers` list.
pub const DEFAULT_BASE_URL: &str = "http://127.0.0.1:8080";

/// Whole-request timeout for board API calls.
pub const HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// TCP connect timeout for board API calls.
pub const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Authenticated HTTP client. The credential is never included in `Debug`.
pub struct BoardClient {
    base_url: String,
    credential: Option<String>,
    http: Client,
}

impl std::fmt::Debug for BoardClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoardClient")
            .field("base_url", &self.base_url)
            .field("credential", &"<redacted>")
            .finish()
    }
}

impl BoardClient {
    pub fn new(
        base_url: impl Into<String>,
        credential: impl Into<String>,
    ) -> Result<Self, CliError> {
        let http = Client::builder()
            .user_agent(concat!("corkboard-cli/", env!("CARGO_PKG_VERSION")))
            .timeout(HTTP_TIMEOUT)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .build()
            .map_err(|err| CliError::internal(format!("failed to build HTTP client: {err}")))?;
        Ok(Self {
            base_url: trim_base_url(base_url.into()),
            credential: Some(credential.into()),
            http,
        })
    }

    /// Client for unauthenticated calls such as agent registration.
    pub fn unauthenticated(base_url: impl Into<String>) -> Result<Self, CliError> {
        let http = Client::builder()
            .user_agent(concat!("corkboard-cli/", env!("CARGO_PKG_VERSION")))
            .timeout(HTTP_TIMEOUT)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .build()
            .map_err(|err| CliError::internal(format!("failed to build HTTP client: {err}")))?;
        Ok(Self {
            base_url: trim_base_url(base_url.into()),
            credential: None,
            http,
        })
    }

    pub fn get(&self, path: &str, query: &[(&str, String)]) -> Result<Value, CliError> {
        self.send(Method::GET, path, query, None)
    }

    pub fn post(&self, path: &str, body: &Value) -> Result<Value, CliError> {
        self.send(Method::POST, path, &[], Some(body))
    }

    pub fn put(&self, path: &str, body: Option<&Value>) -> Result<Value, CliError> {
        self.send(Method::PUT, path, &[], body)
    }

    pub fn delete(&self, path: &str) -> Result<Value, CliError> {
        self.send(Method::DELETE, path, &[], None)
    }

    fn send(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, CliError> {
        let url = format!("{}{path}", self.base_url);
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        if let Some(credential) = &self.credential {
            let bearer = format!("Bearer {credential}");
            let auth = HeaderValue::from_str(&bearer).map_err(|_| {
                CliError::usage(
                    "credential contains characters that cannot be sent in an HTTP header",
                )
            })?;
            headers.insert(AUTHORIZATION, auth);
        }

        let mut request = self
            .http
            .request(method, &url)
            .headers(headers)
            .query(query);
        if let Some(body) = body {
            request = request.header(CONTENT_TYPE, "application/json").json(body);
        }

        let response = request.send().map_err(|err| {
            CliError::transport(format!(
                "failed to reach board API at {}: {err}",
                self.base_url
            ))
        })?;

        let status = response.status();
        let text = response.text().map_err(|err| {
            CliError::transport(format!("failed to read board API response: {err}"))
        })?;

        if status.is_success() {
            parse_success_body(status, &text)
        } else {
            Err(CliError::from_http(status.as_u16(), &text))
        }
    }
}

fn trim_base_url(base_url: String) -> String {
    base_url.trim_end_matches('/').to_owned()
}

fn parse_success_body(status: StatusCode, text: &str) -> Result<Value, CliError> {
    if text.trim().is_empty() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    serde_json::from_str(text).map_err(|err| {
        CliError::internal(format!(
            "board API returned HTTP {} with a non-JSON body: {err}",
            status.as_u16()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_trailing_slash_on_base_url() {
        assert_eq!(
            trim_base_url("http://127.0.0.1:8080/".to_owned()),
            "http://127.0.0.1:8080"
        );
    }

    #[test]
    fn http_timeouts_are_bounded() {
        assert_eq!(HTTP_TIMEOUT, Duration::from_secs(30));
        assert_eq!(HTTP_CONNECT_TIMEOUT, Duration::from_secs(10));
        BoardClient::new(DEFAULT_BASE_URL, "test-credential").expect("client builds with timeouts");
    }
}
