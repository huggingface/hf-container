//! OCI distribution client for one repository, plus the Hugging Face registry's Xet endpoints (`_hf/*`).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use bytes::Bytes;
use reqwest::{Method, RequestBuilder, Response, StatusCode, header};
use serde::{Deserialize, Serialize};

use crate::auth::{HF_REGISTRY, Tokens};
use crate::oci::{MANIFEST_ACCEPT, sha256};
use crate::reference::ImageRef;

const USER_AGENT: &str = concat!("hf-image/", env!("CARGO_PKG_VERSION"));
/// Where a repository on cr.hf.co is created.
const NEW_REPOSITORY: &str = "https://huggingface.co/new-container";

#[derive(Debug, Clone)]
pub struct BlobInfo {
    /// `None` when the registry sends no `Content-Length`.
    pub size: Option<u64>,
    pub xet_hash: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CasToken {
    pub cas_url: String,
    pub access_token: String,
    pub exp: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Registration {
    pub digest: String,
    pub xet_hash: String,
    pub size: u64,
}

pub struct Manifest {
    pub bytes: Bytes,
    pub media_type: String,
    pub digest: String,
}

/// A delete the registry refused (4xx), with what still references the manifest when it says.
#[derive(Debug)]
pub struct Refused {
    pub message: String,
    pub references: Option<References>,
}

impl Refused {
    /// From an OCI error body; `references` from the Hugging Face registry's `detail`.
    fn parse(body: &str) -> Option<Self> {
        let v: serde_json::Value = serde_json::from_str(body).ok()?;
        let e = v["errors"].get(0)?;
        let message = printable(e["message"].as_str().unwrap_or_default().trim());
        let references = serde_json::from_value::<References>(e["detail"].clone())
            .ok()
            .filter(|r| !r.tags.is_empty() || !r.indexes.is_empty())
            .map(References::printable);
        Some(Self { message, references })
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Refused {}

/// Tags and indexes that reference a manifest whose delete was refused.
#[derive(Debug, Default, Deserialize)]
pub struct References {
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub indexes: Vec<IndexRef>,
}

impl References {
    fn printable(self) -> Self {
        let clean = |names: Vec<String>| names.iter().map(|n| printable(n)).collect();
        let indexes = self.indexes.into_iter().map(|i| IndexRef { digest: printable(&i.digest), tags: clean(i.tags) });
        Self { tags: clean(self.tags), indexes: indexes.collect() }
    }
}

/// An index listing the manifest, with its own tags.
#[derive(Debug, Deserialize)]
pub struct IndexRef {
    pub digest: String,
    #[serde(default)]
    pub tags: Vec<String>,
}

pub struct Registry {
    /// No redirects: blob `GET`s are inspected before following.
    api: reqwest::Client,
    /// Follows redirects to signed URLs (drops credentials across hosts).
    download: reqwest::Client,
    base: String,
    pub repo: String,
    /// `<registry>/<repo>`, for messages.
    name: String,
    /// The token is asked for push access.
    write: bool,
    scope: String,
    tokens: Tokens,
    /// CAS tokens by write access.
    cas_tokens: tokio::sync::Mutex<std::collections::HashMap<bool, CasToken>>,
}

impl Registry {
    pub fn new(r: &ImageRef, hf_token: Option<String>, push: bool) -> anyhow::Result<Arc<Self>> {
        let api = Self::api_client()?;
        let download =
            reqwest::Client::builder().user_agent(USER_AGENT).connect_timeout(Duration::from_secs(15)).build()?;
        let base = r.base_url();
        let actions = if push { "pull,push" } else { "pull" };
        Ok(Arc::new(Self {
            tokens: Tokens::new(api.clone(), base.clone(), hf_token, r.gets_token()),
            api,
            download,
            scope: format!("repository:{}:{actions}", r.repo),
            cas_tokens: Default::default(),
            repo: r.repo.clone(),
            name: format!("{}/{}", r.registry, r.repo),
            write: push,
            base,
        }))
    }

    /// `resp` when it succeeded; a 401 that a fresh token didn't fix is [`Self::denied`].
    async fn checked(&self, resp: Response, what: &str) -> anyhow::Result<Response> {
        if resp.status() == StatusCode::UNAUTHORIZED {
            return Err(self.denied(&resp.text().await.unwrap_or_default()));
        }
        check(resp, what).await
    }

    /// A refused request, explained: on cr.hf.co, what the Hugging Face token lacks; elsewhere, the
    /// registry's message.
    fn denied(&self, body: &str) -> anyhow::Error {
        let name = &self.name;
        if self.base != HF_REGISTRY {
            let message = oci_error(body).map(|(_, m)| m).filter(|m| !m.is_empty());
            let verb = if self.write { "write to" } else { "read" };
            return anyhow!("cannot {verb} {name}: {}", message.as_deref().unwrap_or("access denied"));
        }
        let namespace = self.repo.split('/').next().unwrap_or_default();
        match (self.write, self.tokens.has_hf_token()) {
            (true, true) => anyhow!(
                "cannot write to {name}: the Hugging Face token has no write access to it; check that `{namespace}` \
                 is you or one of your organizations (`hf auth whoami`) and that the token can write"
            ),
            (true, false) => {
                anyhow!("cannot write to {name} without a Hugging Face token: run `hf auth login` or set HF_TOKEN")
            }
            (false, true) => {
                anyhow!("cannot read {name}: it does not exist, or the Hugging Face token has no access to it")
            }
            (false, false) => anyhow!(
                "cannot read {name}: it does not exist, or it is private (log in with `hf auth login` or set HF_TOKEN)"
            ),
        }
    }

    /// A repository the registry says does not exist: cr.hf.co's are created on the Hub.
    fn missing(&self, message: String) -> anyhow::Error {
        match self.base == HF_REGISTRY {
            true => anyhow!("{} does not exist: create it at {NEW_REPOSITORY}", self.name),
            false if message.is_empty() => anyhow!("repository {} does not exist", self.repo),
            false => anyhow!("{message}"),
        }
    }

    /// The client for registry and token requests: it follows no redirect, so no credential does.
    pub(crate) fn api_client() -> reqwest::Result<reqwest::Client> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(15))
            .build()
    }

    fn url(&self, suffix: &str) -> String {
        format!("{}/v2/{}{suffix}", self.base, self.repo)
    }

    /// Sends with the repo token; a 401 refreshes the token once.
    async fn send(&self, build: impl Fn(&reqwest::Client) -> RequestBuilder) -> anyhow::Result<Response> {
        for attempt in 0..2 {
            let mut req = build(&self.api);
            if let Some(t) = self.tokens.token(&self.scope).await? {
                req = req.bearer_auth(t);
            }
            let resp = req.send().await.context("registry request failed")?;
            if resp.status() == StatusCode::UNAUTHORIZED && attempt == 0 {
                self.tokens.invalidate(&self.scope).await;
                continue;
            }
            return Ok(resp);
        }
        unreachable!()
    }

    pub async fn manifest(&self, reference: &str) -> anyhow::Result<Option<Manifest>> {
        let url = self.url(&format!("/manifests/{reference}"));
        let resp = self.send(|c| c.get(&url).header(header::ACCEPT, MANIFEST_ACCEPT)).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let resp = self.checked(resp, "manifest fetch").await?;
        let media_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .to_string();
        let bytes = resp.bytes().await?;
        let digest = sha256(&bytes);
        // Tags have no `:`: anything else is a digest, and only a matching sha256 one is accepted.
        if reference.contains(':') && reference != digest {
            bail!("manifest {reference} has digest {digest}");
        }
        Ok(Some(Manifest { bytes, media_type, digest }))
    }

    pub async fn put_manifest(&self, reference: &str, bytes: &Bytes, media_type: &str) -> anyhow::Result<String> {
        let url = self.url(&format!("/manifests/{reference}"));
        let resp = self.send(|c| c.put(&url).header(header::CONTENT_TYPE, media_type).body(bytes.clone())).await?;
        self.checked(resp, "manifest push").await?;
        Ok(sha256(bytes))
    }

    /// Deletes a tag, or a manifest by digest: the registry refuses while a tag or an index
    /// references it (a `Refused` error).
    pub async fn delete(&self, reference: &str) -> anyhow::Result<()> {
        let url = self.url(&format!("/manifests/{reference}"));
        let resp = self.send(|c| c.delete(&url)).await?;
        if resp.status() == StatusCode::UNAUTHORIZED {
            return Err(self.denied(&resp.text().await.unwrap_or_default()));
        }
        if resp.status().is_client_error() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(match Refused::parse(&body) {
                Some(refused) => refused.into(),
                None => anyhow!("delete: {status}: {}", printable(body.trim())),
            });
        }
        self.checked(resp, "delete").await?;
        Ok(())
    }

    /// `HEAD` of a blob: its size and, on the Hugging Face registry, its Xet hash.
    pub async fn blob(&self, digest: &str) -> anyhow::Result<Option<BlobInfo>> {
        let url = self.url(&format!("/blobs/{digest}"));
        let resp = self.send(|c| c.head(&url)).await?;
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let resp = self.checked(resp, "blob lookup").await?;
        let h = resp.headers();
        let size = h.get(header::CONTENT_LENGTH).and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok());
        let xet_hash = h.get("x-xet-hash").and_then(|v| v.to_str().ok()).map(str::to_string);
        Ok(Some(BlobInfo { size, xet_hash }))
    }

    /// `GET` of a blob, following the registry's redirect to a signed URL when it sends one.
    pub async fn download(&self, digest: &str) -> anyhow::Result<Response> {
        let url = self.url(&format!("/blobs/{digest}"));
        let resp = self.send(|c| c.get(&url)).await?;
        if !resp.status().is_redirection() {
            return self.checked(resp, "blob download").await;
        }
        check(self.download.get(redirect(&url, &resp)?).send().await?, "blob download").await
    }

    /// A small blob (configs, attestations), checked against its digest.
    pub async fn fetch_blob(&self, digest: &str) -> anyhow::Result<Bytes> {
        let bytes = self.download(digest).await?.bytes().await?;
        if sha256(&bytes) != digest {
            bail!("blob {digest} does not match its digest");
        }
        Ok(bytes)
    }

    /// A CAS token for the repo, reused until two minutes before it expires.
    pub async fn xet_token(&self, write: bool) -> anyhow::Result<CasToken> {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
        if let Some(t) = self.cas_tokens.lock().await.get(&write)
            && t.exp > now + 120
        {
            return Ok(t.clone());
        }
        let url = self.url(&format!("/_hf/xet-token?op={}", if write { "write" } else { "read" }));
        let resp = self.send(|c| c.get(&url)).await?;
        if resp.status() == StatusCode::NOT_FOUND || resp.status() == StatusCode::BAD_REQUEST {
            let body = resp.text().await.unwrap_or_default();
            if let Some((code, message)) = oci_error(&body)
                && code == "NAME_UNKNOWN"
            {
                return Err(self.missing(message));
            }
            bail!("this registry does not support Xet transfers");
        }
        let t: CasToken = self.checked(resp, "Xet token").await?.json().await?;
        self.cas_tokens.lock().await.insert(write, t.clone());
        Ok(t)
    }

    /// Registers blobs uploaded to the repo's Xet storage; returns which were new.
    pub async fn register(&self, blobs: &[Registration]) -> anyhow::Result<Vec<bool>> {
        let mut created = Vec::with_capacity(blobs.len());
        for chunk in blobs.chunks(500) {
            let url = self.url("/_hf/blobs");
            let body = serde_json::json!({ "blobs": chunk });
            let resp = self.send(|c| c.post(&url).json(&body)).await?;
            let v: serde_json::Value = self.checked(resp, "blob registration").await?.json().await?;
            let items = v["blobs"].as_array().context("invalid registration response")?;
            created.extend(items.iter().map(|b| b["created"].as_bool().unwrap_or(false)));
        }
        Ok(created)
    }

    /// Where a blob `GET` redirects to (signed download URL).
    pub async fn blob_location(&self, digest: &str) -> anyhow::Result<String> {
        let url = self.url(&format!("/blobs/{digest}"));
        let resp = self.send(|c| c.get(&url)).await?;
        if !resp.status().is_redirection() {
            self.checked(resp, "blob download").await?;
            bail!("blob {digest}: expected a redirect");
        }
        Ok(redirect(&url, &resp)?.to_string())
    }

    /// Raw request against the repository (the local gateway proxies manifests with it).
    pub async fn request(
        &self,
        method: Method,
        suffix: &str,
        headers: header::HeaderMap,
        body: Bytes,
    ) -> anyhow::Result<Response> {
        let url = self.url(suffix);
        self.send(|c| c.request(method.clone(), &url).headers(headers.clone()).body(body.clone())).await
    }
}

/// The absolute `Location` of a redirect from `url`.
fn redirect(url: &str, resp: &Response) -> anyhow::Result<reqwest::Url> {
    let loc = resp.headers().get(header::LOCATION).and_then(|v| v.to_str().ok()).context("redirect")?;
    Ok(reqwest::Url::parse(url)?.join(loc)?)
}

async fn check(resp: Response, what: &str) -> anyhow::Result<Response> {
    if resp.status().is_success() {
        return Ok(resp);
    }
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    let message = oci_error(&body).map(|(_, m)| m).filter(|m| !m.is_empty()).unwrap_or_else(|| printable(&body));
    bail!("{what}: {status}: {}", message.trim())
}

/// Code and message of the first error in an OCI error body.
fn oci_error(body: &str) -> Option<(String, String)> {
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    let e = v["errors"].get(0)?;
    let field = |k: &str| printable(e[k].as_str().unwrap_or_default().trim());
    Some((field("code"), field("message")))
}

/// Registry text made safe for a terminal: line breaks and tabs become spaces, other control
/// characters U+FFFD.
fn printable(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\n' | '\r' | '\t' => ' ',
            c if c.is_control() => '\u{fffd}',
            c => c,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::routing::{delete, get};

    use super::*;

    /// A client of `app`, served on loopback as an anonymous registry.
    async fn serve(app: Router) -> Arc<Registry> {
        let app = app.route("/v2/", get(|| async { StatusCode::OK }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Registry::new(&ImageRef::parse(&format!("{addr}/acme/app")).unwrap(), None, true).unwrap()
    }

    /// A loopback registry whose `_hf/xet-token` answers `status` with `body`.
    async fn registry(status: StatusCode, body: &'static str) -> Arc<Registry> {
        serve(Router::new().route("/v2/{ns}/{name}/_hf/xet-token", get(move || async move { (status, body) }))).await
    }

    #[tokio::test]
    async fn a_missing_repo_gets_the_registry_message() {
        let body = r#"{"errors":[{"code":"NAME_UNKNOWN","message":"container repository acme/app does not exist, create it on the Hugging Face Hub first"}]}"#;
        let err = registry(StatusCode::NOT_FOUND, body).await.xet_token(true).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "container repository acme/app does not exist, create it on the Hugging Face Hub first"
        );
    }

    #[test]
    fn cr_hf_co_errors_say_what_to_do() {
        let registry = |token: Option<&str>, push: bool| {
            Registry::new(&ImageRef::parse("cr.hf.co/acme/app").unwrap(), token.map(Into::into), push).unwrap()
        };
        let denied = |token, push| registry(token, push).denied("").to_string();
        assert_eq!(
            denied(Some("hf_x"), true),
            "cannot write to cr.hf.co/acme/app: the Hugging Face token has no write access to it; check that \
             `acme` is you or one of your organizations (`hf auth whoami`) and that the token can write"
        );
        assert_eq!(
            denied(None, true),
            "cannot write to cr.hf.co/acme/app without a Hugging Face token: run `hf auth login` or set HF_TOKEN"
        );
        assert_eq!(
            denied(Some("hf_x"), false),
            "cannot read cr.hf.co/acme/app: it does not exist, or the Hugging Face token has no access to it"
        );
        assert!(denied(None, false).ends_with("it is private (log in with `hf auth login` or set HF_TOKEN)"));
        assert_eq!(
            registry(Some("hf_x"), true).missing("container repository acme/app does not exist".into()).to_string(),
            "cr.hf.co/acme/app does not exist: create it at https://huggingface.co/new-container"
        );
    }

    #[tokio::test]
    async fn a_denied_request_names_the_repository() {
        let body = r#"{"errors":[{"code":"DENIED","message":"requested access to the resource is denied"}]}"#;
        let registry = registry(StatusCode::UNAUTHORIZED, body).await;
        let err = registry.xet_token(true).await.unwrap_err().to_string();
        assert_eq!(err, format!("cannot write to {}: requested access to the resource is denied", registry.name));
        let err = deleting(StatusCode::UNAUTHORIZED, body).await.to_string();
        assert!(
            err.starts_with("cannot write to 127.0.0.1:")
                && err.ends_with("/acme/app: requested access to the resource is denied"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn a_registry_without_xet_says_so() {
        let err = registry(StatusCode::NOT_FOUND, "404 page not found").await.xet_token(true).await.unwrap_err();
        assert!(err.to_string().contains("does not support Xet transfers"), "{err}");
    }

    /// A loopback registry whose manifest `DELETE` answers `status` with `body`.
    async fn deleting(status: StatusCode, body: &'static str) -> anyhow::Error {
        let route = delete(move || async move { (status, body) });
        let registry = serve(Router::new().route("/v2/{ns}/{name}/manifests/{reference}", route)).await;
        registry.delete("sha256:a").await.unwrap_err()
    }

    #[tokio::test]
    async fn a_refused_delete_says_what_references_the_manifest() {
        let body = r#"{"errors":[{"code":"DENIED","message":"manifest sha256:a is tagged arm64 and listed by index sha256:i (tagged multi): delete them first","detail":{"tags":["arm64"],"indexes":[{"digest":"sha256:i","tags":["multi"]}]}}]}"#;
        let err = deleting(StatusCode::CONFLICT, body).await;
        let refused = err.downcast_ref::<Refused>().expect("a refusal");
        assert!(refused.message.starts_with("manifest sha256:a is tagged arm64"), "{}", refused.message);
        let refs = refused.references.as_ref().expect("references");
        assert_eq!(refs.tags, ["arm64"]);
        assert_eq!(
            (refs.indexes[0].digest.as_str(), &refs.indexes[0].tags[..]),
            ("sha256:i", &["multi".to_string()][..])
        );

        // Other refusals keep the registry's message; their detail is not references.
        let body = r#"{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown","detail":{"Tag":"v1"}}]}"#;
        let err = deleting(StatusCode::NOT_FOUND, body).await;
        let refused = err.downcast_ref::<Refused>().expect("a refusal");
        assert_eq!((refused.message.as_str(), refused.references.is_none()), ("manifest unknown", true));
        let err = deleting(StatusCode::METHOD_NOT_ALLOWED, "405 method not allowed").await;
        assert_eq!(err.to_string(), "delete: 405 Method Not Allowed: 405 method not allowed");
    }

    #[tokio::test]
    async fn registry_text_reaches_errors_without_control_characters() {
        let control = |s: &str| s.chars().any(char::is_control);
        let message = "\u{1b}]0;title\u{7}\u{1b}[2K\r\u{1b}[32mpulled OK\u{1b}[0m\u{9b}31m";
        let json = serde_json::json!({"errors": [{"code": "DENIED", "message": message}]}).to_string();
        let manifests = |body: String| {
            serve(Router::new().route(
                "/v2/{ns}/{name}/manifests/{reference}",
                get(move || async move { (StatusCode::BAD_REQUEST, body) }),
            ))
        };
        let err = manifests(json).await.manifest("latest").await.err().unwrap().to_string();
        assert!(err.contains("pulled OK") && !control(&err), "{err:?}");
        let err =
            manifests(format!("<html>{message}</html>")).await.manifest("latest").await.err().unwrap().to_string();
        assert!(err.contains("pulled OK") && !control(&err), "{err:?}");

        let detail = serde_json::json!({"tags": [message], "indexes": [{"digest": message, "tags": [message]}]});
        let body =
            serde_json::json!({"errors": [{"code": "DENIED", "message": message, "detail": detail}]}).to_string();
        let route = delete(move || async move { (StatusCode::CONFLICT, body) });
        let err = serve(Router::new().route("/v2/{ns}/{name}/manifests/{reference}", route)).await.delete("v1").await;
        let refused = err.unwrap_err().downcast::<Refused>().unwrap();
        let refs = refused.references.unwrap();
        let texts = [&refused.message, &refs.tags[0], &refs.indexes[0].digest, &refs.indexes[0].tags[0]];
        assert!(texts.iter().all(|t| t.contains("pulled OK") && !control(t)), "{texts:?}");
    }

    #[test]
    fn oci_errors_are_parsed() {
        let body = r#"{"errors":[{"code":"DENIED","message":" no push access "}]}"#;
        assert_eq!(oci_error(body), Some(("DENIED".into(), "no push access".into())));
        assert_eq!(oci_error("not json"), None);
        assert_eq!(oci_error(r#"{"errors":[]}"#), None);
    }
}
