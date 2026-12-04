//! OCI distribution client for one repository, plus the Hugging Face registry's Xet endpoints (`_hf/*`).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use bytes::Bytes;
use reqwest::{Method, RequestBuilder, Response, StatusCode, header};
use serde::{Deserialize, Serialize};

use crate::auth::{HF_REGISTRY, Login, Tokens};
use crate::oci::{MANIFEST_ACCEPT, sha256};
use crate::reference::ImageRef;

const USER_AGENT: &str = concat!("hf-container/", env!("CARGO_PKG_VERSION"));
/// The largest manifest read, as containerd's.
pub const MAX_MANIFEST: u64 = 4 << 20;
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
    /// The OCI error code, e.g. `DENIED` or `MANIFEST_UNKNOWN`.
    pub code: String,
    pub message: String,
    pub references: Option<References>,
}

impl Refused {
    /// From an OCI error body; `references` from the Hugging Face registry's `detail`.
    fn parse(body: &str) -> Option<Self> {
        let v: serde_json::Value = serde_json::from_str(body).ok()?;
        let e = v["errors"].get(0)?;
        let code = printable(e["code"].as_str().unwrap_or_default());
        let message = printable(e["message"].as_str().unwrap_or_default().trim());
        let references = serde_json::from_value::<References>(e["detail"].clone())
            .ok()
            .filter(|r| !r.tags.is_empty() || !r.indexes.is_empty())
            .map(References::printable);
        Some(Self { code, message, references })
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

/// Blob bodies travel over HTTP/1.1, a connection each. On one HTTP/2 connection, bodies left
/// unread while their upload waits take up the connection's whole window, and a body still being
/// read gets nothing, until a copy's stall check gives it up.
pub struct Registry {
    /// No redirects: blob `GET`s are inspected before following.
    api: reqwest::Client,
    /// [`Registry::api`] for a blob `GET`, whose body may come with the answer: HTTP/1.1 only.
    blobs: reqwest::Client,
    /// Follows redirects to signed URLs (drops credentials across hosts): HTTP/1.1 only.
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
        let tokens = Tokens::new(api.clone(), r.base_url(), hf_token, r.gets_token());
        Self::with(r, api, tokens, push)
    }

    /// A registry `copy` reads: with the HF token where it goes (cr.hf.co, `HF_CONTAINER_TOKEN_REGISTRIES`),
    /// else with `login`, what `docker login` saved for it.
    pub fn source(r: &ImageRef, hf_token: Option<String>, login: Option<Login>) -> anyhow::Result<Arc<Self>> {
        let api = Self::api_client()?;
        let tokens = match r.base_url() == HF_REGISTRY || r.gets_token() {
            true => Tokens::new(api.clone(), r.base_url(), hf_token, r.gets_token()),
            false => Tokens::docker(api.clone(), r.base_url(), login, r.docker_login()),
        };
        Self::with(r, api, tokens, false)
    }

    fn with(r: &ImageRef, api: reqwest::Client, tokens: Tokens, push: bool) -> anyhow::Result<Arc<Self>> {
        let blobs = Self::api_builder().http1_only().build()?;
        let download = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(15))
            .http1_only()
            .build()?;
        let base = r.base_url();
        let actions = if push { "pull,push" } else { "pull" };
        Ok(Arc::new(Self {
            tokens,
            api,
            blobs,
            download,
            scope: format!("repository:{}:{actions}", r.repo),
            cas_tokens: Default::default(),
            repo: r.repo.clone(),
            name: format!("{}/{}", r.registry, r.repo),
            write: push,
            base,
        }))
    }

    /// `resp` when it succeeded; a 401 that a fresh token didn't fix is [`Self::denied`], and so is a
    /// 403 from a registry `copy` reads with Docker's login.
    async fn checked(&self, resp: Response, what: &str) -> anyhow::Result<Response> {
        let forbidden = resp.status() == StatusCode::FORBIDDEN && self.tokens.docker_login().is_some();
        if resp.status() == StatusCode::UNAUTHORIZED || forbidden {
            return Err(self.denied(&resp.text().await.unwrap_or_default()));
        }
        check(resp, what).await
    }

    /// A refused request, explained: on cr.hf.co, what the Hugging Face token lacks; elsewhere, the
    /// registry's message, and for a registry `copy` reads, how to log in with Docker.
    fn denied(&self, body: &str) -> anyhow::Error {
        let name = &self.name;
        if self.base != HF_REGISTRY {
            let message = oci_error(body).map(|(_, m)| m).filter(|m| !m.is_empty());
            let message = message.as_deref().unwrap_or("access denied");
            let verb = if self.write { "write to" } else { "read" };
            return match self.tokens.docker_login() {
                None => anyhow!("cannot {verb} {name}: {message}"),
                Some((command, None)) => {
                    anyhow!("cannot {verb} {name}: {message}; if it is private, log in with `{command}`")
                }
                Some((command, Some(login))) => anyhow!(
                    "cannot {verb} {name} as {} (Docker's login, from `{command}`): {message}",
                    login.username()
                ),
            };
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
        Self::api_builder().build()
    }

    fn api_builder() -> reqwest::ClientBuilder {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(15))
    }

    fn url(&self, suffix: &str) -> String {
        format!("{}/v2/{}{suffix}", self.base, self.repo)
    }

    /// Sends with the repo token; a 401 refreshes the token once.
    async fn send(&self, build: impl Fn(&reqwest::Client) -> RequestBuilder) -> anyhow::Result<Response> {
        self.send_on(&self.api, build).await
    }

    /// [`Registry::send`] on `client`.
    async fn send_on(
        &self,
        client: &reqwest::Client,
        build: impl Fn(&reqwest::Client) -> RequestBuilder,
    ) -> anyhow::Result<Response> {
        for attempt in 0..2 {
            let mut req = build(client);
            if let Some(auth) = self.tokens.authorization(&self.scope).await? {
                req = req.header(header::AUTHORIZATION, auth);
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

    /// A manifest, at most [`MAX_MANIFEST`] bytes. A redirect (registry.k8s.io's to its storage) is
    /// followed once, to the same scheme and without credentials.
    pub async fn manifest(&self, reference: &str) -> anyhow::Result<Option<Manifest>> {
        self.fetch_manifest(reference, ATTEMPTS).await
    }

    /// [`Registry::manifest`] in one attempt: for a check that has a fallback (`run`'s staleness).
    pub async fn manifest_once(&self, reference: &str) -> anyhow::Result<Option<Manifest>> {
        self.fetch_manifest(reference, 1).await
    }

    async fn fetch_manifest(&self, reference: &str, attempts: u32) -> anyhow::Result<Option<Manifest>> {
        let url = self.url(&format!("/manifests/{reference}"));
        let get = || self.send(|c| c.get(&url).header(header::ACCEPT, MANIFEST_ACCEPT));
        let mut resp = retried("manifest fetch", attempts, get).await?;
        if resp.status().is_redirection() {
            let to = redirect(&url, &resp).context("manifest fetch: a redirect without a Location")?;
            if to.scheme() != reqwest::Url::parse(&url)?.scheme() {
                bail!("manifest fetch: redirected from {} to {}", reqwest::Url::parse(&url)?.scheme(), to.scheme());
            }
            let hop = || async { Ok(self.api.get(to.clone()).header(header::ACCEPT, MANIFEST_ACCEPT).send().await?) };
            resp = retried("manifest fetch", attempts, hop).await?;
        }
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let mut resp = self.checked(resp, "manifest fetch").await?;
        let media_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .to_string();
        if resp.content_length().is_some_and(|n| n > MAX_MANIFEST) {
            bail!("manifest {reference} is over {MAX_MANIFEST} bytes");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if (bytes.len() + chunk.len()) as u64 > MAX_MANIFEST {
                bail!("manifest {reference} is over {MAX_MANIFEST} bytes");
            }
            bytes.extend_from_slice(&chunk);
        }
        let bytes = Bytes::from(bytes);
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
        let resp = retried("blob download", ATTEMPTS, || self.send_on(&self.blobs, |c| c.get(&url))).await?;
        if !resp.status().is_redirection() {
            return self.checked(resp, "blob download").await;
        }
        let to = redirect(&url, &resp)?;
        let signed = || async { Ok(self.download.get(to.clone()).send().await?) };
        check(retried("blob download", ATTEMPTS, signed).await?, "blob download").await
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
            match oci_error(&body) {
                Some((code, message)) if code == "NAME_UNKNOWN" => return Err(self.missing(message)),
                Some((code, message)) if code == "NAME_INVALID" => bail!("{}: {message}", self.name),
                _ => bail!("this registry does not support Xet transfers"),
            }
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

/// Attempts at a `GET` that fails to connect, or that the registry answers 429 or 5xx.
const ATTEMPTS: u32 = 4;
/// The first wait between attempts, doubled each time, unless the registry sends `Retry-After`.
const BACKOFF: Duration = Duration::from_millis(250);
/// The longest `Retry-After` waited for: a registry asking for more gets its answer reported.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);

/// `get`'s response, sent again with backoff while it fails to connect or gets a 429 or a 5xx: a
/// copy reads 1 + N manifests and every blob from a registry that may rate-limit it. For `GET`s:
/// a body already streaming is not retried.
async fn retried<F, Fut>(what: &str, attempts: u32, get: F) -> anyhow::Result<Response>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Response>>,
{
    let mut backoff = BACKOFF;
    for attempt in 1..=attempts {
        let result = get().await;
        let wait = match &result {
            Ok(r) if r.status() == StatusCode::TOO_MANY_REQUESTS || r.status().is_server_error() => {
                match retry_after(r) {
                    Some(d) if d > MAX_RETRY_AFTER => None,
                    asked => Some(asked.unwrap_or(backoff)),
                }
            }
            Err(e) if transient(e) => Some(backoff),
            _ => None,
        };
        match wait {
            Some(wait) if attempt < attempts => {
                let why = match &result {
                    Ok(r) => r.status().to_string(),
                    Err(e) => without_url(e),
                };
                tracing::warn!("{what}: {why}; retrying in {wait:?}");
                tokio::time::sleep(wait).await;
                backoff *= 2;
            }
            _ => return result,
        }
    }
    unreachable!()
}

/// A transient error, described without its URL: a blob's can be signed.
fn without_url(e: &anyhow::Error) -> String {
    let Some(r) = e.chain().find_map(|c| c.downcast_ref::<reqwest::Error>()) else { return format!("{e:#}") };
    let kind = match () {
        _ if r.is_connect() => "connection failed",
        _ if r.is_timeout() => "timed out",
        _ => "request failed",
    };
    match std::error::Error::source(r) {
        Some(cause) => format!("{kind}: {cause}"),
        None => kind.to_string(),
    }
}

/// A `Retry-After` in seconds (the HTTP-date form is not used by registries).
fn retry_after(resp: &Response) -> Option<Duration> {
    let secs = resp.headers().get(header::RETRY_AFTER)?.to_str().ok()?.trim().parse().ok()?;
    Some(Duration::from_secs(secs))
}

/// A request that failed to connect, timed out, or broke while being sent.
fn transient(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<reqwest::Error>())
        .any(|r| r.is_connect() || r.is_timeout() || r.is_request())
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

    #[tokio::test]
    async fn an_invalid_name_says_why() {
        let body = r#"{"errors":[{"code":"NAME_INVALID","message":"repository name \"Acme/app\" is invalid"}]}"#;
        let registry = registry(StatusCode::BAD_REQUEST, body).await;
        let err = registry.xet_token(true).await.unwrap_err().to_string();
        assert_eq!(err, format!("{}: repository name \"Acme/app\" is invalid", registry.name));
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
        assert_eq!(refused.code, "DENIED");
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
        assert_eq!(refused.code, "MANIFEST_UNKNOWN");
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

    /// A client of `app`, served on loopback as a registry that asks for a token (`secret`, from its
    /// own `/token`) on every `/v2/<repo>` route.
    async fn serve_with_token(app: Router) -> Arc<Registry> {
        use axum::http::HeaderMap;
        use axum::middleware::{self, Next};
        use axum::response::IntoResponse;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let challenge = format!(r#"Bearer realm="http://{addr}/token",service="registry""#);
        let guard = move |headers: HeaderMap, req: axum::extract::Request, next: Next| {
            let challenge = challenge.clone();
            async move {
                let path = req.uri().path().to_string();
                let authorized = headers.get(header::AUTHORIZATION).is_some_and(|v| v == "Bearer secret");
                if path.starts_with("/v2/") && !authorized {
                    return (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, challenge)]).into_response();
                }
                next.run(req).await
            }
        };
        let app = app.layer(middleware::from_fn(guard)).route("/token", get(|| async { r#"{"token":"secret"}"# }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Registry::new(&ImageRef::parse(&format!("{addr}/acme/app")).unwrap(), None, true).unwrap()
    }

    #[tokio::test]
    async fn a_manifest_redirect_is_followed_once_without_credentials() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        let to = |location: &'static str| {
            get(move || async move { (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, location)]) })
        };
        // The registry's token must not reach the storage it redirects to.
        let storage = get(|headers: HeaderMap| async move {
            let accept = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) == Some(MANIFEST_ACCEPT);
            match accept && !headers.contains_key(header::AUTHORIZATION) {
                true => ([(header::CONTENT_TYPE, "application/vnd.oci.image.index.v1+json")], "{}").into_response(),
                false => StatusCode::BAD_REQUEST.into_response(),
            }
        });
        let registry = serve_with_token(
            Router::new()
                .route("/v2/", get(|| async { StatusCode::OK }))
                .route("/v2/{ns}/{name}/manifests/v1", to("/storage/v1"))
                .route("/v2/{ns}/{name}/manifests/v2", to("/v2/acme/app/manifests/v1"))
                .route("/v2/{ns}/{name}/manifests/v3", to("https://registry.example/v1"))
                .route("/v2/{ns}/{name}/manifests/v4", get(|| async { StatusCode::TEMPORARY_REDIRECT }))
                .route("/storage/v1", storage),
        )
        .await;
        let m = registry.manifest("v1").await.unwrap().unwrap();
        assert_eq!((&m.bytes[..], m.digest), (&b"{}"[..], sha256(b"{}")));
        // One hop, without the token: the second lands on the registry, which wants one.
        let err = registry.manifest("v2").await.err().unwrap().to_string();
        assert!(err.starts_with("cannot write to") && err.ends_with(": access denied"), "a 401: {err}");
        let err = registry.manifest("v3").await.err().unwrap().to_string();
        assert_eq!(err, "manifest fetch: redirected from http to https");
        let err = registry.manifest("v4").await.err().unwrap();
        assert_eq!(format!("{err:#}"), "manifest fetch: a redirect without a Location: redirect");
    }

    /// A loopback registry that, like Docker Hub, gives anyone a token and serves `acme/app:v1` only
    /// to a token got with `octo:p4ss`; the `Authorization` of each request it got.
    async fn private_registry() -> (ImageRef, Arc<std::sync::Mutex<Vec<String>>>) {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let challenge = format!(r#"Bearer realm="http://{addr}/token",service="registry""#);
        let record = seen.clone();
        let app = Router::new()
            .route(
                "/v2/",
                get(move || async move { (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, challenge)]) }),
            )
            .route(
                "/token",
                get(|headers: HeaderMap| async move {
                    let login = headers.get(header::AUTHORIZATION).is_some_and(|v| v == "Basic b2N0bzpwNHNz");
                    format!(r#"{{"token":"{}"}}"#, if login { "octo" } else { "anonymous" })
                }),
            )
            .route(
                "/v2/{ns}/{name}/manifests/{reference}",
                get(|headers: HeaderMap| async move {
                    match headers.get(header::AUTHORIZATION).is_some_and(|v| v == "Bearer octo") {
                        true => {
                            ([(header::CONTENT_TYPE, "application/vnd.oci.image.index.v1+json")], "{}").into_response()
                        }
                        false => (
                            StatusCode::UNAUTHORIZED,
                            r#"{"errors":[{"code":"UNAUTHORIZED","message":"authentication required"}]}"#,
                        )
                            .into_response(),
                    }
                }),
            )
            .layer(axum::middleware::from_fn(move |req: axum::extract::Request, next: axum::middleware::Next| {
                let auth = req.headers().get(header::AUTHORIZATION).map(|v| v.to_str().unwrap().to_string());
                record.lock().unwrap().extend(auth);
                next.run(req)
            }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (ImageRef::parse(&format!("{addr}/acme/app")).unwrap(), seen)
    }

    #[tokio::test]
    async fn a_source_is_read_with_docker_login_and_never_the_hf_token() {
        let (image, seen) = private_registry().await;
        let login = crate::auth::Login::parse(r#"{"username":"octo","password":"p4ss"}"#).unwrap();
        let registry = Registry::source(&image, Some("hf_secret".into()), login).unwrap();
        assert_eq!(&registry.manifest("v1").await.unwrap().unwrap().bytes[..], b"{}");
        assert_eq!(*seen.lock().unwrap(), ["Basic b2N0bzpwNHNz", "Bearer octo"]);

        let registry = Registry::source(&image, Some("hf_secret".into()), None).unwrap();
        let err = registry.manifest("v1").await.err().unwrap().to_string();
        let name = format!("{}/acme/app", image.registry);
        let hint = format!("if it is private, log in with `docker login {}`", image.registry);
        assert_eq!(err, format!("cannot read {name}: authentication required; {hint}"));
        assert!(!seen.lock().unwrap().iter().any(|a| a.starts_with("Basic aGY")), "the HF token was sent");

        let eve = crate::auth::Login::parse(r#"{"username":"eve","password":"x"}"#).unwrap();
        let err = Registry::source(&image, None, eve).unwrap().manifest("v1").await.err().unwrap().to_string();
        let login = format!("Docker's login, from `docker login {}`", image.registry);
        assert_eq!(err, format!("cannot read {name} as eve ({login}): authentication required"));

        let cr = Registry::source(&ImageRef::parse("cr.hf.co/acme/app").unwrap(), None, None).unwrap();
        assert!(cr.tokens.docker_login().is_none());
    }

    #[tokio::test]
    async fn a_manifest_over_the_limit_is_refused() {
        let route = "/v2/{ns}/{name}/manifests/{reference}";
        let big = || async { vec![b' '; MAX_MANIFEST as usize + 1] };
        let err = serve(Router::new().route(route, get(big))).await.manifest("v1").await.err().unwrap().to_string();
        assert_eq!(err, format!("manifest v1 is over {MAX_MANIFEST} bytes"));
        // Chunked, with no Content-Length: refused as it streams.
        let chunked = || async {
            let chunks = (0..=MAX_MANIFEST >> 20).map(|_| Ok::<_, std::io::Error>(vec![b' '; 1 << 20]));
            axum::body::Body::from_stream(futures::stream::iter(chunks))
        };
        let registry = serve(Router::new().route(route, get(chunked))).await;
        let err = registry.manifest("v1").await.err().unwrap().to_string();
        assert_eq!(err, format!("manifest v1 is over {MAX_MANIFEST} bytes"));
    }

    #[tokio::test]
    async fn manifest_and_blob_reads_are_retried_on_429_and_5xx() {
        use axum::response::IntoResponse;
        use std::sync::atomic::{AtomicUsize, Ordering};
        // Answers each of `statuses` in turn, then 200 with `{}`; counts what it was asked.
        let flaky = |statuses: Vec<StatusCode>| {
            let asked = Arc::new(AtomicUsize::new(0));
            let count = asked.clone();
            let route = get(move || {
                let n = count.fetch_add(1, Ordering::Relaxed);
                let status = statuses.get(n).copied();
                async move {
                    match status {
                        Some(s) => (s, [(header::RETRY_AFTER, "0")], "busy").into_response(),
                        None => "{}".into_response(),
                    }
                }
            });
            (route, asked)
        };
        let (manifests, asked_m) = flaky(vec![StatusCode::SERVICE_UNAVAILABLE, StatusCode::TOO_MANY_REQUESTS]);
        let (blobs, asked_b) = flaky(vec![StatusCode::BAD_GATEWAY]);
        let (gone, asked_g) = flaky(vec![StatusCode::NOT_FOUND]);
        let registry = serve(
            Router::new()
                .route("/v2/{ns}/{name}/manifests/v1", manifests)
                .route("/v2/{ns}/{name}/manifests/gone", gone)
                .route("/v2/{ns}/{name}/blobs/{digest}", blobs),
        )
        .await;
        assert_eq!(registry.manifest("v1").await.unwrap().unwrap().bytes, &b"{}"[..]);
        assert_eq!(asked_m.load(Ordering::Relaxed), 3);
        assert_eq!(registry.fetch_blob(&sha256(b"{}")).await.unwrap(), &b"{}"[..]);
        assert_eq!(asked_b.load(Ordering::Relaxed), 2);
        assert!(registry.manifest("gone").await.unwrap().is_none());
        assert_eq!(asked_g.load(Ordering::Relaxed), 1, "a 404 is an answer");
    }

    #[tokio::test]
    async fn a_retried_error_is_logged_without_its_url() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed = listener.local_addr().unwrap();
        drop(listener);
        let err = reqwest::get(format!("http://{closed}/blob?signature=s3cr3t")).await.unwrap_err();
        let err = anyhow::Error::from(err).context("registry request failed");
        assert!(transient(&err));
        assert!(format!("{err:#}").contains("s3cr3t"), "reqwest prints it");
        let logged = without_url(&err);
        assert!(logged.starts_with("connection failed") && !logged.contains("s3cr3t"), "{logged}");
    }

    #[tokio::test]
    async fn a_staleness_check_is_not_retried() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let asked = Arc::new(AtomicUsize::new(0));
        let count = asked.clone();
        let busy = get(move || {
            count.fetch_add(1, Ordering::Relaxed);
            async { StatusCode::SERVICE_UNAVAILABLE }
        });
        let registry = serve(Router::new().route("/v2/{ns}/{name}/manifests/v1", busy)).await;
        assert!(registry.manifest_once("v1").await.is_err());
        assert_eq!(asked.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_long_retry_after_is_not_waited_for() {
        let route = get(|| async { (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "3600")], "slow down") });
        let registry = serve(Router::new().route("/v2/{ns}/{name}/manifests/v1", route)).await;
        let fetched = tokio::time::timeout(Duration::from_secs(5), registry.manifest("v1")).await;
        let err = fetched.expect("answered without waiting").err().unwrap().to_string();
        assert_eq!(err, "manifest fetch: 429 Too Many Requests: slow down");
    }

    #[test]
    fn oci_errors_are_parsed() {
        let body = r#"{"errors":[{"code":"DENIED","message":" no push access "}]}"#;
        assert_eq!(oci_error(body), Some(("DENIED".into(), "no push access".into())));
        assert_eq!(oci_error("not json"), None);
        assert_eq!(oci_error(r#"{"errors":[]}"#), None);
    }
}
