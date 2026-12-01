//! Registry authentication: the bearer-token handshake with the HF token the CLI hands over on
//! stdin, or, for a registry `copy` reads, with what `docker login` saved for it.

use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use base64::Engine as _;
use reqwest::header::HeaderValue;
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use tokio::sync::Mutex;

/// The registry that gets the HF token without being listed in `HF_CONTAINER_TOKEN_REGISTRIES`.
pub(crate) const HF_REGISTRY: &str = "https://cr.hf.co";
/// The only realm `HF_REGISTRY` gets the HF token sent to.
const HF_REALM: &str = "https://huggingface.co/api/registry/token";
/// Hosts that never get a Docker login.
const HF_HOSTS: [&str; 2] = ["cr.hf.co", "huggingface.co"];

#[derive(Debug, Clone)]
enum Challenge {
    /// Registry tokens from `realm`.
    Bearer { realm: String, service: String },
    /// The login itself, on every request.
    Basic,
}

impl Challenge {
    fn parse(header: &str) -> Option<Self> {
        let (scheme, params) = header.split_once(' ').unwrap_or((header, ""));
        if scheme.eq_ignore_ascii_case("basic") {
            return Some(Self::Basic);
        }
        if !scheme.eq_ignore_ascii_case("bearer") {
            return None;
        }
        let mut realm = None;
        let mut service = String::new();
        for part in Self::split_params(params) {
            let (k, v) = part.split_once('=')?;
            let v = v.trim().trim_matches('"').to_string();
            match k.trim() {
                "realm" => realm = Some(v),
                "service" => service = v,
                _ => {}
            }
        }
        Some(Self::Bearer { realm: realm?, service })
    }

    /// Splits `a="x,y",b="z"` on commas outside quotes.
    fn split_params(s: &str) -> Vec<&str> {
        let (mut out, mut start, mut quoted) = (Vec::new(), 0, false);
        for (i, c) in s.char_indices() {
            match c {
                '"' => quoted = !quoted,
                ',' if !quoted => {
                    out.push(&s[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
        }
        out.push(&s[start..]);
        out
    }
}

/// What `docker login` saved for a registry, read from Docker's config by the CLI.
#[derive(Clone, Default, Deserialize)]
pub struct Login {
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    /// An OAuth2 refresh token, traded at the realm for registry tokens.
    #[serde(default)]
    identitytoken: Option<String>,
}

impl Login {
    /// The CLI's JSON line; `None` when Docker has nothing for the registry (`{}` or an empty line).
    pub fn parse(line: &str) -> anyhow::Result<Option<Self>> {
        if line.trim().is_empty() {
            return Ok(None);
        }
        // Without serde's message: it can quote the value.
        let login: Self = serde_json::from_str(line).map_err(|_| anyhow!("invalid registry login on stdin"))?;
        Ok((login.identitytoken.is_some() || !login.username.is_empty()).then_some(login))
    }

    pub fn username(&self) -> &str {
        &self.username
    }
}

impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Login").field("username", &self.username).finish_non_exhaustive()
    }
}

/// What a registry is sent.
enum Credential {
    /// The HF token: to cr.hf.co (the Hub's realm only) and the registries in `HF_CONTAINER_TOKEN_REGISTRIES`.
    Hf { token: Option<String>, listed: bool },
    /// What `docker login` saved, for a registry `copy` reads that gets no HF token; `command` saves it.
    Docker { login: Option<Login>, command: String },
}

/// Registry tokens for one registry, cached per scope until shortly before expiry.
pub struct Tokens {
    http: reqwest::Client,
    base: String,
    credential: Credential,
    /// The registry's challenge once probed: `None` when `/v2/` needs no login.
    challenge: Mutex<Option<Option<Challenge>>>,
    cache: Mutex<HashMap<String, (HeaderValue, Instant)>>,
}

impl Tokens {
    pub fn new(http: reqwest::Client, base: String, hf_token: Option<String>, listed: bool) -> Self {
        Self::with(http, base, Credential::Hf { token: hf_token, listed })
    }

    /// For a registry `copy` reads: `login` is what `docker login` saved, `command` the one that saves it.
    pub fn docker(http: reqwest::Client, base: String, login: Option<Login>, command: String) -> Self {
        Self::with(http, base, Credential::Docker { login, command })
    }

    fn with(http: reqwest::Client, base: String, credential: Credential) -> Self {
        Self { http, base, credential, challenge: Mutex::new(None), cache: Mutex::new(HashMap::new()) }
    }

    /// Why the credential must not go to `realm`; `None` if it may. The HF token: cr.hf.co's only to
    /// the Hub's realm, a listed registry's to an https realm. A Docker login: to an https realm off
    /// Hugging Face's hosts. Any realm is allowed https or not when the registry is plain http.
    fn withheld(&self, realm: &str) -> Option<String> {
        let url = Url::parse(realm).ok();
        let insecure = url.as_ref().is_none_or(|u| u.scheme() != "https") && !self.base.starts_with("http://");
        match &self.credential {
            Credential::Hf { .. } if self.base == HF_REGISTRY => {
                (realm != HF_REALM).then(|| format!("{realm} is not the Hub's token endpoint"))
            }
            Credential::Hf { listed: false, .. } => {
                Some("it goes only to cr.hf.co and the registries in HF_CONTAINER_TOKEN_REGISTRIES".into())
            }
            Credential::Docker { .. }
                if self.base == HF_REGISTRY
                    || url.as_ref().is_some_and(|u| HF_HOSTS.contains(&u.host_str().unwrap_or_default())) =>
            {
                Some(format!("{realm} is Hugging Face's"))
            }
            _ => insecure.then(|| format!("{realm} is not https")),
        }
    }

    pub fn has_hf_token(&self) -> bool {
        matches!(self.credential, Credential::Hf { token: Some(_), .. })
    }

    /// For a registry `copy` reads: the `docker login` command for it, and the login it was sent, if any.
    pub fn docker_login(&self) -> Option<(&str, Option<&Login>)> {
        match &self.credential {
            Credential::Docker { login, command } => Some((command, login.as_ref())),
            Credential::Hf { .. } => None,
        }
    }

    pub async fn invalidate(&self, scope: &str) {
        self.cache.lock().await.remove(scope);
    }

    /// The `Authorization` for `scope` (`repository:<name>:pull,push`); `None` when the registry
    /// does not ask for one.
    pub async fn authorization(&self, scope: &str) -> anyhow::Result<Option<HeaderValue>> {
        if let Some((t, until)) = self.cache.lock().await.get(scope)
            && *until > Instant::now()
        {
            return Ok(Some(t.clone()));
        }
        let (realm, service) = match self.challenge().await? {
            None => return Ok(None),
            Some(Challenge::Basic) => return self.basic().map(Some),
            Some(Challenge::Bearer { realm, service }) => (realm, service),
        };
        let withheld = self.has_credential().then(|| self.withheld(&realm)).flatten();
        let query = [("service", service.as_str()), ("scope", scope)];
        let mut req = self.http.get(&realm).query(&query);
        match (&self.credential, &withheld) {
            (_, Some(_)) => {}
            (Credential::Hf { token: Some(t), .. }, None) => req = req.basic_auth("hf", Some(t)),
            (Credential::Docker { login: Some(l), .. }, None) => match &l.identitytoken {
                Some(refresh) => {
                    let grant =
                        [("grant_type", "refresh_token"), ("client_id", "hf-container"), ("refresh_token", refresh)];
                    req = self.http.post(&realm).form(&[&query[..], &grant[..]].concat());
                }
                None => req = req.basic_auth(&l.username, Some(&l.password)),
            },
            _ => {}
        }
        let resp = req.send().await.context("token request failed")?;
        let docker = self.docker_login().is_some();
        if resp.status() == StatusCode::UNAUTHORIZED || (docker && resp.status() == StatusCode::FORBIDDEN) {
            return Err(self.refused(withheld));
        }
        if !resp.status().is_success() {
            bail!("token request answered {}", resp.status());
        }
        #[derive(Deserialize)]
        struct Issued {
            #[serde(default)]
            token: Option<String>,
            #[serde(default)]
            access_token: Option<String>,
            #[serde(default)]
            expires_in: Option<u64>,
        }
        let issued: Issued = resp.json().await.context("invalid token response")?;
        let token = issued.token.or(issued.access_token).context("token response without a token")?;
        let token = Self::header(&format!("Bearer {token}")).context("invalid registry token")?;
        let ttl = Duration::from_secs(issued.expires_in.unwrap_or(300).saturating_sub(30).max(10));
        self.cache.lock().await.insert(scope.to_string(), (token.clone(), Instant::now() + ttl));
        Ok(Some(token))
    }

    fn has_credential(&self) -> bool {
        matches!(self.credential, Credential::Hf { token: Some(_), .. } | Credential::Docker { login: Some(_), .. })
    }

    /// A refused token request, explained; `withheld` is why the credential was not sent.
    fn refused(&self, withheld: Option<String>) -> anyhow::Error {
        match (&self.credential, withheld) {
            (Credential::Hf { .. }, Some(why)) => {
                anyhow!("the registry needs a token; the Hugging Face token was not sent: {why}")
            }
            (Credential::Hf { token: None, .. }, None) => {
                anyhow!("the registry needs a Hugging Face token: run `hf auth login` or set HF_TOKEN")
            }
            (Credential::Hf { .. }, None) => {
                anyhow!("the Hugging Face token was refused (run `hf auth login` or set HF_TOKEN)")
            }
            (Credential::Docker { command, .. }, Some(why)) => {
                anyhow!("the registry needs a login; Docker's was not sent: {why} (log in with `{command}`)")
            }
            (Credential::Docker { login: None, command }, None) => {
                anyhow!("the registry needs a login: run `{command}`")
            }
            (Credential::Docker { login: Some(l), command }, None) => {
                anyhow!("the registry refused Docker's login for it ({}): run `{command}` again", l.username)
            }
        }
    }

    /// For a `Basic` challenge: the Docker login itself, to the registry only.
    fn basic(&self) -> anyhow::Result<HeaderValue> {
        let Credential::Docker { login, command } = &self.credential else {
            bail!("unsupported WWW-Authenticate challenge");
        };
        if let Some(why) = self.withheld(&self.base) {
            bail!("the registry needs a login; Docker's was not sent: {why}");
        }
        let Some(login) = login.as_ref().filter(|l| l.identitytoken.is_none()) else {
            bail!("the registry needs a password: run `{command}`");
        };
        let pair = format!("{}:{}", login.username, login.password);
        let basic = base64::engine::general_purpose::STANDARD.encode(pair);
        Self::header(&format!("Basic {basic}")).context("invalid registry login")
    }

    /// A header value kept out of logs and debug output.
    fn header(value: &str) -> anyhow::Result<HeaderValue> {
        let mut v = HeaderValue::from_str(value)?;
        v.set_sensitive(true);
        Ok(v)
    }

    async fn challenge(&self) -> anyhow::Result<Option<Challenge>> {
        let mut cached = self.challenge.lock().await;
        if let Some(c) = &*cached {
            return Ok(c.clone());
        }
        let resp = self.http.get(format!("{}/v2/", self.base)).send().await.context("registry unreachable")?;
        let ch = if resp.status() == StatusCode::UNAUTHORIZED {
            let header = resp
                .headers()
                .get(reqwest::header::WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok())
                .context("401 without a WWW-Authenticate challenge")?;
            Some(Challenge::parse(header).context("unsupported WWW-Authenticate challenge")?)
        } else {
            None
        };
        *cached = Some(ch.clone());
        Ok(ch)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex as SyncMutex};

    use axum::Router;
    use axum::http::HeaderMap;
    use axum::http::header::{AUTHORIZATION, LOCATION, WWW_AUTHENTICATE};
    use axum::response::IntoResponse;
    use axum::routing::get;

    use super::*;
    use crate::registry::Registry;

    fn tokens(base: &str, listed: bool) -> Tokens {
        Tokens::new(reqwest::Client::new(), base.into(), Some("hf_secret".into()), listed)
    }

    #[test]
    fn cr_hf_co_sends_the_token_only_to_the_hub_realm() {
        for listed in [false, true] {
            let cr = tokens(HF_REGISTRY, listed);
            assert_eq!(cr.withheld(HF_REALM), None);
            for realm in [
                "https://registry.example/token",
                "http://huggingface.co/api/registry/token",
                "https://huggingface.co:8443/api/registry/token",
                "https://huggingface.co.registry.example/api/registry/token",
                "https://huggingface.co@registry.example/api/registry/token",
                "https://huggingface.co/api/registry/token/x",
            ] {
                assert!(cr.withheld(realm).is_some(), "{realm}");
            }
        }
    }

    #[test]
    fn other_registries_get_the_token_only_when_listed() {
        let unlisted =
            ["https://registry-1.docker.io", "http://cr.hf.co", "https://cr.hf.co:443", "http://127.0.0.1:5000"];
        for base in unlisted {
            assert!(tokens(base, false).withheld(HF_REALM).is_some(), "{base}");
        }
        let listed = tokens("https://registry.example", true);
        assert_eq!(listed.withheld("https://auth.example/token"), None);
        assert!(listed.withheld("http://auth.example/token").is_some());
        assert!(listed.withheld("auth.example/token").is_some());
        assert_eq!(tokens("http://localhost:5000", true).withheld("http://localhost:8080/token"), None);
    }

    fn docker(base: &str) -> Tokens {
        Tokens::docker(reqwest::Client::new(), base.into(), Some(login()), "docker login ghcr.io".into())
    }

    fn login() -> Login {
        Login::parse(r#"{"username":"octo","password":"p4ss"}"#).unwrap().unwrap()
    }

    #[test]
    fn a_docker_login_goes_only_to_https_realms_off_hugging_face() {
        let ghcr = docker("https://ghcr.io");
        assert_eq!(ghcr.withheld("https://ghcr.io/token"), None);
        assert_eq!(ghcr.withheld("https://auth.docker.io/token"), None);
        for realm in [
            "http://ghcr.io/token",
            "ghcr.io/token",
            HF_REALM,
            "https://cr.hf.co/token",
            "https://huggingface.co:8443/token",
        ] {
            assert!(ghcr.withheld(realm).is_some(), "{realm}");
        }
        assert!(docker(HF_REGISTRY).withheld("https://ghcr.io/token").is_some());
        assert!(docker(HF_REGISTRY).withheld(HF_REGISTRY).is_some());
        assert_eq!(docker("http://localhost:5000").withheld("http://localhost:5000/token"), None);
    }

    #[test]
    fn logins() {
        assert!(Login::parse("").unwrap().is_none());
        assert!(Login::parse("{}").unwrap().is_none());
        let token = Login::parse(r#"{"username":"<token>","identitytoken":"refresh"}"#).unwrap().unwrap();
        assert_eq!(token.identitytoken.as_deref(), Some("refresh"));
        let err = Login::parse(r#"{"username":"octo","password":12345678}"#).unwrap_err().to_string();
        assert_eq!(err, "invalid registry login on stdin");
        assert_eq!(format!("{:?}", login()), r#"Login { username: "octo", .. }"#);
    }

    async fn listen(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}")
    }

    /// A request a test server got: its method, `Authorization` and body.
    #[derive(Debug, PartialEq)]
    struct Got {
        method: String,
        auth: Option<String>,
        body: String,
    }

    type Seen = Arc<SyncMutex<Vec<Got>>>;

    fn auths(seen: &Seen) -> Vec<Option<String>> {
        seen.lock().unwrap().iter().map(|g| g.auth.clone()).collect()
    }

    /// A loopback server answering `status` (to `location`, if any) with a token; its URL and the
    /// requests it got.
    async fn endpoint(status: StatusCode, location: Option<String>) -> (String, Seen) {
        let seen = Seen::default();
        let record = seen.clone();
        let answer = move |method: axum::http::Method, headers: HeaderMap, body: String| async move {
            let auth = headers.get(AUTHORIZATION).map(|v| v.to_str().unwrap().to_string());
            record.lock().unwrap().push(Got { method: method.to_string(), auth, body });
            let mut resp = (status, r#"{"token":"registry-token"}"#).into_response();
            if let Some(l) = location {
                resp.headers_mut().insert(LOCATION, l.parse().unwrap());
            }
            resp
        };
        (listen(Router::new().fallback(answer)).await, seen)
    }

    /// One `authorization` from `tokens` (the registry's own client, the registry's URL), against a
    /// loopback registry challenging with `challenge`.
    async fn request(
        challenge: String,
        tokens: impl FnOnce(reqwest::Client, String) -> Tokens,
    ) -> anyhow::Result<Option<String>> {
        let probe = move || async move { (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, challenge)]) };
        let registry = listen(Router::new().route("/v2/", get(probe))).await;
        let tokens = tokens(Registry::api_client().unwrap(), registry);
        Ok(tokens.authorization("repository:a/b:pull").await?.map(|v| v.to_str().unwrap().to_string()))
    }

    fn bearer(realm: &str) -> String {
        format!(r#"Bearer realm="{realm}/token",service="registry""#)
    }

    /// One token request, with the HF token, to a loopback registry naming `realm`.
    async fn token_request(realm: &str, listed: bool) -> anyhow::Result<Option<String>> {
        token_request_with(realm, Some("hf_secret"), listed).await
    }

    async fn token_request_with(realm: &str, hf_token: Option<&str>, listed: bool) -> anyhow::Result<Option<String>> {
        request(bearer(realm), |c, base| Tokens::new(c, base, hf_token.map(Into::into), listed)).await
    }

    /// One token request, with `login` from Docker, to a loopback registry challenging with `challenge`.
    async fn docker_request(challenge: String, login: Option<Login>) -> anyhow::Result<Option<String>> {
        request(challenge, |c, base| Tokens::docker(c, base, login, "docker login ghcr.io".into())).await
    }

    #[tokio::test]
    async fn a_refusal_without_a_token_asks_to_log_in() {
        let (realm, seen) = endpoint(StatusCode::UNAUTHORIZED, None).await;
        assert_eq!(
            token_request_with(&realm, None, true).await.unwrap_err().to_string(),
            "the registry needs a Hugging Face token: run `hf auth login` or set HF_TOKEN"
        );
        assert_eq!(auths(&seen), [None]);
    }

    #[tokio::test]
    async fn an_unlisted_registry_gets_no_token() {
        let (realm, seen) = endpoint(StatusCode::OK, None).await;
        assert_eq!(token_request(&realm, false).await.unwrap().as_deref(), Some("Bearer registry-token"));
        assert_eq!(auths(&seen), [None]);

        let (realm, seen) = endpoint(StatusCode::UNAUTHORIZED, None).await;
        assert_eq!(
            token_request(&realm, false).await.unwrap_err().to_string(),
            "the registry needs a token; the Hugging Face token was not sent: \
             it goes only to cr.hf.co and the registries in HF_CONTAINER_TOKEN_REGISTRIES"
        );
        assert_eq!(auths(&seen), [None]);
    }

    #[tokio::test]
    async fn a_listed_plain_http_registry_gets_the_token() {
        let (realm, seen) = endpoint(StatusCode::OK, None).await;
        assert_eq!(token_request(&realm, true).await.unwrap().as_deref(), Some("Bearer registry-token"));
        assert_eq!(auths(&seen), [Some("Basic aGY6aGZfc2VjcmV0".to_string())]);
    }

    #[tokio::test]
    async fn the_token_does_not_follow_a_redirect_from_the_realm() {
        let (elsewhere, seen) = endpoint(StatusCode::OK, None).await;
        let (realm, _) = endpoint(StatusCode::TEMPORARY_REDIRECT, Some(format!("{elsewhere}/token"))).await;
        let err = token_request(&realm, true).await.unwrap_err();
        assert_eq!(err.to_string(), "token request answered 307 Temporary Redirect");
        let err = docker_request(bearer(&realm), Some(login())).await.unwrap_err();
        assert_eq!(err.to_string(), "token request answered 307 Temporary Redirect");
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_realm_gets_the_docker_login() {
        let (realm, seen) = endpoint(StatusCode::OK, None).await;
        assert_eq!(
            docker_request(bearer(&realm), Some(login())).await.unwrap().as_deref(),
            Some("Bearer registry-token")
        );
        assert_eq!(auths(&seen), [Some("Basic b2N0bzpwNHNz".to_string())]);
    }

    #[tokio::test]
    async fn an_identity_token_is_traded_at_the_realm() {
        let (realm, seen) = endpoint(StatusCode::OK, None).await;
        let token = Login::parse(r#"{"username":"<token>","identitytoken":"refresh"}"#).unwrap();
        assert_eq!(docker_request(bearer(&realm), token).await.unwrap().as_deref(), Some("Bearer registry-token"));
        let body = "service=registry&scope=repository%3Aa%2Fb%3Apull&grant_type=refresh_token&client_id=hf-container&\
                    refresh_token=refresh";
        assert_eq!(*seen.lock().unwrap(), [Got { method: "POST".into(), auth: None, body: body.into() }]);
    }

    #[tokio::test]
    async fn a_refusal_asks_for_docker_login() {
        let (realm, seen) = endpoint(StatusCode::UNAUTHORIZED, None).await;
        let err = docker_request(bearer(&realm), None).await.unwrap_err().to_string();
        assert_eq!(err, "the registry needs a login: run `docker login ghcr.io`");
        let (realm, _) = endpoint(StatusCode::FORBIDDEN, None).await;
        let err = docker_request(bearer(&realm), Some(login())).await.unwrap_err().to_string();
        assert_eq!(err, "the registry refused Docker's login for it (octo): run `docker login ghcr.io` again");
        assert_eq!(auths(&seen), [None]);
    }

    #[tokio::test]
    async fn a_basic_challenge_gets_the_docker_login_itself() {
        let basic = || r#"Basic realm="registry""#.to_string();
        assert_eq!(docker_request(basic(), Some(login())).await.unwrap().as_deref(), Some("Basic b2N0bzpwNHNz"));
        let refresh = Login::parse(r#"{"identitytoken":"refresh"}"#).unwrap();
        for login in [None, refresh] {
            let err = docker_request(basic(), login).await.unwrap_err().to_string();
            assert_eq!(err, "the registry needs a password: run `docker login ghcr.io`");
        }
        let err = request(basic(), |c, base| Tokens::new(c, base, Some("hf_secret".into()), true)).await.unwrap_err();
        assert_eq!(err.to_string(), "unsupported WWW-Authenticate challenge");
    }

    #[test]
    fn challenges() {
        let c = Challenge::parse(
            r#"Bearer realm="https://huggingface.co/api/registry/token",service="container_registry",scope="repository:a/b:pull,push""#,
        );
        let Some(Challenge::Bearer { realm, service }) = c else { panic!("{c:?}") };
        assert_eq!(realm, "https://huggingface.co/api/registry/token");
        assert_eq!(service, "container_registry");
        assert!(matches!(Challenge::parse("Basic realm=x"), Some(Challenge::Basic)));
        assert!(matches!(Challenge::parse("basic"), Some(Challenge::Basic)));
        assert!(Challenge::parse("Negotiate abc").is_none());
    }
}
