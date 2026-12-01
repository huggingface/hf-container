//! Image references: `<registry>/<namespace>/<name>[:<tag>][@<digest>]`.

use std::fmt;

use anyhow::{Context, bail};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageRef {
    pub registry: String,
    /// `<namespace>/<name>`.
    pub repo: String,
    pub tag: Option<String>,
    pub digest: Option<String>,
}

impl ImageRef {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        let (rest, digest) = split_digest(s)?;
        let (registry, path) = rest.split_once('/').context("expected <registry>/<namespace>/<name>")?;
        if !is_host(registry) {
            bail!("{s:?} has no registry host (expected e.g. cr.hf.co/<namespace>/<name>)");
        }
        let (path, tag) = split_tag(path);
        if path.split('/').count() != 2 || path.split('/').any(str::is_empty) {
            bail!("{s:?}: the repository must be <namespace>/<name>");
        }
        Ok(Self { registry: registry.to_ascii_lowercase(), repo: path.to_string(), tag, digest })
    }

    /// An image to copy from, named as for `docker pull`: without a registry host it is on Docker
    /// Hub, where a one-segment name is under `library/`. Its repository may have any number of
    /// path segments.
    pub fn parse_source(s: &str) -> anyhow::Result<Self> {
        let (rest, digest) = split_digest(s)?;
        let (registry, path) = match rest.split_once('/') {
            Some((host, path)) if is_host(host) => (host.to_ascii_lowercase(), path),
            _ => (DOCKER_HUB.to_string(), rest),
        };
        let (path, tag) = split_tag(path);
        if !path.split('/').all(is_component) {
            bail!("{s:?}: invalid repository name {path:?}");
        }
        if let Some(t) = &tag
            && !is_tag(t)
        {
            bail!("{s:?}: invalid tag {t:?}");
        }
        let hub = matches!(registry.as_str(), "docker.io" | "index.docker.io" | DOCKER_HUB);
        let (registry, repo) = match hub {
            true if !path.contains('/') => (DOCKER_HUB.to_string(), format!("library/{path}")),
            true => (DOCKER_HUB.to_string(), path.to_string()),
            false => (registry, path.to_string()),
        };
        Ok(Self { registry, repo, tag, digest })
    }

    /// Tag or digest to fetch: `latest` by default.
    pub fn reference(&self) -> String {
        self.digest.clone().or_else(|| self.tag.clone()).unwrap_or_else(|| "latest".into())
    }

    pub fn tag_or_latest(&self) -> String {
        self.tag.clone().unwrap_or_else(|| "latest".into())
    }

    /// `<registry>/<repo>:<tag>`, the name local images get.
    pub fn tagged(&self) -> String {
        format!("{}/{}:{}", self.registry, self.repo, self.tag_or_latest())
    }

    /// Plain HTTP for loopback registries and those listed in `HF_CONTAINER_INSECURE_REGISTRIES`.
    pub fn base_url(&self) -> String {
        let insecure = self.loopback() || self.listed("HF_CONTAINER_INSECURE_REGISTRIES");
        format!("{}://{}", if insecure { "http" } else { "https" }, self.registry)
    }

    /// `localhost`, or a loopback IP address (`127.0.0.0/8`, `[::1]`), with or without a port.
    fn loopback(&self) -> bool {
        let host = match self.registry.strip_prefix('[') {
            Some(v6) => v6.split(']').next().unwrap_or_default(),
            None => self.registry.split(':').next().unwrap_or_default(),
        };
        host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
    }

    /// Listed in `HF_CONTAINER_TOKEN_REGISTRIES`: gets the HF token besides cr.hf.co.
    pub fn gets_token(&self) -> bool {
        self.listed("HF_CONTAINER_TOKEN_REGISTRIES")
    }

    /// The `docker login` that saves credentials for this registry.
    pub fn docker_login(&self) -> String {
        match self.registry.as_str() {
            DOCKER_HUB => "docker login".into(),
            r => format!("docker login {r}"),
        }
    }

    /// In the registries the environment variable `var` lists.
    fn listed(&self, var: &str) -> bool {
        std::env::var(var).is_ok_and(|v| self.listed_in(&v))
    }

    /// In `list`, comma-separated `<host>[:<port>]`, matched whole.
    fn listed_in(&self, list: &str) -> bool {
        list.split(',').any(|r| r.trim().eq_ignore_ascii_case(&self.registry))
    }
}

/// Docker Hub's registry API host.
const DOCKER_HUB: &str = "registry-1.docker.io";

/// A registry host, not a path segment: it has a `.` or a `:`, or is `localhost`.
fn is_host(s: &str) -> bool {
    s.contains('.') || s.contains(':') || s == "localhost"
}

/// The reference before `@`, and the digest after it, checked.
fn split_digest(s: &str) -> anyhow::Result<(&str, Option<String>)> {
    match s.split_once('@') {
        Some((_, d)) if !crate::oci::is_digest(d) => bail!("{s:?}: invalid digest"),
        Some((r, d)) => Ok((r, Some(d.to_string()))),
        None => Ok((s, None)),
    }
}

/// The repository path and its `:<tag>`, if any.
fn split_tag(path: &str) -> (&str, Option<String>) {
    match path.rsplit_once(':') {
        Some((p, t)) if !t.contains('/') => (p, Some(t.to_string())),
        _ => (path, None),
    }
}

/// A repository path component of the distribution spec: `[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*`.
fn is_component(s: &str) -> bool {
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let b = s.as_bytes();
    if b.is_empty() || !alnum(b[0]) || !alnum(b[b.len() - 1]) {
        return false;
    }
    let mut i = 0;
    while i < b.len() {
        if alnum(b[i]) {
            i += 1;
            continue;
        }
        let sep = match b[i] {
            b'.' => 1,
            b'_' if b.get(i + 1) == Some(&b'_') => 2,
            b'_' => 1,
            b'-' => b[i..].iter().take_while(|&&c| c == b'-').count(),
            _ => return false,
        };
        i += sep;
        if !b.get(i).copied().is_some_and(alnum) {
            return false;
        }
    }
    true
}

/// A tag of the distribution spec: `[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}`.
fn is_tag(s: &str) -> bool {
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    s.len() <= 128 && s.bytes().next().is_some_and(word) && s.bytes().all(|b| word(b) || b == b'.' || b == b'-')
}

impl fmt::Display for ImageRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.registry, self.repo)?;
        if let Some(t) = &self.tag {
            write!(f, ":{t}")?;
        }
        if let Some(d) = &self.digest {
            write!(f, "@{d}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_references() {
        let r = ImageRef::parse("cr.hf.co/acme/app:v1").unwrap();
        assert_eq!((r.registry.as_str(), r.repo.as_str(), r.tag.as_deref()), ("cr.hf.co", "acme/app", Some("v1")));
        assert_eq!(r.base_url(), "https://cr.hf.co");
        let r = ImageRef::parse("127.0.0.1:5055/acme/app").unwrap();
        assert_eq!((r.reference(), r.base_url()), ("latest".to_string(), "http://127.0.0.1:5055".to_string()));
        let d = format!("sha256:{}", "a".repeat(64));
        let r = ImageRef::parse(&format!("localhost:5000/a/b:t@{d}")).unwrap();
        assert_eq!(r.reference(), d);
        assert_eq!(r.tagged(), "localhost:5000/a/b:t");
        assert!(ImageRef::parse("acme/app:v1").is_err(), "no registry");
        assert!(ImageRef::parse("cr.hf.co/app").is_err(), "one segment");
        assert!(ImageRef::parse("cr.hf.co/a/b/c").is_err(), "three segments");
        assert!(ImageRef::parse(&format!("cr.hf.co/a/b@sha256:{}", "../".repeat(21) + "x")).is_err(), "not hex");
    }

    #[test]
    fn sources_are_named_as_for_docker_pull() {
        let parts = |s: &str| {
            let r = ImageRef::parse_source(s).unwrap();
            (r.registry, r.repo, r.tag, r.digest)
        };
        let hub = |repo: &str, tag: Option<&str>| {
            ("registry-1.docker.io".to_string(), repo.to_string(), tag.map(str::to_string), None)
        };
        assert_eq!(parts("busybox"), hub("library/busybox", None));
        assert_eq!(parts("docker.io/ubuntu:24.04"), hub("library/ubuntu", Some("24.04")));
        assert_eq!(parts("vllm/vllm-openai:v0.11.0"), hub("vllm/vllm-openai", Some("v0.11.0")));
        assert_eq!(parts("index.docker.io/vllm/vllm-openai"), hub("vllm/vllm-openai", None));
        assert_eq!(parts("Docker.io/a__b/c.d-e--f"), hub("a__b/c.d-e--f", None));
        let d = format!("sha256:{}", "a".repeat(64));
        let (registry, repo, tag, digest) = parts(&format!("ghcr.io/org/team/app:v1@{d}"));
        assert_eq!((registry.as_str(), repo.as_str(), tag.as_deref()), ("ghcr.io", "org/team/app", Some("v1")));
        assert_eq!(digest, Some(d));
        let r = ImageRef::parse_source("localhost:5000/app").unwrap();
        assert_eq!((r.base_url(), r.repo.as_str()), ("http://localhost:5000".to_string(), "app"));
        for bad in ["", "Busybox", "a//b", "a/../b", "a/b?x", "a/-b", "a/b_", "a/b:-t", "a/b@sha256:x", "ghcr.io/"] {
            assert!(ImageRef::parse_source(bad).is_err(), "{bad}");
        }
        assert!(ImageRef::parse_source(&format!("a/b:{}", "t".repeat(129))).is_err());
    }

    #[test]
    fn only_loopback_addresses_get_plain_http() {
        let base = |image: &str| ImageRef::parse(image).unwrap().base_url();
        for image in ["localhost/a/b", "localhost:5000/a/b", "127.0.0.1:5000/a/b", "127.1.2.3/a/b", "[::1]:5000/a/b"] {
            assert!(base(image).starts_with("http://"), "{image}");
        }
        for image in
            ["127.attacker.example/a/b", "127.0.0.1.example:5000/a/b", "localhost.example/a/b", "[::2]:5000/a/b"]
        {
            assert!(base(image).starts_with("https://"), "{image}");
        }
    }

    #[test]
    fn registry_lists_match_host_and_port_whole() {
        let listed = |image: &str| ImageRef::parse(image).unwrap().listed_in("registry.example, Localhost:5000");
        assert!(listed("localhost:5000/a/b") && listed("registry.example/a/b"));
        for image in ["localhost:5001/a/b", "evil.localhost:5000/a/b", "localhost/a/b", "registry.example:443/a/b"] {
            assert!(!listed(image), "{image}");
        }
    }
}
