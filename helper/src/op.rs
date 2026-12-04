//! What the helper runs for the `hf containers` CLI, next to the Docker daemon (in its VM on macOS, in
//! rootlesskit's namespace for rootless Docker), where containerd's socket and BuildKit's network
//! are local. The HF token is the first line of stdin; for `copy`, the second is the source registry's
//! Docker login (JSON, `{}` for none). The next line, or EOF, stops it. Results are JSON lines on stdout.
//!
//! With `HF_CONTAINER_HOSTLESS=1` (a HF Job, or any run without the CLI), stdin is not read: the token is
//! `HF_TOKEN`, the source's login `HF_CONTAINER_SOURCE_LOGIN` (the same JSON), and only a signal stops it.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use clap::Subcommand;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader, Lines};

use crate::auth::Login;
use crate::containerd::Store;
use crate::gateway::Gateway;
use crate::oci::Platform;
use crate::pull::{PullOpts, Target, pull};
use crate::push::{Origin, PushOpts, push};
use crate::reference::ImageRef;
use crate::registry::{Refused, Registry};
use crate::xet::Xet;

#[derive(Debug, Clone, Subcommand)]
pub enum Op {
    /// Pulls into the daemon's store, or an OCI layout with `--output`; prints the digest.
    Pull {
        image: String,
        #[arg(long)]
        platform: String,
        #[arg(long)]
        if_stale: bool,
        /// `--platform` was asked for, not the daemon's. An environment variable, so that a CLI
        /// newer than its helper never sends an argument the helper refuses.
        #[arg(long, env = "HF_CONTAINER_PLATFORM_ASKED", value_parser = clap::builder::FalseyValueParser::new())]
        platform_asked: bool,
        #[arg(long)]
        output: Option<PathBuf>,
        /// `<uid>:<gid>` that gets what the pull writes to `--output`.
        #[arg(long, requires = "output")]
        owner: Option<String>,
    },
    /// Pushes an image of the daemon's store, or an OCI layout (`oci:<dir>`); prints the digest.
    Push {
        image: String,
        #[arg(long)]
        from: String,
        #[arg(long)]
        preserve_digests: bool,
    },
    /// Copies an image from another registry (named as for `docker pull`) to `image`; prints the
    /// digest. `image` without a tag takes the source's, `latest` when the source is by digest.
    Copy {
        source: String,
        image: String,
        #[arg(long)]
        preserve_digests: bool,
    },
    /// Serves the build endpoint on loopback; prints its `Endpoint`, then its `Summary` once stopped.
    Serve { image: String },
    /// Removes tags, or images by digest (refused while a tag or an index references them), in
    /// order; prints `{"removed": [...]}`, each image's digest or error. `--image` after a tag also
    /// removes its image, unless still referenced.
    Remove {
        #[arg(required = true)]
        images: Vec<String>,
        #[arg(long = "image")]
        with_image: bool,
    },
}

/// One removed reference: its image's digest, and why it stays when `--image` could not remove it.
#[derive(Debug, PartialEq, Eq)]
struct Removed {
    digest: String,
    kept: Option<String>,
}

impl Op {
    /// Runs against the daemon's `store` (none for OCI layouts).
    pub async fn execute(self, store: Option<Store>) -> anyhow::Result<()> {
        let mut host = HostLink::attach();
        let token = host.token().await?;
        match self {
            Op::Pull { image, platform, if_stale, platform_asked, output, owner } => {
                let target = match &output {
                    Some(dir) => Target::Layout(dir.clone()),
                    None => Target::Store(Self::store(store)?.connect().await?),
                };
                let (image, platform) = (ImageRef::parse(&image)?, Platform::parse(&platform)?);
                let opts = PullOpts { image, token, platform, target, if_stale, platform_asked };
                let pulled = tokio::select! {
                    digest = pull(opts) => digest,
                    () = host.stopped() => Err(anyhow!("stopped")),
                };
                // Partial pulls too: they leave blobs a later pull reuses.
                if let (Some(dir), Some(owner)) = (output, owner) {
                    Self::chown(&dir, &owner)?;
                }
                Self::print_digest(&pulled?);
            }
            Op::Push { image, from, preserve_digests } => {
                let from = match from.strip_prefix("oci:") {
                    Some(dir) => Origin::Layout(dir.into()),
                    None => Origin::Store { store: Self::store(store)?, name: from },
                };
                let opts = PushOpts { image: ImageRef::parse(&image)?, token, from, preserve_digests };
                Self::push_until_stopped(opts, host).await?;
            }
            Op::Copy { source, image, preserve_digests } => {
                let login = host.login().await?;
                let source = ImageRef::parse_source(&source)?;
                let image = Self::copy_target(&source, &image)?;
                Self::push_until_stopped(
                    PushOpts { image, token, from: Origin::Registry(source, login), preserve_digests },
                    host,
                )
                .await?;
            }
            Op::Serve { image } => {
                let registry = Registry::new(&ImageRef::parse(&image)?, token, true)?;
                // Fails before the build when the repo is missing or not writable.
                registry.xet_token(true).await?;
                let gw = Gateway::new(registry.clone(), Xet::new(registry)?);
                let (endpoint, serving) = gw.serve(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
                println!("{}", serde_json::to_string(&endpoint)?);
                host.stopped().await;
                serving.abort();
                println!("{}", serde_json::to_string(&gw.summary().await)?);
            }
            Op::Remove { images, with_image } => {
                let images =
                    images.iter().map(|i| Self::removable(i, with_image)).collect::<anyhow::Result<Vec<_>>>()?;
                println!("{}", json!({ "removed": Self::remove_all(&images, token, with_image).await }));
            }
        }
        Ok(())
    }

    /// Removes each of `images` in order, past failures: its digest and `kept`, or its error.
    async fn remove_all(images: &[ImageRef], token: Option<String>, with_image: bool) -> Vec<serde_json::Value> {
        let mut registries = HashMap::new();
        let mut removed = Vec::new();
        for image in images {
            let registry = match registries.entry(format!("{}/{}", image.registry, image.repo)) {
                Entry::Occupied(e) => Ok(Arc::clone(e.get())),
                Entry::Vacant(e) => Registry::new(image, token.clone(), true).map(|r| Arc::clone(e.insert(r))),
            };
            let result = match registry {
                Ok(registry) => Self::remove(&registry, image, with_image).await,
                Err(e) => Err(e),
            };
            removed.push(match result {
                Ok(Removed { digest, kept }) => json!({ "image": image.to_string(), "digest": digest, "kept": kept }),
                Err(e) => json!({ "image": image.to_string(), "error": format!("{e:#}") }),
            });
        }
        removed
    }

    /// `image` as `remove` takes it: a tag, or a digest without `--image`.
    fn removable(image: &str, with_image: bool) -> anyhow::Result<ImageRef> {
        let image = ImageRef::parse(image)?;
        match (&image.tag, &image.digest) {
            (Some(_), Some(_)) => bail!("{image}: remove takes a tag or a digest, not both"),
            (None, None) => bail!("{image}: remove takes <registry>/<namespace>/<name>:<tag> or @<digest>"),
            (None, Some(_)) if with_image => bail!("{image}: --image goes with tags; a digest is the image"),
            _ => Ok(image),
        }
    }

    /// Removes a `removable` image's tag or digest; with `with_image`, then the image its tag pointed to.
    async fn remove(registry: &Registry, image: &ImageRef, with_image: bool) -> anyhow::Result<Removed> {
        let Some(tag) = &image.tag else {
            let digest = image.digest.clone().context("no tag or digest")?;
            registry.delete(&digest).await.map_err(|e| Self::refused(e, image, false))?;
            return Ok(Removed { digest, kept: None });
        };
        let digest = registry.manifest(tag).await?.with_context(|| format!("{image} not found"))?.digest;
        registry.delete(tag).await.map_err(|e| Self::refused(e, image, false))?;
        if !with_image {
            return Ok(Removed { digest, kept: None });
        }
        let by_digest = ImageRef { tag: None, digest: Some(digest.clone()), ..image.clone() };
        let kept = match registry.delete(&digest).await {
            Ok(()) => None,
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(r) if r.references.is_some() => Some(Self::refused(e, &by_digest, true).to_string()),
                Some(r) if r.code == "MANIFEST_UNKNOWN" => None,
                _ => return Err(e.context(format!("removed tag {image}, but could not remove its image"))),
            },
        };
        Ok(Removed { digest, kept })
    }

    /// Where `copy` pushes: `image`, with the source's tag when it has none (`latest` when the
    /// source is by digest), so copying `foo:v1` never overwrites `latest`.
    fn copy_target(source: &ImageRef, image: &str) -> anyhow::Result<ImageRef> {
        let mut image = ImageRef::parse(image)?;
        if image.digest.is_some() {
            bail!("{image}: copy pushes to a tag, not a digest");
        }
        image.tag = image.tag.or_else(|| source.tag.clone()).or_else(|| Some("latest".into()));
        Ok(image)
    }

    /// Pushes until done, or until the host asks to stop; prints the digest.
    async fn push_until_stopped(opts: PushOpts, host: HostLink) -> anyhow::Result<()> {
        let digest = tokio::select! {
            digest = push(&opts) => digest?,
            () = host.stopped() => bail!("stopped"),
        };
        Self::print_digest(&digest);
        Ok(())
    }

    /// A refused removal of `image`, explained: what still references it and how to remove that,
    /// tags with `--image` when `with_image`.
    fn refused(e: anyhow::Error, image: &ImageRef, with_image: bool) -> anyhow::Error {
        let Some(refused) = e.downcast_ref::<Refused>() else { return e };
        let Some(refs) = &refused.references else {
            return anyhow!("cannot remove {image}: {}", refused.message);
        };
        let name = format!("{}/{}", image.registry, image.repo);
        let flag = if with_image { " --image" } else { "" };
        let mut lines = vec![format!("cannot remove {image}: still referenced by")];
        lines.extend(refs.tags.iter().map(|t| format!("  tag {t}")));
        lines.extend(refs.indexes.iter().map(|i| match i.tags.is_empty() {
            true => format!("  index {}", i.digest),
            false => format!("  index {} (tagged {})", i.digest, i.tags.join(", ")),
        }));
        lines.push("remove them first:".into());
        lines.extend(refs.tags.iter().map(|t| format!("  hf containers remove {name}:{t}{flag}")));
        for i in &refs.indexes {
            lines.extend(i.tags.iter().map(|t| format!("  hf containers remove {name}:{t}{flag}")));
            // With --image, removing the index's last tag removes the index.
            if !with_image || i.tags.is_empty() {
                lines.push(format!("  hf containers remove {name}@{}", i.digest));
            }
        }
        anyhow!(lines.join("\n"))
    }

    fn store(store: Option<Store>) -> anyhow::Result<Store> {
        store.context("this op needs --containerd, --namespace and --snapshotter")
    }

    fn print_digest(digest: &str) {
        println!("{}", serde_json::json!({ "digest": digest }));
    }

    /// Gives `dir` and everything under it to `<uid>:<gid>`.
    fn chown(dir: &Path, owner: &str) -> anyhow::Result<()> {
        let (uid, gid) = owner.split_once(':').context("--owner is <uid>:<gid>")?;
        let (uid, gid) = (uid.parse().context("invalid uid")?, gid.parse().context("invalid gid")?);
        let mut pending = vec![dir.to_path_buf()];
        while let Some(path) = pending.pop() {
            std::os::unix::fs::lchown(&path, Some(uid), Some(gid))
                .with_context(|| format!("failed to chown {}", path.display()))?;
            if std::fs::symlink_metadata(&path)?.is_dir() {
                for entry in std::fs::read_dir(&path)? {
                    pending.push(entry?.path());
                }
            }
        }
        Ok(())
    }
}

/// stdin from the host, or the environment when there is no host.
enum HostLink {
    Stdin(Lines<BufReader<tokio::io::Stdin>>),
    Hostless,
}

impl HostLink {
    fn attach() -> Self {
        match std::env::var("HF_CONTAINER_HOSTLESS").is_ok_and(|v| v == "1") {
            true => Self::Hostless,
            false => Self::Stdin(BufReader::new(tokio::io::stdin()).lines()),
        }
    }

    async fn token(&mut self) -> anyhow::Result<Option<String>> {
        let line = match self {
            Self::Stdin(lines) => lines.next_line().await?.context("no token line on stdin")?,
            Self::Hostless => std::env::var("HF_TOKEN").unwrap_or_default(),
        };
        Ok(Some(line.trim().to_string()).filter(|t| !t.is_empty()))
    }

    /// `copy`'s second line: the source registry's Docker login.
    async fn login(&mut self) -> anyhow::Result<Option<Login>> {
        match self {
            Self::Stdin(lines) => Login::parse(&lines.next_line().await?.context("no login line on stdin")?),
            Self::Hostless => Login::parse(&std::env::var("HF_CONTAINER_SOURCE_LOGIN").unwrap_or_default()),
        }
    }

    /// Resolves when the host asks to stop (a line, or EOF); never without a host.
    async fn stopped(self) {
        match self {
            Self::Stdin(mut lines) => {
                let _ = lines.next_line().await;
            }
            Self::Hostless => std::future::pending().await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{IndexRef, References};

    #[test]
    fn copies_take_the_source_tag_unless_given_one() {
        let d = format!("sha256:{}", "a".repeat(64));
        let target = |source: &str, image: &str| {
            Op::copy_target(&ImageRef::parse_source(source).unwrap(), image).map(|i| i.tag_or_latest())
        };
        assert_eq!(target("foo:v1", "cr.hf.co/a/b").unwrap(), "v1");
        assert_eq!(target(&format!("foo@{d}"), "cr.hf.co/a/b").unwrap(), "latest");
        assert_eq!(target(&format!("foo:v1@{d}"), "cr.hf.co/a/b").unwrap(), "v1");
        assert_eq!(target("foo", "cr.hf.co/a/b").unwrap(), "latest");
        assert_eq!(target("foo:v1", "cr.hf.co/a/b:v2").unwrap(), "v2");
        let err = target("foo:v1", &format!("cr.hf.co/a/b@{d}")).unwrap_err().to_string();
        assert!(err.ends_with("copy pushes to a tag, not a digest"), "{err}");
    }

    #[test]
    fn refused_removals_list_the_references_and_the_commands_that_remove_them() {
        let (m, i, j) = (format!("sha256:{}", "a".repeat(64)), format!("sha256:{}", "b".repeat(64)), "sha256:c");
        let image = ImageRef::parse(&format!("cr.hf.co/acme/app@{m}")).unwrap();
        let refused = || Refused {
            code: "DENIED".into(),
            message: "manifest … is tagged arm64".into(),
            references: Some(References {
                tags: vec!["arm64".into()],
                indexes: vec![
                    IndexRef { digest: i.clone(), tags: vec!["multi".into()] },
                    IndexRef { digest: j.into(), tags: vec![] },
                ],
            }),
        };
        let head = [
            format!("cannot remove cr.hf.co/acme/app@{m}: still referenced by"),
            "  tag arm64".into(),
            format!("  index {i} (tagged multi)"),
            format!("  index {j}"),
            "remove them first:".into(),
        ];
        assert_eq!(
            Op::refused(refused().into(), &image, false).to_string(),
            [
                &head[..],
                &[
                    "  hf containers remove cr.hf.co/acme/app:arm64".into(),
                    "  hf containers remove cr.hf.co/acme/app:multi".into(),
                    format!("  hf containers remove cr.hf.co/acme/app@{i}"),
                    format!("  hf containers remove cr.hf.co/acme/app@{j}"),
                ],
            ]
            .concat()
            .join("\n")
        );
        // After `--image`: tags with `--image`, which removes a tagged index with its last tag.
        assert_eq!(
            Op::refused(refused().into(), &image, true).to_string(),
            [
                &head[..],
                &[
                    "  hf containers remove cr.hf.co/acme/app:arm64 --image".into(),
                    "  hf containers remove cr.hf.co/acme/app:multi --image".into(),
                    format!("  hf containers remove cr.hf.co/acme/app@{j}"),
                ],
            ]
            .concat()
            .join("\n")
        );

        let message = format!("manifest {m} does not exist");
        let refused = Refused { code: "MANIFEST_UNKNOWN".into(), message, references: None };
        let err = Op::refused(refused.into(), &image, false);
        assert_eq!(err.to_string(), format!("cannot remove cr.hf.co/acme/app@{m}: manifest {m} does not exist"));
        assert_eq!(Op::refused(anyhow!("timeout"), &image, false).to_string(), "timeout");
    }

    #[test]
    fn remove_takes_tags_or_digests() {
        let d = format!("sha256:{}", "a".repeat(64));
        assert!(Op::removable("cr.hf.co/a/b:v1", true).is_ok());
        assert!(Op::removable(&format!("cr.hf.co/a/b@{d}"), false).is_ok());
        let refusals = [
            (format!("cr.hf.co/a/b@{d}"), true, "--image goes with tags; a digest is the image"),
            (format!("cr.hf.co/a/b:v1@{d}"), false, "remove takes a tag or a digest, not both"),
            ("cr.hf.co/a/b".into(), false, "remove takes <registry>/<namespace>/<name>:<tag> or @<digest>"),
        ];
        for (image, with_image, refusal) in refusals {
            let err = Op::removable(&image, with_image).unwrap_err().to_string();
            assert!(err.ends_with(refusal), "{image}: {err}");
        }
    }

    const MANIFEST: &str = r#"{"schemaVersion":2}"#;
    const REFERENCED: &str =
        r#"{"errors":[{"code":"DENIED","message":"manifest is tagged b","detail":{"tags":["b"]}}]}"#;

    /// Removes `images` (`:<tag>` or `@<digest>`) from a loopback registry where tag `v1` points to
    /// `MANIFEST` and removing a digest answers `status` with `body`; returns what `remove` prints,
    /// the registry as `<registry>`, and the references removed.
    async fn removing(
        images: &[&str],
        with_image: bool,
        status: u16,
        body: &'static str,
    ) -> (serde_json::Value, Vec<String>) {
        use axum::extract::Path;
        use axum::http::StatusCode;
        use axum::routing::get;
        use std::sync::Mutex;

        let removed = Arc::new(Mutex::new(Vec::new()));
        let log = removed.clone();
        let route = get(|Path((_, _, r)): Path<(String, String, String)>| async move {
            match r.as_str() {
                "v1" => (StatusCode::OK, MANIFEST),
                _ => (StatusCode::NOT_FOUND, ""),
            }
        })
        .delete(move |Path((_, _, r)): Path<(String, String, String)>| async move {
            log.lock().unwrap().push(r.clone());
            match r.starts_with("sha256:") {
                true => (StatusCode::from_u16(status).unwrap(), body),
                false => (StatusCode::ACCEPTED, ""),
            }
        });
        let app = axum::Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route("/v2/{ns}/{name}/manifests/{reference}", route);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let images: Vec<_> = images.iter().map(|i| ImageRef::parse(&format!("{addr}/acme/app{i}")).unwrap()).collect();
        let printed = json!(Op::remove_all(&images, None, with_image).await).to_string();
        let printed = serde_json::from_str(&printed.replace(&addr.to_string(), "<registry>")).unwrap();
        let removed = removed.lock().unwrap().clone();
        (printed, removed)
    }

    #[tokio::test]
    async fn removes_a_tag_and_with_image_its_image_unless_referenced() {
        let d = crate::oci::sha256(MANIFEST.as_bytes());
        let removed = |kept: serde_json::Value| json!([{"image": "<registry>/acme/app:v1", "digest": d, "kept": kept}]);
        let (printed, calls) = removing(&[":v1"], false, 500, "").await;
        assert_eq!((printed, calls), (removed(json!(null)), vec!["v1".to_string()]));

        let (printed, calls) = removing(&[":v1"], true, 202, "").await;
        assert_eq!((printed, calls), (removed(json!(null)), vec!["v1".to_string(), d.clone()]));

        // Already gone counts as removed.
        let gone = r#"{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}"#;
        assert_eq!(removing(&[":v1"], true, 404, gone).await.0, removed(json!(null)));

        // Still referenced: the tag is gone, the image stays, and why.
        let (printed, calls) = removing(&[":v1"], true, 409, REFERENCED).await;
        let kept = format!(
            "cannot remove <registry>/acme/app@{d}: still referenced by\n  tag b\nremove them first:\n  \
             hf containers remove <registry>/acme/app:b --image"
        );
        assert_eq!((printed, calls), (removed(json!(kept)), vec!["v1".to_string(), d.clone()]));

        // Any other failure fails, saying the tag is removed.
        let denied = r#"{"errors":[{"code":"DENIED","message":"requested access to the resource is denied"}]}"#;
        for (status, body) in [(403, denied), (500, "boom")] {
            let (printed, _) = removing(&[":v1"], true, status, body).await;
            let err = printed[0]["error"].as_str().unwrap();
            assert!(err.starts_with("removed tag <registry>/acme/app:v1, but could not remove its image: "), "{err}");
        }
    }

    #[tokio::test]
    async fn removes_each_reference_in_order_past_failures() {
        let d = crate::oci::sha256(MANIFEST.as_bytes());
        let (printed, calls) = removing(&[":v2", &format!("@{d}"), ":v1"], false, 409, REFERENCED).await;
        assert_eq!(
            printed,
            json!([
                {"image": "<registry>/acme/app:v2", "error": "<registry>/acme/app:v2 not found"},
                {"image": format!("<registry>/acme/app@{d}"), "error": format!(
                    "cannot remove <registry>/acme/app@{d}: still referenced by\n  tag b\nremove them first:\n  \
                     hf containers remove <registry>/acme/app:b"
                )},
                {"image": "<registry>/acme/app:v1", "digest": d, "kept": null},
            ])
        );
        assert_eq!(calls, [d.as_str(), "v1"]);
    }

    /// `HF_CONTAINER_HOSTLESS=1` reads the token and the login from the environment and never stops.
    /// Setting variables here would race the other tests: this test runs itself again in a child process.
    #[tokio::test]
    async fn a_hostless_helper_reads_the_environment() {
        let name = "op::tests::a_hostless_helper_reads_the_environment";
        if std::env::var("HF_CONTAINER_HOSTLESS").is_ok() {
            let mut host = HostLink::attach();
            assert!(matches!(host, HostLink::Hostless));
            assert_eq!(host.token().await.unwrap().as_deref(), Some("hf_env"));
            assert_eq!(host.login().await.unwrap().unwrap().username(), "octo");
            let stopped = tokio::time::timeout(std::time::Duration::from_millis(50), host.stopped()).await;
            assert!(stopped.is_err(), "a hostless helper stopped");
            return;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--quiet"])
            .env("HF_CONTAINER_HOSTLESS", "1")
            .env("HF_TOKEN", "hf_env")
            .env("HF_CONTAINER_SOURCE_LOGIN", r#"{"username":"octo","password":"s3cr3t"}"#)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&child.stdout);
        assert!(child.status.success() && stdout.contains("1 passed"), "{stdout}");
    }
}
