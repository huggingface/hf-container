//! Pull: layers come straight from Xet (only chunks not already cached), into containerd's content
//! store where Docker reads images, and are unpacked in order as they land (plain tar layers need
//! no decompression). `Target::Layout` writes an OCI layout instead.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::{Context, bail};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use tokio::io::AsyncReadExt;

use crate::containerd::Containerd;
use crate::oci::{self, Descriptor, Index, Manifest, Platform, chain_ids, diff_ids, is_index};
use crate::progress::{self, Bar, Layer, Meter};
use crate::reference::ImageRef;
use crate::registry::{BlobInfo, Registry};
use crate::util::{self, xet_stream};
use crate::xet::{Downloader, Xet};

pub struct PullOpts {
    pub image: ImageRef,
    pub token: Option<String>,
    pub platform: Platform,
    pub target: Target,
    /// Keeps a local image that holds the platform and is current, that the registry does not
    /// have, or that it cannot be asked about.
    pub if_stale: bool,
    /// `platform` is the daemon's, not one asked for: `if_stale` also keeps a local image that has
    /// no manifest for it, which Docker runs anyway.
    pub default_platform: bool,
}

/// Where a pull writes.
pub enum Target {
    Store(Containerd),
    Layout(PathBuf),
}

struct Resolved {
    top: oci::Descriptor,
    top_bytes: Bytes,
    manifest: Manifest,
    manifest_desc: oci::Descriptor,
    manifest_bytes: Bytes,
    config: Bytes,
}

/// Returns the image's digest.
pub async fn pull(opts: PullOpts) -> anyhow::Result<String> {
    let start = Instant::now();
    let registry = Registry::new(&opts.image, opts.token.clone(), false)?;
    let name = local_name(&opts.image);
    let mut lacks = false;
    if opts.if_stale
        && let Target::Store(cd) = &opts.target
    {
        let reference = opts.image.reference();
        // One attempt: when the registry doesn't answer, `run` keeps the local image without waiting
        // on retries (a pull it needs anyway retries).
        let (local, remote) = tokio::join!(cd.image(&name), registry.manifest_once(&reference));
        if let Some(local) = local? {
            let remote = remote.map(|r| r.map(|m| m.digest));
            let held = holds(cd, &local, &opts.platform);
            match verdict(&local.digest, &remote, opts.default_platform, held).await? {
                Verdict::Keep => {
                    if let Err(e) = remote {
                        tracing::warn!("{e:#}: running the local image");
                    }
                    return Ok(local.digest);
                }
                Verdict::Stale => {}
                Verdict::Lacks => lacks = true,
            }
        }
    }
    let platform = opts.platform.clone();
    let pulled = fetch_image(opts, registry, name, start).await;
    if lacks {
        return pulled.with_context(|| format!("the local image has no {platform} image, and pulling it failed"));
    }
    pulled
}

/// What `--if-stale` does with a local image.
#[derive(Debug, PartialEq)]
enum Verdict {
    Keep,
    /// The registry has another image under its name: pull.
    Stale,
    /// It lacks the platform, which Docker would pull itself (or fail to), or run another one
    /// emulated: pull.
    Lacks,
}

/// `--if-stale`'s verdict on the local image `local`, given the registry's digest for its name
/// (`None`: it has none; an error: it could not be asked). What the store holds of the platform is
/// awaited only when the digests don't settle it.
async fn verdict(
    local: &str,
    remote: &anyhow::Result<Option<String>>,
    default_platform: bool,
    held: impl Future<Output = anyhow::Result<Held>>,
) -> anyhow::Result<Verdict> {
    if let Ok(Some(digest)) = remote
        && digest != local
    {
        return Ok(Verdict::Stale);
    }
    Ok(match held.await? {
        Held::All => Verdict::Keep,
        Held::Part => Verdict::Lacks,
        // Docker runs it, with a warning, when no platform was asked for.
        Held::Unnamed if default_platform => Verdict::Keep,
        Held::Unnamed => Verdict::Lacks,
    })
}

async fn fetch_image(opts: PullOpts, registry: Arc<Registry>, name: String, start: Instant) -> anyhow::Result<String> {
    let xet = Xet::new(registry.clone())?;
    // Independent round trips, overlapped.
    let (resolved, downloader) = tokio::try_join!(resolve(&registry, &opts.image, &opts.platform), xet.downloader())?;
    let downloader = Arc::new(downloader);
    progress::image(&name, "down");
    let bar = Bar::default();
    let (meter, network) = (bar.meter(), Meter::start("network", downloader.received(), downloader.needed()));
    let written = match opts.target {
        Target::Layout(dir) => into_layout(&dir, &registry, &downloader, &bar, &opts.image, &resolved).await,
        Target::Store(cd) => into_containerd(cd, &registry, &downloader, &bar, &opts.image, &resolved).await,
    };
    meter.finish().await;
    let moved = network.finish().await;
    let local = written?;
    let (served, added) =
        (downloader.cache().served.load(Ordering::Relaxed), downloader.cache().added.load(Ordering::Relaxed));
    // Cache hits count as received, at their network size: the network share is in proportion.
    let wire =
        if served == 0 { moved.bytes } else { (moved.bytes as u128 * added as u128 / (added + served) as u128) as u64 };
    progress::summary(serde_json::json!({
        "name": name,
        "secs": start.elapsed().as_secs_f64(),
        "layers": resolved.manifest.layers.iter().map(|l| l.size).sum::<u64>(),
        "local": local,
        "cached": served,
        "wire": wire,
        "wire_exact": served == 0,
        "wire_secs": moved.secs,
    }));
    Ok(resolved.top.digest)
}

/// The content store as the local check and the index write use it: containerd's, or a fake in tests.
trait Content {
    /// A manifest or an index, `None` when it is not there.
    async fn get(&self, digest: &str) -> anyhow::Result<Option<Bytes>>;
    async fn has(&self, digest: &str) -> anyhow::Result<bool>;
    /// Writes content with `labels`; content already there keeps its own labels. Returns whether it wrote.
    async fn put(&self, digest: &str, bytes: Bytes, labels: HashMap<String, String>) -> anyhow::Result<bool>;
    /// Sets `labels` on content that is there; its other labels stay.
    async fn label(&self, digest: &str, labels: HashMap<String, String>) -> anyhow::Result<()>;
}

impl Content for Containerd {
    async fn get(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        Containerd::get(self, digest).await
    }

    async fn has(&self, digest: &str) -> anyhow::Result<bool> {
        Ok(self.info(digest).await?.is_some())
    }

    async fn put(&self, digest: &str, bytes: Bytes, labels: HashMap<String, String>) -> anyhow::Result<bool> {
        Containerd::put(self, digest, bytes, labels).await
    }

    async fn label(&self, digest: &str, labels: HashMap<String, String>) -> anyhow::Result<()> {
        Containerd::label(self, digest, labels).await
    }
}

/// What a local image holds of a platform.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Held {
    /// Its manifest, config and layers: what a pull of it writes.
    All,
    /// The image names its manifest, but some of that content is missing.
    Part,
    /// The image names no manifest for it, or does not parse.
    Unnamed,
}

/// What the local image `top` holds of `platform`.
async fn holds(
    store: &impl Content,
    top: &containerd_client::types::Descriptor,
    platform: &Platform,
) -> anyhow::Result<Held> {
    let Some(top_bytes) = store.get(&top.digest).await? else { return Ok(Held::Part) };
    let manifest_bytes = if is_index(&media_type(&top.media_type, &top_bytes)) {
        let Ok(index) = serde_json::from_slice::<Index>(&top_bytes) else { return Ok(Held::Unnamed) };
        let Some(child) = index.select(platform) else { return Ok(Held::Unnamed) };
        match store.get(&child.digest).await? {
            Some(b) => b,
            None => return Ok(Held::Part),
        }
    } else {
        top_bytes
    };
    let Ok(manifest) = serde_json::from_slice::<Manifest>(&manifest_bytes) else { return Ok(Held::Unnamed) };
    let blobs = std::iter::once(&manifest.config).chain(&manifest.layers).map(|d| store.has(&d.digest));
    let all = futures::future::try_join_all(blobs).await?.into_iter().all(|h| h);
    Ok(if all { Held::All } else { Held::Part })
}

/// An index's GC labels: each child as `m.<its position>`, local or not, so a platform pulled later
/// is kept too. containerd's own pull numbers image manifests and nested indexes apart; GC follows
/// any `gc.ref.content` key, so only distinct keys matter.
fn index_labels(index: &Index) -> HashMap<String, String> {
    let children = index.manifests.iter().enumerate();
    children.map(|(i, m)| (format!("containerd.io/gc.ref.content.m.{i}"), m.digest.clone())).collect()
}

/// Writes the index `digest` referencing all its children, also over an index already local, which an
/// earlier pull may have labelled for its own platform only.
async fn put_index(store: &impl Content, digest: &str, bytes: Bytes, index: &Index) -> anyhow::Result<()> {
    let labels = index_labels(index);
    if !store.put(digest, bytes, labels.clone()).await? {
        store.label(digest, labels).await?;
    }
    Ok(())
}

pub fn local_name(image: &ImageRef) -> String {
    match &image.digest {
        Some(d) if image.tag.is_none() => format!("{}/{}@{d}", image.registry, image.repo),
        _ => image.tagged(),
    }
}

async fn resolve(registry: &Registry, image: &ImageRef, platform: &Platform) -> anyhow::Result<Resolved> {
    let top = registry.manifest(&image.reference()).await?.with_context(|| format!("{image} not found"))?;
    let top_type = media_type(&top.media_type, &top.bytes);
    let top_desc = Descriptor::new(&top_type, &top.digest, top.bytes.len() as u64);
    let (manifest_desc, manifest_bytes) = if is_index(&top_type) {
        let index: Index = serde_json::from_slice(&top.bytes).context("invalid image index")?;
        let child = index.select(platform).with_context(|| {
            format!("{image} has no {platform} image (it has {}); pick one with --platform", index.platforms())
        })?;
        let m =
            registry.manifest(&child.digest).await?.with_context(|| format!("manifest {} not found", child.digest))?;
        (child.clone(), m.bytes)
    } else {
        (top_desc.clone(), top.bytes.clone())
    };
    let manifest: Manifest = serde_json::from_slice(&manifest_bytes).context("invalid image manifest")?;
    let config = registry.fetch_blob(&manifest.config.digest).await?;
    Ok(Resolved { top: top_desc, top_bytes: top.bytes, manifest, manifest_desc, manifest_bytes, config })
}

/// The header's media type, else the document's own `mediaType` (or its shape).
fn media_type(header: &str, bytes: &[u8]) -> String {
    if !header.is_empty() && header != "application/octet-stream" {
        return header.to_string();
    }
    let v: serde_json::Value = serde_json::from_slice(bytes).unwrap_or_default();
    match v["mediaType"].as_str() {
        Some(m) => m.to_string(),
        None if v.get("manifests").is_some() => oci::OCI_INDEX.into(),
        None => oci::OCI_MANIFEST.into(),
    }
}

/// The registry's `HEAD` of a layer.
async fn layer_info(registry: &Registry, layer: &Descriptor) -> anyhow::Result<BlobInfo> {
    registry.blob(&layer.digest).await?.with_context(|| format!("layer {} is missing", layer.digest))
}

/// A layer's bytes: from Xet when the registry stores it there, else from the registry.
async fn layer_stream(
    registry: &Registry,
    downloader: &Downloader,
    layer: &Descriptor,
    info: BlobInfo,
) -> anyhow::Result<futures::stream::BoxStream<'static, anyhow::Result<Bytes>>> {
    match info.xet_hash {
        Some(h) => Ok(xet_stream(downloader.stream(&h, layer.size).await?).boxed()),
        None => {
            let resp = registry.download(&layer.digest).await?;
            Ok(resp.bytes_stream().map(|r| r.map_err(anyhow::Error::from)).boxed())
        }
    }
}

async fn into_containerd(
    cd: Containerd,
    registry: &Arc<Registry>,
    downloader: &Arc<Downloader>,
    bar: &Bar,
    image: &ImageRef,
    r: &Resolved,
) -> anyhow::Result<u64> {
    let cd = Arc::new(cd.leased().await?);
    let result = write_image(&cd, registry, downloader, bar, image, r).await;
    cd.release().await;
    result
}

async fn write_image(
    cd: &Arc<Containerd>,
    registry: &Arc<Registry>,
    downloader: &Arc<Downloader>,
    bar: &Bar,
    image: &ImageRef,
    r: &Resolved,
) -> anyhow::Result<u64> {
    let diffs = diff_ids(&r.config)?;
    if diffs.len() != r.manifest.layers.len() {
        bail!("the config lists {} layers, the manifest {}", diffs.len(), r.manifest.layers.len());
    }
    let chains = chain_ids(&diffs);
    let source = (format!("containerd.io/distribution.source.{}", image.registry), image.repo.clone());
    let permits = Arc::new(tokio::sync::Semaphore::new(util::concurrency()));
    // A snapshotter that rebases unpacks each layer as it lands, on nothing; others, in chain order.
    let rebase = cd.rebases().await.unwrap_or_else(|e| {
        tracing::warn!("{e:#}: unpacking layers one at a time");
        false
    });
    let unpacks = Arc::new(tokio::sync::Semaphore::new(util::concurrency()));

    let progress: Vec<_> = r.manifest.layers.iter().map(|l| Arc::new(bar.layer(&l.digest, l.size))).collect();

    // Each layer resolves to whether it was fetched, and the key of the snapshot it was unpacked into.
    let mut layers = Vec::new();
    for (i, ((layer, diff), chain)) in r.manifest.layers.iter().zip(&diffs).zip(&chains).enumerate() {
        let (cd, registry, downloader) = (cd.clone(), registry.clone(), downloader.clone());
        let (permits, unpacks, p) = (permits.clone(), unpacks.clone(), progress[i].clone());
        let (layer, diff, chain, source) = (layer.clone(), diff.clone(), chain.clone(), source.clone());
        layers.push(tokio::spawn(async move {
            let mut labels = HashMap::from([source]);
            if layer.digest != diff {
                labels.insert("containerd.io/uncompressed".into(), diff.clone());
            }
            let fetched = fetch(&cd, &registry, &downloader, &permits, &layer, labels, &p).await?;
            if !rebase || cd.snapshot_exists(&chain).await? {
                return anyhow::Ok((fetched, None));
            }
            let _permit = unpacks.acquire_owned().await?;
            p.state("extracting");
            let started = Instant::now();
            let key = cd.apply(&(&layer).into(), &diff, &chain, None, i > 0).await?;
            tracing::debug!(layer = %layer.digest, secs = started.elapsed().as_secs_f64(), "unpacked");
            p.state("done");
            Ok((fetched, Some(key)))
        }));
    }
    // Committed, or unpacked, in chain order.
    let mut local = 0;
    let mut keys = Vec::new();
    let mut result = Ok(());
    for (i, (task, layer)) in layers.into_iter().zip(&r.manifest.layers).enumerate() {
        let done = task.await.map_err(anyhow::Error::from).and_then(|r| r);
        if let Ok((_, Some(key))) = &done {
            keys.push(key.clone());
        }
        if result.is_err() {
            continue;
        }
        let parent = i.checked_sub(1).map(|p| chains[p].as_str());
        result = async {
            let (f, key) = done?;
            if !f {
                local += layer.size;
            }
            match key {
                Some(key) => {
                    cd.commit(&key, &chains[i], parent).await?;
                }
                None if cd.snapshot_exists(&chains[i]).await? => progress[i].state(if f { "done" } else { "local" }),
                None => {
                    progress[i].state("extracting");
                    cd.unpack(&layer.into(), &diffs[i], &chains[i], parent).await?;
                    progress[i].state("done");
                }
            }
            anyhow::Ok(())
        }
        .await;
    }
    if result.is_err() {
        for key in &keys {
            cd.remove_snapshot(key).await;
        }
    }
    result?;

    let sn_label = format!("containerd.io/gc.ref.snapshot.{}", cd.snapshotter);
    let mut labels = HashMap::from([source.clone()]);
    if let Some(top) = chains.last() {
        labels.insert(sn_label, top.clone());
    }
    cd.put(&r.manifest.config.digest, r.config.clone(), labels).await?;
    let mut labels = HashMap::from([
        ("containerd.io/gc.ref.content.config".to_string(), r.manifest.config.digest.clone()),
        source.clone(),
    ]);
    for (i, l) in r.manifest.layers.iter().enumerate() {
        labels.insert(format!("containerd.io/gc.ref.content.l.{i}"), l.digest.clone());
    }
    cd.put(&r.manifest_desc.digest, r.manifest_bytes.clone(), labels).await?;
    if r.top.digest != r.manifest_desc.digest {
        let index: Index = serde_json::from_slice(&r.top_bytes).context("invalid image index")?;
        put_index(cd.as_ref(), &r.top.digest, r.top_bytes.clone(), &index).await?;
    }
    cd.put_image(&local_name(image), (&r.top).into()).await?;
    Ok(local)
}

/// Writes a layer into the content store unless it is there; returns whether it was fetched.
async fn fetch(
    cd: &Containerd,
    registry: &Registry,
    downloader: &Downloader,
    permits: &tokio::sync::Semaphore,
    layer: &Descriptor,
    labels: HashMap<String, String>,
    progress: &Arc<Layer>,
) -> anyhow::Result<bool> {
    if cd.info(&layer.digest).await?.is_some() {
        progress.add(layer.size);
        return Ok(false);
    }
    let _permit = permits.acquire().await?;
    progress.state("downloading");
    let started = Instant::now();
    let info = layer_info(registry, layer).await?;
    let counted = progress.clone();
    let stream =
        layer_stream(registry, downloader, layer, info).await?.inspect_ok(move |b| counted.add(b.len() as u64));
    cd.write(&layer.digest, layer.size, labels, stream).await?;
    tracing::debug!(layer = %layer.digest, size = layer.size, secs = started.elapsed().as_secs_f64(), "fetched");
    progress.state("downloaded");
    Ok(true)
}

async fn into_layout(
    dir: &Path,
    registry: &Arc<Registry>,
    downloader: &Arc<Downloader>,
    bar: &Bar,
    image: &ImageRef,
    r: &Resolved,
) -> anyhow::Result<u64> {
    let blobs = dir.join("blobs").join("sha256");
    tokio::fs::create_dir_all(&blobs).await?;
    let path = |digest: &str| blobs.join(digest.trim_start_matches("sha256:"));
    let mut local = 0;
    // A blob listed twice (e.g. the empty layer) is written once: concurrent writers race on the rename.
    let mut seen = HashSet::new();
    let layers: Vec<_> = r
        .manifest
        .layers
        .iter()
        .filter(|l| seen.insert(l.digest.as_str()))
        .map(|l| (l.clone(), bar.layer(&l.digest, l.size)))
        .collect();
    let mut tasks = futures::stream::iter(layers.into_iter().map(|(layer, progress)| {
        let (registry, downloader, target) = (registry.clone(), downloader.clone(), path(&layer.digest));
        async move {
            if tokio::fs::try_exists(&target).await? {
                progress.add(layer.size);
                progress.state("local");
                return anyhow::Ok(layer.size);
            }
            progress.state("downloading");
            let info = layer_info(&registry, &layer).await?;
            let partial = target.with_extension("partial");
            let fetched = async {
                match info.xet_hash {
                    Some(h) => downloader.to_file(&h, layer.size, &partial).await?,
                    None => {
                        let mut out = tokio::fs::File::create(&partial).await?;
                        let mut s = registry.download(&layer.digest).await?.bytes_stream();
                        while let Some(b) = s.next().await {
                            tokio::io::AsyncWriteExt::write_all(&mut out, &b?).await?;
                        }
                    }
                }
                if file_digest(&partial).await? != layer.digest {
                    bail!("layer {} does not match its digest", layer.digest);
                }
                anyhow::Ok(())
            }
            .await;
            if let Err(e) = fetched {
                let _ = tokio::fs::remove_file(&partial).await;
                return Err(e);
            }
            tokio::fs::rename(&partial, &target).await?;
            progress.add(layer.size);
            progress.state("done");
            Ok(0)
        }
    }))
    .buffer_unordered(util::concurrency());
    while let Some(done) = tasks.next().await {
        local += done?;
    }
    tokio::fs::write(path(&r.manifest.config.digest), &r.config).await?;
    tokio::fs::write(path(&r.manifest_desc.digest), &r.manifest_bytes).await?;
    tokio::fs::write(path(&r.top.digest), &r.top_bytes).await?;
    let mut top = r.top.clone();
    top.annotations = Some([("org.opencontainers.image.ref.name".to_string(), image.tag_or_latest())].into());
    let index = serde_json::json!({ "schemaVersion": 2, "mediaType": oci::OCI_INDEX, "manifests": [top] });
    tokio::fs::write(dir.join("index.json"), serde_json::to_vec_pretty(&index)?).await?;
    tokio::fs::write(dir.join("oci-layout"), br#"{"imageLayoutVersion":"1.0.0"}"#).await?;
    Ok(local)
}

async fn file_digest(path: &Path) -> anyhow::Result<String> {
    use sha2::{Digest as _, Sha256};
    let mut f = tokio::fs::File::open(path).await?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 4 << 20];
    loop {
        let n = f.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::{StatusCode, Uri, header};
    use axum::response::IntoResponse;

    use super::*;
    use crate::oci::{OCI_CONFIG, OCI_INDEX, OCI_LAYER_TAR, OCI_MANIFEST, sha256};

    type Files = HashMap<String, (&'static str, Vec<u8>)>;

    /// An anonymous Xet registry on loopback serving `files` by path; returns `<it>/acme/app:latest`.
    async fn registry(files: Files) -> ImageRef {
        let files = Arc::new(files);
        let answer = move |uri: Uri| async move {
            match uri.path() {
                "/v2/" => StatusCode::OK.into_response(),
                p if p.ends_with("/_hf/xet-token") => {
                    let token =
                        serde_json::json!({"casUrl": "http://127.0.0.1:9", "accessToken": "x", "exp": 4102444800u64});
                    ([(header::CONTENT_TYPE, "application/json")], token.to_string()).into_response()
                }
                p => match files.get(p) {
                    Some((media_type, body)) => ([(header::CONTENT_TYPE, *media_type)], body.clone()).into_response(),
                    None => StatusCode::NOT_FOUND.into_response(),
                },
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, Router::new().fallback(answer)).await.unwrap() });
        ImageRef::parse(&format!("{addr}/acme/app:latest")).unwrap()
    }

    /// Pulls `image` into the layout `out`.
    async fn pull_into(image: ImageRef, out: &Path) -> anyhow::Result<String> {
        let platform = Platform::parse("linux/arm64")?;
        let target = Target::Layout(out.into());
        pull(PullOpts { image, token: None, platform, target, if_stale: false, default_platform: false }).await
    }

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("pull-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn json(v: serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(&v).unwrap()
    }

    /// An in-memory content store: like containerd's, a write of content already there keeps its labels.
    #[derive(Default)]
    struct Fake(std::sync::Mutex<HashMap<String, (Bytes, Labels)>>);

    type Labels = HashMap<String, String>;

    impl Fake {
        fn with(blobs: impl IntoIterator<Item = Bytes>) -> Self {
            Self(std::sync::Mutex::new(blobs.into_iter().map(|b| (sha256(&b), (b, HashMap::new()))).collect()))
        }

        fn remove(&self, digest: &str) {
            self.0.lock().unwrap().remove(digest);
        }

        fn labels(&self, digest: &str) -> HashMap<String, String> {
            self.0.lock().unwrap()[digest].1.clone()
        }
    }

    impl Content for Fake {
        async fn get(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
            Ok(self.0.lock().unwrap().get(digest).map(|(b, _)| b.clone()))
        }

        async fn has(&self, digest: &str) -> anyhow::Result<bool> {
            Ok(self.0.lock().unwrap().contains_key(digest))
        }

        async fn put(&self, digest: &str, bytes: Bytes, labels: HashMap<String, String>) -> anyhow::Result<bool> {
            let mut blobs = self.0.lock().unwrap();
            if blobs.contains_key(digest) {
                return Ok(false);
            }
            blobs.insert(digest.into(), (bytes, labels));
            Ok(true)
        }

        async fn label(&self, digest: &str, labels: HashMap<String, String>) -> anyhow::Result<()> {
            let mut blobs = self.0.lock().unwrap();
            blobs.get_mut(digest).context("no such content")?.1.extend(labels);
            Ok(())
        }
    }

    /// An image manifest with one layer, and its config and layer.
    fn image(arch: &str) -> (Bytes, [Bytes; 2]) {
        let layer = Bytes::from(format!("layer {arch}"));
        let config = Bytes::from(json(
            serde_json::json!({"os": "linux", "architecture": arch, "rootfs": {"type": "layers", "diff_ids": [sha256(&layer)]}}),
        ));
        let manifest = Bytes::from(json(serde_json::json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": {"mediaType": OCI_CONFIG, "digest": sha256(&config), "size": config.len()},
            "layers": [{"mediaType": OCI_LAYER_TAR, "digest": sha256(&layer), "size": layer.len()}],
        })));
        (manifest, [config, layer])
    }

    fn index_of(children: &[(&str, &Bytes)]) -> Bytes {
        let manifests: Vec<_> = children
            .iter()
            .map(|(arch, m)| serde_json::json!({"mediaType": OCI_MANIFEST, "digest": sha256(m), "size": m.len(), "platform": {"os": "linux", "architecture": arch}}))
            .collect();
        Bytes::from(json(serde_json::json!({"schemaVersion": 2, "mediaType": OCI_INDEX, "manifests": manifests})))
    }

    fn descriptor(media_type: &str, bytes: &Bytes) -> containerd_client::types::Descriptor {
        (&Descriptor::new(media_type, &sha256(bytes), bytes.len() as u64)).into()
    }

    #[tokio::test]
    async fn what_a_local_image_holds_of_a_platform() {
        let (arm, [config, layer]) = image("arm64");
        let (amd, _) = image("amd64");
        let index = index_of(&[("amd64", &amd), ("arm64", &arm)]);
        // The index, and the arm64 image alone: as after a pull for linux/arm64.
        let store = Fake::with([index.clone(), arm.clone(), config, layer.clone()]);
        let top = descriptor(OCI_INDEX, &index);
        let platform = |p: &str| Platform::parse(p).unwrap();
        assert_eq!(holds(&store, &top, &platform("linux/arm64")).await.unwrap(), Held::All);
        assert_eq!(holds(&store, &top, &platform("linux/amd64")).await.unwrap(), Held::Part);
        assert_eq!(holds(&store, &top, &platform("linux/s390x")).await.unwrap(), Held::Unnamed);
        // A single-platform image is its own manifest, whatever the platform.
        let single = descriptor(OCI_MANIFEST, &arm);
        assert_eq!(holds(&store, &single, &platform("linux/amd64")).await.unwrap(), Held::All);
        let garbled = Bytes::from_static(b"{");
        let garbled_store = Fake::with([garbled.clone()]);
        let garbled_top = descriptor(OCI_INDEX, &garbled);
        assert_eq!(holds(&garbled_store, &garbled_top, &platform("linux/arm64")).await.unwrap(), Held::Unnamed);

        store.remove(&sha256(&layer));
        assert_eq!(holds(&store, &top, &platform("linux/arm64")).await.unwrap(), Held::Part);
        store.remove(&sha256(&index));
        assert_eq!(holds(&store, &top, &platform("linux/arm64")).await.unwrap(), Held::Part);
    }

    #[tokio::test]
    async fn if_stale_keeps_a_current_local_image_that_holds_the_platform() {
        let local = "sha256:local";
        let remote = |r: &str| match r {
            "same" => Ok(Some(local.to_string())),
            "absent" => Ok(None),
            _ => Err(anyhow::anyhow!("unreachable")),
        };
        use {Held::*, Verdict::*};
        // The registry's answer, what the store holds, whether the platform is the default: the verdict.
        let cases = [
            ("same", All, false, Keep),
            ("same", All, true, Keep),
            ("same", Part, true, Lacks),
            ("same", Unnamed, true, Keep),
            ("same", Unnamed, false, Lacks),
            ("absent", All, false, Keep),
            ("absent", Part, true, Lacks),
            ("absent", Unnamed, true, Keep),
            ("absent", Unnamed, false, Lacks),
            ("down", All, false, Keep),
            ("down", Part, true, Lacks),
            ("down", Unnamed, true, Keep),
            ("down", Unnamed, false, Lacks),
        ];
        for (answer, held, default, want) in cases {
            let got = verdict(local, &remote(answer), default, async { Ok(held) }).await.unwrap();
            assert_eq!(got, want, "{answer} {held:?} default={default}");
        }
        // Another digest settles it: the store is not asked.
        for default in [false, true] {
            let other = Ok(Some("sha256:other".to_string()));
            let got = verdict(local, &other, default, async { bail!("asked") }).await.unwrap();
            assert_eq!(got, Stale);
        }
    }

    #[tokio::test]
    async fn an_index_labelled_for_one_platform_ends_up_referencing_every_child() {
        let (arm, _) = image("arm64");
        let (amd, _) = image("amd64");
        let bytes = index_of(&[("amd64", &amd), ("arm64", &arm)]);
        let (digest, index) = (sha256(&bytes), serde_json::from_slice::<Index>(&bytes).unwrap());
        let fresh = Fake::default();
        put_index(&fresh, &digest, bytes.clone(), &index).await.unwrap();
        assert_eq!(fresh.labels(&digest), index_labels(&index));
        // As 0.6.0 left it after a pull for linux/arm64: one label, numbered from the platforms pulled.
        let local = Fake::default();
        let earlier = HashMap::from([("containerd.io/gc.ref.content.m.0".to_string(), sha256(&arm))]);
        assert!(local.put(&digest, bytes.clone(), earlier).await.unwrap());
        put_index(&local, &digest, bytes, &index).await.unwrap();
        assert_eq!(local.labels(&digest), index_labels(&index));
    }

    #[test]
    fn an_index_references_every_child_by_position() {
        let (arm, _) = image("arm64");
        let (amd, _) = image("amd64");
        let index: Index = serde_json::from_slice(&index_of(&[("amd64", &amd), ("arm64", &arm)])).unwrap();
        let labels = index_labels(&index);
        assert_eq!(
            labels,
            HashMap::from([
                ("containerd.io/gc.ref.content.m.0".to_string(), sha256(&amd)),
                ("containerd.io/gc.ref.content.m.1".to_string(), sha256(&arm)),
            ])
        );
    }

    #[tokio::test]
    async fn a_digest_that_is_a_path_writes_nothing() {
        let root = temp_dir();
        let child = serde_json::json!({"mediaType": OCI_MANIFEST, "digest": "../../../escaped", "size": 2, "platform": {"os": "linux", "architecture": "arm64"}});
        let index = json(serde_json::json!({"schemaVersion": 2, "mediaType": OCI_INDEX, "manifests": [child]}));
        let image = registry(Files::from([("/v2/acme/app/manifests/latest".into(), (OCI_INDEX, index))])).await;
        let err = pull_into(image, &root.join("out")).await.unwrap_err();
        assert!(format!("{err:#}").contains("invalid digest"), "{err:#}");
        assert!(!root.join("escaped").exists() && !root.join("escaped.partial").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_layer_that_does_not_match_its_digest_leaves_no_file() {
        let root = temp_dir();
        let config = json(
            serde_json::json!({"os": "linux", "architecture": "arm64", "rootfs": {"type": "layers", "diff_ids": [sha256(b"layer")]}}),
        );
        let (config_digest, layer_digest) = (sha256(&config), sha256(b"layer"));
        let manifest = json(serde_json::json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": {"mediaType": OCI_CONFIG, "digest": config_digest, "size": config.len()},
            "layers": [{"mediaType": OCI_LAYER_TAR, "digest": layer_digest, "size": 5}],
        }));
        let image = registry(Files::from([
            ("/v2/acme/app/manifests/latest".into(), (OCI_MANIFEST, manifest)),
            (format!("/v2/acme/app/blobs/{config_digest}"), ("application/octet-stream", config.clone())),
            (format!("/v2/acme/app/blobs/{layer_digest}"), ("application/octet-stream", b"other".to_vec())),
        ]))
        .await;
        let out = root.join("out");
        let err = pull_into(image, &out).await.unwrap_err();
        assert!(err.to_string().contains("does not match its digest"), "{err:#}");
        let left: Vec<_> =
            std::fs::read_dir(out.join("blobs/sha256")).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert!(left.is_empty(), "{left:?}");
        std::fs::remove_dir_all(root).unwrap();
    }
}
