//! Push an image already built: layers are stored as their uncompressed tar (digest = diff_id), so
//! Xet deduplicates them chunk by chunk. A layer the registry already has (probed by diff_id) is
//! never read; a new one is decompressed once and only its new chunks are uploaded. With
//! `preserve_digests`, blobs and manifests are pushed byte for byte instead. The image is read from
//! the daemon's store, an OCI layout, or another registry (`hf container copy`). A remote blob whose body
//! breaks off while it streams starts over from its first byte, a few times.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex, OnceCell, Semaphore, mpsc};

use crate::auth::Login;
use crate::containerd::{Containerd, Store};
use crate::oci::{self, Compression, Descriptor, Index, Manifest, diff_ids, is_index, sha256};
use crate::progress::{self, Bar, Layer};
use crate::reference::ImageRef;
use crate::registry::{Registration, Registry};
use crate::util;
use crate::xet::{FileUpload, Uploaded, Uploader, Xet};

const DECODE_CHUNK: usize = 4 << 20;

pub struct PushOpts {
    pub image: ImageRef,
    pub token: Option<String>,
    pub from: Origin,
    /// Pushes blobs and manifests as stored (same digests as `docker push`), without tar conversion.
    pub preserve_digests: bool,
}

/// The image to push: in a daemon's store, an OCI layout, or another registry (with what `docker
/// login` saved for it, if anything).
pub enum Origin {
    Store { store: Store, name: String },
    Layout(PathBuf),
    Registry(ImageRef, Option<Login>),
}

/// Where the image to push is read from.
#[async_trait]
pub trait Source: Send + Sync {
    /// The image's top manifest: its media type, digest and bytes.
    async fn top(&self) -> anyhow::Result<(String, String, Bytes)>;
    /// A manifest, checked against its digest. A local store returns `None` for one it lacks (it
    /// holds the platforms that were pulled); a registry fails instead.
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>>;
    /// A blob's bytes as the source has them, unchecked: read them with [`Source::read`].
    async fn open(&self, digest: &str, size: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>>;
    /// A blob's bytes, `size` of them by its descriptor, checked as they stream: the stream fails
    /// once over `size`, and at its end unless they match. Consumers read it to its end.
    async fn read(&self, digest: &str, size: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
        Ok(verified(digest, size, self.open(digest, size).await?).boxed())
    }
    /// A blob read into memory (a config): at most [`MAX_IN_MEMORY`] bytes.
    async fn read_all(&self, digest: &str, size: u64) -> anyhow::Result<Bytes> {
        if size > MAX_IN_MEMORY {
            bail!("blob {digest} is {size} bytes, over the {MAX_IN_MEMORY} read into memory");
        }
        restarted(None, || async move { collect(self.read(digest, size).await?).await }).await
    }
}

/// The largest blob read into memory: image configs are kilobytes.
const MAX_IN_MEMORY: u64 = 64 << 20;

/// Attempts at a blob whose remote body breaks off: each starts it over with a new `GET`.
const ATTEMPTS: u32 = 4;
/// The wait before a blob starts over, doubled each time.
const BACKOFF: Duration = if cfg!(test) { Duration::from_millis(10) } else { Duration::from_secs(1) };
/// A remote body that sends nothing for this long has broken off.
const STALL: Duration = if cfg!(test) { Duration::from_millis(500) } else { Duration::from_secs(60) };

/// A remote blob's body that broke off as it streamed: the connection dropped, a read failed, or
/// nothing came for [`STALL`]. Started over, the blob may well come whole.
#[derive(Debug)]
struct Broken {
    digest: String,
    cause: String,
}

impl std::fmt::Display for Broken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "blob {}: the download broke off: {}", self.digest, self.cause)
    }
}

impl std::error::Error for Broken {}

/// `attempt`'s result, attempted again while a remote body breaks off, [`ATTEMPTS`] times at most:
/// each attempt reads the blob from its start, and first takes back what the last one counted on
/// `progress`. Every other error is final: the request itself was retried already.
async fn restarted<T, F, Fut>(progress: Option<&Layer>, mut attempt: F) -> anyhow::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    let mut backoff = BACKOFF;
    for n in 1..ATTEMPTS {
        match attempt().await {
            Err(e) if e.chain().any(|c| c.is::<Broken>()) => {
                tracing::warn!("{e:#}; starting it over in {backoff:?} (attempt {} of {ATTEMPTS})", n + 1);
                if let Some(p) = progress {
                    p.restart();
                }
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            result => return result,
        }
    }
    attempt().await
}

/// A stream's bytes.
async fn collect(mut s: BoxStream<'static, anyhow::Result<Bytes>>) -> anyhow::Result<Bytes> {
    let mut out = Vec::new();
    while let Some(b) = s.next().await {
        out.extend_from_slice(&b?);
    }
    Ok(out.into())
}

struct LocalImage {
    cd: Containerd,
    name: String,
}

#[async_trait]
impl Source for LocalImage {
    async fn top(&self) -> anyhow::Result<(String, String, Bytes)> {
        let d = self.cd.image(&self.name).await?.with_context(|| format!("no local image {}", self.name))?;
        let bytes = self.manifest(&d.digest).await?.with_context(|| format!("manifest {} is missing", d.digest))?;
        Ok((d.media_type, d.digest, bytes))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        if self.cd.info(digest).await?.is_none() {
            return Ok(None);
        }
        checked(digest, collect(self.cd.read(digest).await?.boxed()).await?).map(Some)
    }
    async fn open(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
        Ok(self.cd.read(digest).await?.boxed())
    }
}

struct Layout {
    dir: PathBuf,
}

impl Layout {
    fn path(&self, digest: &str) -> PathBuf {
        self.dir.join("blobs").join("sha256").join(digest.trim_start_matches("sha256:"))
    }
}

#[async_trait]
impl Source for Layout {
    async fn top(&self) -> anyhow::Result<(String, String, Bytes)> {
        let index: Index = serde_json::from_slice(&tokio::fs::read(self.dir.join("index.json")).await?)?;
        let d = index.manifests.first().context("empty OCI layout")?;
        let bytes = self.manifest(&d.digest).await?.with_context(|| format!("manifest {} is missing", d.digest))?;
        Ok((d.media_type.clone(), d.digest.clone(), bytes))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        if !tokio::fs::try_exists(self.path(digest)).await? {
            return Ok(None);
        }
        let path = self.path(digest);
        let bytes = tokio::fs::read(&path).await.with_context(|| format!("manifest {digest} at {}", path.display()))?;
        checked(digest, bytes.into()).map(Some)
    }
    async fn open(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
        let f = tokio::fs::File::open(self.path(digest)).await.with_context(|| format!("blob {digest} is missing"))?;
        let s = tokio_util_stream(f);
        Ok(s.boxed())
    }
}

/// An image in another registry. Nothing it reads is trusted: the top manifest, read by tag, can't be
/// verified, but every manifest and blob it lists is read by digest and checked against it, blobs
/// against their size too.
struct Remote {
    image: ImageRef,
    registry: Arc<Registry>,
}

impl Remote {
    /// `hf_token` and `login` reach only the registries `Tokens` gives them to.
    fn new(image: &ImageRef, hf_token: Option<String>, login: Option<Login>) -> anyhow::Result<Self> {
        Ok(Self { image: image.clone(), registry: Registry::source(image, hf_token, login)? })
    }
}

#[async_trait]
impl Source for Remote {
    async fn top(&self) -> anyhow::Result<(String, String, Bytes)> {
        let m = self.registry.manifest(&self.image.reference()).await?;
        let m = m.with_context(|| format!("{} not found", self.image))?;
        Ok((document_type(&m.media_type, &m.bytes), m.digest, m.bytes))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        // A manifest the image lists and its registry lacks is an error, not a platform to skip.
        let m = self.registry.manifest(digest).await?;
        Ok(Some(m.with_context(|| format!("manifest {digest} of {} not found", self.image))?.bytes))
    }
    /// The body fails with [`Broken`] when it breaks off or stalls.
    async fn open(&self, digest: &str, size: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
        let resp = self.registry.download(digest).await?;
        if let Some(n) = resp.content_length().filter(|n| *n != size) {
            bail!("blob {digest} is {n} bytes by its Content-Length, not {size}");
        }
        let digest = digest.to_string();
        let body = futures::stream::unfold(Some(resp.bytes_stream()), move |body| {
            let digest = digest.clone();
            async move {
                let mut body = body?;
                let cause = match tokio::time::timeout(STALL, body.next()).await {
                    Ok(Some(Ok(b))) => return Some((Ok(b), Some(body))),
                    Ok(None) => return None,
                    // Its URL can be signed.
                    Ok(Some(Err(e))) => format!("{:#}", anyhow::Error::new(e.without_url())),
                    Err(_) => format!("nothing came for {STALL:?}"),
                };
                Some((Err(Broken { digest, cause }.into()), None))
            }
        });
        Ok(body.boxed())
    }
}

/// A remote manifest's media type: the first manifest type of the document's own `mediaType` and
/// the response's, else the document's shape.
fn document_type(header: &str, bytes: &[u8]) -> String {
    let v: serde_json::Value = serde_json::from_slice(bytes).unwrap_or_default();
    let own = v["mediaType"].as_str().unwrap_or_default();
    if let Some(t) = [own, header].into_iter().find(|t| oci::MANIFEST_ACCEPT.split(", ").any(|m| m == *t)) {
        return t.to_string();
    }
    if v.get("manifests").is_some() { oci::OCI_INDEX.into() } else { oci::OCI_MANIFEST.into() }
}

/// `bytes` when they match `digest`.
fn checked(digest: &str, bytes: Bytes) -> anyhow::Result<Bytes> {
    if sha256(&bytes) != digest {
        bail!("manifest {digest} does not match its digest");
    }
    Ok(bytes)
}

/// `stream`, failing once it runs over `size` bytes, and at its end unless it is `size` bytes that
/// match `digest`.
fn verified(
    digest: &str,
    size: u64,
    stream: impl futures::Stream<Item = anyhow::Result<Bytes>> + Send + 'static,
) -> impl futures::Stream<Item = anyhow::Result<Bytes>> + Send + 'static {
    let digest = digest.to_string();
    futures::stream::unfold((stream.boxed(), Some((Sha256::new(), 0u64))), move |(mut stream, state)| {
        let digest = digest.clone();
        async move {
            let (mut hasher, mut read) = state?;
            let failed = |e: anyhow::Error, stream| Some((Err(e), (stream, None)));
            match stream.next().await {
                Some(Ok(b)) => {
                    read += b.len() as u64;
                    if read > size {
                        return failed(anyhow!("blob {digest} is over its {size} bytes"), stream);
                    }
                    hasher.update(&b);
                    Some((Ok(b), (stream, Some((hasher, read)))))
                }
                Some(Err(e)) => failed(e, stream),
                None if read != size => failed(anyhow!("blob {digest} is {read} bytes, not {size}"), stream),
                None if format!("sha256:{}", hex::encode(hasher.finalize())) == digest => None,
                None => failed(anyhow!("blob {digest} does not match its digest"), stream),
            }
        }
    })
}

fn tokio_util_stream(f: tokio::fs::File) -> impl futures::Stream<Item = anyhow::Result<Bytes>> {
    futures::stream::unfold(Some(f), |state| async move {
        use tokio::io::AsyncReadExt;
        let mut f = state?;
        let mut buf = vec![0u8; DECODE_CHUNK];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), Some(f)))
            }
            Err(e) => Some((Err(e.into()), None)),
        }
    })
}

#[derive(Default)]
struct Totals {
    /// Bytes of the layers in the registry already.
    existing: u64,
    registrations: Vec<Registration>,
}

pub async fn push(opts: &PushOpts) -> anyhow::Result<String> {
    let start = Instant::now();
    let source: Box<dyn Source> = match &opts.from {
        Origin::Layout(dir) => Box::new(Layout { dir: dir.clone() }),
        Origin::Store { store, name } => Box::new(LocalImage { cd: store.connect().await?, name: name.clone() }),
        Origin::Registry(image, login) => Box::new(Remote::new(image, opts.token.clone(), login.clone())?),
    };
    let registry = Registry::new(&opts.image, opts.token.clone(), true)?;
    let xet = Xet::new(registry.clone())?;
    let uploader = xet.uploader().await?;
    progress::image(&opts.image.tagged(), "up");
    let moved = Bar::default();
    let meter = moved.meter();
    let ctx = Ctx::new(source.as_ref(), &registry, &uploader, &moved);
    let planned = if opts.preserve_digests { ctx.preserve().await } else { ctx.convert().await };
    let totals = ctx.totals.into_inner();
    let plan = match planned {
        Ok(plan) => {
            progress::status("Finishing the upload");
            uploader.finalize().await.map(|sent| (plan, sent))
        }
        Err(e) => Err(e),
    };
    let read = meter.finish().await;
    // From a registry, bytes are uploaded as they are downloaded: the window times the download.
    let upload_secs = match opts.from {
        Origin::Registry(..) => 0.0,
        _ => read.first.map_or(0.0, |f| f.elapsed().as_secs_f64()),
    };
    let (plan, sent) = plan?;
    progress::status("Registering the blobs");
    registry.register(&totals.registrations).await?;
    progress::status("Putting the manifests");
    // Image manifests, then the attestations that point at them, then the top one by tag.
    for manifests in [&plan.children, &plan.attestations] {
        let puts = manifests.iter().map(|(digest, media_type, bytes)| registry.put_manifest(digest, bytes, media_type));
        futures::stream::iter(puts).buffer_unordered(util::concurrency()).try_collect::<Vec<_>>().await?;
    }
    let digest = registry.put_manifest(&opts.image.tag_or_latest(), &plan.top, &plan.top_type).await?;
    progress::summary(serde_json::json!({
        "name": opts.image.tagged(),
        "secs": start.elapsed().as_secs_f64(),
        "layers": moved.total(),
        "existing": totals.existing,
        "processed": sent.total,
        "deduplicated": sent.deduplicated,
        "wire": sent.bytes,
        "wire_secs": upload_secs,
    }));
    Ok(digest)
}

fn attestation(d: &Descriptor) -> bool {
    d.annotations.as_ref().is_some_and(|a| a.get("vnd.docker.reference.type").is_some())
}

/// (digest, media type, bytes) of a manifest.
type Doc = (String, String, Bytes);

/// Manifests to put once blobs are registered: image manifests by digest, then attestations, then
/// the top one by tag.
struct Plan {
    children: Vec<Doc>,
    attestations: Vec<Doc>,
    top_type: String,
    top: Bytes,
}

impl Plan {
    /// The image's manifests as stored, and the blobs they reference, each once.
    async fn verbatim(source: &dyn Source) -> anyhow::Result<(Self, Vec<Descriptor>)> {
        let (top_type, _, top) = source.top().await?;
        let (mut children, mut attestations) = (Vec::new(), Vec::new());
        if is_index(&top_type) {
            let index: Index = serde_json::from_slice(&top).context("invalid image index")?;
            if let Some(d) = index.manifests.iter().find(|d| is_index(&d.media_type)) {
                bail!("manifest {} is an index: nested indexes are not supported", d.digest);
            }
            for (d, bytes) in manifests(source, &index.manifests).await? {
                let Some(bytes) = bytes else {
                    let platform = d.platform.as_ref().map(|p| format!(" ({}/{})", p.os, p.architecture));
                    bail!(
                        "cannot preserve digests: manifest {}{} of the index is missing locally; pull every platform \
                         first (`docker pull --platform <os>/<arch>` for each), or push without --preserve-digests",
                        d.digest,
                        platform.unwrap_or_default(),
                    );
                };
                let into = if attestation(d) { &mut attestations } else { &mut children };
                into.push((d.digest.clone(), d.media_type.clone(), bytes));
            }
        }
        let docs: Vec<_> = match is_index(&top_type) {
            true => children.iter().chain(&attestations).map(|(_, _, b)| b).collect(),
            false => vec![&top],
        };
        let (mut seen, mut blobs) = (HashSet::new(), Vec::new());
        for bytes in docs {
            let m: Manifest = serde_json::from_slice(bytes).context("invalid manifest")?;
            for d in std::iter::once(m.config).chain(m.layers) {
                if seen.insert(d.digest.clone()) {
                    blobs.push(d);
                }
            }
        }
        Ok((Self { children, attestations, top_type, top }, blobs))
    }

    /// `original` when `converted` is the same JSON document, so a no-op conversion keeps the digest.
    fn unchanged(original: &Bytes, converted: Vec<u8>) -> Bytes {
        let parse = |b: &[u8]| serde_json::from_slice::<serde_json::Value>(b).ok();
        match (parse(original), parse(&converted)) {
            (Some(a), Some(b)) if a == b => original.clone(),
            _ => converted.into(),
        }
    }
}

/// The manifests an index lists, fetched concurrently, in order; `None` for one the source lacks.
async fn manifests<'d>(
    source: &dyn Source,
    descs: &'d [Descriptor],
) -> anyhow::Result<Vec<(&'d Descriptor, Option<Bytes>)>> {
    let fetches = descs.iter().map(|d| async move { anyhow::Ok((d, source.manifest(&d.digest).await?)) });
    futures::stream::iter(fetches).buffered(util::concurrency()).try_collect().await
}

struct Ctx<'a> {
    source: &'a dyn Source,
    registry: &'a Arc<Registry>,
    uploader: &'a Uploader,
    totals: Mutex<Totals>,
    moved: &'a Bar,
    /// Blob transfers at once, across every platform: [`util::concurrency`].
    transfers: Semaphore,
    /// Each blob of the push by its digest in the registry, uploaded or found there once whatever
    /// the platforms sharing it: its size.
    blobs: std::sync::Mutex<HashMap<String, Arc<OnceCell<u64>>>>,
}

impl<'a> Ctx<'a> {
    fn new(source: &'a dyn Source, registry: &'a Arc<Registry>, uploader: &'a Uploader, moved: &'a Bar) -> Self {
        Self {
            source,
            registry,
            uploader,
            totals: Mutex::default(),
            moved,
            transfers: Semaphore::new(util::concurrency()),
            blobs: Default::default(),
        }
    }

    /// `upload`'s size, run once for `digest` in this push: later callers wait for the first.
    async fn once<F>(&self, digest: &str, upload: impl FnOnce() -> F) -> anyhow::Result<u64>
    where
        F: Future<Output = anyhow::Result<u64>>,
    {
        let cell = self.blobs.lock().unwrap().entry(digest.to_string()).or_default().clone();
        cell.get_or_try_init(upload).await.copied()
    }

    /// The image with tar layers; manifests the conversion leaves as they were keep their bytes.
    async fn convert(&self) -> anyhow::Result<Plan> {
        let (top_type, _, top) = self.source.top().await?;
        if !is_index(&top_type) {
            let (top_type, top) = self.image(&top).await?;
            return Ok(Plan { children: vec![], attestations: vec![], top_type, top });
        }
        let index: Index = serde_json::from_slice(&top)?;
        // Every child is read before anything is uploaded: a nested index fails first.
        let mut held = Vec::new();
        for (i, (d, bytes)) in manifests(self.source, &index.manifests).await?.into_iter().enumerate() {
            if let Some(bytes) = bytes {
                if is_index(&d.media_type) {
                    bail!("manifest {} is an index: nested indexes are not supported", d.digest);
                }
                held.push((i, d, bytes));
            }
        }
        if held.is_empty() {
            bail!("none of the image's manifests are available locally");
        }
        let (attestations, images): (Vec<_>, Vec<_>) = held.into_iter().partition(|(_, d, _)| attestation(d));
        // Image manifests at once, their layers under one transfer limit; then the attestations,
        // which point at the images' new digests.
        let images = images.iter().map(|(i, d, bytes)| async move { anyhow::Ok((*i, *d, self.image(bytes).await?)) });
        let images = futures::future::try_join_all(images).await?;
        let renamed: HashMap<_, _> = images.iter().map(|(_, d, (_, b))| (d.digest.clone(), sha256(b))).collect();
        let attestations = attestations.iter().map(|(i, d, bytes)| {
            let renamed = &renamed;
            async move { anyhow::Ok((*i, *d, self.verbatim(bytes, renamed).await?)) }
        });
        let attestations = futures::future::try_join_all(attestations).await?;
        let mut listed = Vec::new();
        let mut docs = |converted: Vec<(usize, &Descriptor, (String, Bytes))>| {
            converted
                .into_iter()
                .map(|(i, d, (new_type, new_bytes))| {
                    let mut nd = d.clone();
                    nd.media_type = new_type.clone();
                    nd.digest = sha256(&new_bytes);
                    nd.size = new_bytes.len() as u64;
                    if let Some(a) = nd.annotations.as_mut()
                        && let Some(target) = a.get("vnd.docker.reference.digest").and_then(|t| renamed.get(t))
                    {
                        a.insert("vnd.docker.reference.digest".into(), target.clone());
                    }
                    let doc = (nd.digest.clone(), new_type, new_bytes);
                    listed.push((i, nd));
                    doc
                })
                .collect::<Vec<_>>()
        };
        let (children, attestations) = (docs(images), docs(attestations));
        listed.sort_by_key(|(i, _)| *i);
        let mut out = index;
        out.media_type = Some(oci::OCI_INDEX.into());
        out.manifests = listed.into_iter().map(|(_, d)| d).collect();
        let top = Plan::unchanged(&top, serde_json::to_vec(&out)?);
        Ok(Plan { children, attestations, top_type: oci::OCI_INDEX.into(), top })
    }

    /// The image as stored: every blob and manifest byte for byte.
    async fn preserve(&self) -> anyhow::Result<Plan> {
        let (plan, blobs) = Plan::verbatim(self.source).await?;
        let uploads = blobs.iter().map(|d| self.raw_blob(d, oci::is_layer(&d.media_type)));
        futures::future::try_join_all(uploads).await?;
        Ok(plan)
    }

    /// Uploads an image manifest's config and layers; returns the manifest with tar layers.
    async fn image(&self, bytes: &Bytes) -> anyhow::Result<(String, Bytes)> {
        let mut m: Manifest = serde_json::from_slice(bytes).context("invalid image manifest")?;
        let config = self.source.read_all(&m.config.digest, m.config.size).await?;
        let diffs = diff_ids(&config)?;
        if diffs.len() != m.layers.len() {
            bail!("the config lists {} layers, the manifest {}", diffs.len(), m.layers.len());
        }
        self.small_blob(&m.config.digest, config).await?;
        let sizes = m.layers.iter().zip(&diffs).map(|(l, d)| self.layer(l, d));
        let sizes = futures::future::try_join_all(sizes).await?;
        m.to_tar(&diffs, sizes);
        Ok((oci::OCI_MANIFEST.into(), Plan::unchanged(bytes, serde_json::to_vec(&m)?)))
    }

    /// An attestation or artifact manifest: its blobs as is, references to renamed manifests fixed.
    async fn verbatim(&self, bytes: &Bytes, renamed: &HashMap<String, String>) -> anyhow::Result<(String, Bytes)> {
        let mut m: Manifest = serde_json::from_slice(bytes).context("invalid manifest")?;
        let blobs = std::iter::once(&m.config).chain(m.layers.iter()).map(|d| self.raw_blob(d, false));
        futures::future::try_join_all(blobs).await?;
        if let Some(serde_json::Value::Object(s)) = m.extra.get_mut("subject")
            && let Some(new) = s.get("digest").and_then(|d| d.as_str()).and_then(|d| renamed.get(d)).cloned()
        {
            s.insert("digest".into(), new.into());
        }
        let media_type = m.media_type.clone().unwrap_or_else(|| oci::OCI_MANIFEST.into());
        Ok((media_type, Plan::unchanged(bytes, serde_json::to_vec(&m)?)))
    }

    /// Uploads a blob as stored unless the registry has it; a `layer` shows its progress.
    async fn raw_blob(&self, d: &Descriptor, layer: bool) -> anyhow::Result<u64> {
        self.once(&d.digest, || async {
            let progress = layer.then(|| self.moved.layer(&d.digest, d.size));
            let _transfer = self.transfers.acquire().await?;
            if let Some(existing) = self.registry.blob(&d.digest).await? {
                if let Some(p) = &progress {
                    p.state("exists");
                    self.moved.add(d.size);
                    self.totals.lock().await.existing += d.size;
                }
                // The registry's size, not the source's unread descriptor: a converted manifest says it.
                return existing.size.with_context(|| format!("the registry gave no size for blob {}", d.digest));
            }
            if let Some(p) = &progress {
                p.state("uploading");
            }
            let progress = progress.as_ref();
            let done = restarted(progress, || self.send_blob(d, progress)).await?;
            if let Some(p) = progress {
                p.state("done");
            }
            let registration = Registration { digest: d.digest.clone(), xet_hash: done.hash, size: d.size };
            self.totals.lock().await.registrations.push(registration);
            Ok(d.size)
        })
        .await
    }

    /// Reads a blob from the source into a new upload, counting its bytes on `progress`.
    async fn send_blob(&self, d: &Descriptor, progress: Option<&Layer>) -> anyhow::Result<Uploaded> {
        let mut stream = self.source.read(&d.digest, d.size).await?;
        let mut up = self.uploader.file(&d.digest)?;
        while let Some(b) = stream.next().await {
            let b = match b {
                Ok(b) => b,
                // A body that breaks off is attempted again; an upload that failed already is not.
                Err(e) => return Err(up.failure().await.unwrap_or(e)),
            };
            if let Some(p) = progress {
                p.add(b.len() as u64);
            }
            up.write(b).await?;
        }
        up.finish().await
    }

    /// Uploads a config already read, unless the registry has it.
    async fn small_blob(&self, digest: &str, bytes: Bytes) -> anyhow::Result<u64> {
        self.once(digest, || async {
            let size = bytes.len() as u64;
            if self.registry.blob(digest).await?.is_some() {
                return Ok(size);
            }
            let mut up = self.uploader.file(digest)?;
            up.write(bytes).await?;
            let done = up.finish().await?;
            let registration = Registration { digest: digest.into(), xet_hash: done.hash, size };
            self.totals.lock().await.registrations.push(registration);
            Ok(size)
        })
        .await
    }

    /// Returns the uploaded (or already present) tar size of a layer.
    async fn layer(&self, layer: &Descriptor, diff_id: &str) -> anyhow::Result<u64> {
        if !oci::is_layer(&layer.media_type) {
            return self.raw_blob(layer, false).await;
        }
        self.once(diff_id, || async {
            let progress = self.moved.layer(diff_id, layer.size);
            let _transfer = self.transfers.acquire().await?;
            if let Some(existing) = self.registry.blob(diff_id).await? {
                progress.state("exists");
                self.moved.add(layer.size);
                self.totals.lock().await.existing += layer.size;
                return existing.size.with_context(|| format!("the registry gave no size for layer {diff_id}"));
            }
            progress.state("uploading");
            let p = &progress;
            let (digest, size, done) = restarted(Some(p), || async move {
                let stream = self.source.read(&layer.digest, layer.size).await?;
                decode_into(stream, self.uploader.file(diff_id)?, p).await
            })
            .await?;
            if digest != diff_id {
                bail!("layer {} decompresses to {digest}, the config says {diff_id}", layer.digest);
            }
            progress.state("done");
            self.totals.lock().await.registrations.push(Registration { digest, xet_hash: done.hash, size });
            Ok(size)
        })
        .await
    }
}

/// Decompresses a layer (gzip, zstd or plain tar, by magic) into an upload, hashing the tar.
/// Returns (tar digest, tar size, upload); counts the bytes it reads on `read`.
async fn decode_into(
    mut stream: BoxStream<'static, anyhow::Result<Bytes>>,
    mut upload: FileUpload,
    read: &Layer,
) -> anyhow::Result<(String, u64, Uploaded)> {
    let (in_tx, in_rx) = mpsc::channel::<Bytes>(8);
    let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(4);
    let decoder = tokio::task::spawn_blocking(move || -> anyhow::Result<(String, u64)> {
        let mut reader = ChannelReader { rx: in_rx, cur: Bytes::new() };
        let mut head = [0u8; 4];
        let n = read_up_to(&mut reader, &mut head)?;
        let head = &head[..n];
        let chained = std::io::Cursor::new(head.to_vec()).chain(reader);
        let mut decoded: Box<dyn Read> = match Compression::sniff(head) {
            Compression::Gzip => Box::new(flate2::read::MultiGzDecoder::new(chained)),
            Compression::Zstd => Box::new(zstd::Decoder::new(chained)?),
            Compression::None => Box::new(chained),
        };
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        loop {
            let mut buf = vec![0u8; DECODE_CHUNK];
            let n = read_up_to(&mut decoded, &mut buf)?;
            if n == 0 {
                break;
            }
            buf.truncate(n);
            hasher.update(&buf);
            size += n as u64;
            if out_tx.blocking_send(Bytes::from(buf)).is_err() {
                bail!("upload stopped");
            }
        }
        Ok((format!("sha256:{}", hex::encode(hasher.finalize())), size))
    });
    let feed = async {
        while let Some(b) = stream.next().await {
            let b = b?;
            read.add(b.len() as u64);
            if in_tx.send(b).await.is_err() {
                break;
            }
        }
        drop(in_tx);
        anyhow::Ok(())
    };
    // Owns `out_rx`: a failed upload closes the channel, which stops the decoder, then `feed`.
    let up = &mut upload;
    let drain = async move {
        while let Some(b) = out_rx.recv().await {
            up.write(b).await?;
        }
        anyhow::Ok(())
    };
    let (fed, drained) = tokio::join!(feed, drain);
    // The upload's error first: a body that breaks off is attempted again, a failed upload is not.
    drained?;
    if let Err(e) = fed {
        return Err(upload.failure().await.unwrap_or(e));
    }
    let (digest, size) = decoder.await??;
    let done = upload.finish().await?;
    Ok((digest, size, done))
}

fn read_up_to(r: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    Ok(filled)
}

struct ChannelReader {
    rx: mpsc::Receiver<Bytes>,
    cur: Bytes,
}

impl Read for ChannelReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        while self.cur.is_empty() {
            match self.rx.blocking_recv() {
                Some(b) => self.cur = b,
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.cur.len());
        buf[..n].copy_from_slice(&self.cur[..n]);
        self.cur = self.cur.slice(n..);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// An in-memory image store.
    #[derive(Default)]
    struct Fake {
        top: (String, String),
        blobs: HashMap<String, Bytes>,
        /// Served, blobs whose body breaks off halfway: so many times, then whole.
        breaks: HashMap<String, (u32, Break)>,
        /// Served, the `GET`s of each blob.
        gets: Arc<std::sync::Mutex<HashMap<String, u32>>>,
    }

    /// How a served body breaks off halfway.
    #[derive(Clone, Copy)]
    enum Break {
        /// The connection drops.
        Cut,
        /// Nothing more comes.
        Stall,
    }

    impl Fake {
        fn add(&mut self, bytes: impl Into<Bytes>) -> String {
            let bytes = bytes.into();
            let digest = sha256(&bytes);
            self.blobs.insert(digest.clone(), bytes);
            digest
        }
    }

    #[async_trait]
    impl Source for Fake {
        async fn top(&self) -> anyhow::Result<(String, String, Bytes)> {
            let (media_type, digest) = self.top.clone();
            let bytes = self.blobs.get(&digest).cloned().context("no top manifest")?;
            Ok((media_type, digest, bytes))
        }
        async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
            Ok(self.blobs.get(digest).cloned())
        }
        async fn open(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
            let b = self.blobs.get(digest).cloned().with_context(|| format!("no blob {digest}"))?;
            Ok(futures::stream::once(async { Ok(b) }).boxed())
        }
    }

    fn desc(media_type: &str, digest: &str, size: usize) -> serde_json::Value {
        json!({ "mediaType": media_type, "digest": digest, "size": size })
    }

    #[test]
    fn a_no_op_conversion_keeps_the_bytes() {
        let (diff, config) = (sha256(b"tar"), sha256(b"{}"));
        let raw = Bytes::from(format!(
            r#"{{ "layers": [{{"size": 3, "digest": "{diff}", "mediaType": "{}"}}],
                "config": {{"digest": "{config}", "size": 2, "mediaType": "{}"}},
                "mediaType": "{}", "schemaVersion": 2 }}"#,
            oci::OCI_LAYER_TAR,
            oci::OCI_CONFIG,
            oci::OCI_MANIFEST,
        ));
        let mut m: Manifest = serde_json::from_slice(&raw).unwrap();
        m.to_tar(&[diff], vec![3]);
        assert_eq!(Plan::unchanged(&raw, serde_json::to_vec(&m).unwrap()), raw);
    }

    #[test]
    fn a_compressed_layer_is_rewritten_as_tar() {
        let (gz, diff) = (sha256(b"gz"), sha256(b"tar"));
        let raw = Bytes::from(
            serde_json::to_vec(&json!({
                "schemaVersion": 2,
                "mediaType": oci::DOCKER_MANIFEST,
                "config": desc(oci::DOCKER_CONFIG, &sha256(b"{}"), 2),
                "layers": [desc("application/vnd.docker.image.rootfs.diff.tar.gzip", &gz, 2)],
            }))
            .unwrap(),
        );
        let mut m: Manifest = serde_json::from_slice(&raw).unwrap();
        m.to_tar(std::slice::from_ref(&diff), vec![3]);
        let out = Plan::unchanged(&raw, serde_json::to_vec(&m).unwrap());
        assert_ne!(out, raw);
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["layers"][0], desc(oci::OCI_LAYER_TAR, &diff, 3));
        assert_eq!(v["config"]["mediaType"], oci::OCI_CONFIG);
    }

    #[tokio::test]
    async fn preserve_digests_pushes_every_manifest_as_stored() {
        let mut s = Fake::default();
        let (index, image_digest, att_digest) = multi_platform(&mut s);
        let (image, att) = (s.blobs[&image_digest].clone(), s.blobs[&att_digest].clone());

        let (plan, blobs) = Plan::verbatim(&s).await.unwrap();
        assert_eq!(plan.children, [(image_digest, oci::DOCKER_MANIFEST.to_string(), image)]);
        assert_eq!(plan.attestations, [(att_digest, oci::OCI_MANIFEST.to_string(), att)]);
        assert_eq!((plan.top_type.as_str(), plan.top), (oci::OCI_INDEX, index));
        let blobs: Vec<_> = blobs.iter().map(|d| d.digest.clone()).collect();
        assert_eq!(blobs, [sha256(b"{}"), sha256(b"gz"), sha256(b"intoto")]);
    }

    #[tokio::test]
    async fn preserve_digests_refuses_an_index_with_a_missing_manifest() {
        let mut s = Fake::default();
        let index = json!({ "schemaVersion": 2, "manifests": [desc(oci::OCI_MANIFEST, &sha256(b"elsewhere"), 1)] });
        s.top = (oci::OCI_INDEX.into(), s.add(serde_json::to_vec(&index).unwrap()));
        let err = Plan::verbatim(&s).await.err().unwrap();
        assert!(err.to_string().contains("missing locally"), "{err}");
    }

    /// `s` served on loopback as an anonymous registry: `v1` tags its top manifest, and blob `GET`s
    /// redirect to `/storage`. Returns a source reading it, and the manifest references it was asked.
    async fn serve(s: Fake) -> (Remote, Arc<std::sync::Mutex<Vec<String>>>) {
        use axum::Router;
        use axum::extract::Path;
        use axum::http::{StatusCode, header};
        use axum::response::IntoResponse;
        use axum::routing::get;

        let (s, asked) = (Arc::new(s), Arc::new(std::sync::Mutex::new(Vec::new())));
        let (store, log) = (s.clone(), asked.clone());
        let manifests = move |Path((_, _, reference)): Path<(String, String, String)>| async move {
            log.lock().unwrap().push(reference.clone());
            let (top_type, top) = &store.top;
            let digest = if reference == "v1" { top.clone() } else { reference };
            let media_type = if digest == *top { top_type.clone() } else { oci::OCI_MANIFEST.into() };
            match store.blobs.get(&digest) {
                Some(b) => ([(header::CONTENT_TYPE, media_type)], b.clone()).into_response(),
                None => StatusCode::NOT_FOUND.into_response(),
            }
        };
        let blobs = |Path((_, _, digest)): Path<(String, String, String)>| async move {
            (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, format!("/storage/{digest}"))])
        };
        let storage = move |Path(digest): Path<String>| async move {
            let Some(b) = s.blobs.get(&digest).cloned() else { return StatusCode::NOT_FOUND.into_response() };
            let n = {
                let mut gets = s.gets.lock().unwrap();
                let n = gets.entry(digest.clone()).or_default();
                *n += 1;
                *n
            };
            let Some(&(times, how)) = s.breaks.get(&digest).filter(|(times, _)| n <= *times) else {
                return b.into_response();
            };
            let len = b.len().to_string();
            let half = futures::stream::once(async move { Ok::<_, std::io::Error>(b.slice(..b.len() / 2)) });
            let rest = futures::stream::once(async move {
                match how {
                    Break::Stall => futures::future::pending::<()>().await,
                    // Once the client has the head and the first half: a cut before is a failed request.
                    Break::Cut => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
                }
                Err(std::io::Error::other(format!("cut {n} of {times}")))
            });
            let body = axum::body::Body::from_stream(half.chain(rest));
            ([(header::CONTENT_LENGTH, len)], body).into_response()
        };
        let app = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route("/v2/{ns}/{name}/manifests/{reference}", get(manifests))
            .route("/v2/{ns}/{name}/blobs/{digest}", get(blobs))
            .route("/storage/{digest}", get(storage));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let image = ImageRef::parse_source(&format!("{addr}/acme/app:v1")).unwrap();
        (Remote::new(&image, None, None).unwrap(), asked)
    }

    /// An index of an image manifest and its attestation; returns the index, then both manifest digests.
    fn multi_platform(s: &mut Fake) -> (Bytes, String, String) {
        let config = s.add(&b"{}"[..]);
        let layer = s.add(&b"gz"[..]);
        let statement = s.add(&b"intoto"[..]);
        let image = json!({ "schemaVersion": 2, "config": desc(oci::DOCKER_CONFIG, &config, 2),
            "layers": [desc("application/vnd.docker.image.rootfs.diff.tar.gzip", &layer, 2)] });
        let image_digest = s.add(format!("{image:#}"));
        let att = json!({ "schemaVersion": 2, "config": desc(oci::OCI_CONFIG, &config, 2),
            "layers": [desc("application/vnd.in-toto+json", &statement, 6)] });
        let att_digest = s.add(serde_json::to_vec(&att).unwrap());
        let mut att_desc = desc(oci::OCI_MANIFEST, &att_digest, 1);
        att_desc["annotations"] = json!({ "vnd.docker.reference.type": "attestation-manifest" });
        let index =
            json!({ "schemaVersion": 2, "manifests": [att_desc, desc(oci::DOCKER_MANIFEST, &image_digest, 1)] });
        let index = Bytes::from(serde_json::to_vec(&index).unwrap());
        s.top = (oci::OCI_INDEX.into(), s.add(index.clone()));
        (index, image_digest, att_digest)
    }

    #[tokio::test]
    async fn a_remote_image_is_read_from_its_registry() {
        let mut s = Fake::default();
        let (index, image, att) = multi_platform(&mut s);
        let (layer, layer_bytes) = (sha256(b"gz"), Bytes::from_static(b"gz"));
        let (remote, asked) = serve(s).await;

        let (plan, blobs) = Plan::verbatim(&remote).await.unwrap();
        assert_eq!((plan.top_type.as_str(), &plan.top), (oci::OCI_INDEX, &index));
        let digests = |docs: &[Doc]| docs.iter().map(|(d, _, _)| d.clone()).collect::<Vec<_>>();
        assert_eq!((digests(&plan.children), digests(&plan.attestations)), (vec![image.clone()], vec![att.clone()]));
        assert_eq!(blobs.len(), 3);
        // The tag once, then its children (at once); the index is not read again by its digest.
        let mut asked = asked.lock().unwrap().clone();
        asked[1..].sort();
        let mut children = [image, att];
        children.sort();
        assert_eq!(asked, [&["v1".to_string()][..], &children].concat());
        assert_eq!(remote.read_all(&layer, 2).await.unwrap(), layer_bytes);
    }

    type Puts = Arc<std::sync::Mutex<Vec<(String, String, Bytes)>>>;

    type Registered = Arc<std::sync::Mutex<Vec<String>>>;

    /// A loopback destination registry storing its Xet data in its own temporary directory.
    struct Destination {
        /// `acme/app:v1`.
        image: ImageRef,
        /// (reference, content type, bytes) of each manifest put.
        puts: Puts,
        /// The digests registered.
        registered: Registered,
        _cas: tempfile::TempDir,
    }

    async fn destination() -> Destination {
        destination_with(&[]).await
    }

    /// A destination that has the blobs `has` lists, by digest and size.
    async fn destination_with(has: &[(String, usize)]) -> Destination {
        use axum::Router;
        use axum::extract::Path;
        use axum::http::{HeaderMap, StatusCode, header};
        use axum::response::IntoResponse;
        use axum::routing::{get, post, put};

        // A `local://` CAS keeps everything under its path: nothing in ~/.cache, no environment.
        let cas = tempfile::tempdir().unwrap();
        let cas_url = format!("local://{}", cas.path().display());
        let puts = Puts::default();
        let log = puts.clone();
        let token =
            move || async move { axum::Json(json!({ "casUrl": cas_url, "accessToken": "t", "exp": 4102444800u64 })) };
        let registered = Registered::default();
        let seen = registered.clone();
        let register = move |axum::Json(body): axum::Json<serde_json::Value>| async move {
            let blobs = body["blobs"].as_array().cloned().unwrap_or_default();
            seen.lock().unwrap().extend(blobs.iter().map(|b| b["digest"].as_str().unwrap_or_default().to_string()));
            axum::Json(json!({ "blobs": vec![json!({ "created": true }); blobs.len()] }))
        };
        let manifest = move |Path((_, _, reference)): Path<(String, String, String)>, h: HeaderMap, body: Bytes| async move {
            let content_type = h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or_default();
            log.lock().unwrap().push((reference, content_type.to_string(), body));
            StatusCode::CREATED
        };
        // A `GET` route answers `HEAD` with its Content-Length and no body.
        let has: HashMap<String, usize> = has.iter().cloned().collect();
        let blob = move |Path((_, _, digest)): Path<(String, String, String)>| {
            let size = has.get(&digest).copied();
            async move {
                match size {
                    Some(n) => vec![0u8; n].into_response(),
                    None => StatusCode::NOT_FOUND.into_response(),
                }
            }
        };
        let app = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route("/v2/{ns}/{name}/_hf/xet-token", get(token))
            .route("/v2/{ns}/{name}/_hf/blobs", post(register))
            .route("/v2/{ns}/{name}/blobs/{digest}", get(blob))
            .route("/v2/{ns}/{name}/manifests/{reference}", put(manifest));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let image = ImageRef::parse(&format!("{addr}/acme/app:v1")).unwrap();
        Destination { image, puts, registered, _cas: cas }
    }

    fn gzip(data: &[u8], mtime: u32) -> Vec<u8> {
        use std::io::Write;
        let mut e = flate2::GzBuilder::new().mtime(mtime).write(Vec::new(), flate2::Compression::default());
        e.write_all(data).unwrap();
        e.finish().unwrap()
    }

    /// A one-platform index with a gzip layer, served as `application/json` (as some proxies do);
    /// returns the layer's digest and its diff_id.
    fn gzipped(s: &mut Fake) -> (String, String) {
        let tar: Vec<u8> = (0..1u32 << 20).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
        let (gz, diff) = (gzip(&tar, 0), sha256(&tar));
        let gz_len = gz.len();
        let layer = s.add(gz);
        let config = serde_json::to_vec(&json!({ "os": "linux", "rootfs": { "type": "layers", "diff_ids": [diff] } }));
        let config = config.unwrap();
        let config_len = config.len();
        let image = json!({ "schemaVersion": 2, "mediaType": oci::DOCKER_MANIFEST,
            "config": desc(oci::DOCKER_CONFIG, &s.add(config), config_len),
            "layers": [desc("application/vnd.docker.image.rootfs.diff.tar.gzip", &layer, gz_len)] });
        let image = serde_json::to_vec(&image).unwrap();
        let mut child = desc(oci::DOCKER_MANIFEST, &sha256(&image), image.len());
        child["platform"] = json!({ "os": "linux", "architecture": "amd64" });
        s.add(image);
        let index = json!({ "schemaVersion": 2, "mediaType": oci::OCI_INDEX, "manifests": [child] });
        s.top = ("application/json".into(), s.add(serde_json::to_vec(&index).unwrap()));
        (layer, diff)
    }

    fn copy(image: &ImageRef, source: &Remote, preserve_digests: bool) -> PushOpts {
        PushOpts {
            image: image.clone(),
            token: None,
            from: Origin::Registry(source.image.clone(), None),
            preserve_digests,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_remote_image_is_copied_with_tar_layers_or_as_is() {
        let mut s = Fake::default();
        let (_, diff) = gzipped(&mut s);
        let index = s.blobs[&s.top.1].clone();
        let (remote, _) = serve(s).await;
        let dst = destination().await;

        push(&copy(&dst.image, &remote, false)).await.unwrap();
        let puts = std::mem::take(&mut *dst.puts.lock().unwrap());
        let [(child, child_type, image), (tag, top_type, top)] = &puts[..] else { panic!("{puts:?}") };
        assert_eq!((child_type.as_str(), tag.as_str(), top_type.as_str()), (oci::OCI_MANIFEST, "v1", oci::OCI_INDEX));
        let image: serde_json::Value = serde_json::from_slice(image).unwrap();
        assert_eq!(
            (&image["layers"][0]["digest"], &image["layers"][0]["mediaType"]),
            (&json!(diff), &json!(oci::OCI_LAYER_TAR))
        );
        let top: serde_json::Value = serde_json::from_slice(top).unwrap();
        assert_eq!(top["manifests"][0]["digest"], json!(child));

        let dst = destination().await;
        let digest = push(&copy(&dst.image, &remote, true)).await.unwrap();
        assert_eq!(digest, sha256(&index));
        let puts = dst.puts.lock().unwrap();
        // The document's type, not the `application/json` the source answered with.
        assert_eq!(puts.last().unwrap(), &("v1".to_string(), oci::OCI_INDEX.to_string(), index));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tampered_remote_layer_is_refused_though_it_decompresses_right() {
        let mut s = Fake::default();
        let (layer, _) = gzipped(&mut s);
        // Another gzip mtime: same length, same tar, so only the digest of the stream as read
        // catches it, once the stream is drained.
        let mut tampered = s.blobs[&layer].to_vec();
        tampered[4] ^= 1;
        s.blobs.insert(layer.clone(), tampered.into());
        let gets = s.gets.clone();
        let (remote, _) = serve(s).await;
        let dst = destination().await;
        let err = push(&copy(&dst.image, &remote, false)).await.unwrap_err();
        assert_eq!(format!("{err:#}"), format!("blob {layer} does not match its digest"));
        assert!(dst.puts.lock().unwrap().is_empty());
        // Not started over: the bytes came whole, and wrong.
        assert_eq!(gets.lock().unwrap()[&layer], 1);
    }

    #[tokio::test]
    async fn a_remote_manifest_that_does_not_match_its_digest_is_refused() {
        let mut s = Fake::default();
        let (_, image, _) = multi_platform(&mut s);
        s.blobs.insert(image.clone(), Bytes::from_static(b"{}"));
        let (remote, _) = serve(s).await;
        let err = Plan::verbatim(&remote).await.err().unwrap();
        assert_eq!(err.to_string(), format!("manifest {image} has digest {}", sha256(b"{}")));
    }

    #[tokio::test]
    async fn a_remote_blob_of_another_size_is_refused_by_its_content_length() {
        let mut s = Fake::default();
        s.top = (oci::OCI_MANIFEST.into(), s.add(&b"{}"[..]));
        let blob = s.add(&b"abcd"[..]);
        let (remote, _) = serve(s).await;
        for size in [3, 5] {
            let err = remote.read(&blob, size).await.err().unwrap();
            assert_eq!(err.to_string(), format!("blob {blob} is 4 bytes by its Content-Length, not {size}"));
        }
    }

    #[tokio::test]
    async fn a_streamed_blob_must_be_its_size() {
        let digest = sha256(b"abcd");
        let read = |size| async move {
            let chunks = [Ok(Bytes::from_static(b"ab")), Ok(Bytes::from_static(b"cd"))];
            let items: Vec<_> = verified(&sha256(b"abcd"), size, futures::stream::iter(chunks)).collect().await;
            items.into_iter().map(|i| i.map_err(|e| e.to_string())).collect::<Vec<_>>()
        };
        let ab = Ok(Bytes::from_static(b"ab"));
        assert_eq!(read(4).await, [ab.clone(), Ok(Bytes::from_static(b"cd"))]);
        assert_eq!(read(3).await, [ab.clone(), Err(format!("blob {digest} is over its 3 bytes"))]);
        let short = [ab, Ok(Bytes::from_static(b"cd")), Err(format!("blob {digest} is 4 bytes, not 5"))];
        assert_eq!(read(5).await, short);
    }

    /// Converts `source` into a loopback destination that has the blobs `has` lists.
    async fn convert(source: &dyn Source, has: &[(String, usize)]) -> anyhow::Result<Plan> {
        let dst = destination_with(has).await;
        let registry = Registry::new(&dst.image, None, true)?;
        let uploader = Xet::new(registry.clone())?.uploader().await?;
        let moved = Bar::default();
        Ctx::new(source, &registry, &uploader, &moved).convert().await
    }

    /// `s`'s index (from [`gzipped`]) with a nested index added after its image; that index's bytes.
    fn nest(s: &mut Fake) -> Bytes {
        let mut index: serde_json::Value = serde_json::from_slice(&s.blobs[&s.top.1]).unwrap();
        let nested = Bytes::from(serde_json::to_vec(&json!({ "schemaVersion": 2, "manifests": [] })).unwrap());
        let d = desc(oci::OCI_INDEX, &sha256(&nested), nested.len());
        index["manifests"].as_array_mut().unwrap().push(d);
        s.top.1 = s.add(serde_json::to_vec(&index).unwrap());
        nested
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_index_is_refused_before_anything_is_uploaded() {
        let mut s = Fake::default();
        gzipped(&mut s);
        let nested = nest(&mut s);
        // A local store that lacks it pushes the rest, as before.
        s.top.0 = oci::OCI_INDEX.into();
        assert_eq!(convert(&s, &[]).await.unwrap().children.len(), 1);
        let digest = s.add(nested);
        let (remote, _) = serve(s).await;
        let err = convert(&remote, &[]).await.err().unwrap();
        assert_eq!(err.to_string(), format!("manifest {digest} is an index: nested indexes are not supported"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_shared_by_platforms_is_uploaded_and_registered_once() {
        let mut s = Fake::default();
        let (_, diff) = gzipped(&mut s);
        // A second platform with the same config and layer.
        let mut index: serde_json::Value = serde_json::from_slice(&s.blobs[&s.top.1]).unwrap();
        let mut image: serde_json::Value =
            serde_json::from_slice(&s.blobs[index["manifests"][0]["digest"].as_str().unwrap()]).unwrap();
        image["annotations"] = json!({ "platform": "arm64" });
        let image = serde_json::to_vec(&image).unwrap();
        let mut child = desc(oci::DOCKER_MANIFEST, &s.add(image.clone()), image.len());
        child["platform"] = json!({ "os": "linux", "architecture": "arm64" });
        index["manifests"].as_array_mut().unwrap().push(child);
        s.top.1 = s.add(serde_json::to_vec(&index).unwrap());
        let config = image_config(&s);
        let (remote, _) = serve(s).await;
        let dst = destination().await;
        push(&copy(&dst.image, &remote, false)).await.unwrap();
        let mut registered = dst.registered.lock().unwrap().clone();
        registered.sort();
        let mut expected = vec![config, diff];
        expected.sort();
        assert_eq!(registered, expected);
        // Both image manifests, then the index.
        assert_eq!(dst.puts.lock().unwrap().len(), 3);
    }

    /// The config digest of `s`'s first image manifest.
    fn image_config(s: &Fake) -> String {
        let index: serde_json::Value = serde_json::from_slice(&s.blobs[&s.top.1]).unwrap();
        let image: serde_json::Value =
            serde_json::from_slice(&s.blobs[index["manifests"][0]["digest"].as_str().unwrap()]).unwrap();
        image["config"]["digest"].as_str().unwrap().to_string()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_the_registry_has_keeps_the_registry_size() {
        let mut s = Fake::default();
        let config = serde_json::to_vec(&json!({ "rootfs": { "diff_ids": [sha256(b"x")] } })).unwrap();
        let config_len = config.len();
        let data = sha256(b"ab");
        let image = json!({ "schemaVersion": 2, "mediaType": oci::OCI_MANIFEST,
            "config": desc(oci::OCI_CONFIG, &s.add(config), config_len),
            "layers": [desc("application/vnd.example.data", &data, 999)] });
        s.top = (oci::OCI_MANIFEST.into(), s.add(serde_json::to_vec(&image).unwrap()));
        let plan = convert(&s, &[(data, 2)]).await.unwrap();
        let converted: serde_json::Value = serde_json::from_slice(&plan.top).unwrap();
        assert_eq!(converted["layers"][0]["size"], 2);
    }

    #[tokio::test]
    async fn a_blob_too_large_for_memory_is_not_read() {
        let mut s = Fake::default();
        s.top = (oci::OCI_MANIFEST.into(), s.add(&b"{}"[..]));
        let config = s.add(&b"{}"[..]);
        let (remote, _) = serve(s).await;
        let err = remote.read_all(&config, MAX_IN_MEMORY + 1).await.err().unwrap();
        assert_eq!(
            err.to_string(),
            format!("blob {config} is {} bytes, over the {MAX_IN_MEMORY} read into memory", MAX_IN_MEMORY + 1)
        );
    }

    #[tokio::test]
    async fn a_remote_blob_that_does_not_match_its_digest_is_refused() {
        let mut s = Fake::default();
        s.top = (oci::OCI_MANIFEST.into(), s.add(&b"{}"[..]));
        let real = sha256(b"real layer");
        s.blobs.insert(real.clone(), Bytes::from_static(b"tampered"));
        let (remote, _) = serve(s).await;
        let err = remote.read_all(&real, 8).await.unwrap_err();
        assert_eq!(err.to_string(), format!("blob {real} does not match its digest"));
    }

    #[tokio::test]
    async fn a_remote_index_missing_a_platform_fails() {
        let mut s = Fake::default();
        let index = json!({ "schemaVersion": 2, "manifests": [desc(oci::OCI_MANIFEST, &sha256(b"elsewhere"), 1)] });
        s.top = (oci::OCI_INDEX.into(), s.add(serde_json::to_vec(&index).unwrap()));
        let (remote, _) = serve(s).await;
        let err = Plan::verbatim(&remote).await.err().unwrap();
        assert!(err.to_string().ends_with("not found"), "{err}");
    }

    /// What a copy of `source` uploaded, as `push` does up to registering: the digests to register,
    /// and the progress bar's bytes done and total.
    async fn copied(source: &dyn Source, preserve_digests: bool) -> anyhow::Result<(Vec<String>, u64, u64)> {
        let dst = destination().await;
        let registry = Registry::new(&dst.image, None, true)?;
        let uploader = Xet::new(registry.clone())?.uploader().await?;
        let moved = Bar::default();
        let ctx = Ctx::new(source, &registry, &uploader, &moved);
        if preserve_digests {
            ctx.preserve().await?
        } else {
            ctx.convert().await?
        };
        let totals = ctx.totals.into_inner();
        uploader.finalize().await?;
        let mut registered: Vec<_> = totals.registrations.into_iter().map(|r| r.digest).collect();
        registered.sort();
        Ok((registered, moved.done(), moved.total()))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_that_breaks_off_is_downloaded_again_from_its_start() {
        for (how, preserve_digests) in [(Break::Cut, false), (Break::Cut, true), (Break::Stall, false)] {
            let mut s = Fake::default();
            let (layer, diff) = gzipped(&mut s);
            let config = image_config(&s);
            s.breaks = [(layer.clone(), (1, how)), (config.clone(), (1, how))].into();
            let gets = s.gets.clone();
            let (remote, _) = serve(s).await;

            let (registered, done, total) = copied(&remote, preserve_digests).await.unwrap();
            let mut expected = vec![config.clone(), if preserve_digests { layer.clone() } else { diff }];
            expected.sort();
            assert_eq!(registered, expected);
            // The layer counted once on the bar, though its first half was read twice.
            assert_eq!(done, total);
            let gets = gets.lock().unwrap();
            assert_eq!((gets[&layer], gets[&config]), (2, 2));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_that_always_breaks_off_fails_after_the_last_attempt() {
        let mut s = Fake::default();
        let (layer, _) = gzipped(&mut s);
        s.breaks = [(layer.clone(), (u32::MAX, Break::Cut))].into();
        let gets = s.gets.clone();
        let (remote, _) = serve(s).await;
        let err = copied(&remote, false).await.unwrap_err();
        assert!(format!("{err:#}").starts_with(&format!("blob {layer}: the download broke off: ")), "{err:#}");
        assert_eq!(gets.lock().unwrap()[&layer], ATTEMPTS);
    }

    #[tokio::test]
    async fn only_a_body_that_broke_off_is_attempted_again() {
        let attempts = |e: fn() -> anyhow::Error| async move {
            let n = std::sync::atomic::AtomicU32::new(0);
            let r: anyhow::Result<()> = restarted(None, || async {
                n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(e())
            })
            .await;
            assert!(r.is_err());
            n.into_inner()
        };
        let broken = || anyhow::Error::new(Broken { digest: "d".into(), cause: "reset".into() }).context("reading");
        assert_eq!(attempts(broken).await, ATTEMPTS);
        assert_eq!(attempts(|| anyhow!("blob d does not match its digest")).await, 1);
        assert_eq!(attempts(|| anyhow!(std::io::Error::other("local read failed"))).await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_upload_leaves_the_session_committable() {
        let dst = destination().await;
        let registry = Registry::new(&dst.image, None, true).unwrap();
        let uploader = Xet::new(registry).unwrap().uploader().await.unwrap();
        let mut up = uploader.file("dropped").unwrap();
        up.write(Bytes::from(vec![7u8; 1 << 20])).await.unwrap();
        drop(up);
        uploader.finalize().await.unwrap();
    }
}
