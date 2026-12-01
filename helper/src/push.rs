//! Push an image already built: layers are stored as their uncompressed tar (digest = diff_id), so
//! Xet deduplicates them chunk by chunk. A layer the registry already has (probed by diff_id) is
//! never read; a new one is decompressed once and only its new chunks are uploaded. With
//! `preserve_digests`, blobs and manifests are pushed byte for byte instead. The image is read from
//! the daemon's store, an OCI layout, or another registry (`hf image copy`).

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use sha2::{Digest as _, Sha256};
use tokio::sync::{Mutex, mpsc};

use crate::containerd::{Containerd, Store};
use crate::oci::{self, Compression, Descriptor, Index, Manifest, diff_ids, is_index, sha256};
use crate::progress::{self, Bar, Layer};
use crate::reference::ImageRef;
use crate::registry::{Registration, Registry};
use crate::util;
use crate::xet::{FileUpload, Uploader, Xet};

const DECODE_CHUNK: usize = 4 << 20;

pub struct PushOpts {
    pub image: ImageRef,
    pub token: Option<String>,
    pub from: Origin,
    /// Pushes blobs and manifests as stored (same digests as `docker push`), without tar conversion.
    pub preserve_digests: bool,
}

/// The image to push: in a daemon's store, an OCI layout, or another registry.
pub enum Origin {
    Store { store: Store, name: String },
    Layout(PathBuf),
    Registry(ImageRef),
}

/// Where the image to push is read from.
#[async_trait]
pub trait Source: Send + Sync {
    /// The media type and digest of the image's top manifest.
    async fn top(&self) -> anyhow::Result<(String, String)>;
    /// A manifest, checked against its digest. A local store returns `None` for one it lacks (it
    /// holds the platforms that were pulled); a registry fails instead.
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>>;
    /// A blob's bytes, `size` of them by its descriptor. A remote source checks the digest and size
    /// as the stream ends: consumers must read it to its end, errors included.
    async fn read(&self, digest: &str, size: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>>;
    async fn read_all(&self, digest: &str, size: u64) -> anyhow::Result<Bytes> {
        collect(self.read(digest, size).await?).await
    }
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
    async fn top(&self) -> anyhow::Result<(String, String)> {
        let d = self.cd.image(&self.name).await?.with_context(|| format!("no local image {}", self.name))?;
        Ok((d.media_type, d.digest))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        if self.cd.info(digest).await?.is_none() {
            return Ok(None);
        }
        checked(digest, collect(self.cd.read(digest).await?.boxed()).await?).map(Some)
    }
    async fn read(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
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
    async fn top(&self) -> anyhow::Result<(String, String)> {
        let index: Index = serde_json::from_slice(&tokio::fs::read(self.dir.join("index.json")).await?)?;
        let d = index.manifests.first().context("empty OCI layout")?;
        Ok((d.media_type.clone(), d.digest.clone()))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        if !tokio::fs::try_exists(self.path(digest)).await? {
            return Ok(None);
        }
        let path = self.path(digest);
        let bytes = tokio::fs::read(&path).await.with_context(|| format!("manifest {digest} at {}", path.display()))?;
        checked(digest, bytes.into()).map(Some)
    }
    async fn read(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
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
    /// The top manifest, read once (registries such as Docker Hub count manifest reads).
    top: Mutex<Option<(String, Bytes)>>,
}

impl Remote {
    /// `hf_token` reaches only the registries `Tokens` gives it to.
    fn new(image: &ImageRef, hf_token: Option<String>) -> anyhow::Result<Self> {
        Ok(Self { image: image.clone(), registry: Registry::new(image, hf_token, false)?, top: Mutex::new(None) })
    }
}

#[async_trait]
impl Source for Remote {
    async fn top(&self) -> anyhow::Result<(String, String)> {
        let m = self.registry.manifest(&self.image.reference()).await?;
        let m = m.with_context(|| format!("{} not found", self.image))?;
        *self.top.lock().await = Some((m.digest.clone(), m.bytes.clone()));
        Ok((document_type(&m.media_type, &m.bytes), m.digest))
    }
    async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
        if let Some((top, bytes)) = &*self.top.lock().await
            && top == digest
        {
            return Ok(Some(bytes.clone()));
        }
        // A manifest the image lists and its registry lacks is an error, not a platform to skip.
        let m = self.registry.manifest(digest).await?;
        Ok(Some(m.with_context(|| format!("manifest {digest} of {} not found", self.image))?.bytes))
    }
    async fn read(&self, digest: &str, size: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
        let resp = self.registry.download(digest).await?;
        if let Some(n) = resp.content_length().filter(|n| *n > size) {
            bail!("blob {digest} is {n} bytes by its Content-Length, over its {size}");
        }
        Ok(verified(digest, size, resp.bytes_stream().map_err(anyhow::Error::from)).boxed())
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
        Origin::Registry(image) => Box::new(Remote::new(image, opts.token.clone())?),
    };
    let registry = Registry::new(&opts.image, opts.token.clone(), true)?;
    let xet = Xet::new(registry.clone())?;
    let uploader = xet.uploader().await?;
    progress::image(&opts.image.tagged(), "up");
    let moved = Bar::default();
    let meter = moved.meter();
    let totals = Mutex::new(Totals::default());
    let ctx = Ctx { source: source.as_ref(), registry: &registry, uploader: &uploader, totals: &totals, moved: &moved };
    let plan = match if opts.preserve_digests { ctx.preserve().await } else { ctx.convert().await } {
        Ok(plan) => {
            progress::status("Finishing the upload");
            uploader.finalize().await.map(|sent| (plan, sent))
        }
        Err(e) => Err(e),
    };
    let read = meter.finish().await;
    let upload_secs = read.first.map_or(0.0, |f| f.elapsed().as_secs_f64());
    let (plan, sent) = plan?;
    let totals = totals.into_inner();
    registry.register(&totals.registrations).await?;
    for (digest, media_type, bytes) in &plan.children {
        registry.put_manifest(digest, bytes, media_type).await?;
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

/// Manifests to put once blobs are registered: children by digest, then the top one by tag.
struct Plan {
    /// (digest, media type, bytes)
    children: Vec<(String, String, Bytes)>,
    top_type: String,
    top: Bytes,
}

impl Plan {
    /// The image's manifests as stored, image manifests before attestations, and the blobs they
    /// reference, each once.
    async fn verbatim(source: &dyn Source) -> anyhow::Result<(Self, Vec<Descriptor>)> {
        let (top_type, top_digest) = source.top().await?;
        let top = source.manifest(&top_digest).await?.with_context(|| format!("manifest {top_digest} is missing"))?;
        let mut children = Vec::new();
        if is_index(&top_type) {
            let index: Index = serde_json::from_slice(&top).context("invalid image index")?;
            let mut descs = index.manifests;
            descs.sort_by_key(attestation);
            for d in descs {
                if is_index(&d.media_type) {
                    bail!("manifest {} is an index: nested indexes are not supported", d.digest);
                }
                let Some(bytes) = source.manifest(&d.digest).await? else {
                    let platform = d.platform.as_ref().map(|p| format!(" ({}/{})", p.os, p.architecture));
                    bail!(
                        "cannot preserve digests: manifest {}{} of the index is missing locally; pull every platform \
                         first (`docker pull --platform <os>/<arch>` for each), or push without --preserve-digests",
                        d.digest,
                        platform.unwrap_or_default(),
                    );
                };
                children.push((d.digest, d.media_type, bytes));
            }
        }
        let docs = if is_index(&top_type) { children.iter().map(|(_, _, b)| b).collect() } else { vec![&top] };
        let (mut seen, mut blobs) = (HashSet::new(), Vec::new());
        for bytes in docs {
            let m: Manifest = serde_json::from_slice(bytes).context("invalid manifest")?;
            for d in std::iter::once(m.config).chain(m.layers) {
                if seen.insert(d.digest.clone()) {
                    blobs.push(d);
                }
            }
        }
        Ok((Self { children, top_type, top }, blobs))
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

struct Ctx<'a> {
    source: &'a dyn Source,
    registry: &'a Arc<Registry>,
    uploader: &'a Uploader,
    totals: &'a Mutex<Totals>,
    moved: &'a Bar,
}

impl Ctx<'_> {
    /// The image with tar layers; manifests the conversion leaves as they were keep their bytes.
    async fn convert(&self) -> anyhow::Result<Plan> {
        let (top_type, top_digest) = self.source.top().await?;
        let top =
            self.source.manifest(&top_digest).await?.with_context(|| format!("manifest {top_digest} is missing"))?;
        if !is_index(&top_type) {
            let (top_type, top) = self.image(&top).await?;
            return Ok(Plan { children: vec![], top_type, top });
        }
        let index: Index = serde_json::from_slice(&top)?;
        let mut children = Vec::new();
        // Every child is read before anything is uploaded: a nested index fails first.
        for (i, d) in index.manifests.iter().enumerate() {
            if let Some(bytes) = self.source.manifest(&d.digest).await? {
                if is_index(&d.media_type) {
                    bail!("manifest {} is an index: nested indexes are not supported", d.digest);
                }
                children.push((i, d.clone(), bytes));
            }
        }
        if children.is_empty() {
            bail!("none of the image's manifests are available locally");
        }
        // Image manifests first: attestations point at their new digests.
        children.sort_by_key(|(_, d, _)| attestation(d));
        let mut renamed = HashMap::new();
        let mut plan = Vec::new();
        let mut manifests = Vec::new();
        for (i, d, bytes) in children {
            let (new_type, new_bytes) =
                if attestation(&d) { self.verbatim(&bytes, &renamed).await? } else { self.image(&bytes).await? };
            let new_digest = sha256(&new_bytes);
            renamed.insert(d.digest.clone(), new_digest.clone());
            let mut nd = d.clone();
            nd.media_type = new_type.clone();
            nd.digest = new_digest.clone();
            nd.size = new_bytes.len() as u64;
            if let Some(a) = nd.annotations.as_mut()
                && let Some(target) = a.get("vnd.docker.reference.digest").and_then(|t| renamed.get(t))
            {
                a.insert("vnd.docker.reference.digest".into(), target.clone());
            }
            plan.push((new_digest, new_type, new_bytes));
            manifests.push((i, nd));
        }
        manifests.sort_by_key(|(i, _)| *i);
        let mut out = index;
        out.media_type = Some(oci::OCI_INDEX.into());
        out.manifests = manifests.into_iter().map(|(_, d)| d).collect();
        let top = Plan::unchanged(&top, serde_json::to_vec(&out)?);
        Ok(Plan { children: plan, top_type: oci::OCI_INDEX.into(), top })
    }

    /// The image as stored: every blob and manifest byte for byte.
    async fn preserve(&self) -> anyhow::Result<Plan> {
        let (plan, blobs) = Plan::verbatim(self.source).await?;
        let blobs: Vec<_> = blobs
            .into_iter()
            .map(|d| {
                let layer = oci::is_layer(&d.media_type).then(|| self.moved.layer(&d.digest, d.size));
                (d, layer)
            })
            .collect();
        futures::stream::iter(blobs.iter().map(anyhow::Ok))
            .try_for_each_concurrent(util::concurrency(), |(d, layer)| self.raw_blob(d, layer.as_ref()))
            .await?;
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
        let progress: Vec<_> = m
            .layers
            .iter()
            .zip(&diffs)
            .map(|(l, d)| oci::is_layer(&l.media_type).then(|| self.moved.layer(d, l.size)))
            .collect();
        let sizes: Vec<_> = futures::stream::iter(
            m.layers.iter().zip(diffs.iter()).zip(&progress).map(|((l, d), p)| self.layer(l, d, p.as_ref())),
        )
        .buffered(util::concurrency())
        .collect()
        .await;
        let sizes = sizes.into_iter().collect::<anyhow::Result<Vec<_>>>()?;
        m.to_tar(&diffs, sizes);
        Ok((oci::OCI_MANIFEST.into(), Plan::unchanged(bytes, serde_json::to_vec(&m)?)))
    }

    /// An attestation or artifact manifest: its blobs as is, references to renamed manifests fixed.
    async fn verbatim(&self, bytes: &Bytes, renamed: &HashMap<String, String>) -> anyhow::Result<(String, Bytes)> {
        let mut m: Manifest = serde_json::from_slice(bytes).context("invalid manifest")?;
        for d in std::iter::once(&m.config).chain(m.layers.iter()) {
            let blob = self.source.read_all(&d.digest, d.size).await?;
            self.small_blob(&d.digest, blob).await?;
        }
        if let Some(serde_json::Value::Object(s)) = m.extra.get_mut("subject")
            && let Some(new) = s.get("digest").and_then(|d| d.as_str()).and_then(|d| renamed.get(d)).cloned()
        {
            s.insert("digest".into(), new.into());
        }
        let media_type = m.media_type.clone().unwrap_or_else(|| oci::OCI_MANIFEST.into());
        Ok((media_type, Plan::unchanged(bytes, serde_json::to_vec(&m)?)))
    }

    /// Uploads a blob as stored unless the registry has it, checking its digest and size.
    async fn raw_blob(&self, d: &Descriptor, progress: Option<&Layer>) -> anyhow::Result<()> {
        if self.registry.blob(&d.digest).await?.is_some() {
            if let Some(p) = progress {
                p.state("exists");
                self.moved.add(d.size);
                self.totals.lock().await.existing += d.size;
            }
            return Ok(());
        }
        let mut stream = self.source.read(&d.digest, d.size).await?;
        let mut up = self.uploader.file(&d.digest, Some(d.size))?;
        let (mut hasher, mut size) = (Sha256::new(), 0u64);
        if let Some(p) = progress {
            p.state("uploading");
        }
        while let Some(b) = stream.next().await {
            let b = b?;
            hasher.update(&b);
            size += b.len() as u64;
            if progress.is_some() {
                self.moved.add(b.len() as u64);
            }
            up.write(b).await?;
        }
        let digest = format!("sha256:{}", hex::encode(hasher.finalize()));
        if digest != d.digest || size != d.size {
            bail!("blob {} is {digest} ({size} bytes) in the source, the manifest says {} bytes", d.digest, d.size);
        }
        let done = up.finish().await?;
        if let Some(p) = progress {
            p.state("done");
        }
        let mut t = self.totals.lock().await;
        t.registrations.push(Registration { digest, xet_hash: done.hash, size });
        Ok(())
    }

    async fn small_blob(&self, digest: &str, bytes: Bytes) -> anyhow::Result<()> {
        if self.registry.blob(digest).await?.is_some() {
            return Ok(());
        }
        let size = bytes.len() as u64;
        let mut up = self.uploader.file(digest, Some(size))?;
        up.write(bytes).await?;
        let done = up.finish().await?;
        let mut t = self.totals.lock().await;
        t.registrations.push(Registration { digest: digest.into(), xet_hash: done.hash, size });
        Ok(())
    }

    /// Returns the uploaded (or already present) tar size of a layer.
    async fn layer(&self, layer: &Descriptor, diff_id: &str, progress: Option<&Layer>) -> anyhow::Result<u64> {
        let Some(progress) = progress else {
            let blob = self.source.read_all(&layer.digest, layer.size).await?;
            let size = blob.len() as u64;
            self.small_blob(&layer.digest, blob).await?;
            return Ok(size);
        };
        if let Some(existing) = self.registry.blob(diff_id).await? {
            progress.state("exists");
            self.moved.add(layer.size);
            self.totals.lock().await.existing += layer.size;
            return existing.size.with_context(|| format!("the registry gave no size for layer {diff_id}"));
        }
        let stream = self.source.read(&layer.digest, layer.size).await?;
        let upload = self.uploader.file(diff_id, None)?;
        progress.state("uploading");
        let (digest, size, done) = decode_into(stream, upload, self.moved).await?;
        if digest != diff_id {
            bail!("layer {} decompresses to {digest}, the config says {diff_id}", layer.digest);
        }
        progress.state("done");
        let mut t = self.totals.lock().await;
        t.registrations.push(Registration { digest, xet_hash: done.hash, size });
        Ok(size)
    }
}

/// Decompresses a layer (gzip, zstd or plain tar, by magic) into an upload, hashing the tar.
/// Returns (tar digest, tar size, upload); counts the bytes it reads on `read`.
async fn decode_into(
    mut stream: BoxStream<'static, anyhow::Result<Bytes>>,
    mut upload: FileUpload,
    read: &Bar,
) -> anyhow::Result<(String, u64, crate::xet::Uploaded)> {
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
    fed?;
    drained?;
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
        async fn top(&self) -> anyhow::Result<(String, String)> {
            Ok(self.top.clone())
        }
        async fn manifest(&self, digest: &str) -> anyhow::Result<Option<Bytes>> {
            Ok(self.blobs.get(digest).cloned())
        }
        async fn read(&self, digest: &str, _: u64) -> anyhow::Result<BoxStream<'static, anyhow::Result<Bytes>>> {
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
        let children: Vec<_> = plan.children.iter().map(|(d, t, b)| (d.as_str(), t.as_str(), b.clone())).collect();
        assert_eq!(
            children,
            [(image_digest.as_str(), oci::DOCKER_MANIFEST, image), (att_digest.as_str(), oci::OCI_MANIFEST, att)]
        );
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
        let storage =
            move |Path(digest): Path<String>| async move { s.blobs.get(&digest).cloned().ok_or(StatusCode::NOT_FOUND) };
        let app = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route("/v2/{ns}/{name}/manifests/{reference}", get(manifests))
            .route("/v2/{ns}/{name}/blobs/{digest}", get(blobs))
            .route("/storage/{digest}", get(storage));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let image = ImageRef::parse_source(&format!("{addr}/acme/app:v1")).unwrap();
        (Remote::new(&image, None).unwrap(), asked)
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
        let children: Vec<_> = plan.children.iter().map(|(d, _, _)| d.as_str()).collect();
        assert_eq!(children, [image.as_str(), att.as_str()]);
        assert_eq!(blobs.len(), 3);
        // The tag once; the index is not read again by its digest.
        assert_eq!(*asked.lock().unwrap(), ["v1", image.as_str(), att.as_str()]);
        assert_eq!(remote.read_all(&layer, 2).await.unwrap(), layer_bytes);
    }

    type Puts = Arc<std::sync::Mutex<Vec<(String, String, Bytes)>>>;

    /// A loopback destination registry whose Xet storage is in memory; its image (`acme/app:v1`) and
    /// the manifests put to it: (reference, content type, bytes).
    async fn destination() -> (ImageRef, Puts) {
        use axum::Router;
        use axum::extract::Path;
        use axum::http::{HeaderMap, StatusCode, header};
        use axum::routing::{get, head, post, put};

        // The `memory://` CAS still writes shards under the Xet cache: keep them out of ~/.cache.
        static CACHE: std::sync::Once = std::sync::Once::new();
        CACHE.call_once(|| {
            let dir = std::env::temp_dir().join("hf-image-helper-tests");
            // SAFETY: set once, before the first Xet context reads it.
            unsafe { std::env::set_var("HF_XET_CACHE", dir) };
        });
        let puts = Puts::default();
        let log = puts.clone();
        let token = || async { axum::Json(json!({ "casUrl": "memory://", "accessToken": "t", "exp": 4102444800u64 })) };
        let register = |axum::Json(body): axum::Json<serde_json::Value>| async move {
            let n = body["blobs"].as_array().map_or(0, Vec::len);
            axum::Json(json!({ "blobs": vec![json!({ "created": true }); n] }))
        };
        let manifest = move |Path((_, _, reference)): Path<(String, String, String)>, h: HeaderMap, body: Bytes| async move {
            let content_type = h.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or_default();
            log.lock().unwrap().push((reference, content_type.to_string(), body));
            StatusCode::CREATED
        };
        let app = Router::new()
            .route("/v2/", get(|| async { StatusCode::OK }))
            .route("/v2/{ns}/{name}/_hf/xet-token", get(token))
            .route("/v2/{ns}/{name}/_hf/blobs", post(register))
            .route("/v2/{ns}/{name}/blobs/{digest}", head(|| async { StatusCode::NOT_FOUND }))
            .route("/v2/{ns}/{name}/manifests/{reference}", put(manifest));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (ImageRef::parse(&format!("{addr}/acme/app:v1")).unwrap(), puts)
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
        PushOpts { image: image.clone(), token: None, from: Origin::Registry(source.image.clone()), preserve_digests }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_remote_image_is_copied_with_tar_layers_or_as_is() {
        let mut s = Fake::default();
        let (_, diff) = gzipped(&mut s);
        let index = s.blobs[&s.top.1].clone();
        let (remote, _) = serve(s).await;
        let (dst, puts) = destination().await;

        push(&copy(&dst, &remote, false)).await.unwrap();
        let puts = std::mem::take(&mut *puts.lock().unwrap());
        let [(child, child_type, image), (tag, top_type, top)] = &puts[..] else { panic!("{puts:?}") };
        assert_eq!((child_type.as_str(), tag.as_str(), top_type.as_str()), (oci::OCI_MANIFEST, "v1", oci::OCI_INDEX));
        let image: serde_json::Value = serde_json::from_slice(image).unwrap();
        assert_eq!(
            (&image["layers"][0]["digest"], &image["layers"][0]["mediaType"]),
            (&json!(diff), &json!(oci::OCI_LAYER_TAR))
        );
        let top: serde_json::Value = serde_json::from_slice(top).unwrap();
        assert_eq!(top["manifests"][0]["digest"], json!(child));

        let (dst, puts) = destination().await;
        let digest = push(&copy(&dst, &remote, true)).await.unwrap();
        assert_eq!(digest, sha256(&index));
        let puts = puts.lock().unwrap();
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
        let (remote, _) = serve(s).await;
        let (dst, puts) = destination().await;
        let err = push(&copy(&dst, &remote, false)).await.unwrap_err();
        assert_eq!(format!("{err:#}"), format!("blob {layer} does not match its digest"));
        assert!(puts.lock().unwrap().is_empty());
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
    async fn a_remote_blob_over_its_size_is_refused_by_its_content_length() {
        let mut s = Fake::default();
        s.top = (oci::OCI_MANIFEST.into(), s.add(&b"{}"[..]));
        let blob = s.add(&b"abcd"[..]);
        let (remote, _) = serve(s).await;
        let err = remote.read(&blob, 3).await.err().unwrap();
        assert_eq!(err.to_string(), format!("blob {blob} is 4 bytes by its Content-Length, over its 3"));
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

    /// Converts `source` into a loopback destination.
    async fn convert(source: &dyn Source) -> anyhow::Result<Plan> {
        let (dst, _) = destination().await;
        let registry = Registry::new(&dst, None, true)?;
        let uploader = Xet::new(registry.clone())?.uploader().await?;
        let (totals, moved) = (Mutex::new(Totals::default()), Bar::default());
        Ctx { source, registry: &registry, uploader: &uploader, totals: &totals, moved: &moved }.convert().await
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
        assert_eq!(convert(&s).await.unwrap().children.len(), 1);
        let digest = s.add(nested);
        let (remote, _) = serve(s).await;
        let err = convert(&remote).await.err().unwrap();
        assert_eq!(err.to_string(), format!("manifest {digest} is an index: nested indexes are not supported"));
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
}
