# hf container

Fast build, push, pull and run of container images on the Hugging Face registry (`cr.hf.co`), as
an [`hf` CLI extension](https://huggingface.co/docs/huggingface_hub/guides/cli-extensions).

```console
$ hf container build -t cr.hf.co/acme/app:v2 .        # your Dockerfile, your buildx
$ hf container push cr.hf.co/acme/app:v2              # an image already in your Docker store
$ hf container copy busybox cr.hf.co/acme/busybox     # from any registry, without Docker's store
$ hf container pull cr.hf.co/acme/app:v2 [-o dir]     # into Docker, or an OCI layout
$ hf container run --rm cr.hf.co/acme/app:v2          # pulls first if needed, then docker run
$ hf container untag cr.hf.co/acme/app:v2             # the tag; the image stays, by digest
$ hf container delete cr.hf.co/acme/app@sha256:…      # an image no tag points to
```

Images stay plain OCI: anything pushed with `hf container` pulls with `docker pull`, and
`hf container pull` reads images pushed with `docker push`.

## Install

```console
$ hf extensions install hf-container
```

`hf container` was `hf image` until 0.7. An `hf image` install keeps working, and once updated says
how to move: `hf extensions remove image && hf extensions install hf-container`. The `HF_IMAGE_*`
variables are now `HF_CONTAINER_*`, and the Xet caches start over in a new volume:
`docker volume rm hf-image-cache` frees the old one.

## Why it is fast

- **Layers are stored as uncompressed tar** (digest = the layer's `diff_id`), so
  [Xet](https://huggingface.co/docs/hub/xet) deduplicates them chunk by chunk across versions,
  images and users. Rebuilding a 2 GB layer that changed by 100 MB uploads ~100 MB. A pull
  downloads each layer it lacks in full, unless `HF_CONTAINER_CHUNK_CACHE_BYTES` sets a chunk cache
  ([configuration](#configuration)).
- **No gzip.** BuildKit exports uncompressed layers, push and pull never compress, and unpacking a
  plain tar runs at disk speed.
- **Bytes go straight between your machine and Xet**, over many connections. The registry only sees
  manifests and small registration calls.
- **Builds push into a local endpoint**: layers the registry already has are never read, new ones
  stream to Xet as BuildKit exports them.
- **Pulls write into containerd**, Docker's image store, and unpack layers as they land.

Because layers are stored as tar, pushing an image with compressed layers gives it a new digest.
`push --preserve-digests` pushes blobs and manifests as stored, still straight to Xet: same digests
as `docker push`, so signatures and pins by digest keep working, but compressed layers don't
deduplicate chunk by chunk.

## Copy from another registry

`hf container copy SOURCE IMAGE` brings an image from Docker Hub, ghcr.io, quay.io, nvcr.io or any other
registry to cr.hf.co, every platform of it. The helper streams each layer from the source registry
into Xet, not through Docker's image store, and converts layers to tar as `push` does
(`--preserve-digests` keeps the source's digests). A layer whose download breaks off, or stalls for a
minute, starts over from its first byte, up to four times in all. SOURCE is named as for `docker pull` (`busybox`,
`vllm/vllm-openai:v0.11.0`, `ghcr.io/org/app@sha256:…`); IMAGE without a tag takes SOURCE's.

A private source is read with the login `docker login` saved for its registry: from Docker's
credential helper (`credHelpers`, `credsStore`) or `auths` in `~/.docker/config.json`, as the
`docker` CLI finds it. The CLI hands it to the helper on its stdin, never on a command line or in
the environment. It goes only to that registry and the token endpoint the registry names, over https
(plain http only for a registry that is itself http), never to cr.hf.co or Hugging Face, and never
across a redirect. Without a login, the source is read anonymously; if the registry refuses, log in
with `docker login <registry>` (`docker login` for Docker Hub). cr.hf.co and the registries in
`HF_CONTAINER_TOKEN_REGISTRIES` get the Hugging Face token instead. `copy` doesn't use Docker's image
store, so it works with the classic one too.

## How it runs

`hf container` is a small Python CLI that drives `docker`. The work runs in a helper container next
to the Docker daemon: [`hf-container-helper`](helper) (Rust), with containerd's socket (except for `copy`)
and a named volume for the Xet caches. `build` runs it in BuildKit's network and points `docker buildx build` at it.
The same path covers rootful and rootless Docker on Linux, and Docker in a macOS VM (tested with
Docker Desktop and Lima).

OCI layouts (`pull -o`, `push --from oci:<dir>`) are bind-mounted into the helper: on macOS the
directory must be shared with the VM, and writable for `pull -o`.

The Hugging Face token goes on the helper's stdin, never on a command line, in its environment or in
its logs. The helper sends it to cr.hf.co's token endpoint on the Hub, and to no other registry unless
`HF_CONTAINER_TOKEN_REGISTRIES` lists it.

## Requirements

- Docker with the [containerd image store](https://docs.docker.com/engine/storage/containerd/)
  (the default for new Docker 29 installs), rootful or rootless, on Linux or in a macOS VM. The
  classic graphdriver store (except for `copy`) and Windows are not supported.
- For `build`: the `docker` builder driver, or a `docker-container` builder.
- A Hugging Face token with access to the image's repository: `hf auth login`, `HF_TOKEN`, or
  `--token`.
- The helper image, pulled on first use without registry credentials:
  `cr.hf.co/huggingface/hf-container-helper` (public, linux/amd64 and linux/arm64), pinned by digest
  for each version.

## Configuration

| Variable | Default | |
|---|---|---|
| `DOCKER_DEFAULT_PLATFORM` | the daemon's platform | the platform `pull` and `run` take without `--platform`, as for `docker pull` and `docker run` (`amd64` alone is `linux/amd64`) |
| `HF_CONTAINER_CONCURRENCY` | 6 | blobs transferred at once, across an image's platforms; also manifests fetched and put at once |
| `HF_CONTAINER_CHUNK_CACHE_BYTES` | 0 (off) | Xet chunk cache for pulls, in bytes: re-pulls of rebuilt layers get cheaper, cold pulls slower |
| `HF_CONTAINER_CACHE_VOLUME` | `hf-container-cache` | named volume for the helper's Xet caches |
| `HF_CONTAINER_HELPER_IMAGE` | pinned for each version | the helper image |
| `HF_CONTAINER_CONTAINERD_ADDRESS` | from `docker info` | containerd's socket, on the daemon's host |
| `HF_CONTAINER_INSECURE_REGISTRIES` | | comma-separated `host:port` served over plain HTTP (loopback always is) |
| `HF_CONTAINER_TOKEN_REGISTRIES` | | comma-separated `host:port` that get the Hugging Face token besides cr.hf.co (dev registries), at an https token endpoint, or any for a plain-HTTP registry |
| `HF_CONTAINER_LOG` | `warn` | the helper's log filter (`RUST_LOG` syntax) |
| `HF_XET_*` | | xet-core settings, passed to the helper |

## Development

```console
$ uv run ruff check && uv run pytest                                     # the CLI
$ cd helper && cargo clippy --all-targets -- -D warnings && cargo test   # the helper (needs protoc)
$ DOCKER_BUILD=1 scripts/helper-image.sh                                 # hf-container-helper:dev, built in your daemon
$ export HF_CONTAINER_HELPER_IMAGE=hf-container-helper:dev
$ scripts/dev-install.sh                                                 # `hf container` runs this checkout
```

`scripts/release.sh X.Y.Z` bumps the version, publishes its helper image (the Release workflow),
pins it by digest and opens the PR: merging that PR releases the version.

## License

[Apache 2.0](LICENSE)
