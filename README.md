# hf containers

Fast build, push, pull and run of container images on the Hugging Face registry (`cr.hf.co`), as
an [`hf` CLI extension](https://huggingface.co/docs/huggingface_hub/guides/cli-extensions).

```console
$ hf containers create acme/app [--private]           # the repository, once, before the first push
$ hf containers build -t cr.hf.co/acme/app:v2 .        # your Dockerfile, your buildx
$ hf containers tag app cr.hf.co/acme/app:v2           # name a local image, like docker tag
$ hf containers push cr.hf.co/acme/app:v2              # an image already in your Docker store
$ hf containers copy busybox cr.hf.co/acme/busybox     # from any registry, without Docker; private ones after docker login
$ hf containers copy --job vllm/vllm-openai cr.hf.co/acme/vllm   # the same, in a Hugging Face Job
$ hf containers pull cr.hf.co/acme/app:v2 [-o dir]     # into Docker, or an OCI layout
$ hf containers run --rm cr.hf.co/acme/app:v2          # pulls first if needed, then docker run
$ hf containers remove cr.hf.co/acme/app:v2            # the tag (rm for short); the image stays, by digest
$ hf containers remove cr.hf.co/acme/app:v2 --image    # the tag, and its image unless still referenced
$ hf containers remove cr.hf.co/acme/app@sha256:…      # an image no tag points to
$ hf containers delete acme/app                        # the repository, with all its images
```

Images stay plain OCI: anything pushed with `hf containers` pulls with `docker pull`, and
`hf containers pull` reads images pushed with `docker push`.

## Install

```console
$ hf extensions install hf-containers
```

`hf containers` was `hf container` in 0.7 and `hf image` before. Those installs keep working, and
once updated say how to move: `hf extensions remove container && hf extensions install hf-containers`
(`remove image` for `hf image`). From `hf image`, the `HF_IMAGE_*` variables are now
`HF_CONTAINER_*`, and `docker volume rm hf-image-cache` frees the old Xet caches.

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

## How it runs

`hf containers` is a small Python CLI that drives `docker`. Except for `copy`, the work runs in a helper
container next to the Docker daemon: [`hf-container-helper`](helper) (Rust), with containerd's socket
and a named volume for the Xet caches. `build` runs it in BuildKit's network and points `docker buildx build` at it.
The same path covers rootful and rootless Docker on Linux, and Docker in a macOS VM (tested with
Docker Desktop and Lima).

`copy` needs no Docker: it runs the helper binary on your machine, downloaded on first use from the
pinned helper image (whose index also holds macOS binaries) into `$HF_HOME/hf-container/helper`, each
step checked against its digest. The binary runs only while no other user can replace it (yours, not
writable by group or others). Its Xet caches are huggingface_hub's: `$HF_XET_CACHE`, else
`$HF_HOME/xet`. When the image has no binary for your machine, or the download fails, `copy` goes
through Docker as the other commands do. `copy --job` runs it in a [Hugging Face Job](https://huggingface.co/docs/huggingface_hub/guides/jobs)
on the helper image instead: the bytes never go through your machine. The Job gets the token, and the
source's Docker login if any, as secrets; it stops after 2 hours. Both need the helper image to be
pinned by digest.

The macOS binaries and the helper's `--hostless` mode come with the first release after 1.1.0. With an
older pinned helper, `copy` on macOS goes through Docker, and `copy --job` fails.

OCI layouts (`pull -o`, `push --from oci:<dir>`) are bind-mounted into the helper: on macOS the
directory must be shared with the VM, and writable for `pull -o`.

The Hugging Face token goes on the helper's stdin, never on a command line or in its logs (in a Job,
it is the `HF_TOKEN` secret, read by `hf-container-helper --hostless`). The helper sends it to cr.hf.co's token endpoint on the Hub, and to no other registry unless
`HF_CONTAINER_TOKEN_REGISTRIES` lists it.

## Requirements

- For every command but `copy`: Docker with the [containerd image store](https://docs.docker.com/engine/storage/containerd/)
  (the default for new Docker 29 installs), rootful or rootless, on Linux or in a macOS VM. The
  classic graphdriver store and Windows are not supported.
- For `build`: the `docker` builder driver, or a `docker-container` builder.
- A Hugging Face token with access to the image's repository: `hf auth login`, `HF_TOKEN`, or
  `--token`. Pushes need the repository to exist: `hf containers create`, the
  [Hub](https://huggingface.co/new-container) or its API create it.
- The helper image, pulled on first use without registry credentials:
  `cr.hf.co/huggingface/hf-container-helper` (public, linux/amd64 and linux/arm64, plus the darwin
  binaries `copy` runs), pinned by digest for each version.

## Configuration

| Variable | Default | |
|---|---|---|
| `DOCKER_DEFAULT_PLATFORM` | the daemon's platform | the platform `pull` and `run` take without `--platform`, as for `docker pull` and `docker run` (`amd64` alone is `linux/amd64`) |
| `HF_CONTAINER_CONCURRENCY` | 6 | blobs transferred at once, across an image's platforms; also manifests fetched and put at once |
| `HF_CONTAINER_CHUNK_CACHE_BYTES` | 0 (off) | Xet chunk cache for pulls, in bytes: re-pulls of rebuilt layers get cheaper, cold pulls slower |
| `HF_CONTAINER_CACHE_VOLUME` | `hf-container-cache` | named volume for the helper's Xet caches |
| `HF_CONTAINER_HELPER_IMAGE` | pinned for each version | the helper image (also the image of `copy --job`) |
| `HF_CONTAINER_HELPER_BIN` | downloaded from the helper image (which must then be pinned by digest) | the helper binary `copy` runs |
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
$ export HF_CONTAINER_HELPER_BIN=$PWD/helper/target/release/hf-container-helper   # what copy runs (cargo build --release)
$ scripts/dev-install.sh                                                # `hf containers` runs this checkout
```

`scripts/release.sh X.Y.Z` bumps the version, publishes its helper image (the Release workflow),
pins it by digest and opens the PR: merging that PR releases the version.

## License

[Apache 2.0](LICENSE)
