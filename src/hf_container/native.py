"""The helper binary, run on this machine without Docker (`copy`). It comes from the helper image, whose
index also lists darwin/amd64 and darwin/arm64 entries holding only the binary: Docker never picks them,
this module does. Each step is checked against the digest that names it, from the pinned index down to
the layer. Imported by `copy` only: urllib and tarfile stay out of the other commands' startup."""

from __future__ import annotations

import hashlib
import io
import json
import os
import platform
import re
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

import click

from .reference import ImageRef

BINARY = "hf-container-helper"
INDEX_TYPES = ("application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json")
MANIFEST_TYPES = ("application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json")
TIMEOUT = 60


class Unavailable(Exception):
    """The helper image has no binary for this platform."""


def this_platform() -> tuple[str, str]:
    machine = platform.machine().lower()
    return sys.platform, {"x86_64": "amd64", "aarch64": "arm64"}.get(machine, machine)


def binary(image: str) -> Path:
    """The helper binary: HF_CONTAINER_HELPER_BIN, else `image`'s, downloaded once into the cache."""
    if local := os.environ.get("HF_CONTAINER_HELPER_BIN"):
        return Path(local)
    if "@" not in image:
        raise click.ClickException(
            f"{image} is not pinned by digest: set HF_CONTAINER_HELPER_BIN to run a local helper"
        )
    ref = ImageRef.parse(image)
    os_name, arch = this_platform()
    path = cache_dir() / f"{ref.digest.removeprefix('sha256:')}-{os_name}-{arch}" / BINARY
    if not path.is_file():
        click.echo(f"Downloading the helper for {os_name}/{arch} from {ref}", err=True)
        install(Registry(ref), ref.digest, os_name, arch, path)
    return path


def cache_dir() -> Path:
    from huggingface_hub import constants

    return Path(constants.HF_HOME) / "hf-container" / "helper"


def install(registry: Registry, digest: str, os_name: str, arch: str, path: Path) -> None:
    for entry in registry.get_json("manifests", digest, INDEX_TYPES).get("manifests", []):
        p = entry.get("platform", {})
        if (p.get("os"), p.get("architecture")) == (os_name, arch):
            break
    else:
        raise Unavailable(f"{registry.name}@{digest} has no helper for {os_name}/{arch}")
    manifest = registry.get_json("manifests", entry["digest"], MANIFEST_TYPES)
    # The binary is the image's last layer, on top of distroless for Linux, alone for macOS.
    layer = manifest["layers"][-1]["digest"]
    with tarfile.open(fileobj=io.BytesIO(registry.get("blobs", layer)), mode="r:*") as tar:
        data = tar.extractfile(tar.getmember(BINARY)).read()
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(f".{os.getpid()}")
    partial.write_bytes(data)
    partial.chmod(0o755)
    partial.replace(path)


class Registry:
    """Anonymous reads of one public repository, as `docker pull` does them."""

    def __init__(self, ref: ImageRef):
        self.name = f"{ref.registry}/{ref.repo}"
        self.base = f"https://{ref.registry}/v2/{ref.repo}"
        self.token: str | None = None

    def get_json(self, kind: str, digest: str, accept: tuple[str, ...]) -> dict:
        return json.loads(self.get(kind, digest, accept))

    def get(self, kind: str, digest: str, accept: tuple[str, ...] = ()) -> bytes:
        """The manifest or blob (`kind`) named by `digest`, checked against it."""
        body = self.fetch(f"{self.base}/{kind}/{digest}", accept)
        if f"sha256:{hashlib.sha256(body).hexdigest()}" != digest:
            raise click.ClickException(f"{self.name}: {kind}/{digest} does not match its digest")
        return body

    def fetch(self, url: str, accept: tuple[str, ...]) -> bytes:
        request = urllib.request.Request(url, headers={"Accept": ", ".join(accept)} if accept else {})
        if self.token:
            # Not carried over the blob redirect to the CDN.
            request.add_unredirected_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT) as resp:
                return resp.read()
        except urllib.error.HTTPError as e:
            if e.code == 401 and self.token is None:
                self.token = anonymous_token(e.headers.get("WWW-Authenticate", ""), self.name)
                return self.fetch(url, accept)
            raise click.ClickException(f"failed to download the helper from {self.name}: HTTP {e.code}") from e
        except urllib.error.URLError as e:
            raise click.ClickException(f"failed to download the helper from {self.name}: {e.reason}") from e


def anonymous_token(challenge: str, name: str) -> str:
    params = dict(re.findall(r'(\w+)="([^"]*)"', challenge))
    if not challenge.lower().startswith("bearer ") or "realm" not in params:
        raise click.ClickException(f"{name}: unexpected registry challenge")
    query = "&".join(f"{k}={params[k]}" for k in ("service", "scope") if k in params)
    try:
        with urllib.request.urlopen(f"{params['realm']}?{query}", timeout=TIMEOUT) as resp:
            return json.load(resp)["token"]
    except (urllib.error.URLError, KeyError, ValueError) as e:
        raise click.ClickException(f"{name}: failed to get an anonymous registry token") from e
