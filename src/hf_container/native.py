"""The helper binary, run on this machine without Docker (`copy`). It comes from the helper image, whose
index also lists darwin/amd64 and darwin/arm64 entries holding only the binary: Docker never picks them,
this module does. Each step is checked against the digest that names it, from the pinned index down to
the layer, and the cached binary is run only while no other user can replace it. Imported by `copy`
only: tarfile stays out of the other commands' startup."""

from __future__ import annotations

import hashlib
import io
import json
import os
import platform
import re
import sys
import tarfile
from pathlib import Path

import click
import httpx2
from huggingface_hub.errors import OfflineModeIsEnabled
from huggingface_hub.utils import get_session

from .helper import pinned_helper_image
from .reference import ImageRef

BINARY = "hf-container-helper"
INDEX_TYPES = ("application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json")
MANIFEST_TYPES = ("application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json")
TIMEOUT = 60
"""Seconds per request: the session has no timeout of its own."""


class Unavailable(Exception):
    """No helper binary for this machine: none in the image for its platform, or the download failed."""


def this_platform() -> tuple[str, str]:
    machine = platform.machine().lower()
    return sys.platform, {"x86_64": "amd64", "aarch64": "arm64"}.get(machine, machine)


def binary() -> Path:
    """The helper binary: HF_CONTAINER_HELPER_BIN, else the helper image's, downloaded once into the cache."""
    if local := os.environ.get("HF_CONTAINER_HELPER_BIN"):
        # Absolute: a bare name would be looked up on PATH.
        return Path(local).absolute()
    ref = pinned_helper_image()
    os_name, arch = this_platform()
    root = cache_dir()
    path = root / f"{ref.digest.removeprefix('sha256:')}-{os_name}-{arch}" / BINARY
    if not path.is_file():
        click.echo(f"Downloading the helper for {os_name}/{arch} from {ref}", err=True)
        install(Registry(ref), ref.digest, os_name, arch, path)
    for p in (root.parent, root, path.parent, path):
        trusted(p)
    return path


def cache_dir() -> Path:
    from huggingface_hub import constants

    return Path(constants.HF_HOME) / "hf-container" / "helper"


def trusted(path: Path) -> None:
    """Refuses `path` when another user could replace the binary it holds: not ours, or group/other-writable."""
    st = path.stat()
    if st.st_uid != os.getuid() or st.st_mode & 0o022:
        raise click.ClickException(
            f"{path} is not yours or is writable by others: the helper is not run from it "
            "(remove it, or set HF_CONTAINER_HELPER_BIN)"
        )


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
    try:
        # Created owner-writable only, whatever the umask: `trusted` checks them on every run.
        for d in reversed([path.parent, *path.parent.parents][:3]):
            if not d.exists():
                d.mkdir(parents=True)
                d.chmod(0o755)
        partial = path.with_suffix(f".{os.getpid()}")
        partial.write_bytes(data)
        partial.chmod(0o755)
        partial.replace(path)
    except OSError as e:
        raise click.ClickException(
            f"failed to write the helper to {path}: {e.strerror or e}. Set HF_HOME to a writable directory, "
            "or HF_CONTAINER_HELPER_BIN to a helper binary"
        ) from e


class Registry:
    """Anonymous reads of one public repository, as `docker pull` does them, through huggingface_hub's
    session (its proxies and trust store)."""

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
        headers = {"Accept": ", ".join(accept)} if accept else {}
        if self.token:
            # The session drops it on the blob redirect to the CDN, another origin.
            headers["Authorization"] = f"Bearer {self.token}"
        resp = self.request(url, headers)
        if resp.status_code == 401 and self.token is None:
            self.token = self.anonymous_token(resp.headers.get("WWW-Authenticate", ""))
            return self.fetch(url, accept)
        if resp.status_code != 200:
            raise Unavailable(f"failed to download the helper from {self.name}: HTTP {resp.status_code}")
        return resp.content

    def anonymous_token(self, challenge: str) -> str:
        params = dict(re.findall(r'(\w+)="([^"]*)"', challenge))
        if not challenge.lower().startswith("bearer ") or "realm" not in params:
            raise Unavailable(f"failed to download the helper from {self.name}: unexpected registry challenge")
        query = "&".join(f"{k}={params[k]}" for k in ("service", "scope") if k in params)
        resp = self.request(f"{params['realm']}?{query}", {})
        try:
            return resp.json()["token"]
        except (KeyError, ValueError) as e:
            raise Unavailable(f"{self.name}: no anonymous registry token (HTTP {resp.status_code})") from e

    def request(self, url: str, headers: dict[str, str]) -> httpx2.Response:
        try:
            return get_session().get(url, headers=headers, timeout=TIMEOUT)
        except (httpx2.HTTPError, OfflineModeIsEnabled) as e:
            raise Unavailable(f"failed to download the helper from {self.name}: {e}") from e
