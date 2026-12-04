"""The helper binary, run on this machine without Docker (`copy`). It comes from the pinned helper image,
whose index also lists darwin/amd64 and darwin/arm64 entries holding only the binary: Docker never picks
them, this module does. Each step is checked against the digest that names it, from the pinned index
down to the layer."""

from __future__ import annotations

import hashlib
import io
import json
import os
import platform
import re
import stat
import sys
import tarfile
import urllib.error
import urllib.request
from pathlib import Path

import click

from ._pin import HELPER_IMAGE

BINARY = "hf-container-helper"
ARCHES = {"x86_64": "amd64", "amd64": "amd64", "arm64": "arm64", "aarch64": "arm64"}
INDEX_TYPES = ("application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json")
MANIFEST_TYPES = ("application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json")
TIMEOUT = 60


class Unavailable(Exception):
    """The pinned helper image has no binary for this platform."""


def this_platform() -> tuple[str, str]:
    os_name = {"linux": "linux", "darwin": "darwin"}.get(sys.platform, sys.platform)
    machine = platform.machine().lower()
    return os_name, ARCHES.get(machine, machine)


def binary() -> Path:
    """The helper binary: HF_CONTAINER_HELPER_BIN, else the pinned image's, downloaded once into the cache."""
    if local := os.environ.get("HF_CONTAINER_HELPER_BIN"):
        return Path(local)
    name, digest = HELPER_IMAGE.split("@")
    os_name, arch = this_platform()
    path = cache_dir() / f"{digest.removeprefix('sha256:')}-{os_name}-{arch}" / BINARY
    if not path.is_file():
        click.echo(f"Downloading the helper for {os_name}/{arch} from {name}", err=True)
        install(Registry(name), digest, os_name, arch, path)
    return path


def cache_dir() -> Path:
    from huggingface_hub import constants

    return Path(constants.HF_HOME) / "hf-container" / "helper"


def install(registry: Registry, digest: str, os_name: str, arch: str, path: Path) -> None:
    index = registry.get_json(f"manifests/{digest}", digest, INDEX_TYPES)
    entry = next(
        (
            m
            for m in index.get("manifests", [])
            if m.get("platform", {}).get("os") == os_name and m.get("platform", {}).get("architecture") == arch
        ),
        None,
    )
    if entry is None:
        raise Unavailable(f"{registry.name}@{digest} has no helper for {os_name}/{arch}")
    manifest = registry.get_json(f"manifests/{entry['digest']}", entry["digest"], MANIFEST_TYPES)
    # The binary is the image's last layer, on top of distroless for Linux, alone for macOS.
    layer = manifest["layers"][-1]["digest"]
    with tarfile.open(fileobj=io.BytesIO(registry.get(f"blobs/{layer}", layer)), mode="r:*") as tar:
        member = tar.getmember(BINARY)
        data = tar.extractfile(member).read()
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(f".{os.getpid()}")
    partial.write_bytes(data)
    partial.chmod(partial.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    partial.replace(path)


class Registry:
    """Anonymous reads of one public repository, as `docker pull` does them."""

    def __init__(self, name: str):
        host, _, repo = name.partition("/")
        self.name = name
        self.base = f"https://{host}/v2/{repo.rsplit(':', 1)[0]}"
        self.token: str | None = None

    def get_json(self, path: str, digest: str, accept: tuple[str, ...]) -> dict:
        return json.loads(self.get(path, digest, accept))

    def get(self, path: str, digest: str, accept: tuple[str, ...] = ()) -> bytes:
        """`path`'s body, checked against `digest`."""
        body = self.fetch(f"{self.base}/{path}", accept)
        if f"sha256:{hashlib.sha256(body).hexdigest()}" != digest:
            raise click.ClickException(f"{self.name}: {path} does not match its digest")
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
