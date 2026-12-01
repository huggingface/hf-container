"""Image references: `<registry>/<namespace>/<name>[:<tag>][@<digest>]`."""

from __future__ import annotations

import os
from dataclasses import dataclass

import click

DOCKER_HUB = "docker.io"
HF_REGISTRY = "cr.hf.co"


@dataclass(frozen=True)
class ImageRef:
    registry: str
    repo: str
    """`<namespace>/<name>`."""
    tag: str | None = None
    digest: str | None = None

    @classmethod
    def parse(cls, s: str) -> ImageRef:
        rest, at, digest = s.partition("@")
        registry, slash, path = rest.partition("/")
        if not slash:
            raise click.ClickException(f"{s!r}: expected <registry>/<namespace>/<name>")
        if not ("." in registry or ":" in registry or registry == "localhost"):
            raise click.ClickException(f"{s!r} has no registry host (expected e.g. cr.hf.co/<namespace>/<name>)")
        head, colon, tag = path.rpartition(":")
        if colon and "/" not in tag:
            path = head
        else:
            tag = ""
        parts = path.split("/")
        if len(parts) != 2 or not all(parts):
            raise click.ClickException(f"{s!r}: the repository must be <namespace>/<name>")
        if at and (not digest.startswith("sha256:") or len(digest) != 71):
            raise click.ClickException(f"{s!r}: invalid digest")
        return cls(registry.lower(), path, tag or None, digest if at else None)

    def tag_or_latest(self) -> str:
        return self.tag or "latest"

    def tagged(self) -> str:
        """`<registry>/<repo>:<tag>`, the name local images get."""
        return f"{self.registry}/{self.repo}:{self.tag_or_latest()}"

    def __str__(self) -> str:
        tag = f":{self.tag}" if self.tag else ""
        digest = f"@{self.digest}" if self.digest else ""
        return f"{self.registry}/{self.repo}{tag}{digest}"


def source_registry(source: str) -> str:
    """The registry host of an image named as for `docker pull`: `docker.io` when it names none."""
    first, slash, _ = source.partition("@")[0].partition("/")
    if not slash or not ("." in first or ":" in first or first == "localhost"):
        return DOCKER_HUB
    host = first.lower()
    return DOCKER_HUB if host in ("index.docker.io", "registry-1.docker.io") else host


def gets_hf_token(registry: str) -> bool:
    """cr.hf.co and the registries in `HF_CONTAINER_TOKEN_REGISTRIES`: the helper sends them the HF token."""
    listed = os.environ.get("HF_CONTAINER_TOKEN_REGISTRIES", "").split(",")
    return registry == HF_REGISTRY or any(r.strip().lower() == registry for r in listed)
