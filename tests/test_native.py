import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path

import click
import httpx2
import pytest

from hf_container import native
from hf_container.native import Registry, Unavailable, install
from hf_container.reference import ImageRef


def digest(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def layer(name: str, data: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        info = tarfile.TarInfo(name)
        info.size, info.mode = len(data), 0o755
        tar.addfile(info, io.BytesIO(data))
    return gzip.compress(buf.getvalue(), mtime=0)


class FakeRegistry(Registry):
    """A pinned helper index: linux/amd64 on top of a base layer, darwin/arm64 alone."""

    def __init__(self):
        super().__init__(ImageRef.parse("cr.hf.co/huggingface/hf-container-helper:1.0.0"))
        self.blobs: dict[str, bytes] = {}
        entries = []
        for (os_name, arch), layers in {
            ("linux", "amd64"): [layer("etc/base", b"distroless"), layer("hf-container-helper", b"linux binary")],
            ("darwin", "arm64"): [layer("hf-container-helper", b"darwin binary")],
        }.items():
            manifest = json.dumps({"layers": [{"digest": self.put(data)} for data in layers]}).encode()
            entries.append({"digest": self.put(manifest), "platform": {"os": os_name, "architecture": arch}})
        entries.append({"digest": self.put(b"{}"), "platform": {"os": "unknown", "architecture": "unknown"}})
        self.index = self.put(json.dumps({"manifests": entries}).encode())

    def put(self, data: bytes) -> str:
        self.blobs[digest(data)] = data
        return digest(data)

    def fetch(self, url: str, accept: tuple[str, ...]) -> bytes:
        return self.blobs[url.rsplit("/", 1)[1]]


@pytest.mark.parametrize(
    ("os_name", "arch", "binary"), [("linux", "amd64", b"linux binary"), ("darwin", "arm64", b"darwin binary")]
)
def test_install_takes_the_platform_binary(tmp_path: Path, os_name: str, arch: str, binary: bytes):
    registry = FakeRegistry()
    path = tmp_path / "helper" / "hf-container-helper"
    install(registry, registry.index, os_name, arch, path)
    assert path.read_bytes() == binary
    assert path.stat().st_mode & 0o111 == 0o111
    assert [p.name for p in path.parent.iterdir()] == ["hf-container-helper"]


def test_install_without_the_platform():
    registry = FakeRegistry()
    with pytest.raises(Unavailable, match="has no helper for darwin/amd64$"):
        install(registry, registry.index, "darwin", "amd64", Path("unused"))


def test_install_checks_every_digest(tmp_path: Path):
    registry = FakeRegistry()
    pinned = digest(b"the index pinned")
    registry.blobs[pinned] = registry.blobs[registry.index]
    with pytest.raises(click.ClickException, match="does not match its digest"):
        install(registry, pinned, "linux", "amd64", tmp_path / "bin")
    for kind in (b'{"layers"', layer("hf-container-helper", b"linux binary")):
        tampered = FakeRegistry()
        target = next(d for d, b in tampered.blobs.items() if b.startswith(kind) and b"distroless" not in b)
        tampered.blobs[target] += b" "
        with pytest.raises(click.ClickException, match="does not match its digest"):
            install(tampered, tampered.index, "linux", "amd64", tmp_path / "bin")
    assert not (tmp_path / "bin").exists()


@pytest.fixture
def cached(monkeypatch, tmp_path: Path) -> FakeRegistry:
    """`native.binary()` against a FakeRegistry, as darwin/arm64, with its cache in `tmp_path`."""
    registry = FakeRegistry()
    monkeypatch.delenv("HF_CONTAINER_HELPER_BIN", raising=False)
    monkeypatch.setenv("HF_CONTAINER_HELPER_IMAGE", f"{registry.name}:1.0.0@{registry.index}")
    monkeypatch.setattr(native, "cache_dir", lambda: tmp_path / "helper")
    monkeypatch.setattr(native, "this_platform", lambda: ("darwin", "arm64"))
    monkeypatch.setattr(native, "Registry", lambda ref: registry)
    return registry


def test_binary_is_downloaded_once(cached: FakeRegistry, tmp_path: Path):
    path = native.binary()
    assert path == tmp_path / "helper" / f"{cached.index.removeprefix('sha256:')}-darwin-arm64" / "hf-container-helper"
    assert path.read_bytes() == b"darwin binary"
    cached.blobs.clear()
    assert native.binary() == path


def test_binary_needs_a_pinned_image_or_a_local_one(cached: FakeRegistry, monkeypatch, tmp_path: Path):
    monkeypatch.setenv("HF_CONTAINER_HELPER_IMAGE", f"{cached.name}:dev")
    with pytest.raises(click.ClickException, match="not pinned by digest"):
        native.binary()
    monkeypatch.setenv("HF_CONTAINER_HELPER_BIN", "bin/helper")
    monkeypatch.chdir(tmp_path)
    assert native.binary() == tmp_path / "bin" / "helper"


def test_binary_others_can_replace_is_refused(cached: FakeRegistry):
    path = native.binary()
    for target in (path, path.parent):
        target.chmod(0o775)
        with pytest.raises(click.ClickException, match="is not yours or is writable by others"):
            native.binary()
        target.chmod(0o755)
    assert native.binary() == path


def test_a_failed_download_is_unavailable(monkeypatch):
    class Refusing:
        def get(self, url, **kwargs):
            raise httpx2.ConnectError("connection refused")

    monkeypatch.setattr(native, "get_session", lambda: Refusing())
    registry = Registry(ImageRef.parse("cr.hf.co/huggingface/hf-container-helper:1.0.0"))
    with pytest.raises(
        Unavailable, match="failed to download the helper from cr.hf.co/huggingface/hf-container-helper"
    ):
        registry.get("manifests", digest(b"index"))
