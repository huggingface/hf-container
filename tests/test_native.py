import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path

import click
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
    bad = next(d for d, b in registry.blobs.items() if b == layer("hf-container-helper", b"linux binary"))
    registry.blobs[bad] = layer("hf-container-helper", b"tampered")
    with pytest.raises(click.ClickException, match="does not match its digest"):
        install(registry, registry.index, "linux", "amd64", tmp_path / "bin")
    assert not (tmp_path / "bin").exists()


def test_binary_is_downloaded_once(monkeypatch, tmp_path: Path):
    registry = FakeRegistry()
    monkeypatch.delenv("HF_CONTAINER_HELPER_BIN", raising=False)
    monkeypatch.setattr(native, "cache_dir", lambda: tmp_path)
    monkeypatch.setattr(native, "this_platform", lambda: ("darwin", "arm64"))
    monkeypatch.setattr(native, "Registry", lambda ref: registry)
    image = f"{registry.name}:1.0.0@{registry.index}"
    path = native.binary(image)
    assert path == tmp_path / f"{registry.index.removeprefix('sha256:')}-darwin-arm64" / "hf-container-helper"
    registry.blobs.clear()
    assert native.binary(image) == path
    with pytest.raises(click.ClickException, match="not pinned by digest"):
        native.binary(f"{registry.name}:dev")
    monkeypatch.setenv("HF_CONTAINER_HELPER_BIN", "/opt/helper")
    assert native.binary(f"{registry.name}:dev") == Path("/opt/helper")
