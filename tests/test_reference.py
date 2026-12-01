import click
import pytest

from hf_container.reference import ImageRef, gets_hf_token, source_registry


def test_parses_references():
    r = ImageRef.parse("cr.hf.co/acme/app:v1")
    assert (r.registry, r.repo, r.tag) == ("cr.hf.co", "acme/app", "v1")
    r = ImageRef.parse("127.0.0.1:5055/acme/app")
    assert (r.tag, r.tag_or_latest(), str(r)) == (None, "latest", "127.0.0.1:5055/acme/app")
    d = "sha256:" + "a" * 64
    r = ImageRef.parse(f"localhost:5000/a/b:t@{d}")
    assert (r.digest, r.tagged(), str(r)) == (d, "localhost:5000/a/b:t", f"localhost:5000/a/b:t@{d}")
    assert ImageRef.parse("CR.HF.CO/a/b").registry == "cr.hf.co"


@pytest.mark.parametrize("s", ["acme/app:v1", "cr.hf.co/app", "cr.hf.co/a/b/c", "cr.hf.co/a/b@sha256:abc", "cr.hf.co"])
def test_rejects_references(s):
    with pytest.raises(click.ClickException):
        ImageRef.parse(s)


def test_source_registries():
    d = "sha256:" + "a" * 64
    for hub in ["busybox", "vllm/vllm-openai:v0.11.0", f"acme/app@{d}", "docker.io/a/b", "Index.Docker.io/a/b"]:
        assert source_registry(hub) == "docker.io", hub
    assert source_registry("registry-1.docker.io/library/busybox") == "docker.io"
    assert source_registry("GHCR.io/org/team/app:v1") == "ghcr.io"
    assert source_registry("localhost:5000/app") == "localhost:5000"
    assert source_registry("localhost/app") == "localhost"
    assert source_registry(f"nvcr.io/nvidia/pytorch@{d}") == "nvcr.io"


def test_registries_that_get_the_hf_token(monkeypatch):
    monkeypatch.setenv("HF_CONTAINER_TOKEN_REGISTRIES", " Registry.example:5000 ,other.example")
    assert gets_hf_token("cr.hf.co") and gets_hf_token("registry.example:5000")
    assert not gets_hf_token("ghcr.io") and not gets_hf_token("registry.example")
    monkeypatch.delenv("HF_CONTAINER_TOKEN_REGISTRIES")
    assert not gets_hf_token("other.example") and not gets_hf_token("docker.io")
