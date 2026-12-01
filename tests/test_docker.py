import base64
import json
import sys
from pathlib import Path

import click
import pytest

from hf_container.docker import Builder, Daemon, full_name, login

INFO = {
    "Driver": "overlayfs",
    "DriverStatus": [["driver-type", "io.containerd.snapshotter.v1"]],
    "Containerd": {"Address": "unix:///run/containerd/containerd.sock", "Namespaces": {"Containers": "moby"}},
    "OSType": "linux",
    "Architecture": "aarch64",
    "SecurityOptions": ["name=seccomp,profile=builtin", "name=cgroupns"],
}


def test_daemon(monkeypatch):
    monkeypatch.delenv("HF_CONTAINER_CONTAINERD_ADDRESS", raising=False)
    d = Daemon.parse(INFO)
    assert d == Daemon("/run/containerd/containerd.sock", "moby", "overlayfs", "linux/aarch64", rootless=False)
    assert Daemon.parse({**INFO, "SecurityOptions": ["name=rootless"]}).rootless
    monkeypatch.setenv("HF_CONTAINER_CONTAINERD_ADDRESS", "/elsewhere.sock")
    assert Daemon.parse(INFO).containerd == "/elsewhere.sock"


def test_daemon_needs_the_containerd_store():
    with pytest.raises(click.ClickException, match="containerd image store"):
        Daemon.parse({**INFO, "DriverStatus": [["Backing Filesystem", "extfs"]]})


def test_builder_networks():
    docker = "Name:          lima\nDriver:        docker\n\nNodes:\nName:             lima\nEndpoint:         lima\n"
    assert Builder.parse(docker).network == "host"
    bridged = "Name:          b\nDriver:        docker-container\n\nNodes:\nName:             b0\nStatus:   running\n"
    assert Builder.parse(bridged).network == "container:buildx_buildkit_b0"
    host = 'Name: b\nDriver: docker-container\n\nNodes:\nName: b0\nDriver Options: network="host"\n'
    assert Builder.parse(host).network == "host"
    with pytest.raises(click.ClickException):
        Builder.parse("Name: k\nDriver: kubernetes\n")


def test_local_names():
    assert full_name("app") == "docker.io/library/app:latest"
    assert full_name("acme/app:v1") == "docker.io/acme/app:v1"
    assert full_name("127.0.0.1:5055/acme/app") == "127.0.0.1:5055/acme/app:latest"
    assert full_name("cr.hf.co/acme/app:v1") == "cr.hf.co/acme/app:v1"
    d = "sha256:" + "a" * 64
    assert full_name(f"app@{d}") == f"docker.io/library/app@{d}"


@pytest.fixture
def docker_config(monkeypatch, tmp_path: Path):
    """Writes a Docker config.json; credential helpers are looked up in `tmp_path/bin` only."""
    (tmp_path / "bin").mkdir()
    monkeypatch.setenv("DOCKER_CONFIG", str(tmp_path))
    monkeypatch.setenv("PATH", str(tmp_path / "bin"))

    def write(config: dict) -> None:
        (tmp_path / "config.json").write_text(json.dumps(config))

    return write


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def credential_helper(tmp_path: Path, name: str, script: str) -> None:
    """`docker-credential-<name>`, running `script` with the server address read from stdin."""
    path = tmp_path / "bin" / f"docker-credential-{name}"
    path.write_text(f"#!{sys.executable}\nimport json, sys\nserver = sys.stdin.read()\n{script}\n")
    path.chmod(0o755)


def test_logins_saved_in_the_config(docker_config):
    docker_config({})
    assert login("ghcr.io") == {}
    docker_config(
        {
            "auths": {
                "https://index.docker.io/v1/": {"auth": b64("hub:pw:with:colons")},
                "https://ghcr.io/v2/": {"auth": b64("octo:ghp")},
                "quay.io": {"username": "q", "password": "qpw"},
                "registry.example": {"auth": b64("u:p"), "identitytoken": "refresh"},
                "nvcr.io": {},
            }
        }
    )
    assert login("docker.io") == {"username": "hub", "password": "pw:with:colons"}
    assert login("ghcr.io") == {"username": "octo", "password": "ghp"}
    assert login("quay.io") == {"username": "q", "password": "qpw"}
    assert login("registry.example") == {"identitytoken": "refresh"}
    assert login("nvcr.io") == {} and login("gcr.io") == {}
    docker_config({"auths": {"ghcr.io": {"auth": "!!"}}})
    with pytest.raises(click.ClickException, match="invalid `auth` for ghcr.io"):
        login("ghcr.io")


def test_logins_in_credential_helpers(docker_config, tmp_path: Path, capsys):
    store = (
        'logins = {"https://index.docker.io/v1/": ["hub", "hpw"], "ghcr.io": ["<token>", "refresh"]}\n'
        'if server not in logins: print("credentials not found in native keychain"); sys.exit(1)\n'
        "print(json.dumps({'ServerURL': server, 'Username': logins[server][0], 'Secret': logins[server][1]}))"
    )
    credential_helper(tmp_path, "store", store)
    credential_helper(tmp_path, "ecr", "print(json.dumps({'Username': 'AWS', 'Secret': 'ecr-' + server}))")
    credential_helper(tmp_path, "broken", "print('error getting credentials: locked', file=sys.stderr); sys.exit(1)")
    docker_config(
        {
            "credsStore": "store",
            "credHelpers": {"1.dkr.ecr.example.com": "ecr", "quay.io": "", "nvcr.io": "broken", "gcr.io": "gone"},
            "auths": {"quay.io": {"auth": b64("q:qpw")}, "ghcr.io": {"auth": b64("ignored:pw")}},
        }
    )
    assert login("docker.io") == {"username": "hub", "password": "hpw"}
    assert login("ghcr.io") == {"identitytoken": "refresh"}
    assert login("1.dkr.ecr.example.com") == {"username": "AWS", "password": "ecr-1.dkr.ecr.example.com"}
    assert login("quay.io") == {"username": "q", "password": "qpw"}
    assert login("registry.example") == {}
    assert capsys.readouterr().err == ""
    assert login("nvcr.io") == {} and login("gcr.io") == {}
    err = capsys.readouterr().err.splitlines()
    assert err == [
        "warning: docker-credential-broken failed (error getting credentials: locked); reading nvcr.io without a login",
        "warning: docker-credential-gone failed (FileNotFoundError); reading gcr.io without a login",
    ]
