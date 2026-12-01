"""The local Docker daemon: where its containerd lives, and the `docker` CLI for build and run."""

from __future__ import annotations

import base64
import itertools
import json
import os
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import click


@dataclass(frozen=True)
class Daemon:
    containerd: str
    """containerd socket of the daemon's image store, as a path on the daemon's host."""
    namespace: str
    snapshotter: str
    platform: str
    """`<os>/<arch>` of the images the daemon runs."""
    rootless: bool

    @classmethod
    def detect(cls) -> Daemon:
        """Requires the containerd image store (Docker 29 default for new installs)."""
        out = output(["info", "--format", "{{json .}}"], "docker info")
        try:
            return cls.parse(json.loads(out))
        except (ValueError, KeyError, TypeError) as e:
            raise click.ClickException("unexpected `docker info` output") from e

    @classmethod
    def parse(cls, info: dict) -> Daemon:
        containerd_store = any(len(kv) > 1 and "snapshotter" in kv[1] for kv in info.get("DriverStatus") or [])
        cd = info.get("Containerd") or {}
        if not (containerd_store and cd.get("Address")):
            raise click.ClickException(
                "Docker is not using the containerd image store; enable it "
                '(`"features": {"containerd-snapshotter": true}` in daemon.json)'
            )
        address = os.environ.get("HF_CONTAINER_CONTAINERD_ADDRESS") or cd["Address"]
        return cls(
            containerd=address.removeprefix("unix://"),
            namespace=cd["Namespaces"]["Containers"],
            snapshotter=info.get("Driver") or "",
            platform=f"{info.get('OSType') or 'linux'}/{info.get('Architecture') or ''}",
            rootless=any("name=rootless" in o for o in info.get("SecurityOptions") or []),
        )


@dataclass(frozen=True)
class Builder:
    """The builder `docker buildx build <args>` would use (`--builder`, `BUILDX_BUILDER`, else the current one)."""

    network: str
    """`docker run --network` value that shares BuildKit's network: `host` when BuildKit runs in the
    daemon's network, else `container:<BuildKit container>`."""

    @classmethod
    def detect(cls, args: list[str]) -> Builder:
        named = option(args, "--builder") or os.environ.get("BUILDX_BUILDER")
        inspect = ["buildx", "inspect", "--bootstrap", *([named] if named else [])]
        return cls.parse(output(inspect, "docker buildx inspect"))

    @classmethod
    def parse(cls, text: str) -> Builder:
        """Parses `docker buildx inspect` output."""
        lines = text.splitlines()
        driver = next((line.removeprefix("Driver:").strip() for line in lines if line.startswith("Driver:")), "docker")
        host_network = any(line.startswith("Driver Options:") and 'network="host"' in line for line in lines)
        if driver == "docker" or (driver == "docker-container" and host_network):
            return cls("host")
        if driver == "docker-container":
            nodes = itertools.dropwhile(lambda line: not line.startswith("Nodes:"), lines)
            node = next((line.removeprefix("Name:").strip() for line in nodes if line.startswith("Name:")), None)
            if not node:
                raise click.ClickException("no node in `docker buildx inspect`")
            return cls(f"container:buildx_buildkit_{node}")
        raise click.ClickException(
            f"the {driver} builder driver is not supported: use the docker driver or a docker-container builder"
        )


def option(args: list[str], name: str) -> str | None:
    """The value of `--name value` or `--name=value` in a docker command line."""
    return next((args[i + 1] for i, a in enumerate(args[:-1]) if a == name), None) or next(
        (a.removeprefix(f"{name}=") for a in args if a.startswith(f"{name}=")), None
    )


def full_name(name: str) -> str:
    """The name Docker's image store gives a local image: `app` is `docker.io/library/app:latest`."""
    path, at, digest = name.partition("@")
    first = path.split("/")[0]
    if "/" not in path:
        full = f"docker.io/library/{path}"
    elif "." in first or ":" in first or first == "localhost":
        full = path
    else:
        full = f"docker.io/{path}"
    if at:
        return f"{full}@{digest}"
    return full if ":" in full.rsplit("/", 1)[-1] else f"{full}:latest"


def output(args: list[str], what: str) -> str:
    """Runs `docker <args>`; returns its stdout."""
    try:
        done = subprocess.run(["docker", *args], capture_output=True, text=True)
    except FileNotFoundError as e:
        raise click.ClickException(f"failed to run `{what}` (is Docker installed?)") from e
    if done.returncode != 0:
        raise click.ClickException(f"{what} failed: {done.stderr.strip()}")
    return done.stdout


def quiet(args: list[str]) -> None:
    output(args, f"docker {' '.join(args)}")


def image_exists(name: str) -> bool:
    done = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", name], capture_output=True)
    return done.returncode == 0


def run(args: list[str], env: dict[str, str] | None = None) -> int:
    """Runs `docker <args>` with inherited stdio; returns its exit code."""
    return subprocess.call(["docker", *args], env=env)


def user_config() -> tuple[Path, dict]:
    """The `docker` CLI's config directory, and its config.json (empty when missing or invalid)."""
    user = Path(os.environ.get("DOCKER_CONFIG") or Path.home() / ".docker")
    try:
        config = json.loads((user / "config.json").read_text())
    except (OSError, ValueError):
        config = {}
    return user, config if isinstance(config, dict) else {}


HUB_SERVER = "https://index.docker.io/v1/"
"""The name Docker saves Docker Hub's login under."""
HELPER_TIMEOUT = 60
SAVED = ("username", "password", "auth", "identitytoken")
"""The fields of an `auths` entry that make a login."""


def login(registry: str) -> dict[str, str]:
    """What `docker login` saved for `registry` (a host, `docker.io` for Docker Hub), read as the
    `docker` CLI does: from its credential helper (`credHelpers`, else `credsStore`), else `auths`.
    `username` and `password`, or `identitytoken`; empty when there is none."""
    _, config = user_config()
    server = HUB_SERVER if registry == "docker.io" else registry
    helpers = config.get("credHelpers")
    helper = helpers.get(server) if isinstance(helpers, dict) else None
    if helper is None:
        helper = config.get("credsStore")
    if isinstance(helper, str) and helper:
        return stored_login(helper, server)
    return saved_login(config.get("auths"), server)


def saved_login(auths: object, server: str) -> dict[str, str]:
    """`server`'s entry in a config's `auths`: under its name, else under a URL of that host."""
    if not isinstance(auths, dict):
        return {}
    entry = auths.get(server)
    if entry is None:
        entry = next((v for k, v in auths.items() if hostname(k) == server), None)
    if not isinstance(entry, dict):
        return {}
    username, password, auth, token = (v if isinstance(v := entry.get(k), str) else "" for k in SAVED)
    if token:
        return {"identitytoken": token}
    if auth:
        try:
            username, _, password = base64.b64decode(auth, validate=True).decode().partition(":")
        except ValueError as e:
            raise click.ClickException(f"invalid `auth` for {server} in Docker's config.json") from e
    return {"username": username, "password": password} if username else {}


def stored_login(helper: str, server: str) -> dict[str, str]:
    """`server`'s login in `docker-credential-<helper>`; empty, with a warning, when it fails."""
    program = f"docker-credential-{helper}"
    try:
        done = subprocess.run([program, "get"], input=server, capture_output=True, text=True, timeout=HELPER_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired) as e:
        click.echo(f"warning: {program} failed ({e.__class__.__name__}); reading {server} without a login", err=True)
        return {}
    if done.returncode != 0:
        why = (done.stdout.strip() or done.stderr.strip()).splitlines()[:1]
        if not why or "credentials not found" not in why[0]:
            reason = why[0][:200] if why else f"exit code {done.returncode}"
            click.echo(f"warning: {program} failed ({reason}); reading {server} without a login", err=True)
        return {}
    try:
        found = json.loads(done.stdout)
        username, secret = found.get("Username") or "", found.get("Secret") or ""
    except (ValueError, AttributeError):
        click.echo(f"warning: unexpected {program} output; reading {server} without a login", err=True)
        return {}
    if username == "<token>":
        return {"identitytoken": secret} if secret else {}
    return {"username": username, "password": secret} if username else {}


def hostname(server: str) -> str:
    """The host of a config key: `https://ghcr.io/v2/` and `ghcr.io` are both `ghcr.io`."""
    return server.removeprefix("http://").removeprefix("https://").split("/")[0]


@contextmanager
def credentials(registry: str, auth: str) -> Iterator[dict[str, str]]:
    """An environment where the `docker` CLI sends `auth` (a config's base64 `user:password`) to
    `registry`, from a config only this user can read; the rest of the user's config applies."""
    user, config = user_config()
    auths, helpers = config.get("auths"), config.get("credHelpers")
    config["auths"] = {**(auths if isinstance(auths, dict) else {}), registry: {"auth": auth}}
    # An empty helper makes the CLI read this registry from `auths`, even with a `credsStore`.
    config["credHelpers"] = {**(helpers if isinstance(helpers, dict) else {}), registry: ""}
    with tempfile.TemporaryDirectory(prefix="hf-container-docker-") as tmp:
        fd = os.open(Path(tmp) / "config.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(config, f)
        for entry in user.iterdir() if user.is_dir() else ():
            if entry.name != "config.json":
                (Path(tmp) / entry.name).symlink_to(entry)
        yield {**os.environ, "DOCKER_CONFIG": tmp}


@contextmanager
def anonymous() -> Iterator[dict[str, str]]:
    """An environment where the `docker` CLI sends no registry credentials, on the same context."""
    user, config = user_config()
    context = config.get("currentContext")
    with tempfile.TemporaryDirectory(prefix="hf-container-docker-") as tmp:
        (Path(tmp) / "config.json").write_text(json.dumps({"currentContext": context} if context else {}))
        if (user / "contexts").is_dir():
            (Path(tmp) / "contexts").symlink_to(user / "contexts")
        yield {**os.environ, "DOCKER_CONFIG": tmp}
