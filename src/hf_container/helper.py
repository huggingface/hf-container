"""The helper: the `hf-container-helper` that the CLI runs as a container next to the Docker daemon (in
its VM on macOS, in rootlesskit's namespace for rootless Docker), where containerd's socket and
BuildKit's network are local, or as a binary on this machine for `copy`. The HF token is the first line
of its stdin; for `copy`, the second is the source registry's Docker login (JSON). The next line, or EOF,
stops it. It prints its results as JSON lines."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

import click

from ._pin import HELPER_IMAGE
from .docker import Daemon, anonymous, image_exists
from .progress import Progress
from .reference import ImageRef

CACHE_VOLUME = "hf-container-cache"
"""Named volume holding the Xet caches (`HF_CONTAINER_CACHE_VOLUME` overrides)."""
CACHE_DIR = "/cache"
CONTAINERD_SOCKET = "/run/hf-container/containerd.sock"
LAYOUT = "/layout"
"""Where an OCI layout is mounted."""
FORWARDED = (
    "HF_CONTAINER_CONCURRENCY",
    "HF_CONTAINER_CHUNK_CACHE_BYTES",
    "HF_CONTAINER_INSECURE_REGISTRIES",
    "HF_CONTAINER_TOKEN_REGISTRIES",
    "HF_CONTAINER_LOG",
)
"""Settings the helper inherits, passed by name so values stay off the command line."""


def forwarded(name: str) -> bool:
    """Whether the helper inherits the setting `name`."""
    return name in FORWARDED or (name.startswith("HF_XET_") and name != "HF_XET_CACHE")


class Failed(Exception):
    """The helper exited with this code, after reporting its error."""

    def __init__(self, code: int):
        super().__init__(f"the helper container exited with code {code}")
        self.code = code


@dataclass(frozen=True)
class Layout:
    """An OCI layout directory on the host, mounted at `LAYOUT`."""

    path: Path
    writable: bool

    @staticmethod
    def owner(daemon: Daemon) -> str | None:
        """`<uid>:<gid>` for what the helper writes, when its root is the host's (rootful Linux)."""
        if sys.platform != "linux" or daemon.rootless:
            return None
        return f"{os.getuid()}:{os.getgid()}"


def native(env: dict[str, str]) -> dict[str, str]:
    """`env` for the `docker` commands that pull and run the helper image: it runs on the daemon's own
    platform, whatever DOCKER_DEFAULT_PLATFORM picks for the user's images."""
    return {k: v for k, v in env.items() if k != "DOCKER_DEFAULT_PLATFORM"}


def helper_image() -> str:
    return os.environ.get("HF_CONTAINER_HELPER_IMAGE") or HELPER_IMAGE


def pinned_helper_image() -> ImageRef:
    """The helper image, refused unless pinned by digest: what native `copy` downloads and `copy --job` runs,
    handing it the token."""
    image = helper_image()
    if "@" not in image:
        raise click.ClickException(
            f"the helper image {image} is not pinned by digest (<image>@sha256:…); "
            "for copy, HF_CONTAINER_HELPER_BIN runs a local helper binary"
        )
    return ImageRef.parse(image)


class Helper:
    """Runs helper containers against one daemon's image store, or none (`copy`, `remove`); with `binary`,
    runs that helper binary on this machine instead, without Docker (`copy`)."""

    def __init__(
        self,
        daemon: Daemon | None,
        network: str = "host",
        env: dict[str, str] | None = None,
        binary: Path | None = None,
    ):
        self.image = helper_image()
        self.binary = binary
        self.daemon = daemon
        self.network = network
        """`docker run --network`: BuildKit's network, or the daemon's."""
        self.env = env or {}
        """Set in the helper's environment: options that a helper older than this CLI ignores."""

    def command(self, op: list[str], layout: Layout | None = None) -> list[str]:
        if self.binary:
            return [str(self.binary), *op]
        volume = os.environ.get("HF_CONTAINER_CACHE_VOLUME") or CACHE_VOLUME
        cmd = ["docker", "run", "--rm", "-i", "--init", "--network", self.network]
        store = layout is None and self.daemon is not None
        if store:
            cmd += ["-v", f"{self.daemon.containerd}:{CONTAINERD_SOCKET}"]
        elif layout is not None:
            src = layout.path.resolve()
            if "," in str(src):
                raise click.ClickException(f"{src}: an OCI layout path cannot contain a comma")
            mount = f"type=bind,src={src},dst={LAYOUT}"
            cmd += ["--mount", mount if layout.writable else f"{mount},readonly"]
        cmd += ["-v", f"{volume}:{CACHE_DIR}", "-e", f"HF_XET_CACHE={CACHE_DIR}"]
        for name in sorted(os.environ):
            if forwarded(name):
                cmd += ["-e", name]
        for name, value in sorted(self.env.items()):
            cmd += ["-e", f"{name}={value}"]
        cmd.append(self.image)
        if store:
            d = self.daemon
            cmd += ["--containerd", CONTAINERD_SOCKET, "--namespace", d.namespace, "--snapshotter", d.snapshotter]
        return cmd + op

    def fetch(self) -> None:
        """Pulls the pinned image without credentials when missing: it is public, and a stale login is refused."""
        if self.image != HELPER_IMAGE or image_exists(self.image):
            return
        click.echo(f"Pulling the helper image {self.image.split('@')[0]}", err=True)
        with anonymous() as env:
            # On failure, `docker run` pulls it with the user's credentials and reports why.
            subprocess.run(["docker", "pull", "-q", self.image], env=native(env), capture_output=True)

    def start(
        self,
        op: list[str],
        token: str | None,
        layout: Layout | None = None,
        progress: Progress | None = None,
        lines: tuple[str, ...] = (),
    ) -> Running:
        """Starts `op` and hands it the token, then `lines`; with `progress`, its stderr is printed above it."""
        try:
            if self.binary is None:
                self.fetch()
            proc = subprocess.Popen(
                self.command(op, layout),
                env=native(dict(os.environ)),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE if progress else None,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as e:
            if self.binary:
                raise click.ClickException(
                    f"failed to run {self.binary}: {e.strerror or e}. Set HF_HOME to a writable filesystem "
                    "that allows executables, or HF_CONTAINER_HELPER_BIN to a helper binary for this machine"
                ) from e
            if isinstance(e, FileNotFoundError):
                raise click.ClickException("failed to run docker (is Docker installed?)") from e
            raise click.ClickException(f"failed to run docker: {e}") from e
        running = Running(proc, progress)
        for line in (token or "", *lines):
            running.send(line)
        return running

    def run(self, op: list[str], token: str | None, layout: Layout | None = None, lines: tuple[str, ...] = ()) -> dict:
        """Runs `op` to completion, drawing its progress; returns its result."""
        with self.start(op, token, layout, Progress(), lines) as running:
            return running.result(running.wait())


class Running:
    """A helper at work; leaving its `with` block stops it."""

    def __init__(self, proc: subprocess.Popen, progress: Progress | None = None):
        self.proc = proc
        self.progress = progress
        self.logs: threading.Thread | None = None
        if progress and proc.stderr:
            self.logs = threading.Thread(target=self.forward, args=(progress,), daemon=True)
            self.logs.start()

    def __enter__(self) -> Running:
        return self

    def __exit__(self, *exc) -> None:
        if self.proc.poll() is None:
            self.close()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def send(self, line: str) -> None:
        try:
            self.proc.stdin.write(f"{line}\n")
            self.proc.stdin.flush()
        except BrokenPipeError:
            pass

    def line(self) -> str:
        """The next line the helper prints."""
        line = self.proc.stdout.readline()
        if not line:
            self.exit()
            raise click.ClickException("the helper stopped early")
        return line.rstrip("\n")

    def stop(self) -> list[str]:
        """Stops the helper; returns the rest of what it printed."""
        self.send("")
        return self.wait()

    def wait(self) -> list[str]:
        """The rest of what the helper prints, its progress drawn."""
        lines = list(Running.draw(self.proc.stdout, self.progress))
        self.exit()
        return lines

    @staticmethod
    def draw(lines: Iterable[str], progress: Progress | None) -> Iterator[str]:
        """The helper's output lines that are not progress; progress lines are drawn on `progress`."""
        for line in lines:
            line = line.rstrip("\n")
            if progress and line.startswith("{") and progress.event(Running.parse(line)):
                continue
            yield line

    def forward(self, progress: Progress) -> None:
        """Prints the helper's stderr above `progress`."""
        for line in self.proc.stderr:
            progress.log(line.rstrip("\n"))

    @staticmethod
    def parse(line: str) -> dict:
        try:
            event = json.loads(line)
        except ValueError:
            return {}
        return event if isinstance(event, dict) else {}

    @staticmethod
    def result(lines: list[str]) -> dict:
        try:
            return json.loads(lines[-1])
        except (IndexError, ValueError) as e:
            raise click.ClickException("unexpected helper output") from e

    def close(self) -> None:
        try:
            self.proc.stdin.close()
        except BrokenPipeError:
            pass

    def exit(self) -> None:
        self.close()
        code = self.proc.wait()
        if self.logs:
            self.logs.join()
        if code == 0:
            return
        if code == 125:
            raise click.ClickException("Docker could not start the helper container: see its error above")
        if code < 0:
            raise click.ClickException("the helper was killed")
        raise Failed(code)
