"""`hf container`: the commands. The data plane runs in the helper container (see `helper`)."""

from __future__ import annotations

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import click

from . import docker
from .docker import Builder, Daemon
from .helper import LAYOUT, Failed, Helper, Layout
from .reference import ImageRef, gets_hf_token, source_registry

BUILD_FLAGS = ("--push", "--load", "--output", "-o")
"""`docker buildx build` flags that `hf container build` sets."""
PASSTHROUGH = {"ignore_unknown_options": True, "allow_interspersed_args": False}


@click.group()
@click.option(
    "--token",
    help="Hugging Face token (default: HF_TOKEN, then the token `hf auth login` saved). "
    "Sent only to cr.hf.co and the registries in HF_CONTAINER_TOKEN_REGISTRIES.",
)
@click.version_option(package_name="hf-container")
@click.pass_context
def cli(ctx: click.Context, token: str | None) -> None:
    """Fast build, push, pull and run on the Hugging Face registry."""
    ctx.obj = token


ARCHITECTURES = {"386", "amd64", "arm", "arm64", "loong64", "mips64", "mips64le", "ppc64le", "riscv64", "s390x"}
ARCHITECTURES |= {"aarch64", "armel", "armhf", "armv6l", "armv7l", "i386", "x86", "x86-64", "x86_64"}
"""What a lone DOCKER_DEFAULT_PLATFORM may name, Docker's spellings included: `linux/<it>`."""


def pick_platform(asked: str | None, daemon: Daemon) -> tuple[str, bool]:
    """The platform to pull, and whether it was asked for: `--platform`, else DOCKER_DEFAULT_PLATFORM,
    else the daemon's, as `docker pull` and `docker run` pick it."""
    if asked:
        return asked, True
    if default := os.environ.get("DOCKER_DEFAULT_PLATFORM"):
        parts = default.split("/")
        if len(parts) == 1 and default.lower() in ARCHITECTURES:
            return f"linux/{default}", True
        if len(parts) in (2, 3) and all(parts):
            return default, True
        raise click.ClickException(f"DOCKER_DEFAULT_PLATFORM={default} is not <os>/<arch>[/<variant>] or <arch>")
    return daemon.platform, False


def hf_token(explicit: str | None) -> str | None:
    if explicit:
        return explicit
    from huggingface_hub import get_token

    return get_token()


@cli.command(context_settings={"ignore_unknown_options": True})
@click.option("-t", "--tag", required=True, help="Image to build and push: <registry>/<namespace>/<name>[:<tag>].")
@click.argument("args", nargs=-1, type=click.UNPROCESSED)
@click.pass_obj
def build(token: str | None, tag: str, args: tuple[str, ...]) -> None:
    """Build with `docker buildx build` and push: no gzip, only new chunks are uploaded.

    ARGS go to `docker buildx build` (context, -f, --platform, --build-arg...).
    """
    if own := next((a for a in args if a.split("=")[0] in BUILD_FLAGS), None):
        raise click.ClickException(f"{own} is set by hf container build")
    image = ImageRef.parse(tag)
    start = time.monotonic()
    with ThreadPoolExecutor(2) as pool:
        detecting = pool.submit(Daemon.detect), pool.submit(Builder.detect, list(args))
        daemon, builder = (f.result() for f in detecting)
    serve = ["serve", f"{image.registry}/{image.repo}"]
    with Helper(daemon, builder.network).start(serve, hf_token(token)) as helper:
        endpoint = json.loads(helper.line())
        gw_name = f"{endpoint['addr']}/{image.repo}:{image.tag_or_latest()}"
        output = (
            f"type=image,name={gw_name},push=true,registry.insecure=true,"
            "compression=uncompressed,force-compression=true,oci-mediatypes=true"
        )
        with docker.credentials(endpoint["addr"], endpoint["auth"]) as env:
            code = docker.run(["buildx", "build", *args, "--output", output], env)
        summary = helper.result(helper.stop())
    if code != 0:
        raise click.ClickException(f"docker buildx build failed (exit code {code})")
    digest = next((d for r, d in reversed(summary["pushed"]) if r == image.tag_or_latest()), None)
    if digest is None:
        raise click.ClickException("the build pushed no image")
    if docker.image_exists(gw_name):
        docker.quiet(["image", "tag", gw_name, image.tagged()])
        docker.quiet(["image", "rm", gw_name])
    click.echo(
        f"built and pushed {image.tagged()} ({digest[:19]}) in {time.monotonic() - start:.1f}s: "
        f"{summary['blobs_uploaded']} blobs uploaded ({human_bytes(summary['bytes_new'])} new after dedup), "
        f"{summary['blobs_skipped']} already there",
        err=True,
    )
    click.echo(digest)


@cli.command()
@click.argument("image")
@click.option("--from", "source", help="Local image name or `oci:<dir>` (default: the local image named like IMAGE).")
@click.option(
    "--preserve-digests",
    is_flag=True,
    help="Push blobs and manifests as stored: digests match `docker push`, compressed layers don't dedupe.",
)
@click.pass_obj
def push(token: str | None, image: str, source: str | None, preserve_digests: bool) -> None:
    """Push a local image (or an OCI layout) as uncompressed layers through Xet."""
    ref = ImageRef.parse(image)
    daemon = Daemon.detect()
    layout = None
    if source and source.startswith("oci:"):
        layout = Layout(Path(source.removeprefix("oci:")), writable=False)
        source = f"oci:{LAYOUT}"
    else:
        source = docker.full_name(source) if source else ref.tagged()
    op = ["push", str(ref), "--from", source, *(["--preserve-digests"] if preserve_digests else [])]
    click.echo(Helper(daemon).run(op, hf_token(token), layout)["digest"])


@cli.command()
@click.argument("source")
@click.argument("image")
@click.option(
    "--preserve-digests",
    is_flag=True,
    help="Push blobs and manifests as the source has them: same digests, compressed layers don't dedupe.",
)
@click.pass_obj
def copy(token: str | None, source: str, image: str, preserve_digests: bool) -> None:
    """Copy an image from any registry to IMAGE, every platform, without pulling it into Docker.

    SOURCE is named as for `docker pull` (e.g. `vllm/vllm-openai:v0.11.0`, `ghcr.io/org/app`). A private
    SOURCE needs `docker login <registry>` first: copy reads it with the login Docker saved (on cr.hf.co,
    with the Hugging Face token). IMAGE without a tag takes SOURCE's (`latest` when SOURCE is by digest).
    Layers are converted to tar as `push` does; --preserve-digests keeps the source's digests.
    """
    ref = ImageRef.parse(image)
    if ref.digest:
        raise click.ClickException(f"{image}: copy pushes to a tag, not a digest")
    op = ["copy", *(["--preserve-digests"] if preserve_digests else []), "--", source, str(ref)]
    registry = source_registry(source)
    login = {} if gets_hf_token(registry) else docker.login(registry)
    # Nothing to read from or write to Docker's store: no containerd socket, any image store.
    click.echo(Helper(None).run(op, hf_token(token), lines=(json.dumps(login),))["digest"])


@cli.command()
@click.argument("image")
@click.option(
    "--platform", help="<os>/<arch>[/<variant>] (default: DOCKER_DEFAULT_PLATFORM, else the daemon's platform)."
)
@click.option(
    "-o",
    "--output",
    type=click.Path(file_okay=False, path_type=Path),
    help="Write an OCI layout here instead of the Docker image store.",
)
@click.pass_obj
def pull(token: str | None, image: str, platform: str | None, output: Path | None) -> None:
    """Pull straight from Xet into Docker's containerd store (or an OCI layout with -o)."""
    ref = ImageRef.parse(image)
    daemon = Daemon.detect()
    op = ["pull", str(ref), "--platform", pick_platform(platform, daemon)[0]]
    layout = None
    if output is not None:
        output.mkdir(parents=True, exist_ok=True)
        layout = Layout(output, writable=True)
        op += ["--output", LAYOUT]
        if owner := Layout.owner(daemon):
            op += ["--owner", owner]
    click.echo(Helper(daemon).run(op, hf_token(token), layout)["digest"])


@cli.command(context_settings=PASSTHROUGH)
@click.argument("args", nargs=-1, required=True, type=click.UNPROCESSED)
@click.pass_obj
def run(token: str | None, args: tuple[str, ...]) -> None:
    """`docker run`, pulling first (fast) when the local image is missing, stale or lacks the platform asked for."""
    at = next((i for i, a in enumerate(args) if not a.startswith("-") and parse_or_none(a)), None)
    if at is None:
        raise click.ClickException("no <registry>/<namespace>/<name> image in the arguments")
    image = ImageRef.parse(args[at])
    daemon = Daemon.detect()
    platform, asked = pick_platform(docker.option(list(args[:at]), "--platform"), daemon)
    # Docker runs no other platform than one asked for: the helper then checks the local image has it.
    helper = Helper(daemon, env={"HF_CONTAINER_PLATFORM_ASKED": "1"} if asked else None)
    helper.run(["pull", str(image), "--platform", platform, "--if-stale"], hf_token(token))
    sys.stdout.flush()
    sys.stderr.flush()
    os.execvp("docker", ["docker", "run", *args])


@cli.command()
@click.argument("image")
@click.pass_obj
def delete(token: str | None, image: str) -> None:
    """Delete an image from the registry by digest, once no tag references it."""
    ref = ImageRef.parse(image)
    if not ref.digest:
        raise click.ClickException(f"{image}: delete takes a digest (remove tags with hf container untag)")
    digest = Helper(Daemon.detect()).run(["delete", str(ref)], hf_token(token))["digest"]
    click.echo(f"deleted {ref.registry}/{ref.repo}@{digest}", err=True)
    click.echo(digest)


@cli.command()
@click.argument("image")
@click.pass_obj
def untag(token: str | None, image: str) -> None:
    """Remove a tag from the registry; the image stays, by digest, until deleted."""
    ref = ImageRef.parse(image)
    if not ref.tag or ref.digest:
        raise click.ClickException(f"{image}: expected <registry>/<namespace>/<name>:<tag>")
    digest = Helper(Daemon.detect()).run(["untag", str(ref)], hf_token(token))["digest"]
    click.echo(f"untagged {ref.tagged()}; the image stays as {ref.registry}/{ref.repo}@{digest}", err=True)
    click.echo(digest)


def parse_or_none(s: str) -> ImageRef | None:
    try:
        return ImageRef.parse(s)
    except click.ClickException:
        return None


def human_bytes(n: int) -> str:
    v, units = float(n), ["B", "kB", "MB", "GB", "TB"]
    u = 0
    while v >= 1000 and u < len(units) - 1:
        v /= 1000
        u += 1
    return f"{n} B" if u == 0 else f"{v:.1f} {units[u]}"


def main() -> None:
    if sys.platform == "win32":
        sys.exit("error: hf container does not support Windows yet")
    try:
        cli(prog_name="hf container")
    except Failed as e:
        sys.exit(e.code)


def main_as_hf_image() -> None:
    """`hf image`, the name before 0.7: says how to move to `hf container`, then runs it."""
    click.echo(
        "warning: hf image is now hf container: hf extensions remove image && hf extensions install hf-container",
        err=True,
    )
    main()
