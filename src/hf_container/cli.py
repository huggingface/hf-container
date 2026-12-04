"""`hf containers`: the commands. The data plane runs in the helper, a container or a binary (see `helper`)."""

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
from .helper import LAYOUT, Failed, Helper, Layout, pinned_helper_image
from .job import copy_in_job
from .reference import HF_REGISTRY, ImageRef, gets_hf_token, source_registry

BUILD_FLAGS = ("--push", "--load", "--output", "-o")
"""`docker buildx build` flags that `hf containers build` sets."""
PASSTHROUGH = {"ignore_unknown_options": True, "allow_interspersed_args": False}


class Commands(click.Group):
    """The commands, and their aliases."""

    ALIASES = {"rm": "remove"}

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        return super().get_command(ctx, self.ALIASES.get(cmd_name, cmd_name))


@click.group(cls=Commands)
@click.option(
    "--token",
    help="Hugging Face token (default: HF_TOKEN, then the token `hf auth login` saved). "
    "Sent only to cr.hf.co and the registries in HF_CONTAINER_TOKEN_REGISTRIES.",
)
@click.version_option(package_name="hf-containers")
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


@cli.command()
@click.argument("repo")
@click.option(
    "--private",
    is_flag=True,
    help="Only members of the namespace can pull (default: the namespace's default visibility).",
)
@click.option("--description", help="A short description, shown on the repository's page (500 characters at most).")
@click.option("--resource-group-id", help="Put the repository in this Resource Group (Team and Enterprise orgs).")
@click.option("--exist-ok", is_flag=True, help="Succeed when the repository already exists, leaving it as it is.")
@click.pass_obj
def create(
    token: str | None, repo: str, private: bool, description: str | None, resource_group_id: str | None, exist_ok: bool
) -> None:
    """Create a container repository on the Hub, before the first push. Prints its URL.

    REPO is <namespace>/<name>, or the image name cr.hf.co/<namespace>/<name>.
    """
    from huggingface_hub import constants
    from huggingface_hub.errors import HfHubHTTPError
    from huggingface_hub.utils import build_hf_headers, get_session, hf_raise_for_status

    name = repo_name(repo)
    if not (token := hf_token(token)):
        raise click.ClickException("no Hugging Face token: hf auth login, HF_TOKEN or --token")
    body: dict[str, object] = {"private": True} if private else {}
    if description:
        body["description"] = description
    if resource_group_id:
        body["resourceGroupId"] = resource_group_id
    res = get_session().post(
        f"{constants.ENDPOINT}/api/containers/{name}", headers=build_hf_headers(token=token), json=body
    )
    if res.status_code == 409:
        if not exist_ok:
            raise click.ClickException(f"{name} already exists (--exist-ok to accept it)")
        click.echo(f"{name} already exists", err=True)
    else:
        try:
            hf_raise_for_status(res)
        except HfHubHTTPError as e:
            raise click.ClickException(f"could not create {name}: {e}") from None
    try:
        url = res.json().get("url")
    except (ValueError, AttributeError):
        url = None
    click.echo(url or f"{constants.ENDPOINT}/containers/{name}")


@cli.command(context_settings={"ignore_unknown_options": True})
@click.option(
    "-t",
    "--tag",
    "tags",
    multiple=True,
    required=True,
    help="Image to build and push: <registry>/<namespace>/<name>[:<tag>] (repeatable for the same repository).",
)
@click.argument("args", nargs=-1, type=click.UNPROCESSED)
@click.pass_obj
def build(token: str | None, tags: tuple[str, ...], args: tuple[str, ...]) -> None:
    """Build with `docker buildx build` and push: no gzip, only new chunks are uploaded.

    ARGS go to `docker buildx build` (context, -f, --platform, --build-arg...).
    """
    if own := next((a for a in args if a.split("=")[0] in BUILD_FLAGS), None):
        raise click.ClickException(f"{own} is set by hf containers build")
    images = list({ref.tagged(): ref for ref in (ImageRef.parse(t) for t in tags)}.values())
    first = images[0]
    if any((i.registry, i.repo) != (first.registry, first.repo) for i in images[1:]):
        raise click.ClickException("all -t/--tag values must target the same repository")
    start = time.monotonic()
    with ThreadPoolExecutor(2) as pool:
        detecting = pool.submit(Daemon.detect), pool.submit(Builder.detect, list(args))
        daemon, builder = (f.result() for f in detecting)
    serve = ["serve", f"{first.registry}/{first.repo}"]
    with Helper(daemon, builder.network).start(serve, hf_token(token)) as helper:
        endpoint = json.loads(helper.line())
        gw_names = [f"{endpoint['addr']}/{i.repo}:{i.tag_or_latest()}" for i in images]
        name = f'"name={",".join(gw_names)}"' if len(gw_names) > 1 else f"name={gw_names[0]}"
        output = (
            f"type=image,{name},push=true,registry.insecure=true,"
            "compression=uncompressed,force-compression=true,oci-mediatypes=true"
        )
        with docker.credentials(endpoint["addr"], endpoint["auth"]) as env:
            code = docker.run(["buildx", "build", *args, "--output", output], env)
        summary = helper.result(helper.stop())
    if code != 0:
        raise click.ClickException(f"docker buildx build failed (exit code {code})")
    pushed = dict(summary["pushed"])
    if missing := [i.tagged() for i in images if i.tag_or_latest() not in pushed]:
        if len(missing) == len(images):
            raise click.ClickException("the build pushed no image")
        raise click.ClickException(f"the build did not push {', '.join(missing)}")
    digest = pushed[first.tag_or_latest()]
    for image, gw_name in zip(images, gw_names, strict=True):
        if docker.image_exists(gw_name):
            docker.quiet(["image", "tag", gw_name, image.tagged()])
            docker.quiet(["image", "rm", gw_name])
    names = ", ".join(i.tagged() for i in images)
    click.echo(
        f"built and pushed {names} ({digest[:19]}) in {time.monotonic() - start:.1f}s: "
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
@click.option(
    "--job",
    is_flag=True,
    help="Copy in a Hugging Face Job instead of on this machine (the source's login goes as a Job secret).",
)
@click.pass_obj
def copy(token: str | None, source: str, image: str, preserve_digests: bool, job: bool) -> None:
    """Copy an image from any registry to IMAGE, every platform, without Docker.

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
    if job:
        click.echo(copy_in_job(str(pinned_helper_image()), op, hf_token(token), login))
        return
    from . import native

    try:
        helper = Helper(None, binary=native.binary())
    except native.Unavailable as e:
        click.echo(f"{e}: copying through Docker", err=True)
        helper = Helper(None)
    click.echo(helper.run(op, hf_token(token), lines=(json.dumps(login),))["digest"])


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
@click.argument("source")
@click.argument("target")
def tag(source: str, target: str) -> None:
    """Name the local image SOURCE as TARGET, like `docker tag`, to push it with `hf containers push TARGET`."""
    ref = ImageRef.parse(target)
    if ref.digest:
        raise click.ClickException(f"{target}: a tag, not a digest")
    docker.output(["image", "tag", source, ref.tagged()], "docker image tag")


@cli.command()
@click.argument("images", metavar="IMAGE...", nargs=-1, required=True)
@click.option(
    "--image", "with_image", is_flag=True, help="After each tag, remove its image too, unless still referenced."
)
@click.pass_obj
def remove(token: str | None, images: tuple[str, ...], with_image: bool) -> None:
    """Remove tags or images from the registry (alias: rm).

    IMAGE is a tag, `<registry>/<namespace>/<name>:<tag>`, or an image, `…@<digest>`. Removing a tag
    keeps its image, by digest; --image removes it too, unless another tag or an index references it.
    An image is removed once no tag or index references it. IMAGEs are removed in order, past
    failures; the exit code is 1 when any failed.
    """
    refs = [removable(image, with_image) for image in images]
    op = ["remove", *map(str, refs), *(["--image"] if with_image else [])]
    # Nothing to read from or write to Docker's store: no containerd socket, any image store.
    removed = Helper(None).run(op, hf_token(token))["removed"]
    failed = False
    for ref, r in zip(refs, removed, strict=True):
        if error := r.get("error"):
            click.echo(f"error: {error}", err=True)
            failed = True
            continue
        by_digest = f"{ref.registry}/{ref.repo}@{r['digest']}"
        if ref.digest:
            click.echo(f"removed {by_digest}", err=True)
        elif with_image and not r.get("kept"):
            click.echo(f"removed tag {ref} and its image {by_digest}", err=True)
        else:
            click.echo(f"removed tag {ref}; the image stays as {by_digest}", err=True)
            if kept := r.get("kept"):
                click.echo(f"warning: {kept}", err=True)
        click.echo(r["digest"])
    if failed:
        sys.exit(1)


@cli.command()
@click.argument("repo")
@click.option("-y", "--yes", is_flag=True, help="Delete without asking.")
@click.option("--missing-ok", is_flag=True, help="Succeed when the repository does not exist.")
@click.pass_obj
def delete(token: str | None, repo: str, yes: bool, missing_ok: bool) -> None:
    """Delete a container repository from the Hub, with all its images. Asks first, unless --yes.

    REPO is <namespace>/<name>, or the image name cr.hf.co/<namespace>/<name>. Tags and images are
    removed with `hf containers remove`.
    """
    from huggingface_hub import constants
    from huggingface_hub.errors import HfHubHTTPError
    from huggingface_hub.utils import build_hf_headers, get_session, hf_raise_for_status

    if "@" in repo or ":" in repo.rpartition("/")[2]:
        image = repo if repo.lower().startswith(f"{HF_REGISTRY}/") else f"{HF_REGISTRY}/{repo}"
        raise click.ClickException(f"{repo} is an image: to remove a tag or an image: hf containers remove {image}")
    name = repo_name(repo)
    if not (token := hf_token(token)):
        raise click.ClickException("no Hugging Face token: hf auth login, HF_TOKEN or --token")
    if not yes:
        prompt = f"You are about to permanently delete container repository '{name}' and all its images. Proceed?"
        if not sys.stdin.isatty():
            raise click.ClickException(f"{prompt} Pass --yes to delete without a terminal.")
        click.confirm(prompt, abort=True)
    res = get_session().delete(f"{constants.ENDPOINT}/api/containers/{name}", headers=build_hf_headers(token=token))
    if res.status_code == 404:
        if not missing_ok:
            raise click.ClickException(f"{name} does not exist (--missing-ok to accept it)")
        click.echo(f"{name} does not exist", err=True)
        return
    try:
        hf_raise_for_status(res)
    except HfHubHTTPError as e:
        raise click.ClickException(f"could not delete {name}: {e}") from None
    click.echo(f"deleted {name}", err=True)


def repo_name(s: str) -> str:
    """`<namespace>/<name>` from REPO of `create`: that, or `cr.hf.co/<namespace>/<name>`."""
    host, slash, rest = s.partition("/")
    path = rest if slash and host.lower() == HF_REGISTRY else s
    parts = path.split("/")
    if len(parts) != 2 or not all(parts) or ":" in path or "@" in path:
        raise click.ClickException(f"{s!r}: expected <namespace>/<name> or {HF_REGISTRY}/<namespace>/<name>")
    return path


def parse_or_none(s: str) -> ImageRef | None:
    try:
        return ImageRef.parse(s)
    except click.ClickException:
        return None


def removable(image: str, with_image: bool) -> ImageRef:
    """IMAGE of `remove`: a tag, or a digest without --image."""
    ref = ImageRef.parse(image)
    if ref.tag and ref.digest:
        raise click.ClickException(f"{image}: remove takes a tag or a digest, not both")
    if not (ref.tag or ref.digest):
        raise click.ClickException(f"{image}: remove takes <registry>/<namespace>/<name>:<tag> or @<digest>")
    if with_image and ref.digest:
        raise click.ClickException(f"{image}: --image goes with tags; a digest is the image")
    return ref


def human_bytes(n: int) -> str:
    v, units = float(n), ["B", "kB", "MB", "GB", "TB"]
    u = 0
    while v >= 1000 and u < len(units) - 1:
        v /= 1000
        u += 1
    return f"{n} B" if u == 0 else f"{v:.1f} {units[u]}"


def main() -> None:
    if sys.platform == "win32":
        sys.exit("error: hf containers does not support Windows yet")
    try:
        cli(prog_name="hf containers")
    except Failed as e:
        sys.exit(e.code)


def main_as_hf_container() -> None:
    """`hf container`, the name in 0.7."""
    main_moved_from("container")


def main_as_hf_image() -> None:
    """`hf image`, the name before 0.7."""
    main_moved_from("image")


def main_moved_from(old: str) -> None:
    """`hf <old>`, a former name: says how to move to `hf containers`, then runs it."""
    click.echo(
        f"warning: hf {old} is now hf containers: hf extensions remove {old} && hf extensions install hf-containers",
        err=True,
    )
    main()
