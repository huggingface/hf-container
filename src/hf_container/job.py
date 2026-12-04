"""`copy --job`: the copy runs in a Hugging Face Job, on the helper image, without a host. The Job gets the
token and the source's login as secrets; its logs carry the helper's progress, drawn here."""

from __future__ import annotations

import json
import os

import click

from .helper import Running, forwarded
from .progress import Progress

TIMEOUT = "2h"
"""The Job's limit: Jobs stop after 30 minutes by default, short for a 10 GB image."""


def copy_in_job(image: str, op: list[str], token: str | None, login: dict[str, str]) -> str:
    """Runs the helper's `op` in a Job on `image`; returns the digest it pushed."""
    from huggingface_hub import HfApi, JobStage

    if not token:
        raise click.ClickException("copy --job needs a Hugging Face token: hf auth login, HF_TOKEN or --token")
    api = HfApi(token=token)
    env = {name: value for name, value in os.environ.items() if forwarded(name)}
    # Distroless has a writable /tmp.
    env["HF_XET_CACHE"] = "/tmp/hf-xet"
    secrets = {"HF_TOKEN": token}
    if login:
        secrets["HF_CONTAINER_SOURCE_LOGIN"] = json.dumps(login)
    command = ["/hf-container-helper", "--hostless", *op]
    job = api.run_job(image=image, command=command, env=env, secrets=secrets, timeout=TIMEOUT)
    ref = f"{job.owner.name}/{job.id}"
    click.echo(f"Copying in Job {job.url}", err=True)
    progress, digest = Progress(), None
    try:
        api.wait_for_job(job.id, namespace=job.owner.name, stages=[JobStage.RUNNING])
        logs = api.fetch_job_logs(job_id=job.id, namespace=job.owner.name, follow=True)
        for line in Running.draw(logs, progress):
            if found := Running.parse(line).get("digest"):
                digest = found
            else:
                progress.log(line)
        final = api.wait_for_job(job.id, namespace=job.owner.name)
    except KeyboardInterrupt:
        click.echo(f"\nThe Job goes on: hf jobs logs -f {ref} to follow it, hf jobs cancel {ref} to stop it", err=True)
        raise
    stage = getattr(final.status.stage, "value", final.status.stage)
    if stage != JobStage.COMPLETED.value:
        message = f": {final.status.message}" if final.status.message else ""
        raise click.ClickException(f"the copy Job {job.url} ended {stage}{message}")
    if digest is None:
        raise click.ClickException(
            f"the copy Job {job.url} completed, but its logs gave no digest: see hf jobs logs {ref}"
        )
    return digest
