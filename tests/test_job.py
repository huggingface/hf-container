import json
from types import SimpleNamespace

import click
import pytest

from hf_container.job import copy_in_job

DIGEST = "sha256:" + "a" * 64
OP = ["copy", "--", "busybox:1.37", "cr.hf.co/a/b"]


class FakeApi:
    """Records `run_job` and plays back the Job's logs, then its final stage."""

    def __init__(self, logs: list[str], stage: str = "COMPLETED", message: str | None = None):
        self.logs, self.stage, self.message = logs, stage, message
        self.run = {}

    def __call__(self, token):
        self.token = token
        return self

    def run_job(self, **kwargs):
        self.run = kwargs
        return SimpleNamespace(id="j1", owner=SimpleNamespace(name="alice"), url="https://huggingface.co/jobs/alice/j1")

    def wait_for_job(self, job_id, namespace, stages=None):
        return SimpleNamespace(status=SimpleNamespace(stage=self.stage, message=self.message))

    def fetch_job_logs(self, job_id, namespace, follow):
        assert follow
        return iter(self.logs)


@pytest.fixture
def api(monkeypatch):
    def install(*args, **kwargs) -> FakeApi:
        fake = FakeApi(*args, **kwargs)
        monkeypatch.setattr("huggingface_hub.HfApi", fake)
        return fake

    for name in ("HF_CONTAINER_LOG", "HF_XET_HIGH_PERFORMANCE", "HF_XET_CACHE"):
        monkeypatch.delenv(name, raising=False)
    return install


def test_copy_in_job(api, monkeypatch, capsys):
    monkeypatch.setenv("HF_XET_HIGH_PERFORMANCE", "1")
    fake = api(
        [
            json.dumps({"image": {"name": "cr.hf.co/a/b", "direction": "up"}}),
            "a warning",
            json.dumps({"digest": DIGEST}),
        ]
    )
    login = {"username": "octo", "password": "s3cr3t"}
    assert copy_in_job("helper:test", OP, "hf_x", login) == DIGEST
    assert fake.token == "hf_x"
    assert fake.run["image"] == "helper:test"
    assert fake.run["command"] == ["/hf-container-helper", *OP]
    assert fake.run["env"] == {
        "HF_XET_HIGH_PERFORMANCE": "1",
        "HF_CONTAINER_HOSTLESS": "1",
        "HF_XET_CACHE": "/tmp/hf-xet",
    }
    assert fake.run["secrets"] == {"HF_TOKEN": "hf_x", "HF_CONTAINER_SOURCE_LOGIN": json.dumps(login)}
    err = capsys.readouterr().err
    assert "https://huggingface.co/jobs/alice/j1" in err and "a warning" in err and DIGEST not in err


def test_copy_in_job_sends_no_empty_login(api):
    fake = api([json.dumps({"digest": DIGEST})])
    copy_in_job("helper:test", OP, "hf_x", {})
    assert fake.run["secrets"] == {"HF_TOKEN": "hf_x"}


def test_a_failed_job(api):
    api(["error: cr.hf.co/a/b does not exist"], stage="ERROR", message="exit code 1")
    with pytest.raises(
        click.ClickException, match=r"the copy Job https://huggingface.co/jobs/alice/j1 ended ERROR: exit code 1$"
    ):
        copy_in_job("helper:test", OP, "hf_x", {})


def test_a_job_needs_a_token(api):
    with pytest.raises(click.ClickException, match="needs a Hugging Face token"):
        copy_in_job("helper:test", OP, None, {})
