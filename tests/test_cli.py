"""The commands end to end, against a fake `docker` that records what it is asked."""

import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from .test_docker import INFO

DIGEST = "sha256:" + "a" * 64
BUILT = "sha256:" + "b" * 64
GATEWAY_AUTH = base64.b64encode(b"hf-container:s3cr3t").decode()
FAKE_DOCKER = f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
def record(**extra):
    with open(os.environ["FAKE_DOCKER_LOG"], "a") as f:
        platform = os.environ.get("DOCKER_DEFAULT_PLATFORM")
        f.write(json.dumps({{"args": args, "default_platform": platform, **extra}}) + "\\n")
if args[:1] == ["info"]:
    print(os.environ.get("FAKE_DOCKER_INFO") or {json.dumps(INFO)!r})
elif args[:2] == ["buildx", "inspect"]:
    print("Name: default\\nDriver: docker\\n")
elif args[:2] == ["image", "inspect"]:
    sys.exit(1)
elif args[:1] == ["run"] and "helper:test" in args:
    token = sys.stdin.readline().rstrip("\\n")
    record(token=token, **({{"login": json.loads(sys.stdin.readline())}} if "copy" in args else {{}}))
    if code := int(os.environ.get("FAKE_HELPER_EXIT", "0")):
        print("error: boom", file=sys.stderr)
        sys.exit(code)
    if "serve" in args:
        print(json.dumps({{"addr": "127.0.0.1:4242", "auth": "{GATEWAY_AUTH}"}}), flush=True)
        sys.stdin.readline()
        summary = {{"pushed": [["v1", "{BUILT}"]], "blobs_uploaded": 2, "blobs_skipped": 3, "bytes_new": 1500000}}
        print(json.dumps(summary))
    else:
        print(json.dumps({{"digest": "{DIGEST}"}}))
elif args[:2] == ["buildx", "build"]:
    d = os.environ["DOCKER_CONFIG"]
    path = os.path.join(d, "config.json")
    with open(path) as f:
        config = json.load(f)
    modes = [oct(os.stat(p).st_mode & 0o777) for p in (d, path)]
    record(docker_config=d, config=config, modes=modes, entries=sorted(os.listdir(d)))
else:
    record()
"""


@pytest.fixture
def hfi(tmp_path: Path):
    """Runs `hf container <args>`; returns the result and the docker calls."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(FAKE_DOCKER)
    (bin_dir / "docker").chmod(0o755)
    log = tmp_path / "docker.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HF_CONTAINER_", "HF_XET_", "BUILDX_", "DOCKER_"))}
    env |= {"PATH": f"{bin_dir}:{env['PATH']}", "FAKE_DOCKER_LOG": str(log), "HF_TOKEN": "hf_test"}
    env |= {"HF_CONTAINER_HELPER_IMAGE": "helper:test", "DOCKER_CONFIG": str(tmp_path / "no-docker-config")}

    def run(*args: str, **extra_env: str):
        cli = [sys.executable, "-c", "from hf_container.cli import main; main()", *args]
        done = subprocess.run(cli, env=env | extra_env, capture_output=True, text=True, cwd=tmp_path)
        calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        log.unlink(missing_ok=True)
        return done, calls

    return run


def op(call: dict) -> list[str]:
    """The helper op of a recorded `docker run`, after the image and the store options."""
    args = call["args"][call["args"].index("helper:test") + 1 :]
    return args[6:] if args[:1] == ["--containerd"] else args


def test_pull(hfi):
    done, calls = hfi("pull", "cr.hf.co/a/b:v1")
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    (helper,) = calls
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/aarch64"]
    assert helper["token"] == "hf_test"
    assert not any("hf_test" in a for a in helper["args"])


def test_pull_takes_the_default_platform_docker_takes(hfi):
    _, (helper,) = hfi("pull", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM="linux/amd64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64"]
    _, (helper,) = hfi("pull", "cr.hf.co/a/b:v1", "--platform", "linux/s390x", DOCKER_DEFAULT_PLATFORM="linux/amd64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/s390x"]


def test_a_lone_default_architecture_is_linux(hfi):
    _, (helper, _) = hfi("run", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM="amd64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64", "--if-stale"]
    _, (helper,) = hfi("pull", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM="x86_64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/x86_64"]
    for bad in ("linux", "linux/", "a/b/c/d"):
        done, calls = hfi("run", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM=bad)
        assert done.returncode == 1 and f"DOCKER_DEFAULT_PLATFORM={bad} is not" in done.stderr and not calls


def test_pull_layout(hfi, tmp_path: Path):
    done, (helper,) = hfi("pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64", "-o", "out")
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "out").is_dir()
    assert f"type=bind,src={(tmp_path / 'out').resolve()},dst=/layout" in helper["args"]
    owner = ["--owner", f"{os.getuid()}:{os.getgid()}"] if sys.platform == "linux" else []
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64", "--output", "/layout", *owner]


def test_push(hfi, tmp_path: Path):
    _, (helper,) = hfi("push", "cr.hf.co/a/b:v1")
    assert op(helper) == ["push", "cr.hf.co/a/b:v1", "--from", "cr.hf.co/a/b:v1"]
    _, (helper,) = hfi("push", "cr.hf.co/a/b:v1", "--from", "busybox")
    assert op(helper) == ["push", "cr.hf.co/a/b:v1", "--from", "docker.io/library/busybox:latest"]
    done, (helper,) = hfi("push", "cr.hf.co/a/b", "--from", f"oci:{tmp_path}", "--preserve-digests")
    assert done.stdout == f"{DIGEST}\n"
    assert f"type=bind,src={tmp_path.resolve()},dst=/layout,readonly" in helper["args"]
    assert op(helper) == ["push", "cr.hf.co/a/b", "--from", "oci:/layout", "--preserve-digests"]


def test_copy(hfi):
    done, (helper,) = hfi("copy", "vllm/vllm-openai:v0.11.0", "cr.hf.co/a/b")
    assert done.stdout == f"{DIGEST}\n"
    assert helper["token"] == "hf_test"
    assert op(helper) == ["copy", "--", "vllm/vllm-openai:v0.11.0", "cr.hf.co/a/b"]
    _, (helper,) = hfi("copy", "ghcr.io/org/team/app@" + DIGEST, "cr.hf.co/a/b:v1", "--preserve-digests")
    assert op(helper) == ["copy", "--preserve-digests", "--", "ghcr.io/org/team/app@" + DIGEST, "cr.hf.co/a/b:v1"]


def test_copy_hands_the_docker_login_over_stdin(hfi, tmp_path: Path):
    user = tmp_path / "docker-config"
    user.mkdir()
    auths = {"https://index.docker.io/v1/": {"auth": base64.b64encode(b"hub:s3cr3t").decode()}}
    auths["ghcr.io"] = {"username": "octo", "password": "ghp_s3cr3t"}
    auths["cr.hf.co"] = {"username": "hf", "password": "hf_s3cr3t"}
    (user / "config.json").write_text(json.dumps({"auths": auths}))
    copies = {
        "acme/private:v1": {"username": "hub", "password": "s3cr3t"},
        "ghcr.io/org/app": {"username": "octo", "password": "ghp_s3cr3t"},
        "quay.io/org/app": {},
        "cr.hf.co/org/app": {},
    }
    for source, sent in copies.items():
        done, (helper,) = hfi("copy", source, "cr.hf.co/a/b", DOCKER_CONFIG=str(user))
        assert done.returncode == 0, done.stderr
        assert (helper["token"], helper["login"]) == ("hf_test", sent), source
        assert not any("s3cr3t" in a for a in helper["args"])
    _, (helper,) = hfi(
        "copy", "ghcr.io/org/app", "cr.hf.co/a/b", DOCKER_CONFIG=str(user), HF_CONTAINER_TOKEN_REGISTRIES="ghcr.io"
    )
    assert helper["login"] == {}


def test_copy_needs_no_containerd(hfi):
    info = {**INFO, "DriverStatus": [["Backing Filesystem", "extfs"]]}
    done, (helper,) = hfi("copy", "busybox", "cr.hf.co/a/b", FAKE_DOCKER_INFO=json.dumps(info))
    assert done.returncode == 0, done.stderr
    assert not any("containerd" in a for a in helper["args"])


def test_copy_refuses_a_destination_digest(hfi):
    done, calls = hfi("copy", "busybox", "cr.hf.co/a/b@" + DIGEST)
    assert done.returncode != 0 and "not a digest" in done.stderr and not calls


def test_run(hfi):
    args = ["--rm", "-it", "-e", "A=b", "cr.hf.co/a/b:v1", "sh", "-c", "echo --token x"]
    done, (helper, run) = hfi("run", *args)
    assert done.returncode == 0, done.stderr
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/aarch64", "--if-stale"]
    assert not any("HF_CONTAINER_PLATFORM_ASKED" in a for a in helper["args"])
    assert run["args"] == ["run", *args]


def test_run_pulls_the_platform_it_runs(hfi):
    # Asked for: the helper checks the local image has it. In its environment, which older helpers ignore.
    asked = ["-e", "HF_CONTAINER_PLATFORM_ASKED=1", "helper:test"]
    _, (helper, _) = hfi("run", "--platform=linux/amd64", "cr.hf.co/a/b:v1", "--platform", "x")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64", "--if-stale"]
    assert helper["args"][helper["args"].index("helper:test") - 2 :][:3] == asked
    _, (helper, run) = hfi("run", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM="linux/amd64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/amd64", "--if-stale"]
    assert helper["args"][helper["args"].index("helper:test") - 2 :][:3] == asked
    # The helper itself runs on the daemon's platform; the user's container on the one asked for.
    assert (helper["default_platform"], run["default_platform"]) == (None, "linux/amd64")
    _, (helper, _) = hfi("run", "--platform", "linux/s390x", "cr.hf.co/a/b:v1", DOCKER_DEFAULT_PLATFORM="linux/amd64")
    assert op(helper) == ["pull", "cr.hf.co/a/b:v1", "--platform", "linux/s390x", "--if-stale"]


def test_run_needs_an_image(hfi):
    done, calls = hfi("run", "--rm", "busybox")
    assert done.returncode == 1 and "no <registry>/<namespace>/<name> image" in done.stderr
    assert calls == []


def test_delete(hfi):
    done, (helper,) = hfi("delete", f"cr.hf.co/a/b@{DIGEST}")
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    assert done.stderr == f"deleted cr.hf.co/a/b@{DIGEST}\n"
    assert op(helper) == ["delete", f"cr.hf.co/a/b@{DIGEST}"]


def test_delete_takes_a_digest(hfi):
    for image in ("cr.hf.co/a/b", "cr.hf.co/a/b:v1"):
        done, calls = hfi("delete", image)
        assert done.returncode == 1 and "delete takes a digest" in done.stderr
        assert calls == []


def test_untag(hfi):
    done, (helper,) = hfi("untag", "cr.hf.co/a/b:v1")
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    assert done.stderr == f"untagged cr.hf.co/a/b:v1; the image stays as cr.hf.co/a/b@{DIGEST}\n"
    assert op(helper) == ["untag", "cr.hf.co/a/b:v1"]


def test_untag_takes_a_tag(hfi):
    for image in ("cr.hf.co/a/b", f"cr.hf.co/a/b:v1@{DIGEST}"):
        done, calls = hfi("untag", image)
        assert done.returncode == 1 and "expected <registry>/<namespace>/<name>:<tag>" in done.stderr
        assert calls == []


def test_build(hfi):
    done, (serve, build) = hfi("build", "-t", "cr.hf.co/a/b:v1", "--build-arg", "X=1", "ctx")
    assert (done.returncode, done.stdout) == (0, f"{BUILT}\n"), done.stderr
    assert "2 blobs uploaded (1.5 MB new after dedup), 3 already there" in done.stderr
    assert op(serve) == ["serve", "cr.hf.co/a/b"]
    output = (
        "type=image,name=127.0.0.1:4242/a/b:v1,push=true,registry.insecure=true,"
        "compression=uncompressed,force-compression=true,oci-mediatypes=true"
    )
    assert build["args"] == ["buildx", "build", "--build-arg", "X=1", "ctx", "--output", output]


def test_build_hands_the_gateway_credentials_through_a_private_docker_config(hfi, tmp_path: Path):
    user = tmp_path / "docker-config"
    (user / "contexts").mkdir(parents=True)
    (user / "buildx").mkdir()
    mine = {"currentContext": "desktop-linux", "credsStore": "desktop", "auths": {"ghcr.io": {"auth": "eDp5"}}}
    (user / "config.json").write_text(json.dumps(mine))
    _, calls = hfi("build", "-t", "cr.hf.co/a/b:v1", "ctx", DOCKER_CONFIG=str(user))
    (build,) = [c for c in calls if c["args"][:2] == ["buildx", "build"]]
    assert build["config"] == {
        "currentContext": "desktop-linux",
        "credsStore": "desktop",
        "auths": {"ghcr.io": {"auth": "eDp5"}, "127.0.0.1:4242": {"auth": GATEWAY_AUTH}},
        "credHelpers": {"127.0.0.1:4242": ""},
    }
    assert build["modes"] == ["0o700", "0o600"]
    assert build["entries"] == ["buildx", "config.json", "contexts"]
    assert not Path(build["docker_config"]).exists()
    assert json.loads((user / "config.json").read_text()) == mine
    assert not any(GATEWAY_AUTH in a or "s3cr3t" in a for c in calls for a in c["args"])


def test_build_sets_its_own_output(hfi):
    done, calls = hfi("build", "-t", "cr.hf.co/a/b:v1", "--push", "ctx")
    assert done.returncode == 1 and "--push is set by hf container build" in done.stderr
    assert calls == []


def test_helper_exit_code(hfi):
    done, _ = hfi("pull", "cr.hf.co/a/b:v1", FAKE_HELPER_EXIT="3")
    assert done.returncode == 3
    assert done.stderr == "error: boom\n"


def test_windows_is_refused():
    code = "import sys; from hf_container.cli import main; sys.platform = 'win32'; main()"
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert (done.returncode, done.stderr) == (1, "error: hf container does not support Windows yet\n")


def test_hf_image_says_to_move_then_runs():
    code = "from hf_container.cli import main_as_hf_image; main_as_hf_image()"
    done = subprocess.run([sys.executable, "-c", code, "--version"], capture_output=True, text=True)
    assert done.returncode == 0
    assert done.stderr.startswith("warning: hf image is now hf container: hf extensions remove image && ")
    assert done.stdout.startswith("hf container, version ")
