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
elif args[:1] == ["run"] and os.environ["HF_CONTAINER_HELPER_IMAGE"] in args:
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
        print(os.environ.get("FAKE_HELPER_RESULT") or json.dumps({{"digest": "{DIGEST}"}}))
elif args[:2] == ["image", "tag"] and os.environ.get("FAKE_DOCKER_ERROR"):
    print(os.environ["FAKE_DOCKER_ERROR"], file=sys.stderr)
    sys.exit(1)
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
FAKE_HELPER = f"""#!{sys.executable}
import json, os, sys
token, login = sys.stdin.readline().rstrip("\\n"), json.loads(sys.stdin.readline())
with open(os.environ["FAKE_DOCKER_LOG"], "a") as f:
    f.write(json.dumps({{"args": sys.argv[1:], "native": True, "token": token, "login": login}}) + "\\n")
print(json.dumps({{"digest": "{DIGEST}"}}))
"""


@pytest.fixture
def hfi(tmp_path: Path):
    """Runs `hf containers <args>`; returns the result and the docker calls."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(FAKE_DOCKER)
    (bin_dir / "docker").chmod(0o755)
    (bin_dir / "helper").write_text(FAKE_HELPER)
    (bin_dir / "helper").chmod(0o755)
    log = tmp_path / "docker.log"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HF_CONTAINER_", "HF_XET_", "BUILDX_", "DOCKER_"))}
    env |= {"PATH": f"{bin_dir}:{env['PATH']}", "FAKE_DOCKER_LOG": str(log), "HF_TOKEN": "hf_test"}
    env |= {"HF_CONTAINER_HELPER_IMAGE": "helper:test", "DOCKER_CONFIG": str(tmp_path / "no-docker-config")}
    env |= {"HF_CONTAINER_HELPER_BIN": str(bin_dir / "helper"), "HF_HOME": str(tmp_path / "hf-home")}

    def run(*args: str, stdin: int = subprocess.DEVNULL, **extra_env: str):
        cli = [sys.executable, "-c", "from hf_container.cli import main; main()", *args]
        done = subprocess.run(cli, env=env | extra_env, stdin=stdin, capture_output=True, text=True, cwd=tmp_path)
        calls = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        log.unlink(missing_ok=True)
        return done, calls

    return run


def op(call: dict) -> list[str]:
    """The helper op of a recorded `docker run`, after the image and the store options, or of a native run."""
    if call.get("native"):
        return call["args"]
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


def test_copy_runs_the_helper_without_docker(hfi):
    done, calls = hfi("copy", "busybox", "cr.hf.co/a/b")
    assert done.returncode == 0, done.stderr
    assert [c.get("native") for c in calls] == [True]


def test_copy_goes_through_docker_when_the_download_fails(hfi):
    image = "localhost:1/acme/helper:1@" + DIGEST
    done, (helper,) = hfi(
        "copy", "busybox", "cr.hf.co/a/b", HF_CONTAINER_HELPER_BIN="", HF_CONTAINER_HELPER_IMAGE=image
    )
    assert done.returncode == 0, done.stderr
    assert "failed to download the helper from localhost:1/acme/helper" in done.stderr
    assert "copying through Docker" in done.stderr
    assert helper["args"][:2] == ["run", "--rm"] and image in helper["args"]


def test_copy_needs_a_pinned_helper_image(hfi):
    for args in (("copy", "--job"), ("copy",)):
        done, calls = hfi(*args, "busybox", "cr.hf.co/a/b", HF_CONTAINER_HELPER_BIN="")
        assert done.returncode != 0 and "is not pinned by digest" in done.stderr and not calls, args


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


def test_tag(hfi):
    done, (tag,) = hfi("tag", "app", "cr.hf.co/a/b:v1")
    assert (done.returncode, done.stdout, done.stderr) == (0, "", "")
    assert tag["args"] == ["image", "tag", "app", "cr.hf.co/a/b:v1"]
    _, (tag,) = hfi("tag", "sha256:" + "c" * 12, "CR.HF.CO/a/b")
    assert tag["args"] == ["image", "tag", "sha256:" + "c" * 12, "cr.hf.co/a/b:latest"]


def test_tag_refuses_what_push_cannot_push(hfi):
    for target, refusal in [
        ("b:v1", "expected <registry>/<namespace>/<name>"),
        ("acme/b:v1", "has no registry host"),
        ("cr.hf.co/b:v1", "the repository must be <namespace>/<name>"),
        (f"cr.hf.co/a/b@{DIGEST}", "a tag, not a digest"),
    ]:
        done, calls = hfi("tag", "app", target)
        assert done.returncode == 1 and refusal in done.stderr and not calls, target


def test_tag_says_what_docker_says(hfi):
    error = "Error response from daemon: No such image: app:latest"
    done, _ = hfi("tag", "app", "cr.hf.co/a/b:v1", FAKE_DOCKER_ERROR=error)
    assert (done.returncode, done.stderr) == (1, f"Error: docker image tag failed: {error}\n")


def removed(*entries: dict) -> str:
    """What the helper's `remove` prints."""
    return json.dumps({"removed": list(entries)})


def test_remove_by_digest(hfi):
    result = removed({"image": f"cr.hf.co/a/b@{DIGEST}", "digest": DIGEST, "kept": None})
    done, (helper,) = hfi("remove", f"cr.hf.co/a/b@{DIGEST}", FAKE_HELPER_RESULT=result)
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    assert done.stderr == f"removed cr.hf.co/a/b@{DIGEST}\n"
    assert op(helper) == ["remove", f"cr.hf.co/a/b@{DIGEST}"]
    # Never Docker's store: no containerd socket, any image store.
    assert not any("containerd" in a for a in helper["args"])


def test_remove_a_tag(hfi):
    result = removed({"image": "cr.hf.co/a/b:v1", "digest": DIGEST, "kept": None})
    for command in ("remove", "rm"):
        done, (helper,) = hfi(command, "cr.hf.co/a/b:v1", FAKE_HELPER_RESULT=result)
        assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
        assert done.stderr == f"removed tag cr.hf.co/a/b:v1; the image stays as cr.hf.co/a/b@{DIGEST}\n"
        assert op(helper) == ["remove", "cr.hf.co/a/b:v1"]


def test_remove_a_tag_and_its_image(hfi):
    result = removed({"image": "cr.hf.co/a/b:v1", "digest": DIGEST, "kept": None})
    done, (helper,) = hfi("remove", "cr.hf.co/a/b:v1", "--image", FAKE_HELPER_RESULT=result)
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    assert done.stderr == f"removed tag cr.hf.co/a/b:v1 and its image cr.hf.co/a/b@{DIGEST}\n"
    assert op(helper) == ["remove", "cr.hf.co/a/b:v1", "--image"]


def test_remove_a_tag_keeps_an_image_still_referenced(hfi):
    kept = f"cannot remove cr.hf.co/a/b@{DIGEST}: still referenced by\n  tag v2"
    result = removed({"image": "cr.hf.co/a/b:v1", "digest": DIGEST, "kept": kept})
    done, _ = hfi("remove", "cr.hf.co/a/b:v1", "--image", FAKE_HELPER_RESULT=result)
    assert (done.returncode, done.stdout) == (0, f"{DIGEST}\n"), done.stderr
    assert done.stderr == f"removed tag cr.hf.co/a/b:v1; the image stays as cr.hf.co/a/b@{DIGEST}\nwarning: {kept}\n"


def test_remove_several_in_one_run_past_failures(hfi):
    images = ["cr.hf.co/a/b:v1", "cr.hf.co/a/b:v2", f"ghcr.io/c/d@{BUILT}"]
    result = removed(
        {"image": images[0], "error": "cr.hf.co/a/b:v1 not found"},
        {"image": images[1], "digest": DIGEST, "kept": None},
        {"image": images[2], "digest": BUILT, "kept": None},
    )
    done, (helper,) = hfi("rm", *images, FAKE_HELPER_RESULT=result)
    assert (done.returncode, done.stdout) == (1, f"{DIGEST}\n{BUILT}\n")
    assert done.stderr == (
        "error: cr.hf.co/a/b:v1 not found\n"
        f"removed tag cr.hf.co/a/b:v2; the image stays as cr.hf.co/a/b@{DIGEST}\n"
        f"removed ghcr.io/c/d@{BUILT}\n"
    )
    assert op(helper) == ["remove", *images]


def test_remove_takes_tags_or_digests(hfi):
    for args, refusal in [
        (["cr.hf.co/a/b:v1", "cr.hf.co/a/b"], "remove takes <registry>/<namespace>/<name>:<tag> or @<digest>"),
        ([f"cr.hf.co/a/b:v1@{DIGEST}"], "remove takes a tag or a digest, not both"),
        (["cr.hf.co/a/b:v1", f"cr.hf.co/a/b@{DIGEST}", "--image"], "--image goes with tags; a digest is the image"),
    ]:
        done, calls = hfi("remove", *args)
        assert done.returncode == 1 and refusal in done.stderr and not calls, args
    done, calls = hfi("remove")
    assert done.returncode == 2 and "Missing argument 'IMAGE...'" in done.stderr and not calls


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
    assert done.returncode == 1 and "--push is set by hf containers build" in done.stderr
    assert calls == []


def test_helper_exit_code(hfi):
    done, _ = hfi("pull", "cr.hf.co/a/b:v1", FAKE_HELPER_EXIT="3")
    assert done.returncode == 3
    assert done.stderr == "error: boom\n"


def test_windows_is_refused():
    code = "import sys; from hf_container.cli import main; sys.platform = 'win32'; main()"
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert (done.returncode, done.stderr) == (1, "error: hf containers does not support Windows yet\n")


@pytest.mark.parametrize("old", ["container", "image"])
def test_former_names_say_to_move_then_run(old):
    code = f"from hf_container.cli import main_as_hf_{old}; main_as_hf_{old}()"
    done = subprocess.run([sys.executable, "-c", code, "--version"], capture_output=True, text=True)
    assert done.returncode == 0
    assert done.stderr == (
        f"warning: hf {old} is now hf containers: hf extensions remove {old} && hf extensions install hf-containers\n"
    )
    assert done.stdout.startswith("hf containers, version ")


@pytest.fixture
def hub():
    """A fake Hub API: records each request; `hub.answer` (status, JSON or raw bytes) answers the next ones."""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    requests: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append({"path": self.path, "auth": self.headers["Authorization"], "body": body})
            self.answer()

        def do_DELETE(self):
            requests.append({"method": "DELETE", "path": self.path, "auth": self.headers["Authorization"]})
            self.answer()

        def answer(self):
            status, answer = server.answer
            data = answer if isinstance(answer, bytes) else json.dumps(answer).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.url = f"http://127.0.0.1:{server.server_address[1]}"
    server.requests = requests
    server.answer = (200, {"url": f"{server.url}/containers/a/b", "name": "a/b", "id": "x"})
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()


def test_create(hfi, hub):
    done, calls = hfi("create", "a/b", HF_ENDPOINT=hub.url)
    assert (done.returncode, done.stdout) == (0, f"{hub.url}/containers/a/b\n"), done.stderr
    assert hub.requests == [{"path": "/api/containers/a/b", "auth": "Bearer hf_test", "body": {}}]
    assert not calls


def test_create_takes_the_image_name_and_options(hfi, hub):
    args = (
        "--token",
        "hf_other",
        "create",
        "CR.HF.CO/a/b",
        "--private",
        "--description",
        "My app",
        "--resource-group-id",
        "rg1",
    )
    done, _ = hfi(*args, HF_ENDPOINT=hub.url)
    assert done.returncode == 0, done.stderr
    (req,) = hub.requests
    assert req == {
        "path": "/api/containers/a/b",
        "auth": "Bearer hf_other",
        "body": {"private": True, "description": "My app", "resourceGroupId": "rg1"},
    }


def test_create_when_it_exists(hfi, hub):
    hub.answer = (409, {"error": "Repository already exists", "url": f"{hub.url}/containers/a/b"})
    done, _ = hfi("create", "a/b", HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and "a/b already exists (--exist-ok to accept it)" in done.stderr
    done, _ = hfi("create", "a/b", "--exist-ok", HF_ENDPOINT=hub.url)
    assert (done.returncode, done.stdout) == (0, f"{hub.url}/containers/a/b\n"), done.stderr


def test_create_says_why_the_hub_refused(hfi, hub):
    hub.answer = (403, {"error": "Container repositories are not available yet"})
    done, _ = hfi("create", "a/b", HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and "could not create a/b" in done.stderr and "not available yet" in done.stderr


@pytest.mark.parametrize("bad", ["b", "a/b/c", "cr.hf.co/a/b:v1", "a/b@sha256:x", "ghcr.io/a/b"])
def test_create_takes_a_repository(hfi, hub, bad):
    done, _ = hfi("create", bad, HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and "expected <namespace>/<name>" in done.stderr and not hub.requests


def test_create_needs_a_token(hfi, hub, tmp_path):
    done, _ = hfi("create", "a/b", HF_ENDPOINT=hub.url, HF_TOKEN="", HF_HOME=str(tmp_path / "hf"))
    assert done.returncode == 1 and "no Hugging Face token" in done.stderr and not hub.requests


def test_create_names_the_page_without_a_json_answer(hfi, hub):
    hub.answer = (200, b"created")
    done, _ = hfi("create", "a/b", HF_ENDPOINT=hub.url)
    assert (done.returncode, done.stdout) == (0, f"{hub.url}/containers/a/b\n"), done.stderr


def test_delete(hfi, hub):
    for repo in ("a/b", "CR.HF.CO/a/b"):
        done, calls = hfi("delete", repo, "--yes", HF_ENDPOINT=hub.url)
        assert (done.returncode, done.stdout, done.stderr) == (0, "", "deleted a/b\n")
        assert hub.requests.pop() == {"method": "DELETE", "path": "/api/containers/a/b", "auth": "Bearer hf_test"}
        assert not calls


def test_delete_asks_first(hfi, hub):
    prompt = "You are about to permanently delete container repository 'a/b' and all its images. Proceed?"
    done, _ = hfi("delete", "a/b", HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and f"{prompt} Pass --yes to delete without a terminal." in done.stderr
    assert not hub.requests


def test_delete_asks_in_a_terminal(hfi, hub):
    import pty

    prompt = "You are about to permanently delete container repository 'a/b' and all its images. Proceed? [y/N]: "
    for answer, deleted in ((b"n\n", False), (b"y\n", True)):
        parent, child = pty.openpty()
        os.write(parent, answer)
        done, _ = hfi("delete", "a/b", HF_ENDPOINT=hub.url, stdin=child)
        os.close(parent)
        os.close(child)
        assert done.stdout == prompt
        assert (done.returncode, len(hub.requests)) == ((0, 1) if deleted else (1, 0)), done.stderr
        assert done.stderr == ("deleted a/b\n" if deleted else "Aborted!\n")


def test_delete_when_it_is_missing(hfi, hub):
    hub.answer = (404, {"error": "Repository not found"})
    done, _ = hfi("delete", "a/b", "-y", HF_ENDPOINT=hub.url)
    assert (done.returncode, done.stderr) == (1, "Error: a/b does not exist (--missing-ok to accept it)\n")
    done, _ = hfi("delete", "a/b", "-y", "--missing-ok", HF_ENDPOINT=hub.url)
    assert (done.returncode, done.stderr) == (0, "a/b does not exist\n")


def test_delete_says_why_the_hub_refused(hfi, hub):
    hub.answer = (403, {"error": "You don't have the rights to delete this repository"})
    done, _ = hfi("delete", "a/b", "-y", "--missing-ok", HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and "could not delete a/b" in done.stderr and "don't have the rights" in done.stderr


@pytest.mark.parametrize(
    ("bad", "refusal"),
    [
        ("b", "expected <namespace>/<name>"),
        ("ghcr.io/a/b", "expected <namespace>/<name>"),
        ("a/b:v1", "to remove a tag or an image: hf containers remove cr.hf.co/a/b:v1"),
        (f"cr.hf.co/a/b@{DIGEST}", f"to remove a tag or an image: hf containers remove cr.hf.co/a/b@{DIGEST}"),
    ],
)
def test_delete_takes_a_repository(hfi, hub, bad, refusal):
    done, _ = hfi("delete", bad, "--yes", HF_ENDPOINT=hub.url)
    assert done.returncode == 1 and refusal in done.stderr and not hub.requests


def test_delete_needs_a_token(hfi, hub, tmp_path):
    done, _ = hfi("delete", "a/b", "-y", HF_ENDPOINT=hub.url, HF_TOKEN="", HF_HOME=str(tmp_path / "hf"))
    assert done.returncode == 1 and "no Hugging Face token: hf auth login, HF_TOKEN or --token" in done.stderr
    assert not hub.requests
