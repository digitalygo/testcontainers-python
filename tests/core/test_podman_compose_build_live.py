"""TESTCONTAINERS_PODMAN_LIVE=1 pytest tests/core/test_podman_compose_build_live.py"""

from __future__ import annotations

import os
import secrets
import signal
import subprocess
import sys
from concurrent.futures import Future
from pathlib import Path
from typing import Any

import pytest

from testcontainers.compose import DockerCompose
from testcontainers.core import _podman_build as build
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanTransport
from testcontainers.core.wait_strategies import HttpWaitStrategy

from . import test_podman_live as fixtures
from ._podman_live_proxy import Recorder
from .test_podman_compose_live import owned
from .test_podman_live import ALPINE, NGINX, api, identity, wait_removed

live = fixtures.live
external = fixtures.external
pytestmark = pytest.mark.skipif(os.getenv("TESTCONTAINERS_PODMAN_LIVE") != "1", reason="requires live rootless Podman")


def project(root: Path, bridge: str = "", *, explicit: bool = False) -> DockerCompose:
    directory = root / "site"
    directory.mkdir(exist_ok=True)
    (directory / "Dockerfile").write_text(f"FROM {NGINX}\nLABEL fixture=private\n")
    context = "{context: site}" if explicit else "site"
    spec = f"services:\n  web: {{build: {context}, ports: [80]}}\n  peer:\n    image: {ALPINE}\n    command: [sleep, '120']\n"
    if bridge:
        spec += f"    networks: [default, shared]\nnetworks: {{shared: {{external: true, name: {bridge}}}}}\n"
    (root / "compose.yaml").write_text(spec)
    wait = HttpWaitStrategy(80).for_response_predicate(lambda text: "Welcome to nginx" in text).with_startup_timeout(10)
    return DockerCompose(root, build=explicit).waiting_for({"web": wait})


def control(live: Recorder) -> dict[str, tuple[str, list[str]]]:
    result = {}
    for tag in (ALPINE, NGINX):
        image = api(live.upstream, f"images/{tag}/json")
        uid, tags = image["Id"], image["RepoTags"]
        assert tag in tags
        assert api(live.upstream, f"images/{uid}/json")["RepoTags"] == tags
        result[tag] = (uid, tags)
    return result


def output(live: Recorder, tag: str) -> dict[str, Any]:
    image: dict[str, Any] = api(live.upstream, f"images/{tag}/json")
    assert image["RepoTags"] == [tag]
    assert image["Labels"]["fixture"] == "private"
    assert image["Labels"][life._SESSION]
    assert image["Labels"][build._MARKER]
    assert image["Id"] == api(live.upstream, f"images/{image['Id']}/json")["Id"]
    return image


def tag_of(live: Recorder) -> str:
    return next(route[7:-7] for _, _, route in reversed(live.routes) if route.endswith(":private/exists"))


def running(live: Recorder, compose: DockerCompose) -> dict[str, Any]:
    result = output(live, tag_of(live))
    web = api(live.upstream, f"containers/{compose.get_container('web').ID}/json")
    assert web["Image"] == result["Id"]
    assert web["Config"]["Labels"][life._SESSION] == result["Labels"][life._SESSION]
    assert web["State"]["Running"]
    return result


def test_missing_image_create(live: Recorder) -> None:
    transport = PodmanTransport(live.upstream)
    transport.verify()
    image = secrets.token_hex(32)
    name = f"tc-missing-{secrets.token_hex(16)}"
    assert api(live.upstream, f"images/{image}/json") is None
    assert api(live.upstream, f"containers/{name}/json") is None
    response = transport.request(
        "POST", "/containers/create", json_body={"name": name, "image": image}, statuses=(404,)
    )
    print(name, "POST /containers/create", response.status, response.body.decode())
    assert api(live.upstream, f"containers/{name}/json") is None
    assert all(name not in item["Names"] for item in api(live.upstream, "containers/json?all=true"))
    assert api(live.upstream, f"images/{image}/json") is None
    assert response.json() == {
        "cause": "image not known",
        "message": f"no such image: {image}: image not known",
        "response": 404,
    }
    assert build.rejected_create(response.body, image)


def test_projects(live: Recorder, tmp_path: Path, external: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Docker or CLI probe")

    for name in ("get_docker_host_hostname", "_default_compose_binary", "subprocess_run"):
        monkeypatch.setattr("testcontainers.compose.compose." + name, forbidden)
    live.private_builds = True
    preserved = control(live)
    controls = {key: identity(live, *key) for key in live.created}
    with project(tmp_path, external) as first:
        sibling = running(live, first)
        first_resources = owned(live, set(controls))
        before = set(live.created)
        with project(tmp_path, external, explicit=True) as second:
            other = running(live, second)
            second_resources = owned(live, before)
            for app in (first, second):
                peer = api(live.upstream, f"containers/{app.get_container('peer').ID}/json")
                assert peer["NetworkSettings"]["Networks"][external]["NetworkID"] == controls["networks", external]
                assert peer["Image"] == preserved[ALPINE][0]
            assert sibling["RepoTags"] != other["RepoTags"]
            assert sibling["Id"] != other["Id"]
            for key in (life._SESSION, build._MARKER):
                assert sibling["Labels"][key] != other["Labels"][key]
        wait_removed(live, {**second_resources, ("images", other["RepoTags"][0]): other["Id"]})
        before = set(live.created)
        failed = project(tmp_path, external)
        partial: dict[tuple[str, str], str] = {}

        def fail(body: str) -> bool:
            image = running(live, failed)
            partial.update(owned(live, before))
            partial["images", image["RepoTags"][0]] = image["Id"]
            raise KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt) as caught:
            failed.waiting_for(
                {"web": HttpWaitStrategy(80).for_response_predicate(fail).with_startup_timeout(10)}
            ).start()
        assert not getattr(caught.value, "__notes__", [])
        assert partial
        wait_removed(live, partial)
        assert output(live, sibling["RepoTags"][0])["Id"] == sibling["Id"]
        assert first.get_container("web").status == "running"
        assert {key: identity(live, *key) for key in first_resources} == first_resources
    wait_removed(live, {**first_resources, ("images", sibling["RepoTags"][0]): sibling["Id"]})
    assert live.removed_images == [other["Id"], *(v for (k, _), v in partial.items() if k == "images"), sibling["Id"]]
    assert control(live) == preserved
    assert {key: identity(live, *key) for key in controls} == controls


def test_interrupted_build(live: Recorder, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    live.private_builds = True
    preserved = control(live)
    app = project(tmp_path)
    defaults = life._sessions.copy()
    live.hold_build.set()
    pending: dict[tuple[str, str], str] = {}
    close = life._ProjectSession.close

    def interrupt(future: Future[Any], timeout: float) -> None:
        assert live.committed.wait(15)
        assert future.running()
        tag = tag_of(live)
        pending["images", tag] = output(live, tag)["Id"]
        raise KeyboardInterrupt

    def rollback(session: life._ProjectSession) -> None:
        live.release_build.set()  # Discard the response only once rollback begins.
        close(session)
        assert session._process.returncode == 0

    monkeypatch.setattr(Future, "result", interrupt)
    monkeypatch.setattr(life._ProjectSession, "close", rollback)
    with pytest.raises(KeyboardInterrupt) as caught:
        app.start()
    assert not getattr(caught.value, "__notes__", [])
    assert app._project is None
    assert life._sessions == defaults
    assert pending
    assert not live.created
    assert [route for _, method, route in live.routes if method == "POST"] == ["build"]
    assert live.removed_images == list(pending.values())
    assert all(fixtures.absent(live, *key, uid) for key, uid in pending.items())
    assert control(live) == preserved


def test_owner_death_after_commit(live: Recorder, tmp_path: Path) -> None:
    live.private_builds = True
    preserved = control(live)
    project(tmp_path)
    live.hold_build.set()
    code = "import sys; from testcontainers.compose import DockerCompose; DockerCompose(sys.argv[1]).start()"
    with subprocess.Popen([sys.executable, "-c", code, str(tmp_path)]) as child:
        try:
            assert live.committed.wait(15)
            tag = tag_of(live)
            image = output(live, tag)
            assert child.poll() is None
            child.kill()
            assert child.wait(timeout=5) == -signal.SIGKILL
        finally:
            live.release_build.set()
            if child.poll() is None:
                child.kill()
        wait_removed(live, {("images", tag): image["Id"]})
    assert not live.created
    assert [route for _, method, route in live.routes if method == "POST"] == ["build"]
    assert live.removed_images == [image["Id"]]
    assert control(live) == preserved
