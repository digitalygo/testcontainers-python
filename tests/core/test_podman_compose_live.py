"""TESTCONTAINERS_PODMAN_LIVE=1 pytest tests/core/test_podman_compose_live.py"""

from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import Future
from pathlib import Path
from typing import Any

import pytest

from testcontainers.compose import DockerCompose
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman import PodmanClient, PodmanContainer
from testcontainers.core._podman_transport import PodmanError, PodmanUnsupportedError
from testcontainers.core.wait_strategies import HttpWaitStrategy

from . import test_podman_live as fixtures
from ._podman_live_proxy import Recorder
from .test_podman_live import ALPINE, NGINX, identity, wait_removed

live = fixtures.live
external = fixtures.external

pytestmark = pytest.mark.skipif(os.getenv("TESTCONTAINERS_PODMAN_LIVE") != "1", reason="requires live rootless Podman")


def fixture(work: Path, bridge: str) -> DockerCompose:
    # Only the peer joins the extra network. It must fetch nginx via private DNS.
    (work / "compose.yaml").write_text(f"""services:
  web:
    image: {NGINX}
    ports: ['127.0.0.1::80/tcp']
  peer:
    image: {ALPINE}
    command: [sleep, '120']
    networks: [default, shared]
networks:
  shared:
    external: true
    name: {bridge}
""")
    return DockerCompose(work).waiting_for({"web": HttpWaitStrategy(80).with_startup_timeout(10)})


def owned(recorder: Recorder, before: set[tuple[str, str]]) -> dict[tuple[str, str], str]:
    resources = {}
    for key in recorder.created.keys() - before:
        assert re.fullmatch(r"tc-[0-7][0-9A-HJKMNP-TV-Z]{25}", key[1])
        uid = identity(recorder, *key)
        assert uid
        resources[key] = uid
    assert sorted(k for k, _ in resources) == ["containers", "containers", "networks"]
    return resources


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded.*:DeprecationWarning")
def test_public_compose(live: Recorder, external: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Docker or CLI probe")

    for name in ("get_docker_host_hostname", "_default_compose_binary", "subprocess_run"):
        monkeypatch.setattr("testcontainers.compose.compose." + name, forbidden)
    project = fixture(tmp_path, external)
    initial = live.routes.copy()
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path, build=True).start()
    (tmp_path / "invalid.yml").write_text("services: {web: {image: nginx}, peer: {image: alpine, build: .}}")
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path, compose_file_name="invalid.yml").start()
    assert live.routes == initial
    before = set(live.created)
    with project:
        sibling = owned(live, before)
        assert project._project
        assert project._project.session
        session = project._project.session
        pid = os.fork()
        if not pid:
            try:
                project.stop()
            except PodmanError:
                os._exit(int(session._lease.fileno() != -1 or session._channel.fileno() != -1))
            os._exit(1)
        assert os.waitpid(pid, 0)[1] == 0
        web = project.get_container("web")
        assert web.status == "running"
        peer = project.get_container("peer")
        assert peer.ID
        assert peer.Name
        assert peer.Project
        assert peer.Project == web.Project

        def check_aliases(container_id: str) -> None:
            inspected = fixtures.api(live.upstream, f"containers/{container_id}/json")
            networks = inspected["NetworkSettings"]["Networks"]
            assert "peer" not in (networks[external]["Aliases"] or [])
            (private,) = networks.keys() - {external}
            assert "peer" in networks[private]["Aliases"]

        check_aliases(peer.ID)
        result = PodmanContainer(PodmanClient().transport, peer.ID, peer.Name).exec_run(
            ["wget", "-T", "5", "-qO-", "http://web/"]
        )
        assert result.exit_code == 0, result.output
        assert b"Welcome to nginx" in result.output
        host, port = project.get_service_host_and_port("web", 80)
        assert host == project.get_service_host("web") == "127.0.0.1"
        assert port == web.get_exposed_port(80) == project.get_service_port("web")
        assert port
        assert port != 80
        before = set(live.created)
        failed = fixture(tmp_path, external)
        victims: dict[tuple[str, str], str] = {}

        def fail(body: str) -> bool:
            victims.update(owned(live, before))
            other = failed.get_container("peer")
            assert other.Project
            assert other.Project != peer.Project
            assert other.ID
            check_aliases(other.ID)
            raise KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt):
            failed.waiting_for(
                {"web": HttpWaitStrategy(80).for_response_predicate(fail).with_startup_timeout(10)}
            ).start()
        failed.stop()
        assert victims
        wait_removed(live, victims)
        assert all(identity(live, *key) == value for key, value in sibling.items())
        assert project.get_container("web").ID == web.ID
        assert not any(route.startswith(("images/pull", "volumes/")) for _, _, route in live.routes)
    project.stop()
    wait_removed(live, sibling)


def test_interrupted_create(live: Recorder, external: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = fixture(tmp_path, external)
    before = set(live.created)
    defaults = life._sessions.copy()
    result = Future.result
    receive = life._receive
    release = threading.Event()
    calls = replies = 0

    def hold_reply(channel: socket.socket) -> dict[str, Any]:
        nonlocal replies
        replies += 1
        if replies == 4:  # Ready plus network and two container creates.
            assert release.wait(15)
        return receive(channel)

    def interrupt(future: Future[Any], timeout: float) -> Any:
        nonlocal calls
        calls += 1
        if calls < 3:
            return result(future, timeout)
        deadline = time.monotonic() + 10
        while len(live.created.keys() - before) != 3:
            assert time.monotonic() < deadline
            time.sleep(0.001)
        assert future.running()
        raise KeyboardInterrupt

    monkeypatch.setattr(life, "_receive", hold_reply)
    monkeypatch.setattr(Future, "result", interrupt)
    try:
        with pytest.raises(KeyboardInterrupt):
            project.start()
    finally:
        release.set()
    project.stop()
    assert life._sessions == defaults
    deletes = [route for _, method, route in live.routes if method == "DELETE"]
    assert [route.split("/")[0] for route in deletes] == ["containers", "containers", "networks"]
    for kind, name in live.created.keys() - before:
        assert identity(live, kind, name) is None


def test_compose_sigkill(live: Recorder, external: str, tmp_path: Path) -> None:
    before = set(live.created)
    with fixture(tmp_path, external):
        sibling = owned(live, before)
        before = set(live.created)
        ready = tmp_path / "ready"
        code = """
import json, sys
from pathlib import Path
from testcontainers.compose import DockerCompose
with DockerCompose(sys.argv[1]) as project:
    path = Path(sys.argv[1]) / 'ready'
    path.with_suffix('.tmp').write_text(json.dumps([c.ID for c in project.get_containers()]))
    path.with_suffix('.tmp').rename(path)
    sys.stdin.read()
"""
        with subprocess.Popen([sys.executable, "-c", code, str(tmp_path)], stdin=subprocess.PIPE) as child:
            try:
                deadline = time.monotonic() + 40
                while not ready.exists():
                    assert child.poll() is None
                    assert time.monotonic() < deadline
                    time.sleep(0.05)
                victims = owned(live, before)
                assert set(json.loads(ready.read_text())) == {
                    uid for (kind, _), uid in victims.items() if kind == "containers"
                }
                child.kill()
                assert child.wait(timeout=10) == -signal.SIGKILL
            finally:
                if child.stdin:
                    child.stdin.close()
            wait_removed(live, victims)
            assert all(identity(live, *key) == value for key, value in sibling.items())
    wait_removed(live, sibling)
