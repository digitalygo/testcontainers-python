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


def fixture(work: Path, bridge: str, *, managed: bool = False, image: str = ALPINE) -> DockerCompose:
    # Only the peer joins the extra network. It must fetch nginx via private DNS.
    spec = f"""services:
  web:
    image: {NGINX}
    ports: ['127.0.0.1::80/tcp']
  peer:
    image: {image}
    command: [sleep, '120']
    networks: [default, shared]
networks:
  shared:
    external: true
    name: {bridge}
"""
    if managed:
        spec = spec.replace("  web:\n", "  web:\n    volumes: ['data:/data:ro']\n")
        spec = spec.replace("  peer:\n", "  peer:\n    volumes: ['data:/data']\n")
        spec += "volumes: {data: {}}\n"
    (work / "compose.yaml").write_text(spec)
    return DockerCompose(work, pull=managed).waiting_for({"web": HttpWaitStrategy(80).with_startup_timeout(10)})


def owned(recorder: Recorder, before: set[tuple[str, str]], *, managed: bool = False) -> dict[tuple[str, str], str]:
    resources = {}
    for key in recorder.created.keys() - before:
        assert re.fullmatch(r"tc-[0-7][0-9A-HJKMNP-TV-Z]{25}", key[1])
        uid = identity(recorder, *key)
        assert uid
        resources[key] = uid
    expected = ["containers", "containers", "networks"]
    if managed:
        expected.append("volumes")
    assert sorted(k for k, _ in resources) == expected
    assert len({recorder.created[key][life._SESSION] for key in resources}) == 1
    return resources


def shared_data(project: DockerCompose, value: str, live: Recorder, volume: str) -> None:
    def run(service: str, *args: str) -> Any:
        item = project.get_container(service)
        assert item.ID
        assert item.Name
        (mount,) = fixtures.api(live.upstream, f"containers/{item.ID}/json")["Mounts"]
        assert mount["Type"] == "volume"
        assert mount["Name"] == volume
        assert mount["Destination"] == "/data"
        assert mount["RW"] is (service == "peer")
        return PodmanContainer(PodmanClient().transport, item.ID, item.Name).exec_run(list(args))

    assert run("peer", "test", "!", "-e", "/data/value").exit_code == 0
    assert run("peer", "sh", "-c", f"echo {value} >/data/value").exit_code == 0
    assert run("web", "cat", "/data/value").output.strip() == value.encode()
    assert run("web", "touch", "/data/forbidden").exit_code != 0


@pytest.mark.parametrize("cold", [False, True])
def test_volume_pair(live: Recorder, external: str, tmp_path: Path, cold: bool) -> None:
    image = ALPINE
    if cold:
        tag = os.getenv("TC_PYTHON_COMPOSE_PULL_TAG")
        if not tag:
            pytest.skip("set TC_PYTHON_COMPOSE_PULL_TAG to an independently verified uncached Alpine patch tag")
        assert re.fullmatch(r"3\.[0-9]+\.[0-9]+", tag)
        image = f"docker.io/library/alpine:{tag}"
    first = fixture(tmp_path, external, managed=True, image=image)
    second = fixture(tmp_path, external, managed=True, image=image)
    invalid = tmp_path / "bad.yml"
    invalid.write_text((tmp_path / "compose.yaml").read_text().replace("data:/data']", "unknown:/data']"))
    start = len(live.routes)
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path, invalid.name, pull=True).start()
    assert len(live.routes) == start
    before = set(live.created)
    route = f"images/{image}/json"
    cached = fixtures.api(live.upstream, route)
    assert (cached is None) is cold
    print("initial image", image, "absent" if cold else cached["Id"])
    with first:
        sibling = owned(live, before, managed=True)
        (volume,) = [name for kind, name in sibling if kind == "volumes"]
        shared_data(first, "first", live, volume)
        before = set(live.created)
        with second:
            victims = owned(live, before, managed=True)
            (other,) = [name for kind, name in victims if kind == "volumes"]
            assert other != volume
            assert live.created["volumes", other][life._SESSION] != live.created["volumes", volume][life._SESSION]
            shared_data(second, "second", live, other)
        wait_removed(live, victims)
        assert all(identity(live, *key) == value for key, value in sibling.items())
        before = set(live.created)
        failed = fixture(tmp_path, external, managed=True, image=image)
        partial = {}

        def cancel(body: str) -> bool:
            partial.update(owned(live, before, managed=True))
            raise KeyboardInterrupt

        with pytest.raises(KeyboardInterrupt):
            failed.waiting_for(
                {"web": HttpWaitStrategy(80).for_response_predicate(cancel).with_startup_timeout(10)}
            ).start()
        assert partial
        wait_removed(live, partial)
        assert all(identity(live, *key) == value for key, value in sibling.items())
    wait_removed(live, sibling)
    actions = [
        path for _, method, path in live.routes[start:] if method == "POST" and path.endswith(("/pull", "/create"))
    ]
    creates = ["networks/create", "volumes/create", "containers/create", "containers/create"]
    assert actions == (["images/pull"] if cold else []) + creates * 3
    assert not any(method == "DELETE" and path.startswith("images/") for _, method, path in live.routes)
    print("cached after teardown", image, fixtures.api(live.upstream, route)["Id"])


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


@pytest.mark.parametrize("managed", [False, True])
def test_interrupted_create(
    live: Recorder, external: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, managed: bool
) -> None:
    project = fixture(tmp_path, external, managed=managed)
    count = 4 if managed else 3
    before = set(live.created)
    defaults = life._sessions.copy()
    result = Future.result
    receive = life._receive
    release = threading.Event()
    calls = replies = 0

    def hold_reply(channel: socket.socket) -> dict[str, Any]:
        nonlocal replies
        replies += 1
        if replies == count + 1:  # Ready plus every create.
            assert release.wait(15)
        return receive(channel)

    def interrupt(future: Future[Any], timeout: float) -> Any:
        nonlocal calls
        calls += 1
        if calls < count:
            return result(future, timeout)
        deadline = time.monotonic() + 10
        while len(live.created.keys() - before) != count:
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
    expected = ["containers", "containers", "networks"]
    if managed:
        expected.append("volumes")
    assert [route.split("/")[0] for route in deletes] == expected
    for kind, name in live.created.keys() - before:
        assert identity(live, kind, name) is None


@pytest.mark.parametrize("managed", [False, True])
def test_compose_sigkill(live: Recorder, external: str, tmp_path: Path, managed: bool) -> None:
    before = set(live.created)
    with fixture(tmp_path, external, managed=managed):
        sibling = owned(live, before, managed=managed)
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
                victims = owned(live, before, managed=managed)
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
