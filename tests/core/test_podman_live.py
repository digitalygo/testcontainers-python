"""Run with TESTCONTAINERS_PODMAN_LIVE=1 on Linux with rootless Podman 5.4.2.

Cache nginx:alpine and alpine:3.23 first. Optionally set TC_PYTHON_PULL_TAG to
an independently checked, uncached Alpine patch tag. Pulled images stay cached.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode
from uuid import uuid4

import pytest

if TYPE_CHECKING:
    from ._podman_live_proxy import Recorder

pytestmark = pytest.mark.skipif(os.getenv("TESTCONTAINERS_PODMAN_LIVE") != "1", reason="requires live rootless Podman")
ALPINE = "docker.io/library/alpine:3.23"
NGINX = "docker.io/library/nginx:alpine"
MARK = "tc.python.live"


def api(
    path: str,
    route: str,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    *,
    polling: bool = False,
    cleanup_race: bool = False,
) -> Any:
    """Independent observer and external fixture owner, not used in the SDK child."""
    with socket.socket(socket.AF_UNIX) as sock:
        sock.settimeout(15)
        sock.connect(path)
        conn = http.client.HTTPConnection("localhost")
        conn.sock = sock
        conn.request(
            method, "/v5.4.2/libpod/" + route, json.dumps(body) if body else None, {"Content-Type": "application/json"}
        )
        with conn.getresponse() as response:
            if response.status == 404 and (method == "GET" or cleanup_race):
                return None
            if polling and response.status == 500:
                # Libpod can fail inspect mid-removal. This is not proof of absence:
                # keep polling until both exact identifiers return 404.
                print("retry concurrent inspect", route, response.status)
                return False
            assert 200 <= response.status < 300, (method, route, response.status)
            data = response.read()
            if method == "GET":
                result = json.loads(data)
                assert result is not None
                return result
            return None


@pytest.fixture
def live(monkeypatch: pytest.MonkeyPatch) -> Iterator[Recorder]:
    from ._podman_live_proxy import recording

    upstream = f"/run/user/{os.geteuid()}/podman/podman.sock"
    with tempfile.TemporaryDirectory() as work:
        proxy = Path(work) / "proxy.sock"
        with recording(proxy, upstream) as recorder:
            info = api(str(proxy), "info")
            security = info["host"]["security"]
            assert info["version"]["Version"] == "5.4.2"
            assert security["rootless"] is True
            print(f"{upstream}: Podman 5.4.2 rootless, SELinux={security['selinuxEnabled']}")
            monkeypatch.setenv("DOCKER_HOST", "unix:///nonexistent/tc-python-docker.sock")
            monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
            monkeypatch.setenv("CONTAINER_HOST", f"unix://{proxy}")
            yield recorder


def identity(live: Recorder, kind: str, name: str) -> str | None:
    obj = api(live.upstream, f"{kind}/{name}/json")
    if obj is None:
        return None
    assert obj.get("Name", obj.get("name")) == name
    labels = obj["Config"]["Labels"] if kind == "containers" else obj.get("Labels", obj.get("labels"))
    expected = live.created[kind, name]
    # Match the SDK's actual unguessable ownership metadata, not just a name or global label.
    assert any(len(value) >= 32 for value in expected.values())
    assert expected.items() <= labels.items()
    if kind == "volumes":
        assert live.volume_birth.setdefault(name, obj["CreatedAt"]) == obj["CreatedAt"]
        return name
    uid = obj["Id"] if kind == "containers" else obj["id"]
    assert re.fullmatch("[a-f0-9]{64}", uid)
    return str(uid)


def absent(live: Recorder, kind: str, name: str, uid: str) -> bool:
    return all(api(live.upstream, f"{kind}/{key}/json", polling=True) is None for key in {name, uid})


def wait_removed(live: Recorder, resources: dict[tuple[str, str], str]) -> None:
    deadline = time.monotonic() + 40
    for (kind, name), uid in resources.items():
        while not absent(live, kind, name, uid):
            assert time.monotonic() < deadline, (kind, name, uid)
            time.sleep(0.2)
        print("absent", kind, name, uid)


def cleanup(live: Recorder, kind: str, name: str, uid: str | None) -> None:
    current = identity(live, kind, name)
    if current is None:
        return
    assert uid is None or uid == current
    if kind == "containers":
        api(live.upstream, f"containers/{current}/stop?t=3", "POST", cleanup_race=True)
    # The helper may finish between our verified inspect and the fallback DELETE.
    api(live.upstream, f"{kind}/{current}", "DELETE", cleanup_race=True)
    assert absent(live, kind, name, current)
    print("fixture cleanup confirmed absent", kind, name, current)


@pytest.fixture
def external(live: Recorder) -> Iterator[str]:
    name = "tc-py-ext-" + uuid4().hex
    resources = {}
    try:
        for kind in ("networks", "volumes"):
            assert api(live.upstream, f"{kind}/{name}/json") is None
            labels = {MARK: uuid4().hex}
            live.created[kind, name] = labels
            api(live.upstream, f"{kind}/create", "POST", {"name": name, "labels": labels})
            uid = identity(live, kind, name)
            assert uid
            resources[kind, name] = uid
        yield name
        for key, uid in resources.items():
            assert identity(live, *key) == uid
            print("preserved external", *key, uid)
    finally:
        for key, uid in resources.items():
            cleanup(live, *key, uid)
        wait_removed(live, resources)


def managed_keys(live: Recorder, ids: dict[str, str], ready: Path) -> list[tuple[str, str]]:
    inspected = api(live.upstream, f"containers/{ids['containers']}/json")
    (network,) = inspected["NetworkSettings"]["Networks"]
    (volume,) = (m["Name"] for m in inspected["Mounts"] if m["Destination"] == "/data")
    for generated in (network, volume):
        assert re.fullmatch(r"tc-[0-7][0-9A-HJKMNP-TV-Z]{25}", generated)
    assert network != volume
    ids["volumes"] = volume
    return [
        ("containers", inspected["Name"]),
        ("containers", ready.name + "-peer"),
        ("networks", network),
        ("volumes", volume),
    ]


@contextmanager
def consumer(
    live: Recorder, work: Path, mode: str, extra: str = ""
) -> Iterator[tuple[subprocess.Popen[bytes], dict[tuple[str, str], str]]]:
    name = "tc-py-" + uuid4().hex
    ready = work / name
    keys = [("containers", name), ("containers", name + "-peer")]
    assert all(api(live.upstream, f"{kind}/{key}/json") is None for kind, key in keys)
    resources: dict[tuple[str, str], str] = {}
    program = "hold" if mode in {"victim", "released"} else mode
    with subprocess.Popen([sys.executable, __file__, program, str(ready), extra], stdin=subprocess.PIPE) as child:
        try:
            deadline = time.monotonic() + 90
            while not ready.exists():
                assert child.poll() is None, (mode, child.returncode)
                assert time.monotonic() < deadline, mode
                time.sleep(0.05)
            assert child.poll() is None
            ids = json.loads(ready.read_text())
            if "networks" in ids:
                keys = managed_keys(live, ids, ready)
            for kind, key in keys:
                field = "peer" if key == ready.name + "-peer" else kind
                if field not in ids:
                    continue
                uid = identity(live, kind, key)
                assert uid
                assert uid == ids[field]
                resources[kind, key] = uid
                print("owned", child.pid, kind, key, uid)
            assert len(ids) == len(resources)
            yield child, resources
            if mode in {"victim", "released"}:
                assert child.returncode == (-signal.SIGKILL if mode == "victim" else 0)
            else:
                assert child.poll() is None
                assert child.stdin
                child.stdin.close()
                assert child.wait(timeout=45) == 0
            wait_removed(live, resources)
        finally:
            if child.stdin:
                child.stdin.close()
            try:
                child.wait(timeout=45)
            except subprocess.TimeoutExpired:
                child.terminate()
                child.wait(timeout=10)
            with ExitStack() as fallback:
                for key_pair in reversed(keys):
                    if key_pair in live.created:
                        fallback.callback(cleanup, live, *key_pair, resources.get(key_pair))


def test_recorder_refuses_compatibility_api() -> None:
    from ._podman_live_proxy import recording

    with tempfile.TemporaryDirectory() as work:
        proxy = Path(work) / "proxy.sock"
        with recording(proxy, "/nonexistent") as recorder:
            for path in ("/version", "/v1.41/containers/json", "/v5.4.2/libpod/%2e%2e/info", "/v5.4.1/libpod/info"):
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.settimeout(3)
                    sock.connect(str(proxy))
                    sock.sendall(f"GET {path}?private HTTP/1.1\r\n\r\n".encode())
                    assert sock.recv(256).startswith(b"HTTP/1.1 403")
                assert "non-native" in recorder.rejected.pop()
            assert not recorder.routes


@pytest.mark.parametrize("kind", ["network", "volume"])
def test_native_collision(live: Recorder, external: str, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from testcontainers.core import _podman_lifecycle as life
    from testcontainers.core._podman_transport import PodmanTransport

    from ._podman_live_proxy import recording

    # Simulate only the stale negative preflight. Use real duplicate-create
    # responses, inspection and cleanup through a separate strict recorder so
    # the losing POST cannot overwrite the control owner's recorded labels.
    inspect = life._Intent.inspect
    missed = False

    def stale(item: life._Intent, api: PodmanTransport, timeout: float | None = None) -> dict[str, Any] | None:
        nonlocal missed
        if not missed and item.name == external:
            missed = True
            return None
        return inspect(item, api, timeout)

    monkeypatch.setattr(life._Intent, "inspect", stale)
    fresh = life._new_name()
    monkeypatch.setattr(life, "_new_name", iter((external, fresh)).__next__)
    with tempfile.TemporaryDirectory() as work:
        proxy = Path(work) / "collision.sock"
        with recording(proxy, live.upstream) as recorder:
            ledger = life._Ledger(PodmanTransport(str(proxy)))
            ledger.ready()
            try:
                ledger.create(kind, None, {})
                assert [item.name for item in ledger.intents] == [fresh]
                uid = identity(recorder, kind + "s", fresh)
                assert uid
            finally:
                ledger.cleanup()
            assert absent(recorder, kind + "s", fresh, uid)
            assert not any(method == "DELETE" and external in route for _, method, route in recorder.routes)
            assert identity(live, kind + "s", external)


def test_public_http(live: Recorder, tmp_path: Path) -> None:
    for image in (ALPINE, NGINX):
        assert api(live.upstream, f"images/{image}/json"), f"cache {image} first"
    with consumer(live, tmp_path, "http") as (child, owned):
        cid = next(uid for (kind, _), uid in owned.items() if kind == "containers")
        requests = [(method, route) for pid, method, route in live.routes if pid == child.pid]
        assert requests.index(("PUT", f"containers/{cid}/archive")) < requests.index(
            ("POST", f"containers/{cid}/start")
        )
        routes = [route for _, route in requests]
        for suffix in ("/logs", "/exec", "/wait", "/archive", "/start"):
            assert any(route.endswith(suffix) for route in routes)
    assert (child.pid, "POST", f"containers/{cid}/stop") in live.routes
    assert not any(route == "images/pull" for _, _, route in live.routes)


def test_crash(live: Recorder, external: str, tmp_path: Path) -> None:
    assert api(live.upstream, f"images/{ALPINE}/json")
    with consumer(live, tmp_path, "hold", external) as (sibling, kept):
        with consumer(live, tmp_path, "victim", external) as (victim, doomed):
            assert len(kept) == len(doomed) == 3
            assert kept.keys().isdisjoint(doomed)
            cid = next(uid for (kind, _), uid in doomed.items() if kind == "containers")
            api(live.upstream, f"networks/{external}/connect", "POST", {"container": cid})
            inspected = api(live.upstream, f"containers/{cid}/json")
            assert inspected["State"]["Running"]
            assert external in inspected["NetworkSettings"]["Networks"]
            assert any(mount.get("Name") == external for mount in inspected["Mounts"])
            assert victim.poll() is None
            start = len(live.routes)
            print("SIGKILL owned child", victim.pid)
            victim.kill()
            assert victim.wait(timeout=10) == -signal.SIGKILL
        helpers = {
            pid for pid, method, route in live.routes[start:] if method == "DELETE" and route == f"containers/{cid}"
        }
        assert len(helpers) == 1
        assert not helpers.intersection({os.getpid(), victim.pid, sibling.pid})
        for (kind, name), uid in doomed.items():
            assert any(
                pid in helpers and method == "DELETE" and route in {f"{kind}/{uid}", f"{kind}/{name}"}
                for pid, method, route in live.routes[start:]
            )
        assert sibling.poll() is None
        for key, uid in kept.items():
            assert identity(live, *key) == uid
            print("preserved sibling", *key, uid)
            if key[0] == "containers":
                assert api(live.upstream, f"containers/{uid}/json")["State"]["Running"]


@pytest.mark.parametrize("mode", ["victim", "released"], ids=["sigkill", "clean"])
def test_shared_volume(live: Recorder, external: str, tmp_path: Path, mode: str) -> None:
    assert api(live.upstream, f"images/{ALPINE}/json")
    with consumer(live, tmp_path, "hold", external) as (independent, kept):
        with consumer(live, tmp_path, mode, external) as (creator, owned):
            (volume,) = (uid for (kind, _), uid in owned.items() if kind == "volumes")
            labels = live.created["volumes", volume].copy()
            session = "org.testcontainers.podman.session"
            (container,) = (key for key in owned if key[0] == "containers")
            assert labels[session] == live.created[container][session]
            assert re.fullmatch("[0-9a-f]{48}", labels["org.testcontainers.podman.resource"])
            with consumer(live, tmp_path, "hold", volume) as (sibling, mounted):
                cid = next(uid for (kind, _), uid in mounted.items() if kind == "containers")
                assert creator.poll() is None
                if mode == "victim":
                    print("SIGKILL owned creator", creator.pid)
                    creator.kill()
                    assert creator.wait(timeout=10) == -signal.SIGKILL
                else:
                    assert creator.stdin
                    creator.stdin.close()
                    assert creator.wait(timeout=45) == 0
                wait_removed(live, {key: uid for key, uid in owned.items() if key[0] != "volumes"})
                # Start the clock after the creator's dependent objects are gone.
                # Its former cleanup loop gave up after 15 seconds per kind.
                start = time.monotonic()
                for delay in (0, 34):
                    time.sleep(delay)
                    assert sibling.poll() is None
                    inspected = api(live.upstream, f"containers/{cid}/json")
                    assert inspected["State"]["Running"]
                    assert any(
                        mount.get("Name") == volume and mount["Destination"] == "/external"
                        for mount in inspected["Mounts"]
                    )
                    assert live.created["volumes", volume] == labels
                    assert identity(live, "volumes", volume) == volume
                    print("still mounted", volume, "after", time.monotonic() - start, "seconds")
                released = len(live.routes)
            # The creator context requires a 404 before fallback cleanup runs.
        assert any(method == "DELETE" and route == f"volumes/{volume}" for _, method, route in live.routes[released:])
        assert independent.poll() is None
        for key, uid in kept.items():
            assert identity(live, *key) == uid
            if key[0] == "containers":
                assert api(live.upstream, f"containers/{uid}/json")["State"]["Running"]


def test_shared_network(live: Recorder, external: str, tmp_path: Path) -> None:
    from unittest.mock import patch

    from ._podman_live_proxy import PREFIX, Handler

    # The recorder strips queries. Reject network DELETE options before forwarding,
    # without logging potentially sensitive query strings.
    class UnforcedNetworkHandler(Handler):
        def handle(self) -> None:
            readline = self.rfile.readline

            def checked_line(limit: int = -1) -> bytes:
                line = readline(limit)
                if line.startswith(f"DELETE {PREFIX}networks/".encode()) and b"?" in line:
                    raise AssertionError("unexpected network DELETE options")
                return line

            with patch.object(self.rfile, "readline", checked_line):
                super().handle()

    live.RequestHandlerClass = UnforcedNetworkHandler
    assert api(live.upstream, f"images/{ALPINE}/json")
    with consumer(live, tmp_path, "hold", external) as (independent, kept):
        start = len(live.routes)
        with consumer(live, tmp_path, "victim", external) as (creator, owned):
            ((name, nid),) = ((name, uid) for (kind, name), uid in owned.items() if kind == "networks")
            ((creator_name, creator_id),) = ((n, uid) for (kind, n), uid in owned.items() if kind == "containers")
            (helper,) = (
                pid for pid, method, route in live.routes[start:] if (method, route) == ("POST", "networks/create")
            )
            assert helper not in {os.getpid(), creator.pid, independent.pid}
            with consumer(live, tmp_path, "join", name) as (sibling, joined):
                (cid,) = joined.values()

                def check_attachment() -> None:
                    assert sibling.poll() is None
                    assert identity(live, "networks", name) == nid
                    inspected = api(live.upstream, f"containers/{cid}/json")
                    assert inspected["State"]["Running"]
                    assert inspected["NetworkSettings"]["Networks"][name]["NetworkID"] == nid

                check_attachment()
                assert creator.poll() is None
                print("SIGKILL owned creator", creator.pid, "helper", helper)
                creator.kill()
                assert creator.wait(timeout=10) == -signal.SIGKILL
                wait_removed(live, {("containers", creator_name): creator_id})
                assert (helper, "DELETE", f"containers/{creator_id}") in live.routes[start:]
                # Hold the network beyond the helper's initial 15-second sweep.
                time.sleep(20)
                check_attachment()
                print("still attached after 20 seconds", cid, nid)
                released = len(live.routes)
            assert (sibling.pid, "POST", f"containers/{cid}/stop") in live.routes[released:]
            # Require both 404s before the creator fixture can attempt fallback cleanup.
            wait_removed(live, {("networks", name): nid})
            assert (helper, "DELETE", f"networks/{name}") in live.routes[released:]
        assert independent.poll() is None
        for key, uid in kept.items():
            assert identity(live, *key) == uid
            if key[0] == "containers":
                assert api(live.upstream, f"containers/{uid}/json")["State"]["Running"]


def test_uncached(live: Recorder, tmp_path: Path) -> None:
    tag = os.getenv("TC_PYTHON_PULL_TAG")
    if not tag:
        pytest.skip("set TC_PYTHON_PULL_TAG to an uncached Alpine patch tag")
    assert re.fullmatch(r"3\.\d+\.\d+", tag)
    image = "docker.io/library/alpine:" + tag
    assert api(live.upstream, f"images/{image}/json") is None
    with consumer(live, tmp_path, "pull", image) as (child, _):
        assert (child.pid, "POST", "images/pull") in live.routes
        print("pulled", image, api(live.upstream, f"images/{image}/json")["Id"])


def test_build(live: Recorder, tmp_path: Path) -> None:
    marker = uuid4().hex
    route = "images/json?" + urlencode({"filters": json.dumps({"label": [f"{MARK}={marker}"]})})
    assert not api(live.upstream, route)
    context = tmp_path / "build"
    context.mkdir()
    (context / "Dockerfile").write_text(f"FROM scratch\nLABEL {MARK}={marker}\n")
    try:
        with consumer(live, tmp_path, "build") as (child, _):
            assert (child.pid, "POST", "build") in live.routes
            (built,) = api(live.upstream, route)
            assert built["Id"] == (tmp_path / "built").read_text()
    finally:
        for item in api(live.upstream, route):
            uid = item["Id"]
            assert re.fullmatch("[0-9a-f]{64}", uid)
            image = api(live.upstream, f"images/{uid}/json")
            assert image["Id"] == uid
            assert image["Labels"][MARK] == marker
            assert not image["RepoTags"]
            api(live.upstream, f"images/{uid}?noprune=true", "DELETE")
            assert api(live.upstream, f"images/{uid}/json") is None
            print("removed scratch build", uid)


# The subprocess below only imports public consumer APIs. In particular it never
# calls a cleanup hook, even after the cooperative EOF from the parent.
def announce(ready: Path, **ids: str | None) -> None:
    temp = ready.with_suffix(".tmp")
    temp.write_text(json.dumps(ids))
    temp.rename(ready)
    sys.stdin.buffer.read(1)


def http_probe(ready: Path, network: Network, web: DockerContainer) -> None:
    from testcontainers.core.wait_strategies import HttpWaitStrategy

    bind = ready.parent / "bind"
    bind.mkdir()
    (bind / "token").write_text(ready.name)
    web.with_network_aliases("web").with_exposed_ports(80).with_volume_mapping(bind, "/bind")
    web.with_copy_into_container(b"prestart", "/usr/share/nginx/html/probe")
    web.waiting_for(
        HttpWaitStrategy(80, "/probe").for_response_predicate(lambda body: body == "prestart").with_startup_timeout(20)
    )
    with web:
        port = web.get_exposed_port(80)
        assert port > 0
        assert web.status == "running"
        conn = http.client.HTTPConnection(web.get_container_host_ip(), port, timeout=5)
        try:
            conn.request("GET", "/probe")
            assert conn.getresponse().read() == b"prestart"
        finally:
            conn.close()
        assert b"GET /probe" in web.get_logs()[0]
        web.copy_into_container(b"live", "/tmp/live")
        web.copy_from_container("/tmp/live", ready.parent / "result")
        assert (ready.parent / "result").read_bytes() == b"live"
        result = web.exec(["sh", "-c", "cat /bind/token > /data/token && echo out && echo err >&2 && exit 17"])
        assert result.exit_code == 17
        assert sorted(result.output.splitlines()) == [b"err", b"out"]
        peer = (
            DockerContainer(ALPINE, name=ready.name + "-peer")
            .with_network(network)
            .with_volume_mapping(
                next(m["Name"] for m in web.get_wrapped_container().attrs["Mounts"] if m["Destination"] == "/data"),
                "/data",
            )
        )
        peer.with_command(
            ["sh", "-c", "wget -T 5 -qO- http://web/probe && cat /data/token && printf stderr >&2 && exit 29"]
        )
        with peer:
            assert peer.wait() == 29
            assert peer.get_logs() == (b"prestart" + ready.name.encode(), b"stderr")
            print("HTTP and DNS passed, host port", port, flush=True)
            announce(
                ready,
                containers=web.get_container_id(),
                peer=peer.get_container_id(),
                networks=network.id,
            )
        web.get_wrapped_container().stop(timeout=5)
        web.reload()
        assert web.status == "exited"


def run(mode: str, ready: Path, extra: str) -> None:
    if mode == "build":
        with DockerImage(ready.parent / "build", clean_up=False) as image:
            assert image.short_id
            assert image.get_logs()
            (ready.parent / "built").write_text(str(image.get_wrapped_image().id).removeprefix("sha256:"))
            announce(ready)
    elif mode == "join":
        peer = DockerContainer(ALPINE, name=ready.name).with_kwargs(network=extra)
        with peer.with_command(["sh", "-c", "trap 'exit 0' TERM; sleep 300 & wait"]):
            assert peer.exec(["ping", "-c", "1", "-W", "3", "creator"]).exit_code == 0
            print("creator DNS and reachability passed", extra, flush=True)
            announce(ready, containers=peer.get_container_id())
            peer.get_wrapped_container().stop(timeout=5)
    elif mode == "pull":
        with DockerContainer(extra, name=ready.name).with_command(["sh", "-c", "exit 7"]) as pulled:
            assert pulled.wait() == 7
            announce(ready, containers=pulled.get_container_id())
    else:
        with Network() as network:
            app = DockerContainer(NGINX if mode == "http" else ALPINE).with_network(network)
            app.with_managed_volume("/data")
            if mode != "http":
                app.with_network_aliases("creator")
            if mode == "http":
                http_probe(ready, network, app)
            else:
                app.with_volume_mapping(extra, "/external", "rw").with_command(
                    ["sh", "-c", "trap 'exit 0' TERM; sleep 300 & wait"]
                )
                with app:
                    assert app.exec(["touch", "/external/marker", "/data/marker"]).exit_code == 0
                    announce(ready, containers=app.get_container_id(), networks=network.id)
    assert os.environ["DOCKER_HOST"] == "unix:///nonexistent/tc-python-docker.sock"


if TYPE_CHECKING or __name__ == "__main__":
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.image import DockerImage
    from testcontainers.core.network import Network

if __name__ == "__main__":
    run(sys.argv[1], Path(sys.argv[2]), sys.argv[3])
