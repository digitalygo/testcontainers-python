"""Run: python -m pytest tests/core/test_podman_compose{,_volumes}.py tests/core/test_podman_{allocation,lifecycle}.py.

Python >=3.11 itertools.product extends the Compose model with one initially
missing image used twice, one private volume shared rw/ro, one borrowed bridge,
one sibling, and one private bridge. For each of nine completion points inject
one error or owner cancellation, or stop normally. At teardown independently
choose unchanged, absent, replaced or one transient volume delete error.

Project.start maps _image_exists, _pull_image and report readback to
three transport events before the first lease. _Ledger.create maps each
journaled effect to a delivered reply, then PodmanContainer.start to POST.
_Ledger.cleanup(project=True) maps to exact ordered DELETE attempts. The replay
runs public start/stop with synchronous helper delivery and a controlled daemon.
Assume a trusted engine, no out-of-band inspect/delete swap, serial same-instance
use and visible creates. A completed pull can populate cache even if cancelled.
IPC cancellation and collision/visibility bounds remain in the companion suites.
No liveness claim on permanent failure, helper death or delayed daemon work.
"""

from __future__ import annotations

from itertools import product
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pytest

from testcontainers.compose import DockerCompose
from testcontainers.core import _podman
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError, PodmanUnsupportedError

from .test_podman_compose import FAULTS, SPEC, Daemon

if TYPE_CHECKING:
    from pathlib import Path

IMAGE = "docker.io/library/alpine:3.23"
ID = "a" * 64
SHARED = (
    SPEC.replace("nginx:alpine", IMAGE)
    .replace("image: alpine", f"image: {IMAGE}")
    .replace("ports:", "volumes: ['data:/data'], ports:")
    .replace("command:", "volumes: ['data:/shared/path:ro'], command:")
    + "volumes: {data: {}}\n"
)
EVENTS = ("miss", "pull", "resolve", "network", "volume", "web", "start web", "peer", "start peer")
CUTS = [*product(EVENTS, (PodmanError, KeyboardInterrupt)), ("stop", None)]


@pytest.fixture(autouse=True)
def native(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    monkeypatch.delenv("REGISTRY_AUTH_FILE", raising=False)
    monkeypatch.setattr(_podman, "PodmanTransport", Mock(side_effect=AssertionError("unexpected request")))
    (tmp_path / "compose.yaml").write_text(SHARED)


@pytest.mark.parametrize(
    "spec",
    [
        *(
            SHARED.replace("data:/shared/path:ro", bad)
            for bad in (
                "data",
                "data:",
                "data:/",
                "data:relative",
                "data:/a/",
                "data://a",
                "data:/a/./b",
                "data:/a/../b",
                "data:/a:",
                "data:/a:ro,z",
                "data:/a:ro:rw",
                "./data:/a",
                "/host:/a",
                "other:/a",
                "data:/a b",
            )
        ),
        *(
            SHARED.replace("{data: {}}", bad)
            for bad in (
                "[]",
                "{unused: {}, data: {}}",
                "{data: {}, data: {}}",
                "{default: {}}",
                "{data: {external: true}}",
                "{data: {name: raw}}",
                "{data: {driver: local}}",
                "{data: {driver_opts: {}}}",
                "{data: null}",
            )
        ),
        *(
            SHARED.replace("{data: {}}", "{data: {}, two: {}}").replace("'data:/data'", f"'data:/data', '{extra}'")
            for extra in ("two:/data", "two:/data/child", "data:/other")
        ),
        SHARED.replace("'data:/data'", "{type: volume, source: data, target: /data}"),
        SHARED.replace("['data:/data']", "[]"),
        SHARED.replace(f"image: {IMAGE}, volumes: ['data:/shared", "image: host:65536/app, volumes: ['data:/shared"),
        SHARED.replace("data:/data", "data:/data:rw").replace("command:", "build: ., command:"),
    ],
)
def test_static_rejection(tmp_path: Path, spec: str) -> None:
    (tmp_path / "compose.yaml").write_text(spec)
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path, pull=True).start()


def model(cut: str, fault: str) -> tuple[list[str], list[str]]:
    events, containers = [], []
    deletes: list[str] = []
    for event in EVENTS:
        events.append(event)
        if event in ("web", "peer"):
            containers.append(event)
        if event == cut:
            break
    deletes.extend(reversed(containers))
    if "network" in events:
        deletes.append("network")
    if "volume" in events and fault not in ("absent", "replaced"):
        deletes.append("volume")
        if fault == "retry":
            deletes.append("volume")
    return events, deletes


def test_model_shared_volume() -> None:
    count = 0
    for (cut, _), fault in product(CUTS, FAULTS):
        events, deletes = model(cut, fault)
        assert events.count("pull") <= 1
        if cut in ("miss", "pull", "resolve"):
            assert not deletes
            assert "network" not in events
        if "web" in events:
            assert events.index("volume") < events.index("web")
        assert deletes == [n for n in ("peer", "web", "network") if n in events] + ["volume"] * (
            (1 + int(fault == "retry")) if "volume" in events and fault in ("owned", "retry") else 0
        )
        count += 1
    assert count == 76


class StorageDaemon(Daemon):
    timeout = 2
    volume = ""
    cached = False
    leased = False
    corrupt = ""

    def lease(self, transport: Any) -> StorageDaemon:
        assert self.cached
        assert not self.leased
        self.leased = True
        return self

    def create(self, kind: str, name: str | None, body: dict[str, Any]) -> Any:
        if kind == "volume":
            result = self.ledger.create(kind, name, body)
            self.event("volume")
            if self.corrupt == "missing":
                del self.objects[self.volume]
            if self.corrupt == "changed":
                self.objects[self.volume]["CreatedAt"] = "new"
            if self.corrupt == "foreign":
                self.objects[self.volume]["Labels"] = {}
            return result
        if kind == "container" and self.corrupt == "unregistered":
            body["volumes"][0]["Name"] = "other"
        return super().create(kind, name, body)

    def _create(self, kind: str, body: dict[str, Any]) -> Any:
        assert self.leased
        if kind == "volumes":
            assert not self.volume
            self.volume = body["Name"]
            assert self.volume != "data"
            assert self.ledger.intents[-1].name == self.volume
            obj = dict(body, Driver="local", Mountpoint="/private", CreatedAt="original")
            self.objects[self.volume] = obj
            return obj
        obj = super()._create(kind, body)
        if kind == "containers":
            assert body["image"] == IMAGE
            web = self.names[obj["Id"]] == "web"
            dest = "/data" if web else "/shared/path"
            assert body["volumes"] == [{"Name": self.volume, "Dest": dest, "Options": ["rw" if web else "ro"]}]
            mount = {
                "Type": "volume",
                "Name": self.volume,
                "Destination": dest,
                "RW": web,
                "Driver": "local",
                "Source": "/private",
            }
            obj["Mounts"] = [mount]
            if self.corrupt == "post":
                self.objects[self.volume]["CreatedAt"] = "replacement"
            elif self.corrupt == "extra":
                obj["Mounts"].append(mount)
            elif self.corrupt == "bad-list":
                obj["Mounts"] = {}
            elif self.corrupt == "SubPath" or self.corrupt in mount:
                mount[self.corrupt] = "unexpected"
        return obj

    def request(self, method: str, path: str, **kwargs: Any) -> Mock:
        if path.startswith("/images/"):
            assert not self.leased
            if path.endswith("/exists"):
                assert self.objects["existing"] is self.external
                self.event("hit" if self.cached else "miss")
                return Mock(status=204 if self.cached else 404)
            if path == "/images/pull":
                assert method == "POST"
                assert not self.cached
                assert kwargs["query"] == {"reference": IMAGE, "quiet": "true", "policy": "missing"}
                assert kwargs["headers"] == {}
                self.cached = True
                self.event("pull")
                report = {"error": {"error": "private"}, "id": {"id": 1}, "images": {"id": ID, "images": []}}
                data = report.get(self.corrupt, {"id": ID, "images": [ID]})
            else:
                assert method == "GET"
                assert path.endswith("/json")
                self.event("resolve")
                data = {"Id": "b" * 64 if self.corrupt == "resolution" else ID}
            return Mock(json=Mock(return_value=data))
        if method == "DELETE" and path.startswith("/volumes/"):
            assert path == f"/volumes/{self.volume}"
            assert not kwargs.get("query")
            assert self.objects[self.volume]["CreatedAt"] == "original"
            self.deleted.append("volume")
            if self.fault == "retry-volume":
                self.fault = "owned"
                raise PodmanError("volume still busy", 409)
            del self.objects[self.volume]
            return Mock(status=204)
        return super().request(method, path, **kwargs)

    def close(self) -> None:
        if self.volume:
            if self.fault == "absent":
                del self.objects[self.volume]
            elif self.fault == "replaced":
                self.objects[self.volume]["CreatedAt"] = "replacement"
        assert self.ledger.cleanup(project=True)


def setup_project(monkeypatch: pytest.MonkeyPatch, daemon: StorageDaemon) -> None:
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", daemon.lease)


@pytest.mark.parametrize("cut,error", CUTS)
@pytest.mark.parametrize("fault", FAULTS)
def test_volume_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cut: str, error: type[BaseException] | None, fault: str
) -> None:
    daemon = StorageDaemon(cut, error, "retry-volume" if fault == "retry" else fault)
    setup_project(monkeypatch, daemon)
    project = DockerCompose(tmp_path, pull=True)
    if error:
        with pytest.raises(error):
            project.start()
    else:
        project.start()
    project.stop()
    project.stop()
    assert (daemon.events, daemon.deleted) == model(cut, fault)
    assert daemon.cached is (cut != "miss")
    assert daemon.leased is daemon.ledger.closed is ("network" in daemon.events)
    assert daemon.objects["existing"] is daemon.external
    assert daemon.objects["sibling"] == {"Id": "f" * 64}
    assert (daemon.volume in daemon.objects) is (bool(daemon.volume) and fault == "replaced")


def test_second_miss_invalid_auth_before_any_post(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    daemon = StorageDaemon("stop", None, "owned")
    setup_project(monkeypatch, daemon)
    auth = tmp_path / "auth.json"
    auth.write_text('{"auths": {}}')
    monkeypatch.setenv("REGISTRY_AUTH_FILE", str(auth))
    (tmp_path / "compose.yaml").write_text(SHARED.replace(f"peer: {{image: {IMAGE}", "peer: {image: alpine"))
    request = daemon.request

    def read_only(method: str, path: str, **kwargs: Any) -> Mock:
        assert method == "GET"
        return request(method, path, **kwargs)

    monkeypatch.setattr(daemon, "request", read_only)
    with pytest.raises(PodmanUnsupportedError, match="fully qualified image"):
        DockerCompose(tmp_path, pull=True).start()
    assert daemon.events == ["miss", "miss"]
    assert not daemon.cached
    assert not daemon.leased


def test_cache_hit_skips_auth(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    daemon = StorageDaemon("stop", None, "owned")
    daemon.cached = True
    setup_project(monkeypatch, daemon)
    monkeypatch.setenv("REGISTRY_AUTH_FILE", str(tmp_path / "absent.json"))
    with DockerCompose(tmp_path, pull=True):
        assert daemon.events == ["hit", *EVENTS[3:]]


def test_second_pull_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    daemon = StorageDaemon("stop", None, "owned")
    setup_project(monkeypatch, daemon)
    second = "docker.io/library/nginx:alpine"
    (tmp_path / "compose.yaml").write_text(SHARED.replace(f"peer: {{image: {IMAGE}", f"peer: {{image: {second}"))
    request = daemon.request

    def fail_second(method: str, path: str, **kwargs: Any) -> Mock:
        if path == "/images/pull" and daemon.cached:
            assert kwargs["query"]["reference"] == second
            raise PodmanError("second pull failed")
        return request(method, path, **kwargs)

    monkeypatch.setattr(daemon, "request", fail_second)
    with pytest.raises(PodmanError, match="second pull failed"):
        DockerCompose(tmp_path, pull=True).start()
    assert daemon.events == ["miss", "miss", "pull", "resolve"]
    assert daemon.cached
    assert not daemon.leased
    assert not daemon.deleted


@pytest.mark.parametrize("fault", ["error", "id", "images", "resolution", "cache-only"])
def test_failed_pull(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    daemon = StorageDaemon("stop", None, "owned")
    daemon.corrupt = fault
    setup_project(monkeypatch, daemon)
    with pytest.raises(PodmanError) as exc:
        DockerCompose(tmp_path, pull=fault != "cache-only").start()
    assert "private" not in str(exc.value)
    assert not daemon.leased
    assert not daemon.deleted
    if fault == "cache-only":
        assert daemon.events == ["miss"]


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "changed",
        "foreign",
        "unregistered",
        "post",
        "extra",
        "bad-list",
        "SubPath",
        "Type",
        "Name",
        "Destination",
        "RW",
        "Driver",
        "Source",
    ],
)
def test_mount_refusal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    daemon = StorageDaemon("stop", None, "owned")
    daemon.cached = True
    daemon.corrupt = fault
    setup_project(monkeypatch, daemon)
    with pytest.raises(PodmanError):
        DockerCompose(tmp_path, pull=True).start()
    assert daemon.events == ["hit", "network", "volume"]
    assert daemon.ledger.closed
    assert ("web" in daemon.deleted) is (fault not in ("missing", "changed", "foreign", "unregistered"))
    assert ("volume" in daemon.deleted) is (fault not in ("missing", "changed", "foreign", "post"))
