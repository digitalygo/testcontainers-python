"""Bounded project model and replay: uv run --no-sync pytest tests/core/test_podman_compose.py.

Checker: project Python >=3.11 itertools.product. An inactive public DockerCompose
starts one project with an existing external bridge plus one private bridge and two
services. Six ordered completion points (three creates, two starts, one wait) admit
failure or cancellation after each effect, or success followed by stop. Journal
membership linearizes at create; owner cancellation during IPC is covered separately
by the live and lifecycle suites. At teardown the latest identity is owned, absent,
replaced or encounters one transient failure. The first sweep must visit in reverse
creation order; a retry may only revisit the failed target. Two further stop calls
must not delete again, borrow ownership or affect the sibling.

The model maps events to Project.start and DockerCompose.stop, journal to
_Ledger.create, sweep/retry to _Ledger.cleanup(project=True), effects to Libpod
POST and DELETE. Replay uses production code with synchronous helper delivery and
a controlled transport. Assumptions as in test_podman_lifecycle: trustworthy daemon,
no label forgery or final inspect/delete swap, serial use of a Compose instance,
visible verified IDs. No liveness claim on persistent outage or helper death.
"""

from __future__ import annotations

import sys
from itertools import product
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from testcontainers.compose import DockerCompose
from testcontainers.core import _podman
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError, PodmanUnsupportedError
from testcontainers.core.exceptions import ContainerIsNotRunning

SPEC = """services:
  web: {image: nginx:alpine, ports: [80], networks: [default, shared]}
  peer: {image: alpine, command: [sleep, '60']}
networks:
  shared: {external: true, name: existing}
"""


@pytest.fixture(autouse=True)
def native(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    monkeypatch.setattr(_podman, "PodmanTransport", Mock(side_effect=AssertionError("unexpected native request")))


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "[]",
        r'services: {web: {image: "\UFFFFFFFF',
        "services: {}",
        "services: {true: {image: test}}",
        "services: &x [*x]",
        "services: !!python/object/apply:os.system ['false']",
        SPEC + "---\n{}",
        SPEC + "services: {}",
        SPEC + "volumes: {}",
        SPEC + "secrets: {}",
        SPEC + "unknown: true",
        SPEC.replace("nginx:alpine", "${IMAGE}"),
        SPEC.replace("nginx:alpine", "../local"),
        SPEC.replace("nginx:alpine", "test, image: x"),
        SPEC.replace("nginx:alpine", "true"),
        SPEC.replace("nginx:alpine", "&x nginx"),
        SPEC.replace("nginx:alpine", "!!str nginx"),
        SPEC.replace("image: alpine", "<<: {image: alpine}"),
        SPEC.replace("image: alpine", "build: ."),
        SPEC.replace("image: alpine", "image: alpine, volumes: ['/tmp:/data']"),
        SPEC.replace("image: alpine", "image: alpine, privileged: true"),
        SPEC.replace("image: alpine", "image: alpine, environment: [TOKEN]"),
        SPEC.replace("sleep, '60'", "sleep, 60"),
        SPEC.replace("sleep, '60'", "'$TOKEN'"),
        SPEC.replace("[sleep, '60']", "sleep 60"),
        SPEC.replace("external: true", "external: 1"),
        SPEC.replace("external: true", "external: 'true'"),
        SPEC.replace("existing", "../escape"),
        SPEC.replace("existing", "existing, driver: host"),
        SPEC.replace("default, shared", "other"),
        SPEC.replace("peer:", "web:"),
        *(
            SPEC.replace("[80]", value)
            for value in (
                "true",
                "[true]",
                "[0]",
                "[65536]",
                "['80/udp']",
                "['8080:80']",
                "[80, '80']",
                "[{}]",
                "[null]",
            )
        ),
    ],
)
def test_invalid(tmp_path: Path, bad: str) -> None:
    (tmp_path / "compose.yaml").write_text(bad)
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path).start()


def test_non_linux_before_file_access(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(
        "testcontainers.compose._spec._read", Mock(side_effect=AssertionError("unexpected file access"))
    )
    with pytest.raises(PodmanUnsupportedError, match="Linux"):
        DockerCompose(tmp_path).start()


@pytest.mark.parametrize("suffix", ["", "/", "/.", "//.//./"])
def test_symlink_context(tmp_path: Path, suffix: str) -> None:
    (tmp_path / "compose.yaml").write_text(SPEC)
    link = tmp_path / "link"
    link.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(PodmanUnsupportedError, match="invalid local YAML file"):
        DockerCompose(f"{link}{suffix}").start()


def test_implicit_noncanonical_override(tmp_path: Path) -> None:
    (tmp_path / "compose.yaml").write_text(SPEC)
    (tmp_path / "local.override.yaml").write_text(SPEC)
    with pytest.raises(PodmanUnsupportedError, match="no implicit overrides"):
        DockerCompose(tmp_path).start()


def test_local_files(tmp_path: Path) -> None:
    root = tmp_path / "work"
    root.mkdir()
    outside = tmp_path / "other.yaml"
    outside.write_text(SPEC)
    (root / "evil.yaml").symlink_to(outside)
    (root / "compose.yaml").write_text(SPEC)
    (root / "compose.override.yml").write_text(SPEC)
    for name in (None, "evil.yaml", str(outside), "../other.yaml", ["compose.yaml", "evil.yaml"], "missing.yml"):
        with pytest.raises(PodmanUnsupportedError):
            DockerCompose(root, compose_file_name=name).start()


@pytest.mark.parametrize(
    "option",
    [
        "build",
        "quiet_pull",
        "quiet_build",
        "keep_volumes",
        "profiles",
        "services",
        "docker_command_path",
        "env_file",
        "wait",
    ],
)
def test_options(tmp_path: Path, option: str) -> None:
    (tmp_path / "compose.yml").write_text(SPEC)
    compose = DockerCompose(tmp_path)
    setattr(compose, option, option != "wait")
    with pytest.raises(PodmanUnsupportedError):
        compose.start()


@pytest.mark.parametrize("value", [None, 0, 1, "true"])
def test_pull_requires_boolean(tmp_path: Path, value: Any) -> None:
    (tmp_path / "compose.yml").write_text(SPEC)
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path, pull=value).start()


def test_unsupported(tmp_path: Path) -> None:
    (tmp_path / "compose.yml").write_text(SPEC)
    compose = DockerCompose(tmp_path).waiting_for({"missing": Mock()})
    for op in (
        compose.start,
        compose.get_config,
        compose.get_logs,
        lambda: compose.exec_in_container(["ls"]),
        lambda: compose.stop(False),
    ):
        with pytest.raises(PodmanUnsupportedError):
            op()


EVENTS = ("network", "web", "start web", "peer", "start peer", "wait")
CUTS = [*product(EVENTS, (PodmanError, KeyboardInterrupt)), ("stop", None)]
FAULTS = ("owned", "absent", "replaced", "retry")


def test_mocked_cli_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TESTCONTAINERS_PROVIDER")
    run = Mock()
    monkeypatch.setattr("testcontainers.compose.compose.subprocess_run", run)
    with DockerCompose(tmp_path, "a.yaml", docker_command_path="docker", services=["web"], build=True):
        pass
    base = ["docker", "compose", "-f", "a.yaml"]
    assert [call.args[0] for call in run.call_args_list] == [
        [*base, "up", "--build", "--wait", "web"],
        [*base, "down", "--volumes", "web"],
    ]


def model(cut: str, fault: str) -> tuple[list[str], list[str]]:
    events, pending = [], []
    for event in EVENTS:
        events.append(event)
        if event in ("network", "web", "peer"):
            pending.append(event)
        if event == cut:
            break
    latest = pending[-1]
    deleted = []
    for kind in ("containers", "networks"):
        retry = []
        for item in reversed(pending):
            if (item == "network") != (kind == "networks"):
                continue
            if item == latest and fault in ("absent", "replaced"):
                continue
            if item == latest and fault == "retry":
                retry.append(item)
            else:
                deleted.append(item)
        deleted.extend(retry)
    return events, deleted


def test_model() -> None:
    traces = 0
    for (cut, _), fault in product(CUTS, FAULTS):
        events, deleted = model(cut, fault)
        expected = [n for n in ("peer", "web", "network") if n in events]
        if fault in ("absent", "replaced"):
            expected.pop(0)
        if fault == "retry" and len(expected) == 3:
            expected[:2] = reversed(expected[:2])
        assert deleted == expected
        assert not {"existing", "sibling"}.intersection(deleted)
        traces += 1
    assert traces == 52


class Daemon:
    def __init__(self, cut: str, error: type[BaseException] | None, fault: str):
        self.cut, self.error, self.fault = cut, error, fault
        self.events: list[str] = []
        self.deleted: list[str] = []
        self.objects: dict[str, Any] = {}
        self.names: dict[str, str] = {}
        self.external = {"name": "existing", "id": "e" * 64, "driver": "bridge"}
        self.objects["existing"] = self.objects["e" * 64] = self.external
        self.objects["sibling"] = {"Id": "f" * 64}
        self.ledger = life._Ledger(self, project=True)  # type: ignore[arg-type]
        self.ledger.ready()

    def verify(self) -> None:
        pass

    def event(self, event: str) -> None:
        self.events.append(event)
        if self.cut == event and self.error:
            raise self.error(event)

    def close(self) -> None:
        latest = self.ledger.intents[-1]
        if self.fault == "absent":
            del self.objects[latest.identity], self.objects[latest.name]
        elif self.fault == "replaced":
            obj = self.objects[latest.identity]
            obj["id" if latest.kind == "network" else "Id"] = "f" * 64
        assert self.ledger.cleanup(project=True)

    def create(self, *args: Any) -> Any:
        result = self.ledger.create(*args)
        self.event(self.names[result["Id"] if "Id" in result else result["id"]])
        return result

    def _create(self, kind: str, body: dict[str, Any]) -> Any:
        uid = str(len(self.names) + 1) * 64
        if kind == "networks":
            item = "network"
            obj = dict(body, id=uid)
        else:
            item = "web" if len(self.names) == 1 else "peer"
            networks = {self.objects[key]["name"]: {"NetworkID": self.objects[key]["id"]} for key in body["networks"]}
            expected = {self.objects["1" * 64]["name"]: {"aliases": [item]}}
            if item == "web":
                expected[self.external["id"]] = {}
            assert body["networks"] == expected
            assert body["image_volume_mode"] == "ignore"
            ports = {"80/tcp": [{"HostIp": "127.0.0.1", "HostPort": "31337"}]}
            obj = {
                "Id": uid,
                "Name": body["name"],
                "Config": {"Labels": body["labels"]},
                "Mounts": None,
                "NetworkSettings": {"Networks": networks, "Ports": ports},
                "State": {"Status": "running"},
            }
        self.names[uid] = item
        self.objects[body["name"]] = self.objects[uid] = obj
        return obj

    def request(self, method: str, path: str, **kwargs: Any) -> Mock:
        kind, key, *tail = path.strip("/").split("/")
        response = Mock(status=200)
        if method == "GET" and kind == "images":
            response.status = 204
        elif method == "GET":
            response.status = 200 if key in self.objects else 404
            response.json.return_value = self.objects.get(key)
        elif method == "POST" and key == "create":
            response.json.return_value = self._create(kind, kwargs["json_body"])
        elif method == "POST" and tail == ["start"]:
            self.event("start " + self.names[key])
        else:
            assert method == "DELETE"
            if self.fault == "retry":
                self.fault = "owned"
                raise PodmanError("temporary error")
            obj = self.objects[key]
            if kind == "networks":
                assert not kwargs.get("query")
                uid = obj["id"]
            else:
                assert key == obj["Id"]
                uid = key
            self.deleted.append(self.names[uid])
            del self.objects[uid], self.objects[obj.get("name", obj.get("Name"))]
            response.status = 204
        return response


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {"name": "existing", "driver": "bridge", "id": "f" * 64},
        {"name": "existing", "driver": "host", "id": "e" * 64},
    ],
)
def test_refuse_unverified_external(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad: Any) -> None:
    daemon = Daemon("stop", None, "owned")
    daemon.objects["e" * 64] = bad
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", Mock(side_effect=AssertionError("unexpected lease")))
    (tmp_path / "compose.yml").write_text(SPEC)
    with pytest.raises(PodmanError, match="network"):
        DockerCompose(tmp_path).start()
    with pytest.raises(PodmanError, match="network"):
        DockerCompose(tmp_path, pull=True).start()
    assert not daemon.events


def test_reject_implicit_mount(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    daemon = Daemon("stop", None, "owned")
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", lambda transport: daemon)
    (tmp_path / "compose.yml").write_text(SPEC)
    create = daemon._create

    def implicit(kind: str, body: dict[str, Any]) -> Any:
        obj = create(kind, body)
        if kind == "containers":
            obj["Mounts"] = [{"Type": "volume", "Name": "unexpected"}]
        return obj

    monkeypatch.setattr(daemon, "_create", implicit)
    with pytest.raises(PodmanError, match="mount list"):
        DockerCompose(tmp_path).start()
    assert daemon.events == ["network"]
    assert daemon.deleted == ["web", "network"]


@pytest.mark.parametrize("fault", ["dns", "changed", "attachment", "exited", "wildcard", "port"])
def test_rollback_bad_inspect(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    daemon = Daemon("stop", None, "owned")
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", lambda transport: daemon)
    (tmp_path / "compose.yml").write_text(SPEC)

    def corrupt(event: str) -> None:
        if event == "network":
            if fault == "dns":
                daemon.objects["1" * 64]["dns_enabled"] = False
            if fault == "changed":
                replacement = dict(daemon.external, id="a" * 64)
                daemon.objects["existing"] = daemon.objects["a" * 64] = replacement
        if event == "start web":
            obj = daemon.objects["2" * 64]
            settings = obj["NetworkSettings"]
            if fault == "attachment":
                settings["Networks"]["existing"]["NetworkID"] = "f" * 64
            if fault == "exited":
                obj["State"]["Status"] = "exited"
            if fault == "wildcard":
                settings["Ports"]["80/tcp"][0]["HostIp"] = "0.0.0.0"
            if fault == "port":
                settings["Ports"]["80/tcp"][0]["HostPort"] = "0"

    monkeypatch.setattr(daemon, "event", corrupt)
    with pytest.raises(ContainerIsNotRunning if fault == "exited" else PodmanError):
        DockerCompose(tmp_path).start()
    assert daemon.deleted == list(reversed(daemon.names.values()))
    assert daemon.ledger.closed


def test_unacknowledged_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    daemon = Daemon("wait", None, "owned")
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", lambda transport: daemon)
    (tmp_path / "compose.yml").write_text(SPEC)
    wait = Mock()
    wait.wait_until_ready.side_effect = KeyboardInterrupt
    project = DockerCompose(tmp_path).waiting_for({"web": wait})
    close = Mock(side_effect=PodmanError("incomplete"))
    monkeypatch.setattr(daemon, "close", close)
    with pytest.raises(KeyboardInterrupt) as cause:
        project.start()
    assert "incomplete" in cause.value.__notes__[0]
    with pytest.raises(PodmanError, match="incomplete"):
        project.stop()
    assert close.call_count == 2


@pytest.mark.parametrize("cut,error", CUTS)
@pytest.mark.parametrize("fault", FAULTS)
def test_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cut: str, error: type[BaseException] | None, fault: str
) -> None:
    daemon = Daemon(cut, error, fault)
    monkeypatch.setattr(_podman, "PodmanTransport", lambda **kw: daemon)
    monkeypatch.setattr(life, "project_session", lambda transport: daemon)
    (tmp_path / "compose.yml").write_text(SPEC)
    wait = Mock()
    wait.wait_until_ready.side_effect = lambda container: daemon.event("wait")
    project = DockerCompose(tmp_path).waiting_for({"web": wait})
    if error:
        with pytest.raises(error):
            project.start()
    else:
        with project:
            assert project.get_service_host_and_port("web") == ("127.0.0.1", 31337)
            web = project.get_container("web")
            web.reload()
            assert web.status == "running"
            with pytest.raises(PodmanUnsupportedError):
                web.get_container_info()
            with pytest.raises(RuntimeError, match="already active"):
                project.start()
    assert daemon.ledger.closed
    project.stop()
    project.stop()
    assert project.get_containers() == []
    assert (daemon.events, daemon.deleted) == model(cut, fault)
    assert daemon.objects["existing"] is daemon.external
    assert daemon.objects["sibling"] == {"Id": "f" * 64}
