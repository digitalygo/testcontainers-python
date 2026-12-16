"""Bounded private build model and replay: pytest tests/core/test_podman_compose_build.py [-k test_model].

Python 3.11+ product exploration: one fresh serial _Ledger, one build, up to
one container POST, one cleanup. _base_id export faults precede submit;
_Ledger._create either attaches, rejects before allocation or loses proof.
_cleanup_build needs exact absence and BuildIntent.remove needs no users.
Cuts represent owner cancellation or EOF
before dispatch, before/after visibility, after acknowledgement or attachment.
One late visibility retry represents a finite delay; never-visible represents
expiry. Faults persist through cleanup. A trusted local engine, stable project
and no concurrent identity replacement are assumed. No fairness, filesystem
or engine liveness proof. The separate live suite exercises the transport,
helper lease and SIGKILL. project startup/stop and other resources retain the
existing Compose, volume, allocation and lifecycle models.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import tarfile
from itertools import product
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from testcontainers.compose import DockerCompose, _spec
from testcontainers.core import _podman
from testcontainers.core import _podman_build as build
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError, PodmanUnsupportedError

requires_linux_parser = pytest.mark.skipif(
    sys.platform != "linux", reason="native Compose context validation requires Linux /proc/self/fdinfo"
)

BASE = "docker.io/library/nginx:alpine"
RECIPE = f"FROM {BASE}\nLABEL fixture=private\n"
UID = "a" * 64
CID = "c" * 64
RAW = b'{"config":{},"container_config":{}}'
PARENT = hashlib.sha256(RAW).hexdigest()
EXPORT_ERRORS = ("unavailable", "missing", "wrong-hash", "invalid", "opaque", "fallback")
CREATE_ERRORS = ("lost-create", "server", "other-404", "wrong-image", "extra", "duplicate", "wrong-code")
CUTS = ("before", "collision", "invisible", "late", "lost", "error", "wrong", "ack", "attached")
FAULTS = (
    "none",
    "tags",
    "marker",
    "session",
    "id",
    "base",
    "used",
    "untag",
    "wrong-id",
    "errors",
    "lost-delete",
    "visible",
)
TRACES = [
    *product(CUTS, FAULTS),
    *product(["export"], EXPORT_ERRORS),
    *product(["rejected"], ["none", "unknown", "occupied", "used", *CREATE_ERRORS]),
    *product(["attached"], ["foreign", "unknown", "changed", "ambiguous", "unverified", "missing-label"]),
]
BASE_INFO = {
    "Id": PARENT,
    "Size": 70448659,
    "RepoTags": [BASE],
    "Config": {},
    "ManifestType": "application/vnd.oci.image.manifest.v1+json",
}


def model(cut: str, fault: str) -> list[str]:
    # Observable actions: register POST, release an ID, attach, delete, report.
    if cut in ("before", "collision", "export"):
        return ["clean"]
    trace = ["submit"]
    if cut in ("wrong", "invisible") or fault in ("tags", "marker", "session", "id", "base"):
        return [*trace, "unknown"]
    if cut == "rejected":
        trace.extend(["use", "create"])
        if fault in CREATE_ERRORS:
            return [*trace, "unknown"]
        trace.append("lookup")
        if fault in ("unknown", "occupied"):
            return [*trace, "unknown"]
        trace.append("users")
    if cut in ("ack", "attached"):
        trace.append("use")
        if cut == "attached":
            trace.append("attach")
            if fault not in ("foreign", "unverified"):
                trace.append("detach")
    if fault in ("foreign", "unknown", "used", "changed", "ambiguous", "unverified", "missing-label"):
        return [*trace, "unknown"]
    return [*trace, "delete", "clean" if fault == "none" else "unknown"]


def test_model_build() -> None:
    assert len(TRACES) == 131
    for cut, fault in TRACES:
        trace = model(cut, fault)
        assert trace.count("submit") <= 1
        assert trace.count("delete") <= 1
        if "use" in trace:
            assert cut in ("ack", "attached", "rejected")
            assert trace[:2] == ["submit", "use"]
        if "delete" in trace:
            assert trace[0] == "submit"
            assert fault in ("none", "untag", "wrong-id", "errors", "lost-delete", "visible")
            if "create" in trace:
                assert fault == "none"
                assert trace[2:6] == ["create", "lookup", "users", "delete"]
            if "attach" in trace:
                assert trace.index("detach") < trace.index("delete")
        if "submit" in trace and trace[-1] == "clean":
            assert trace[-2] == "delete"
            assert fault == "none"


def reply(value: Any, status: int = 200) -> Mock:
    result = Mock(status=status, body=json.dumps(value).encode() + b"\n")
    result.json.return_value = value
    return result


def archive(*entries: tuple[str, bytes], mode: str = "w", kind: bytes = tarfile.REGTYPE) -> bytes:
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode=mode) as output:  # type: ignore[call-overload]
        for path, body in entries:
            member = tarfile.TarInfo(path)
            member.type = kind
            member.size = len(body)
            output.addfile(member, io.BytesIO(body))
    return data.getvalue()


class Engine:
    timeout = 30

    def __init__(self, cut: str, fault: str):
        self.cut, self.fault = cut, fault
        self.trace: list[str] = []
        self.ledger = life._Ledger(self, project=True)  # type: ignore[arg-type]
        self.ledger.ready()
        self.tag = ""
        self.labels: dict[str, str] = {}
        self.container: dict[str, Any] | None = None
        self.lookups: list[str] = []
        self.name = ""
        self.raw = RAW
        if cut == "export":
            self.raw = {
                "invalid": b'{"config":null}',
                "opaque": b'{"config":{"OnBuild":["opaque"]}}',
                "fallback": b'{"config":{},"container_config":{"ONBUILD":"opaque"}}',
            }.get(fault, RAW)
        self.parent = hashlib.sha256(self.raw).hexdigest()

    def verify(self) -> None:
        pass

    def submit(self, query: dict[str, str], data: bytes, headers: dict[str, str]) -> Mock:
        assert self.ledger.build
        assert self.ledger.build.tag == self.tag == query["t"]
        assert headers == {"Content-Type": "application/x-tar"}
        assert query["pullpolicy"] == "never"
        assert query["networkmode"] == "NetworkDisabled"
        assert json.loads(query["nsoptions"]) == [{"Name": "network", "Host": False, "Path": ""}]
        assert query["layers"] == "false"
        assert query["dockerfile"] == '["Dockerfile"]'
        self.labels = json.loads(query["labels"])
        assert self.labels[life._SESSION] == self.ledger.session != self.labels[build._MARKER]
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            assert archive.getnames() == ["Dockerfile"]
            stream = archive.extractfile("Dockerfile")
            assert stream
            assert stream.read() == RECIPE.replace(BASE, PARENT).encode()
        self.trace.append("submit")
        if self.cut in ("lost", "late", "invisible"):
            raise PodmanError("no reply")
        if self.cut == "error":
            return reply({"error": "private output"})
        return reply({"stream": ("d" * 64 if self.cut == "wrong" else UID) + "\n"})

    def inspect(self, key: str) -> Mock:
        self.lookups.append(key)
        if self.cut == "invisible" or (self.cut == "late" and len(self.lookups) == 1):
            raise PodmanError("not visible", 404)
        labels = {**self.labels, "fixture": "private"}
        if self.fault == "changed" and "use" in self.trace:
            labels[build._MARKER] = "other"
        if self.fault == "missing-label" and "use" in self.trace:
            del labels["fixture"]
        if self.fault == "marker":
            del labels[build._MARKER]
        if self.fault == "session":
            labels[life._SESSION] = "other"
        tags = [self.tag, "caller"] if self.fault == "tags" else [self.tag]
        uid = PARENT if self.fault == "base" or (self.fault == "id" and key == UID) else UID
        return reply({"Id": uid, "Labels": labels, "RepoTags": tags})

    def delete(self, query: dict[str, str]) -> Mock:
        assert self.lookups[-2:] == [self.tag, UID]
        assert self.container is None
        assert query == {"images": UID, "noprune": "true", "force": "false"}
        self.trace.append("delete")
        if self.fault == "lost-delete":
            raise PodmanError("unknown")
        deleted = {"untag": [], "wrong-id": [PARENT]}.get(self.fault, [UID])
        errors = ["failure"] if self.fault == "errors" else None
        return reply({"Deleted": deleted, "Untagged": [self.tag], "Errors": errors, "ExitCode": 0})

    def reject(self, name: str) -> Mock:
        self.trace.append("create")
        self.name = name
        assert self.ledger.intents[-1].name == name
        if self.fault in ("server", "lost-create"):
            raise PodmanError("no create reply", 500 if self.fault == "server" else None)
        variants: dict[str, dict[str, object]] = {
            "other-404": {"cause": "opaque"},
            "wrong-image": {"message": "no such image: opaque: image not known"},
            "extra": {"extra": "opaque"},
            "wrong-code": {"response": 404.0},
        }
        # Podman v5.4.2 pkg/api/handlers/libpod/containers_create.go:75-101 returns
        # this 404 before ExecuteCreate. See test_missing_image_create for the native POST.
        result = reply(
            {
                "cause": "image not known",
                "message": f"no such image: {UID}: image not known",
                "response": 404,
                **variants.get(self.fault, {}),
            },
            404,
        )
        if self.fault == "duplicate":
            result.body = b'{"cause":"opaque",' + result.body[1:]
        return result

    def containers(self, method: str, path: str, **kwargs: Any) -> Mock:
        if path == "/containers/json":
            assert method == "GET"
            assert kwargs["query"] == {"all": "true", "filters": json.dumps({"ancestor": [UID]})}
            if self.cut == "rejected":
                self.trace.append("users")
            return reply([{}] if self.fault == "used" else [])
        if method == "POST":
            payload = kwargs["json_body"]
            assert payload["image"] == UID
            assert kwargs["statuses"] == (201, 404)
            if self.cut == "rejected":
                return self.reject(payload["name"])
            self.trace.append("attach")
            if self.fault == "unverified":
                self.container = {"Id": CID, "Name": payload["name"], "Config": {"Labels": {}}, "Mounts": []}
                raise PodmanError("no create reply")
            self.container = {"Id": CID, "Name": payload["name"], "Config": {"Labels": payload["labels"]}, "Mounts": []}
            return reply({"Id": CID}, 201)
        if method == "DELETE":
            assert path == f"/containers/{CID}"
            self.trace.append("detach")
            self.container = None
            return reply(None, 204)
        return self.container_inspect(path.split("/")[2])

    def container_inspect(self, key: str) -> Mock:
        if self.container:
            return reply(self.container)
        if self.cut == "rejected" and self.name and self.fault not in CREATE_ERRORS:
            assert key == self.name
            self.trace.append("lookup")
            if self.fault == "occupied":
                return reply({"Id": CID})
        if self.fault == "unknown" and self.cut != "rejected":
            return reply({}, 404)
        if self.fault == "ambiguous" and key != CID and "detach" in self.trace:
            raise PodmanError("no authoritative response")
        return reply(
            {
                "cause": "no such container",
                "message": f'no container with name or ID "{key}" found: no such container',
                "response": 404.0 if self.fault == "unknown" else 404,
            },
            404,
        )

    def request(self, method: str, path: str, **kwargs: Any) -> Mock:
        if path.startswith("/containers/"):
            return self.containers(method, path, **kwargs)
        if method == "POST":
            assert path == "/build"
            return self.submit(**kwargs)
        if method == "DELETE":
            assert path == "/images/remove"
            return self.delete(kwargs["query"])
        if path in (f"/images/{BASE}/json", f"/images/{self.parent}/json"):
            return reply({**BASE_INFO, "Id": self.parent})
        if path == f"/images/{self.parent}/get":
            assert method == "GET"
            assert kwargs == {"query": {"format": "oci-archive"}}
            if self.fault == "unavailable":
                raise PodmanError("no export")
            path = "index.json" if self.fault == "missing" else f"blobs/sha256/{self.parent}"
            return Mock(body=archive((path, b"other" if self.fault == "wrong-hash" else self.raw)))
        key, action = path.removeprefix("/images/").rsplit("/", 1)
        if action == "json":
            return self.inspect(key)
        assert action == "exists"
        if not self.trace:
            self.tag = key
        if self.cut == "collision" or (self.fault == "visible" and key == UID):
            return reply(None, 204)
        message = f"failed to find image {key}"
        return reply({"message": message, "cause": message, "response": 404}, 404)


@pytest.mark.parametrize("cut, fault", TRACES)
def test_replay_build(monkeypatch: pytest.MonkeyPatch, cut: str, fault: str) -> None:
    clock = Mock()
    clock.monotonic.side_effect = range(500)
    monkeypatch.setattr(build, "time", clock)
    if cut == "rejected":
        clock.time_ns.return_value = 1_800_000_000_000_000_000
        monkeypatch.setattr(life, "time", clock)
    engine = Engine(cut, fault)
    ledger = engine.ledger
    if cut != "before":
        if "use" not in model(cut, fault):
            with pytest.raises(PodmanError) as error:
                ledger.create("build", None, {"recipe": RECIPE})
            assert "private output" not in str(error.value)
        else:
            result = ledger.create("build", None, {"recipe": RECIPE})
            assert result == {"Id": UID}
            assert engine.lookups == [engine.tag, UID]
            engine.trace.append("use")
            if cut == "rejected":
                with pytest.raises(PodmanError) as failure:
                    ledger.create("container", life._new_name(), {"image": UID})
                assert "opaque" not in str(failure.value)
                assert ledger.intents[-1].name == engine.name
            if cut == "attached":
                if fault == "unverified":
                    with pytest.raises(PodmanError, match="no create reply"):
                        ledger.create("container", life._new_name(), {"image": UID})
                else:
                    ledger.create("container", life._new_name(), {"image": UID})
                if fault == "foreign":
                    assert engine.container
                    engine.container["Config"]["Labels"] = {}
        if ledger.build:
            with pytest.raises(PodmanError):
                ledger.create("build", None, {"recipe": RECIPE})
    engine.trace.append("clean" if ledger.cleanup(project=True) else "unknown")
    assert engine.trace == model(cut, fault)


@requires_linux_parser
@pytest.mark.parametrize(
    "value",
    [
        ".",
        "../site",
        "https://example.org",
        "/site",
        "{context: site, args: {}}",
        "site, image: nginx",
        "site, privileged: true",
        "{context: site, dockerfile: Dockerfile}",
    ],
)
def test_reject_context(tmp_path: Path, value: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    monkeypatch.setattr(_podman, "PodmanTransport", Mock(side_effect=AssertionError))
    (tmp_path / "compose.yaml").write_text(f"services: {{web: {{build: {value}}}}}")
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path).start()


@requires_linux_parser
@pytest.mark.parametrize(
    "fault",
    ["ok", "link", "hardlink", "directory", "fifo", "extra", "mount", "file-mount", "large", "other", "multiple"],
)
def test_recipe(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    monkeypatch.setattr(_podman, "PodmanTransport", Mock(side_effect=AssertionError))
    context = tmp_path / "site"
    context.mkdir()
    (tmp_path / "compose.yaml").write_text("services: {web: {build: site}}")
    recipe = context / "Dockerfile"
    recipe.write_text(RECIPE)
    if fault == "link":
        recipe.rename(tmp_path / "file")
        recipe.symlink_to(tmp_path / "file")
    elif fault == "hardlink":
        (tmp_path / "file").hardlink_to(recipe)
    elif fault == "directory":
        context.rename(tmp_path / "real")
        context.symlink_to(tmp_path / "real")
    elif fault == "fifo":
        recipe.unlink()
        os.mkfifo(recipe)
    elif fault == "extra":
        (context / ".env").touch()
    elif fault in ("mount", "file-mount"):
        monkeypatch.setattr(_spec, "_mount_id", Mock(side_effect=[1, 2] if fault == "mount" else [1, 1, 2]))
    elif fault == "large":
        recipe.write_bytes(b" " * 4097)
    elif fault == "multiple":
        (tmp_path / "compose.yaml").write_text("services: {web: {build: site}, peer: {build: site}}")
    elif fault == "other":
        recipe.write_text(RECIPE + "WORKDIR /app\n")
    else:
        assert _spec.parse(DockerCompose(tmp_path)).services[0].recipe == RECIPE
        with pytest.raises(PodmanUnsupportedError, match="cached images"):
            DockerCompose(tmp_path, pull=True).start()
        return
    with pytest.raises(PodmanUnsupportedError):
        DockerCompose(tmp_path).start()


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"{}\n",
        b"[]\n",
        b"not JSON\n",
        b'{"stream":"private output","stream":""}\n',
        b'{"stream":"private output"}\n',
        (json.dumps({"stream": UID}) + "\n").encode() * 2,
    ],
)
def test_stream(body: bytes) -> None:
    with pytest.raises(PodmanError) as error:
        build._output(body)
    assert "private output" not in str(error.value)


@pytest.mark.parametrize(
    "invalid",
    [
        {"Config": {"OnBuild": ["opaque"]}},
        {"Size": None},
        {"Size": True},
        {"Size": 0},
        {"Size": 96 * 1024 * 1024 + 1},
        {"Config": None},
        {"RepoTags": []},
        {"Id": "not-an-id"},
        {"Id": UID},
        {"ManifestType": "other"},
    ],
)
def test_invalid_cached_base(invalid: dict[str, Any]) -> None:
    api = Mock()
    api.request.side_effect = [reply(BASE_INFO), reply({**BASE_INFO, **invalid})]
    ledger = life._Ledger(api, project=True)
    ledger.ready()
    with pytest.raises(PodmanError, match="verify private build base"):
        ledger.create("build", None, {"recipe": RECIPE})
    assert ledger.build is None
    assert ledger.cleanup(project=True)
    assert [call.args for call in api.request.call_args_list] == [
        ("GET", f"/images/{BASE}/json"),
        ("GET", f"/images/{PARENT}/json"),
    ]


@pytest.mark.parametrize(
    "raw",
    [
        b"[]",
        b"{}",
        b'{"config":[],"container_config":{}}',
        b'{"config":{},"container_config":null}',
        b'{"config":{},"Config":{}}',
        b'{"config":{},"config":{}}',
        b'{"config":{},"container_config":{},"CONTAINER_CONFIG":{}}',
        b'{"config":{"Labels":{},"labels":{}}}',
        b'{"config":{},"ContainerConfig":{"onBuild":null}}',
        b'{"config":{"oNbUiLd":[]}}',
        b'{"config":{"opaque":NaN}}',
        b'{"config":{},"container_config":{},"ContainerConfig":{}}',
        b'{"config":{"Labels":{"a":"opaque","a":"other"}}}',
        b'{"config":{}}' + b" " * (256 * 1024),
    ],
)
def test_invalid_raw_config(raw: bytes) -> None:
    engine = Engine("ack", "none")
    engine.raw = raw
    engine.parent = hashlib.sha256(raw).hexdigest()
    with pytest.raises(PodmanError) as failure:
        engine.ledger.create("build", None, {"recipe": RECIPE})
    assert "opaque" not in str(failure.value)
    assert engine.ledger.build is None
    assert not engine.trace


def test_invalid_archive() -> None:
    entry = (f"blobs/sha256/{PARENT}", RAW)
    valid = archive(entry)
    for body in (
        archive(entry, entry),
        archive(("./" + entry[0], RAW)),
        archive(entry, kind=tarfile.SYMTYPE),
        archive(entry, mode="w:gz"),
        valid[:1024],
        valid + valid,
        valid[:-1],
        archive(entry, *((f"blobs/sha256/{i:064x}", b"") for i in range(128))),
    ):
        with pytest.raises(PodmanError):
            build._config_blob(body, PARENT)


@requires_linux_parser
@pytest.mark.parametrize("cached", [False, True])
def test_no_pull_or_start_on_unverified_image(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cached: bool) -> None:
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    (tmp_path / "site").mkdir()
    (tmp_path / "site" / "Dockerfile").write_text(RECIPE)
    (tmp_path / "compose.yaml").write_text("services: {web: {build: {context: site}}}")
    client = Mock()
    client._image_exists.return_value = cached
    client.inspect.return_value = {"Image": PARENT}
    session = Mock()
    session.create.side_effect = [
        {"Id": UID},
        {"name": "private", "id": "e" * 64, "driver": "bridge", "dns_enabled": True},
        {"Id": CID},
    ]
    lease = Mock(return_value=session)
    monkeypatch.setattr(life, "project_session", lease)
    monkeypatch.setattr(_podman, "PodmanClient", Mock(return_value=client))
    monkeypatch.setattr(_podman, "_auth", Mock(side_effect=AssertionError))
    start = Mock(side_effect=AssertionError)
    monkeypatch.setattr(_podman.PodmanContainer, "start", start)
    with pytest.raises(PodmanError, match="Unexpected Compose build image" if cached else "locally cached images"):
        DockerCompose(tmp_path).start()
    client._pull_image.assert_not_called()
    start.assert_not_called()
    if cached:
        assert session.create.call_args.args[2]["image"] == UID
        session.close.assert_called_once_with()
    else:
        lease.assert_not_called()


@pytest.mark.parametrize(
    "text", ["FROM nginx:alpine", "FROM docker.io/library/nginx", "FROM example.org/team/base:v1", "FROM scratch"]
)
def test_only_tagged_library_bases(text: str) -> None:
    with pytest.raises(PodmanUnsupportedError):
        build.validate_recipe(text + "\nLABEL fixture=private\n")


def test_build_not_available_to_standalone() -> None:
    api = Mock()
    ledger = life._Ledger(api)
    ledger.ready()
    with pytest.raises(PodmanError):
        ledger.create("build", None, {"recipe": RECIPE})
    api.request.assert_not_called()
