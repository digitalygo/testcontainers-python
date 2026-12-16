"""One host helper per process and Libpod socket or isolated Compose project, with a private EOF lease.

Only the helper posts managed creates. Its serial loop cannot observe EOF
between sending a create and journaling its outcome. Even a lost response
leaves a name and a fresh token for bounded reconciliation. No recovery from
helper death or daemon work delayed beyond the bounded reconciliation window.
Cooperating helpers serialize volume mutations under one effective UID in a
shared private runtime directory. Trust the socket owner not to race out-of-band mutations:
Libpod has no compare-and-delete for named volumes or networks.
"""

from __future__ import annotations

import json
import os
import queue
import re
import secrets
import select
import socket
import stat
import subprocess
import sys
import threading
import time
import weakref
from collections.abc import Iterator
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeout
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, TypeGuard

from testcontainers.core._podman_build import BuildIntent, rejected_create
from testcontainers.core._podman_transport import PodmanError, PodmanTransport

_Kind = Literal["container", "network", "volume", "build"]
_ORDER = ("container", "network", "volume")
_SESSION = "org.testcontainers.podman.session"
_TOKEN = "org.testcontainers.podman.resource"
_MAX_FRAME = 64 * 1024 * 1024


class _Collision(PodmanError):
    """A different allocation demonstrably occupies the candidate name."""


def _new_name() -> str:
    millis = time.time_ns() // 1_000_000
    if not 0 <= millis < 1 << 48:
        raise PodmanError("Clock outside ULID timestamp range")
    value = (millis << 80) | secrets.randbits(80)
    alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    return "tc-" + "".join(alphabet[(value >> shift) & 31] for shift in range(125, -1, -5))


def _runtime_directory(stack: ExitStack, path: Path, uid: int) -> int:
    if path.anchor != "/" or ".." in path.parts or path == Path("/"):
        raise PodmanError("Invalid Podman runtime directory")
    parent = None
    for part in path.parts:
        fd = os.open(part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent)
        stack.callback(os.close, fd)
        info = os.fstat(fd)
        if info.st_uid not in (0, uid) or info.st_mode & 0o022:
            raise PodmanError("Unsafe Podman runtime directory path")
        parent = fd
    if info.st_uid != uid or stat.S_IMODE(info.st_mode) != 0o700:
        raise PodmanError("Podman runtime directory must be private")
    return fd


@contextmanager
def _volume_lock(deadline: float) -> Iterator[None]:
    import fcntl

    # Socket aliases can reach the same daemon. Never unlink the inode:
    # another helper may already be waiting on its own open descriptor.
    uid = os.geteuid()
    with ExitStack() as stack:
        try:
            try:
                directory = _runtime_directory(stack, Path(f"/run/user/{uid}"), uid)
            except FileNotFoundError:
                directory = _runtime_directory(stack, Path(os.getenv("XDG_RUNTIME_DIR", "")), uid)
            fd = os.open(
                "testcontainers.libpod.volumes.lock",
                os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK | os.O_NOCTTY,
                0o600,
                dir_fd=directory,
            )
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            if info.st_mode != stat.S_IFREG | 0o600 or info.st_uid != uid or info.st_nlink != 1 or info.st_size:
                raise PodmanError("Unsafe Podman volume lock file")
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(min(remaining, 0.025))
            else:
                raise PodmanError("Timed out waiting for Podman volume coordination")
        except OSError as exc:
            raise PodmanError("Cannot coordinate Podman volume operations") from exc
        yield


_VOLUME_REQUIRED = ("CreatedAt", "Driver", "Mountpoint")
_VOLUME_OPTIONAL = ("Id", "ID")


def _provisional_volume_facts(data: dict[str, Any]) -> dict[str, Any]:
    return {k: data[k] for k in (*_VOLUME_REQUIRED, *_VOLUME_OPTIONAL) if isinstance(data.get(k), str) and data[k]}


def _valid_labels(labels: Any) -> bool:
    return labels is None or (
        isinstance(labels, dict) and all(isinstance(k, str) and isinstance(v, str) for k, v in labels.items())
    )


def _volume_identity(data: dict[str, Any], name: str, *, external: bool = False) -> dict[str, Any]:
    if not _valid_name(name) or data.get("Name") != name:
        raise PodmanError("Cannot verify Podman volume identity")
    # Caller volumes may omit driver, mountpoint and labels. An unmounted
    # external volume can report an empty mountpoint, never an empty ID.
    required = ("CreatedAt",) if external else _VOLUME_REQUIRED
    facts: dict[str, Any] = {}
    for key in (*_VOLUME_REQUIRED, *_VOLUME_OPTIONAL):
        if key in required or key in data:
            value = data.get(key)
            if not isinstance(value, str) or (not value and not (external and key == "Mountpoint")):
                raise PodmanError("Incomplete Libpod volume identity")
            facts[key] = value
    labels = data.get("Labels", None if external else ...)
    if not _valid_labels(labels):
        raise PodmanError("Invalid Libpod inspect labels")
    facts["Labels"] = labels.copy() if labels is not None else None
    return facts


@dataclass
class _Mount:
    source: str
    dest: str
    external: bool
    fingerprint: dict[str, Any]
    writable: bool | None = None


@dataclass
class _Intent:
    kind: str
    name: str
    session: str
    token: str = field(default_factory=lambda: secrets.token_hex(24))
    identity: str = ""
    fingerprint: dict[str, Any] = field(default_factory=dict)
    label_facts: dict[str, str] = field(default_factory=dict)
    verified: bool = False
    create_name_conflict: bool = False
    rejected: bool = False

    @property
    def path(self) -> str:
        return f"/{self.kind}s/{self.identity or self.name}"

    def inspect(self, api: PodmanTransport, timeout: float | None = None) -> dict[str, Any] | None:
        response = api.request("GET", self.path + "/json", statuses=(200, 404), timeout=timeout)
        if response.status == 404:
            return None
        data = response.json()
        if not isinstance(data, dict):
            raise PodmanError("Invalid Libpod inspect response")
        return data

    def _validate_inspect(self, name: Any, identity: Any, labels: Any, data: dict[str, Any]) -> dict[str, Any]:
        # Missing or malformed evidence is not proof of a replacement.
        if not _valid_name(name) or (self.kind != "volume" and not _valid_id(identity)):
            raise PodmanError("Invalid Libpod inspect identity")
        if self.kind == "volume":
            # Validate before classifying a different name or labels as a replacement.
            facts = _volume_identity(data, name)
            if not self.fingerprint.keys() <= facts.keys():
                raise PodmanError("Incomplete Libpod volume inspect")
            return facts
        if not _valid_labels(labels):
            raise PodmanError("Invalid Libpod inspect labels")
        return {}

    def _matches_create(self, data: dict[str, Any], name: object, identity: Any, labels: dict[str, Any]) -> bool:
        # Both reserved labels bind valid create facts even without a usable
        # name. A contradictory name permanently rules out either target.
        if self.verified or self.create_name_conflict:
            return False
        # A qualified POST can supply individual facts, never a complete label set.
        self.label_facts = {k: v for k, v in labels.items() if isinstance(v, str)}
        self.create_name_conflict = _valid_name(name) and name != self.name
        if self.kind == "volume":
            if self.create_name_conflict:
                return False
            self.fingerprint = _provisional_volume_facts(data)
            if any(k in data and k not in self.fingerprint for k in _VOLUME_OPTIONAL):
                raise PodmanError("Invalid Libpod volume create identity")
            if name != self.name:
                return False
        elif not _valid_id(identity):
            return False
        if self.identity and identity != self.identity:
            return False
        self.identity = identity
        return name == self.name

    def _matches_volume(self, fingerprint: dict[str, Any]) -> bool:
        # A truncated 201 can constrain the first inspect, not define its full shape.
        expected = self.fingerprint if self.verified else fingerprint | self.fingerprint
        if fingerprint != expected:
            return False
        self.fingerprint = fingerprint
        return True

    def matches(self, data: Any, *, provisional: bool = False) -> bool:
        if not isinstance(data, dict):
            raise PodmanError("Invalid Libpod inspect response")
        if self.kind == "container":
            config = data.get("Config")
            labels = config.get("Labels", ...) if isinstance(config, dict) else ...
            name, identity = data.get("Name"), data.get("Id")
        elif self.kind == "network":
            labels, name, identity = data.get("labels", ...), data.get("name"), data.get("id")
        else:
            labels, name, identity = data.get("Labels", ...), data.get("Name"), data.get("Name")
        fingerprint = {} if provisional else self._validate_inspect(name, identity, labels, data)
        if not isinstance(labels, dict) or labels.get(_SESSION) != self.session or labels.get(_TOKEN) != self.token:
            return False
        if provisional:
            return self._matches_create(data, name, identity, labels)
        return self._matches_inspect(fingerprint, name, identity, labels)

    def _matches_inspect(
        self, fingerprint: dict[str, Any], name: object, identity: Any, labels: dict[str, str]
    ) -> bool:
        if self.create_name_conflict or name != self.name or not isinstance(identity, str):
            return False
        if self.identity and identity != self.identity:
            return False
        if not self.label_facts.items() <= labels.items():
            return False
        if self.kind == "network" and self.verified and self.label_facts != labels:
            return False
        if self.kind == "volume" and not self._matches_volume(fingerprint):
            return False
        # A name lookup binds the ID but cannot establish visibility by ID.
        self.verified = self.kind == "volume" or bool(self.identity)
        if self.kind == "network" and self.verified:
            self.label_facts = labels.copy()
        self.identity = identity
        return True

    def reconcile(self, api: PodmanTransport, deadline: float, *, deleting: bool = False) -> None:
        # A lost response need not mean the daemon stopped. Keep coordination
        # through a bounded visibility check, and retain the intent for retries.
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                current = self.inspect(api, remaining)
                if deleting and current is None:
                    return
                if not deleting and current is not None:
                    self.matches(current)
                    return
            except PodmanError:
                pass
            time.sleep(0.05)

    def remove(self, api: PodmanTransport, deadline: float) -> bool:
        def remaining() -> float:
            return max(0.001, min(3.0, deadline - time.monotonic()))

        lookup = self.path
        data = self.inspect(api, remaining())
        if data is None:
            # Even a successful POST may precede the first visible inspect.
            return self.verified
        if not self.matches(data):
            return True
        # A lost POST was looked up by name. Verify the actual delete target
        # by full ID too, since Libpod accepts names and ID prefixes alike.
        if self.path != lookup:
            exact = self.inspect(api, remaining())
            if exact is None or not self.matches(exact):
                # Retry a miss; only a definite mismatch retires the intent.
                return exact is not None
        target = self.path
        if self.kind == "network":
            # Podman 5.4.2 ABI NetworkRm compares the argument to network
            # *names* for its in-use guard. Verify both lookups before DELETE.
            target = f"/networks/{self.name}"
            named = api.request("GET", target + "/json", timeout=remaining()).json()
            if not self.matches(named):
                return True
        try:
            result = api.request(
                "DELETE",
                target,
                query={"force": "true", "timeout": 1} if self.kind == "container" else None,
                statuses=(200, 204, 404),
                timeout=remaining(),
            )
        except PodmanError as exc:
            if self.kind == "volume" and exc.status is None:
                self.reconcile(api, min(deadline, time.monotonic() + 3), deleting=True)
            raise
        # Network and container remove can return HTTP 200 with embedded errors.
        return result.status in (204, 404) or self.inspect(api, remaining()) is None

    def _attached(self, data: Any, cid: str, labels: dict[str, Any]) -> bool:
        if not isinstance(data, dict) or data.get("Id") != cid:
            return False
        config = data.get("Config")
        if not isinstance(config, dict) or config.get("Labels") != labels:
            return False
        if self.kind == "volume":
            mounts = data.get("Mounts")
            return isinstance(mounts, list) and any(
                isinstance(m, dict) and m.get("Type") == "volume" and m.get("Name") == self.name for m in mounts
            )
        settings = data.get("NetworkSettings")
        networks = settings.get("Networks") if isinstance(settings, dict) else None
        network = networks.get(self.name) if isinstance(networks, dict) else None
        return isinstance(network, dict) and network.get("NetworkID") == self.identity

    def shared(self, api: PodmanTransport) -> bool:
        current = self.inspect(api, 3)
        if current is None or not self.matches(current):
            return False
        query = {"all": "true", "filters": json.dumps({self.kind: [self.name], "label": [_SESSION]})}
        rows = api.request("GET", "/containers/json", query=query, timeout=3).json()
        if not isinstance(rows, list):
            raise PodmanError("Invalid Libpod container list")
        # List results are hints, not authority to adopt or delete a container.
        deadline = time.monotonic() + 3
        for row in rows:
            if not isinstance(row, dict) or not _valid_id(cid := row.get("Id")):
                continue
            labels = row.get("Labels")
            if not isinstance(labels, dict) or labels.get(_SESSION) == self.session:
                continue
            if not all(
                isinstance(labels.get(k), str) and re.fullmatch("[a-f0-9]{48}", labels[k]) for k in (_SESSION, _TOKEN)
            ):
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise PodmanError("Timed out checking shared Podman resources")
            reply = api.request("GET", f"/containers/{cid}/json", statuses=(200, 404), timeout=remaining)
            if reply.status == 200 and self._attached(reply.json(), cid, labels):
                return True
        return False


def _valid_name(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]*", value) is not None


def _valid_id(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def _foreign(labels: Any, item: _Intent) -> bool:
    return labels is None or (
        isinstance(labels, dict)
        and all(isinstance(value, str) for value in labels.values())
        and labels.get(_SESSION) != item.session
        and labels.get(_TOKEN) != item.token
    )


def _network_conflict(api: PodmanTransport, item: _Intent, error: Any) -> None:
    # 5.4.2 CreateNetwork maps ErrNetworkExists to a 409 ErrorModel.
    # A truncated error or a lookup by ID prefix is not a confirmed conflict.
    if (
        isinstance(error, dict)
        and error.get("response") == 409
        and all(isinstance(error.get(k), str) and error[k] for k in ("cause", "message"))
    ):
        current = item.inspect(api)
        if (
            current
            and current.get("name") == item.name
            and _valid_id(current.get("id"))
            and "labels" in current
            and _foreign(current["labels"], item)
        ):
            raise _Collision("Podman network name already exists")
    raise PodmanError("Cannot confirm Podman network conflict", 409)


class _Ledger:
    def __init__(self, api: PodmanTransport, *, project: bool = False):
        self.api = api
        self.project = project
        self.session = secrets.token_hex(24)
        self.intents: list[_Intent] = []
        self.build: BuildIntent | None = None
        self.armed = False
        self.closed = False

    def ready(self) -> None:
        if self.closed or self.armed:
            raise PodmanError("Podman cleanup helper already initialized")
        self.api.verify()
        self.armed = True

    def create(self, kind: str, name: str | None, payload: dict[str, Any]) -> dict[str, Any]:
        if self.armed and self.project and kind == "build":
            recipe = payload.get("recipe")
            if self.build or name is not None or not isinstance(recipe, str) or len(payload) != 1:
                raise PodmanError("Invalid private build request")
            self.build = BuildIntent(self.api, recipe, _SESSION, self.session)
            return {"Id": self.build.submit()}
        if not self.armed or kind not in _ORDER:
            raise PodmanError("Invalid managed Podman create or inactive cleanup helper")
        if kind != "container":
            if name is not None:
                raise PodmanError("Managed Podman names must be generated internally")
            with _volume_lock(time.monotonic() + self.api.timeout) if kind == "volume" else nullcontext():
                return self._allocate(kind, payload)
        if not _valid_name(name):
            raise PodmanError("Invalid managed Podman container name")
        if not payload.get("volumes"):
            return self._create(kind, name, payload, [] if self.project else None)
        with _volume_lock(time.monotonic() + self.api.timeout):
            if self.project:
                expected = [self._project_mount(mount) for mount in payload["volumes"]]
                return self._create(kind, name, payload, expected)
            volumes = [dict(mount) for mount in payload["volumes"]]
            expected = [self._standalone_mount(volume) for volume in volumes]
            return self._create(kind, name, dict(payload, volumes=volumes), expected)

    def _standalone_mount(self, volume: dict[str, Any]) -> _Mount:
        dest = volume.get("Dest")
        if not isinstance(dest, str):
            raise PodmanError("Invalid managed Podman volume mount")
        if "Name" not in volume:
            data = self._allocate("volume", {})
            source = volume["Name"] = data["Name"]
            return _Mount(source, dest, False, _volume_identity(data, source))
        source = volume["Name"]
        if not _valid_name(source):
            raise PodmanError("Invalid managed Podman volume mount")
        return _Mount(source, dest, True, self._explicit_volume_identity(source))

    def _project_mount(self, mount: dict[str, Any]) -> _Mount:
        # Libpod creates missing names implicitly. Never use the standalone
        # create-on-miss path or accept a fresh identity for a project volume.
        source, dest, options = mount.get("Name"), mount.get("Dest"), mount.get("Options")
        if not _valid_name(source) or not isinstance(dest, str) or options not in (["rw"], ["ro"]):
            raise PodmanError("Invalid Compose mount")
        for item in self.intents:
            if item.kind == "volume" and item.name == source and item.verified:
                current = item.inspect(self.api)
                if current is not None and item.matches(current) and current["Driver"] == "local":
                    return _Mount(source, dest, False, item.fingerprint, options == ["rw"])
                break
        raise PodmanError("Cannot verify project volume ownership")

    def _explicit_volume_identity(self, name: str) -> dict[str, Any]:
        # Create-on-mount is not an ownership transfer, even on a lost reply.
        lookup = _Intent("volume", name, self.session)
        existing = lookup.inspect(self.api)
        if existing is not None:
            return _volume_identity(existing, name, external=True)
        try:
            result = self.api.request(
                "POST", "/volumes/create", json_body={"Name": name, "IgnoreIfExists": True}, statuses=(201,)
            ).json()
        except PodmanError:
            lookup.reconcile(self.api, time.monotonic() + 3)
            raise
        current = lookup.inspect(self.api)
        if not isinstance(result, dict) or current is None:
            raise PodmanError("Podman volume changed during create")
        fingerprint = _volume_identity(current, name, external=True)
        if _volume_identity(result, name, external=True) != fingerprint:
            raise PodmanError("Podman volume changed during create")
        return fingerprint

    def _allocate(self, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
        first = _new_name()
        try:
            return self._create(kind, first, payload)
        except _Collision:
            retry = _new_name()
            if retry == first:
                raise
            return self._create(kind, retry, payload)

    def _create(
        self,
        kind: str,
        name: str,
        payload: dict[str, Any],
        expected: list[_Mount] | None = None,
    ) -> dict[str, Any]:
        item = _Intent(kind, name, self.session)
        existing = item.inspect(self.api)
        if existing is not None:
            if kind == "volume":
                # An existing occupant is not a managed allocation.
                _volume_identity(existing, name, external=True)
                raise _Collision("Podman volume name already exists")
            if kind == "network" and existing.get("name") == name and _valid_id(existing.get("id")):
                raise _Collision("Podman network name already exists")
            raise PodmanError(f"Podman {kind} name already exists", 409)
        # Canonicalize case-insensitive Go JSON keys before adding reserved labels.
        body = {k: v for k, v in payload.items() if k.lower() not in ("labels", "name", "ignoreifexists")}
        labels = {k: v for key, values in payload.items() if key.lower() == "labels" for k, v in values.items()}
        labels.update({_SESSION: item.session, _TOKEN: item.token})
        if kind == "volume":
            body.update(Name=name, Labels=labels, IgnoreIfExists=True)
        else:
            body.update(name=name, labels=labels)
        self.intents.append(item)
        try:
            statuses = (201, 404) if kind == "container" and self.project and self.build else (201,)
            statuses = (200, 409) if kind == "network" else statuses
            response = self.api.request("POST", f"/{kind}s/create", json_body=body, statuses=statuses)
            if response.status == 404 and 404 in statuses:
                item.rejected = rejected_create(response.body, body.get("image"))
                raise PodmanError("Libpod request failed with HTTP 404", 404)
            if kind == "network" and response.status == 409:
                _network_conflict(self.api, item, response.json())
            return self._confirm(item, response.json(), expected)
        except _Collision:
            self.intents.remove(item)
            raise
        except PodmanError:
            if not item.rejected and (kind != "container" or expected):
                item.reconcile(self.api, time.monotonic() + 3)
            raise

    def _confirm(self, item: _Intent, result: Any, expected: list[_Mount] | None) -> dict[str, Any]:
        kind, name = item.kind, item.name
        if not isinstance(result, dict):
            raise PodmanError("Invalid Libpod create response")
        if kind == "volume":
            if not item.matches(result, provisional=True):
                # IgnoreIfExists returns HTTP 201 even for an existing volume.
                # Both the response and inspect must identify that same object.
                current = item.inspect(self.api)
                if (
                    current
                    and _foreign(result.get("Labels", ...), item)
                    and _volume_identity(result, name) == _volume_identity(current, name)
                ):
                    raise _Collision("Podman volume name already exists")
                raise PodmanError("Cannot verify Podman volume create response")
        elif kind == "network":
            if not item.matches(result, provisional=True):
                raise PodmanError("Cannot verify Podman network create response")
        else:
            identity = result.get("Id")
            if not _valid_id(identity):
                raise PodmanError("Missing full ID in Libpod create response")
            item.identity = identity
        current = item.inspect(self.api)
        if current is None or not item.matches(current):
            raise PodmanError(f"Cannot verify ownership of created Podman {kind}")
        if expected is not None:
            self._verify_mounts(current, expected)
        return result if kind == "container" else current

    def _verify_mounts(self, current: dict[str, Any], expected: list[_Mount]) -> None:
        mounts = current.get("Mounts")
        if self.project:
            if "Mounts" not in current or (mounts is not None and not isinstance(mounts, list)):
                raise PodmanError("Invalid Compose mount list")
            if len(mounts or []) != len(expected):
                raise PodmanError("Unexpected Compose mount list")
        for entry in expected:
            source, dest = entry.source, entry.dest
            if not any(
                isinstance(mount, dict)
                and mount.get("Type") == "volume"
                and mount.get("Name") == source
                and mount.get("Destination") == dest
                and (
                    entry.writable is None
                    or (
                        mount.get("RW") is entry.writable
                        and mount.get("Driver") == entry.fingerprint["Driver"]
                        and mount.get("Source") == entry.fingerprint["Mountpoint"]
                        and mount.get("SubPath", "") == ""
                    )
                )
                for mount in mounts or []
            ):
                raise PodmanError("Cannot verify Podman container volume mount")
            volume = _Intent("volume", source, self.session).inspect(self.api)
            if volume is None or _volume_identity(volume, source, external=entry.external) != entry.fingerprint:
                raise PodmanError("Podman volume changed during container create")

    def cleanup(self, *, project: bool = False) -> bool:
        self.armed = False
        self.closed = True
        deferred = []
        complete = True
        for kind in _ORDER:
            intents = reversed(self.intents) if project else iter(self.intents)
            pending = [item for item in intents if item.kind == kind and not item.rejected]
            deadline = time.monotonic() + 15
            delay = 0.05
            while pending and time.monotonic() < deadline:
                for item in pending.copy():
                    if time.monotonic() >= deadline:
                        break
                    try:
                        with _volume_lock(deadline) if kind == "volume" else nullcontext():
                            if item.remove(self.api, deadline):
                                pending.remove(item)
                    except PodmanError:
                        continue
                if pending:
                    time.sleep(delay)
                    delay = min(1.0, delay * 2)
            if kind != "container":
                deferred.extend(pending)
            else:
                complete = not pending

        if self.build and complete:
            complete = self._cleanup_build(self.build)

        # Finish every ordinary sweep before waiting on any sibling. Only a
        # verified attachment renews the retry budget, independently per item.
        return self._wait_for_detach(deferred) and complete

    def _cleanup_build(self, build: BuildIntent) -> bool:
        # The normal sweep retires foreign occupants too. That is not
        # authoritative absence and cannot authorize image removal.
        try:
            end = time.monotonic() + 15
            for item in self.intents:
                if item.kind != "container":
                    continue
                if item.rejected:
                    if not build.container_absent(item.name, end):
                        return False
                    continue
                if not item.verified or not _valid_id(item.identity):
                    return False
                if not all(build.container_absent(key, end) for key in (item.identity, item.name)):
                    return False
            return build.remove()
        except PodmanError:
            return False

    def _wait_for_detach(self, deferred: list[_Intent]) -> bool:
        complete = True
        waiting = [(item, time.monotonic() + 15) for item in deferred]
        while waiting:
            again = []
            for item, deadline in waiting:
                try:
                    if item.shared(self.api):
                        again.append((item, time.monotonic() + 15))
                        continue
                    # The last sibling may have detached during the probe.
                    end = time.monotonic() + 3
                    with _volume_lock(end) if item.kind == "volume" else nullcontext():
                        if item.remove(self.api, end):
                            continue
                except PodmanError:
                    pass
                if time.monotonic() < deadline:
                    again.append((item, deadline))
                else:
                    complete = False
            waiting = again
            if waiting:
                time.sleep(5)
        return complete


def _frame(message: dict[str, Any]) -> bytes:
    encoded = json.dumps(message).encode()
    if len(encoded) > _MAX_FRAME:
        raise PodmanError("Podman helper message too large")
    return len(encoded).to_bytes(4, "big") + encoded


def _receive(channel: socket.socket) -> dict[str, Any]:
    def read(size: int) -> bytes:
        data = bytearray()
        while len(data) < size:
            part = channel.recv(min(65536, size - len(data)))
            if not part:
                raise EOFError
            data.extend(part)
        return bytes(data)

    size = int.from_bytes(read(4), "big")
    if size > _MAX_FRAME:
        raise PodmanError("Podman helper message too large")
    data = json.loads(read(size))
    if not isinstance(data, dict):
        raise PodmanError("Invalid Podman helper response")
    return data


def _serve() -> None:
    with socket.socket(fileno=int(sys.argv[1])) as channel, socket.socket(fileno=int(sys.argv[4])) as lease:
        project = sys.argv[5] == "project"
        ledger = _Ledger(PodmanTransport(sys.argv[2], timeout=float(sys.argv[3])), project=project)
        try:
            ledger.ready()
            channel.sendall(_frame({"ready": True}))
            poll = select.poll()
            poll.register(lease, select.POLLIN)
            poll.register(channel, select.POLLIN)
            while lease.fileno() not in dict(poll.poll()):
                request = _receive(channel)
                try:
                    reply = {"result": ledger.create(**request)}
                except PodmanError as exc:
                    channel.sendall(_frame({"error": str(exc), "status": exc.status}))
                else:
                    channel.sendall(_frame(reply))
        except (EOFError, OSError, PodmanError):
            return
        finally:
            # Even a broken command stream is not evidence of owner death.
            channel.close()
            while lease.recv(1):
                pass
            if not ledger.cleanup(project=project) and project:
                raise SystemExit(1)


class PodmanSession:
    _scope = "default"

    def __init__(self, transport: PodmanTransport):
        self._jobs: queue.SimpleQueue[tuple[bytes, float, Future[dict[str, Any]]] | None] = queue.SimpleQueue()
        self._timeout = transport.timeout
        root = str(Path(__file__).resolve().parents[2])
        code = f"import sys; sys.path.insert(0,{root!r}); from testcontainers.core._podman_lifecycle import _serve; _serve()"
        self._channel, peer = socket.socketpair()
        self._lease, reader = socket.socketpair()
        try:
            with peer, reader:
                self._process = subprocess.Popen(
                    [
                        sys.executable,
                        "-I",
                        "-c",
                        code,
                        str(peer.fileno()),
                        transport.socket_path,
                        str(transport.timeout),
                        str(reader.fileno()),
                        self._scope,
                    ],
                    pass_fds=(peer.fileno(), reader.fileno()),
                    start_new_session=True,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            threading.Thread(target=self._wait, daemon=True).start()
            self._channel.settimeout(3 * transport.timeout + 5)
            if not _receive(self._channel).get("ready"):
                raise PodmanError("Podman cleanup helper not ready")
            threading.Thread(target=self._dispatch, daemon=True).start()
        except BaseException as exc:
            self._lease.close()
            self._channel.close()
            if isinstance(exc, (OSError, EOFError)):
                raise PodmanError("Cannot establish Podman cleanup helper") from exc
            raise

    def _wait(self) -> None:
        self._process.wait()
        self._channel.close()
        self._jobs.put(None)

    def _dispatch(self) -> None:
        # Only this thread touches the command stream after readiness. An
        # interrupted caller can neither truncate a frame nor steal a reply.
        while (job := self._jobs.get()) is not None:
            frame, timeout, future = job
            if not future.set_running_or_notify_cancel():
                continue
            try:
                self._channel.settimeout(timeout)
                self._channel.sendall(frame)
                reply = _receive(self._channel)
            except (OSError, EOFError, ValueError, PodmanError):
                self._channel.close()
                future.set_exception(PodmanError("Lost Podman cleanup helper"))
            else:
                future.set_result(reply)

    def create(self, kind: _Kind, name: str | None, payload: dict[str, Any]) -> dict[str, Any]:
        if self._channel.fileno() < 0:
            raise PodmanError("Lost Podman cleanup helper")
        frame = _frame({"kind": kind, "name": name, "payload": payload})
        timeout = (7 + 7 * len(payload.get("volumes", []))) * self._timeout + 5
        future: Future[dict[str, Any]] = Future()
        try:
            self._jobs.put((frame, timeout, future))
            if self._channel.fileno() < 0:
                raise PodmanError("Lost Podman cleanup helper")
            reply = future.result(timeout)
        except FutureTimeout as exc:
            raise PodmanError("Timed out waiting for Podman cleanup helper") from exc
        finally:
            future.cancel()
        if "error" in reply:
            raise PodmanError(reply["error"], reply["status"])
        result: dict[str, Any] = reply["result"]
        return result


class _ProjectSession(PodmanSession):
    """A separate lease. Helper exit acknowledges the sweep, even after an interrupted create."""

    _scope = "project"
    _owner: int

    def close(self) -> None:
        if self._owner != os.getpid():
            raise PodmanError("Cannot close an inherited Podman project")
        self._lease.close()
        try:
            status = self._process.wait(timeout=7 * self._timeout + 60)
        except subprocess.TimeoutExpired as exc:
            raise PodmanError("Podman project cleanup still pending") from exc
        if status:
            raise PodmanError("Podman project cleanup incomplete")


def project_session(transport: PodmanTransport) -> _ProjectSession:
    with _lock:
        session = _ProjectSession(transport)
        session._owner = os.getpid()
        _projects.add(session)
        return session


_projects: weakref.WeakSet[_ProjectSession] = weakref.WeakSet()
_sessions: dict[str, PodmanSession] = {}
_lock = threading.Lock()


def _after_fork() -> None:
    for session in (*_sessions.values(), *_projects):
        session._channel.close()
        session._lease.close()
    _sessions.clear()
    _projects.clear()
    _lock.release()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(before=_lock.acquire, after_in_parent=_lock.release, after_in_child=_after_fork)


def get_session(transport: PodmanTransport) -> PodmanSession:
    with _lock:
        if transport.socket_path not in _sessions:
            _sessions[transport.socket_path] = PodmanSession(transport)
        return _sessions[transport.socket_path]
