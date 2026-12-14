"""Native Libpod 5.4.2 operations used by the public Testcontainers wrappers."""

from __future__ import annotations

import base64
import io
import json
import os
import re
import shlex
import stat
import tarfile
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any, NoReturn
from urllib.parse import quote
from uuid import uuid4

from docker.models.containers import ExecResult

from testcontainers.core._podman_transport import PodmanError, PodmanTransport, PodmanUnsupportedError
from testcontainers.core.labels import create_labels


def selected() -> bool:
    return os.environ.get("TESTCONTAINERS_PROVIDER", "").strip().lower() == "podman"


def _unsupported(options: Mapping[str, Any]) -> None:
    if options:
        raise PodmanUnsupportedError(f"Native Podman does not support: {', '.join(sorted(options))}")


def _labels(labels: dict[str, str] | None) -> dict[str, str]:
    if any(key.lower().startswith("org.testcontainers.reuse") for key in labels or {}):
        raise PodmanUnsupportedError("Native Podman does not support resource reuse")
    return create_labels("", labels)


def _id(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch("[a-f0-9]{64}", value):
        raise PodmanError("Missing or invalid Libpod resource ID")
    return value


def _auth(image: str) -> dict[str, str]:
    # With no override, use the service's containers/image credential lookup.
    auth_file = os.environ.get("REGISTRY_AUTH_FILE")
    if auth_file is None:
        return {}
    host, sep, _ = image.partition("/")
    if not sep or not ("." in host or ":" in host or host == "localhost"):
        raise PodmanUnsupportedError("Use a fully qualified image with REGISTRY_AUTH_FILE")
    try:
        auth_path = Path(auth_file)
        if not auth_path.is_file() or auth_path.stat().st_size > 4 * 1024 * 1024:
            raise PodmanError("Expected a regular REGISTRY_AUTH_FILE of at most 4 MiB")
        config = json.loads(auth_path.read_bytes())
        auths = config.get("auths", {})
        if config.get("credHelpers") or config.get("credsStore") or any(k.startswith(host + "/") for k in auths):
            raise PodmanUnsupportedError("REGISTRY_AUTH_FILE requires registry-level inline credentials")
        if host not in auths:
            return {}
        credentials = base64.b64decode(auths[host]["auth"], validate=True).decode()
        user, password = credentials.split(":", 1)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        raise PodmanError("Cannot read Podman REGISTRY_AUTH_FILE credentials") from None
    encoded = json.dumps({"username": user, "password": password}).encode()
    return {"X-Registry-Auth": base64.urlsafe_b64encode(encoded).decode()}


def _argv(command: str | list[str]) -> list[str]:
    return shlex.split(command) if isinstance(command, str) else command


def _ports(ports: Mapping[str, Any]) -> list[dict[str, Any]]:
    mappings = []
    for key, bindings in ports.items():
        port, _, protocol = str(key).partition("/")
        if not port.isdecimal() or not 1 <= int(port) <= 65535 or protocol not in ("", "tcp", "udp", "sctp"):
            raise PodmanUnsupportedError("Invalid native Podman port or protocol")
        for binding in bindings if isinstance(bindings, list) else [bindings]:
            address, host = binding if isinstance(binding, tuple) else ("127.0.0.1", binding)
            mappings.append(
                {
                    "container_port": int(port),
                    "host_port": int(host or 0),
                    "host_ip": address,
                    "protocol": protocol or "tcp",
                }
            )
    return mappings


class _VolumeMappings(dict[str, dict[str, str]]):
    """Keep SDK-managed destinations out of the public kwargs namespace."""

    def __init__(self, mappings: dict[str, dict[str, str]], managed: dict[str, str]):
        super().__init__(mappings)
        self.managed = managed


def _mounts(volumes: Any, tmpfs: dict[str, str]) -> dict[str, Any]:
    if not isinstance(volumes, dict):
        raise PodmanUnsupportedError("Native Podman requires volumes as a mapping")
    mounts = []
    named = []
    for source, mapping in volumes.items():
        _unsupported({k: v for k, v in mapping.items() if k not in ("bind", "mode")})
        target = mapping["bind"]
        options = mapping.get("mode", "rw").split(",")
        if os.path.isabs(source):
            mounts.append({"type": "bind", "source": source, "destination": target, "options": options})
        elif re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", source):
            named.append({"Name": source, "Dest": target, "Options": options})
        else:
            raise PodmanUnsupportedError("Specify an absolute bind path or valid Podman volume name")
    if isinstance(volumes, _VolumeMappings):
        for target, mode in volumes.managed.items():
            named.append({"Dest": target, "Options": mode.split(",")})
    for target, size in tmpfs.items():
        opts = [f"size={size}"] if size else []
        mounts.append({"type": "tmpfs", "source": "tmpfs", "destination": target, "options": opts})
    return {"mounts": mounts, "volumes": named}


def _spec(kwargs: dict[str, Any]) -> dict[str, Any]:
    payload = _mounts(kwargs.pop("volumes", {}), kwargs.pop("tmpfs", {}))
    network = kwargs.pop("network", None)
    if network:
        config = dict(kwargs.pop("networking_config", None) or {})
        endpoint = dict(config.pop(network, {}))
        aliases = endpoint.pop("Aliases", None) or []
        _unsupported(config)
        _unsupported(endpoint)
        payload.update(netns={"nsmode": "bridge"}, networks={network: {"aliases": aliases}})
    if (entry := kwargs.pop("entrypoint", None)) is not None:
        payload["entrypoint"] = _argv(entry)
    if (user := kwargs.pop("user", None)) is not None:
        payload["user"] = str(user)
    for key, field in {
        "hostname": "hostname",
        "working_dir": "work_dir",
        "read_only": "read_only_filesystem",
        "tty": "terminal",
        "init": "init",
        "cap_add": "cap_add",
        "cap_drop": "cap_drop",
        "dns": "dns_server",
        "dns_search": "dns_search",
        "dns_opt": "dns_option",
    }.items():
        if key in kwargs:
            payload[field] = kwargs.pop(key)
    _unsupported(kwargs)
    return payload


def _frames(raw: bytes) -> bytes:
    # Libpod logs always include stream framing. Exec is requested without a PTY.
    result = bytearray()
    offset = 0
    while offset < len(raw):
        header = raw[offset : offset + 8]
        if len(header) != 8 or header[:4] not in (b"\x01\0\0\0", b"\x02\0\0\0"):
            raise PodmanError("Invalid Libpod stream header")
        offset += 8
        end = offset + int.from_bytes(header[4:], "big")
        if end > len(raw):
            raise PodmanError("Truncated Libpod stream")
        result.extend(raw[offset:end])
        offset = end
    return bytes(result)


class _Native:
    def __getattr__(self, name: str) -> NoReturn:
        raise PodmanUnsupportedError(f"Native Podman does not support Docker SDK passthrough: {name}")


class PodmanClient(_Native):
    def __init__(self, *, timeout: float = 30, **kwargs: Any) -> None:
        _unsupported(kwargs)
        self.transport = PodmanTransport(timeout=timeout)
        self.transport.verify()

    def close(self) -> None:
        """Connections close per operation. The cleanup session is process-scoped."""

    def _ensure_image(self, image: str, *, verify_pull: bool = False) -> None:
        if not self._image_exists(image):
            self._pull_image(image, _auth(image), verify_pull=verify_pull)

    def _image_exists(self, image: str) -> bool:
        if not re.fullmatch(r"[a-zA-Z0-9_.:\[\]-]+(?:/[a-zA-Z0-9_.:@-]+)*", image):
            raise PodmanUnsupportedError("Expected a local image ID or registry image reference")
        path = f"/images/{quote(image, safe='')}/exists"
        return self.transport.request("GET", path, statuses=(204, 404)).status == 204

    def _pull_image(self, image: str, headers: dict[str, str], *, verify_pull: bool) -> None:
        report = self.transport.request(
            "POST",
            "/images/pull",
            query={"reference": image, "quiet": "true", "policy": "missing"},
            headers=headers,
        ).json()
        if not isinstance(report, dict) or report.get("error") or not report.get("id"):
            raise PodmanError("Podman image pull failed; check the registry reference and credentials")
        if verify_pull:
            identity = _id(report["id"])
            if report.get("error", "") != "" or report.get("images", [identity]) != [identity]:
                raise PodmanError("Unexpected Podman pull report")
            cached = self.transport.request("GET", f"/images/{quote(image, safe='')}/json").json()
            if not isinstance(cached, dict) or cached.get("Id") != identity:
                raise PodmanError("Cannot verify pulled Podman image")

    def create(
        self,
        image: str,
        command: str | list[str] | None,
        environment: dict[str, str] | None,
        ports: Mapping[str, Any] | None,
        labels: dict[str, str] | None,
        **kwargs: Any,
    ) -> PodmanContainer:
        from testcontainers.core._podman_lifecycle import get_session

        name = kwargs.pop("name", None) or f"tc-{uuid4().hex}"
        payload = _spec(kwargs)
        payload.update(
            image=image,
            # Keep image-declared paths in the writable layer rather than creating
            # anonymous volumes outside the session ledger. Explicit mounts win.
            image_volume_mode="ignore",
            name=name,
            labels=_labels(labels),
            env={k: str(v) for k, v in (environment or {}).items()},
            portmappings=_ports(ports or {}),
        )
        if command is not None:
            payload["command"] = _argv(command)
        self._ensure_image(image)
        # The helper coordinates named volume attachment with sibling cleanup.
        result = get_session(self.transport).create("container", name, payload)
        return PodmanContainer(self.transport, _id(result.get("Id")), name)

    def network(
        self,
        name: str | None,
        *,
        labels: dict[str, str] | None = None,
        driver: str = "bridge",
        internal: bool = False,
        **kwargs: Any,
    ) -> PodmanNetwork:
        from testcontainers.core._podman_lifecycle import get_session

        _unsupported(kwargs)
        if driver != "bridge":
            raise PodmanUnsupportedError("Only bridge networks are supported")
        payload = {"name": name, "labels": _labels(labels), "driver": driver, "dns_enabled": True, "internal": internal}
        if name is not None:
            if not re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]*", name):
                raise PodmanError("Invalid explicit Podman network name")
            result = self.transport.request("POST", "/networks/create", json_body=payload).json()
            if not isinstance(result, dict) or result.get("name") != name:
                raise PodmanError("Cannot verify explicit Podman network")
            return PodmanNetwork(self.transport, _id(result.get("id")), name)
        result = get_session(self.transport).create("network", None, payload)
        return PodmanNetwork(self.transport, _id(result.get("id")), result["name"], result["labels"])

    def inspect(self, container_id: str) -> dict[str, Any]:
        return _inspect(self.transport, container_id)

    def build(
        self,
        path: str,
        tag: str | None,
        rm: bool,
        *,
        dockerfile: str = "Dockerfile",
        nocache: bool = False,
        **kwargs: Any,
    ) -> tuple[PodmanImage, Iterator[dict[str, Any]]]:
        _unsupported(kwargs)
        if tag or not rm:
            raise PodmanUnsupportedError("Native builds require an untagged image and rm=True")
        error = "Native build context must contain only a regular Dockerfile or Containerfile (up to 4 MiB)"

        def open_context_file(name: str, flags: int) -> int:
            root = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
            try:
                if name not in ("Dockerfile", "Containerfile") or os.listdir(root) != [name]:
                    raise PodmanUnsupportedError(error)
                # Pin the file before validation. A substituted FIFO must not block open.
                return os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
            finally:
                os.close(root)

        data = io.BytesIO()
        try:
            with open(dockerfile, "rb", opener=open_context_file) as source:
                info = os.fstat(source.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size > 4 * 1024 * 1024:
                    raise PodmanUnsupportedError(error)
                member = tarfile.TarInfo(dockerfile)
                member.size = info.st_size
                member.mode = stat.S_IMODE(info.st_mode)
                member.mtime = info.st_mtime
                with tarfile.open(fileobj=data, mode="w") as archive:
                    archive.addfile(member, source)
        except OSError as exc:
            raise PodmanUnsupportedError(error) from exc
        response = self.transport.request(
            "POST",
            "/build",
            query={"dockerfile": dockerfile, "rm": "true", "nocache": str(nocache).lower()},
            data=data.getvalue(),
            headers={"Content-Type": "application/x-tar"},
        )
        try:
            logs = [json.loads(line) for line in response.body.splitlines() if line.strip()]
        except ValueError:
            raise PodmanError("Invalid Podman build stream") from None
        if not logs or any(not isinstance(item, dict) or item.get("error") or item.get("errorDetail") for item in logs):
            raise PodmanError("Podman image build failed")
        return PodmanImage(_id(logs[-1].get("stream", "").strip())), iter(logs)


class PodmanImage(_Native):
    def __init__(self, image_id: str) -> None:
        self.id = image_id


def _inspect(transport: PodmanTransport, container_id: str) -> dict[str, Any]:
    info = transport.request("GET", f"/containers/{_id(container_id)}/json").json()
    if not isinstance(info, dict) or info.get("Id") != container_id:
        raise PodmanError("Unexpected container inspect response")
    # Libpod encodes an empty mount list as null.
    info["Mounts"] = info.get("Mounts") or []
    return info


def _remove(transport: PodmanTransport, path: str, *, force: bool = False) -> None:
    # Libpod can return per-resource errors inside an HTTP 200 response.
    response = transport.request("DELETE", path, query={"force": "true"} if force else {}, statuses=(200, 404))
    if response.status == 200 and any(report.get("Err") is not None for report in response.json()):
        raise PodmanError("Podman removal failed; resource may still be in use")


class PodmanNetwork(_Native):
    def __init__(
        self, transport: PodmanTransport, network_id: str, name: str, labels: dict[str, str] | None = None
    ) -> None:
        self._transport = transport
        self._labels = labels
        self.id = network_id
        self.name = name
        self._path = f"/networks/{network_id}"

    def connect(self, container_id: str, aliases: list[str] | None = None, **kwargs: Any) -> None:
        _unsupported(kwargs)
        self._transport.request(
            "POST", self._path + "/connect", json_body={"container": container_id, "aliases": aliases or []}
        )

    def _exists(self) -> bool:
        response = self._transport.request("GET", self._path + "/json", statuses=(200, 404))
        if response.status == 404:
            return False
        self._verify(response.json())
        return True

    def _verify(self, info: Any) -> None:
        if (
            not isinstance(info, dict)
            or info.get("id") != self.id
            or info.get("name") != self.name
            or info.get("labels") != self._labels
        ):
            raise PodmanError("Cannot verify Podman network identity")

    def remove(self) -> None:
        if self._labels is None or not self._exists():
            return
        # Podman 5.4.2 checks attached containers by network name, not ID.
        target = f"/networks/{self.name}"
        self._verify(self._transport.request("GET", target + "/json").json())
        _remove(self._transport, target)
        if self._exists():
            raise PodmanError("Podman network removal failed; network still exists")


class PodmanContainer(_Native):
    def __init__(self, transport: PodmanTransport, container_id: str, name: str) -> None:
        self._transport = transport
        self.id = container_id
        self.short_id = container_id[:12]
        self.name = name
        self._path = f"/containers/{container_id}"
        self.attrs: dict[str, Any] = {"Id": container_id, "State": {"Status": "created"}}

    def reload(self) -> None:
        self.attrs = _inspect(self._transport, self.id)

    @property
    def status(self) -> str:
        return str(self.attrs["State"]["Status"])

    def start(self) -> None:
        self._transport.request("POST", self._path + "/start", statuses=(204,))
        self.reload()

    def wait(self, timeout: int | None = None, **kwargs: Any) -> dict[str, int]:
        _unsupported(kwargs)
        code = self._transport.request("POST", self._path + "/wait", timeout=timeout).json()
        return {"StatusCode": int(code)}

    def stop(self, timeout: int | None = None, **kwargs: Any) -> None:
        _unsupported(kwargs)
        try:
            self._transport.request(
                "POST", self._path + "/stop", query={"timeout": timeout} if timeout is not None else {}, statuses=(204,)
            )
        except PodmanError as exc:
            if exc.status != 304:
                raise

    def remove(self, force: bool = False, v: bool = False, **kwargs: Any) -> None:
        _unsupported(kwargs)
        # Never delete named volumes or dependents. Session cleanup owns volume lifetime.
        _remove(self._transport, self._path, force=force)

    def logs(self, stdout: bool = True, stderr: bool = True, **kwargs: Any) -> bytes:
        _unsupported(kwargs)
        query = {"stdout": str(stdout).lower(), "stderr": str(stderr).lower()}
        return _frames(self._transport.request("GET", self._path + "/logs", query=query).body)

    def exec_run(
        self,
        cmd: str | list[str],
        *,
        user: str = "",
        environment: dict[str, str] | None = None,
        workdir: str | None = None,
        privileged: bool = False,
        **kwargs: Any,
    ) -> ExecResult:
        _unsupported(kwargs)
        config = {
            "Cmd": _argv(cmd),
            "AttachStdout": True,
            "AttachStderr": True,
            "User": user,
            "Env": [f"{k}={v}" for k, v in (environment or {}).items()],
            "WorkingDir": workdir or "",
            "Privileged": privileged,
        }
        created = self._transport.request("POST", self._path + "/exec", json_body=config, statuses=(201,)).json()
        path = "/exec/" + _id(created.get("Id"))
        output = _frames(self._transport.hijack(path + "/start", json_body={"Detach": False, "Tty": False}))
        status = self._transport.request("GET", path + "/json").json()
        if status.get("Running") is not False or not isinstance(status.get("ExitCode"), int):
            raise PodmanError("Podman exec did not return an exit status")
        return ExecResult(status["ExitCode"], output)

    def put_archive(self, path: str, data: bytes | io.BytesIO) -> bool:
        self._transport.request(
            "PUT",
            self._path + "/archive",
            query={"path": path},
            data=data if isinstance(data, bytes) else data.read(),
            headers={"Content-Type": "application/x-tar"},
        )
        return True

    def get_archive(self, path: str, **kwargs: Any) -> tuple[Iterator[bytes], dict[str, Any]]:
        _unsupported(kwargs)
        response = self._transport.request("GET", self._path + "/archive", query={"path": path})
        metadata = response.headers.get("X-Docker-Container-Path-Stat")
        try:
            stat = json.loads(base64.urlsafe_b64decode(metadata)) if metadata else {}
        except ValueError:
            raise PodmanError("Invalid Libpod archive metadata") from None
        return iter([response.body]), stat
