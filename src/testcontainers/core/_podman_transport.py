"""One connection per request to the Linux rootless Libpod API."""

from __future__ import annotations

import json
import math
import os
import re
import socket
import struct
import sys
import threading
import time
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException, HTTPMessage, HTTPResponse
from typing import Any
from urllib.parse import unquote, urlencode

_PREFIX = "/v5.4.2/libpod"
_MAX_BYTES = 64 * 1024 * 1024


class PodmanError(RuntimeError):
    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class PodmanUnsupportedError(PodmanError):
    """The selected transport or server cannot provide the requested feature."""


@dataclass(frozen=True)
class PodmanResponse:
    status: int
    headers: HTTPMessage = field(repr=False)
    body: bytes = field(repr=False)

    def json(self) -> Any:
        try:
            return json.loads(self.body)
        except (ValueError, RecursionError):
            raise PodmanError("Invalid JSON in Libpod response", self.status) from None


def _socket_path(path: str | None) -> str:
    if sys.platform != "linux":
        raise PodmanUnsupportedError("Native rootless Podman requires Linux")
    if path is None:
        host = os.environ.get("CONTAINER_HOST")
        if host is not None:
            if not host.startswith("unix:///") or re.search(r"[?#\s]|%(?![\da-fA-F]{2})", host):
                raise PodmanUnsupportedError("CONTAINER_HOST must be a local unix:///absolute/path")
            try:
                path = unquote(host[7:], errors="strict")
            except UnicodeError:
                raise PodmanUnsupportedError("Invalid CONTAINER_HOST encoding") from None
        else:
            runtime = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.geteuid()}"
            path = os.path.join(runtime, "podman", "podman.sock")
    if not re.fullmatch(r"/(?!/)[^\x00-\x1f\x7f]+", path) or path.endswith("/"):
        raise PodmanUnsupportedError("Invalid Podman socket path (check CONTAINER_HOST or XDG_RUNTIME_DIR)")
    return path


def _timeout(value: float) -> float:
    if not math.isfinite(value) or not 0 < value <= threading.TIMEOUT_MAX:
        raise PodmanError("Podman timeout must be finite and positive")
    return value


def _check_version(value: object) -> None:
    # The pinned routes and response shapes are for Libpod 5.x only.
    if (
        not isinstance(value, str)
        or not re.fullmatch(r"5\.[0-9]{1,6}\.[0-9]{1,6}", value)
        or tuple(map(int, value.split("."))) < (5, 4, 2)
    ):
        raise PodmanUnsupportedError("Expected a Podman server and Libpod API version >=5.4.2 and <6")


def _target(method: str, path: str, query: Mapping[str, Any] | None, headers: Mapping[str, str] | None) -> str:
    if method not in {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"}:
        raise PodmanError("Invalid Libpod HTTP method")
    if not re.fullmatch(r"/(?!/)[^?#\s\\]*", path) or any(part in (".", "..") for part in unquote(path).split("/")):
        raise PodmanError("Expected a relative Libpod endpoint path starting with /")
    for key, value in (headers or {}).items():
        if (
            not re.fullmatch(r"[A-Za-z0-9-]+", key)
            or key.lower() in {"content-length", "transfer-encoding", "host"}
            or "\r" in value
            or "\n" in value
        ):
            raise PodmanError("Invalid Libpod request header")
    return _PREFIX + path + ("?" + urlencode(query, doseq=True) if query else "")


def _read(response: HTTPResponse, statuses: tuple[int, ...]) -> PodmanResponse:
    status = response.status
    if status not in statuses or 300 <= status < 400:
        raise PodmanError(f"Libpod request failed with HTTP {status}", status)
    length = response.length
    if length is not None and length > _MAX_BYTES:
        raise PodmanError("Libpod response exceeds size limit", status)
    if status == 101:
        # HTTPResponse treats 101 as bodyless. Its file may already buffer exec frames.
        body = response.fp.read(_MAX_BYTES + 1)
    else:
        body = response.read(_MAX_BYTES + 1)
        if length is not None and len(body) != length:
            raise PodmanError("Incomplete Libpod response", status)
    if len(body) > _MAX_BYTES:
        raise PodmanError("Libpod response exceeds size limit", status)
    return PodmanResponse(status, response.headers, body)


def _verify_peer(sock: socket.socket) -> None:
    # Linux struct ucred: pid_t, uid_t, gid_t. Authenticate each connection, not the path.
    try:
        raw = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
        _, uid, _ = struct.unpack("iII", raw)
    except (AttributeError, OSError, struct.error):
        raise PodmanError("Cannot read Podman socket peer credentials") from None
    if uid != os.geteuid():
        raise PodmanError("Podman socket peer UID mismatch")


def _interrupt(sock: socket.socket) -> None:
    # An idle socket timeout alone does not bound a slow stream of bytes.
    with suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)


class PodmanTransport:
    def __init__(self, socket_path: str | None = None, *, timeout: float = 30) -> None:
        self.socket_path = _socket_path(socket_path)
        self.timeout = _timeout(timeout)

    def _validation_request(self, path: str) -> PodmanResponse:
        try:
            return self.request("GET", path)
        except PodmanError as exc:
            if exc.status is None or exc.status == 200:
                raise
            raise PodmanUnsupportedError(f"Failed native Podman validation: HTTP {exc.status}", exc.status) from None

    def verify(self) -> dict[str, Any]:
        ping = self._validation_request("/_ping")
        if ping.body.strip() != b"OK":
            raise PodmanUnsupportedError("Invalid native Libpod ping response")
        _check_version(ping.headers.get("Libpod-API-Version"))
        info = self._validation_request("/info").json()
        if not isinstance(info, dict):
            raise PodmanUnsupportedError("Invalid Libpod info response")
        try:
            _check_version(info["version"]["APIVersion"])
            _check_version(info["version"]["Version"])
            if info["host"]["os"] != "linux" or info["host"]["security"]["rootless"] is not True:
                raise PodmanUnsupportedError("Podman server must be Linux rootless")
        except (KeyError, TypeError):
            raise PodmanUnsupportedError("Missing Libpod server or rootless information") from None
        return info

    def request(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | None = None,
        json_body: Any = None,
        data: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        statuses: tuple[int, ...] = (200,),
        timeout: float | None = None,
    ) -> PodmanResponse:
        target = _target(method, path, query, headers)
        if json_body is not None:
            if data is not None:
                raise PodmanError("Specify either JSON or raw data, not both")
            data = json.dumps(json_body).encode()
            headers = {"Content-Type": "application/json", **(headers or {})}
        if data is not None and len(data) > _MAX_BYTES:
            raise PodmanError("Libpod request exceeds size limit")
        duration = self.timeout if timeout is None else _timeout(timeout)
        deadline = time.monotonic() + duration
        try:
            with socket.socket(socket.AF_UNIX) as sock:
                sock.settimeout(duration)
                sock.connect(self.socket_path)
                _verify_peer(sock)
                timer = threading.Timer(max(0, deadline - time.monotonic()), _interrupt, (sock,))
                timer.daemon = True
                timer.start()
                try:
                    connection = HTTPConnection("localhost")
                    connection.set_debuglevel(0)
                    connection.auto_open = 0
                    connection.sock = sock
                    connection.request(method, target, body=data, headers=dict(headers or {}))
                    with HTTPResponse(sock, method=method) as response:
                        response.begin()
                        result = _read(response, statuses)
                finally:
                    timer.cancel()
        except (OSError, HTTPException, ValueError, PodmanError) as exc:
            if isinstance(exc, TimeoutError) or time.monotonic() >= deadline:
                raise PodmanError("Libpod request timed out") from None
            if isinstance(exc, PodmanError):
                raise
            raise PodmanError(f"Libpod Unix socket request failed ({type(exc).__name__})") from None
        if time.monotonic() >= deadline:
            raise PodmanError("Libpod request timed out")
        return result

    def hijack(self, path: str, *, json_body: Any, timeout: float | None = None) -> bytes:
        return self.request(
            "POST",
            path,
            json_body=json_body,
            headers={"Connection": "Upgrade", "Upgrade": "tcp"},
            statuses=(101,),
            timeout=timeout,
        ).body
