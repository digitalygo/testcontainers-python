from __future__ import annotations

import json
import os
import socket
import struct
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import parse_headers
from pathlib import Path

import pytest

from testcontainers.core import _podman_transport as transport
from testcontainers.core._podman_transport import PodmanError, PodmanTransport, PodmanUnsupportedError

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux rootless Podman only")


def response(body: bytes, headers: bytes = b"") -> bytes:
    return b"HTTP/1.1 200 OK\r\n" + headers + b"Content-Length: %d\r\n\r\n" % len(body) + body


@contextmanager
def server(tmp_path: Path, *replies: bytes, trickle: bool = False) -> Iterator[list[bytes]]:
    requests: list[bytes] = []

    def serve() -> None:
        for reply in replies:
            with listener.accept()[0] as peer, peer.makefile("rb") as stream:
                peer.settimeout(2)
                line = stream.readline()
                if not line:
                    requests.append(b"")
                    return
                headers = parse_headers(stream)
                body = stream.read(int(headers.get("Content-Length", 0)))
                requests.append(line + headers.as_bytes() + body)
                try:
                    if trickle:
                        for byte in reply:
                            peer.sendall(bytes([byte]))
                            time.sleep(0.02)
                    else:
                        peer.sendall(reply)
                except BrokenPipeError:
                    return

    with ThreadPoolExecutor(1) as pool, socket.socket(socket.AF_UNIX) as listener:
        listener.settimeout(2)
        listener.bind(str(tmp_path / "podman.sock"))
        listener.listen()
        worker = pool.submit(serve)
        yield requests
        worker.result(timeout=3)


@pytest.fixture
def client(tmp_path: Path) -> PodmanTransport:
    return PodmanTransport(str(tmp_path / "podman.sock"), timeout=1)


def test_socket_resolution(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("DOCKER_HOST", "tcp://invalid:1234")
    monkeypatch.delenv("CONTAINER_HOST", raising=False)
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    assert PodmanTransport().socket_path == f"/run/user/{os.geteuid()}/podman/podman.sock"
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    assert PodmanTransport().socket_path == str(tmp_path / "podman/podman.sock")
    monkeypatch.setenv("CONTAINER_HOST", "unix:///run/selected.sock")
    assert PodmanTransport().socket_path == "/run/selected.sock"
    monkeypatch.setattr(sys, "platform", "darwin")
    with pytest.raises(PodmanUnsupportedError, match="Linux"):
        PodmanTransport()


@pytest.mark.parametrize(
    "host",
    [
        "",
        "unix://",
        "unix:/sock",
        "unix://host/s",
        "tcp://secret",
        "unix:////s",
        "unix:///s?",
        "unix:///s#secret",
        "unix:///s\n",
        "unix:///s%00",
    ],
)
def test_explicit_host_never_falls_back(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    monkeypatch.setenv("CONTAINER_HOST", host)
    with pytest.raises(PodmanError, match="CONTAINER_HOST") as error:
        PodmanTransport()
    assert "secret" not in str(error.value)


@pytest.mark.parametrize(
    "path",
    [
        "http://host",
        "//host",
        "/../info",
        "/%2e%2E/foo",
        "/foo%2F..%2fbar",
        "/foo?secret",
        "/foo#bar",
        "/foo\r\n",
        "/a\\b",
    ],
)
def test_route_must_stay_inside_libpod(client: PodmanTransport, path: str) -> None:
    with pytest.raises(PodmanError, match="path"):
        client.request("GET", path)


def test_request_and_chunked_response(client: PodmanTransport, tmp_path: Path) -> None:
    with server(
        tmp_path, b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nX-id: abc\r\n\r\n2\r\n{}\r\n0\r\n\r\n"
    ) as requests:
        result = client.request(
            "POST", "/containers/create", json_body={"name": "x"}, query={"q": ["a&b", "c"]}, statuses=(201,)
        )
    assert requests[0].startswith(b"POST /v5.4.2/libpod/containers/create?q=a%26b&q=c HTTP/1.1\r\n")
    assert b"Content-Type: application/json" in requests[0]
    assert json.loads(requests[0].split(b"\n\n")[1]) == {"name": "x"}
    assert result.status == 201
    assert result.headers["X-ID"] == "abc"
    assert result.json() == {}


@pytest.mark.parametrize("failure", ["mismatch", "unavailable", "truncated"])
def test_recheck_peer_before_sending(
    client: PodmanTransport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    def credentials(sock: socket.socket, level: int, option: int, size: int) -> bytes:
        assert (level, option, size) == (socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        if failure == "unavailable":
            raise OSError("secret")
        if failure == "truncated":
            return b"short"
        return struct.pack("iII", os.getpid(), os.geteuid() ^ 1, os.getegid())

    with server(tmp_path, response(b"OK"), response(b"")) as requests:
        assert client.request("GET", "/_ping").body == b"OK"
        monkeypatch.setattr(socket.socket, "getsockopt", credentials)
        diagnostic = "peer UID mismatch" if failure == "mismatch" else "read Podman socket peer credentials"
        with pytest.raises(PodmanError, match=diagnostic) as error:
            client.request("POST", "/build", data=b"secret", headers={"X-Registry-Auth": "secret"})
    assert requests[1] == b""
    assert "secret" not in str(error.value)
    assert client.socket_path not in str(error.value)


def test_raw_request(client: PodmanTransport, tmp_path: Path) -> None:
    with server(tmp_path, response(b"secret")) as requests:
        result = client.request("PUT", "/archive", data=b"raw", headers={"Content-Type": "application/x-tar"})
    assert requests[0].endswith(b"\n\nraw")
    with pytest.raises(PodmanError, match="JSON") as error:
        result.json()
    assert "secret" not in str(error.value)


def test_hijacked_frames_are_not_lost(client: PodmanTransport, tmp_path: Path) -> None:
    frames = b"\x01\0\0\0\0\0\0\x03out\x02\0\0\0\0\0\0\x03err"
    with server(
        tmp_path, b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n" + frames
    ) as requests:
        assert client.hijack("/exec/id/start", json_body={"Detach": False}) == frames
    assert requests[0].startswith(b"POST /v5.4.2/libpod/exec/id/start ")
    assert b"Connection: Upgrade" in requests[0]
    assert b"Upgrade: tcp" in requests[0]


@pytest.mark.parametrize("status", [302, 404, 500])
def test_status_errors_redact_body_and_url(client: PodmanTransport, tmp_path: Path, status: int) -> None:
    with server(tmp_path, b"HTTP/1.1 %d secret\r\nLocation: /version\r\n\r\nsecret" % status) as requests:
        with pytest.raises(PodmanError, match=str(status)) as error:
            client.request("GET", "/secret", query={"q": "secret"})
    assert error.value.status == status
    assert "secret" not in str(error.value)
    assert len(requests) == 1


def test_read_deadline_is_not_an_idle_timeout(client: PodmanTransport, tmp_path: Path) -> None:
    with server(tmp_path, response(b"slow"), trickle=True):
        start = time.monotonic()
        with pytest.raises(PodmanError, match="timed out"):
            client.request("GET", "/info", timeout=0.1)
        assert time.monotonic() - start < 0.7


@pytest.mark.parametrize(
    "reply",
    [
        b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\na",
        b"secret\r\n",
        response(b"12345"),
        b"HTTP/1.1 200 OK\r\n\r\n12345",
    ],
)
def test_invalid_or_oversized_response(
    client: PodmanTransport, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reply: bytes
) -> None:
    monkeypatch.setattr(transport, "_MAX_BYTES", 4)
    with server(tmp_path, reply), pytest.raises(PodmanError) as error:
        client.request("GET", "/info")
    assert "secret" not in str(error.value)


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_invalid_timeout(client: PodmanTransport, timeout: float) -> None:
    with pytest.raises(PodmanError, match="timeout"):
        client.request("GET", "/info", timeout=timeout)


def test_prevent_request_override(client: PodmanTransport, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(PodmanError, match="method"):
        client.request("GET /version", "/info")
    with pytest.raises(PodmanError, match="header"):
        client.request("POST", "/info", headers={"content-length": "0"}, data=b"bytes")
    with pytest.raises(PodmanError, match="either"):
        client.request("POST", "/info", json_body={}, data=b"bytes")
    monkeypatch.setattr(transport, "_MAX_BYTES", 4)
    with pytest.raises(PodmanError, match="size"):
        client.request("POST", "/info", data=b"bytes")


def test_missing_socket(client: PodmanTransport) -> None:
    with pytest.raises(PodmanError, match="socket") as error:
        client.verify()
    assert error.value.status is None


@pytest.mark.parametrize(
    "version,os_name,rootless",
    [
        ("5.4.2", "linux", True),
        ("5.4.1", "linux", True),
        ("5.4.2", "linux", "true"),
        ("5.4.2", "linux", False),
        ("5.4.2", "freebsd", True),
        ("invalid", "linux", True),
    ],
)
def test_verify_native_server(
    client: PodmanTransport, tmp_path: Path, version: str, os_name: str, rootless: object
) -> None:
    info = {
        "host": {"os": os_name, "security": {"rootless": rootless}},
        "version": {"APIVersion": version, "Version": version},
    }
    with server(
        tmp_path, response(b"OK", b"Libpod-API-Version: 5.4.2\r\n"), response(json.dumps(info).encode())
    ) as requests:
        if version == "5.4.2" and os_name == "linux" and rootless is True:
            assert client.verify() == info
        else:
            with pytest.raises(PodmanUnsupportedError):
                client.verify()
    assert [r.split()[1] for r in requests] == [b"/v5.4.2/libpod/_ping", b"/v5.4.2/libpod/info"]


@pytest.mark.parametrize("ping_ok", [False, True])
def test_native_validation_http_error(client: PodmanTransport, tmp_path: Path, ping_ok: bool) -> None:
    replies = [response(b"OK", b"Libpod-API-Version: 5.4.2\r\n")] if ping_ok else []
    with server(tmp_path, *replies, b"HTTP/1.1 404 secret\r\n\r\nsecret"):
        with pytest.raises(PodmanUnsupportedError, match=r"native Podman validation.*HTTP 404") as error:
            client.verify()
    assert error.value.status == 404
    assert "secret" not in str(error.value)


def test_reject_compat_ping(client: PodmanTransport, tmp_path: Path) -> None:
    with server(tmp_path, response(b"OK", b"API-Version: 1.41\r\n")), pytest.raises(PodmanUnsupportedError):
        client.verify()
