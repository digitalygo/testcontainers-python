"""One request per connection. Never record headers, queries or bodies."""

from __future__ import annotations

import http.client
import json
import re
import socket
import socketserver
import struct
import threading
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from urllib.parse import parse_qs, unquote

PREFIX = "/v5.4.2/libpod/"


class Recorder(socketserver.ThreadingUnixStreamServer):
    def __init__(self, path: Path, upstream: str):
        self.upstream = upstream
        self.routes: list[tuple[int, str, str]] = []
        self.rejected: list[str] = []
        self.created: dict[tuple[str, str], dict[str, str]] = {}
        self.volume_birth: dict[str, str] = {}
        self.private_builds = False
        self.hold_build = threading.Event()
        self.release_build = threading.Event()
        self.committed = threading.Event()
        self.removed_images: list[str] = []
        super().__init__(str(path), Handler)

    def handle_error(self, request: socket.socket | tuple[bytes, socket.socket], client_address: object) -> None:
        self.rejected.append("recorder handler failed")
        super().handle_error(request, client_address)


class Handler(socketserver.StreamRequestHandler):
    server: Recorder
    timeout = 60

    def check_build(self, pid: int, method: str, path: str, target: bytes, headers: http.client.HTTPMessage) -> None:
        assert not any("auth" in k.lower() for k in headers)
        assert not path.endswith(("/pull", "/exec", "/prune"))
        query = parse_qs(target.decode().partition("?")[2], keep_blank_values=True)
        if path.endswith("/get"):
            assert method == "GET"
            assert query == {"format": ["oci-archive"]}
            assert re.fullmatch(r"images/[a-f0-9]{64}/get", path.removeprefix(PREFIX))
            assert (pid, "GET", path.removeprefix(PREFIX).removesuffix("get") + "json") in self.server.routes
        if path == PREFIX + "build":
            assert any(p == pid and route.endswith("/get") for p, _, route in self.server.routes)
            assert query["nsoptions"] == ['[{"Name":"network","Host":false,"Path":""}]']
            assert query["pullpolicy"] == ["never"]
            assert query["networkmode"] == ["NetworkDisabled"]
            assert set(query) == {
                "pullpolicy",
                "networkmode",
                "nsoptions",
                "dockerfile",
                "layers",
                "rm",
                "labels",
                "outputformat",
                "t",
            }
        if method == "DELETE" and path.startswith(PREFIX + "images/"):
            (uid,) = query.pop("images")
            assert re.fullmatch("[a-f0-9]{64}", uid)
            assert query == {"noprune": ["true"], "force": ["false"]}
            assert path == PREFIX + "images/remove"
            assert (pid, "GET", f"images/{uid}/json") in self.server.routes
            self.server.removed_images.append(uid)

    def handle(self) -> None:
        raw = self.connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        pid, _, _ = struct.unpack("3i", raw)
        line = self.rfile.readline(65537)
        if not line:
            return
        match = re.fullmatch(rb"(GET|HEAD|PUT|POST|DELETE) (\S+) HTTP/1\.[01]\r\n", line)
        path = unquote(match[2].split(b"?")[0]) if match else ""
        if not match or not match[2].startswith(PREFIX.encode()) or ".." in path.split("/") or "%" in path:
            self.server.rejected.append(f"pid={pid} non-native or malformed route")
            self.wfile.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            return
        method = match[1].decode()
        self.server.routes.append((pid, method, path.removeprefix(PREFIX)))
        headers = http.client.parse_headers(self.rfile)
        # Do not tunnel arbitrary bytes after a valid first request. The SDK sends
        # fixed-length bodies. Exec output is hijacked, but never takes stdin here.
        length = headers.get("Content-Length", "0")
        if (
            headers.get_all("Transfer-Encoding")
            or not length.isdecimal()
            or len(headers.get_all("Content-Length", [])) > 1
        ):
            self.server.rejected.append(f"pid={pid} unsupported request framing")
            return
        body = self.rfile.read(int(length))
        assert len(body) == int(length)
        if method == "POST" and path.removeprefix(PREFIX) in ("containers/create", "volumes/create", "networks/create"):
            request = {key.lower(): value for key, value in json.loads(body).items()}
            self.server.created[path.split("/")[-2], request["name"]] = request["labels"]
        if self.server.private_builds:
            self.check_build(pid, method, path, match[2], headers)
        if not headers.get("Upgrade"):
            del headers["Connection"]
            headers["Connection"] = "close"
        with socket.socket(socket.AF_UNIX) as daemon:
            daemon.settimeout(self.timeout)
            daemon.connect(self.server.upstream)
            daemon.sendall(
                line
                + b"".join(f"{key}: {value}\r\n".encode("latin1") for key, value in headers.items())
                + b"\r\n"
                + body
            )
            if path == PREFIX + "build" and self.server.hold_build.is_set():
                # Withhold the HTTP acknowledgement after the engine completed.
                with suppress(ConnectionResetError):
                    while daemon.recv(65536):
                        pass
                self.server.committed.set()
                assert self.server.release_build.wait(20)
                return
            # Buildah can reset the socket after sending the final chunk. The
            # consumer still validates HTTP framing and the full response.
            with suppress(ConnectionResetError):
                while chunk := daemon.recv(65536):
                    self.wfile.write(chunk)


@contextmanager
def recording(path: Path, upstream: str) -> Iterator[Recorder]:
    with Recorder(path, upstream) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()
            path.unlink()
            for pid, method, route in server.routes:
                print(f"pid={pid} {method} {PREFIX}{route}")
            assert not server.rejected, server.rejected
