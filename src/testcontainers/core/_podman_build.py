"""One private image intent per native Compose helper. No registry or caller tags."""

from __future__ import annotations

import hashlib
import io
import json
import re
import secrets
import tarfile
import time
from typing import Any

from testcontainers.core._podman_transport import _MAX_BYTES, PodmanError, PodmanTransport, PodmanUnsupportedError

_ID = re.compile("[a-f0-9]{64}")
_MARKER = "org.testcontainers.python.podman.build"


def validate_recipe(recipe: str) -> str:
    lines = recipe.removesuffix("\n").split("\n")
    base = re.fullmatch(
        r"FROM (docker\.io/library/[a-z0-9]+(?:-[a-z0-9]+)*:[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127})", lines[0]
    )
    if (
        not base
        or len(recipe) > 4096
        or len(lines) != 2
        or not re.fullmatch(r"LABEL [a-z][a-z0-9_-]{0,62}=[a-zA-Z0-9_.-]{1,128}", lines[1])
    ):
        raise PodmanUnsupportedError("Expected a trusted tagged library FROM and one simple LABEL")
    return base[1]


def _archive(recipe: str) -> bytes:
    body = recipe.encode("ascii")
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w", format=tarfile.USTAR_FORMAT) as archive:
        info = tarfile.TarInfo("Dockerfile")
        info.size = len(body)
        archive.addfile(info, io.BytesIO(body))
    return output.getvalue()


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _invalid_constant(value: str) -> None:
    raise ValueError


def _decode(body: bytes) -> dict[str, Any]:
    try:
        result = json.loads(body.decode(), object_pairs_hook=_object, parse_constant=_invalid_constant)
        if isinstance(result, dict):
            return result
    except (ValueError, RecursionError):
        pass
    raise PodmanError("Invalid private image response")


def _output(body: bytes) -> str:
    if len(body) > 262144 or not body.endswith(b"\n"):
        raise PodmanError("Invalid private build stream")
    identity = ""
    for line in body[:-1].split(b"\n"):
        event = _decode(line)
        stream = event.get("stream")
        if len(event) != 1 or not isinstance(stream, str):
            raise PodmanError("Private build failed")
        if _ID.fullmatch(stream.removesuffix("\n")):
            if identity:
                raise PodmanError("Ambiguous private build ID")
            identity = stream.removesuffix("\n")
    if not identity:
        raise PodmanError("Missing private build ID")
    return identity


def _config_blob(body: bytes, uid: str) -> bytes:
    # Parse plain tar headers only. No decompression, links, sparse data,
    # extended headers, path normalization or filesystem extraction.
    offset = 0
    seen: set[str] = set()
    blob = b""
    while offset + 512 <= len(body) <= _MAX_BYTES and len(body) % 512 == 0:
        header = body[offset : offset + 512]
        if not any(header):
            if (
                blob
                and len(body) - offset >= 1024
                and not any(memoryview(body)[offset:])
                and hashlib.sha256(blob).hexdigest() == uid
            ):
                return blob
            break
        try:
            member = tarfile.TarInfo.frombuf(header, "ascii", "strict")
        except (tarfile.HeaderError, ValueError):
            break
        offset += 512
        name, size = member.name, member.size
        if len(seen) >= 128 or name in seen or size < 0 or offset + size > len(body):
            break
        seen.add(name)
        if member.type == tarfile.DIRTYPE and name in ("blobs", "blobs/sha256") and not size:
            continue
        if member.type != tarfile.REGTYPE or not re.fullmatch(
            r"blobs/sha256/[a-f0-9]{64}|index\.json|oci-layout", name
        ):
            break
        if name == f"blobs/sha256/{uid}":
            if not 0 < size <= 256 * 1024:
                break
            blob = body[offset : offset + size]
        offset += (size + 511) // 512 * 512
    raise PodmanError("Cannot verify private build archive")


def _fields(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        fields = {key.casefold(): item for key, item in value.items()}
        if len(fields) == len(value) and "onbuild" not in fields:
            return fields
    raise PodmanError("Cannot verify private build configuration")


def _base_id(api: PodmanTransport, base: str) -> str:
    key = base
    for _ in range(2):
        cached = _decode(api.request("GET", f"/images/{key}/json").body)
        config, uid, tags = cached.get("Config"), cached.get("Id"), cached.get("RepoTags")
        size = cached.get("Size")
        if (
            type(size) is not int
            or not 0 < size <= 96 * 1024 * 1024
            or not isinstance(uid, str)
            or not _ID.fullmatch(uid)
            or (key != base and key != uid)
            or not isinstance(tags, list)
            or base not in tags
            or cached.get("ManifestType") != "application/vnd.oci.image.manifest.v1+json"
            or not isinstance(config, dict)
            or any(k.lower() == "onbuild" for k in (*cached, *config))
        ):
            raise PodmanError("Cannot verify private build base")
        key = uid
    # Buildah decodes Docker fields even from OCI config blobs. Libpod's
    # inspect projection alone cannot exclude inherited instructions.
    archive = api.request("GET", f"/images/{key}/get", query={"format": "oci-archive"})
    raw = _fields(_decode(_config_blob(archive.body, key)))
    _fields(raw.get("config"))
    if "containerconfig" in raw:
        raise PodmanError("Ambiguous private build configuration")
    if "container_config" in raw:
        _fields(raw["container_config"])
    return key


def rejected_create(body: bytes, image: object) -> bool:
    # Libpod 5.4.2 reports ErrImageUnknown before ExecuteCreate only.
    error = _decode(body)
    return (
        isinstance(image, str)
        and type(error.get("response")) is int
        and error
        == {
            "cause": "image not known",
            "message": f"no such image: {image}: image not known",
            "response": 404,
        }
    )


def _absent(api: PodmanTransport, key: str, timeout: float) -> bool:
    reply = api.request("GET", f"/images/{key}/exists", statuses=(204, 404), timeout=timeout)
    # Libpod also maps lookup errors to 404. Only accept its explicit false branch.
    expected = f"failed to find image {key}"
    return reply.status == 404 and _decode(reply.body) == {"cause": expected, "message": expected, "response": 404}


class BuildIntent:
    def __init__(self, api: PodmanTransport, recipe: str, session_label: str, session: str):
        self.api = api
        self.tag = f"localhost/tc-{secrets.token_hex(24)}:private"
        self.labels = {session_label: session, _MARKER: secrets.token_hex(24)}
        self.identity = ""
        self.attempted = False
        self.reported = False
        base = validate_recipe(recipe)
        self.base_id = _base_id(api, base)
        if not _absent(api, self.tag, api.timeout):
            raise PodmanError("Cannot verify private build inputs")
        self.archive = _archive(recipe.replace(base, self.base_id, 1))
        key, value = recipe.splitlines()[1].removeprefix("LABEL ").split("=")
        self.expected = {**self.labels, key: value}

    def submit(self) -> str:
        query = {
            "t": self.tag,
            "dockerfile": '["Dockerfile"]',
            "pullpolicy": "never",
            "networkmode": "NetworkDisabled",
            "nsoptions": '[{"Name":"network","Host":false,"Path":""}]',
            "layers": "false",
            "rm": "true",
            "labels": json.dumps(self.labels),
            "outputformat": "application/vnd.docker.distribution.manifest.v2+json",
        }
        reply = self.api.request(
            "POST", "/build", query=query, data=self.archive, headers={"Content-Type": "application/x-tar"}
        )
        self.identity = _output(reply.body)
        self._confirm(time.monotonic() + 2 * self.api.timeout)
        return self.identity

    def _confirm(self, end: float) -> None:
        key = self.tag
        for _ in range(2):
            reply = self.api.request("GET", f"/images/{key}/json", timeout=_remaining(end))
            image = _decode(reply.body)
            uid, labels = image.get("Id"), image.get("Labels")
            if (
                not isinstance(uid, str)
                or not _ID.fullmatch(uid)
                or uid == self.base_id
                or (self.identity and self.identity != uid)
                or image.get("RepoTags") != [self.tag]
                or not isinstance(labels, dict)
                or not self.expected.items() <= labels.items()
            ):
                raise PodmanError("Cannot verify private build output")
            self.identity = key = uid

    def container_absent(self, key: str, end: float) -> bool:
        reply = self.api.request("GET", f"/containers/{key}/json", statuses=(200, 404), timeout=_remaining(end))
        if reply.status != 404:
            return False
        error = _decode(reply.body)
        return type(error.get("response")) is int and error == {
            "cause": "no such container",
            "message": f'no container with name or ID "{key}" found: no such container',
            "response": 404,
        }

    def remove(self) -> bool:
        end = time.monotonic() + 15
        while time.monotonic() < end:
            try:
                if not self.attempted:
                    self._confirm(end)
                    users = self.api.request(
                        "GET",
                        "/containers/json",
                        timeout=_remaining(end),
                        query={"all": "true", "filters": json.dumps({"ancestor": [self.identity]})},
                    ).json()
                    if users != []:
                        return False
                    # No retry of an unacknowledged mutation, even after a later 404.
                    self.attempted = True
                    report = _decode(
                        self.api.request(
                            "DELETE",
                            "/images/remove",
                            timeout=_remaining(end),
                            query={"images": self.identity, "noprune": "true", "force": "false"},
                        ).body
                    )
                    self.reported = (
                        report.keys() == {"ExitCode", "Errors", "Deleted", "Untagged"}
                        and type(report["ExitCode"]) is int
                        and report["ExitCode"] == 0
                        and report["Errors"] in (None, [])
                        and report["Deleted"] == [self.identity]
                        and report["Untagged"] == [self.tag]
                    )
                if not self.reported:
                    return False
                if all(_absent(self.api, key, _remaining(end)) for key in (self.identity, self.tag)):
                    return True
            except PodmanError:
                if self.attempted and not self.reported:
                    return False
            time.sleep(0.2)
        return False


def _remaining(end: float) -> float:
    remaining = end - time.monotonic()
    if remaining <= 0:
        raise PodmanError("Private image verification timed out")
    return remaining
