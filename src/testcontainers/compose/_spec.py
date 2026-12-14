"""Closed, local subset of Compose. Never construct Python objects from YAML tags."""

from __future__ import annotations

import os
import re
import stat
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml  # type: ignore[import-untyped]

from testcontainers.core._podman_transport import PodmanUnsupportedError

if TYPE_CHECKING:
    from .compose import DockerCompose

_MAX_BYTES = 256 * 1024
_DEFAULTS = ("compose.yaml", "compose.yml", "docker-compose.yaml", "docker-compose.yml")
_IMAGE = re.compile(
    r"(?:[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[1-9][0-9]{0,4})?/)?(?:[a-z0-9]+(?:[._-][a-z0-9]+)*/)*[a-z0-9]+(?:[._-][a-z0-9]+)*(?::[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127})?"
)


@dataclass(frozen=True)
class Service:
    name: str
    image: str
    command: list[str] | None
    ports: tuple[int, ...]
    external: bool


@dataclass(frozen=True)
class Spec:
    services: tuple[Service, ...]
    external: str | None


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise PodmanUnsupportedError(f"Native Compose: {message}")


def _read(compose: DockerCompose) -> str:
    names: Any = compose.compose_file_name
    context = os.fspath(compose.context)
    _require(bool(context), "invalid local YAML file")
    # Strip trailing slashes and dots before O_NOFOLLOW without resolving symlinks or '..'.
    with_context = os.open(Path(context), os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if names is None:
            entries = set(os.listdir(with_context))
            _require(not any(".override." in name for name in entries), "no implicit overrides")
            names = [name for name in _DEFAULTS if name in entries]
        _require(isinstance(names, list) and len(names) == 1, "expected one YAML file")
        name = names[0]
        _require(isinstance(name, str) and bool(re.fullmatch(r"[\w.-]+\.ya?ml", name)), "expected local YAML basename")
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOCTTY, dir_fd=with_context)
        with os.fdopen(fd, "rb") as stream:
            _require(stat.S_ISREG(os.fstat(fd).st_mode), "expected regular file")
            data = stream.read(_MAX_BYTES + 1)
            _require(len(data) <= _MAX_BYTES, "file too large")
            return data.decode("utf-8")
    finally:
        os.close(with_context)


def _decode(node: Any) -> Any:
    if isinstance(node, yaml.MappingNode):
        result: dict[str, Any] = {}
        for key, value in node.value:
            _require(isinstance(key, yaml.ScalarNode) and key.tag == "tag:yaml.org,2002:str", "expected string key")
            _require(key.value not in result, "duplicate mapping key")
            result[key.value] = _decode(value)
        return result
    if isinstance(node, yaml.SequenceNode):
        return [_decode(value) for value in node.value]
    if isinstance(node, yaml.ScalarNode):
        if node.tag == "tag:yaml.org,2002:str":
            _require("$" not in node.value and "\0" not in node.value, "interpolation and NUL unsupported")
            node.value.encode("utf-8")
            return node.value
        if node.tag == "tag:yaml.org,2002:bool" and node.value == "true":
            return True
        if node.tag == "tag:yaml.org,2002:int" and re.fullmatch("[1-9][0-9]{0,4}", node.value):
            return int(node.value)
    raise PodmanUnsupportedError("Native Compose: unsupported YAML value")


def _document(compose: DockerCompose) -> dict[str, Any]:
    try:
        text = _read(compose)
        forbidden = (yaml.AliasToken, yaml.AnchorToken, yaml.TagToken, yaml.DirectiveToken)
        _require(
            not any(isinstance(t, forbidden) for t in yaml.scan(text, Loader=yaml.SafeLoader)), "unsupported YAML token"
        )
        doc = _decode(yaml.compose(text, Loader=yaml.SafeLoader))
    except (OSError, ValueError, OverflowError, RecursionError, yaml.YAMLError) as exc:
        raise PodmanUnsupportedError("Native Compose: invalid local YAML file") from exc
    if not isinstance(doc, dict) or doc.keys() - {"services", "networks"}:
        raise PodmanUnsupportedError("Native Compose: expected services and optional networks only")
    return doc


def _port(value: Any) -> int:
    if isinstance(value, str):
        match = re.fullmatch(r"(?:127\.0\.0\.1:(?:0)?:)?([1-9][0-9]{0,4})(?:/tcp)?", value)
        value = int(match[1]) if match else None
    if type(value) is not int or not 1 <= value <= 65535:
        raise PodmanUnsupportedError("Native Compose: expected dynamic loopback TCP port")
    return value


def _service(name: str, data: Any, network: str | None) -> Service:
    _require(bool(re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", name)), "expected DNS service name")
    _require(
        isinstance(data, dict) and not data.keys() - {"image", "ports", "command", "networks"}, "unsupported service"
    )
    image = data.get("image")
    _require(isinstance(image, str) and len(image) <= 255 and bool(_IMAGE.fullmatch(image)), "expected image reference")
    command = data.get("command")
    if command is not None:
        _require(
            isinstance(command, list) and bool(command) and all(isinstance(s, str) and s for s in command),
            "expected argv",
        )
    ports = data.get("ports", [])
    _require(isinstance(ports, list), "expected ports list")
    targets = tuple(map(_port, ports))
    _require(len(set(targets)) == len(targets), "duplicate port")
    networks = data.get("networks", ["default"])
    external = network is not None and networks == ["default", network]
    _require(networks == ["default"] or external, "expected default then optional external network")
    return Service(name, image, command, targets, external)


def parse(compose: DockerCompose) -> Spec:
    _require(sys.platform == "linux", "native rootless Podman requires Linux")
    for key in ("pull", "build", "keep_volumes", "quiet_pull", "quiet_build"):
        _require(getattr(compose, key) is False, f"unsupported {key}")
    for key in ("profiles", "env_file", "services", "docker_command_path"):
        _require(getattr(compose, key) is None, f"unsupported {key}")
    _require(compose.wait is True, "running readiness is required")
    doc = _document(compose)
    network = external = None
    if "networks" in doc:
        networks = doc["networks"]
        _require(isinstance(networks, dict) and len(networks) == 1, "expected one external network")
        ((network, config),) = networks.items()
        _require(network != "default" and bool(re.fullmatch("[a-z][a-z0-9-]*", network)), "invalid network key")
        _require(
            isinstance(config, dict) and config.keys() == {"external", "name"} and config["external"] is True,
            "expected external: true and name",
        )
        external = config["name"]
        _require(
            isinstance(external, str) and bool(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", external)),
            "invalid network name",
        )
    services: Any = doc.get("services")
    _require(isinstance(services, dict) and bool(services), "expected nonempty services")
    result = tuple(_service(name, value, network) for name, value in services.items())
    _require(network is None or any(s.external for s in result), "unused external network")
    waits: Any = compose._wait_strategies
    if waits is not None:
        _require(
            isinstance(waits, dict)
            and waits.keys() <= services.keys()
            and all(callable(getattr(w, "wait_until_ready", None)) for w in waits.values()),
            "invalid service wait",
        )
    return Spec(result, external)
