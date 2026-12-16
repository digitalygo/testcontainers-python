"""Closed, local subset of Compose. Never construct Python objects from YAML tags."""

from __future__ import annotations

import os
import re
import stat
import sys
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml  # type: ignore[import-untyped]

from testcontainers.core._podman_build import validate_recipe
from testcontainers.core._podman_transport import PodmanUnsupportedError

if TYPE_CHECKING:
    from .compose import DockerCompose

_MAX_BYTES = 256 * 1024
_DEFAULTS = ("compose.yaml", "compose.yml", "docker-compose.yaml", "docker-compose.yml")
_IMAGE = re.compile(
    r"(?:[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[1-9][0-9]{0,4})?/)?(?:[a-z0-9]+(?:[._-][a-z0-9]+)*/)*[a-z0-9]+(?:[._-][a-z0-9]+)*(?::[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127})?"
)


@dataclass(frozen=True)
class Mount:
    source: str
    destination: str
    mode: str


@dataclass(frozen=True)
class Service:
    name: str
    image: str
    command: list[str] | None
    ports: tuple[int, ...]
    external: bool
    mounts: tuple[Mount, ...]
    recipe: str | None = None


@dataclass(frozen=True)
class Spec:
    services: tuple[Service, ...]
    external: str | None
    volumes: tuple[str, ...]


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise PodmanUnsupportedError(f"Native Compose: {message}")


def _read(compose: DockerCompose, stack: ExitStack) -> tuple[str, int]:
    names: Any = compose.compose_file_name
    context = os.fspath(compose.context)
    _require(bool(context), "invalid local YAML file")
    # Strip trailing slashes and dots before O_NOFOLLOW without resolving symlinks or '..'.
    with_context = os.open(Path(context), os.O_DIRECTORY | os.O_NOFOLLOW)
    stack.callback(os.close, with_context)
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
        return data.decode("utf-8"), with_context


def _mount_id(fd: int) -> int:
    info = Path(f"/proc/self/fdinfo/{fd}").read_text()
    match = re.search(r"^mnt_id:\s*([0-9]+)$", info, re.MULTILINE)
    if not match:
        raise PodmanUnsupportedError("Cannot verify build mount")
    return int(match[1])


def _recipe(root: int, value: Any) -> str:
    if isinstance(value, dict):
        _require(value.keys() == {"context"}, "expected only build context")
        value = value["context"]
    _require(
        isinstance(value, str) and bool(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", value)),
        "expected one local subdirectory",
    )
    with ExitStack() as stack:
        directory = os.open(value, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
        stack.callback(os.close, directory)
        mount = _mount_id(root)
        _require(_mount_id(directory) == mount, "build context crosses mount")
        with os.scandir(directory) as entries:
            entry = next(entries, None)
            if entry is None or entry.name != "Dockerfile" or next(entries, None) is not None:
                raise PodmanUnsupportedError("Expected only a build recipe")
        # Pin before testing type. Never open devices or FIFOs for reading.
        fd = os.open(entry.name, os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
        stack.callback(os.close, fd)
        facts = os.fstat(fd)
        _require(
            _mount_id(fd) == mount and stat.S_ISREG(facts.st_mode) and facts.st_nlink == 1 and facts.st_size <= 4096,
            "invalid build recipe",
        )
        with open(f"/proc/self/fd/{fd}", "rb") as stream:
            data = stream.read(4097)
        _require(len(data) == facts.st_size, "build recipe changed")
        return data.decode("ascii")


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


def _document(text: str) -> dict[str, Any]:
    try:
        forbidden = (yaml.AliasToken, yaml.AnchorToken, yaml.TagToken, yaml.DirectiveToken)
        _require(
            not any(isinstance(t, forbidden) for t in yaml.scan(text, Loader=yaml.SafeLoader)), "unsupported YAML token"
        )
        doc = _decode(yaml.compose(text, Loader=yaml.SafeLoader))
    except (OSError, ValueError, OverflowError, RecursionError, yaml.YAMLError) as exc:
        raise PodmanUnsupportedError("Native Compose: invalid local YAML file") from exc
    if not isinstance(doc, dict) or doc.keys() - {"services", "networks", "volumes"}:
        raise PodmanUnsupportedError("Native Compose: expected services and optional networks or volumes")
    return doc


def _port(value: Any) -> int:
    if isinstance(value, str):
        match = re.fullmatch(r"(?:127\.0\.0\.1:(?:0)?:)?([1-9][0-9]{0,4})(?:/tcp)?", value)
        value = int(match[1]) if match else None
    if type(value) is not int or not 1 <= value <= 65535:
        raise PodmanUnsupportedError("Native Compose: expected dynamic loopback TCP port")
    return value


def _mounts(entries: Any, volumes: tuple[str, ...]) -> tuple[Mount, ...]:
    _require(isinstance(entries, list) and 0 < len(entries) <= len(volumes), "expected declared volume mounts")
    mounts: list[Mount] = []
    for value in entries:
        _require(isinstance(value, str), "expected short volume syntax")
        source, _, target = value.partition(":")
        destination, separator, mode = target.partition(":")
        _require(source in volumes and (not separator or mode in ("ro", "rw")), "invalid volume source or mode")
        _require(
            len(destination) < 4096 and bool(re.fullmatch(r"(?:/[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254})+", destination)),
            "expected canonical absolute mount destination",
        )
        for previous in mounts:
            _require(previous.source != source, "duplicate volume source")
            _require(
                not (destination + "/").startswith(previous.destination + "/")
                and not (previous.destination + "/").startswith(destination + "/"),
                "overlapping volume destinations",
            )
        mounts.append(Mount(source, destination, mode or "rw"))
    return tuple(mounts)


def _service(name: str, data: Any, network: str | None, volumes: tuple[str, ...], root: int) -> Service:
    _require(bool(re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", name)), "expected DNS service name")
    _require(
        isinstance(data, dict) and not data.keys() - {"image", "build", "ports", "command", "networks", "volumes"},
        "unsupported service",
    )
    recipe = None
    image: Any
    if "build" in data:
        _require("image" not in data, "image and build cannot be combined")
        recipe = _recipe(root, data["build"])
        image = validate_recipe(recipe)
    else:
        image = data.get("image")
    _require(isinstance(image, str) and len(image) <= 255 and bool(_IMAGE.fullmatch(image)), "expected image reference")
    registry, slash, _ = image.partition("/")
    if slash and ":" in registry:
        _require(int(registry.split(":")[1]) <= 65535, "invalid registry port")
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
    mounts = _mounts(data["volumes"], volumes) if "volumes" in data else ()
    return Service(name, image, command, targets, external, mounts, recipe)


def parse(compose: DockerCompose) -> Spec:
    _require(sys.platform == "linux", "native rootless Podman requires Linux")
    _require(type(compose.pull) is bool, "expected boolean pull")
    _require(type(compose.build) is bool, "expected boolean build")
    for key in ("keep_volumes", "quiet_pull", "quiet_build"):
        _require(getattr(compose, key) is False, f"unsupported {key}")
    for key in ("profiles", "env_file", "services", "docker_command_path"):
        _require(getattr(compose, key) is None, f"unsupported {key}")
    _require(compose.wait is True, "running readiness is required")
    with ExitStack() as stack:
        try:
            text, root = _read(compose, stack)
            return _spec(compose, _document(text), root)
        except (OSError, ValueError, OverflowError):
            raise PodmanUnsupportedError("Native Compose: invalid local YAML file or build context") from None


def _spec(compose: DockerCompose, doc: dict[str, Any], root: int) -> Spec:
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
    declarations = doc.get("volumes", {})
    _require(
        isinstance(declarations, dict) and ("volumes" not in doc or 0 < len(declarations) <= 32), "invalid volumes"
    )
    for name, config in declarations.items():
        _require(name != "default" and bool(re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", name)), "invalid volume key")
        _require(config == {}, "expected empty managed volume declaration")
    volumes = tuple(declarations)
    builds = sum(isinstance(value, dict) and "build" in value for value in services.values())
    _require(builds <= 1 and (builds == 1 or not compose.build), "expected one build service")
    _require(not (builds and compose.pull), "private builds require cached images")
    result = tuple(_service(name, value, network, volumes, root) for name, value in services.items())
    _require({mount.source for service in result for mount in service.mounts} == declarations.keys(), "unused volume")
    _require(network is None or any(s.external for s in result), "unused external network")
    waits: Any = compose._wait_strategies
    if waits is not None:
        _require(
            isinstance(waits, dict)
            and waits.keys() <= services.keys()
            and all(callable(getattr(w, "wait_until_ready", None)) for w in waits.values()),
            "invalid service wait",
        )
    return Spec(result, external, volumes)
