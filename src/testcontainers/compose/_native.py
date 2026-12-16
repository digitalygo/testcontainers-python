"""One native project owns one private lease, never the default process session."""

from __future__ import annotations

import os
from typing import Any

from testcontainers.core import _podman as podman
from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError
from testcontainers.core.exceptions import ContainerIsNotRunning

from ._spec import Service, parse
from .compose import ComposeContainer, DockerCompose, PublishedPortModel


def _network(data: Any, name: str, *, dns: bool = False) -> str:
    if not isinstance(data, dict) or data.get("name") != name or data.get("driver") != "bridge":
        raise PodmanError("Cannot verify Compose bridge network")
    if dns and data.get("dns_enabled") is not True:
        raise PodmanError("Compose network requires DNS")
    return podman._id(data.get("id"))


def _borrow(client: podman.PodmanClient, name: str) -> str:
    def lookup(key: str) -> str:
        return _network(client.transport.request("GET", f"/networks/{key}/json").json(), name)

    identity = lookup(name)
    if lookup(identity) != identity:
        raise PodmanError("External network identity changed")
    return identity


def _images(client: podman.PodmanClient, services: tuple[Service, ...], pull: bool) -> None:
    images = dict.fromkeys(s.image for s in services)
    missing = [image for image in images if not client._image_exists(image)]
    if missing and not pull:
        raise PodmanError("Native Compose requires locally cached images")
    # Validate all local credentials before the first pull can change the cache.
    pending = [(image, podman._auth(image)) for image in missing]
    for image, headers in pending:
        client._pull_image(image, headers, verify_pull=True)


class _LoopbackPort(PublishedPortModel):
    def normalize(self) -> PublishedPortModel:
        return self


def _publishers(service: Service, attrs: dict[str, Any]) -> list[PublishedPortModel]:
    ports = attrs["NetworkSettings"].get("Ports") or {}
    result: list[PublishedPortModel] = []
    for target in service.ports:
        bindings = ports.get(f"{target}/tcp")
        if not isinstance(bindings, list) or len(bindings) != 1 or bindings[0].get("HostIp") != "127.0.0.1":
            raise PodmanError("Expected one loopback TCP binding")
        port = bindings[0].get("HostPort")
        if not isinstance(port, str) or not port.isdecimal() or not 1 <= int(port) <= 65535:
            raise PodmanError("Invalid published port")
        result.append(_LoopbackPort("127.0.0.1", target, int(port), "tcp"))
    return result


class Project:
    def __init__(self) -> None:
        self.owner = os.getpid()
        self.session: life._ProjectSession | None = None
        self.containers: dict[str, tuple[Service, podman.PodmanContainer]] = {}
        self.name = life._new_name()

    def _check_owner(self) -> None:
        if self.owner != os.getpid():
            raise PodmanError("Cannot use an inherited Compose project")

    def start(self, compose: DockerCompose) -> None:
        spec = parse(compose)
        client = podman.PodmanClient()
        transport = client.transport
        external = _borrow(client, spec.external) if spec.external else None
        _images(client, spec.services, compose.pull)
        self.session = life.project_session(transport)
        images = {
            s.name: podman._id(self.session.create("build", None, {"recipe": s.recipe}).get("Id"))
            for s in spec.services
            if s.recipe
        }
        default = self.session.create("network", None, {"driver": "bridge", "dns_enabled": True})
        network_id = _network(default, default["name"], dns=True)
        volumes = {key: self.session.create("volume", None, {})["Name"] for key in spec.volumes}
        for service in spec.services:
            networks = {default["name"]: {"aliases": [service.name]}}
            expected = {default["name"]: network_id}
            if service.external and spec.external and external:
                if _borrow(client, spec.external) != external:
                    raise PodmanError("External network identity changed")
                networks[external] = {}
                expected[spec.external] = external
            payload: dict[str, Any] = {
                "image": images.get(service.name, service.image),
                "image_volume_mode": "ignore",
                "volumes": [
                    {"Name": volumes[m.source], "Dest": m.destination, "Options": [m.mode]} for m in service.mounts
                ],
                "netns": {"nsmode": "bridge"},
                "networks": networks,
                "portmappings": podman._ports({str(p): None for p in service.ports}),
            }
            if service.command:
                payload["command"] = service.command
            name = life._new_name()
            result = self.session.create("container", name, payload)
            container = podman.PodmanContainer(transport, podman._id(result.get("Id")), name)
            self.containers[service.name] = (service, container)
            if service.recipe and client.inspect(container.id).get("Image") != images[service.name]:
                raise PodmanError("Unexpected Compose build image")
            container.start()
            attached = container.attrs["NetworkSettings"]["Networks"]
            if {n: v["NetworkID"] for n, v in attached.items()} != expected:
                raise PodmanError("Unexpected Compose network attachment")
        for name, strategy in (compose._wait_strategies or {}).items():
            strategy.wait_until_ready(compose.get_container(name))
        if len(compose.get_containers()) != len(spec.services):
            raise ContainerIsNotRunning("Not all Compose services are running")

    def snapshots(self, compose: DockerCompose, include_all: bool) -> list[ComposeContainer]:
        self._check_owner()
        result = []
        for service, container in self.containers.values():
            container.reload()
            running = container.status == "running"
            if not running and not include_all:
                continue
            item = ComposeContainer(
                ID=container.id, Name=container.name, Service=service.name, Project=self.name, State=container.status
            )
            item._docker_compose = compose
            if running:
                item.Publishers = _publishers(service, container.attrs)
            result.append(item)
        return result

    def close(self) -> None:
        self._check_owner()
        if self.session is not None:
            self.session.close()
        self.containers.clear()
