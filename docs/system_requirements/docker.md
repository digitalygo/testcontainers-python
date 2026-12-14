# Supported Docker environments

## Overview

By default, Testcontainers requires a Docker API-compatible container runtime.
On Linux, you can instead select [native rootless Podman](#native-rootless-podman).
During development, Testcontainers is actively tested against recent versions of Docker on Linux, as well as against Docker Desktop on Mac and Windows.
These Docker environments are automatically detected and used by Testcontainers without any additional configuration being necessary.

It is possible to configure Testcontainers to work with alternative container runtimes (see further down for specific runtimes, or [Docker host detection](../features/configuration.md#docker-host-detection) for general configuration mechanisms).
Alternative container runtimes are not actively tested in the main development workflow, so not all Testcontainers features might be available and additional manual configuration might be necessary.

If you have further questions about configuration details for your setup or whether it supports running Testcontainers-based tests,
please contact the Testcontainers team and other users from the Testcontainers community on [Slack](https://slack.testcontainers.org/).

## Podman

### Native rootless Podman

Set the provider before constructing a container, network or image. The rootless Podman API socket must already be available to your Linux user.

```bash
export TESTCONTAINERS_PROVIDER=podman
```

The SDK uses `CONTAINER_HOST` if set. It must be a local `unix:///absolute/path` URL. Otherwise the socket is `$XDG_RUNTIME_DIR/podman/podman.sock`, or `/run/user/<euid>/podman/podman.sock` when `XDG_RUNTIME_DIR` is unset. The SDK requires Linux rootless Podman and Libpod API versions from 5.4.2 up to, but not including, 6. It fails instead of falling back to Docker. Live verification used 5.4.2 with SELinux disabled. Other versions and SELinux enforcement remain unverified.

```python
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

web = DockerContainer("docker.io/library/nginx:alpine").with_exposed_ports(80)
with web.waiting_for(HttpWaitStrategy(80)):
    print(web.get_container_host_ip(), web.get_exposed_port(80))
```

The public classes keep their names. Native mode uses Libpod directly, without `DOCKER_HOST`, a CLI or Ryuk. Published ports default to `127.0.0.1`. Cached images are used first. Pulls use the service's registry credentials by default. For a fully qualified image you can set `REGISTRY_AUTH_FILE` to a JSON file with an inline `auths` entry for the registry host. Client-side credential helpers and repository-specific credentials are unsupported. Do not put credentials in the image name.

Use `Network()` and `with_managed_volume(container_path, mode="rw")` for session-owned resources. The volume destination must be absolute. Use `"ro"` for read-only access. The method is native-only. It does not change module storage defaults.

```python
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network

with Network() as network:
    app = DockerContainer("docker.io/library/alpine:3.23").with_network(network)
    with app.with_managed_volume("/data").with_command(["sleep", "60"]):
        assert app.exec(["touch", "/data/marker"]).exit_code == 0
```

A local helper per process and socket generates a `tc-` name with a fresh ULID for each managed network and volume attempt. Read the actual network name after `create()` or context entry. The helper records the name and secret ownership labels in memory before sending the create request. It retries once with a new ULID only after confirming a name collision. An uncertain reply fails the request and leaves the original record for verification and cleanup. Context exit removes the container and managed network promptly when possible. Managed volumes last until session cleanup, including after a crash.

Assigning `network.name` before creation makes the network caller-owned. Creation still requires an unused name. Neither context exit nor `remove()` deletes it. Attach to an existing network with `with_kwargs(network="existing-network")`. `with_volume_mapping("existing-data", "/data", "rw")` attaches a named volume, creating it if absent. In both cases the caller owns the named volume, even if creation fails after the daemon commits it. The SDK never adopts it. Image `VOLUME` declarations do not create implicit anonymous volumes. Pulled and built images stay in the local cache.

The creator's helper first retries cleanup for up to 15 seconds per resource type, in order: containers, networks, then volumes. For remaining networks and volumes it waits five seconds between polling rounds, without holding the volume lock. Each verified attachment to a container managed by another native Python session renews that resource's 15-second retry window. The helper can outlive the creator indefinitely while the attachment remains verifiable. After the last detach it checks ownership again before removing the resource without force. Probes allow three seconds each for resource inspection, filtered listing and the batch of container inspections. Slow calls and other pending resources can delay a round.

Cleanup can leave resources behind if the helper dies, the service stays unreachable, an unmanaged container keeps a resource busy, or an operation or verification exceeds the retry window. Keep the rootless socket and any proxy available until cleanup finishes.

Named volumes require a stable, local runtime directory owned by the effective UID with mode `0700`. Helpers use `/run/user/<euid>` regardless of socket aliases. Only if that path is missing do they use an absolute `XDG_RUNTIME_DIR`. No path component may be a symlink. Ancestors must belong to root or the effective UID and must not allow group or other writes. There is no shared temporary directory fallback.

All helpers must see the same directory and mount throughout creation and cleanup, including across namespaces. They take a bounded exclusive `flock` on `testcontainers.libpod.volumes.lock` for volume creation, attachment and removal. This empty, single-link regular file (mode `0600`) holds no session data. The lock releases on close, but the file stays until the runtime directory is removed. Do not remove or replace it while helpers may run. If validation or locking fails, the operation stops and cleanup may leave volumes behind.

Trust the socket owner and any proxy. The SDK checks the connected peer's effective UID, not what a same-user proxy forwards to. Libpod cannot atomically check and delete a named volume or network. The coordination model covers simultaneous SDK jobs under one user. It does not cover deliberate external deletion and recreation with copied generated names or labels.

Native mode supports `DockerContainer` waits, logs, non-interactive exec, file copies, absolute bind paths, named volumes and bridge networks with aliases. The transport buffers responses up to 64 MiB with a 30-second default timeout. Use `docker_client_kw={"timeout": 120}` for longer operations.

- `DockerImage` requires `clean_up=False`, no tag, and a dedicated directory containing only a regular `Dockerfile` or `Containerfile` up to 4 MiB. No recursive project upload or automatic image deletion occurs.
- `DockerCompose` runs a bounded native Compose subset directly over Libpod when `TESTCONTAINERS_PROVIDER=podman` is set on Linux rootless Podman, without switching to a Compose CLI or a Docker client. It supports one local YAML file (`compose.yaml`, `compose.yml`, `docker-compose.yaml`, `docker-compose.yml`, or a single `compose_file_name` basename, with no implicit `.override.` files), `pull=False` (cache-only default) or `pull=True` (pulls missing images over Libpod after preflight checks pass, retains the local image cache including on later failures, and keeps the registry auth semantics above without forwarding app or `env_file` secrets), `command` (argv list), dynamic `127.0.0.1` TCP `ports`, a per-project private bridge network with DNS aliases, optional attachment to one existing external bridge network verified by identity, project-private managed volumes declared as `volumes: {data: {}}` and mounted as `data:/absolute/path[:rw|ro]` (shared within the project, backed by private SDK-generated ULID volumes per project, always cleaned on teardown or bounded crash cleanup when possible with no retention), and `waiting_for(...)` service wait strategies. It intentionally rejects external or caller-specified volumes (since Podman's auto-create-on-missing behavior can violate borrow-only semantics) and bind mounts, and does not support `build` or `quiet_build` (since the existing `DockerImage` primitive cannot verify ownership/private output and a Compose build context). It also does not support `keep_volumes`, `quiet_pull`, `profiles`, `env_file`, `services`, `docker_command_path`, `wait=False`, multiple or merged Compose files, variable interpolation, `get_logs()`, `exec_in_container()`, `get_config()`, `get_container_info()` (Docker inspect), `stop(down=False)`, or CLI command inspection; all unsupported options raise `PodmanUnsupportedError`. See [Docker Compose: native rootless Podman](../features/docker_compose.md#native-rootless-podman).
- Reuse labels, arbitrary Docker SDK methods, privileged container creation, device requests and unsupported Docker options raise `PodmanUnsupportedError`. Community modules that rely on these features need the compatibility mode below. Native compatibility across all community modules remains unverified.

### Docker-compatible Podman

Leave `TESTCONTAINERS_PROVIDER` unset and configure `DOCKER_HOST` to use the [Podman](https://podman.io/) Docker-compatible API instead.

Testcontainers auto-detects Podman from the daemon's `version` response and adapts a few behaviors (compose binary selection, port-binding parsing) accordingly.

#### Linux (rootless)

```bash
systemctl --user start podman.socket
export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
```

#### Linux (rootful)

```bash
sudo systemctl start podman.socket
export DOCKER_HOST="unix:///run/podman/podman.sock"
```

#### macOS

```bash
export DOCKER_HOST="unix://$(podman machine inspect --format '{% raw %}{{.ConnectionInfo.PodmanSocket.Path}}{% endraw %}')"
```

You can also persist this in `~/.testcontainers.properties` as `docker.host=...`, or use a Docker context (`docker context use my-podman`).

### Docker Compose with Docker-compatible Podman

`DockerCompose` prefers `docker` if it is on `PATH` (e.g. via the `podman-docker` shim). Otherwise, when Podman is detected, it falls back to the `podman` binary. You can always override the binary explicitly:

```python
DockerCompose(".", docker_command_path="podman")
```

Note that Podman does not support host port ranges (`published: "5000-5999"`) in compose files.
