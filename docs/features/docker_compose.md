# Docker Compose Support

Testcontainers-Python provides support for running Docker Compose environments in your tests. This is useful when you need to test against multiple containers that work together.

## Basic Usage

The simplest way to use Docker Compose is with the `DockerCompose` class:

```python
from testcontainers.compose import DockerCompose

# Create a compose environment
compose = DockerCompose(
    context="path/to/compose/directory",
    compose_file_name="docker-compose.yml"
)

# Start the environment
with compose:
    # Your test code here
    pass
```

## Configuration Options

The `DockerCompose` class supports various configuration options:

```python
compose = DockerCompose(
    context="path/to/compose/directory",
    compose_file_name=["docker-compose.yml", "docker-compose.override.yml"],  # Multiple compose files
    pull=True,  # Pull images before starting
    build=True,  # Build images before starting
    wait=True,  # Wait for services to be healthy
    env_file=".env",  # Environment file
    services=["service1", "service2"],  # Specific services to run
    profiles=["profile1", "profile2"],  # Compose profiles to use
    keep_volumes=False  # Whether to keep volumes after stopping
)
```

## Accessing Services

You can access service information and interact with containers:

```python
with DockerCompose("path/to/compose/directory") as compose:
    # Get service host and port
    host = compose.get_service_host("web")
    port = compose.get_service_port("web", 8080)

    # Get both host and port
    host, port = compose.get_service_host_and_port("web", 8080)

    # Execute commands in a container
    stdout, stderr, exit_code = compose.exec_in_container(
        ["ls", "-la"],
        service_name="web"
    )

    # Get container logs
    stdout, stderr = compose.get_logs("web")

    # Get detailed container information
    container = compose.get_container("web")
    info = container.get_container_info()
    if info:
        print(f"Container ID: {info.Id}")
        if info.State:
            print(f"Status: {info.State.Status}")
        if info.Config:
            print(f"Image: {info.Config.Image}")

        # Access network settings
        network_settings = info.get_network_settings()
        if network_settings and network_settings.Networks:
            for name, network in network_settings.Networks.items():
                print(f"Network {name}: IP {network.IPAddress}")
```

## Waiting for Services

You can wait for services to be ready:

```python
with DockerCompose("path/to/compose/directory") as compose:
    # Wait for a specific URL to be accessible
    compose.wait_for("http://localhost:8080/health")
```

## Example with Multiple Services

Here's a complete example using multiple services:

```python
from testcontainers.compose import DockerCompose
import requests

def test_web_application():
    compose = DockerCompose(
        "path/to/compose/directory",
        compose_file_name="docker-compose.yml",
        pull=True,
        build=True
    )

    with compose:
        # Get web service details
        host = compose.get_service_host("web")
        port = compose.get_service_port("web", 8080)

        # Make a request to the web service
        response = requests.get(f"http://{host}:{port}/api/health")
        assert response.status_code == 200

        # Execute a command in the database service
        stdout, stderr, exit_code = compose.exec_in_container(
            ["psql", "-U", "postgres", "-c", "SELECT 1"],
            service_name="db"
        )
        assert exit_code == 0
```

## Container Information

You can get detailed information about containers using the `get_container_info()` method:

```python
with DockerCompose("path/to/compose/directory") as compose:
    container = compose.get_container("web")
    info = container.get_container_info()

    if info:
        # Basic container information
        print(f"Container ID: {info.Id}")
        print(f"Name: {info.Name}")
        print(f"Image: {info.Image}")

        # Container state
        if info.State:
            print(f"Status: {info.State.Status}")
            print(f"Running: {info.State.Running}")
            print(f"PID: {info.State.Pid}")
            print(f"Exit Code: {info.State.ExitCode}")

        # Container configuration
        if info.Config:
            print(f"Hostname: {info.Config.Hostname}")
            print(f"Environment: {info.Config.Env}")
            print(f"Command: {info.Config.Cmd}")

        # Network information
        network_settings = info.get_network_settings()
        if network_settings and network_settings.Networks:
            for network_name, network in network_settings.Networks.items():
                print(f"Network: {network_name}")
                print(f"  IP Address: {network.IPAddress}")
                print(f"  Gateway: {network.Gateway}")
                print(f"  MAC Address: {network.MacAddress}")
```

The container information is lazy-loaded and cached, so subsequent calls to `get_container_info()` will return the same data without making additional Docker API calls.

## Best Practices

1. Use context managers (`with` statement) to ensure proper cleanup
2. Set appropriate timeouts for service startup
3. Use health checks in your compose files
4. Keep compose files in your test directory
5. Use environment variables for configuration
6. Consider using profiles for different test scenarios
7. Clean up volumes when not needed
8. Use specific service names in your tests

## Native rootless Podman

By default, `DockerCompose` invokes the `docker compose` or `podman compose` CLI. On Linux rootless Podman, setting `TESTCONTAINERS_PROVIDER=podman` selects a bounded native Compose implementation that talks directly to the Libpod API socket without `DOCKER_HOST`, a Compose CLI, or a Docker compatibility client. See [native rootless Podman](../system_requirements/docker.md#native-rootless-podman) for socket and API version requirements.

### Supported YAML file and schema

Native Compose reads exactly one local YAML file from `context` (which must be a real directory, not a symlink):

- **Single file selection**: omit `compose_file_name` to auto-detect the single matching file among `compose.yaml`, `compose.yml`, `docker-compose.yaml`, and `docker-compose.yml` (directories with more than one match or any `.override.` file are rejected), or pass `compose_file_name` as a single local YAML basename (`*.yml` or `*.yaml`, regular file up to 256 KiB, UTF-8, no symlinks).
- **Closed YAML subset**: YAML anchors, aliases, tags, directives, duplicate mapping keys, NUL bytes, and `$` variable interpolation are rejected.
- **Top-level keys**: only `services` (required, non-empty), optional `networks` (at most one external network definition), and optional `volumes` (1 to 32 managed volume declarations) are allowed.
- **Service keys**: service names must be lowercase DNS labels (`[a-z][a-z0-9-]*`). Each service must specify either `image` or `build` (never both), and supports only:
  - `image` (required unless `build` is set): image reference up to 255 characters (with registry port `<= 65535` if specified). With `pull=False` (the default), every referenced image must already exist in the local Podman image cache; with `pull=True`, missing images are pulled over Libpod after preflight validation.
  - `build` (optional, at most one service per Compose file, cannot be combined with `image` or `pull=True`): either a string `"<subdir>"` or a mapping `{context: "<subdir>"}` naming a single direct child subdirectory of `context` (`[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}`, on the same filesystem mount, no symlinks). That subdirectory must contain only one entry: a regular, single-link (`st_nlink == 1`), non-symlink `Dockerfile` (up to 4096 bytes, ASCII, on the same mount; `Containerfile` is not accepted). The `Dockerfile` must contain exactly two lines (with an optional trailing newline):
    1. `FROM docker.io/library/<repo>:<tag>` where `<repo>` matches `[a-z0-9]+(?:-[a-z0-9]+)*`, `<tag>` matches `[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}`, and the full reference is at most 255 characters.
    2. `LABEL <key>=<value>` where `<key>` matches `[a-z][a-z0-9_-]{0,62}` and `<value>` matches `[a-zA-Z0-9_.-]{1,128}`.
    By default `build=False` on `DockerCompose`; a service with `build` is built whether `build=False` or `build=True` is passed, while passing `build=True` without a `build` service is rejected.
  - `command` (optional): non-empty list of non-empty strings (argv form).
  - `ports` (optional): list of unique container TCP ports (`1` to `65535`, or strings such as `"127.0.0.1::80/tcp"`). Every port is published on a dynamically allocated `127.0.0.1` loopback TCP port.
  - `networks` (optional): defaults to `["default"]`, or `["default", "<external_key>"]` when attaching to the declared external network.
  - `volumes` (optional): list of short-syntax strings `<source>:<destination>[:rw|ro]`, where `<source>` is a declared top-level volume key, `<destination>` is a canonical absolute path, and the optional mode defaults to `rw`. Duplicate `<source>` entries and overlapping `<destination>` paths within the same service are rejected.
- **External network**: an optional top-level `networks` mapping with one key (not `default`) containing `external: true` and `name: <existing-bridge-name>`. At least one service must attach to it.
- **Managed project volumes**: an optional top-level `volumes` mapping with 1 to 32 keys (not `default`, matching `[a-z][a-z0-9_-]{0,62}`), each mapped to an empty configuration (`{}`), for example `volumes: {data: {}}`. Every declared volume must be mounted by at least one service. External or caller-specified volumes and bind mounts are rejected.

### Networking and port resolution

- **Private DNS alias**: each native Compose project creates one private bridge network (`default`) with `dns_enabled: true`. Every service joins it with its service name as a DNS alias so services can reach one another by name (for example `http://web/`).
- **Dynamic loopback TCP ports**: published ports always bind to `127.0.0.1` on an ephemeral host port. Use `get_service_host()`, `get_service_port()`, `get_service_host_and_port()`, or `container.get_exposed_port()` to read the mapped address and port.
- **Borrowed external bridge**: when an external network is declared, native Compose verifies that the existing network uses `driver == "bridge"`, records its network ID, and re-verifies that the name still resolves to the same ID before attaching any service. The borrowed network is never created or deleted by Testcontainers.

### Images and managed volumes

- **Image pulling (`pull`)**: `pull=False` (default) is cache-only and fails before creating project resources if any referenced image is missing locally. `pull=True` checks the local cache first and pulls only missing images over the Libpod socket after all preflight checks (YAML validation, options, external network verification, and local registry auth overrides for every missing image) succeed, without invoking a CLI. Pulled images stay in the local Podman cache, including when a subsequent image pull or later startup step fails or after teardown. Registry authentication uses the same semantics as `DockerContainer`: the Podman service's registry credentials by default, or `REGISTRY_AUTH_FILE` for a fully qualified image with an inline `auths` entry. Application or `env_file` secrets are never forwarded.
- **Private native Compose builds (`build`)**: when one service declares `build`, `pull=False` (the default) is required and the `FROM` base image must already exist in the local Podman cache as an OCI image (`application/vnd.oci.image.manifest.v1+json`) with an engine-reported size up to 96 MiB and no `ONBUILD` metadata. Because Podman's inspect projection alone cannot rule out inherited Docker fields, the SDK also fetches the image's raw `oci-archive` over Libpod (subject to the 64 MiB transport limit), reads plain tar headers only (up to 128 entries; no compression, links, sparse data, or extended headers), extracts `blobs/sha256/<id>` up to 256 KiB, verifies its SHA-256 digest matches the 64-character hex image ID, and rejects any `OnBuild` key (case-insensitive) in the raw config root, `config`, or hidden Docker `container_config` fields (as well as ambiguous `containerconfig` keys). The SDK then rewrites `FROM` to that verified 64-character hex ID in an in-memory USTAR `Dockerfile` archive and submits `POST /build` directly over Libpod with `pullpolicy=never`, `networkmode=NetworkDisabled`, an explicit private disabled network namespace (`nsoptions=[{"Name":"network","Host":false,"Path":""}]`), `layers=false`, and `rm=true` (no network access, no registry credentials, and no CLI fallback). This enforces the bounded two-line recipe and disables build networking rather than providing a blanket OCI sandbox guarantee; never place secrets in `Dockerfile` labels. Each build is tagged with a unique SDK-internal tag (`localhost/tc-<48-hex>:private`, verified absent beforehand) and labeled with the project session label, a unique per-build marker label, and the recipe's `LABEL`. Before creating the service container, the SDK confirms the built image by both tag and 64-character hex ID and verifies that the created container uses that exact image ID.
- **Project-private managed volumes**: each declared top-level volume allocates one private `local` volume with an SDK-generated ULID name (`tc-<ULID>`) for that project. Multiple services in the same project can mount the same declared volume key to share data within the project. Image `VOLUME` declarations are ignored and do not create implicit anonymous volumes.
- **Rejected volume and build paths**: existing external or caller-specified named volumes are intentionally rejected because Podman's container create API implicitly auto-creates missing named volumes on mount, which can violate borrow-only semantics. Arbitrary `Dockerfile` instructions, `Containerfile`, multi-file or remote build contexts, multiple `build` services in one Compose file, combining `build` with `image` or `pull=True`, `build=True` without a `build` service, `quiet_build=True`, and base images exceeding the 96 MiB size, 64 MiB archive transport, 128-entry tar, or 256 KiB config limits are rejected with `PodmanUnsupportedError` or `PodmanError`.

### Minimal two-service example

With `pull=False` (default), pull the required images into the local Podman cache before running the test:

```bash
podman pull docker.io/library/nginx:alpine docker.io/library/alpine:3.23
```

Or pass `pull=True` to `DockerCompose` to pull missing images over Libpod automatically after preflight checks.

Create a `compose.yaml` file in your test directory with a shared managed volume:

```yaml
services:
  web:
    image: docker.io/library/nginx:alpine
    ports:
      - "127.0.0.1::80/tcp"
    volumes:
      - data:/data:ro
  peer:
    image: docker.io/library/alpine:3.23
    command:
      - sh
      - -c
      - "printf 'ok' > /data/value && sleep 120"
    volumes:
      - data:/data
volumes:
  data: {}
```

Run `DockerCompose` with `TESTCONTAINERS_PROVIDER=podman` and a wait strategy for the mapped port:

```python
from pathlib import Path
from urllib.request import urlopen

from testcontainers.compose import DockerCompose
from testcontainers.core.wait_strategies import HttpWaitStrategy

compose = DockerCompose(Path("path/to/compose/directory"), pull=True).waiting_for(
    {"web": HttpWaitStrategy(80).with_startup_timeout(10)}
)

with compose:
    host, port = compose.get_service_host_and_port("web", 80)
    with urlopen(f"http://{host}:{port}/", timeout=5) as response:
        assert response.status == 200
```

### Bounded private build example

With `pull=False` (default), pull the cached base image first:

```bash
podman pull docker.io/library/nginx:alpine
```

Create `compose.yaml` with one build-only service (no `image` key) and `app/Dockerfile` in a direct child directory:

```yaml
services:
  web:
    build: app
    ports:
      - "127.0.0.1::80/tcp"
```

```dockerfile
FROM docker.io/library/nginx:alpine
LABEL role=web
```

Run `DockerCompose` with `TESTCONTAINERS_PROVIDER=podman` and `pull=False` (the default):

```python
from pathlib import Path
from urllib.request import urlopen

from testcontainers.compose import DockerCompose
from testcontainers.core.wait_strategies import HttpWaitStrategy

compose = DockerCompose(Path("path/to/compose/directory"), build=True).waiting_for(
    {"web": HttpWaitStrategy(80).with_startup_timeout(10)}
)

with compose:
    host, port = compose.get_service_host_and_port("web", 80)
    with urlopen(f"http://{host}:{port}/", timeout=5) as response:
        assert response.status == 200
```

### Lifecycle, cancellation, and crash boundaries

- **Private project lease**: each `DockerCompose` instance owns one private project session and EOF lease, separate from the default process session.
- **Startup rollback**: if `start()` fails or is interrupted (including `KeyboardInterrupt` during build, container startup, or `waiting_for(...)`), `start()` rolls back by calling `stop()` to remove the project's containers, private bridge, private managed volumes, and any private built image. Cached base images and caller-created images remain intact.
- **Teardown and no retention**: `stop()` (or exiting the `with` block) removes all containers, the private bridge, and all private managed volumes created for the project, leaving any borrowed external bridge untouched. If container creation for a build-backed service failed with Libpod's exact HTTP 404 `ErrImageUnknown` response (`no such image: <image>: image not known`), the helper treats that allocation as a terminal rejection (no container reconciliation or delete call is issued), confirms `no such container` by name, and proceeds to remove the private built image. By contrast, for any ambiguous container creation failure, any unverified container absence (by ID and name for created containers, or remaining `ancestor` references), or any unacknowledged `DELETE /images/remove` error, the helper does not retry, force-delete, or prune the image and reports incomplete cleanup. When all absence checks pass, the helper removes the private built image with `noprune=true` and `force=false` and verifies both its ID and private tag are absent. Volume and built-image retention (`keep_volumes=True`) is unsupported, and caller-owned images and cached base images are left untouched.
- **Process ownership**: a native Compose project cannot be used across `os.fork()`. Calling `stop()` or `get_containers()` from a child process raises `PodmanError`.
- **Crash cleanup**: if the Python process terminates abruptly, closing the private lease triggers bounded cleanup of the project's owned containers, private bridge, private managed volumes, and private built image when possible, subject to helper and socket availability and the native retry window.

### Unsupported options and methods

Native Compose never falls back to `docker compose`, `podman compose`, or a Docker compatibility client. The following raise `PodmanUnsupportedError`:

- **Constructor options**: `keep_volumes=True`, `quiet_pull=True`, `quiet_build=True`, `profiles`, `env_file`, `services`, `docker_command_path`, `wait=False` (`wait=True` is required), `build=True` without a `build` service, and `pull=True` when a service uses `build`.
- **Compose features**: multiple `build` services, combining `build` with `image`, `Containerfile` or arbitrary `Dockerfile` recipes, remote/parent/symlinked build contexts, merging multiple Compose files, implicit `.override.` files, environment variable interpolation (`$`), external or caller-specified volumes, bind mounts, non-empty volume configurations, and arbitrary Compose keys.
- **Methods**: `get_logs()`, `ComposeContainer.get_logs()`, `exec_in_container()`, `get_config()`, `ComposeContainer.get_container_info()` (Docker inspect), `stop(down=False)`, `docker_compose_command()`, and `compose_command_property`.
