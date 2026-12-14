from __future__ import annotations

import base64
import io
import json
import sys
import tarfile
from unittest.mock import Mock

import docker
import pytest

from testcontainers.compose.compose import DockerCompose
from testcontainers.core._podman_transport import PodmanError, PodmanUnsupportedError
from testcontainers.core.container import DockerContainer, ExecConfig, Reaper
from testcontainers.core.docker_client import DockerClient, is_podman
from testcontainers.core.image import DockerImage
from testcontainers.core.network import Network

CID = "a" * 64
NID = "b" * 64

requires_linux_build = pytest.mark.skipif(
    sys.platform != "linux", reason="Native Podman builds require Linux directory file descriptors and O_NOFOLLOW"
)


def frame(stream: int, payload: bytes) -> bytes:
    return bytes([stream, 0, 0, 0]) + len(payload).to_bytes(4, "big") + payload


@pytest.fixture
def selected(monkeypatch):
    monkeypatch.setenv("TESTCONTAINERS_PROVIDER", "podman")
    monkeypatch.setenv("DOCKER_HOST", "tcp://invalid:31337")
    monkeypatch.delenv("REGISTRY_AUTH_FILE", raising=False)
    for obj, method in [(docker, "from_env"), (docker, "DockerClient"), (Reaper, "get_instance")]:
        monkeypatch.setattr(obj, method, Mock(side_effect=AssertionError(method)))


def test_compose_cli_unsupported(selected):
    with pytest.raises(PodmanUnsupportedError, match="Compose"):
        DockerCompose(".").docker_compose_command()


def test_detect_without_docker(selected):
    is_podman.cache_clear()
    assert is_podman()


def test_default_compat(monkeypatch):
    monkeypatch.delenv("TESTCONTAINERS_PROVIDER", raising=False)
    monkeypatch.setenv("DOCKER_HOST", "unix:///run/user/1000/podman/podman.sock")
    factory = Mock()
    monkeypatch.setattr(docker, "from_env", factory)
    monkeypatch.setattr("testcontainers.core.docker_client.get_docker_auth_config", lambda: None)
    factory.return_value.api.headers = {}
    create_network = factory.return_value.networks.create
    assert DockerClient().client is factory.return_value
    factory.assert_called_once_with()
    with pytest.raises(PodmanUnsupportedError):
        DockerContainer("alpine").with_managed_volume("/data")
    with Network() as network:
        create_network.assert_called_once()
        assert create_network.call_args.args == (network.name,)
    create_network.return_value.remove.assert_called_once()


@pytest.fixture
def native(selected, monkeypatch):
    from testcontainers.core import _podman, _podman_lifecycle

    transport = Mock(timeout=30)
    session = Mock()
    session.create.side_effect = lambda kind, name, payload: {
        "container": {"Id": CID},
        "network": {"id": NID, "name": "internal", "labels": {"owner": "us"}},
    }[kind]
    monkeypatch.setattr(_podman, "PodmanTransport", Mock(return_value=transport))
    monkeypatch.setattr(_podman_lifecycle, "get_session", lambda t: session)
    return transport, session


def response(value: object = None, status: int = 200, body: bytes = b"") -> Mock:
    r = Mock(status=status, body=body, headers={})
    r.json.return_value = value
    return r


def test_explicit_network(native):
    t, session = native
    net = Network()
    net.name = net.name
    t.request.return_value = response({"id": NID, "name": net.name})
    with net:
        assert net.id == NID
        net.connect(CID)
    assert [call.args[0] for call in t.request.call_args_list] == ["POST", "POST"]
    session.create.assert_not_called()


@pytest.mark.parametrize("key", ["managed_volumes", "_managed_volumes", "managed"])
def test_reserved_options(native, key):
    with pytest.raises(PodmanUnsupportedError):
        DockerContainer("alpine").with_kwargs(**{key: ["/data"]}).start()
    native[1].create.assert_not_called()


def test_create(native):
    t, session = native
    t.request.side_effect = [
        response(None, 204),
        response(None, 204),
        response({"Id": CID, "State": {"Status": "running"}}),
    ]
    network = Network().create()
    c = (
        DockerContainer(
            "busybox", name="sample", ports=[80], network=network, network_aliases=["peer"], env={"KEY": "value"}
        )
        .with_volume_mapping("/tmp/sample", "/mnt")
        .with_volume_mapping("data", "/data", "rw")
        .with_volume_mapping("external", "/share")
        .with_managed_volume("/private")
        .with_tmpfs_mount("/cache", "16m")
        .with_command('echo "hello world"')
        .start()
    )
    assert c.get_container_id() == CID
    assert c.get_container_host_ip() == "127.0.0.1"
    assert [call.args[0:2] for call in session.create.call_args_list] == [
        ("network", None),
        ("container", "sample"),
    ]
    assert session.create.call_args_list[0].args[2]["dns_enabled"]
    payload = session.create.call_args.args[2]
    assert payload["env"] == {"KEY": "value"}
    assert payload["image_volume_mode"] == "ignore"
    assert payload["command"] == ["echo", "hello world"]
    assert payload["networks"][network.name]["aliases"] == ["peer"]
    assert payload["portmappings"][0]["host_port"] == 0
    assert payload["volumes"] == [
        {"Name": "data", "Dest": "/data", "Options": ["rw"]},
        {"Name": "external", "Dest": "/share", "Options": ["ro"]},
        {"Dest": "/private", "Options": ["rw"]},
    ]
    assert not any(call.args[1].startswith("/volumes/") for call in t.request.call_args_list)
    assert payload["mounts"][0]["options"] == ["ro"]
    assert payload["mounts"][1]["type"] == "tmpfs"
    assert not any("/pull" in call.args[1] for call in t.request.call_args_list)
    t.request.side_effect = None
    t.request.return_value = response(
        {"Id": CID, "State": {"Status": "running"}, "NetworkSettings": {"Ports": {"80/tcp": [{"HostPort": "9234"}]}}}
    )
    assert c.get_exposed_port(80) == 9234
    info = c.get_container_info()
    assert info
    assert info.Id == CID
    network.connect(CID, network_aliases=["more"])
    assert t.request.call_args.kwargs["json_body"]["aliases"] == ["more"]
    t.request.return_value = response([])
    c.stop()
    assert t.request.call_args.args == ("DELETE", f"/containers/{CID}")
    assert "volumes" not in t.request.call_args.kwargs.get("query", {})


def test_managed_network_recreate(native):
    t, session = native
    first = {"id": NID, "name": "first", "labels": {"owner": "us"}}
    second = {**first, "id": CID, "name": "second"}
    session.create.side_effect = [first, second]
    network = Network().create()
    with pytest.raises(PodmanError, match="already"):
        network.create()
    session.create.assert_called_once()
    assert (network.name, network.id) == ("first", NID)
    t.request.side_effect = [response(first), response(first), response([]), response(status=404)]
    network.remove()
    assert t.request.call_args_list[2].args == ("DELETE", "/networks/first")
    network.create()
    assert (network.name, network.id) == ("second", CID)


def test_network_context_removes_by_verified_name(native):
    t, _ = native
    with Network() as network:
        info = {"id": NID, "name": network.name, "labels": {"owner": "us"}}
        t.request.side_effect = [response(info), response(info), response([{"Err": None}]), response(status=404)]
    assert [call.args for call in t.request.call_args_list] == [
        ("GET", f"/networks/{NID}/json"),
        ("GET", f"/networks/{network.name}/json"),
        ("DELETE", f"/networks/{network.name}"),
        ("GET", f"/networks/{NID}/json"),
    ]
    assert not t.request.call_args_list[2].kwargs.get("query")


@pytest.mark.parametrize("lookup", ["id", "name"])
@pytest.mark.parametrize("mismatch", [{"id": CID}, {"name": "replacement"}, {"labels": {}}])
def test_network_remove_rejects_mismatch(native, lookup, mismatch):
    t, _ = native
    network = Network().create()
    info = {"id": NID, "name": network.name, "labels": {"owner": "us"}}
    replies = [response(info)] if lookup == "name" else []
    t.request.side_effect = [*replies, response({**info, **mismatch})]
    with pytest.raises(PodmanError, match="identity"):
        network.remove()
    assert all(call.args[0] == "GET" for call in t.request.call_args_list)


def test_network_remove_already_absent(native):
    t, _ = native
    t.request.side_effect = [response(status=404)]
    Network().create().remove()
    t.request.assert_called_once_with("GET", f"/networks/{NID}/json", statuses=(200, 404))


@pytest.mark.parametrize("status", [200, 404])
def test_network_remove_requires_verified_absence(native, status):
    t, _ = native
    network = Network().create()
    info = {"id": NID, "name": network.name, "labels": {"owner": "us"}}
    t.request.side_effect = [response(info), response(info), response([], status), response(info)]
    with pytest.raises(PodmanError, match="removal"):
        network.remove()


def test_pull(native, tmp_path, monkeypatch):
    t, session = native
    auth = tmp_path / "auth.json"
    auth.write_text(
        json.dumps(
            {
                "auths": {
                    "registry.example": {"auth": base64.b64encode(b"user:token").decode()},
                    "other": {"auth": "other"},
                }
            }
        )
    )
    monkeypatch.setenv("REGISTRY_AUTH_FILE", str(auth))
    t.request.side_effect = [response(None, 404), response({"id": CID})]
    DockerClient().create("registry.example/team/name:latest")
    call = t.request.call_args
    assert call.args == ("POST", "/images/pull")
    assert call.kwargs["query"]["quiet"] == "true"
    header = json.loads(base64.urlsafe_b64decode(call.kwargs["headers"]["X-Registry-Auth"]))
    assert header["password"] == "token"
    assert "other" not in header
    assert session.create.called


def test_pull_error(native):
    t, session = native
    t.request.side_effect = [response(None, 404), response({"error": "sensitive-token"})]
    with pytest.raises(PodmanError, match="pull") as exc:
        DockerClient().create("registry.example/team/name")
    assert "sensitive-token" not in str(exc.value)
    assert not session.create.called


def test_exec_logs_wait(native):
    t, _ = native
    c = DockerContainer("alpine")
    t.request.side_effect = [
        response(None, 204),
        response(None, 204),
        response({"Id": CID, "State": {"Status": "running"}}),
        response({"Id": NID}, 201),
        response({"Running": False, "ExitCode": 23}),
        response(body=frame(1, b"out")),
        response(body=frame(2, b"err")),
        response(9),
    ]
    t.hijack.return_value = frame(2, b"err") + frame(1, b"out")
    c.start()
    assert c.status == "running"
    assert c.exec(ExecConfig("echo x", environment={"A": "b"}, workdir="/tmp")) == (23, b"errout")
    assert t.request.call_args_list[3].kwargs["json_body"]["Env"] == ["A=b"]
    assert c.get_logs() == (b"out", b"err")
    assert c.wait() == 9


def test_copy(native, tmp_path):
    t, _ = native
    t.request.side_effect = [
        response(None, 204),
        response(),
        response(None, 204),
        response({"Id": CID, "State": {"Status": "running"}}),
    ]
    c = DockerContainer("alpine").with_copy_into_container(b"contents", "/test").start()
    put = t.request.call_args_list[1]
    assert put.args == ("PUT", f"/containers/{CID}/archive")
    t.request.side_effect = None
    t.request.return_value = response(body=put.kwargs["data"])
    c.copy_from_container("/test", tmp_path / "out")
    assert (tmp_path / "out").read_bytes() == b"contents"


@pytest.mark.parametrize("bad", [b"\x00", frame(3, b"bad"), frame(1, b"bad")[:-1]])
def test_malformed_stream(native, bad):
    t, _ = native
    t.request.side_effect = [response(None, 204), response(body=bad)]
    with pytest.raises(PodmanError):
        DockerClient().create("alpine").logs()


def test_unsupported(native):
    _, session = native
    with pytest.raises(PodmanUnsupportedError, match="security_opt"):
        DockerContainer("a", security_opt=["label=disable"]).start()
    with pytest.raises(PodmanUnsupportedError, match="images"):
        DockerClient().client.images.list()
    with pytest.raises(PodmanUnsupportedError, match="base_url"):
        DockerClient(base_url="tcp://invalid")
    with pytest.raises(PodmanUnsupportedError, match="reuse"):
        DockerContainer("a", labels={"org.testcontainers.reuse.enable": "true"}).start()
    assert not session.create.called


@requires_linux_build
def test_build(native, tmp_path):
    t, _ = native
    (tmp_path / "Dockerfile").write_text("FROM scratch")
    t.request.return_value = response(body=json.dumps({"stream": CID + "\n"}).encode())
    with DockerImage(tmp_path, clean_up=False) as image:
        assert image.short_id == CID[:12]
        assert image.get_logs()
    assert t.request.call_args.args == ("POST", "/build")
    with tarfile.open(fileobj=io.BytesIO(t.request.call_args.kwargs["data"])) as context:
        assert context.getnames() == ["Dockerfile"]
    (tmp_path / ".env").write_text("private")
    with pytest.raises(PodmanUnsupportedError, match="context"):
        DockerImage(tmp_path, clean_up=False).build()
    with pytest.raises(PodmanUnsupportedError, match="clean_up"):
        DockerImage(tmp_path).build()
    t.request.assert_called_once()


@pytest.mark.parametrize("failure", ["start", "inspect"])
@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_run_remove_on_start_or_inspect_failure(native, failure, cleanup_fails):
    t, _ = native
    original = PodmanError(failure)
    replies = [response(None, 204)]
    if failure == "inspect":
        replies.append(response(None, 204))
    t.request.side_effect = [*replies, original, PodmanError("cleanup") if cleanup_fails else response([])]

    with pytest.raises(PodmanError) as caught:
        DockerClient().run("alpine", remove=True)

    assert caught.value is original
    path = f"/containers/{CID}"
    expected = [("POST", path + "/start")]
    if failure == "inspect":
        expected.append(("GET", path + "/json"))
    assert [call.args for call in t.request.call_args_list[1:]] == [*expected, ("DELETE", path)]
    assert t.request.call_args.kwargs["query"] == {"force": "true"}


def test_run_and_stop(native):
    t, _ = native
    info = {
        "Id": CID,
        "State": {"Status": "running"},
        "NetworkSettings": {"Networks": {"bridge1": {"IPAddress": "10.0.0.3", "Gateway": "10.0.0.1"}}},
    }
    t.request.side_effect = [
        response(None, 204),
        response(None, 204),
        response(info),
        response(0),
        response(body=frame(1, b"done")),
        response([]),
    ]
    client = DockerClient()
    assert client.run("alpine", remove=True) == b"done"
    assert t.request.call_args.args == ("DELETE", f"/containers/{CID}")
    assert t.request.call_args.kwargs["query"] == {}
    t.request.side_effect = [response(None, 204), response(None, 204), response(info), PodmanError("stopped", 304)]
    detached = client.run("alpine", detach=True)
    detached.stop(timeout=2)
    assert t.request.call_args.kwargs["query"] == {"timeout": 2}
    t.request.side_effect = None
    t.request.return_value = response(info)
    assert client.gateway_ip(CID) == "10.0.0.1"
    assert client.bridge_ip(CID) == "10.0.0.3"
    assert client.find_host_network() is None
    t.request.return_value = response([{"Err": "in use"}])
    with pytest.raises(PodmanError, match="removal"):
        detached.remove()
    network = Network().create()
    info = {"id": NID, "name": network.name, "labels": {"owner": "us"}}
    t.request.side_effect = [response(info), response(info), response([{"Err": "in use"}])]
    with pytest.raises(PodmanError, match="removal"):
        network.remove()
    assert t.request.call_args.args == ("DELETE", f"/networks/{network.name}")
    assert not t.request.call_args.kwargs.get("query")


def test_auth_invalid(native, monkeypatch, tmp_path):
    t, session = native
    auth = tmp_path / "auth.json"
    auth.write_text('{"auths":{"registry.example":{"auth":"secret"}}}')
    monkeypatch.setenv("REGISTRY_AUTH_FILE", str(auth))
    t.request.return_value = response(None, 404)
    with pytest.raises(PodmanError, match="REGISTRY_AUTH_FILE") as error:
        DockerClient().create("registry.example/team/name")
    assert "secret" not in str(error.value)
    with pytest.raises(PodmanUnsupportedError, match="fully qualified"):
        DockerClient().create("short")
    assert not session.create.called


def test_create_options(native):
    t, session = native
    t.request.return_value = response(None, 204)
    DockerClient().create(
        "test", user=7, entrypoint="echo one", working_dir="/tmp", ports={"53/udp": ("127.0.0.1", 5353)}
    )
    payload = session.create.call_args.args[2]
    assert payload["entrypoint"] == ["echo", "one"]
    assert payload["work_dir"] == "/tmp"
    assert payload["user"] == "7"
    assert payload["portmappings"] == [
        {"protocol": "udp", "host_ip": "127.0.0.1", "host_port": 5353, "container_port": 53}
    ]
    with pytest.raises(PodmanUnsupportedError, match="protocol"):
        DockerClient().create("test", ports={"53/other": None})
    with pytest.raises(PodmanUnsupportedError, match="volume"):
        DockerClient().create("test", volumes=["bad"])
    with pytest.raises(PodmanUnsupportedError, match="volume"):
        DockerContainer("test").with_volume_mapping("../bad", "/tmp").start()
    with pytest.raises(PodmanUnsupportedError, match="network"):
        DockerContainer("test", network_aliases=["alias"]).start()
    with pytest.raises(PodmanUnsupportedError, match="bridge"):
        Network(docker_network_kw={"driver": "other"}).create()
    with pytest.raises(PodmanUnsupportedError, match="buildargs"):
        DockerClient().build(".", buildargs={"arg": "unused"})
    with pytest.raises(PodmanUnsupportedError, match="untagged"):
        DockerClient().build(".", tag="some-existing-image")
    session.create.assert_called_once()


@requires_linux_build
def test_build_symlink(native, tmp_path):
    t, _ = native
    root = tmp_path / "context"
    root.mkdir()
    secret = tmp_path / "auth.json"
    secret.write_text("secret")
    (root / "Dockerfile").symlink_to(secret)
    with pytest.raises(PodmanUnsupportedError, match="context"):
        DockerClient().build(str(root))
    t.request.assert_not_called()


@requires_linux_build
def test_build_rejects_directory_and_oversized_file(native, tmp_path):
    t, _ = native
    source = tmp_path / "Dockerfile"
    source.mkdir()
    with pytest.raises(PodmanUnsupportedError, match="context"):
        DockerClient().build(str(tmp_path))
    source.rmdir()
    with source.open("wb") as file:
        file.truncate(4 * 1024 * 1024 + 1)
    with pytest.raises(PodmanUnsupportedError, match="context"):
        DockerClient().build(str(tmp_path))
    t.request.assert_not_called()


@requires_linux_build
def test_build_keeps_open_file_when_path_replaced(native, tmp_path, monkeypatch):
    t, _ = native
    root = tmp_path / "context"
    root.mkdir()
    source = root / "Containerfile"
    source.write_bytes(b"FROM scratch")
    secret = tmp_path / "auth.json"
    secret.write_bytes(b"secret")
    tar_open = tarfile.open

    def swap_before_packing(**kwargs):
        source.unlink()
        source.symlink_to(secret)
        return tar_open(**kwargs)

    monkeypatch.setattr(tarfile, "open", swap_before_packing)
    t.request.return_value = response(body=json.dumps({"stream": CID}).encode())
    DockerClient().build(str(root), dockerfile="Containerfile")
    with tar_open(fileobj=io.BytesIO(t.request.call_args.kwargs["data"])) as context:
        assert context.getmember("Containerfile").isreg()
        contents = context.extractfile("Containerfile")
        assert contents is not None
        assert contents.read() == b"FROM scratch"


def test_reject_invalid_exec(native):
    t, _ = native
    t.request.side_effect = [
        response(None, 204),
        response({"Id": NID}, 201),
        response({"Running": True, "ExitCode": 0}),
    ]
    t.hijack.return_value = b""
    with pytest.raises(PodmanError, match="exit status"):
        DockerClient().create("alpine").exec_run("true")


@requires_linux_build
def test_reject_invalid_build(native, tmp_path):
    t, _ = native
    (tmp_path / "Dockerfile").write_text("FROM scratch")
    t.request.side_effect = [
        response(body=b'{"error":"sensitive"}'),
        response(body=b"bad"),
        response(body=b'{"stream":"not an id"}'),
    ]
    for _ in range(3):
        with pytest.raises(PodmanError) as error:
            DockerClient().build(str(tmp_path))
        assert "sensitive" not in str(error.value)
