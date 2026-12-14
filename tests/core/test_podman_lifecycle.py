"""Bounded model and conformance: uv run --no-sync pytest tests/core/test_podman_lifecycle.py.

Checker: project Python (>=3.10), itertools exhaustive product. One serial
helper, one request per kind in reverse dependency order, one EOF at any
boundary (including inside POST), one delayed commit or replacement per
request and one retry round. The helper's synchronous POST linearizes in-flight
EOF immediately after the outcome, even if delivery to the owner fails.

'armed' corresponds to _Ledger.ready following verify, 'pending' to a recorded
intent before POST, 'owned' to matching token/name and immutable ID or volume
fingerprint, and sweep to _Ledger.cleanup. test_transitions replays the same
finite outcomes through production against a controlled daemon. The IPC tests
exercise readiness, fork and EOF separately. Assume a trusted rootless API,
no label forgery or name swap between final inspect and delete, a surviving
helper, and eventual visibility within the bounded retry window. No liveness
claim for persistent outages, permanently busy resources or helper death.

The second model interleaves one Future cancellation, owner EOF and command
loss with dispatch and commit of a second create. The prior object belongs to
the same live owner. test_ipc maps these to _dispatch, _serve and _lease.
The two-helper slice explores one volume cleanup vs one container attachment,
with the daemon rejecting busy deletes. test_volume_race forces both lock
orders through _Ledger.create and cleanup. Acquisition maps to exclusive flock
and release to closing the fd. Helpers share one effective UID and stable
private runtime directory with local flock semantics. test_volume_lock_timeout
and test_unsafe_coordination cover failure before lookup. Daemon mutations
must resolve within the reconciliation window; no atomicity against unrelated
clients or indefinitely delayed daemon work is assumed.

The shared slice starts after the ordinary sweep with one deferred network
or volume. Five instantaneous polls at five-second intervals cover the initial
15-second grace and one poll beyond it. _Ledger._wait_for_detach renews only
on _Intent.shared (managed). Otherwise _Intent.remove observes a busy rejection
(external), replacement or successful deletion (free), even at the deadline.
test_shared_cleanup exercises both kinds with a simulated clock, including
unmanaged detach during grace and busy through expiry. RENEWED traces replay
renewal at 5s, busy at the original 15s deadline and busy vs free at 20s.
Progress assumes fair scheduling, reachable Libpod and stable ownership.
"""

import json
import os
import socketserver
import sys
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler
from itertools import permutations, product
from pathlib import Path
from typing import Any

import pytest

from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError, PodmanTransport

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Native rootless Podman requires Linux")

KINDS = ("volume", "network", "container")
OUTCOMES = ("existing", "owned", "lost", "lost-foreign", "foreign", "replaced", "missing")


def _sweep(journal: dict[int, str], daemon: dict[int, str], outcomes: tuple[str, ...]) -> list[int]:
    deleted = []
    for attempt in range(2):
        for i in reversed(list(journal)):
            if journal[i] == "pending" and not attempt:
                break
            if journal[i] == "pending":
                daemon[i] = "owned" if outcomes[i] == "lost" else "foreign"
            if daemon[i] == "owned":
                deleted.append(i)
                del daemon[i]
            del journal[i]
    return deleted


def test_model() -> None:
    traces = 0
    for outcomes in product(OUTCOMES, repeat=3):
        # EOF before ready, at ready, or within/after each of three creates.
        for cut in range(-1, 7):
            armed = cut >= 0
            journal: dict[int, str] = {}
            daemon: dict[int, str] = {}
            for i, outcome in enumerate(outcomes):
                if not armed or cut <= 2 * i:
                    break
                if outcome == "existing":
                    daemon[i] = "external"
                    continue
                journal[i] = "pending"
                if not outcome.startswith("lost"):
                    journal[i] = "owned"
                    daemon[i] = outcome
            assert not journal or armed
            deleted = _sweep(journal, daemon, outcomes)
            assert not journal
            assert deleted == [i for i in (2, 1, 0) if cut > 2 * i and outcomes[i] in ("owned", "lost")]
            assert all(
                daemon.get(i) in ("external", "foreign", "replaced")
                for i in range(3)
                if cut > 2 * i and outcomes[i] in ("existing", "foreign", "replaced", "lost-foreign")
            )
            traces += 1
    assert traces == 2744


def test_model_lease() -> None:
    for events in permutations(("cancel", "dispatch", "commit", "lost", "eof")):
        if events.index("commit") < events.index("dispatch"):
            continue
        live = prior = connected = True
        running = cancelled = second = False
        for event in events:
            if event == "cancel":
                cancelled = True
            elif event == "dispatch":
                running = connected and live and not cancelled
            elif event == "commit" and running:
                running, second = False, True
            elif event == "lost":
                connected = False
            elif event == "eof":
                live = False
            if not live and not running:
                prior = second = False
            assert not live or prior
            assert not second or prior
        assert not running
        assert not prior
        assert not second


def test_model_coordination() -> None:
    orders = set()
    for events in permutations(("lookup", "attach", "inspect", "remove")):
        lock = mounted = verified = None
        current = "prior"
        for event in events:
            if event in ("lookup", "inspect"):
                if lock:
                    break  # Other helper waits or fails closed on timeout.
                lock = event
                if event == "lookup":
                    current = current or "new"
                    verified = current
            elif event == "attach" and lock == "lookup":
                assert current
                assert verified == current
                mounted, lock = current, None
            elif event == "remove" and lock == "inspect":
                if not mounted and current == "prior":
                    current = ""
                lock = None
            else:
                break
        else:
            assert current == mounted == verified
            orders.add(mounted)
    assert orders == {"new", "prior"}


RENEWED = {
    "renewed-busy": ("managed", "managed", "external", "external", "external"),
    "renewed-detach": ("managed", "managed", "external", "external", "free"),
}


def test_model_shared() -> None:
    witnesses = set()
    for owned, ticks in product((False, True), product(("managed", "external", "replaced", "free"), repeat=5)):
        watching = owned
        deadline = 3
        deleted = False
        for tick, state in enumerate(ticks):
            if watching:
                if state == "managed":
                    deadline = tick + 3
                else:
                    deleted = state == "free"
                    watching = state == "external" and tick < deadline
            assert not deleted or owned
            # The first poll starts the grace period. Three subsequent busy
            # polls without a verified sibling exhaust it, even after renewal.
            terminal = next(
                (
                    s
                    for i, s in enumerate(ticks[: tick + 1])
                    if s in ("free", "replaced") or (i >= 3 and ticks[i - 2 : i + 1] == ("external",) * 3)
                ),
                None,
            )
            assert deleted == (owned and terminal == "free"), ticks
            assert watching == (owned and terminal is None), ticks
            if owned and ticks in RENEWED.values() and tick >= 3:
                assert deadline == 4
                assert watching == (tick == 3)
                assert deleted == (tick == 4 and state == "free")
                witnesses.add(ticks)
    assert witnesses == set(RENEWED.values())


class Reply:
    def __init__(self, value: Any, status: int = 200):
        self.value = value
        self.status = status

    def json(self) -> Any:
        return self.value


class Daemon(PodmanTransport):
    def __init__(self, outcomes: tuple[str, ...]):
        super().__init__("/unused")
        self.outcomes = dict(zip(KINDS, outcomes, strict=True))
        self.objects: dict[str, dict[str, Any]] = {
            k: {"Name": k, "name": k, "CreatedAt": "external"} for k in KINDS if self.outcomes[k] == "existing"
        }
        self.deleted: list[str] = []
        self.lookups: dict[str, list[str]] = {k: [] for k in KINDS}
        self.delay: set[str] = set()
        self.posts: list[dict[str, Any]] = []
        self.busy = False

    def verify(self) -> dict[str, Any]:
        return {}

    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        _, collection, key, *rest = path.split("/")
        kind = collection[:-1]
        identity = str(KINDS.index(kind) + 1) * 64
        outcome = self.outcomes[kind]
        if method == "POST":
            assert key == "create"
            assert outcome != "existing"
            body = kwargs["json_body"]
            self.posts.append(json.loads(json.dumps(body)))
            labels = body.get("Labels", body.get("labels"))
            assert labels[life._SESSION]
            assert labels[life._TOKEN]
            if kind != "volume" or "user" in labels:
                assert labels["user"] == "ok"
            obj = {
                "volume": {
                    "Name": kind,
                    "Labels": labels,
                    "CreatedAt": "first",
                    "Driver": "local",
                    "Mountpoint": "/volume",
                },
                "container": {"Name": kind, "Id": identity, "Config": {"Labels": labels}},
                "network": {"name": kind, "id": identity, "labels": labels},
            }[kind]
            self.objects[kind] = obj
            if outcome == "lost-foreign":
                labels[life._SESSION] = "sibling"
            if outcome.startswith("lost"):
                self.delay.add(kind)
                raise PodmanError("lost response")
            if outcome == "foreign":
                labels[life._TOKEN] = "other"
            return Reply(obj, 200 if kind == "network" else 201)
        assert key in (kind, identity)
        if method == "GET":
            assert rest == ["json"]
            self.lookups[kind].append(key)
            if kind not in self.objects or kind in self.delay:
                self.delay.discard(kind)
                return Reply({}, 404)
            return Reply(self.objects[kind])
        assert method == "DELETE"
        assert not rest
        assert key == (identity if kind == "container" else kind)
        if kind == "network":
            assert self.lookups[kind][-2:] == [identity, kind]
        self.lookups[kind].clear()
        assert bool((kwargs.get("query") or {}).get("force")) == (kind == "container")
        assert outcome in ("owned", "lost")
        if self.busy:
            self.busy = False
            raise PodmanError("busy", 409)
        self.deleted.append(kind)
        del self.objects[kind]
        return Reply([], 204 if kind == "volume" else 200)


@pytest.mark.parametrize("outcomes", tuple(product(OUTCOMES, repeat=3)))
def test_transitions(outcomes: tuple[str, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda _: None)
    api = Daemon(outcomes)
    ledger = life._Ledger(api)
    ledger.ready()
    for kind, outcome in api.outcomes.items():
        payload = {"Labels" if kind == "volume" else "labels": {"user": "ok"}}
        # Replay a single candidate; test_allocation covers name generation and retry.
        if outcome.startswith("lost") or outcome in ("existing", "foreign"):
            with pytest.raises(PodmanError):
                ledger._create(kind, kind, payload)
        else:
            result = ledger._create(kind, kind, payload)
            assert result == api.objects[kind]
        if outcome == "replaced":
            api.objects[kind][{"container": "Id", "network": "id", "volume": "CreatedAt"}[kind]] = "a" * 64
        if outcome == "missing":
            del api.objects[kind]
    assert not api.deleted
    api.busy = True
    ledger.cleanup()
    assert api.deleted == [k for k in reversed(KINDS) if api.outcomes[k] in ("owned", "lost")]
    labels = [p.get("Labels", p.get("labels")) for p in api.posts]
    assert len({label[life._SESSION] for label in labels if label}) <= 1
    assert len({label[life._TOKEN] for label in labels if label}) == len(api.posts)


def test_forbidden_transitions() -> None:
    api = Daemon(("owned",) * 3)
    ledger = life._Ledger(api)
    with pytest.raises(PodmanError):
        ledger.create("volume", "volume", {})
    ledger.ready()
    for kind, name in [("volume", "../x"), ("images", "x"), ("container", "")]:
        with pytest.raises(PodmanError):
            ledger.create(kind, name, {})
    with pytest.raises(PodmanError, match="mount"):
        ledger.create("container", "container", {"volumes": [{"Name": "../x", "Dest": "/data"}]})
    ledger.cleanup()
    with pytest.raises(PodmanError):
        ledger.create("volume", "volume", {})
    with pytest.raises(PodmanError):
        ledger.ready()
    assert not api.posts


@pytest.mark.parametrize("kind", KINDS)
def test_racing_conflict(kind: str) -> None:
    class Conflict(Daemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if method == "POST":
                labels = {"user": "other"}
                self.objects[kind] = {
                    "volume": {
                        "Name": kind,
                        "Labels": labels,
                        "CreatedAt": "other",
                        "Driver": "local",
                        "Mountpoint": "/volume",
                    },
                    "network": {"name": kind, "id": "a" * 64, "labels": labels},
                    "container": {"Name": kind, "Id": "a" * 64, "Config": {"Labels": labels}},
                }[kind]
                raise PodmanError("conflict", 409)
            return super().request(method, path, **kwargs)

    api = Conflict(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    with pytest.raises(PodmanError, match="conflict"):
        ledger._create(kind, kind, {})
    assert len(ledger.intents) == 1
    ledger.cleanup()
    assert not api.deleted


def test_bounded_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    api = Daemon(("lost",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    ticks = iter(range(100))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    # Keep the daemon object invisible through immediate reconciliation too.
    monkeypatch.setattr(time, "sleep", lambda _: api.objects.clear())
    with pytest.raises(PodmanError, match="lost"):
        ledger._create("network", "network", {"labels": {"user": "ok"}})
    assert not ledger.intents[0].identity
    ledger.cleanup()
    assert next(ticks) >= 15
    assert not api.deleted


NAMED = {"volumes": [{"Name": "volume", "Dest": "/data"}], "labels": {"user": "ok"}}


class MountDaemon(Daemon):
    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        if method == "POST" and path == "/volumes/create" and "Labels" not in kwargs["json_body"]:
            assert kwargs["json_body"] == {"Name": "volume", "IgnoreIfExists": True}
            self.objects["volume"] = {"Name": "volume", "CreatedAt": "explicit"}
            if self.outcomes["volume"] == "lost":
                raise PodmanError("lost reply")
            return Reply(self.objects["volume"], 201)
        if method == "DELETE" and path == "/volumes/volume" and "container" in self.objects:
            assert not kwargs.get("query")
            raise PodmanError("busy", 409)
        reply = super().request(method, path, **kwargs)
        if method == "POST" and path == "/containers/create":
            assert "volume" in self.objects
            self.objects["container"]["Mounts"] = [{"Type": "volume", "Name": "volume", "Destination": "/data"}]
        return reply


@pytest.mark.parametrize("kind", ["network", "volume"])
def test_shared_requires_valid_name(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    api = Daemon(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    monkeypatch.setattr(life, "_new_name", lambda: kind)
    ledger.create(kind, None, {"labels": {"user": "ok"}})
    (intent,) = ledger.intents
    field = "name" if kind == "network" else "Name"
    api.objects[kind][field] = "tc invalid"
    with pytest.raises(PodmanError, match="inspect identity"):
        intent.shared(api)
    api.objects[kind][field] = "other"
    assert not intent.shared(api)
    assert not api.deleted


@pytest.mark.parametrize("kind", ["network", "volume"])
@pytest.mark.parametrize(
    "mode", ["detach", "external", "external-detach", "replacement", "mismatch", "unrelated", "outage", *RENEWED]
)
def test_shared_cleanup(kind: str, mode: str, monkeypatch: pytest.MonkeyPatch) -> None:
    clock = 0.0
    polls: list[float] = []
    retries: list[float] = []
    probes: list[float] = []
    trajectory = RENEWED.get(mode)
    cid = "a" * 64
    external = mode in ("external", "external-detach")
    labels = {} if external else {life._SESSION: "b" * 48, life._TOKEN: "c" * 48}
    sibling = {
        "Id": cid,
        "Config": {"Labels": labels},
        "Mounts": [{"Type": "volume", "Name": "volume"}],
        "NetworkSettings": {"Networks": {"network": {"NetworkID": "2" * 64}}},
    }

    def advance(delay: float) -> None:
        nonlocal clock
        clock += delay
        assert clock < 100
        if mode == "replacement" and clock >= 28:
            api.objects[kind]["CreatedAt" if kind == "volume" else "id"] = "d" * 64

    class Shared(Daemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if mode == "outage" and clock >= 28:
                raise PodmanError("unreachable")
            assert not external or path == "/containers/json" or path.startswith(f"/{kind}s/")
            attached = not (
                (mode == "detach" and clock >= 60) or (mode == "external-detach" and polls and clock >= polls[0] + 10)
            )
            if path == "/containers/json":
                assert method == "GET"
                assert kwargs["query"]["all"] == "true"
                assert json.loads(kwargs["query"]["filters"]) == {kind: [kind], "label": [life._SESSION]}
                polls.append(clock)
                with life._volume_lock(clock + 1):
                    pass  # The poll must not hold the coordination lock.
                visible = trajectory[len(polls) - 1] == "managed" if trajectory else attached
                return Reply([{"Id": cid, "Labels": labels}] if visible else [])
            if path == f"/containers/{cid}/json":
                assert method == "GET"
                probes.append(clock)
                if mode == "unrelated":
                    return Reply(dict(sibling, Mounts=[{"Type": "bind", "Name": "volume"}], NetworkSettings={}))
                return Reply(dict(sibling, Id="f" * 64) if mode == "mismatch" else sibling)
            if method == "DELETE":
                assert path == f"/{kind}s/{kind}"  # NetworkRm checks usage by name, not ID.
                retries.append(clock)
                assert mode != "replacement" or clock < 28
                assert not kwargs.get("query")
                busy = trajectory[len(polls) - 1] != "free" if trajectory and polls else attached
                if busy:
                    raise PodmanError("busy", 409 if kind == "volume" else 500)
            return super().request(method, path, **kwargs)

    api = Shared(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    monkeypatch.setattr(life, "_new_name", lambda: kind)
    ledger.create(kind, None, {"labels": {"user": "ok"}})
    original = json.loads(json.dumps(api.objects))
    monkeypatch.setattr(time, "monotonic", lambda: clock)
    monkeypatch.setattr(time, "sleep", advance)
    ledger.cleanup()
    _check_renewal(mode, clock, polls, probes, retries, api, original)
    assert api.deleted == ([kind] if mode in ("detach", "external-detach", "renewed-detach") else [])
    assert (kind in api.objects) == (kind not in api.deleted)
    assert not external or retries[-len(polls) :] == polls
    elapsed = [t - polls[0] for t in polls]
    assert mode != "external-detach" or elapsed == [0, 5, 10]
    assert mode != "external" or elapsed == [0, 5, 10, 15]
    assert 0 < len(polls) < 25
    assert (clock >= 60) == (mode == "detach")
    assert [item.kind for item in ledger.intents] == [kind]


def _check_renewal(
    mode: str,
    clock: float,
    polls: list[float],
    probes: list[float],
    retries: list[float],
    api: Daemon,
    original: dict[str, Any],
) -> None:
    if mode not in RENEWED:
        return
    start = polls[0]
    assert polls == [start + t for t in (0, 5, 10, 15, 20)]
    assert probes == polls[:2]
    assert [t for t in retries if t >= start] == polls[2:]
    assert clock == polls[-1] == probes[-1] + 15
    assert api.objects == ({} if mode == "renewed-detach" else original)


@pytest.mark.parametrize("cleanup_first", [True, False])
def test_volume_race(cleanup_first: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    api = MountDaemon(("owned",) * 3)
    prior, sibling = life._Ledger(api), life._Ledger(api)
    prior.ready()
    sibling.ready()
    monkeypatch.setattr(life, "_new_name", lambda: "volume")
    original = prior.create("volume", None, {})
    waiting = threading.Event()
    import fcntl

    flock = fcntl.flock
    request = api.request
    paused = threading.Event()
    release = threading.Event()

    def observe_lock(fd: int, flags: int) -> None:
        assert flags == fcntl.LOCK_EX | fcntl.LOCK_NB
        assert not os.get_inheritable(fd)
        try:
            flock(fd, flags)
        except BlockingIOError:
            waiting.set()
            raise

    def pause(method: str, path: str, **kwargs: Any) -> Any:
        result = request(method, path, **kwargs)
        if path == "/volumes/volume/json" and not paused.is_set():
            paused.set()
            assert waiting.wait(2)
        if method == "DELETE" and path == "/volumes/volume":
            release.set()
        return result

    monkeypatch.setattr(fcntl, "flock", observe_lock)
    monkeypatch.setattr(api, "request", pause)
    with ThreadPoolExecutor(2) as pool:
        if cleanup_first:
            sweep = pool.submit(prior.cleanup)
            assert paused.wait(2)
        attach = pool.submit(sibling.create, "container", "container", NAMED)
        if not cleanup_first:
            assert paused.wait(2)
            sweep = pool.submit(prior.cleanup)
        attach.result(timeout=3)
        assert waiting.is_set()
        assert (api.objects["volume"] == original) != cleanup_first
        sibling.cleanup()
        sweep.result(timeout=3)
    assert release.is_set()
    assert api.objects == ({"volume": {"Name": "volume", "CreatedAt": "explicit"}} if cleanup_first else {})


def test_managed_destination_is_resolved_before_container_post(monkeypatch: pytest.MonkeyPatch) -> None:
    api = MountDaemon(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    monkeypatch.setattr(life, "_new_name", lambda: "volume")
    payload: dict[str, Any] = {"volumes": [{"Dest": "/data", "Options": ["rw"]}], "labels": {"user": "ok"}}
    ledger.create("container", "container", payload)
    assert [item.kind for item in ledger.intents] == ["volume", "container"]
    volume, container = api.posts
    assert volume["Name"] == "volume"
    assert volume["Labels"][life._TOKEN] != container["labels"][life._TOKEN]
    assert container["volumes"] == [{"Name": "volume", "Dest": "/data", "Options": ["rw"]}]
    assert "Name" not in payload["volumes"][0]
    ledger.cleanup()
    assert api.deleted == ["container", "volume"]


@pytest.mark.parametrize("alias", ["Id", "ID"])
@pytest.mark.parametrize("value", [..., "opaque", None, False, 0, "", [], {}, [1]])
@pytest.mark.parametrize("stage", ["managed", "named", "existing", "reply", "readback"])
def test_mount_identity(stage: str, alias: str, value: object, monkeypatch: pytest.MonkeyPatch) -> None:
    class Inspected(MountDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if not path.startswith("/volumes/") or method == "DELETE" or reply.status == 404:
                return reply
            after = "container" in self.objects
            inject = (
                (stage in ("managed", "named") and after)
                or (stage == "reply" and method == "POST")
                or stage == "existing"
                or (stage == "readback" and method == "GET" and not after)
            )
            if value is not ... and (value == "opaque" or inject):
                return Reply({**reply.json(), alias: value}, reply.status)
            return reply

    monkeypatch.setattr(life, "_new_name", lambda: "volume")
    api = Inspected(("existing" if stage in ("named", "existing") else "owned", "owned", "owned"))
    ledger = life._Ledger(api)
    ledger.ready()
    payload = {**NAMED, "volumes": [{"Dest": "/data"}]} if stage == "managed" else NAMED
    valid = value is ... or value == "opaque"
    if valid:
        ledger.create("container", "container", payload)
    else:
        with pytest.raises(PodmanError):
            ledger.create("container", "container", payload)
    retained = ["container"] if valid or stage in ("managed", "named") else []
    if stage == "managed":
        retained.insert(0, "volume")
    assert [item.kind for item in ledger.intents] == retained
    ledger.cleanup()
    assert api.deleted == retained[::-1]
    assert list(api.objects) == ([] if stage == "managed" else ["volume"])


@pytest.mark.parametrize("labels", [None, {}, {"user": "ok"}, False, [], {"user": 0}])
def test_external_mount_labels(labels: object) -> None:
    api = MountDaemon(("existing", "owned", "owned"))
    api.objects["volume"].update(Labels=labels, Mountpoint="")
    ledger = life._Ledger(api)
    ledger.ready()
    if labels is None or labels in ({}, {"user": "ok"}):
        ledger.create("container", "container", NAMED)
        assert [item.kind for item in ledger.intents] == ["container"]
    else:
        with pytest.raises(PodmanError):
            ledger.create("container", "container", NAMED)
        assert not ledger.intents
    ledger.cleanup()
    assert list(api.objects) == ["volume"]


@pytest.mark.parametrize("outcome", ["owned", "lost"])
def test_explicit_create_is_never_owned(outcome: str) -> None:
    api = MountDaemon((outcome, "owned", "owned"))
    ledger = life._Ledger(api)
    ledger.ready()
    if outcome == "lost":
        with pytest.raises(PodmanError, match="lost reply"):
            ledger.create("container", "container", NAMED)
    else:
        ledger.create("container", "container", NAMED)
    assert all(item.kind != "volume" for item in ledger.intents)
    ledger.cleanup()
    assert api.objects == {"volume": {"Name": "volume", "CreatedAt": "explicit"}}


@pytest.mark.parametrize("fault", ["missing", "mount", "replacement", "external", "lost"])
def test_verify_mount(fault: str) -> None:
    class Changed(MountDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            result = super().request(method, path, **kwargs)
            if path == "/containers/create":
                if fault == "mount":
                    self.objects["container"]["Mounts"] = []
                if fault == "replacement":
                    self.objects["volume"]["CreatedAt"] = "replacement"
            return result

    api = Changed(("existing", "owned", "lost" if fault == "lost" else "owned"))
    ledger = life._Ledger(api)
    ledger.ready()
    if fault == "missing":
        del api.objects["volume"]["CreatedAt"]
    if fault == "external":
        ledger.create("container", "container", NAMED)
    else:
        with pytest.raises(PodmanError):
            ledger.create("container", "container", NAMED)
    ledger.cleanup()
    assert list(api.objects) == ["volume"]
    assert api.deleted == ([] if fault == "missing" else ["container"])


def test_lost_volume_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    class LostDelete(Daemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "DELETE":
                raise PodmanError("lost response")
            return reply

    api = LostDelete(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    monkeypatch.setattr(life, "_new_name", lambda: "volume")
    ledger.create("volume", None, {})
    ledger.cleanup()
    assert api.deleted == ["volume"]


@pytest.fixture
def runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    # Use an isolated filesystem root for the directory walk, not a real user lock.
    original = os.open

    def isolated(path: str, *args: Any, **kwargs: Any) -> int:
        return original(str(tmp_path) if path == "/" else path, *args, **kwargs)

    monkeypatch.setattr(os, "open", isolated)
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/fallback")
    (tmp_path / "fallback").mkdir(mode=0o700)
    directory = tmp_path / "run" / "user" / str(os.geteuid())
    directory.parent.parent.mkdir(mode=0o755)
    directory.parent.mkdir(mode=0o755)
    directory.mkdir(mode=0o700)
    return directory


def test_volume_lock_file(runtime: Path, tmp_path: Path) -> None:
    with life._volume_lock(time.monotonic() + 1):
        (lock,) = runtime.iterdir()
        original = lock.stat()
        assert original.st_mode & 0o7777 == 0o600
        assert original.st_size == 0
    assert lock.stat().st_ino == original.st_ino
    assert not list((tmp_path / "fallback").iterdir())
    runtime.rename(runtime.with_name("absent"))
    with life._volume_lock(time.monotonic() + 1):
        assert (tmp_path / "fallback" / lock.name).is_file()


@pytest.mark.parametrize("target", ["directory", "file"])
def test_foreign_owner(runtime: Path, target: str, monkeypatch: pytest.MonkeyPatch) -> None:
    lock = runtime / "testcontainers.libpod.volumes.lock"
    lock.touch(mode=0o600)
    inode = (runtime if target == "directory" else lock).stat().st_ino
    original = os.fstat

    def foreign(fd: int) -> os.stat_result:
        info = original(fd)
        if info.st_ino == inode:
            return os.stat_result((*info[:4], os.geteuid() + 1, *info[5:]))
        return info

    monkeypatch.setattr(os, "fstat", foreign)
    with pytest.raises(PodmanError), life._volume_lock(time.monotonic() + 1):
        pytest.fail("accepted a foreign owner")


@pytest.mark.parametrize("fault", ["parent", "directory", "alias", "link", "hardlink", "mode", "fifo", "relative"])
def test_unsafe_coordination(runtime: Path, fault: str, monkeypatch: pytest.MonkeyPatch) -> None:
    lock = runtime / "testcontainers.libpod.volumes.lock"
    if fault == "parent":
        runtime.parent.chmod(0o777)
    elif fault == "directory":
        runtime.chmod(0o750)
    elif fault == "alias":
        target = runtime.rename(runtime.with_name("other"))
        runtime.symlink_to(target)
    elif fault == "link":
        lock.symlink_to("missing")
    elif fault == "hardlink":
        lock.touch(mode=0o600)
        (runtime / "other").hardlink_to(lock)
    elif fault == "mode":
        lock.touch()
        lock.chmod(0o640)
    elif fault == "fifo":
        os.mkfifo(lock, 0o600)
    else:
        runtime.rmdir()
        monkeypatch.setenv("XDG_RUNTIME_DIR", "relative")
    api = Daemon(("owned",) * 3)
    ledger = life._Ledger(api)
    ledger.ready()
    with pytest.raises(PodmanError):
        ledger.create("volume", None, {})
    assert not api.posts


def test_volume_lock_timeout() -> None:
    api = Daemon(("owned",) * 3)
    api.timeout = 0.02
    ledger = life._Ledger(api)
    ledger.ready()
    with life._volume_lock(time.monotonic() + 3), pytest.raises(PodmanError, match="coordination"):
        ledger.create("container", "container", NAMED)
    assert not api.posts


def test_unavailable(tmp_path: Path) -> None:
    with pytest.raises(PodmanError):
        life.get_session(PodmanTransport(str(tmp_path / "missing"), timeout=1))


def _interrupt_requests(session: life.PodmanSession, started: threading.Event, monkeypatch: pytest.MonkeyPatch) -> None:
    def interrupt(*args: Any, **kwargs: Any) -> None:
        assert started.wait(3)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(Future, "result", interrupt)
        for _ in range(2):
            with pytest.raises(KeyboardInterrupt):
                session.create("volume", None, {})


def _assert_fork_closed(session: life.PodmanSession) -> None:
    pid = os.fork()
    if not pid:
        os._exit(int(session._channel.fileno() != -1 or session._lease.fileno() != -1))
    assert os.waitpid(pid, 0)[1] == 0


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded.*:DeprecationWarning")
@pytest.mark.parametrize("mode", ["lost", "inflight", "cancel"])
def test_ipc(tmp_path: Path, mode: str, monkeypatch: pytest.MonkeyPatch) -> None:
    objects: dict[str, Any] = {}
    deleted = threading.Event()
    started = threading.Event()
    release = threading.Event()
    prefix = "/v5.4.2/libpod"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            pass

        def do_GET(self) -> None:
            if self.path == prefix + "/_ping":
                self.send_response(200)
                self.send_header("Libpod-API-Version", "5.4.2")
                self.end_headers()
                self.wfile.write(b"OK")
            elif self.path == prefix + "/info":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(
                    b'{"version":{"APIVersion":"5.4.2","Version":"5.4.2"},"host":{"os":"linux","security":{"rootless":true}}}'
                )
            else:
                obj = objects.get(self.path.split("/")[-2])
                self.send_response(200 if obj else 404)
                self.end_headers()
                self.wfile.write(json.dumps(obj).encode())

        def do_POST(self) -> None:
            assert self.path == prefix + "/volumes/create"
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if len(objects) == 1:
                started.set()
                assert release.wait(3)
            obj = objects[body["Name"]] = dict(body, CreatedAt="first", Driver="local", Mountpoint="/volume")
            self.send_response(201)
            self.end_headers()
            self.wfile.write(json.dumps(obj).encode())

        def do_DELETE(self) -> None:
            del objects[self.path.split("/")[-1]]
            self.send_response(204)
            self.end_headers()
            deleted.set()

    path = str(tmp_path / "api")
    with socketserver.UnixStreamServer(path, Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            api = PodmanTransport(path, timeout=2)
            session = life.get_session(api)
            assert life.get_session(api) is session
            with pytest.raises(PodmanError):
                session.create("volume", "..", {})
            first = session.create("volume", None, {})
            assert first == objects[first["Name"]]
            if mode != "lost":
                _interrupt_requests(session, started, monkeypatch)
                if mode == "cancel":
                    release.set()
                    third = session.create("volume", None, {})
                    assert third == objects[third["Name"]]
                    assert len(objects) == 3
                    assert not deleted.is_set()
            else:
                session._channel.close()
                assert not deleted.wait(0.25)
            _assert_fork_closed(session)
            assert not deleted.is_set()
            # The lease alone signals owner EOF even if the command channel
            # is still open, including while a discarded POST is in flight.
            session._lease.close()
            release.set()
            assert deleted.wait(4)
            assert session._process.wait(timeout=4) == 0
            assert not objects
            with pytest.raises(PodmanError, match="Lost"):
                session.create("volume", "v", {})
        finally:
            release.set()
            server.shutdown()
            thread.join()
