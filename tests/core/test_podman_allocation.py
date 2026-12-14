"""Finite allocation model and production replay. Run with the lifecycle suite.

Run both suites: uv run --no-sync pytest tests/core/test_podman_{allocation,lifecycle}.py
Checker: project Python >=3.10, itertools exhaustive product. EVENTS and
NAMES configure 81 two-step traces replayed for each resource kind.
One serial helper, either kind, two candidate names, one EOF after the
request (including a lost reply), one stable occupant per name. _allocate
chooses a fresh candidate only on collision. _create journals before POST;
_Intent.reconcile and cleanup observe a trusted daemon within the existing
visibility bounds. The lifecycle suite separately covers delayed commits,
attachment, replacement, lease delivery and dependency order. No forgery,
helper death, or name swaps between inspect and delete are modeled.

VISIBILITY adds one valid POST, failed readback through reconciliation,
EOF, one inconclusive cleanup inspect and one definitive observation.
_Intent.remove must retain the provisional identity across the first poll
and delete only the matching object. test_visibility replays both kinds.
A successful readback instead makes a later 404 terminal, as replayed by
three-kind test_transitions (missing) and test_verified_absence.

PARTIAL_VOLUMES replays every subset of required 201 fingerprint fields
against complete readback, delayed visibility, or a change to each known
field (also with Name omitted but both ownership labels present). A complete matching
inspect seals the fingerprint. An incomplete inspect cannot authorize DELETE
or retire the intent, even if a known field appears to conflict.
VOLUME_NAMES varies the labelled 201 name and one known Driver or Id change.
Only an exact name permits create. Missing or malformed names allow recovery
by matching inspect; a different name rules out both targets permanently.
test_volume_reply_name replays _Ledger.create, reconciliation and EOF cleanup.
"""

import secrets
import sys
import time
from itertools import combinations, product
from typing import Any

import pytest

from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman_transport import PodmanError, PodmanTransport

from .test_podman_lifecycle import Reply

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Native rootless Podman requires Linux")
COLLISIONS = ("occupied", "conflict")
EVENTS = (*COLLISIONS, "success", "lost", "absent", "mismatch", "malformed", "server", "bare409")
NAMES = ("tc-" + "0" * 26, "tc-" + "1" * 26)


VISIBILITY = tuple(product(("miss", "error"), ("miss", "malformed", "partial"), ("owned", "replacement")))
# Event -> readback, cleanup observations. Reconciliation repeats the readback.
VOLUME_TRACES = {
    "owned": ("owned", ("owned",)),
    "miss": ("miss", ("owned",)),
    "delayed": ("partial", ("partial", "owned")),
    "malformed": ("partial", ("partial", "owned")),
    "foreign": ("foreign", ("foreign",)),
    "changed": ("replacement", ("replacement",)),
    "replaced": ("owned", ("replacement",)),
}
VOLUME_FIELDS = ("Driver", "Mountpoint", "CreatedAt")
PARTIAL_VOLUMES = tuple(
    ((*missing, "Name") if missing_name else missing, event, changed)
    for count in range(len(VOLUME_FIELDS) + 1)
    for missing in combinations(VOLUME_FIELDS, count)
    for event in VOLUME_TRACES
    for changed in (VOLUME_FIELDS if event == "changed" else (None,))
    if changed not in missing
    for missing_name in ((False, True) if changed else (False,))
)


VOLUME_NAMES = tuple(product((..., None, [1], 0, "", *NAMES), (None, "Driver", "Id")))


def volume_name_model(name: object, changed: str | None) -> tuple[bool, list[str]]:
    confirmed = name == NAMES[0] and changed is None
    recoverable = not isinstance(name, str) or not name
    deleted = [NAMES[0]] if confirmed or (recoverable and changed is None) else []
    return confirmed, deleted


def test_model_volume_name() -> None:
    for name, changed in VOLUME_NAMES:
        confirmed, deleted = volume_name_model(name, changed)
        assert confirmed == (name == NAMES[0] and bool(deleted))
        assert set(deleted) <= {NAMES[0]}
        assert bool(deleted) == (changed is None and name != NAMES[1])


def test_model_partial_volume() -> None:
    for missing, event, changed in PARTIAL_VOLUMES:
        readback, cleanup = VOLUME_TRACES[event]
        known = set(VOLUME_FIELDS).difference(missing)
        assert (changed in known) == (readback == "replacement")
        assert (readback == "owned") == (event in ("owned", "replaced"))
        definitive = next(obs for obs in cleanup if obs != "partial")
        assert (definitive == "owned") == (event in ("owned", "miss", "delayed", "malformed"))


def test_model_visibility() -> None:
    for readback, first, final in VISIBILITY:
        for initial in (readback, "owned"):
            verified = initial == "owned"
            pending = True
            deleted = False
            for observation in (first, final):
                if pending:
                    deleted = observation == "owned"
                    absent = verified and observation == "miss"
                    pending = not absent and observation not in ("owned", "replacement")
            assert not pending
            gone = verified and first == "miss"
            assert deleted == (not gone and final == "owned")


def test_ulid(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "time_ns", lambda: 1469918176385_000000)
    monkeypatch.setattr(secrets, "randbits", lambda bits: (1 << bits) - 1)
    assert life._new_name() == "tc-01ARYZ6S41" + "Z" * 16
    monkeypatch.setattr(time, "time_ns", lambda: 1 << 70)
    with pytest.raises(PodmanError):
        life._new_name()


def model(events: tuple[str, ...]) -> tuple[list[str], list[str], list[str]]:
    tried, pending, deleted = [], [], []
    for name, event in zip(NAMES, events, strict=True):
        tried.append(name)
        if event == "occupied":
            continue
        pending.append(name)
        if event == "conflict":
            pending.remove(name)
            continue
        if event in ("success", "lost", "malformed", "server"):
            deleted.append(name)
        break
    return tried, pending, deleted


def test_model_allocation() -> None:
    traces = 0
    for events in product(EVENTS, repeat=2):
        tried, pending, deleted = model(events)
        assert len(tried) == (2 if events[0] in COLLISIONS else 1)
        assert len(set(tried)) == len(tried)
        last = events[len(tried) - 1]
        assert bool(pending) == (last not in COLLISIONS)
        assert set(deleted) <= set(pending)
        assert bool(deleted) == (last in {"success", "lost", "malformed", "server"})
        traces += 1
    assert traces == 81


class AllocationDaemon(PodmanTransport):
    def __init__(self, kind: str, events: tuple[str, ...]):
        super().__init__("/unused")
        self.kind = kind
        self.events = dict(zip(NAMES, events, strict=True))
        self.objects: dict[str, Any] = {}
        self.deleted: list[str] = []
        self.ledger = life._Ledger(self)
        self.ledger.ready()

    def verify(self) -> dict[str, Any]:
        return {}

    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        _, collection, key, *_ = path.split("/")
        assert collection == self.kind + "s"
        body = kwargs.get("json_body", {})
        name = body.get("Name", body.get("name", key))
        if len(name) == 64:
            name = NAMES[int(name[0])]
        event = self.events[name]
        identity = str(NAMES.index(name)) * 64
        external = event in (*COLLISIONS, "mismatch")
        labels = {"owner": "other"} if external else body.get("Labels", body.get("labels"))
        obj = (
            {"Name": name, "CreatedAt": "birth", "Labels": labels, "Mountpoint": "/volume", "Driver": "local"}
            if self.kind == "volume"
            else {"name": name, "id": identity, "labels": labels}
        )
        if method == "GET":
            if event == "occupied":
                self.objects[name] = obj
            return Reply(self.objects.get(name), 200 if name in self.objects else 404)
        if method == "DELETE":
            assert not kwargs.get("query")
            assert not external
            self.deleted.append(name)
            del self.objects[name]
            return Reply(None, 204)
        assert method == "POST"
        assert event != "occupied"
        assert self.ledger.intents[-1].name == name
        if event not in ("absent", "bare409"):
            self.objects[name] = obj
        if self.kind == "network" and event in ("conflict", "bare409"):
            return Reply({"cause": "network exists", "response": 409, "message": "conflict"}, 409)
        if event == "bare409":
            raise PodmanError("conflict", 409)
        if event in ("absent", "lost", "mismatch", "server"):
            raise PodmanError("uncertain", 500 if event == "server" else None)
        return Reply({} if event == "malformed" else obj, 201 if self.kind == "volume" else 200)


def partial_volume_daemon(missing: tuple[str, ...], event: str, changed: str | None) -> AllocationDaemon:
    absent = missing[0] if missing else "CreatedAt"

    class Partial(AllocationDaemon):
        polls = 0

        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                result = {k: v for k, v in reply.json().items() if k not in missing}
                if event == "foreign":
                    reply.json()["Labels"] = {**result["Labels"], life._TOKEN: "other"}
                if changed is not None:
                    reply.json()[changed] = "different"
                return Reply(result, 201)
            if method == "GET" and self.objects and event == "miss" and not self.ledger.closed:
                return Reply(None, 404)
            if method == "GET" and self.objects and event in ("delayed", "malformed"):
                self.polls += int(self.ledger.closed)
                if self.polls < 2:
                    partial = reply.json().copy()
                    if event == "malformed":
                        partial["ID" if self.polls else "Id"] = []
                    else:
                        del partial[absent]
                        partial["Driver" if absent == "CreatedAt" else "CreatedAt"] = "inconclusive"
                    return Reply(partial)
            if method == "DELETE" and event in ("delayed", "malformed"):
                assert self.polls == 2
            return reply

    return Partial("volume", ("success", "success"))


@pytest.mark.parametrize(
    "missing,event,changed", PARTIAL_VOLUMES, ids=lambda v: "+".join(v) if isinstance(v, tuple) else None
)
def test_partial_volume(
    missing: tuple[str, ...], event: str, changed: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    api = partial_volume_daemon(missing, event, changed)
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    name = NAMES[0]
    readback, cleanup = VOLUME_TRACES[event]
    if readback == "owned":
        assert api.ledger.create("volume", None, {}) == api.objects[name]
        if event == "replaced":
            api.objects[name][missing[0] if missing else "CreatedAt"] = "replacement"
    else:
        with pytest.raises(PodmanError):
            api.ledger.create("volume", None, {})
    assert [item.name for item in api.ledger.intents] == [name]
    assert api.ledger.intents[0].verified == (readback == "owned")
    api.ledger.cleanup()
    assert api.deleted == ([name] if cleanup[-1] == "owned" else [])
    assert bool(api.objects) == (event in ("foreign", "changed", "replaced"))


@pytest.mark.parametrize("name,changed", VOLUME_NAMES)
def test_volume_reply_name(name: object, changed: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    class Named(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if method != "POST":
                assert path == f"/volumes/{NAMES[0]}" + ("/json" if method == "GET" else "")
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                current = reply.json()
                current["Id"] = "original"
                result = {k: current[k] for k in ("Labels", "Driver", "Id")}
                if name is not ...:
                    result["Name"] = name
                if changed:
                    current[changed] = "different"
                return Reply(result, 201)
            return reply

    api = Named("volume", ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    confirmed, deleted = volume_name_model(name, changed)
    if confirmed:
        assert api.ledger.create("volume", None, {}) == api.objects[NAMES[0]]
    else:
        with pytest.raises(PodmanError):
            api.ledger.create("volume", None, {})
    api.ledger.cleanup()
    assert api.deleted == deleted
    assert api.ledger.intents[0].verified == bool(deleted)


@pytest.mark.parametrize("changed", ["Driver", "Id"])
def test_malformed_volume_reply(changed: str, monkeypatch: pytest.MonkeyPatch) -> None:
    class Malformed(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                current = reply.json()
                current["Id"] = "original"
                result = dict(current, ID=[])
                del result["CreatedAt"]
                current[changed] = "different"
                return Reply(result, 201)
            return reply

    api = Malformed("volume", ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    with pytest.raises(PodmanError):
        api.ledger.create("volume", None, {})
    api.ledger.cleanup()
    assert not api.deleted


@pytest.mark.parametrize("kind", ["network", "volume"])
def test_verified_absence(kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    api = AllocationDaemon(kind, ("success", "success"))
    monkeypatch.setattr(life, "_new_name", lambda: NAMES[0])
    api.ledger.create(kind, None, {})
    api.objects.clear()
    assert api.ledger.intents[0].remove(api, time.monotonic() + 3)
    assert not api.deleted


@pytest.mark.parametrize("kind", ["network", "volume"])
@pytest.mark.parametrize("readback,first,final", VISIBILITY)
def test_visibility(kind: str, readback: str, first: str, final: str, monkeypatch: pytest.MonkeyPatch) -> None:
    class Delayed(AllocationDaemon):
        polls = 0
        posts = 0

        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if method == "POST":
                self.posts += 1
            if method == "GET" and self.objects:
                if not self.ledger.closed:
                    if readback == "error":
                        raise PodmanError("inspect failed")
                    return Reply(None, 404)
                self.polls += 1
                if self.polls == 1:
                    if first == "partial":
                        partial = self.objects[NAMES[0]].copy()
                        del partial["labels" if kind == "network" else "Driver"]
                        return Reply(partial)
                    return Reply(None, 404) if first == "miss" else Reply({})
                if final == "replacement":
                    self.objects[NAMES[0]]["id" if kind == "network" else "CreatedAt"] = "c" * 64
            if method == "DELETE":
                assert path == f"/{kind}s/{NAMES[0]}"
                assert final == "owned"
            return super().request(method, path, **kwargs)

    api = Delayed(kind, ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    with pytest.raises(PodmanError):
        api.ledger.create(kind, None, {})
    assert api.posts == 1
    api.ledger.cleanup()
    assert api.polls >= 2
    assert api.deleted == ([NAMES[0]] if final == "owned" else [])
    assert bool(api.objects) == (final == "replacement")


@pytest.mark.parametrize("kind", ["network", "volume"])
@pytest.mark.parametrize("fault", ["partial", "server", "transport"])
def test_uncertain_reply_with_occupant(kind: str, fault: str, monkeypatch: pytest.MonkeyPatch) -> None:
    class Uncertain(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                if fault == "partial":
                    # Even an exact foreign inspect cannot complete a broken create reply.
                    return Reply({"response": 409} if kind == "network" else {"Name": NAMES[0]}, reply.status)
                raise PodmanError("uncertain", 500 if fault == "server" else None)
            return reply

    api = Uncertain(kind, ("conflict", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES).__next__)
    with pytest.raises(PodmanError):
        api.ledger.create(kind, None, {})
    assert [item.name for item in api.ledger.intents] == [NAMES[0]]
    api.ledger.cleanup()
    assert list(api.objects) == [NAMES[0]]
    assert not api.deleted


@pytest.mark.parametrize("kind,events", tuple(product(("network", "volume"), product(EVENTS, repeat=2))))
def test_allocation(kind: str, events: tuple[str, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    api = AllocationDaemon(kind, events)
    tried, pending, deleted = model(events)
    names = iter(NAMES)
    generated = []

    def allocate() -> str:
        generated.append(next(names))
        return generated[-1]

    monkeypatch.setattr(life, "_new_name", allocate)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    if events[len(tried) - 1] == "success":
        assert api.ledger.create(kind, None, {}) == api.objects[tried[-1]]
    else:
        with pytest.raises(PodmanError):
            api.ledger.create(kind, None, {})
    assert generated == tried
    assert [item.name for item in api.ledger.intents] == pending
    api.ledger.cleanup()
    assert api.deleted == deleted
    assert set(api.objects) == {name for name in tried if api.events[name] in (*COLLISIONS, "mismatch")}
