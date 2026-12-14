"""Finite allocation model and production replay. Run with the lifecycle suite.

Run both suites: uv run --no-sync pytest tests/core/test_podman_{allocation,lifecycle}.py
Checker: project Python >=3.11, itertools exhaustive product. EVENTS and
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
test_id_visibility replays the unverified branch of test_model_visibility
for a lost network or container POST. A name match binds the full ID in
_Intent.remove but leaves it unverified through two ID misses (optionally
preceded by malformed data). Only matching ID, name and both labels allow
deletion; a replacement or foreign label ends cleanup without deletion.
A successful exact readback instead makes a later 404 terminal, as replayed by
three-kind test_transitions (missing) and test_verified_absence.

PARTIAL_VOLUMES replays every subset of required 201 fingerprint fields
against complete readback, delayed visibility, or a change to each known
field (also with Name omitted but both ownership labels present). A complete matching
inspect seals the fingerprint. An incomplete inspect cannot authorize DELETE
or retire the intent, even if a known field appears to conflict.
VOLUME_NAMES varies the labelled 201 name and one known Driver or Id change.
Only an exact name permits create. Missing or malformed names allow recovery
by matching inspect; a valid different name rules out both targets permanently.
Name syntax includes only ASCII alphanumerics initially, then also _, . and -.
Invalid inspect names leave cleanup pending on both name and full ID routes.
test_volume_reply_name replays _Ledger.create, reconciliation and EOF cleanup.

NETWORK_REPLIES crosses the same labelled name classes with full, missing
and malformed 200 IDs, two possible visible IDs and immediate, 404 or
incomplete visibility. test_network_reply_name replays _Ledger.create,
_Intent.reconcile and cleanup. Delays last through the first cleanup poll.
A full ID fixes the lookup route even without a usable name. Only agreeing
ID and requested-name inspections may precede a non-forced named DELETE.

LABEL_TRACES varies one optional POST label, immediate or malformed
readback through the first cleanup poll, and one definitive observation.
Only positive facts constrain the first complete inspect. Once confirmed,
even a change to an inspect-only label blocks cleanup. test_label_trace
replays _Ledger.create and cleanup; test_network_removal_labels checks
prompt removal against the same canonical labels on both lookup routes.
"""

import secrets
import sys
import time
from itertools import combinations, product
from typing import Any

import pytest

from testcontainers.core import _podman_lifecycle as life
from testcontainers.core._podman import PodmanNetwork
from testcontainers.core._podman_transport import PodmanError, PodmanTransport

from .test_podman_lifecycle import Reply

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Native rootless Podman requires Linux")
COLLISIONS = ("occupied", "conflict")
EVENTS = (*COLLISIONS, "success", "lost", "absent", "mismatch", "malformed", "server", "bare409")
NAMES = ("tc-" + "0" * 26, "tc-" + "1" * 26)


VISIBILITY = tuple(product(("miss", "error"), ("miss", "malformed", "partial", "bad-name"), ("owned", "replacement")))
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
ONE_SIDED_IDS: tuple[object, ...] = ([], {}, None, False, 0, "", [1], "opaque")
PARTIAL_VOLUMES = tuple(
    ((*missing, "Name") if missing_name else missing, event, changed)
    for count in range(len(VOLUME_FIELDS) + 1)
    for missing in combinations(VOLUME_FIELDS, count)
    for event in VOLUME_TRACES
    for changed in (VOLUME_FIELDS if event == "changed" else (None,))
    if changed not in missing
    for missing_name in ((False, True) if changed else (False,))
)


INCOMPLETE_NAMES = (..., None, [1], 0, "", "tc invalid", "../tc", " tc", "tc\n", "_tc", "tc/other", "tç")
CONFLICT_NAMES = (NAMES[1], "1.a_B-c")
REPLY_NAMES = (*INCOMPLETE_NAMES, NAMES[0], *CONFLICT_NAMES)
VOLUME_NAMES = tuple(product(REPLY_NAMES, (None, "Driver", "Id")))
NETWORK_ID = "0" * 64
NETWORK_REPLIES: tuple[tuple[object, object, str, str], ...] = tuple(
    product(
        REPLY_NAMES,
        (NETWORK_ID, ..., None, [], "", "0" * 12, "x" * 64),
        (NETWORK_ID, "1" * 64),
        ("immediate", "miss", "partial"),
    )
)


LABEL_TRACES = tuple(
    (kind, extra, delayed, change)
    for kind, extra, delayed in product(("volume", "network"), (None, [1], "valid"), (False, True))
    for change in (
        None,
        "known",
        "extra",
        life._SESSION,
        life._TOKEN,
        "Driver" if kind == "volume" else "id",
        "after",
        "added",
    )
    if change not in ("after", "added") or not delayed
)


def label_model(extra: object, delayed: bool, change: str | None) -> tuple[bool, bool]:
    known = {life._SESSION, life._TOKEN, "known", "identity"}
    if extra == "valid":
        known.add("extra")
    complete = known | {"canonical", "extra"}
    conflict = "identity" if change in ("Driver", "id") else change
    visible = complete - {conflict}
    confirmed = not delayed and known <= visible
    # Malformed polls cannot add or discard facts before the definitive poll.
    if not confirmed:
        return False, known <= visible
    cleanup = visible.copy()
    if change == "after":
        cleanup.remove("canonical")
    if change == "added":
        cleanup.add("new")
    return True, cleanup == visible


def test_model_labels() -> None:
    for _, extra, delayed, change in LABEL_TRACES:
        confirmed, deleted = label_model(extra, delayed, change)
        assert not delayed or not confirmed
        assert deleted == (change is None or (change == "extra" and extra != "valid"))
        assert not confirmed or deleted or change in ("after", "added")


def network_reply_model(name: object, identity: object, visible: str, delay: str) -> tuple[bool, str, bool]:
    bound = identity == NETWORK_ID
    consistent = name not in CONFLICT_NAMES and (not bound or visible == identity)
    matched = delay == "immediate" and consistent
    confirmed = matched and name == NAMES[0] and bound
    lookup = NETWORK_ID if bound else visible if matched else NAMES[0]
    return confirmed, lookup, consistent


def test_model_network_reply() -> None:
    for name, identity, visible, delay in NETWORK_REPLIES:
        confirmed, lookup, deleted = network_reply_model(name, identity, visible, delay)
        if identity == NETWORK_ID:
            assert lookup == identity
            assert not deleted or visible == identity
        if name in CONFLICT_NAMES:
            assert not deleted
        assert confirmed == (delay == "immediate" and name == NAMES[0] and identity == visible)
        assert deleted == (name not in CONFLICT_NAMES and (identity != NETWORK_ID or identity == visible))


def volume_name_model(name: object, changed: str | None) -> tuple[bool, list[str]]:
    confirmed = name == NAMES[0] and changed is None
    recoverable = name in INCOMPLETE_NAMES
    deleted = [NAMES[0]] if confirmed or (recoverable and changed is None) else []
    return confirmed, deleted


def test_model_volume_name() -> None:
    for name, changed in VOLUME_NAMES:
        confirmed, deleted = volume_name_model(name, changed)
        assert confirmed == (name == NAMES[0] and bool(deleted))
        assert set(deleted) <= {NAMES[0]}
        assert bool(deleted) == (changed is None and name not in CONFLICT_NAMES)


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


@pytest.mark.parametrize("kind,extra,delayed,change", LABEL_TRACES)
def test_label_trace(
    kind: str, extra: object, delayed: bool, change: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    name = NAMES[0]
    key = "Labels" if kind == "volume" else "labels"
    confirmed, deleted = label_model(extra, delayed, change)

    class Labelled(AllocationDaemon):
        polls = 0

        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                current = reply.json()
                labels = {**current[key], "known": "fixed"}
                result = {**current, key: {**labels, "extra": extra}}
                current[key] = {**labels, "extra": "valid", "canonical": "inspect-only"}
                if change in ("known", "extra", life._SESSION, life._TOKEN):
                    current[key][change] = "other"
                elif change in ("Driver", "id"):
                    current[change] = "1" * 64
                return Reply(result, reply.status)
            if method == "GET" and self.objects and delayed:
                self.polls += int(self.ledger.closed)
                if self.polls < 2:
                    return Reply({**reply.json(), key: {life._TOKEN: "foreign", "extra": []}})
            return reply

    api = Labelled(kind, ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    if confirmed:
        assert api.ledger.create(kind, None, {}) == api.objects[name]
        if change in ("after", "added"):
            api.objects[name][key]["canonical" if change == "after" else "new"] = "changed"
    else:
        with pytest.raises(PodmanError):
            api.ledger.create(kind, None, {})
    (intent,) = api.ledger.intents
    assert intent.verified == confirmed
    api.ledger.cleanup()
    assert not delayed or api.polls >= 2
    assert api.deleted == ([name] if deleted else [])


@pytest.mark.parametrize("mismatch", [None, NETWORK_ID, NAMES[0]])
def test_network_removal_labels(mismatch: str | None, monkeypatch: pytest.MonkeyPatch) -> None:
    class Network(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                current = reply.json()
                current["labels"]["canonical"] = "inspect-only"
                return Reply({**current, "labels": {**current["labels"], "canonical": []}})
            if method == "GET" and self.objects and path == f"/networks/{mismatch}/json" and removing:
                current = reply.json()
                return Reply({**current, "labels": {**current["labels"], "canonical": "changed"}})
            return reply

    api = Network("network", ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    removing = False
    result = api.ledger.create("network", None, {})
    network = PodmanNetwork(api, result["id"], result["name"], result["labels"])
    removing = True
    if mismatch:
        with pytest.raises(PodmanError, match="identity"):
            network.remove()
    else:
        network.remove()
    api.ledger.cleanup()
    assert api.deleted == ([] if mismatch else [NAMES[0]])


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


@pytest.mark.parametrize("name", REPLY_NAMES)
@pytest.mark.parametrize("kind", ["network", "volume"])
@pytest.mark.parametrize("foreign", [life._SESSION, life._TOKEN])
def test_reply_requires_both_labels(name: object, kind: str, foreign: str) -> None:
    item = life._Intent(kind, NAMES[0], "session")
    labels = {life._SESSION: item.session, life._TOKEN: item.token, foreign: "other"}
    network = kind == "network"
    reply: dict[str, Any] = {"labels": labels, "id": NETWORK_ID} if network else {"Labels": labels, "Driver": "local"}
    if name is not ...:
        reply["name" if network else "Name"] = name
    assert not item.matches(reply, provisional=True)
    assert not item.identity
    assert not item.fingerprint
    assert not item.create_name_conflict


@pytest.mark.parametrize("name,identity,visible,delay", NETWORK_REPLIES)
def test_network_reply_name(
    name: object, identity: object, visible: str, delay: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    requested = NAMES[0]
    confirmed, lookup, deleted = network_reply_model(name, identity, visible, delay)
    lookups: list[str] = []
    fields = {k: v for k, v in (("name", name), ("id", identity)) if v is not ...}

    class Network(AllocationDaemon):
        posts = 0
        polls = 0

        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if method == "POST":
                self.posts += 1
                current = super().request(method, path, **kwargs).json()
                current["id"] = visible
                return Reply({"labels": current["labels"], **fields})
            if method == "GET" and self.objects:
                lookups.append(path)
                self.polls += int(self.ledger.closed)
                current = self.objects[requested]
                if self.polls < 2:
                    if delay == "miss":
                        return Reply(None, 404)
                    if delay == "partial":
                        return Reply({"id": "2" * 64, "name": requested})
                return Reply(current)
            if method == "DELETE":
                assert deleted
                assert path == f"/networks/{requested}"
                assert lookups[-2:] == [f"/networks/{visible}/json", f"/networks/{requested}/json"]
            return super().request(method, path, **kwargs)

    api = Network("network", ("success", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(time, "sleep", lambda _: None)
    if confirmed:
        assert api.ledger.create("network", None, {}) == api.objects[requested]
    else:
        with pytest.raises(PodmanError):
            api.ledger.create("network", None, {})
    (intent,) = api.ledger.intents
    assert intent.path == f"/networks/{lookup}"
    assert intent.verified == (identity == NETWORK_ID and delay == "immediate" and deleted)
    first = NETWORK_ID if identity == NETWORK_ID else requested
    assert set(lookups) == {f"/networks/{first}/json"}
    lookups.clear()
    api.ledger.cleanup()
    assert api.posts == 1
    routes = [lookup] if delay == "immediate" else [lookup, lookup]
    if deleted:
        routes.extend([visible, requested] if lookup == requested else [requested])
    assert lookups == [f"/networks/{key}/json" for key in routes]
    assert api.deleted == ([requested] if deleted else [])
    assert bool(api.objects) != deleted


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
            self.posts += int(method == "POST")
            if method == "GET" and self.objects:
                if not self.ledger.closed:
                    if readback == "error":
                        raise PodmanError("inspect failed")
                    return Reply(None, 404)
                self.polls += 1
                if self.polls == 1:
                    if first == "bad-name":
                        field = "name" if kind == "network" else "Name"
                        return Reply({**self.objects[NAMES[0]], field: "../tc"})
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


@pytest.mark.parametrize("kind", ["network", "container"])
@pytest.mark.parametrize("malformed", ["none", "empty", "name", "id"])
@pytest.mark.parametrize("final", ["owned", "replacement", "conflict", life._SESSION, life._TOKEN])
def test_id_visibility(kind: str, malformed: str, final: str, monkeypatch: pytest.MonkeyPatch) -> None:
    name = NAMES[0]
    named = f"/{kind}s/{name}"
    exact = f"/{kind}s/{NETWORK_ID}"
    lookups: list[str] = []
    lag = [Reply({})] * int(malformed == "empty") + [Reply(None, 404), Reply(None, 404)]

    class Delayed(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            if method == "POST":
                assert not self.objects
                return super().request(method, path, **kwargs)
            if not self.ledger.closed:
                assert method == "GET"
                assert path == named + "/json"
                return Reply(None, 404)
            if method == "DELETE":
                assert not lag
                assert final == "owned"
                assert path == (named if kind == "network" else exact)
                assert kind == "container" or not kwargs.get("query")
                self.deleted.append(path)
                return Reply(None, 204)
            assert method == "GET"
            lookups.append(path)
            labels = self.objects[name]["labels"].copy()
            by_id = path == exact + "/json"
            observed = NAMES[1] if by_id and final == "conflict" else name
            if malformed == ("id" if by_id else "name") and lookups.count(path) == 1:
                observed = " tc"
            elif by_id and lag:
                return lag.pop(0)
            identity = "1" * 64 if by_id and final == "replacement" else NETWORK_ID
            if by_id and final in (life._SESSION, life._TOKEN):
                labels[final] = "foreign"
            if kind == "network":
                return Reply({"name": observed, "id": identity, "labels": labels})
            return Reply({"Name": observed, "Id": identity, "Config": {"Labels": labels}})

    api = Delayed(kind, ("lost", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES[:1]).__next__)
    ticks = iter(range(500))
    monkeypatch.setattr(time, "monotonic", lambda: next(ticks) / 10)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    with pytest.raises(PodmanError, match="uncertain"):
        api.ledger.create(kind, name if kind == "container" else None, {})
    (intent,) = api.ledger.intents
    assert not intent.identity
    routes = [named] * (1 + (malformed == "name")) + [exact] * (len(lag) + 1 + (malformed == "id"))
    if kind == "network" and final == "owned":
        routes.append(named)
    api.ledger.cleanup()
    assert lookups == [route + "/json" for route in routes]
    assert intent.identity == NETWORK_ID
    assert intent.verified == (final == "owned")
    assert api.deleted == ([routes[-1]] if final == "owned" else [])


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


@pytest.mark.parametrize("alias", ["Id", "ID"])
@pytest.mark.parametrize(
    "posted,inspected,event",
    [
        (..., ..., "conflict"),
        ("opaque", "opaque", "conflict"),
        (..., ..., "success"),
        ("opaque", "opaque", "success"),
        ("opaque", "different", "mismatch"),
        *((a, b, "mismatch") for value in ONE_SIDED_IDS for a, b in ((value, ...), (..., value))),
        ([], [], "mismatch"),
        ([1], [1], "mismatch"),
    ],
)
def test_volume_collision_identity(
    alias: str, posted: object, inspected: object, event: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    posts: list[str] = []

    class Volume(AllocationDaemon):
        def request(self, method: str, path: str, **kwargs: Any) -> Any:
            reply = super().request(method, path, **kwargs)
            if method == "POST":
                posts.append(kwargs["json_body"]["Name"])
            if method == "POST" and len(posts) == 1:
                current = self.objects[NAMES[0]]
                result = current.copy()
                if posted is not ...:
                    result[alias] = posted
                if inspected is not ...:
                    current[alias] = inspected
                return Reply(result, 201)
            return reply

    # Only complete, matching foreign facts turn a 201 into a retry.
    tried, pending, deleted = model((event, "success"))
    api = Volume("volume", ("success" if event == "success" else "conflict", "success"))
    monkeypatch.setattr(life, "_new_name", iter(NAMES).__next__)
    monkeypatch.setattr(time, "monotonic", iter(range(500)).__next__)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    if event == "mismatch":
        with pytest.raises(PodmanError):
            api.ledger.create("volume", None, {})
    else:
        assert api.ledger.create("volume", None, {}) == api.objects[tried[-1]]
    assert posts == tried
    assert [item.name for item in api.ledger.intents] == pending
    api.ledger.cleanup()
    assert api.deleted == deleted
    assert set(api.objects) == set(tried) - set(deleted)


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
