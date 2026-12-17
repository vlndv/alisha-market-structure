"""Offline protocol boundaries, failure recovery and point-in-time access."""
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace

import pytest

from alisha.confirmation_journal import Entry, Journal, Registration, read_journal, verify
from alisha.confirmation_outcomes import ReleasedPrices
from alisha.confirmation_protocol import (
    PROSPECTIVE,
    REPLAY,
    SCHEMA,
    SPEC_SHA,
    Observation,
    ReplayIngress,
    fingerprint,
    planned_effect,
)
from alisha.confirmation_replay import Publisher
from alisha.confirmation_research import ReplayResearch
from alisha.trade_confirmation import RULES, SOURCE_SHA, STAGES, Alisha, Candidate, Location

AT = 1704110400
ID = "a" * 64


def obs(i=0, *, lag=0, prices=(99., 101., 98., 100.)):
    at = AT + i * 300
    return Observation.replay(at=at, source_id=f"{at:064x}", prices=prices,
                              archive_available_at=at + 86400, received_at=at + lag)


def entry(number, *, at=AT, kind="SESSION", subject="fixture", payload=None):
    return Entry(f"{number:064x}", kind, subject, at, at, payload or {})


@pytest.fixture
def journal(tmp_path):
    return Journal(tmp_path / "decisions.sqlite3", Registration("decisions", SOURCE_SHA))


def test_strategy_freeze_and_inactive_prospective_mode(journal):
    docs = Path(__file__).resolve().parents[1] / "docs" / "prospective_confirmation_v1"
    values = [(docs / n).read_bytes().replace(b"\r\n", b"\n") for n in (
        "FROZEN_STRATEGY_SPECIFICATION.md", "STATISTICAL_VALIDATION_PLAN.md",
    )]
    assert sha256(b"\0".join(values)).hexdigest() == SPEC_SHA
    assert planned_effect() == 194
    with pytest.raises(ValueError, match="frozen isolated replay"):
        Registration("decisions", SOURCE_SHA, mode=PROSPECTIVE).validate()
    with pytest.raises(ValueError, match="frozen isolated replay"):
        Journal(journal.path, replace(journal.registration, specification_sha256="e" * 64))
    with journal.writer() as append, pytest.raises(ValueError, match="classification"):
        append([entry(1, payload={"evidence_mode": PROSPECTIVE})])
    forged_packet = {"evidence_mode": PROSPECTIVE, "execution_authorized": True}
    with journal.writer() as append, pytest.raises(ValueError, match="violates the frozen"):
        append([entry(1, kind="DECISION", payload={"packet": forged_packet, "packet_hash": fingerprint(forged_packet)})])


def test_atomic_duplicate_and_seal_recovery(journal):
    with journal.writer() as append:
        append([entry(1)])
        with pytest.raises(ValueError, match="Duplicate"):
            append([entry(2), entry(1)])
        assert verify(journal.path)["records"] == 1
        assert append([entry(1)], resume=True) == 0
        with pytest.raises(ValueError, match="Duplicate"):
            append([entry(1, payload={"changed": 1})], resume=True)
        append([entry(3, kind="SEAL")])
        with pytest.raises(ValueError, match="sealed"):
            append([entry(4)])
    assert verify(journal.path)["sealed"]


def test_hash_chain_and_immutable_rows(journal):
    with journal.writer() as append:
        append([entry(1), entry(2)])
    with closing(sqlite3.connect(journal.path)) as db:
        for statement in ("UPDATE journal SET payload='{}'", "DELETE FROM journal",
                          "UPDATE registration SET document='{}'"):
            with pytest.raises(sqlite3.IntegrityError):
                db.execute(statement)
        db.execute("DROP TRIGGER no_update")
        db.execute("UPDATE journal SET payload='{\"tampered\":true}' WHERE seq=1")
        db.commit()
    with pytest.raises(ValueError, match="chain"):
        verify(journal.path)


def test_crash_leaves_only_committed_records_and_recovers(journal):
    with journal.writer() as append:
        append([entry(1)])
    child = """
import os,sqlite3,sys
db=sqlite3.connect(sys.argv[1])
db.execute('PRAGMA cache_size=8')
db.execute('BEGIN IMMEDIATE')
for i in range(2,60):
    db.execute('INSERT INTO journal VALUES (?,?,?,?,?,?,?,?,?,?,?)',
               (i,str(i),'SESSION','uncommitted',1,1,1,1,'a'*8000,'p','h'))
os._exit(47)
"""
    crashed = subprocess.run([sys.executable, "-B", "-c", child, str(journal.path)], check=False)
    assert crashed.returncode == 47
    reopened = Journal(journal.path, journal.registration)
    assert verify(reopened.path)["records"] == 1
    with reopened.writer() as append:
        assert append([entry(2)]) == 1


def test_concurrent_writers_and_resource_fence(journal, tmp_path, monkeypatch):
    def write(index):
        with journal.writer() as append:
            return append([entry(index)])

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert list(pool.map(write, (1, 2))) == [1, 1]
    assert verify(journal.path)["records"] == 2
    monkeypatch.setattr("alisha.confirmation_journal.MAX_ENTRIES", 2)
    with pytest.raises(ValueError, match="resource bound"):
        write(3)
    other = tmp_path / "foreign.sqlite3"
    with closing(sqlite3.connect(other)) as db:
        db.execute("CREATE TABLE preserved(a)")
    original = other.read_bytes()
    with pytest.raises(ValueError, match="dedicated"):
        Journal(other, journal.registration)
    assert other.read_bytes() == original


def test_candle_visibility_duplicates_corrections_and_out_of_order():
    ingress = ReplayIngress()
    first = obs(lag=120)
    with pytest.raises(ValueError, match="Future"):
        ingress.accept(first, AT)
    assert ingress.accept(first, AT + 120)
    assert not ingress.accept(first, AT + 120)
    with pytest.raises(ValueError, match="Correction"):
        ingress.accept(obs(lag=120, prices=(99., 102., 98., 101.)), AT + 120)
    assert ingress.accept(obs(2), AT + 600)
    with pytest.raises(ValueError, match="Out-of-order"):
        ingress.accept(obs(1, lag=301), AT + 601)
    with pytest.raises(ValueError, match="completed"):
        ingress.accept(replace(obs(3), completed=False), AT + 900)
    with pytest.raises(ValueError, match="fingerprint"):
        ingress.accept(replace(obs(3), open=100.5), AT + 900)


def test_replay_session_denominator_and_reconstruction(journal):
    for _ in range(2):
        with journal.writer() as append:
            publisher = Publisher(append, journal.registration)
            for n in (0, 1, 3, 4):
                publisher.accept(obs(n), obs(n).received_at)
            counts = publisher.finish()
        assert counts["source_candles"] == 4
        assert counts["eligible_opportunities"] == 0
        assert verify(journal.path)["records"] == 2


def test_maturity_costs_delayed_outcomes_gap_and_invalidation():
    prices = ReleasedPrices()
    for n in range(13):
        last = n == 12
        row = obs(n, lag=59 if last else 0, prices=(99., 102., 97., 98. if n == 3 else 101. if last else 100.))
        prices.add_observation(row, row.received_at)
    assert prices.mature(AT, 1, 99, 1, decision_available=AT, released_through=AT + 3600) is None
    out = prices.mature(AT, 1, 99, 1, decision_available=AT, released_through=AT + 3659)
    assert out["status"] == "MATURED" and out["marks"]["return_bps"] == pytest.approx(100)
    assert out["marks"]["hypothetical_bid_cost_bps"]["5"] == pytest.approx(95)
    assert out["marks"]["invalidation_seconds"] == 900
    assert prices.mature(AT, 1, None, 1, decision_available=AT + 300,
                         released_through=AT + 3659)["status"] == "CENSORED"
    gaps = ReleasedPrices()
    for n in range(13):
        if n != 4:
            gaps.add_observation(obs(n), obs(n).received_at)
    assert gaps.mature(AT, -1, 102, 1, decision_available=AT,
                       released_through=AT + 3600)["marks"] is None


def test_outcome_restart_reuses_durable_rows_and_preserves_parent(journal, tmp_path):
    with journal.writer() as append:
        append([entry(1), entry(2, kind="SEAL")])
    frozen = verify(journal.path)
    path = tmp_path / "outcome-worker.sqlite3"
    registration = Registration("outcomes", SOURCE_SHA, parent_head=frozen["head"])
    outcome = Journal(path, registration)
    child = """
import os,sys
from pathlib import Path
from alisha.confirmation_journal import Entry,Journal,Registration
from alisha.trade_confirmation import SOURCE_SHA
outcome=Journal(Path(sys.argv[1]),Registration('outcomes',SOURCE_SHA,parent_head=sys.argv[2]))
with outcome.writer() as append:
    append([Entry(f'{3:064x}','OUTCOME','fixture',1704114000,1704114000,{'marks':{'bid':1}})])
    os._exit(48)
"""
    result = subprocess.run([sys.executable, "-B", "-c", child, str(path), frozen["head"]], cwd=tmp_path,
                            check=False)
    assert result.returncode == 48
    published = verify(path)
    assert published["records"] == 1 and not published["sealed"]
    with outcome.writer() as append:
        assert append([entry(3, at=AT + 3600, kind="OUTCOME", payload={"marks": {"bid": 1}})], resume=True) == 0
        assert append([entry(4, at=AT + 3600, kind="SEAL")]) == 1
    assert verify(path)["sealed"]
    assert verify(journal.path) == frozen


def test_strict_invalidation_and_missing_frame_gates():
    level = Location(ID, "DAY", -1, AT - 3600, AT - 300, AT + 86400, 99., obs().source_id, {})
    for decision, ready, prior in (("INSUFFICIENT_DATA", False, obs().bar()),
                                   ("INVALIDATED", True, obs().bar())):
        candidate = Candidate(ID, level, AT, 98., 1., {}, None, None, RULES)
        candidate.transition(prior, "LEVEL_ELIGIBLE", "TEST")
        candidate.transition(prior, "SWEEP_OBSERVED", "TEST")
        candidate.outside_count = 1
        Alisha().advance(candidate, obs(1, prices=(98., 99., 97., 98.)).bar(), prior,
                         SimpleNamespace(ready=ready))
        assert candidate.decision == decision
        with pytest.raises(ValueError, match="terminal"):
            candidate.transition(prior, "RECLAIM_CONFIRMED", "TEST")


@pytest.fixture
def research(journal, tmp_path, monkeypatch):
    candidate = Candidate(ID, Location("b" * 64, "DAY", -1, AT - 86400, AT - 300, AT + 86400,
                                       99., obs().source_id, {}), AT, 98., 1.,
                          {"H4": 1, "H1": -1, "volatility": 0, "session": "US"}, None, None, RULES)
    with journal.writer() as append:
        p = Publisher(append, journal.registration)
        for i, state in enumerate(STAGES[:-1]):
            p.obs, p.bar = obs(i), obs(i).bar()
            candidate.transition(p.bar, state, "SYNTHETIC_TEST")
            if state == "MSS_CONFIRMED":
                candidate.zone = (99., 99.25)
            if state == "LEVEL_ELIGIBLE":
                p._level(candidate.level)
                continue
            if state == "DEFENCE_CONFIRMED":
                candidate.transition(p.bar, "SETUP_CONFIRMED", "SYNTHETIC_TEST")
            p._packet(candidate, p.candidate_steps.get(candidate.id, 0))
            p._flush()
        p.finish()
    initial = verify(journal.path)
    with read_journal(journal.path) as db:
        uid = db.execute("SELECT id FROM journal WHERE kind='DECISION' ORDER BY seq DESC LIMIT 1").fetchone()[0]
    outcome = Journal(tmp_path / "outcomes.sqlite3", Registration("outcomes", SOURCE_SHA, parent_head=initial["head"]))
    with outcome.writer() as append:
        append([entry(1, at=AT + 6 * 300 + 3600, kind="OUTCOME", subject=uid, payload={"marks": {"raw": 1}})])
    assert verify(journal.path) == initial
    snap = tmp_path / "snapshot.sqlite3"
    snap.touch()
    monkeypatch.setattr("alisha.confirmation_research.digest", lambda _: SOURCE_SHA)
    return ReplayResearch(journal.path, snapshot=snap, outcomes=outcome.path), snap, uid


def utc(t):
    return datetime.fromtimestamp(t, UTC)


def test_packet_schema_and_bitemporal_evidence(research):
    r, _, uid = research
    decision_at = AT + 6 * 300
    # CPython 3.11 on Windows can report the newest receipt before datetime.now
    # advances to the same wall-clock tick. Query only after that receipt is visible.
    with read_journal(r.outcomes) as db:
        recorded = db.execute("SELECT MAX(recorded_ns) FROM journal").fetchone()[0]
    deadline = monotonic() + 1
    release = datetime.now(UTC)
    while r._clock(release, release)[1] < recorded and monotonic() < deadline:
        sleep(0.001)
        release = datetime.now(UTC)
    assert r._clock(release, release)[1] >= recorded
    future = r.packet(known_at=release, valid_at=utc(decision_at - 1), uid=uid)
    assert future["decision"] is None
    assert r.packet(known_at=utc(decision_at), valid_at=utc(decision_at), uid=uid)["decision"] is None
    row = r.packet(known_at=release, valid_at=utc(decision_at), uid=uid)["decision"]
    p = row["payload"]["packet"]
    assert p["status"] == "SETUP_CONFIRMED" and p["evidence_mode"] == REPLAY
    assert fingerprint(p) == row["payload"]["packet_hash"]
    assert row["computed_ns"] <= row["recorded_ns"]
    docs = Path(__file__).resolve().parents[1] / "docs"
    schema = json.loads((docs / "prospective_confirmation_v1" / "packet.schema.json").read_text())
    assert schema["properties"]["schema"]["const"] == SCHEMA
    assert set(schema["required"]) <= p.keys() and p["execution_authorized"] is False
    at = utc(decision_at)
    assert not r.page("outcomes", known_at=release, valid_at=at, uid=uid)["records"]
    assert r.page("outcomes", known_at=release, valid_at=utc(decision_at + 3600), uid=uid)["records"]
