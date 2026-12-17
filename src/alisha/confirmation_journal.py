"""Bounded, append-only SQLite evidence journals for forward-chained replay."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from os import link
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns

from alisha.confirmation_protocol import (
    HEX,
    PREDICTIVE,
    REPLAY,
    SCHEMA,
    SPEC_SHA,
    STRATEGY,
    canonical,
    fingerprint,
)
from alisha.trade_confirmation import STAGES

APP_ID = 0x52435031
MAX_ENTRIES = 600_000
MAX_PAYLOAD = 100_000
MAX_PAGES = 524_288
KINDS = {"decisions": frozenset({"LEVEL", "DECISION", "LANDMARK", "SESSION", "SEAL"}),
         "outcomes": frozenset({"OUTCOME", "ANALYSIS", "SEAL"})}
SQL = """
CREATE TABLE registration(document TEXT NOT NULL);
CREATE TABLE journal(
    seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, subject TEXT NOT NULL,
    at INTEGER NOT NULL, available INTEGER NOT NULL, computed_ns INTEGER NOT NULL, recorded_ns INTEGER NOT NULL,
    payload TEXT NOT NULL, previous_hash TEXT NOT NULL, hash TEXT NOT NULL
);
CREATE INDEX by_kind ON journal(kind,seq);
CREATE INDEX by_subject ON journal(subject,seq);
CREATE TRIGGER no_update BEFORE UPDATE ON journal BEGIN SELECT RAISE(ABORT,'append-only'); END;
CREATE TRIGGER no_delete BEFORE DELETE ON journal BEGIN SELECT RAISE(ABORT,'append-only'); END;
CREATE TRIGGER fixed_registration BEFORE UPDATE ON registration BEGIN SELECT RAISE(ABORT,'frozen'); END;
CREATE TRIGGER no_registration_delete BEFORE DELETE ON registration BEGIN SELECT RAISE(ABORT,'frozen'); END;
CREATE TRIGGER no_registration_insert BEFORE INSERT ON registration WHEN EXISTS (SELECT 1 FROM registration)
BEGIN SELECT RAISE(ABORT,'frozen'); END;
"""


@dataclass(frozen=True, slots=True)
class Registration:
    channel: str
    source_sha256: str
    source_identity: str = "HISTDATA_XAUUSD_M5_BID"
    parent_head: str | None = None
    mode: str = REPLAY
    specification_sha256: str = SPEC_SHA

    def validate(self):
        if (self.channel not in KINDS or self.mode != REPLAY or self.specification_sha256 != SPEC_SHA
                or not HEX.fullmatch(self.source_sha256) or not 1 <= len(self.source_identity) <= 80):
            raise ValueError("Writer accepts only the frozen isolated replay registration")
        if self.channel == "outcomes":
            if not isinstance(self.parent_head, str) or not HEX.fullmatch(self.parent_head):
                raise ValueError("Outcome journal requires a sealed decision head")
        elif self.parent_head is not None:
            raise ValueError("A decision journal has no outcome dependency")


@dataclass(frozen=True, slots=True)
class Entry:
    id: str
    kind: str
    subject: str
    at: int
    available: int
    payload: dict

    def encoded(self, registration):
        if (not HEX.fullmatch(self.id) or self.kind not in KINDS[registration.channel]
                or not 1 <= len(self.subject) <= 128 or not 0 < self.at <= self.available):
            raise ValueError("Invalid journal entry eligibility")
        if self.payload.get("execution_authorized", False) is not False:
            raise ValueError("Research evidence cannot authorize execution")
        if self.payload.get("evidence_mode", REPLAY) != REPLAY:
            raise ValueError("Replay journal cannot accept a different evidence classification")
        if self.kind == "DECISION":
            self._validate_packet(registration)
        raw = canonical(self.payload)
        if len(raw) > MAX_PAYLOAD:
            raise ValueError("Journal packet exceeds the fixed size bound")
        return raw

    def _validate_packet(self, registration):
        packet = self.payload.get("packet")
        if not isinstance(packet, dict):
            raise TypeError("A decision requires a frozen replay evidence packet")
        source = packet.get("source")
        if (not isinstance(source, dict) or packet.get("schema") != SCHEMA or packet.get("strategy") != STRATEGY
                or packet.get("evidence_mode") != REPLAY or packet.get("execution_authorized") is not False
                or packet.get("independent_timestamp_status") != "NOT_INDEPENDENTLY_WITNESSED"
                or packet.get("statistical_status") != PREDICTIVE or packet.get("specification_hash") != SPEC_SHA
                or packet.get("source_snapshot_sha256") != registration.source_sha256
                or packet.get("sequence_id") != self.subject or packet.get("market_cutoff") != self.at
                or packet.get("event_at") != self.at or source.get("simulated_receipt_at") != self.available
                or source.get("candle_close_at") != self.at or self.payload.get("packet_hash") != fingerprint(packet)):
            raise ValueError("A decision packet violates the frozen identity, time or authorization")
        if packet.get("status") == "SETUP_CONFIRMED" and (
            packet.get("confirmed_stages") != list(STAGES) or packet.get("missing_stages") != []
        ):
            raise ValueError("A confirmed packet requires every ordered stage")


def _record_hash(seq, entry_id, kind, subject, at, available, computed_ns, recorded_ns, raw, previous_hash):
    return fingerprint([seq, entry_id, kind, subject, at, available, computed_ns, recorded_ns, raw, previous_hash])


@contextmanager
def read_journal(path):
    resolved = Path(path).resolve(strict=True)
    with closing(sqlite3.connect(resolved.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        yield db


def registration_of(db):
    if db.execute("PRAGMA application_id").fetchone()[0] != APP_ID:
        raise ValueError("Select a dedicated confirmation research journal")
    rows = db.execute("SELECT document FROM registration").fetchall()
    if len(rows) != 1:
        raise ValueError("Journal registration is incomplete")
    reg = Registration(**json.loads(rows[0][0]))
    reg.validate()
    return reg


def head(db):
    return db.execute("SELECT * FROM journal ORDER BY seq DESC LIMIT 1").fetchone()


@contextmanager
def _write(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        db.execute(f"PRAGMA max_page_count={MAX_PAGES}")
        yield db


class Journal:
    def __init__(self, path, registration):
        self.path = Path(path).resolve()
        registration.validate()
        self.registration = registration
        self.genesis = fingerprint(asdict(registration))
        if not self.path.exists():
            self._create()
        # Check the on-disk type before opening a write-capable recovery connection.
        with self.path.open("rb") as stream:
            header = stream.read(72)
        if not header.startswith(b"SQLite format 3\x00") or int.from_bytes(header[68:72], "big") != APP_ID:
            raise ValueError("Select a dedicated confirmation research journal")
        with _write(self.path) as db:
            if registration_of(db) != registration:
                raise ValueError("Journal has a different frozen registration")

    def _create(self):
        with TemporaryDirectory(prefix="pcv-journal-", dir=self.path.parent) as directory:
            staged = Path(directory) / "registration.sqlite3"
            with closing(sqlite3.connect(staged)) as db, db:
                db.execute(f"PRAGMA application_id={APP_ID}")
                db.execute("PRAGMA synchronous=FULL")
                db.executescript(SQL)
                db.execute("INSERT INTO registration VALUES(?)", (canonical(asdict(self.registration)),))
            try:
                link(staged, self.path)
            except FileExistsError:
                # Concurrent initialization still has to pass the registration check.
                pass

    @contextmanager
    def writer(self):
        with _write(self.path) as db:
            if registration_of(db) != self.registration:
                raise ValueError("Journal registration changed")
            yield lambda entries, resume=False: self._append(db, entries, resume)

    def _append(self, db, entries, resume):
        if not entries or len(entries) > 512:
            raise ValueError("Invalid append transaction size")
        prepared = [(entry, entry.encoded(self.registration), time_ns()) for entry in entries]
        db.execute("BEGIN IMMEDIATE")
        with db:
            tail = head(db)
            seq, watermark, last_ns, prior_hash = (
                (tail["seq"], tail["available"], tail["recorded_ns"], tail["hash"]) if tail
                else (0, 0, 0, self.genesis)
            )
            sealed = tail is not None and tail["kind"] == "SEAL"
            recorded_ns = time_ns()
            added = 0
            for entry, raw, computed_ns in prepared:
                stored = db.execute("SELECT kind,subject,at,available,payload FROM journal WHERE id=?",
                                    (entry.id,)).fetchone()
                if stored is not None:
                    if resume and tuple(stored) == (entry.kind, entry.subject, entry.at, entry.available, raw):
                        continue
                    raise ValueError("Duplicate or conflicting journal decision")
                if (sealed or entry.available < watermark or recorded_ns < max(last_ns, computed_ns)
                        or seq >= MAX_ENTRIES):
                    raise ValueError("Journal sealed, out of sequence, or at its resource bound")
                seq += 1
                h = _record_hash(seq, entry.id, entry.kind, entry.subject, entry.at, entry.available, computed_ns,
                                 recorded_ns, raw, prior_hash)
                db.execute("INSERT INTO journal VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                           (seq, entry.id, entry.kind, entry.subject, entry.at, entry.available, computed_ns, recorded_ns,
                            raw, prior_hash, h))
                watermark, prior_hash = entry.available, h
                sealed = entry.kind == "SEAL"
                added += 1
            return added


def verify(path):
    with read_journal(path) as db:
        reg = registration_of(db)
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise ValueError("Journal SQLite integrity failed")
        count, previous, availability, committed, sealed = 0, fingerprint(asdict(reg)), 0, 0, False
        for row in db.execute("SELECT * FROM journal ORDER BY seq"):
            seq, eid, kind, subject, at, available, computed_ns, ns, raw, prior_hash, digest = row
            entry = Entry(eid, kind, subject, at, available, json.loads(raw))
            if (sealed or seq != count + 1 or prior_hash != previous or available < availability
                    or ns < max(committed, computed_ns)
                    or entry.encoded(reg) != raw
                    or _record_hash(seq, eid, kind, subject, at, available, computed_ns, ns, raw, prior_hash) != digest):
                raise ValueError(f"Journal chain or eligibility mismatch at record {seq}")
            count, previous, availability, committed, sealed = seq, digest, available, ns, kind == "SEAL"
        return {"records": count, "head": previous, "sealed": sealed, "mode": reg.mode,
                "source_sha256": reg.source_sha256, "parent_head": reg.parent_head}
