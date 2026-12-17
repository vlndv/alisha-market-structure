"""Bounded read-only research memory and temporal evidence views."""
from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from alisha.archive import digest, signature
from alisha.candles import stamp
from alisha.confirmation_journal import read_journal, registration_of, verify
from alisha.confirmation_protocol import PREDICTIVE, REPLAY, SPEC_SHA, STRATEGY, fingerprint
from alisha.trade_confirmation import SOURCE_SHA
from alisha.trade_confirmation_catalog import _after, _page, _seconds

VIEWS = {
    "decisions": ("DECISION", "LEVEL", "LANDMARK", "SESSION"),
    "history": ("DECISION", "LANDMARK"),
    "outcomes": ("OUTCOME",),
}


class ReplayResearch:
    def __init__(self, decisions, *, snapshot, outcomes=None):
        self.decisions, snapshot = Path(decisions).resolve(strict=True), Path(snapshot).resolve(strict=True)
        self.outcomes = Path(outcomes).resolve(strict=True) if outcomes is not None else None
        self.identity = verify(self.decisions)
        with read_journal(self.decisions) as db:
            reg = registration_of(db)
        if reg.channel != "decisions" or reg.source_sha256 != SOURCE_SHA or digest(snapshot) != SOURCE_SHA:
            raise ValueError("Select the isolated, pinned ALISHA replay journal")
        if self.outcomes is not None:
            if not self.identity["sealed"]:
                raise ValueError("Outcomes require a sealed decision journal")
            linked = verify(self.outcomes)
            if linked["source_sha256"] != SOURCE_SHA or linked["parent_head"] != self.identity["head"]:
                raise ValueError("Outcome journal has a different decision or source identity")
        self.signatures = {path: signature(path) for path in (self.decisions, self.outcomes) if path}

    def _check(self, path):
        if signature(path) != self.signatures[path]:
            raise ValueError("Replay journal changed since integrity verification")

    @staticmethod
    def _clock(known_at, valid_at):
        known = min(known_at, datetime.now(UTC))
        known_seconds = _seconds(known)
        return min(_seconds(valid_at), known_seconds), known_seconds * 1_000_000_000 + known.microsecond * 1000

    @staticmethod
    def _response(valid, known):
        return {"evidence_mode": REPLAY, "independent_timestamp_status": "NOT_INDEPENDENTLY_WITNESSED",
                "predictive_status": PREDICTIVE, "execution_authorized": False,
                "market_cutoff": stamp(valid), "known_at": stamp(known // 1_000_000_000)}

    @staticmethod
    def _record(row):
        result = dict(row)
        result["payload"] = json.loads(result["payload"])
        result["decision_recorded_at_ns"] = row["recorded_ns"]
        result["journal_hash"] = row["hash"]
        return result

    def _one(self, path, kind, valid, known, *, uid=None):
        self._check(path)
        extra = " AND id=?" if uid else ""
        parameters = (kind, valid, valid, known, uid) if uid else (kind, valid, valid, known)
        with read_journal(path) as db:
            row = db.execute(
                "SELECT * FROM journal WHERE kind=? AND at<=? AND available<=? AND recorded_ns<=?" + extra
                + " ORDER BY seq DESC LIMIT 1", parameters,
            ).fetchone()
        return self._record(row) if row else None

    def packet(self, *, known_at, valid_at, uid=None):
        valid, known = self._clock(known_at, valid_at)
        row = self._one(self.decisions, "DECISION", valid, known, uid=uid)
        return self._response(valid, known) | {"decision": row}

    def summary(self, *, known_at, valid_at):
        valid, known = self._clock(known_at, valid_at)
        latest = self._one(self.decisions, "DECISION", valid, known)
        seal = self._one(self.decisions, "SEAL", valid, known)
        analysis = self._one(self.outcomes, "ANALYSIS", valid, known) if self.outcomes else None
        outcome_seal = self._one(self.outcomes, "SEAL", valid, known) if self.outcomes else None
        return self._response(valid, known) | {
            "strategy": STRATEGY, "specification_hash": SPEC_SHA, "latest_decision": latest,
            "journal_integrity": "VERIFIED_ON_OPEN", "visible_seal": seal, "outcome_seal": outcome_seal,
            "historical_analysis": analysis["payload"] if analysis else None,
            "prospective_capture": "DISABLED", "live": "BLOCKED", "independent_count": 0,
        }

    def page(self, view, *, known_at, valid_at, uid=None, cursor=None, limit=20):
        if view not in VIEWS or not 1 <= limit <= 50 or view == "history" and not uid:
            raise ValueError("Invalid replay view, subject or page size")
        valid, known = self._clock(known_at, valid_at)
        scope = [view, uid, valid, known, self.identity["head"]]
        after, _ = _after(scope, cursor)
        result = self._response(valid, known) | {"records": [], "next_cursor": None}
        path = self.outcomes if view == "outcomes" else self.decisions
        if path is None:
            return result
        self._check(path)
        kinds = VIEWS[view]
        predicate = " AND subject=?" if uid else ""
        parameters = (*kinds, after, valid, valid, known, *((uid,) if uid else ()), limit + 1)
        with read_journal(path) as db:
            rows = [self._record(row) for row in db.execute(
                f"SELECT * FROM journal WHERE kind IN ({','.join('?' for _ in kinds)}) AND seq>? "
                "AND at<=? AND available<=? AND recorded_ns<=?" + predicate + " ORDER BY seq LIMIT ?", parameters,
            )]
        def key(row):
            return row["seq"], ""

        result["records"], result["next_cursor"] = _page(rows, scope, limit, key)
        return result

    def _analogs(self, row, packet, known):
        cutoff = packet["sweep_at"]
        with read_journal(self.decisions) as db:
            candidates = db.execute("""
                SELECT c.id,c.at,c.recorded_ns FROM journal c
                JOIN journal level ON level.subject=json_extract(c.payload,'$.packet.level_id') AND level.kind='LEVEL'
                JOIN journal target ON target.subject=? AND target.kind='LEVEL'
                WHERE c.kind='DECISION' AND c.at<? AND c.available<? AND c.recorded_ns<=?
                AND c.subject<>? AND json_extract(c.payload,'$.packet.status')='SETUP_CONFIRMED'
                AND json_extract(c.payload,'$.packet.direction')=?
                AND json_extract(c.payload,'$.packet.directional_context.session')=?
                AND json_extract(c.payload,'$.packet.directional_context.atr_bin')=?
                AND json_extract(level.payload,'$.level.kind')=json_extract(target.payload,'$.level.kind')
                ORDER BY c.at DESC,c.id DESC LIMIT 12
            """, (packet["level_id"], cutoff, cutoff, known, row["subject"], packet["direction"],
                  packet["directional_context"]["session"], packet["directional_context"]["atr_bin"]))
            return [item["id"] for item in candidates]

    def edges(self, *, known_at, valid_at, uid, cursor=None, limit=20):
        if not uid or not 1 <= limit <= 50:
            raise ValueError("A journal decision ID and a bounded page are required")
        valid, known = self._clock(known_at, valid_at)
        scope = ["edges", uid, valid, known, self.identity["head"]]
        after, tail = _after(scope, cursor)
        result = self._response(valid, known) | {"records": [], "next_cursor": None}
        row = self._one(self.decisions, "DECISION", valid, known, uid=uid)
        if row is None:
            return result
        packet = row["payload"]["packet"]
        records = []

        def edge(kind, origin, target, proof):
            records.append({"id": fingerprint([SPEC_SHA, kind, origin, target]), "kind": kind,
                            "from": origin, "to": target, "proof": proof["hash"], "at": proof["at"],
                            "recorded_ns": proof["recorded_ns"], "evidence_mode": REPLAY})

        edge("DECISION_USES_SPECIFICATION", uid, SPEC_SHA, row)
        refs = {packet["source"]["source_record_id"]}
        for step in packet["transitions"]:
            edge("DECISION_CONFIRMS_STAGE", uid, step["state"], row)
            refs.update(step["ids"])
        for ref in sorted(refs):
            edge("DECISION_CITES_OBSERVATION", uid, ref, row)
        for analog in self._analogs(row, packet, known):
            edge("DECISION_HAS_HISTORICAL_ANALOGUE", uid, analog, row)
        for outcome in self.page("outcomes", known_at=known_at, valid_at=valid_at, uid=uid, limit=50)["records"]:
            edge("OUTCOME_EVALUATES_DECISION", outcome["id"], uid, outcome)
        analysis = self._one(self.outcomes, "ANALYSIS", valid, known) if self.outcomes else None
        if analysis is not None:
            edge("STUDY_HAS_VALIDATION_FINDING", SPEC_SHA, analysis["id"], analysis)
        rows = sorted((r for r in records if (r["at"], r["id"]) > (after, tail)),
                      key=lambda r: (r["at"], r["id"]))[:limit + 1]
        def key(edge):
            return edge["at"], edge["id"]

        result["records"], result["next_cursor"] = _page(rows, scope, limit, key)
        return result
