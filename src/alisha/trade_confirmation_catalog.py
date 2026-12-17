"""Point-in-time read-only access to versioned ALISHA evidence."""
from __future__ import annotations

import base64
import binascii
import json
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from alisha.archive import digest, open_read_only, signature
from alisha.candles import stamp
from alisha.trade_confirmation import (
    DB_SCHEMA,
    INVALIDATION,
    LANDMARK,
    LOCK_SHA,
    SCHEMA,
    SOURCE_SHA,
    STAGES,
    STRATEGY,
    VERSION,
)


def _seconds(moment: datetime) -> int:
    if moment.utcoffset() is None:
        raise ValueError("Cutoff must include a timezone")
    return int(moment.timestamp())


def _cursor(query, key):
    raw = json.dumps([query, *key], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _after(query, cursor):
    if cursor is None:
        return -1, ""
    try:
        saved, time, uid = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        if saved != query or not isinstance(time, int) or not isinstance(uid, str):
            raise ValueError("Cursor query mismatch")
        return time, uid
    except (TypeError, ValueError, binascii.Error) as exc:
        raise ValueError("Invalid or mismatched confirmation cursor") from exc


def _page(rows, query, limit, key):
    return rows[:limit], _cursor(query, key(rows[limit - 1])) if len(rows) > limit else None


class ConfirmationCatalog:
    def __init__(self, path: Path, *, snapshot: Path):
        self.path, self.snapshot = path.resolve(strict=True), snapshot.resolve(strict=True)
        if self.path == self.snapshot:
            raise ValueError("Confirmation research requires a separate database")
        self.signatures = tuple(signature(p) for p in (self.path, self.snapshot))
        with self.open() as db:
            self.metadata = json.loads(db.execute("SELECT document FROM manifest").fetchone()[0])
        if (self.metadata["schema"], self.metadata["source_sha256"], self.metadata["lock_sha256"],
                self.metadata["version"]) != (DB_SCHEMA, SOURCE_SHA, LOCK_SHA, VERSION):
            raise ValueError("Unrecognized confirmation research identity")
        if digest(self.snapshot) != SOURCE_SHA:
            raise ValueError("Confirmation source checksum differs")
        self._check()

    def _check(self):
        if tuple(signature(p) for p in (self.path, self.snapshot)) != self.signatures:
            raise ValueError("Confirmation database or source changed")

    @contextmanager
    def open(self):
        self._check()
        with open_read_only(self.path) as db:
            yield db
        self._check()

    def _cutoff(self, known_at, valid_at):
        known = min(_seconds(known_at), _seconds(datetime.now(UTC)))
        valid = min(_seconds(valid_at), known)
        published = self.metadata["published"]
        return known, valid, known >= published

    @staticmethod
    def _row(db, uid, valid):
        return db.execute("SELECT * FROM sequences WHERE id=? AND sweep<=?", (uid, valid)).fetchone()

    @staticmethod
    def _analog_filter(row, as_of):
        return row["side"], row["kind"], row["session"], row["volatility"], min(row["sweep"], as_of)

    @staticmethod
    def _analog_clause():
        return ("FROM sequences s WHERE side=? AND kind=? AND session=? AND volatility=? "
                "AND status='SETUP_CONFIRMED' AND finished<?")

    def packet(self, *, known_at, valid_at, uid=None, latest_recorded=False):
        known, valid, visible = self._cutoff(known_at, valid_at)
        freshness = {"last_completed_close": None, "age_seconds": None, "availability": "NOT_PUBLISHED",
                     "source_capture_latest": self.metadata["source_capture_latest"] if visible else None}
        packet = {
            "schema": SCHEMA, "schema_version": 1, "strategy": STRATEGY, "strategy_version": VERSION,
            "instrument": "XAUUSD", "data_source": "HISTDATA_BID_M5", "mode": "RETROSPECTIVE_RESEARCH",
            "analysis_cutoff": stamp(valid), "known_at": stamp(known), "direction": None,
            "freshness": freshness, "higher_timeframe": {}, "liquidity_level": None,
            "evidence": {state: None for state in STAGES[1:-1]},
            "stage": "NO_SETUP", "status": "INSUFFICIENT_DATA", "missing": ["VISIBLE_RESEARCH_DATA"],
            "contradictions": [], "invalidation_rule": INVALIDATION, "historical_comparison": {"analog_count": 0},
            "historical_edge": "NOT_EVALUABLE_AT_CUTOFF", "uncertainty": ["BID_ONLY", "RETROSPECTIVE"],
            "source_observation_ids": [], "research_snapshot_sha256": SOURCE_SHA, "calculation_version": VERSION,
            "specification_sha256": LOCK_SHA, "execution_authorized": False, "sequence_id": None,
        }
        if not visible:
            return packet
        with self.open() as db:
            coverage = db.execute("SELECT first,last FROM coverage WHERE first<=? ORDER BY first DESC LIMIT 1",
                                  (valid,)).fetchone()
            if coverage is None:
                freshness["availability"] = "BEFORE_SOURCE_COVERAGE"
                return packet
            last = min(valid // 300 * 300, coverage["last"])
            age = valid - last
            freshness.update(last_completed_close=stamp(last), age_seconds=age,
                             availability="STALE_OR_GAP" if age >= 300 else "HISTORICAL_AVAILABLE")
            archive = uid or latest_recorded
            minimum = -1 if archive else valid - LANDMARK
            row = self._row(db, uid, valid) if uid else db.execute(
                "SELECT * FROM sequences WHERE sweep BETWEEN ? AND ? ORDER BY sweep DESC,id DESC LIMIT 1",
                (minimum, valid),
            ).fetchone()
            if row is None:
                has_context = age < 300 and coverage["first"] <= valid // 14400 * 14400 - 28800 + 300
                packet.update(status="NO_SETUP" if not uid and has_context else "INSUFFICIENT_DATA",
                              missing=["SEQUENCE_AT_CUTOFF"] if uid else
                              ["ELIGIBLE_SWEEP"] if has_context else ["REQUIRED_CONTEXT_COVERAGE"])
                return packet
            steps = [json.loads(item[0]) for item in db.execute(
                "SELECT payload FROM transitions WHERE seq=? AND at<=? ORDER BY step", (row["id"], valid),
            )]
            ctx = json.loads(row["context"])
            side = row["side"]
            pivots = ctx.get("H1_pivots", [])
            ctx["H1_protected_swing"] = (pivots[-1] if side == 1 else pivots[1]) if len(pivots) == 4 else None
            ctx["alignment"] = "COUNTERTREND" if ctx["H1"] == -side else "ALIGNED" if ctx["H1"] == side else "NEUTRAL"
            level = json.loads(db.execute("SELECT payload FROM levels WHERE id=?", (row["level"],)).fetchone()[0])
            by_stage = {step["state"]: step for step in steps}
            stage = next(state for state in reversed(STAGES) if state in by_stage)
            status = steps[-1]["state"]
            if status in STAGES and status != "SETUP_CONFIRMED":
                status = "INSUFFICIENT_DATA" if age >= 300 else "WAIT"
            analog_count = db.execute("SELECT count(*) " + self._analog_clause(),
                                      self._analog_filter(row, valid)).fetchone()[0]
            refs = {level["extreme"], *ctx["H4_observations"], *ctx["atr_observations"],
                    *(ref for pivot in pivots for ref in pivot["ids"]), *(ref for s in steps for ref in s["ids"])}
            packet.update(direction="BUY" if side == 1 else "SELL", higher_timeframe=ctx, liquidity_level=level,
                          stage=stage, status=status, evidence={s: by_stage.get(s) for s in STAGES[1:-1]},
                          missing=[s for s in STAGES[1:-1] if s not in by_stage],
                          contradictions=[f"{frame}_OPPOSES_DIRECTION" for frame in ("H4", "H1") if ctx[frame] == -side],
                          terminal_evidence=steps[-1] if status != "WAIT" else None,
                          source_observation_ids=sorted(refs), sequence_id=row["id"],
                          historical_comparison={"analog_count": analog_count,
                                                 "strata": ["DIRECTION", "LEVEL", "SESSION", "VOLATILITY"]})
            if self.metadata["last_close"] <= valid:
                summary = self._validation(db, valid)
                if summary is not None:
                    packet["historical_edge"] = summary["edge_status"]
                    horizons = summary["contrasts"]["COMPLETE_INCOMPLETE"]["HOLDOUT"]
                    packet["historical_comparison"]["registered_holdout"] = {
                        h: {"paired": x["paired"], "holm_p": x["holm_p"]} for h, x in horizons.items()
                    }
            if analog_count < 30:
                packet["uncertainty"].append("FEWER_THAN_30_PRIOR_ANALOGS")
        return packet

    @staticmethod
    def _validation(db, valid):
        row = db.execute("SELECT document FROM validation WHERE mature<=?", (valid,)).fetchone()
        return json.loads(row[0]) if row else None

    def validation(self, *, known_at, valid_at, contrast=None):
        _, valid, visible = self._cutoff(known_at, valid_at)
        result = {"mode": "RETROSPECTIVE_RESEARCH", "analysis_cutoff": stamp(valid), "validation": None,
                  "source_sha256": SOURCE_SHA, "specification_sha256": LOCK_SHA, "execution_authorized": False}
        if visible:
            with self.open() as db:
                data = self._validation(db, valid)
            if data:
                result["validation"] = {key: data[key] for key in ("edge_status", "qualified", "cohort_sizes")}
                if contrast is not None:
                    if contrast not in data["contrasts"]:
                        raise ValueError("Unknown registered contrast")
                    result["validation"]["contrast"] = {contrast: data["contrasts"][contrast]}
        return result

    def page(self, kind, *, known_at, valid_at, uid=None, cursor=None, limit=20):
        if kind not in {"history", "analogs", "edges"} or not 1 <= limit <= 50:
            raise ValueError("Invalid confirmation page or page size")
        if kind != "edges" and not uid:
            raise ValueError("A sequence ID is required")
        known, valid, visible = self._cutoff(known_at, valid_at)
        query = [kind, uid, valid, known, self.metadata["published"], LOCK_SHA]
        start, tail = _after(query, cursor)
        result = {"mode": "RETROSPECTIVE_RESEARCH", "analysis_cutoff": stamp(valid), "known_at": stamp(known),
                  "source_sha256": SOURCE_SHA, "records": [], "next_cursor": None, "execution_authorized": False}
        if not visible:
            return result
        with self.open() as db:
            if kind == "edges":
                rows = [dict(r) for r in db.execute(
                    "SELECT * FROM graph WHERE (at,id)>(?,?) AND at<=? ORDER BY at,id LIMIT ?",
                    (start, tail, valid, limit + 1),
                )]
                for row in rows:
                    row["proof"] = json.loads(row["proof"])
                key = lambda row: (row["at"], row["id"])
            elif (target := self._row(db, uid, valid)) is None:
                return result
            elif kind == "history":
                rows = [dict(r) for r in db.execute(
                    "SELECT step,payload FROM transitions WHERE seq=? AND step>? AND at<=? ORDER BY step LIMIT ?",
                    (uid, start, valid, limit + 1),
                )]
                for row in rows:
                    row["transition"] = json.loads(row.pop("payload"))
                key = lambda row: (row["step"], "")
            else:
                rows = [dict(r) for r in db.execute(
                    "SELECT id,sweep,finished " + self._analog_clause() +
                    " AND (finished,id)>(?,?) ORDER BY finished,id LIMIT ?",
                    (*self._analog_filter(target, valid), start, tail, limit + 1),
                )]
                for row in rows:
                    row["matured_outcomes"] = [json.loads(r[0]) for r in db.execute(
                        "SELECT payload FROM windows WHERE seq=? AND mature<? ORDER BY hours",
                        (row["id"], min(valid + 1, target["sweep"])),
                    )]
                key = lambda row: (row["finished"], row["id"])
        result["records"], result["next_cursor"] = _page(rows, query, limit, key)
        return result
