"""Read-only point-in-time evidence and comparison results for ALISHA V2."""
from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import UTC, datetime

from alisha.alisha_v2 import (
    DB_SCHEMA,
    INVALIDATION,
    LOCK_SHA,
    PREDICTIVE,
    RESEARCH,
    SCHEMA,
    VARIANTS,
    VERSION,
    A,
)
from alisha.alisha_v2_build import V1_SHA
from alisha.alisha_v2_statistics import CONTRASTS, PARTITIONS_V2
from alisha.archive import digest, open_read_only, signature
from alisha.candles import stamp
from alisha.trade_confirmation import INVALIDATION as V1_INVALIDATION
from alisha.trade_confirmation import LANDMARK, SOURCE_SHA, STAGES
from alisha.trade_confirmation_catalog import _after, _page, _seconds

STEPS = STAGES[1:-1]
LAST_PARTITION = PARTITIONS_V2[-1][0]


class AlishaResearch:
    def __init__(self, path, *, snapshot, variant=A):
        self.path, self.snapshot = path.resolve(strict=True), snapshot.resolve(strict=True)
        if self.path == self.snapshot:
            raise ValueError("V2 needs a separate research catalog")
        self.default_variant = self._variant(variant)
        self.signatures = self._signatures()
        with self.open() as db:
            self.metadata = json.loads(db.execute("SELECT document FROM manifest").fetchone()[0])
        if (
            self.metadata.get("schema"), self.metadata.get("version"), self.metadata.get("source_sha256"),
            self.metadata.get("lock_sha256"), self.metadata.get("v1_sha256"),
        ) != (DB_SCHEMA, VERSION, SOURCE_SHA, LOCK_SHA, V1_SHA) or digest(self.snapshot) != SOURCE_SHA:
            raise ValueError("V2 source, baseline or research identity differs")
        self._check()

    def _signatures(self):
        return signature(self.path), signature(self.snapshot)

    def _check(self):
        if self._signatures() != self.signatures:
            raise ValueError("Research catalog or source changed")

    @contextmanager
    def open(self):
        self._check()
        with open_read_only(self.path) as db:
            yield db
        self._check()

    def _variant(self, variant):
        selected = self.default_variant if variant is None else variant
        if selected not in VARIANTS:
            raise ValueError("Unknown ALISHA V2 variant")
        return selected

    def _cutoffs(self, known_at, valid_at):
        known = min(_seconds(known_at), _seconds(datetime.now(UTC)))
        valid = min(_seconds(valid_at), known)
        return known, valid, known >= self.metadata["published"]

    @staticmethod
    def _result(known, valid):
        return {"mode": "RETROSPECTIVE_RESEARCH", "analysis_cutoff": stamp(valid), "known_at": stamp(known),
                "source_sha256": SOURCE_SHA, "execution_authorized": False}

    @staticmethod
    def _analog_filter(row, valid):
        return (row["variant"], row["side"], row["kind"], row["session"], row["volatility"],
                min(row["sweep"], valid))

    @staticmethod
    def _analog_clause():
        return ("FROM sequences WHERE variant=? AND status='SETUP_CONFIRMED' AND side=? AND kind=? "
                "AND session=? AND volatility=? AND finished<?")

    @staticmethod
    def _finding(db, variant, valid):
        row = db.execute("SELECT payload FROM findings WHERE variant=? AND mature<=?", (variant, valid)).fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def _statistics(finding):
        if finding is None:
            return {"state": "NOT_EVALUABLE_AT_CUTOFF", "independent_pairs": None,
                    "sample_size_sufficient": None, "exploratory_primary": None}
        primary = finding["exploratory"][LAST_PARTITION]["contrasts"]["COMPLETE_INCOMPLETE"]
        return {"state": PREDICTIVE, "independent_pairs": finding["independent_pairs"],
                "sample_size_sufficient": False, "exploratory_primary": {
                    horizon: {key: item["paired"][key] for key in (
                        "n", "week_blocks", "inference_floor_met", "ci95", "holm_p",
                    )} for horizon, item in primary.items()
                }}

    def packet(self, *, known_at, valid_at, variant=None, uid=None, latest_recorded=False):
        name = self._variant(variant)
        known, valid, visible = self._cutoffs(known_at, valid_at)
        freshness = {"availability": "NOT_PUBLISHED", "last_completed_close": None, "age_seconds": None}
        packet = self._result(known, valid) | {
            "schema": SCHEMA, "schema_version": 2, "strategy": name, "strategy_variant": name,
            "strategy_version": VERSION, "market_data_source": "HISTDATA_BID_M5", "instrument": "XAUUSD",
            "stage": "NO_SETUP", "status": "INSUFFICIENT_DATA", "structural_status": "NOT_CONFIRMED",
            "direction": None, "freshness": freshness, "historical_comparison": {"analog_count": 0},
            "historical_edge": "NOT_EVALUABLE_AT_CUTOFF", "statistical_validation": self._statistics(None),
            "research_classification": RESEARCH, "evidence": dict.fromkeys(STEPS),
            "missing": ["VISIBLE_RESEARCH_DATA"], "contradictions": [], "sequence_id": None,
            "source_observation_ids": [], "liquidity_level": None, "higher_timeframe": {}, "terminal_evidence": None,
            "specification_sha256": LOCK_SHA, "v1_benchmark_sha256": V1_SHA,
            "invalidation_rule": V1_INVALIDATION if name == A else INVALIDATION,
        }
        if not visible:
            return packet
        with self.open() as db:
            stats = self._statistics(self._finding(db, name, valid))
            packet.update(statistical_validation=stats, historical_edge=stats["state"])
            segment = db.execute("SELECT first,last FROM coverage WHERE first<=? ORDER BY first DESC LIMIT 1",
                                 (valid,)).fetchone()
            if segment is None:
                freshness["availability"] = "BEFORE_SOURCE_COVERAGE"
                return packet
            last = min(valid // 300 * 300, segment["last"])
            age = valid - last
            freshness.update(availability="HISTORICAL_AVAILABLE" if age < 300 else "STALE_OR_GAP",
                             last_completed_close=stamp(last), age_seconds=age)
            if uid:
                row = db.execute("SELECT * FROM sequences WHERE variant=? AND id=? AND sweep<=?",
                                 (name, uid, valid)).fetchone()
            else:
                row = db.execute("""SELECT * FROM sequences WHERE variant=? AND sweep BETWEEN ? AND ?
                                   ORDER BY sweep DESC,id DESC LIMIT 1""",
                                 (name, -1 if latest_recorded else valid - LANDMARK, valid)).fetchone()
            if row is None:
                has_context = age < 300 and segment["first"] <= valid // 14400 * 14400 - 28800 + 300
                packet["status"] = "NO_SETUP" if not uid and has_context else "INSUFFICIENT_DATA"
                packet["missing"] = ["SEQUENCE_AT_CUTOFF"] if uid else [
                    "ELIGIBLE_SWEEP" if has_context else "REQUIRED_CONTEXT_COVERAGE"]
                return packet
            return self._sequence_packet(db, row, valid, age, packet)

    def _sequence_packet(self, db, row, valid, age, packet):
        uid = row["id"]
        steps = [json.loads(step[0]) for step in db.execute(
            "SELECT payload FROM transitions WHERE seq=? AND at<=? ORDER BY step", (uid, valid),
        )]
        stages = {step["state"]: step for step in steps}
        current = steps[-1]["state"]
        stage = next(state for state in reversed(STAGES) if state in stages)
        status = ("WAIT" if age < 300 else "INSUFFICIENT_DATA") if current in STAGES[:-1] else current
        raw, h4, proof = db.execute("SELECT payload,direction,h4_proof FROM context WHERE sweep=?",
                                   (row["sweep"],)).fetchone()
        context = json.loads(raw)
        pivot_proof = json.loads(db.execute("SELECT payload FROM h4_proofs WHERE id=?", (proof,)).fetchone()[0])
        context.update(H4_structure=h4, H4_structure_pivots=pivot_proof)
        level = json.loads(db.execute("SELECT payload FROM levels WHERE id=?", (row["level"],)).fetchone()[0])
        refs = {level["extreme"], *context["H4_observations"], *context["atr_observations"],
                *(ref for pivot in context["H1_pivots"] + pivot_proof for ref in pivot["ids"]),
                *(ref for step in steps for ref in step["ids"])}
        analog_count = db.execute("SELECT count(*) " + self._analog_clause(), self._analog_filter(row, valid)).fetchone()[0]
        side = row["side"]
        confirmed = status == "SETUP_CONFIRMED"
        return packet | {
            "sequence_id": uid, "direction": "BUY" if side == 1 else "SELL", "stage": stage, "status": status,
            "structural_status": "STRUCTURALLY_CONFIRMED" if confirmed else "NOT_CONFIRMED",
            "higher_timeframe": context, "liquidity_level": level, "source_observation_ids": sorted(refs),
            "evidence": {name: stages.get(name) for name in STEPS}, "missing": [name for name in STEPS if name not in stages],
            "contradictions": [f"{frame}_OPPOSES_DIRECTION" for frame in ("H1", "H4") if context[frame] == -side],
            "terminal_evidence": steps[-1] if current not in STAGES[:-1] else None,
            "historical_comparison": {"analog_count": analog_count,
                                      "strata": ["VARIANT", "DIRECTION", "LEVEL", "UTC_SESSION", "ATR_BIN"]},
        }

    def validation(self, *, known_at, valid_at, variant=None, contrast=None):
        if contrast is not None and contrast not in {row[0] for row in CONTRASTS}:
            raise ValueError("Unknown ALISHA V2 contrast")
        name = self._variant(variant)
        known, valid, visible = self._cutoffs(known_at, valid_at)
        result = self._result(known, valid) | {"variant": name, "validation": self._statistics(None)}
        if visible:
            with self.open() as db:
                study = self._finding(db, name, valid)
            result["validation"] = self._statistics(study)
            if study is not None and contrast is not None:
                result["contrast"] = {part: values["contrasts"][contrast]
                                      for part, values in study["exploratory"].items()}
        return result

    def compare(self, *, known_at, valid_at):
        known, valid, visible = self._cutoffs(known_at, valid_at)
        result = self._result(known, valid) | {"variants": {}}
        if visible and valid >= self.metadata["last_close"]:
            with self.open() as db:
                for name in VARIANTS:
                    counts = dict(db.execute(
                        "SELECT status,count(*) FROM sequences WHERE variant=? GROUP BY status", (name,),
                    ))
                    result["variants"][name] = {"terminal_statuses": counts,
                                                "validation": self._statistics(self._finding(db, name, valid))}
        return result

    def page(self, kind, *, known_at, valid_at, variant=None, uid=None, cursor=None, limit=20):
        if kind not in {"history", "analogs", "edges"} or not 1 <= limit <= 50 or (kind != "edges" and not uid):
            raise ValueError("Invalid page, size or required sequence ID")
        name = self._variant(variant)
        known, valid, visible = self._cutoffs(known_at, valid_at)
        scope = [kind, name, uid, known, valid, self.metadata["published"], LOCK_SHA]
        start, tail = _after(scope, cursor)
        result = self._result(known, valid) | {"variant": name, "records": [], "next_cursor": None}
        if not visible:
            return result
        with self.open() as db:
            if kind == "edges":
                rows = [dict(r) for r in db.execute(
                    """SELECT * FROM graph WHERE variant=? AND (at,id)>(?,?) AND at<=?
                       ORDER BY at,id LIMIT ?""", (name, start, tail, valid, limit + 1),
                )]
                for row in rows:
                    row["proof"] = json.loads(row["proof"])
                key = lambda row: (row["at"], row["id"])
            elif (target := db.execute("SELECT * FROM sequences WHERE variant=? AND id=? AND sweep<=?",
                                       (name, uid, valid)).fetchone()) is None:
                return result
            elif kind == "history":
                rows = [{"step": row["step"], "transition": json.loads(row["payload"])} for row in db.execute(
                    "SELECT step,payload FROM transitions WHERE seq=? AND step>? AND at<=? ORDER BY step LIMIT ?",
                    (uid, start, valid, limit + 1),
                )]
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
        result["records"], result["next_cursor"] = _page(rows, scope, limit, key)
        return result
