"""Read and verify authoritative packets without recalculating ALISHA decisions."""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path

from alisha import alisha_v2, confirmation_protocol, trade_confirmation
from alisha.archive import digest, open_read_only, signature
from alisha.assistant_schema import EvidenceError, json_bytes, validate
from alisha.candles import stamp
from alisha.confirmation_journal import read_journal
from alisha.confirmation_protocol import HEX, fingerprint

SOURCE_SHA = trade_confirmation.SOURCE_SHA
STAGES = trade_confirmation.STAGES[1:-1]
STATUSES = {"NO_SETUP", "WAIT", "SETUP_CONFIRMED", "INVALIDATED", "EXPIRED", "INSUFFICIENT_DATA"}
OBSERVATION_SCOPE = ("XAUUSD", "HISTDATA", "BID", "M5")
MAX_ANALOGS = 8
MAX_PACKET = 256_000
MAX_REFERENCES = 4096
CATALOG_HASHES = {
    "v1": "667e2f0ee68f2bd272447252d99755bd8e20ded1b68ef9107b44f8950a95e493",
    "v2": "beeef4661e52de4d18c5a24dc70ffd1bf035124d88995c64f7832eb17dade13c",
    "replay": "2e31fa47e150d313aab057c494c8b9e6cfe9bcafc7ae0ca40d1a5cfa67f7f0c1",
    "outcomes": "3ed4ac6d4484c7135ef04fc360eebd94a2dc5a9af48849917d4880bd0298d76b",
}
REPLAY_FIELDS = {"source": "source_snapshot_sha256", "spec": "specification_hash"}
LEGACY_FIELDS = {"source": "research_snapshot_sha256", "spec": "specification_sha256"}
V2_FIELDS = LEGACY_FIELDS | {"source": "source_sha256"}


@dataclass(frozen=True, slots=True)
class Request:
    known_at: datetime
    valid_at: datetime
    source: str | None = None
    uid: str | None = None
    variant: str | None = None
    limit: int = 5

    def scope(self):
        if self.known_at.utcoffset() is None or self.valid_at.utcoffset() is None:
            raise EvidenceError("Research cutoffs must have a timezone")
        known = min(self.known_at, datetime.now(UTC))
        valid = min(self.valid_at, known)
        if not 1 <= self.limit <= MAX_ANALOGS or self.uid is not None and not HEX.fullmatch(self.uid):
            raise EvidenceError("Invalid evidence identifier or analogue bound")
        return {"known_at": known, "valid_at": valid}


@dataclass(frozen=True, slots=True)
class Evidence:
    packet: dict
    packet_hash: str
    packet_id: str
    catalog: str
    market_cutoff: int
    knowledge_cutoff: int
    stages: dict
    level: dict
    provenance_ids: tuple[str, ...]
    context: dict
    freshness: dict
    analogues: tuple[dict, ...]
    total_analogues: int
    research: dict
    terminal_evidence: dict | None


def _stamp_seconds(value):
    return int(datetime.fromisoformat(value).timestamp())


def _bounded_refs(container, key):
    refs = container.get(key, ())
    if not isinstance(refs, (list, tuple)) or any(not isinstance(x, str) or not HEX.fullmatch(x) for x in refs):
        raise EvidenceError("Invalid source observation citation")
    return refs


def _step_state(packet, stages):
    if packet["status"] not in STATUSES:
        raise EvidenceError("Unknown deterministic state")
    present = [name for name in STAGES if name in stages]
    if present != list(STAGES[:len(present)]):
        raise EvidenceError("A mandatory confirmation stage is missing")
    if any(step["state"] != name for name, step in stages.items()):
        raise EvidenceError("Stage and transition disagree")
    if any(stages[earlier]["at"] > stages[later]["at"] for earlier, later in pairwise(present)):
        raise EvidenceError("Confirmation evidence is out of order")
    confirmed = packet["status"] == "SETUP_CONFIRMED"
    if confirmed != (packet["stage"] == "SETUP_CONFIRMED") or confirmed != (len(present) == len(STAGES)):
        raise EvidenceError("Deterministic confirmation contradicts its stage evidence")
    if not confirmed and present and packet["stage"] != present[-1]:
        raise EvidenceError("Stage contradicts the last observed confirmation")
    if packet["status"] == "NO_SETUP" and (present or packet["stage"] != "NO_SETUP"):
        raise EvidenceError("No-setup state contradicts recorded evidence")


def _replay_stages(packet, transitions):
    lifecycle = trade_confirmation.STAGES
    expected = [step["state"] for step in transitions if step["state"] in lifecycle]
    if (expected != list(lifecycle[:len(expected)]) or packet["confirmed_stages"] != expected
            or packet["missing_stages"] != [name for name in lifecycle[1:] if name not in expected]):
        raise EvidenceError("Replay stage history differs from its sealed evidence")
    return {step["state"]: step for step in transitions if step["state"] in STAGES}


class EvidenceArchive:
    """Use verified existing catalogs and immutable source observations only."""

    def __init__(self, snapshot, *, v1=None, v2=None, replay=None):
        self.snapshot = Path(snapshot).resolve(strict=True)
        self.catalogs = {key: value for key, value in (("v1", v1), ("v2", v2), ("replay", replay)) if value is not None}
        if not self.catalogs:
            raise EvidenceError("Select an authoritative research catalog")
        paths = {"snapshot": self.snapshot}
        for key, catalog in self.catalogs.items():
            paths[key] = catalog.decisions if key == "replay" else catalog.path
        if replay is not None and replay.outcomes is not None:
            paths["outcomes"] = replay.outcomes
        self.signatures = {}
        for name, path in paths.items():
            state = signature(path)
            expected_hash = SOURCE_SHA if name == "snapshot" else CATALOG_HASHES[name]
            if digest(path) != expected_hash or signature(path) != state:
                raise EvidenceError("Source or research catalog fingerprint differs")
            self.signatures[path] = state

    def check(self):
        if any(signature(path) != state for path, state in self.signatures.items()):
            raise EvidenceError("Pinned source or research catalog changed")

    def replay_edges(self, request, evidence):
        page = self.catalogs["replay"].edges(**request.scope(), uid=evidence.packet_id, limit=30)
        self.check()
        return {"records": page["records"], "truncated": page["next_cursor"] is not None}

    def collect(self, request):
        scope = request.scope()
        key = request.source or next(iter(self.catalogs))
        if key not in self.catalogs or request.variant is not None and key != "v2":
            raise EvidenceError("Unavailable research source or mismatched variant")
        self.check()
        try:
            evidence = self._replay(request, scope) if key == "replay" else self._legacy(key, request, scope)
        except (TypeError, KeyError, AttributeError, OverflowError) as exc:
            raise EvidenceError("Authoritative packet is incomplete or inconsistent") from exc
        self.check()
        return evidence

    def _packet_schema(self, key, p):
        if len(json_bytes(p)) > MAX_PACKET:
            raise EvidenceError("Authoritative packet exceeds the evidence bound")
        validate(key, p)
        fields = {"v1": LEGACY_FIELDS, "v2": V2_FIELDS, "replay": REPLAY_FIELDS}[key]
        lock = {"v1": trade_confirmation.LOCK_SHA, "v2": alisha_v2.LOCK_SHA, "replay": confirmation_protocol.SPEC_SHA}[key]
        version = {"v1": trade_confirmation.VERSION, "v2": alisha_v2.VERSION, "replay": confirmation_protocol.VERSION}[key]
        if (p[fields["source"]] != SOURCE_SHA or p[fields["spec"]] != lock
                or p["strategy_version"] != version or p["execution_authorized"] is not False):
            raise EvidenceError("Source, calculation or authorization differs from the frozen packet identity")

    def _verify_observations(self, p, stage_steps, level, valid, known, *, sweep=None):
        limits = {}

        def add(ids, cutoff):
            if cutoff > valid:
                raise EvidenceError("Evidence exceeds the historical market cutoff")
            for uid in ids:
                if not isinstance(uid, str) or not HEX.fullmatch(uid):
                    raise EvidenceError("Invalid source observation citation")
                limits[uid] = min(limits.get(uid, cutoff), cutoff)

        add(_bounded_refs(p, "source_observation_ids"), valid)
        for step in stage_steps:
            add(_bounded_refs(step, "ids"), step["at"])
        if level is not None:
            available = level["available"]
            if sweep is not None and available > sweep - 300:
                raise EvidenceError("External level was unavailable at sweep open")
            proof = level.get("support", {})
            add([level["extreme"], *(proof[name] for name in ("first_observation", "last_observation") if name in proof)],
                available)
        ctx = p.get("initial_context_evidence", p.get("higher_timeframe", {}))
        ctx_cut = sweep if sweep is not None else valid
        add(_bounded_refs(ctx, "H4_observations"), ctx_cut)
        add(_bounded_refs(ctx, "atr_observations"), ctx_cut - 300 if sweep is not None else ctx_cut)
        for k in ("H1_pivots", "H4_structure_pivots"):
            for pivot in ctx.get(k, []):
                add(_bounded_refs(pivot, "ids"), pivot["available"])
        if p.get("source"):
            add([p["source"]["source_record_id"]], valid)
        if len(limits) > MAX_REFERENCES:
            raise EvidenceError("Authoritative observation citations exceed the evidence bound")
        ids = sorted(limits)
        with open_read_only(self.snapshot) as db:
            # Select through the observation identity index, then check the instrument and source.
            rows = db.execute(
                "SELECT record_id,source_timestamp,first_available_timestamp,instrument,source,price_basis,timeframe "
                "FROM observations WHERE record_id IN (SELECT value FROM json_each(?))",
                (json.dumps(ids),),
            ).fetchall()
            if len(rows) != len(ids) or any(
                tuple(tags) != OBSERVATION_SCOPE or _stamp_seconds(at) > limits[uid]
                or _stamp_seconds(received) > known
                for uid, at, received, *tags in rows
            ):
                raise EvidenceError("Missing, future or unavailable source observation")
        return tuple(ids)

    def _legacy(self, key, request, scope):
        catalog = self.catalogs[key]
        extra = {"variant": request.variant} if key == "v2" else {}
        p = catalog.packet(**scope, uid=request.uid, latest_recorded=True, **extra)
        self._packet_schema(key, p)
        valid, known = _stamp_seconds(p["analysis_cutoff"]), _stamp_seconds(p["known_at"])
        if (valid > int(scope["valid_at"].timestamp()) or known > int(scope["known_at"].timestamp())
                or valid > known or request.uid is not None and p["sequence_id"] not in {None, request.uid}):
            raise EvidenceError("Authoritative packet cutoff or sequence differs")
        stages = {name: step for name, step in p["evidence"].items() if step is not None}
        _step_state(p, stages)
        if p["sequence_id"] is not None and p["missing"] != [name for name in STAGES if name not in stages]:
            raise EvidenceError("Missing evidence differs from authoritative stages")
        terminal = p.get("terminal_evidence")
        if p["status"] in {"INVALIDATED", "EXPIRED"} and (not terminal or terminal["state"] != p["status"]):
            raise EvidenceError("Terminal evidence contradicts the deterministic state")
        sweep = stages.get("SWEEP_OBSERVED", {}).get("at")
        ids = self._verify_observations(p, [*stages.values(), *([terminal] if terminal else [])],
                                        p["liquidity_level"], valid, known, sweep=sweep)
        analogues = []
        if p["sequence_id"] and p["historical_comparison"]["analog_count"]:
            analog_page = catalog.page("analogs", **scope, uid=p["sequence_id"], limit=request.limit, **extra)
            analogues = [_legacy_analog(row, valid) for row in analog_page["records"]]
        total = p["historical_comparison"]["analog_count"]
        if total < len(analogues) or total and not analogues:
            raise EvidenceError("Analogue evidence disagrees with its deterministic count")
        research = {"historical_status": p["historical_edge"], "prospective_status": confirmation_protocol.PREDICTIVE}
        if key == "v1":
            stats = p["historical_comparison"].get("registered_holdout", {}).get("1", {})
            paired = stats.get("paired", {})
        else:
            paired = (p["statistical_validation"].get("exploratory_primary") or {}).get("1", {})
        if isinstance(paired, dict) and isinstance(paired.get("n"), int):
            research["historical_pairs"] = paired["n"]
            research["confidence_interval_available"] = paired.get("ci95") is not None
        return Evidence(p, fingerprint(p), p["sequence_id"] or fingerprint(p), key, valid, known, stages,
                        p["liquidity_level"] or {}, ids, p["higher_timeframe"], p["freshness"], tuple(analogues),
                        total, research, terminal)

    def _replay(self, request, scope):
        catalog = self.catalogs["replay"]
        packet_view = catalog.packet(uid=request.uid, **scope)
        row = packet_view["decision"]
        if row is None:
            raise EvidenceError("No sealed replay decision is available at the requested cutoffs")
        p = row["payload"]["packet"]
        self._packet_schema("replay", p)
        valid, known = catalog._clock(scope["known_at"], scope["valid_at"])
        at = row["at"]
        if (at != p["market_cutoff"] or at != p["event_at"] or row["available"] > valid or at > valid
                or row["recorded_ns"] > known or row["subject"] != p["sequence_id"]
                or fingerprint(p) != row["payload"]["packet_hash"]):
            raise EvidenceError("Replay packet does not match the sealed journal record")
        as_of = datetime.fromtimestamp(at, UTC)
        release_at = datetime.fromtimestamp(row["available"], UTC)
        history = catalog.page("history", known_at=scope["known_at"], valid_at=release_at, uid=p["sequence_id"], limit=20)
        if history["next_cursor"] is not None:
            raise EvidenceError("Replay decision history exceeds its bounded lifecycle")
        transitions = [step for item in history["records"] if item["seq"] <= row["seq"]
                       for step in item["payload"].get("packet", {}).get("transitions", [])]
        stages = _replay_stages(p, transitions)
        _step_state(p, stages)
        terminal = transitions[-1] if transitions and transitions[-1]["state"] in STATUSES else None
        if p["status"] in {"INVALIDATED", "EXPIRED"} and (not terminal or terminal["state"] != p["status"]):
            raise EvidenceError("Replay terminal status lacks the original terminal event")
        with read_journal(catalog.decisions) as db:
            found = db.execute("""SELECT payload FROM journal WHERE subject=? AND kind='LEVEL'
                                  AND at<=? AND available<=? AND recorded_ns<=?""",
                               (p["level_id"], at, valid, known)).fetchone()
        if found is None:
            raise EvidenceError("The referenced replay liquidity level is unavailable")
        level = json.loads(found[0])["level"]
        initial = next((item["payload"]["packet"].get("initial_context_evidence")
                        for item in history["records"] if item["kind"] == "DECISION"), {})
        ids = self._verify_observations(p | {"initial_context_evidence": initial or {}}, transitions, level,
                                        at, known // 1_000_000_000, sweep=p["sweep_at"])
        analog_ids = catalog._analogs(row, p, known)
        analogues = []
        for aid in analog_ids[:request.limit]:
            anchor = catalog.packet(uid=aid, known_at=scope["known_at"], valid_at=as_of)["decision"]
            if anchor is None or anchor["available"] >= p["sweep_at"]:
                raise EvidenceError("Replay analogue exceeds the historical eligibility cutoff")
            prior = datetime.fromtimestamp(p["sweep_at"], UTC) - timedelta(seconds=1)
            outcomes = catalog.page("outcomes", uid=aid, known_at=scope["known_at"], valid_at=prior, limit=3)
            analogues.append({"id": aid, "finished": anchor["at"], "stage": "SETUP_CONFIRMED",
                              "outcomes": [_marks(x["payload"]) for x in outcomes["records"]]})
        research = {"historical_status": "NOT_EVALUABLE_AT_CUTOFF", "prospective_status": confirmation_protocol.PREDICTIVE,
                    "independent_pairs": 0}
        if catalog.outcomes:
            analysis = catalog._one(catalog.outcomes, "ANALYSIS", valid, known)
            if analysis:
                old = analysis["payload"]["comparisons"]["incomplete"]
                mean = old["exploratory_bps"]["1"]["mean"]
                research.update(historical_status="NO_PREDICTIVE_EDGE_ESTABLISHED", historical_pairs=old["pairs"],
                                complete_vs_incomplete_1h_bps=mean, confidence_interval_available=False)
            later = catalog.page("outcomes", uid=row["id"], **scope, limit=3)["records"]
            research["archived_decision_outcomes"] = [_marks(x["payload"]) for x in later]
        freshness = {"availability": "ARCHIVED_DECISION", "age_seconds": valid - at, "last_completed_close": stamp(at)}
        return Evidence(p, row["payload"]["packet_hash"], row["id"], "replay", at, known // 1_000_000_000,
                        stages, level, ids, p["directional_context"], freshness, tuple(analogues),
                        len(analog_ids), research, terminal)


def _marks(payload):
    marks = payload.get("marks", payload)
    return {"status": payload.get("status", "MATURED"), "hours": payload.get("horizon_hours"),
            "directional_bid_bps": marks.get("raw_directional_bid_bps", marks.get("return_bps")) if marks else None,
            "mfe_bps": marks.get("mfe_bps") if marks else None, "mae_bps": marks.get("mae_bps") if marks else None}


def _legacy_analog(row, valid):
    if not HEX.fullmatch(row["id"]) or row["finished"] > valid:
        raise EvidenceError("Analogue exceeds market cutoff")
    outcomes = row["matured_outcomes"]
    if any(x["mature_at"] > valid for x in outcomes):
        raise EvidenceError("Analogue outcome exceeds market cutoff")
    return {"id": row["id"], "finished": row["finished"], "stage": "SETUP_CONFIRMED",
            "outcomes": [_marks(x | {"horizon_hours": (x["mature_at"] - row["finished"]) // 3600}) for x in outcomes]}
