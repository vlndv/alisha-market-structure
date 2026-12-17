"""Grounded explanation, constrained selection and independent output verification."""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from math import isfinite

from alisha.assistant_adapter import (
    LOCAL_UNCONFIGURED,
    MAX_MODEL_OUTPUT,
    SELECTION,
    InferenceSlot,
    configured_adapter,
)
from alisha.assistant_schema import EvidenceError, exact, json_bytes, load_bounded, validate
from alisha.candles import stamp
from alisha.confirmation_protocol import PREDICTIVE, REPLAY

RESULT = "RAGNATELA_LLM_INTERPRETATION_V1"
DEFINITIONS = {
    "SWEEP_OBSERVED": ("Sweep", "Price penetrated an eligible external level under the observed level rule."),
    "RECLAIM_CONFIRMED": ("Reclaim", "The completed close returned inside the level by the frozen margin."),
    "DISPLACEMENT_CONFIRMED": ("Displacement", "A later completed candle met the directional displacement rule."),
    "MSS_CONFIRMED": ("MSS", "The required completed-candle structural break was confirmed."),
    "RETRACEMENT_OBSERVED": ("First retracement", "The first eligible return intersected the selected zone."),
    "DEFENCE_CONFIRMED": ("Defence", "The completed follow-through candle satisfied the zone defence rule."),
}
FAILURES = {
    "ACCEPTED_BREAKOUT": "The completed closes reached the accepted-breakout condition before reclaim.",
    "PRE_SWEEP_STRUCTURE_ALREADY_BROKEN": "The qualifying structure was already broken before the sweep.",
    "SWEEP_EXTREME_CLOSE": "A completed close crossed the adverse sweep extreme.",
    "ORIGIN_ZONE_CLOSE": "A completed close crossed the adverse boundary of the selected zone.",
    "RECLAIM_DEADLINE": "The reclaim deadline elapsed.",
    "DISPLACEMENT_DEADLINE": "The displacement deadline elapsed.",
    "DEFENCE_DEADLINE": "The defence deadline elapsed.",
    "GLOBAL_DEADLINE": "The maximum sequence window elapsed.",
    "REQUIRED_CONTEXT_OR_PIVOT_MISSING": "Required timeframe context or a causal pivot was unavailable.",
    "REQUIRED_CANDLE_MISSING": "A required completed candle was missing.",
    "NO_QUALIFIED_FVG": "The observed displacement window had no qualifying fair value gap.",
    "FVG_SOURCE_COVERAGE_MISSING": "The fair value gap window lacked required candles.",
}
HISTORICAL_STATUSES = {
    "NO_PREDICTIVE_EDGE_ESTABLISHED": "The completed historical research established no predictive edge.",
    "NOT_EVALUABLE_AT_CUTOFF": "The historical study is unavailable at this cutoff.",
    "INSUFFICIENT_INDEPENDENT_EVIDENCE": "The historical variant study has insufficient independent evidence.",
    PREDICTIVE: "There is insufficient genuine prospective evidence.",
}
WINDOW_STATES = {"MATURED", "CENSORED"}


def _number(value):
    if type(value) not in {int, float} or not isfinite(value):
        raise EvidenceError("A numeric evidence field is invalid")
    return value


def _value(data, name):
    return _number(data[name]) if name in data and data[name] is not None else None


def _prices(stage, step, level):
    detail = step["detail"]
    if stage == "SWEEP_OBSERVED":
        return {k: v for k, v in (("level", _value(level, "price")), ("sweep extreme", _value(detail, "extreme")))
                if v is not None}
    if stage == "RECLAIM_CONFIRMED":
        return {"close": _number(detail["close"])} if "close" in detail else {}
    if stage == "DISPLACEMENT_CONFIRMED":
        return {"origin": _number(detail["origin"])} if "origin" in detail else {}
    if stage == "MSS_CONFIRMED":
        return {f"{frame} pivot": _number(detail[frame]["pivot"]["price"]) for frame in ("M5", "M15") if frame in detail}
    if stage == "RETRACEMENT_OBSERVED":
        zone = detail.get("zone")
        if isinstance(zone, list) and len(zone) == 2:
            return {"zone lower": _number(zone[0]), "zone upper": _number(zone[1])}
        if isinstance(zone, dict):
            return {"zone lower": _number(zone["lower"]), "zone upper": _number(zone["upper"])}
    if stage == "DEFENCE_CONFIRMED":
        return {key: _number(detail[key]) for key in ("close", "threshold") if key in detail}
    return {}


def _window(raw):
    status = raw["status"]
    hours = raw["hours"]
    if status not in WINDOW_STATES or type(hours) is not int or hours not in {1, 3, 9}:
        raise EvidenceError("Invalid historical window classification")
    data = {key: _value(raw, key) for key in ("directional_bid_bps", "mfe_bps", "mae_bps")}
    if (status == "CENSORED" and any(v is not None for v in data.values())
            or status == "MATURED" and data["directional_bid_bps"] is None):
        raise EvidenceError("Historical outcome marks contradict the window classification")
    return {"status": status, "hours": hours, **data}


def _count(value):
    if type(value) is not int or not 0 <= value <= 1214905:
        raise EvidenceError("Invalid historical evidence count")
    return value


def _context_claims(evidence, claims):
    ctx = evidence.context
    direction = evidence.packet["direction"]
    sign = {"BUY": 1, "SELL": -1, 1: 1, -1: -1, None: 0}[direction]
    context = {}
    for frame in ("H4", "H1"):
        if frame not in ctx:
            context[frame] = "unavailable"
            continue
        direction_sign = ctx[frame]
        if type(direction_sign) is not int or direction_sign not in {-1, 0, 1}:
            raise EvidenceError("Unexpected higher-timeframe direction")
        context[frame] = ("neutral" if direction_sign == 0 or sign == 0
                          else "supports the direction" if direction_sign == sign else "opposes the direction")
    claims["context"] = f"H4 context {context['H4']}. H1 structure {context['H1']}."
    contrad = []
    for value in evidence.packet["contradictions"]:
        frame = {"H4": "H4", "H1": "H1", "H4_OPPOSES_DIRECTION": "H4", "H1_OPPOSES_DIRECTION": "H1"}.get(value)
        if frame is None or context[frame] != "opposes the direction":
            raise EvidenceError("Contradiction disagrees with deterministic timeframe context")
        contrad.append(frame + " opposes the proposed direction")
    return contrad


def _historical(evidence, claims):
    stats = dict(evidence.research)
    if stats["historical_status"] not in HISTORICAL_STATUSES or stats["prospective_status"] != PREDICTIVE:
        raise EvidenceError("Unrecognized research qualification")
    analogues = []
    for item in evidence.analogues:
        analogues.append({"id": item["id"], "finished_at": stamp(item["finished"]), "stage": item["stage"],
                          "outcomes": [_window(row) for row in item["outcomes"]]})
    count = _count(evidence.total_analogues)
    claims["analogues"] = f"Retrieved {len(analogues)} prior confirmed analogues from {count} eligible indexed matches."
    claims["qualification"] = HISTORICAL_STATUSES[stats["historical_status"]] + " " + HISTORICAL_STATUSES[PREDICTIVE]
    if "historical_pairs" in stats:
        n = _count(stats["historical_pairs"])
        ci = stats.get("confidence_interval_available", False)
        if type(ci) is not bool:
            raise EvidenceError("Invalid interval availability")
        claims["qualification"] += f" The recorded one-hour comparison had {n} matched pairs."
        claims["qualification"] += (" A confidence interval is recorded." if ci
                                    else " A confidence interval is unavailable.")
    if "complete_vs_incomplete_1h_bps" in stats:
        delta = _value(stats, "complete_vs_incomplete_1h_bps")
        if delta is not None:
            claims["paired_mark"] = f"The archived complete-versus-incomplete one-hour paired difference was {delta:+.2f} BID bps."
    historical_outcomes = [_window(row) for row in stats.pop("archived_decision_outcomes", [])]
    all_outcomes = [*(x for a in analogues for x in a["outcomes"]), *historical_outcomes]
    marks = [item for item in all_outcomes if item["status"] == "MATURED"]
    censored = len(all_outcomes) - len(marks)
    if marks:
        chosen = marks[0]
        value = chosen["directional_bid_bps"]
        sample = [mark["directional_bid_bps"] for mark in marks if mark["hours"] == chosen["hours"]]
        claims["outcome_marks"] = (
            f"Retrieved {len(marks)} matured and {censored} censored BID windows. "
            f"One {chosen['hours']}-hour mark was {value:+.2f} bps. "
            f"The {len(sample)} retrieved marks at that horizon ranged from {min(sample):+.2f} to {max(sample):+.2f} bps."
        )
    elif censored:
        claims["outcome_marks"] = f"{censored} retrieved outcome windows were censored."
    else:
        claims["outcome_marks"] = "No matured outcome window was visible for the retrieved evidence."
    claims["economics"] = "BID marks describe archived price changes. Executable costs and fills are unavailable."
    return {"indexed_analogue_count": count, "analogue_records": analogues,
            "archived_decision_outcomes": historical_outcomes}, stats


def _ground(evidence):
    p = evidence.packet
    direction = {1: "BUY", -1: "SELL", "BUY": "BUY", "SELL": "SELL", None: None}[p["direction"]]
    mode = p.get("evidence_mode", p.get("mode"))
    labels = {REPLAY: "Forward-chained historical replay", "RETROSPECTIVE_RESEARCH": "Retrospective research"}
    if mode not in labels:
        raise EvidenceError("Only retrospective or historical replay evidence is interpretable")
    claims = {"state": f"XAUUSD {p['strategy']} {p['status']} at stage {p['stage']}. "
                       f"{labels[mode]}. Direction {direction or 'unavailable'}."}
    confirmed, missing = [], []
    evidence_ids = set()
    for i, (stage, (name, meaning)) in enumerate(DEFINITIONS.items()):
        key = f"stage_{i}"
        step = evidence.stages.get(stage)
        if step is None:
            missing.append(stage)
            claims[key] = f"{name} is missing from eligible evidence at this cutoff."
            continue
        prices = _prices(stage, step, evidence.level)
        at = stamp(step["at"])
        refs = step["ids"][:2]
        if any(ref not in evidence.provenance_ids for ref in refs):
            raise EvidenceError("A rendered citation is absent from verified provenance")
        evidence_ids.update(refs)
        confirmed.append({"stage": stage, "at": at, "rule": step["rule"], "observation_ids": refs,
                          "evidence_prices": prices})
        amounts = ", ".join(f"{name} {value:.5f}".rstrip("0").rstrip(".") for name, value in prices.items())
        claims[key] = f"{name} recorded at {at}. {meaning}" + (f" BID evidence {amounts}." if amounts else "")
    if p["status"] == "SETUP_CONFIRMED":
        claims["decision"] = "Every mandatory structural stage occurred under the frozen strategy."
    elif p["status"] == "WAIT" and missing:
        claims["decision"] = f"Wait for eligible completed-candle evidence of {DEFINITIONS[missing[0]][0].lower()}."
    elif p["status"] == "INSUFFICIENT_DATA":
        claims["decision"] = "Required observations are unavailable, incomplete or outside the eligible cutoff."
    elif p["status"] == "NO_SETUP":
        claims["decision"] = "No eligible sequence is present at the requested cutoff."
    else:
        claims["decision"] = f"The sequence ended with deterministic status {p['status']}."
    terminal = evidence.terminal_evidence
    if terminal and terminal["state"] == p["status"] and terminal["rule"] in FAILURES:
        claims["decision"] += " " + FAILURES[terminal["rule"]]
    claims["invalidation"] = "Invalidation tests adverse completed closes against the sweep and eligible zone boundaries."
    boundary = _value(p, "invalidation_boundary")
    if boundary is not None:
        claims["invalidation"] += f" The archived point-in-time boundary was {boundary:.5f} BID."
    contradictions = _context_claims(evidence, claims)
    history, research = _historical(evidence, claims)
    required = [key for key in claims if key != "paired_mark"]
    authoritative = {
        "schema": SELECTION, "packet_hash": evidence.packet_hash, "strategy": p["strategy"],
        "direction": direction, "status": p["status"], "stage": p["stage"], "evidence_mode": mode,
        "analogue_count": evidence.total_analogues, "historical_status": research["historical_status"],
        "prospective_status": PREDICTIVE, "evidence_ids": sorted(evidence_ids), "execution_authorized": False,
    }
    result = {
        "schema": RESULT, "source_packet": {"id": evidence.packet_id, "sha256": evidence.packet_hash,
            "schema": p["schema"], "catalog": evidence.catalog, "market_cutoff": stamp(evidence.market_cutoff),
            "known_at": stamp(evidence.knowledge_cutoff)},
        "strategy": p["strategy"], "strategy_version": p["strategy_version"], "instrument": "XAUUSD",
        "direction": direction, "deterministic_status": p["status"], "confirmation_stage": p["stage"],
        "confirmed_evidence": confirmed, "missing_requirements": missing, "contradictions": contradictions,
        "historical_context": history, "statistical_qualification": research,
        "data_freshness": evidence.freshness, "research_mode": mode, "execution_authorized": False,
        "authority_verified": True,
    }
    return result, authoritative, claims, required


def verify_selection(response, authoritative, claims, required):
    proposal = load_bounded(response, MAX_MODEL_OUTPUT)
    validate("selection", proposal)
    order = proposal["claim_order"]
    echo = {key: val for key, val in proposal.items() if key != "claim_order"}
    if not exact(echo, authoritative) or not set(required) <= set(order) <= claims.keys():
        raise EvidenceError("Model response contradicts or exceeds verified evidence")
    return order


class ConfirmationAssistant:
    def __init__(self, archive, *, adapter=None, timeout=None):
        self.archive, self.adapter = archive, adapter
        self.slot = None if adapter is None else InferenceSlot(adapter) if timeout is None else InferenceSlot(
            adapter, timeout=timeout,
        )

    @classmethod
    def default(cls, archive):
        return cls(archive, adapter=configured_adapter())

    def _safe(self, request):
        evidence = self.archive.collect(request)
        try:
            return evidence, _ground(evidence)
        except (KeyError, TypeError, AttributeError, OverflowError) as exc:
            raise EvidenceError("Evidence fields are inconsistent with the interpretation contract") from exc

    @staticmethod
    def _unavailable():
        return {"schema": RESULT, "source_packet": None, "strategy": None, "strategy_version": None,
                "instrument": "XAUUSD", "direction": None, "deterministic_status": "INSUFFICIENT_DATA",
                "confirmation_stage": None, "confirmed_evidence": [], "missing_requirements": [],
                "contradictions": [], "historical_context": {}, "statistical_qualification": {"prospective_status": PREDICTIVE},
                "data_freshness": {"availability": "EVIDENCE_UNAVAILABLE"}, "research_mode": "EVIDENCE_UNAVAILABLE",
                "explanation": "Insufficient verified archived evidence at the requested cutoffs.",
                "verification": {"result": "EVIDENCE_REJECTED", "model_mode": "NOT_INVOKED"},
                "execution_authorized": False, "authority_verified": False}

    def answer(self, request, *, use_model=True):
        try:
            _, (result, authoritative, claims, required) = self._safe(request)
        except (ValueError, OSError, sqlite3.Error):
            return self._unavailable()
        order = list(claims)
        reason = "DETERMINISTIC_REQUEST" if not use_model else LOCAL_UNCONFIGURED
        mode = "DETERMINISTIC_FALLBACK"
        selected = "FALLBACK"
        if self.slot is not None and use_model:
            payload = json_bytes({"contract": SELECTION, "authoritative": authoritative,
                                  "allowed_claims": claims, "required_claim_ids": required})
            raw, reason = self.slot.call(payload)
            if raw is not None:
                try:
                    order = verify_selection(raw, authoritative, claims, required)
                except EvidenceError:
                    reason = "MODEL_OUTPUT_REJECTED"
                else:
                    mode, selected = self.adapter.mode, "VERIFIED_SELECTION"
        result["explanation"] = " ".join(claims[key] for key in order)
        result["verification"] = {
            "result": selected, "model_mode": mode, "reason": reason,
            "model_identity": self.adapter.identity if self.adapter and use_model else None,
            "model_configuration_sha256": self.adapter.configuration_sha256 if self.adapter and use_model else None,
            "created_at": datetime.now(UTC).isoformat(),
        }
        validate("interpretation", result)
        return result

    def view(self, request, kind):
        if kind in {"explain", "interpretation"}:
            return self.answer(request, use_model=kind == "interpretation")
        evidence, (checked, _, _, _) = self._safe(request)
        base = {"source_packet": checked["source_packet"], "research_mode": checked["research_mode"],
                "execution_authorized": False}
        if kind == "packet":
            return base | {"packet": evidence.packet}
        if kind == "analogs":
            return base | {"historical_context": checked["historical_context"]}
        if kind == "provenance":
            proof = base | {"observation_ids": evidence.provenance_ids,
                            "snapshot_sha256": evidence.packet.get("source_snapshot_sha256",
                                evidence.packet.get("research_snapshot_sha256", evidence.packet.get("source_sha256"))),
                            "specification_sha256": evidence.packet.get("specification_hash",
                                evidence.packet.get("specification_sha256"))}
            if evidence.catalog == "replay":
                proof["graph_edges"] = self.archive.replay_edges(request, evidence)
            return proof
        raise EvidenceError("Unknown research interpretation view")
