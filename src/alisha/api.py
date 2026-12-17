"""Causal candle evaluation over the frozen structural confirmation engines."""

from collections.abc import Iterable
from copy import deepcopy
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from math import isfinite
from re import fullmatch

from alisha.alisha_v2 import PREDICTIVE as V2_PREDICTIVE
from alisha.alisha_v2 import Variant
from alisha.candles import STEP, Bar
from alisha.confirmation_protocol import PREDICTIVE as PROSPECTIVE_PREDICTIVE
from alisha.trade_confirmation import STRATEGY, Candidate, Engine

PACKET_SCHEMA = "ALISHA_STRUCTURAL_EVIDENCE_V1"


def _utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Expected a timezone-aware timestamp")
    return value.astimezone(UTC)


def _normalize(bar: Bar) -> Bar:
    if type(bar.at) is not int or bar.at % STEP:
        raise ValueError("Expected a completed M5 close on the UTC grid")
    known = _utc(datetime.fromisoformat(bar.known))
    if known.timestamp() < bar.at:
        raise ValueError("Observation availability precedes the candle close")
    if fullmatch(r"[a-f0-9]{64}", bar.id) is None:
        raise ValueError("Expected a lowercase SHA-256 observation identity")
    if not all(isfinite(value) and value > 0 for value in (bar.o, bar.h, bar.low, bar.c)):
        raise ValueError("Expected finite positive BID prices")
    if not bar.low <= min(bar.o, bar.c) <= max(bar.o, bar.c) <= bar.h:
        raise ValueError("Open and close must lie within the candle range")
    return replace(bar, known=known.isoformat(timespec="microseconds").replace("+00:00", "Z"))


def research_qualification() -> dict[str, str]:
    """Return the recorded findings of the three frozen studies."""
    return {"v1": "NO_PREDICTIVE_EDGE_ESTABLISHED", "v2": V2_PREDICTIVE, "prospective": PROSPECTIVE_PREDICTIVE}


@dataclass(frozen=True, slots=True)
class ConfirmationResult:
    strategy: str
    calculation_version: str
    valid_at: datetime
    known_at: datetime
    last_observation: Bar | None
    context_ready: bool
    candidates: tuple[dict, ...]

    @property
    def execution_authorized(self) -> bool:
        return False

    def evidence_packet(self) -> dict:
        """Return a versioned JSON-compatible packet for the evaluated prefix."""
        age = None if self.last_observation is None else self.valid_at.timestamp() - self.last_observation.at
        payload = asdict(self)
        payload["valid_at"] = self.valid_at.isoformat()
        payload["known_at"] = self.known_at.isoformat()
        return payload | {
            "schema": PACKET_SCHEMA,
            "instrument": "XAUUSD",
            "price_basis": "BID",
            "timeframe": "M5",
            "freshness": {"status": "MISSING" if age is None else "STALE" if age >= STEP else "FRESH",
                          "event_age_seconds": age},
            "missing_evidence": [] if self.context_ready else ["COMPLETED_TIMEFRAME_CONTEXT"],
            "historical_qualification": research_qualification(),
            "execution_authorized": self.execution_authorized,
        }


def _candidate_state(candidate: Candidate) -> dict:
    achieved = {transition.state for transition in candidate.transitions}
    last = candidate.transitions[-1]
    return {
        "candidate_id": candidate.id,
        "direction": candidate.direction,
        "structural_state": candidate.stage,
        "decision": candidate.decision,
        "structurally_confirmed": candidate.decision == "SETUP_CONFIRMED",
        "missing_stages": [stage for stage in candidate.rules.sequence if stage not in achieved],
        "invalidation": {"condition": candidate.rules.invalidation, "triggered": last.state == "INVALIDATED",
                         "terminal_rule": last.rule if last.state == "INVALIDATED" else None},
        "supporting_observations": sorted({ref for transition in candidate.transitions for ref in transition.ids}),
        "transitions": [asdict(transition) for transition in candidate.transitions],
    }


class Evaluator:
    """Evaluate an ordered stream of available, completed candles for one strategy."""

    def __init__(self, strategy: str = STRATEGY):
        self._strategy = strategy
        selected = None if strategy == STRATEGY else Variant(strategy)
        self._engine = Engine(candidate=self._record_terminal, strategy=selected)
        self._closed: list[dict] = []
        self._last: Bar | None = None
        self._known_at: datetime | None = None

    def _record_terminal(self, candidate: Candidate) -> None:
        self._closed.append(_candidate_state(candidate))

    def _add(self, bar: Bar, known_at: datetime) -> None:
        if self._known_at is not None and known_at < self._known_at:
            raise ValueError("Knowledge time must advance monotonically")
        if self._last is not None and bar.at <= self._last.at:
            raise ValueError("Expected strictly ordered completed candles")
        self._closed.clear()
        self._engine.add(bar)
        self._last, self._known_at = bar, known_at

    def update(self, bar: Bar, *, known_at: datetime) -> ConfirmationResult:
        """Apply one completed, available candle and return state at its close."""
        known = _utc(known_at)
        bar = _normalize(bar)
        if datetime.fromisoformat(bar.known) > known:
            raise ValueError("Candle is unavailable at the requested knowledge cutoff")
        self._add(bar, known)
        return self.state(valid_at=datetime.fromtimestamp(bar.at, UTC), known_at=known)

    def state(self, *, valid_at: datetime, known_at: datetime) -> ConfirmationResult:
        """Read active candidates and candidates closed by the last update."""
        valid, known = _utc(valid_at), _utc(known_at)
        if valid > known:
            raise ValueError("Market time cannot exceed knowledge time")
        if self._last is not None and (valid.timestamp() < self._last.at or known < self._known_at):
            raise ValueError("Re-evaluate history to query an earlier cutoff")
        active = (_candidate_state(candidate) for candidate in self._engine.active.values())
        return ConfirmationResult(self._strategy, self._engine.strategy.rules.version, valid, known, self._last,
                                  self._engine.ready, (*deepcopy(self._closed), *active))


def evaluate_history(bars: Iterable[Bar], *, valid_at: datetime, known_at: datetime,
                     strategy: str = STRATEGY) -> ConfirmationResult:
    """Evaluate strictly ordered input rows visible at both the market and knowledge cutoffs."""
    valid, known = _utc(valid_at), _utc(known_at)
    if valid > known:
        raise ValueError("Market time cannot exceed knowledge time")
    evaluator = Evaluator(strategy)
    closed = []
    for row in bars:
        if row.at <= valid.timestamp():
            bar = _normalize(row)
            if datetime.fromisoformat(bar.known) <= known:
                evaluator._add(bar, known)
                closed.extend(evaluator._closed)
    evaluator._closed.clear()
    result = evaluator.state(valid_at=valid, known_at=known)
    return replace(result, candidates=(*closed, *result.candidates))
