"""Frozen ALISHA V2 variants, replayed with the same causal features as V1."""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, replace

from alisha.candles import STEP, identity
from alisha.trade_confirmation import LANDMARK, RULES, Alisha, Engine, volatility

VERSION = "2.0.0"
SCHEMA = "RAGNATELA_TRADE_CONFIRMATION_PACKET_V2"
DB_SCHEMA = "RAGNATELA_ALISHA_RESEARCH_V2"
LOCK_SHA = "734352b4e3f50c4780ed21f0f7c334bcfeb03fd24e779b042d87acaa575864a0"
A, B, FVG, PIVOT, D = ("ALISHA_V2_A", "ALISHA_V2_B", "ALISHA_V2_C_FVG", "ALISHA_V2_C_PIVOT", "ALISHA_V2_D")
VARIANTS = (A, B, FVG, PIVOT, D)
INVALIDATION = "CLOSE_BEYOND_SWEEP_EXTREME_OR_POST_MSS_SELECTED_ZONE"
RESEARCH = "EXPLORATORY_PREVIOUSLY_INSPECTED_HISTORY"
PREDICTIVE = "INSUFFICIENT_INDEPENDENT_EVIDENCE"


def false_reclaim(decision: str, terminal_rule: str, reclaimed: bool) -> bool:
    return not reclaimed and (
        decision == "EXPIRED" or (decision == "INVALIDATED" and terminal_rule == "ACCEPTED_BREAKOUT")
    )


def directional_stratum(side, h1, h4):
    if h1 == side:
        return "H1_ALIGNED"
    if h1 == 0:
        return "UNRESOLVED"
    return "H1_COUNTERTREND_H4_AGREES" if h4 == side else "H1_COUNTERTREND_NO_H4_AGREEMENT"


def fvg_at_mss(bars, displacement, direction, at):
    """Separate missing inputs from a valid three-candle window without a gap."""
    rows = [row for row in bars if displacement - STEP <= row.at <= min(at, displacement + STEP)]
    if [row.at for row in rows] != [displacement - STEP, displacement, displacement + STEP]:
        return None, ()
    first, _, third = rows
    zone = (first.h, third.low) if direction == 1 else (third.h, first.low)
    return zone if zone[0] < zone[1] else None, tuple(row.id for row in rows)


class Variant(Alisha):
    def __init__(self, name):
        if name not in VARIANTS:
            raise ValueError("Unknown ALISHA variant")
        self.name = name
        self.rules = RULES if name == A else replace(
            RULES, id=name, version=VERSION, invalidation=INVALIDATION,
            reclaim_bars=4 if name == D else RULES.reclaim_bars,
            displacement_bars=8 if name == D else RULES.displacement_bars,
        )

    def advance(self, candidate, bar, previous, engine):
        last = candidate.transitions[-1].at
        if (self.name == B and candidate.stage == "DISPLACEMENT_CONFIRMED"
                and candidate.context["H1"] == candidate.direction):
            self._aligned_break(candidate, bar, previous, engine, last)
            return
        before = candidate.stage
        super().advance(candidate, bar, previous, engine)
        if (self.name in (FVG, PIVOT) and before == "DISPLACEMENT_CONFIRMED"
                and candidate.stage == "MSS_CONFIRMED"):
            self._select_zone(candidate, bar, engine.bars, last)

    def _aligned_break(self, c, bar, previous, engine, displacement):
        # Delegate gap, invalidation and terminal precedence to the original state machine.
        elapsed = bar.at - c.sweep_at
        if (c.decision != "WAIT" or not engine.ready or previous is None
                or previous.at + STEP != bar.at or elapsed > self.rules.maximum_seconds
                or c.direction * (bar.c - c.extreme) < 0):
            super().advance(c, bar, previous, engine)
            return
        m15 = engine.frames[900].recent
        pivot = c.m15
        if (pivot is not None and len(m15) >= 2 and m15[-1].at == bar.at
                and bar.at - 900 >= displacement and c.direction * (m15[-2].c - pivot.price) <= 0):
            self._break(c, "M15", pivot, bar.c, m15[-2].c, (*m15[-1].ids, *m15[-2].ids),
                        self.rules.margin_atr * c.atr, bar.at)
        if "M15" in c.crossed:
            proof = c.crossed["M15"]
            c.transition(bar, "MSS_CONFIRMED", "H1_ALIGNED_M15_PROTECTED_CLOSE_BREAK", {
                "M15": proof, "M5_policy": "EXECUTION_RETEST_AND_DEFENCE",
                "zone": self._zone(c, c.zone, "DISPLACEMENT_ORIGIN", displacement, bar.at,
                                   (c.transitions[-1].ids[0],)),
            }, proof["ids"])
        if elapsed == self.rules.maximum_seconds:
            c.transition(bar, "EXPIRED", "GLOBAL_DEADLINE")

    @staticmethod
    def _zone(candidate, bounds, kind, formation, available, refs):
        return {"kind": kind, "formation_at": formation, "available_at": available,
                "lower": bounds[0], "upper": bounds[1], "source_observations": refs,
                "invalidation": candidate.rules.invalidation}

    def _select_zone(self, candidate, bar, bars, displacement):
        # The inherited transition can also expire at this close. Update its MSS evidence in place.
        index = -1 if candidate.decision == "WAIT" else -2
        step = candidate.transitions[index]
        if self.name == FVG:
            bounds, refs = fvg_at_mss(bars, displacement, candidate.direction, bar.at)
            if bounds is None:
                reason = "NO_QUALIFIED_FVG" if refs else "FVG_SOURCE_COVERAGE_MISSING"
                candidate.transitions[index] = replace(
                    step, detail={**step.detail, "zone": None, "zone_unavailable": reason},
                )
                if candidate.decision == "WAIT":
                    candidate.transition(bar, "INVALIDATED" if refs else "INSUFFICIENT_DATA", reason, ids=refs)
                return
            kind, formation = "DISPLACEMENT_FVG", displacement + STEP
        else:
            bounds = (candidate.m15.price, candidate.m15.price)
            refs = candidate.crossed["M15"]["ids"]
            kind, formation = "BROKEN_M15_PIVOT", bar.at
        candidate.zone = bounds
        zone = self._zone(candidate, bounds, kind, formation, bar.at, refs)
        candidate.transitions[index] = replace(
            step, detail={**step.detail, "zone": zone}, ids=tuple(dict.fromkeys((*step.ids, *refs))),
        )


class Replay(Engine):
    """Share completed-frame features across variant states without sharing their decisions."""

    def __init__(self, level_sink, candidate_sink, h4_sink=lambda *_: None):
        super().__init__(level=level_sink)
        self.variants = {name: Variant(name) for name in VARIANTS}
        self.active_by_variant = {name: {} for name in VARIANTS}
        self.interactions = {name: Counter() for name in VARIANTS}
        self.latest_sweeps = dict.fromkeys(VARIANTS, -LANDMARK)
        self.candidate_sink_for = candidate_sink
        self.h4_sink = h4_sink
        self.placebo_volatility = None
        self.bar_context = None
        self.h4_key = None
        self.h4_identity = None

    def add(self, bar):
        previous = self.bars[-1] if self.bars else None
        if bar.at % STEP or (previous is not None and bar.at <= previous.at):
            raise ValueError("Expected strictly ordered M5 closes on the UTC grid")
        self._feature_update(bar, previous)
        self.bar_context = None
        for level in self.calendar.add(bar):
            self.level_sink(level)
        eligible = [level for level in self.calendar.active if level.available <= bar.at - STEP]
        potential = []
        if self.atr and previous:
            for level in eligible:
                side = level.side
                penetration = side * ((bar.h if side == 1 else bar.low) - level.price)
                if penetration >= 0 and 0 <= side * (level.price - previous.c) <= self.atr:
                    potential.append(level)
        for name, strategy in self.variants.items():
            self.active = self.active_by_variant[name]
            self.counts = self.interactions[name]
            self.seen_sweep = self.latest_sweeps[name]
            self.candidate_sink = lambda candidate, variant=name: self._persist(variant, candidate)
            occupied = set(self.active)
            for uid, candidate in tuple(self.active.items()):
                strategy.advance(candidate, bar, previous, self)
                if candidate.decision != "WAIT":
                    self.candidate_sink(candidate)
                    del self.active[uid]
            for level in potential:
                if level.id not in occupied:
                    strategy.observe_level(self, level, bar, previous)
            self.latest_sweeps[name] = self.seen_sweep
        self.placebo_volatility = (
            volatility(self.atr, previous.c) if self.ready and bar.at % 900 == 0 and previous else None
        )
        if previous and previous.at + STEP == bar.at:
            self.ranges.append(max(bar.h - bar.low, abs(bar.h - previous.c), abs(bar.low - previous.c)))

    def _context(self, bar, previous):
        if self.bar_context is None:
            direction, pivots = self.frames[14400].direction()
            key = tuple((pivot.at, pivot.available) for pivot in pivots)
            if self.h4_key != key:
                self.h4_key = key
                self.h4_identity = identity(VERSION, "H4_STRUCTURE", repr(key))
                self.h4_sink(self.h4_identity, [asdict(pivot) for pivot in pivots])
            self.bar_context = {**super()._context(bar, previous), "H4_structure": direction,
                                "H4_structure_proof": self.h4_identity}
        return self.bar_context

    def _persist(self, name, candidate):
        uid = candidate.id if name == A else identity(name, VERSION, candidate.level.id, str(candidate.sweep_at))
        self.candidate_sink_for(name, uid, candidate)

    def finish(self):
        for name, active in self.active_by_variant.items():
            for candidate in active.values():
                self._persist(name, candidate)
            active.clear()
