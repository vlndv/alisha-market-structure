"""Causal, retrospective market structure observation and ALISHA confirmation."""
from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from math import fsum
from time import perf_counter
from typing import Protocol

from alisha.candles import DAY, STEP, Bar, evidence, identity

VERSION = "1.0.0"
STRATEGY = "ALISHA_V1"
SCHEMA = "RAGNATELA_TRADE_CONFIRMATION_PACKET_V1"
DB_SCHEMA = "RAGNATELA_TRADE_CONFIRMATION_RESEARCH_V1"
LOCK_SHA = "86a4bf4bce518970b7a86da6a35a82d1ca74a0cdef6394390a3c550ed1a9e1cc"
SOURCE_SHA = "88bbd16e6a670ee6bc572f5efb4c5146edc89be1fdaaf8fab8d363386867200c"
STAGES = (
    "LEVEL_ELIGIBLE", "SWEEP_OBSERVED", "RECLAIM_CONFIRMED", "DISPLACEMENT_CONFIRMED",
    "MSS_CONFIRMED", "RETRACEMENT_OBSERVED", "DEFENCE_CONFIRMED", "SETUP_CONFIRMED",
)
INVALIDATION = "CLOSE_BEYOND_SWEEP_EXTREME_OR_POST_MSS_ORIGIN_ZONE"
LANDMARK = 10800
WEEK = DAY * 7


@dataclass(frozen=True, slots=True)
class StrategyRules:
    id: str = STRATEGY
    version: str = VERSION
    locations: tuple[str, ...] = ("DAY", "WEEK", "ASIA")
    sequence: tuple[str, ...] = STAGES
    timeframes: tuple[str, ...] = ("H4_CONTEXT", "H1_AUTHORITY", "M15_SETUP", "M5_EXECUTION")
    maximum_seconds: int = LANDMARK
    minimum_penetration: float = 0.05
    penetration_atr: float = 0.10
    margin_atr: float = 0.05
    reclaim_bars: int = 3
    displacement_bars: int = 6
    body_atr: float = 0.75
    range_atr: float = 1.1
    close_quartile: float = 0.75
    zone_atr: float = 0.25
    defence_bars: int = 4
    invalidation: str = INVALIDATION
    horizons_hours: tuple[int, ...] = (1, 3, 9)


RULES = StrategyRules()


@dataclass(frozen=True, slots=True)
class Candle:
    at: int
    o: float
    h: float
    low: float
    c: float
    ids: tuple[str, ...]

    @classmethod
    def aggregate(cls, rows) -> Candle:
        return cls(rows[-1].at, rows[0].o, max(row.h for row in rows), min(row.low for row in rows),
                   rows[-1].c, tuple(row.id for row in rows))


@dataclass(frozen=True, slots=True)
class Pivot:
    at: int
    available: int
    price: float
    ids: tuple[str, ...]


class Structure:
    def __init__(self, width: int):
        self.width = width
        self.recent: deque[Candle] = deque(maxlen=5)
        self.pivots: dict[int, deque[Pivot]] = {1: deque(maxlen=2), -1: deque(maxlen=2)}

    def add(self, candle: Candle) -> None:
        if self.recent and self.recent[-1].at + self.width != candle.at:
            self.recent.clear()
            # A gap removes continuity from the window. Previously confirmed pivots remain factual.
        self.recent.append(candle)
        if len(self.recent) != 5:
            return
        center = self.recent[2]
        for side, attr in ((1, "h"), (-1, "low")):
            value = getattr(center, attr)
            if all(side * (value - getattr(row, attr)) > 0 for row in self.recent if row != center):
                self.pivots[side].append(Pivot(
                    center.at, candle.at, value, tuple(ref for row in self.recent for ref in row.ids),
                ))

    def prior(self, side: int, cutoff: int, age: int) -> Pivot | None:
        return next((p for p in reversed(self.pivots[side]) if p.available <= cutoff
                     and p.at >= cutoff - age), None)

    def direction(self) -> tuple[int, tuple[Pivot, ...]]:
        high, low = self.pivots[1], self.pivots[-1]
        if len(high) < 2 or len(low) < 2:
            return 0, ()
        dh, dl = high[-1].price - high[0].price, low[-1].price - low[0].price
        return (1 if dh > 0 and dl > 0 else -1 if dh < 0 and dl < 0 else 0), (*high, *low)


@dataclass(frozen=True, slots=True)
class Location:
    id: str
    kind: str
    side: int
    start: int
    available: int
    expiry: int
    price: float
    extreme: str
    support: dict
    calendar: str = "UTC_WEEKDAY_ISO_WEEK_TOKYO_00_06"


def weekday(day: int) -> int:
    return (day + 3) % 7


class LevelCalendar:
    def __init__(self):
        self.day: int | None = None
        self.week: int | None = None
        self.rows: list[Bar] = []
        self.week_rows: list[Bar] = []
        self.week_days = 0
        self.active: list[Location] = []

    def _levels(self, kind, rows, start, end, expiry) -> list[Location]:
        proof = evidence(rows)
        return [
            Location(identity(STRATEGY, VERSION, kind, str(start), str(side)), kind, side, start, end, expiry,
                     row.h if side == 1 else row.low, row.id, proof)
            for side, row in ((1, max(rows, key=lambda row: row.h)), (-1, min(rows, key=lambda row: row.low)))
        ]

    def _close_day(self) -> list[Location]:
        if len(self.rows) < 240:
            return []
        if self.day is None:
            raise RuntimeError("Cannot finalize an uninitialized UTC day")
        self.week_rows.extend(self.rows)
        self.week_days += 1
        start = self.day * DAY
        expiry = start + (4 if weekday(self.day) == 4 else 2) * DAY
        return self._levels("DAY", self.rows, start, start + DAY, expiry)

    def add(self, bar: Bar) -> list[Location]:
        day = (bar.at - STEP) // DAY
        monday = day - weekday(day)
        new = []
        if self.day is not None and self.day != day:
            new.extend(self._close_day())
        if self.week is not None and self.week != monday:
            if self.week_days >= 4:
                start = self.week * DAY
                new.extend(self._levels("WEEK", self.week_rows, start, start + WEEK, start + 2 * WEEK))
            self.week_rows, self.week_days = [], 0
        if self.day != day:
            self.day, self.week, self.rows = day, monday, []
        if weekday(day) < 5:
            self.rows.append(bar)
            if bar.at == day * DAY + 21600 and len(self.rows) == 72:
                new.extend(self._levels("ASIA", self.rows, day * DAY, bar.at, (day + 1) * DAY))
        self.active = [row for row in (*self.active, *new) if bar.at <= row.expiry]
        return new


def session(at: int) -> str:
    return ("ASIA", "EUROPE", "US", "OTHER")[(at % DAY >= 21600) + (at % DAY >= 43200)
                                              + (at % DAY >= 72000)]


def volatility(atr: float, close: float) -> int:
    bps = atr / close * 10000
    return int(bps >= 3) + int(bps >= 6)


@dataclass(frozen=True, slots=True)
class Transition:
    at: int
    previous: str
    state: str
    rule: str
    ids: tuple[str, ...]
    detail: dict
    strategy: str = STRATEGY
    version: str = VERSION
    causal_eligible: bool = True
    invalidation: str = INVALIDATION


@dataclass(slots=True)
class Candidate:
    id: str
    level: Location
    sweep_at: int
    extreme: float
    atr: float
    context: dict
    m5: Pivot | None
    m15: Pivot | None
    rules: StrategyRules
    stage: str = "NO_SETUP"
    decision: str = "WAIT"
    transitions: list[Transition] = field(default_factory=list)
    outside_count: int = 0
    crossed: dict = field(default_factory=dict)
    zone: tuple[float, float] | None = None
    retest: Candle | None = None
    in_zone: bool = False
    later_entries: list[dict] = field(default_factory=list)

    @property
    def direction(self) -> int:
        return -self.level.side

    def transition(self, bar: Bar, state: str, rule: str, detail: dict | None = None, ids=()) -> None:
        if self.decision != "WAIT":
            raise ValueError("A terminal sequence cannot transition")
        previous = self.stage
        if state in self.rules.sequence:
            expected = self.rules.sequence[0] if previous == "NO_SETUP" else self.rules.sequence[
                self.rules.sequence.index(previous) + 1
            ]
            if expected != state:
                raise ValueError("Ineligible ALISHA transition")
            self.stage = state
        if state in {"SETUP_CONFIRMED", "EXPIRED", "INVALIDATED", "INSUFFICIENT_DATA"}:
            self.decision = state
        self.transitions.append(Transition(bar.at, previous, state, rule, tuple(dict.fromkeys((bar.id, *ids))),
                                           detail or {}, strategy=self.rules.id, version=self.rules.version,
                                           invalidation=self.rules.invalidation))


class ConfirmationStrategy(Protocol):
    rules: StrategyRules

    def observe_level(self, engine: Engine, location: Location, bar: Bar, previous: Bar) -> None: ...

    def advance(self, candidate: Candidate, bar: Bar, previous: Bar | None, engine: Engine) -> None: ...


class Alisha:
    rules = RULES

    def observe_level(self, engine: Engine, location: Location, bar: Bar, previous: Bar) -> None:
        if engine.atr is None:
            return
        side = location.side
        penetration = side * ((bar.h if side == 1 else bar.low) - location.price)
        approach = side * (location.price - previous.c)
        if penetration < 0 or not 0 <= approach <= engine.atr:
            return
        engine.counts["TOUCH" if penetration == 0 else "PENETRATION"] += 1
        r = self.rules
        if penetration < max(r.minimum_penetration, r.penetration_atr * engine.atr):
            return
        engine.seen_sweep = bar.at
        m5 = engine.frames[STEP].prior(-side, bar.at - STEP, 7200)
        m15 = engine.frames[900].prior(-side, bar.at - STEP, 28800)
        extreme = bar.h if side == 1 else bar.low
        c = Candidate(identity(r.id, r.version, location.id, str(bar.at)), location, bar.at, extreme,
                      engine.atr, engine._context(bar, previous), m5, m15, r)
        c.transition(bar, "LEVEL_ELIGIBLE", "FINALIZED_LOCATION", ids=(location.extreme,))
        c.transition(bar, "SWEEP_OBSERVED", "OBSERVED_LEVEL_PENETRATION",
                     {"penetration": penetration, "atr": engine.atr, "close": bar.c, "extreme": extreme},
                     (previous.id, *engine.atr_ids))
        m15_rows = engine.frames[900].recent
        last_m15 = next((row for row in reversed(m15_rows) if row.at < bar.at), None)
        if (not engine.ready or not c.context["H1_structure_available"] or m5 is None or m15 is None
                or last_m15 is None):
            c.transition(bar, "INSUFFICIENT_DATA", "REQUIRED_CONTEXT_OR_PIVOT_MISSING")
        elif c.direction * (previous.c - m5.price) > 0 or c.direction * (last_m15.c - m15.price) > 0:
            c.transition(bar, "INVALIDATED", "PRE_SWEEP_STRUCTURE_ALREADY_BROKEN")
        else:
            self.advance(c, bar, previous, engine)
        if c.decision == "WAIT":
            engine.active[location.id] = c
        else:
            engine.candidate_sink(c)

    def advance(self, c: Candidate, bar: Bar, previous: Bar | None, engine: Engine) -> None:
        rules = self.rules
        if c.decision != "WAIT":
            return
        if not engine.ready or previous is None or bar.at - previous.at != STEP:
            c.transition(bar, "INSUFFICIENT_DATA", "REQUIRED_CANDLE_MISSING")
            return
        at, d, stage = bar.at, c.direction, c.stage
        elapsed = at - c.sweep_at
        if elapsed > rules.maximum_seconds:
            c.transition(bar, "EXPIRED", "GLOBAL_DEADLINE")
            return
        if stage != "SWEEP_OBSERVED" and d * (bar.c - c.extreme) < 0:
            c.transition(bar, "INVALIDATED", "SWEEP_EXTREME_CLOSE", {"close": bar.c, "boundary": c.extreme})
            return
        margin = rules.margin_atr * c.atr
        last = c.transitions[-1].at
        if stage == "SWEEP_OBSERVED":
            depth = d * (bar.c - c.level.price)
            if depth >= margin:
                c.transition(bar, "RECLAIM_CONFIRMED", "CLOSE_INSIDE_LEVEL",
                             {"depth": depth, "elapsed_seconds": elapsed, "close": bar.c})
            elif depth < 0 and c.outside_count:
                c.transition(bar, "INVALIDATED", "ACCEPTED_BREAKOUT", {"close": bar.c}, (previous.id,))
            elif elapsed >= rules.reclaim_bars * STEP:
                c.transition(bar, "EXPIRED", "RECLAIM_DEADLINE")
            else:
                c.outside_count = int(depth < 0)
        elif stage == "RECLAIM_CONFIRMED":
            atr = engine.atr
            if atr is None:
                raise RuntimeError("Eligible displacement requires prior ATR")
            body = d * (bar.c - bar.o)
            size = bar.h - bar.low
            position = d * (bar.c - (bar.low if d == 1 else bar.h)) / size if size else 0
            if at > last and body >= rules.body_atr * atr and size >= rules.range_atr * atr and (
                position >= rules.close_quartile
            ):
                c.zone = tuple(sorted((bar.o, bar.o + d * rules.zone_atr * c.atr)))
                c.transition(bar, "DISPLACEMENT_CONFIRMED", "DIRECTIONAL_DISPLACEMENT",
                             {"body_atr": body / atr, "range_atr": size / atr, "close_position": position,
                              "atr": atr, "origin": bar.o}, engine.atr_ids)
            elif at - last >= rules.displacement_bars * STEP:
                c.transition(bar, "EXPIRED", "DISPLACEMENT_DEADLINE")
        elif stage == "DISPLACEMENT_CONFIRMED":
            m15 = engine.frames[900].recent
            self._break(c, "M5", c.m5, bar.c, previous.c, (bar.id, previous.id), margin, at)
            if len(m15) >= 2 and m15[-1].at == at and at - 900 >= last:
                self._break(c, "M15", c.m15, bar.c, m15[-2].c, (*m15[-1].ids, *m15[-2].ids), margin, at)
            if len(c.crossed) == 2:
                if c.zone is None:
                    raise RuntimeError("MSS requires a displacement origin")
                zone = {"kind": "DISPLACEMENT_ORIGIN", "formation_at": last, "available_at": at,
                        "lower": c.zone[0], "upper": c.zone[1], "source_observation": c.transitions[-1].ids[0],
                        "invalidation": rules.invalidation}
                c.transition(bar, "MSS_CONFIRMED", "DUAL_TIMEFRAME_CLOSE_BREAK", c.crossed | {"zone": zone},
                             tuple(ref for item in c.crossed.values() for ref in item["ids"]))
        else:
            if c.zone is None:
                raise RuntimeError("Retracement requires an eligible displacement origin")
            edge = c.zone[0] if d == 1 else c.zone[1]
            if d * (bar.c - edge) < 0:
                c.transition(bar, "INVALIDATED", "ORIGIN_ZONE_CLOSE", {"close": bar.c, "boundary": edge})
                return
            touch = bar.low <= c.zone[1] and bar.h >= c.zone[0]
            if stage == "MSS_CONFIRMED" and touch:
                c.retest = Candle.aggregate((bar,))
                c.in_zone = True
                c.transition(bar, "RETRACEMENT_OBSERVED", "FIRST_ORIGIN_ZONE_RETURN", {"zone": c.zone})
            elif stage == "RETRACEMENT_OBSERVED":
                if c.retest is None:
                    raise RuntimeError("Defence requires retracement evidence")
                if touch and not c.in_zone:
                    c.later_entries.append({"at": at, "id": bar.id})
                c.in_zone = touch
                bars_since = (at - last) // STEP
                target = c.retest.h if d == 1 else c.retest.low
                if bars_since >= 2 and d * (bar.c - target) >= margin:
                    c.transition(bar, "DEFENCE_CONFIRMED", "TWO_BAR_HOLD_AND_REJECTION",
                                 {"close": bar.c, "threshold": target + d * margin, "bars": bars_since,
                                  "later_entries": c.later_entries},
                                 (*c.retest.ids, *(row.id for row in list(engine.bars)[-bars_since-1:-1])))
                    c.transition(bar, "SETUP_CONFIRMED", "ALL_MANDATORY_STEPS")
                elif bars_since >= rules.defence_bars:
                    c.transition(bar, "EXPIRED", "DEFENCE_DEADLINE", {"later_entries": c.later_entries})
        if c.decision == "WAIT" and elapsed == rules.maximum_seconds:
            c.transition(bar, "EXPIRED", "GLOBAL_DEADLINE")

    @staticmethod
    def _break(c, frame, pivot, close, previous, ids, margin, at):
        if pivot is None or frame in c.crossed:
            return
        threshold = pivot.price + c.direction * margin
        if c.direction * (previous - threshold) <= 0 < c.direction * (close - threshold):
            c.crossed[frame] = {"at": at, "pivot": asdict(pivot), "close": close,
                                "threshold": threshold, "ids": (*ids, *pivot.ids)}


class Engine:
    def __init__(self, *, level: Callable = lambda _: None, candidate: Callable = lambda _: None,
                 strategy: ConfirmationStrategy | None = None):
        self.strategy = strategy or Alisha()
        self.level_sink, self.candidate_sink = level, candidate
        self.frames = {width: Structure(width) for width in (STEP, 900, 3600, 14400)}
        self.calendar = LevelCalendar()
        self.bars: deque[Bar] = deque(maxlen=48)
        self.ranges: deque[float] = deque(maxlen=14)
        self.atr: float | None = None
        self.atr_ids: tuple[str, ...] = ()
        self.active: dict[str, Candidate] = {}
        self.counts: Counter = Counter()
        self.timings: Counter = Counter()
        self.ready = False
        self.near_level = False
        self.away_sides: tuple[int, ...] = ()
        self.control_ready = False
        self.seen_sweep = -LANDMARK

    def _feature_update(self, bar, previous):
        if previous is not None and previous.at != bar.at - STEP:
            self.bars.clear()
            self.ranges.clear()
        self.atr = fsum(self.ranges) / 14 if len(self.ranges) == 14 else None
        self.atr_ids = tuple(row.id for row in list(self.bars)[-15:]) if self.atr else ()
        self.bars.append(bar)
        for width, structure in self.frames.items():
            n = width // STEP
            if bar.at % width == 0 and len(self.bars) >= n:
                structure.add(Candle.aggregate(list(self.bars)[-n:]))
        latest = {width: structure.recent for width, structure in self.frames.items()}
        self.ready = bool(self.atr and all(rows and rows[-1].at == bar.at // width * width
                                          for width, rows in latest.items())
                          and len(latest[14400]) >= 2)

    def _context(self, bar, previous):
        h1, pivots = self.frames[3600].direction()
        h4 = self.frames[14400].recent
        delta = h4[-1].c - h4[-2].c if len(h4) >= 2 else 0
        return {"H4": int(delta > 0) - int(delta < 0), "H1": h1,
                "H1_pivots": [asdict(pivot) for pivot in pivots],
                "H1_structure_available": bool(pivots),
                "H4_observations": [ref for row in list(h4)[-2:] for ref in row.ids],
                "volatility": volatility(self.atr, previous.c), "session": session(bar.at),
                "atr": self.atr, "atr_observations": self.atr_ids}

    def add(self, bar: Bar) -> None:
        previous = self.bars[-1] if self.bars else None
        if previous and (bar.at <= previous.at or bar.at % STEP):
            raise ValueError("Expected strictly ordered M5 closes on the UTC grid")
        started = perf_counter()
        self._feature_update(bar, previous)
        for item in self.calendar.add(bar):
            self.level_sink(item)
        mark = perf_counter()
        self.timings["feature_seconds"] += mark - started
        occupied = set(self.active)
        for uid, candidate in tuple(self.active.items()):
            self.strategy.advance(candidate, bar, previous, self)
            if candidate.decision != "WAIT":
                self.candidate_sink(candidate)
                del self.active[uid]
        now = perf_counter()
        self.timings["sequence_seconds"] += now - mark
        eligible = [location for location in self.calendar.active if location.available <= bar.at - STEP]
        if self.atr and previous:
            for location in eligible:
                if location.id not in occupied:
                    self.strategy.observe_level(self, location, bar, previous)
        self.near_level = bool(self.atr and any(
            bar.low - self.atr <= row.price <= bar.h + self.atr for row in eligible
        ))
        self.control_ready = self.ready and self.seen_sweep < bar.at - LANDMARK
        self.away_sides = ()
        if self.control_ready and eligible and not self.near_level and previous and self.atr:
            self.away_sides = tuple(
                side for side in (1, -1)
                if side * (bar.c - bar.o) >= RULES.body_atr * self.atr
                and (pivot := self.frames[STEP].prior(side, bar.at - STEP, 7200)) is not None
                and side * (previous.c - pivot.price) <= 0 < side * (bar.c - pivot.price)
            )
        if previous and bar.at - previous.at == STEP:
            self.ranges.append(max(bar.h - bar.low, abs(bar.h - previous.c), abs(bar.low - previous.c)))
        self.timings["interaction_seconds"] += perf_counter() - now

    def finish(self) -> None:
        for c in self.active.values():
            self.candidate_sink(c)
        self.active.clear()
