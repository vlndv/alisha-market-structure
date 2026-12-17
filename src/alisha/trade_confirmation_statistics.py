"""Registered landmark comparisons against independent offline controls."""
from __future__ import annotations

from array import array
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from math import fsum
from random import Random
from statistics import median, stdev

from alisha.candles import DAY, STEP, identity
from alisha.trade_confirmation import RULES, WEEK, session

MAX_WINDOW = 9 * 3600
PARTITIONS = tuple(zip(("DEVELOPMENT", "VALIDATION", "HOLDOUT"),
                       (1230768000, 1546300800, 1672531200), (1546300800, 1672531200, 1798761600), strict=True))
CONTRASTS = (
    ("COMPLETE_INCOMPLETE", "complete", "incomplete", False),
    ("COMPLETE_SESSION_PLACEBO", "complete", "placebo", False),
    ("COMPLETE_VOLATILITY", "complete", "placebo", True),
    ("COMPLETE_RANDOM", "complete", "random", False),
    ("COMPLETE_FALSE_RECLAIM", "complete", "false_reclaim", False),
    ("COMPLETE_AWAY_STRUCTURE", "complete", "away", False),
    ("ALIGNED_COUNTERTREND", "aligned", "countertrend", False),
    ("DEFENDED_FAILED_DEFENCE", "complete", "failed_defence", False),
)


class PriceHistory:
    def __init__(self):
        self.times = array("q")
        self.highs = array("d")
        self.lows = array("d")
        self.closes = array("d")

    def add(self, bar):
        self.times.append(bar.at)
        self.highs.append(bar.h)
        self.lows.append(bar.low)
        self.closes.append(bar.c)

    def window(self, start, end) -> int | None:
        i = bisect_left(self.times, start)
        n = (end - start) // STEP
        if i + n < len(self.times) and self.times[i] == start and self.times[i + n] == end:
            return i
        return None

    def outcome(self, at, side, stop, hours) -> dict | None:
        end = at + hours * 3600
        i = self.window(at, end)
        if i is None:
            return None
        j = i + hours * 12
        base, close = self.closes[i], self.closes[j]
        hi, lo = max(self.highs[i + 1:j + 1]), min(self.lows[i + 1:j + 1])
        fav, adv = (hi, lo) if side == 1 else (lo, hi)
        pnl = side * (close / base - 1) * 10000
        risk = side * (base - stop) if stop is not None else 0
        first = next((self.times[k] - at for k in range(i + 1, j + 1)
                      if side * (self.closes[k] - stop) < 0), None) if stop is not None else None
        return {"return_bps": pnl, "mfe_bps": max(0.0, side * (fav / base - 1) * 10000),
                "mae_bps": min(0.0, side * (adv / base - 1) * 10000),
                "invalidation_seconds": first, "mature_at": end,
                "risk_units": pnl * base / (risk * 10000) if risk > 0 else None}


@dataclass(frozen=True, slots=True)
class Anchor:
    uid: str
    at: int
    side: int
    vol: int
    stop: float | None = None
    level: str = ""
    body: float = 0
    alignment: str = "NEUTRAL"


class MatchingIndex:
    def __init__(self, controls, same_volatility):
        self.controls = defaultdict(list)
        for row in sorted(controls, key=lambda row: (row.at, row.uid)):
            self.controls[self.key(row, same_volatility)].append(row)
        self.times = {key: [row.at for row in rows] for key, rows in self.controls.items()}
        self.same_volatility = same_volatility

    @staticmethod
    def key(row, same_volatility):
        return row.side, session(row.at), row.vol if same_volatility else None

    def near(self, row, random):
        key = self.key(row, self.same_volatility)
        times = self.times.get(key, ())
        lo = bisect_left(times, row.at - 90 * DAY)
        hi = bisect_right(times, row.at + 90 * DAY)
        if random:
            yield from sorted(self.controls[key][lo:hi], key=lambda peer: identity(str(1729), row.uid, peer.uid))
            return
        right = bisect_left(times, row.at, lo, hi)
        left = right - 1
        while left >= lo or right < hi:
            if right == hi or (left >= lo and row.at - times[left] <= times[right] - row.at):
                time = times[left]
                start = bisect_left(times, time, lo, left + 1)
                yield from self.controls[key][start:left + 1]
                left = start - 1
            else:
                yield self.controls[key][right]
                right += 1


def match(treatment, controls, same_volatility=False, random=False):
    index = MatchingIndex(controls, same_volatility)
    occupied = []
    days: set[int] = set()

    def free(at):
        i = bisect_left(occupied, at)
        return (at // DAY not in days and (i == 0 or at - occupied[i - 1] >= MAX_WINDOW)
                and (i == len(occupied) or occupied[i] - at >= MAX_WINDOW))

    pairs = []
    for row in sorted(treatment, key=lambda item: (item.at, item.uid)):
        if not free(row.at):
            continue
        for peer in index.near(row, random):
            if (peer.uid != row.uid and abs(peer.at - row.at) >= MAX_WINDOW and
                    peer.at // DAY != row.at // DAY and free(peer.at)):
                for at in (row.at, peer.at):
                    occupied.insert(bisect_left(occupied, at), at)
                    days.add(at // DAY)
                pairs.append((row, peer))
                break
    return pairs


def describe(values):
    return {"n": len(values), "mean": fsum(values) / len(values) if values else None,
            "median": median(values) if values else None,
            "positive_fraction": sum(x > 0 for x in values) / len(values) if values else None}


def paired_summary(pairs, differences):
    grouped = defaultdict(list)
    for (row, _), delta in zip(pairs, differences, strict=True):
        grouped[(row.at + 3 * DAY) // WEEK].append(delta)
    blocks = [(fsum(group), len(group)) for group in grouped.values()]
    result = describe(differences) | {"week_blocks": len(blocks), "ci95": None,
                                      "p_centered": None, "effect_size": None}
    if len(differences) > 1:
        scale = stdev(differences)
        result["effect_size"] = result["mean"] / scale if scale else None
    if len(differences) < 30 or len(blocks) < 12:
        return result
    rng = Random(1729)  # nosec B311
    samples = []
    for _ in range(2000):
        drawn = rng.choices(blocks, k=len(blocks))
        samples.append(fsum(total for total, _ in drawn) / sum(n for _, n in drawn))
    samples.sort()
    effect = abs(result["mean"])
    result["ci95"] = [samples[49], samples[1949]]
    result["p_centered"] = (1 + sum(abs(value - result["mean"]) >= effect for value in samples)) / 2001
    return result


def holm(values):
    corrected = [None] * len(values)
    ceiling = 0.0
    for rank, (i, p) in enumerate(sorted(enumerate(values), key=lambda item: (
        item[1] is None, item[1] if item[1] is not None else 1
    ))):
        if p is not None:
            ceiling = max(ceiling, min(1.0, (len(values) - rank) * p))
            corrected[i] = ceiling
    return corrected


def summarise(outcomes):
    returns = [row["return_bps"] for row in outcomes]
    return describe(returns) | {
        "mfe": describe([row["mfe_bps"] for row in outcomes]),
        "mae": describe([row["mae_bps"] for row in outcomes]),
        "invalidation": describe([row["invalidation_seconds"] for row in outcomes
                                  if row["invalidation_seconds"] is not None]),
        "invalidation_censored_or_unavailable": sum(row["invalidation_seconds"] is None for row in outcomes),
        "risk_units": describe([row["risk_units"] for row in outcomes if row["risk_units"] is not None]),
        "hypothetical_cost_bps": {str(cost): describe([value - cost for value in returns])
                                  for cost in (0, 2, 5, 10)},
    }


def evaluate(history, cohorts, save):
    results = {}
    descriptive = {}
    for partition, start, end in PARTITIONS:
        eligible = {
            key: [row for row in rows if start + DAY <= row.at and row.at + MAX_WINDOW < end - DAY
                  and history.window(row.at, row.at + MAX_WINDOW) is not None]
            for key, rows in cohorts.items()
        }
        descriptive[partition] = {"eligible": {key: len(rows) for key, rows in eligible.items()},
                                  "cohorts": {}, "sensitivity": {}}
        for key in ("confirm_time", "complete", "incomplete"):
            rows = []
            occupied_until, last_day = 0, -1
            for row in sorted(eligible.get(key, ()), key=lambda item: (item.at, item.uid)):
                if row.at >= occupied_until and row.at // DAY != last_day:
                    rows.append(row)
                    occupied_until, last_day = row.at + MAX_WINDOW, row.at // DAY
            descriptive[partition]["cohorts"][key] = {}
            for hours in RULES.horizons_hours:
                outcome = [history.outcome(row.at, row.side, row.stop, hours) for row in rows]
                descriptive[partition]["cohorts"][key][str(hours)] = summarise(outcome)
                if key != "confirm_time":
                    continue
                strata = defaultdict(list)
                for row, out in zip(rows, outcome, strict=True):
                    for name, value in (("year", datetime.fromtimestamp(row.at, UTC).year),
                                        ("volatility", row.vol), ("session", session(row.at)),
                                        ("level", row.level), ("alignment", row.alignment),
                                        ("displacement_body_atr", "GE_1_5" if row.body >= 1.5 else "LT_1_5")):
                        strata[f"{name}:{value}"].append(out["return_bps"])
                descriptive[partition]["sensitivity"][str(hours)] = {k: describe(v) for k, v in strata.items()}
        for label, treated, control, same_vol in CONTRASTS:
            cohorts_here = eligible.get(treated, ()), eligible.get(control, ())
            pairs = match(*cohorts_here, same_volatility=same_vol, random=control == "random")
            series = {}
            for hours in RULES.horizons_hours:
                t_values, c_values = [], []
                for a, b in pairs:
                    t = history.outcome(a.at, a.side, a.stop, hours)
                    c = history.outcome(b.at, b.side, b.stop, hours)
                    t_values.append(t)
                    c_values.append(c)
                    save(partition, label, hours, a, b, t, c)
                delta = [a["return_bps"] - b["return_bps"] for a, b in zip(t_values, c_values, strict=True)]
                series[str(hours)] = {"treatment": summarise(t_values), "control": summarise(c_values),
                                      "paired": paired_summary(pairs, delta),
                                      "eligible": [len(x) for x in cohorts_here]}
            results.setdefault(label, {})[partition] = series
    held = [results[label]["HOLDOUT"][str(h)] for label, *_ in CONTRASTS for h in RULES.horizons_hours]
    for item, p in zip(held, holm([item["paired"]["p_centered"] for item in held]), strict=True):
        item["holm_p"] = p
    qualified = []
    for label in ("COMPLETE_INCOMPLETE", "COMPLETE_SESSION_PLACEBO", "COMPLETE_VOLATILITY"):
        for hours in map(str, RULES.horizons_hours):
            valid, holdout = (results[label][part][hours] for part in ("VALIDATION", "HOLDOUT"))
            if (holdout["holm_p"] is not None and holdout["holm_p"] < 0.05
                    and holdout["treatment"]["mean"] > 5 and holdout["paired"]["mean"] > 0
                    and (valid["treatment"]["mean"] or 0) > 0 and (valid["paired"]["mean"] or 0) > 0):
                qualified.append([label, hours])
    for partitions in results.values():
        for hours in map(str, RULES.horizons_hours):
            val, hold = (partitions[part][hours]["paired"]["mean"] for part in ("VALIDATION", "HOLDOUT"))
            partitions["HOLDOUT"][hours]["change_from_validation_bps"] = (
                hold - val if hold is not None and val is not None else None
            )
    return {"contrasts": results, "descriptive": descriptive, "qualified": qualified,
            "edge_status": "REGISTERED_CRITERIA_MET" if qualified else "NO_PREDICTIVE_EDGE_ESTABLISHED",
            "cohort_sizes": dict(Counter({key: len(rows) for key, rows in cohorts.items()}))}
