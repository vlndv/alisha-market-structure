"""Preregistered funnel and exploratory landmark comparisons."""
from __future__ import annotations

from array import array
from collections import Counter, defaultdict
from datetime import UTC, datetime
from itertools import pairwise
from math import ceil, sqrt
from statistics import NormalDist, median, stdev

from alisha.alisha_v2 import PREDICTIVE, RESEARCH
from alisha.candles import DAY
from alisha.trade_confirmation import STAGES, session
from alisha.trade_confirmation_statistics import (
    MAX_WINDOW,
    PARTITIONS,
    PriceHistory,
    describe,
    holm,
    match,
    paired_summary,
    summarise,
)

PARTITIONS_V2 = (*PARTITIONS[:2], ("PREVIOUSLY_INSPECTED_EVALUATION", *PARTITIONS[-1][1:]))
CONTRASTS = (
    ("COMPLETE_INCOMPLETE", "incomplete", False),
    ("COMPLETE_SESSION_PLACEBO", "placebo", False),
    ("COMPLETE_VOLATILITY", "placebo", True),
    ("COMPLETE_FALSE_RECLAIM", "false_reclaim", False),
)
HORIZONS = (1, 3, 9)
HYPOTHESES = 60


class Funnel:
    def __init__(self):
        self.counts = defaultdict(Counter)
        self.delays = defaultdict(list)
        self.reasons = Counter()

    def add(self, candidate):
        steps = {step.state: step for step in candidate.transitions}
        last = candidate.transitions[-1]
        self.reasons[last.rule] += 1
        side, ctx = candidate.direction, candidate.context
        groups = ("ALL", f"LEVEL:{candidate.level.kind}", f"SESSION:{ctx['session']}",
                  f"VOLATILITY:{ctx['volatility']}", f"DIRECTION:{side}",
                  f"H1:{'ALIGNED' if ctx['H1'] == side else 'COUNTERTREND' if ctx['H1'] else 'UNRESOLVED'}")
        for start, end in pairwise(STAGES[1:]):
            if start not in steps:
                break
            success = steps.get(end)
            for group in groups:
                key = f"{start} -> {end}/{group}"
                self.counts[key]["START"] += 1
                self.counts[key]["SUCCESS" if success else candidate.decision] += 1
                if success:
                    self.delays[key].append(success.at - steps[start].at)

    def result(self):
        result = {}
        for key, count in sorted(self.counts.items()):
            delays = sorted(self.delays[key])
            observed = count["START"] - count["INSUFFICIENT_DATA"] - count["WAIT"]
            result[key] = dict(count) | {
                "frequency": count["SUCCESS"] / count["START"],
                "observed_frequency": count["SUCCESS"] / observed if observed else None,
                "delay_seconds": {"p10": delays[ceil(0.1 * len(delays)) - 1],
                                  "median": median(delays), "p90": delays[ceil(0.9 * len(delays)) - 1]}
                if delays else None,
            }
        return {"transitions": result, "terminal_rules": dict(self.reasons)}


class StudyPrices(PriceHistory):
    def __init__(self):
        super().__init__()
        self.opens = array("d")

    def add(self, bar):
        super().add(bar)
        self.opens.append(bar.o)

    def execution_mark(self, at, side, hours):
        i = self.window(at, at + hours * 3600)
        if i is None:
            return None
        return side * (self.closes[i + hours * 12] / self.opens[i + 1] - 1) * 10000


def eligible(prices, anchor, start, end):
    return (start + DAY <= anchor.at and anchor.at + MAX_WINDOW < end - DAY
            and prices.window(anchor.at, anchor.at + MAX_WINDOW) is not None)


def clustered(anchors):
    next_at, last_day = 0, -1
    for anchor in sorted(anchors, key=lambda row: (row.at, row.uid)):
        if anchor.at >= next_at and anchor.at // DAY != last_day:
            yield anchor
            next_at, last_day = anchor.at + MAX_WINDOW, anchor.at // DAY


def power_bound(differences, weeks):
    if len(differences) < 2 or weeks < 1:
        return None
    sd = stdev(differences)
    n_eff = min(len(differences), weeks)
    quantile = NormalDist().inv_cdf
    return {"paired_sd_bps": sd, "effective_count_proxy": n_eff,
            "mde_80_bps": (quantile(1 - 0.05 / (2 * HYPOTHESES)) + quantile(0.8)) * sd / sqrt(n_eff),
            "unadjusted_95_half_width_bps": quantile(0.975) * sd / sqrt(n_eff)}


def _descriptive(prices, anchors, overlay):
    output = {}
    for hours in HORIZONS:
        moves = [prices.outcome(row.at, row.side, row.stop, hours) for row in anchors]
        execution = [prices.execution_mark(row.at, row.side, hours) for row in anchors]
        strata = defaultdict(list)
        for row, move in zip(anchors, moves, strict=True):
            year = datetime.fromtimestamp(row.at, UTC).year
            for name in (f"YEAR:{year}", f"VOLATILITY:{row.vol}", f"SESSION:{session(row.at)}",
                         f"LEVEL:{row.level}", f"ALIGNMENT:{row.alignment}",
                         f"H4_OVERLAY:{overlay[row.uid]}"):
                strata[name].append(move["return_bps"])
        output[str(hours)] = {"confirmation_close": summarise(moves),
                              "execution_next_open": {str(cost): describe([mark - cost for mark in execution])
                                                      for cost in (0, 2, 5, 10)},
                              "sensitivity": {name: describe(values) for name, values in sorted(strata.items())}}
    return output


def evaluate(prices, variants, overlay, save):
    results, family = {}, []
    for variant, cohorts in variants.items():
        study = {}
        for part, start, end in PARTITIONS_V2:
            pools = {name: [row for row in anchors if eligible(prices, row, start, end)]
                     for name, anchors in cohorts.items()}
            complete = pools.get("complete", [])
            actual = list(clustered(pools.get("confirmation", [])))
            summary = {"eligible": {k: len(v) for k, v in pools.items()},
                       "clustered_confirmation": len(actual),
                       "descriptive": _descriptive(prices, actual, overlay), "contrasts": {}}
            for name, control, same_volatility in CONTRASTS:
                pairs = match(complete, pools.get(control, []), same_volatility=same_volatility)
                series = {}
                for hours in HORIZONS:
                    treated = [prices.outcome(a.at, a.side, a.stop, hours) for a, _ in pairs]
                    controls = [prices.outcome(b.at, b.side, b.stop, hours) for _, b in pairs]
                    deltas = [a["return_bps"] - b["return_bps"] for a, b in zip(treated, controls, strict=True)]
                    stat = paired_summary(pairs, deltas)
                    stat["holm_p"] = None
                    stat["inference_floor_met"] = len(pairs) >= 30 and stat["week_blocks"] >= 12
                    stat["planning_precision"] = power_bound(deltas, stat["week_blocks"])
                    series[str(hours)] = {"paired": stat, "treatment": summarise(treated),
                                          "control": summarise(controls)}
                    for (a, b), t, c in zip(pairs, treated, controls, strict=True):
                        save(variant, part, name, hours, a, b, t, c)
                    if part == PARTITIONS_V2[-1][0]:
                        family.append(stat)
                summary["contrasts"][name] = series
            study[part] = summary
        results[variant] = study
    if len(family) != HYPOTHESES:
        raise ValueError("Evaluation must use the frozen hypothesis family")
    for item, adjusted in zip(family, holm([row["p_centered"] for row in family]), strict=True):
        item["holm_p"] = adjusted
    return {"classification": RESEARCH, "predictive_status": PREDICTIVE, "independent_pairs": 0,
            "holm_family_size": len(family), "variants": results}
