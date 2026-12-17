# ALISHA Python API 1.0

Import `Bar`, `Evaluator`, `ConfirmationResult`, `evaluate_history` and `research_qualification` directly from `alisha`. A `Bar` represents XAUUSD BID OHLC on the completed M5 grid. `at` is UTC epoch seconds at candle close, `known` is a timezone-aware ISO 8601 availability timestamp, and `id` is a lowercase 64-digit SHA-256 observation identity. Prices must be finite and positive with consistent highs and lows. The caller supplies instrument, price-basis and source provenance through its data selection.

- `evaluate_history(bars, valid_at=…, known_at=…, strategy=…)` evaluates the ordered historical prefix visible at both cutoffs. It returns active and terminal candidate evidence for that prefix.
- `Evaluator(strategy=…).update(bar, known_at=…)` applies a single ordered completed candle and returns active candidates plus candidates that closed in the update. An unavailable candle, backdated knowledge time or duplicate close raises `ValueError`. Re-evaluate history after earlier data changes or a delayed insertion.
- `Evaluator.state(valid_at=…, known_at=…)` reads the applied prefix. The cutoffs must cover the latest update. For earlier cutoffs, use `evaluate_history`.
- `ConfirmationResult.evidence_packet()` returns `ALISHA_STRUCTURAL_EVIDENCE_V1`. Candidate entries include the structural state and completed sequence, missing stages, invalidation conditions and triggers, supporting observation identities and transitions. Freshness is measured at the requested market cutoff on the M5 grid. An empty candidate list means no sequence was observed in the returned state.
- `research_qualification()` returns the frozen V1, V2 and prospective findings. This metadata describes prior studies and carries no predictive qualification of a new candle sequence.

Select `ALISHA_V1` or one of `ALISHA_V2_A`, `ALISHA_V2_B`, `ALISHA_V2_C_FVG`, `ALISHA_V2_C_PIVOT` and `ALISHA_V2_D`. A packet’s `execution_authorized` field is always false.

For existing external research archives, use `ConfirmationCatalog`, `AlishaResearch` or `ReplayResearch` from their named modules, then `EvidenceArchive` and `ConfirmationAssistant` for validated deterministic explanation. The legacy builder entry points are `python -m alisha.trade_confirmation_build`, `python -m alisha.alisha_v2_build`, `python -m alisha.confirmation_replay` and `python -m alisha.confirmation_outcomes`.
