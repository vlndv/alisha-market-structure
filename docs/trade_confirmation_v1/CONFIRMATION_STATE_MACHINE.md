# Confirmation state machine

The ordered stages are LEVEL_ELIGIBLE, SWEEP_OBSERVED, RECLAIM_CONFIRMED, DISPLACEMENT_CONFIRMED, MSS_CONFIRMED, RETRACEMENT_OBSERVED, DEFENCE_CONFIRMED and SETUP_CONFIRMED. The sweep and reclaim may share a completed candle. Defence and final confirmation may share a completed candle. M5 and M15 breaks retain their own evidence and times.

A developing sequence has decision WAIT. It can terminate with SETUP_CONFIRMED, INVALIDATED, EXPIRED or INSUFFICIENT_DATA. NO_SETUP is available to the catalog when its cutoff has observed coverage and no eligible candidate. Each transition preserves previous stage, new state, implementing rule, candle IDs, version, time and invalidation policy. A terminal sequence cannot advance. Historical queries replay only transitions observable at their market cutoff.
