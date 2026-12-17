# Liquidity and interaction definitions

| Location | Coverage requirement | Eligible until |
| --- | --- | --- |
| PDH and PDL | At least 240 completed M5 closes on the preceding UTC weekday | Next weekday close |
| PWH and PWL | At least four qualifying weekdays in the previous ISO week | Following Monday |
| Asian high and low | All 72 M5 candles in 00:00–06:00 UTC on the same weekday | UTC midnight |

The level has a deterministic identity, market formation interval, finalization time, expiry, extreme observation and ordered source-ID digest. Only candles opening at or after finalization can qualify.

Touch is equality, penetration is an observed level crossing and a sweep candidate also needs prior proximity and displacement through the level of at least max($0.05, 0.10 prior M5 ATR). A reclaim returns inside by 0.05 frozen ATR within the reclaim window. Two consecutive outside closes mark acceptance before reclaim. The use of BID prices supports observable price statements. Actual order placement and institutional intent remain unobserved.
