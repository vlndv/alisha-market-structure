# False-reclaim control correction

The V1 specification required an unreclaimed accepted breakout or expiry. Its builder enrolled otherwise eligible incomplete sequences whenever they lacked a reclaim. An isolated in-memory run called the actual frozen V1 cohort builder with synthetic pre-broken, accepted-breakout, and expiry sequences. V1 admitted all three. V2 admitted the breakout and expiry only. [Isolated reproduction receipt](../../build/qualified/false-reclaim-fixture.json)

The frozen V1 validation false-reclaim control `b712028dada5b563052c62c7c9df24791e21d12ceb995ddf525ba56b63133619` terminated as pre-sweep structure already broken. V2-A retained two validation pairs and replaced that control with accepted breakout `6169a86981eba8de5cd1c6c822ca5fd61be8dcd09d3bbd6cec32c174e5320cca`. The two previously inspected evaluation controls and the development control retained their original IDs.

| Validation landmark contrast | Pairs | 1h difference, bps | 3h | 9h |
|---|---:|---:|---:|---:|
| Frozen V1 false reclaim | 2 | +17.57 | +74.82 | +59.67 |
| V2-A corrected false reclaim | 2 | +12.31 | -32.60 | -34.89 |

The reversal at three and nine hours shows sensitivity to a single replacement in a very small sample. The original primary complete-versus-incomplete results and V1 qualification remain archived. V2's corrected contrast is exploratory, with no independent pairs or qualifying intervals. [Frozen results](../trade_confirmation_v1/historical_results.json) · [Corrected matching receipt](../../build/qualified/acceptance.json)
