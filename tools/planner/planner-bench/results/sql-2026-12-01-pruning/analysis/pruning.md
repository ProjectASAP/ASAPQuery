# Search-space pruning: on vs. off

1563 jobs run both ways.

| outcome | pruning on | pruning off |
|---|---|---|
| killed_timeout | 0 | 65 |
| ok | 1563 | 1492 |
| skipped_after_smaller_failed | 0 | 6 |

Planned both ways: 1492. Planned only with pruning on: 71; only off: 0.

## Same plan? (jobs planned both ways)

- Cost equal within 1e-9 relative: 1485 / 1492; within 1e-6: 1491; max relative difference 1.93e-05
- Identical plan: 0 / 1492
- Identical plan apart from lifetimes: 1256 / 1492

## Savings (off ÷ on, jobs planned both ways)

- Stage 3 time: median 11.53×, p10 3.19×, p90 55.37×, max 703.0×
- Stages 0–2 time: median 0.98×, p10 0.91×, p90 1.06×, max 1.7×
- MILP variables: median 1.67×, p10 1.46×, p90 2.30×, max 86.7×
- Physical candidates: median 1.71×, p10 1.51×, p90 2.35×, max 148.4×
- Logical candidates: median 1.00×, p10 1.00×, p90 1.00×, max 1.0×
- Peak RSS: median 1.31×, p10 1.04×, p90 2.33×, max 16.5×
- Total Stage 3 time: on 1.1 h, off 39.1 h

## Jobs whose plan cost differs

```
                id     cost_on    cost_off  cost_rel_diff
random_101_r115_s3 6304.432486 6304.554171       0.000019
```
