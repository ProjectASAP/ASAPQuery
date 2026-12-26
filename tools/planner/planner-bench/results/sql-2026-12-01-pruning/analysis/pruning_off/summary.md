# Planner bench (SQL)

1563 jobs; outcomes: {'ok': 1492, 'killed_timeout': 65, 'skipped_after_smaller_failed': 6}

## Scaling: growth exponent (log-log slope vs queries)

| series | max N ok | S0–2 ms | S3 ms | peak RSS S0–2 | peak RSS S3 | logical cands | MILP vars |
|---|---|---|---|---|---|---|---|
| scale_baseline | 1024 | 1.44 | 1.71 | 0.29 | 0.50 | 1.32 | 1.17 |
| scale_high_sharing | 512 | 1.45 | 1.84 | 0.27 | 0.51 | 1.24 | 1.15 |
| scale_low_sharing | 512 | 1.36 | 1.80 | 0.20 | 0.45 | 1.21 | 1.23 |
| scale_only_count_distinct | 1024 | 1.20 | 0.93 | 0.35 | 0.36 | 1.17 | 0.96 |
| scale_only_quantile | 512 | 1.12 | 1.58 | 0.19 | 0.57 | 1.05 | 1.06 |
| scale_only_sum | 1024 | 1.06 | 1.33 | 0.19 | 0.42 | 1.02 | 1.04 |
| scale_only_topk | 1024 | 1.25 | 1.37 | 0.51 | 0.52 | 1.22 | 1.05 |

First non-ok rank per scaling series:

- scale_baseline: N=1024 → killed_timeout
- scale_high_sharing: N=1024 → killed_timeout
- scale_low_sharing: N=512 → killed_timeout
- scale_only_quantile: N=512 → killed_timeout

## One factor at a time (median over seeds)

### accuracy (N=16)

```
cfg_accuracy  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
     uniform     16.0   160.3  2208.2       54.4      89.3   1128.0     1547.0
       mixed     16.0   163.8  2713.3       54.4      87.4   1193.0     2048.0
       exact     16.0   161.4   254.6       54.4      61.7    983.0      625.0
      ignore     16.0   428.4 35175.8       60.8     242.2   3760.0    15137.0
```

### accuracy (N=64)

```
cfg_accuracy  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
     uniform     64.0  1152.1  64202.6       68.4     203.9   6617.0     6589.0
       mixed     64.0  1155.8  58713.7       69.0     213.8   6986.0     9262.0
       exact     64.0  1116.1   9768.3       68.2     104.9   5974.0     2350.0
      ignore     64.0  2567.9 887855.2      101.3     961.8  19865.0    94508.0
```

### agg_mix (N=16)

```
                                       cfg_agg_mix  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                                               sum     16.0    11.7  6591.0       51.5      75.3    265.0     1420.0
                                             count     16.0     3.2   102.2       50.8      54.8     59.0      271.0
                                          quantile     16.0    34.8 40896.0       54.2     195.8   1165.0     5925.0
                                    count_distinct     16.0    85.4    32.1       56.1      58.5   2004.0      175.0
                                              topk     16.0  1429.9   531.6       63.1      71.8   4629.0      629.0
                                               avg     16.0     2.5    27.7       49.2      52.5     36.0      175.0
                                               min     16.0    11.9  5423.6       52.1      76.3    265.0     1414.0
                                               max     16.0    11.9  5466.6       51.3      76.3    265.0     1414.0
sum,count,quantile,count_distinct,topk,avg,min,max     16.0    29.4  1425.4       53.2      65.4    687.0     1028.0
```

### agg_mix (N=64)

```
                                       cfg_agg_mix  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                                               sum     63.0    52.2  32596.9       56.6     121.3   1049.0     6373.0
                                             count     63.0    12.2    228.1       52.0      60.2    286.0     1312.0
                                          quantile     64.0   148.0 185503.8       63.6     442.3   3543.0    20582.0
                                    count_distinct     63.0   528.0     77.2       84.9      85.6  11020.0      598.0
                                              topk     64.0  4986.6  14313.1       89.8     127.5  15182.0     3061.0
                                               avg     63.0     8.7     42.1       50.4      54.5    130.0      598.0
                                               min     63.0    51.0  16323.2       56.6     113.3   1049.0     6373.0
                                               max     63.0    53.6  16525.8       56.6     114.2   1049.0     6373.0
sum,count,quantile,count_distinct,topk,avg,min,max     64.0   553.8  20461.1       63.6     116.0   3794.0     5180.0
```

### aggs_per_query (N=16)

```
 cfg_aggs_per_query  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                  1     16.0   166.8 2286.2       54.6      89.6   1128.0     1547.0
                  2     16.0   197.1 1325.3       57.0      72.3   1847.0     1173.0
                  3     16.0   518.8 1350.1       59.4      76.9   2815.0     1529.0
                  4     16.0   266.4 3071.2       60.0      84.1   2658.0     2051.0
```

### aggs_per_query (N=64)

```
 cfg_aggs_per_query  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                  1     64.0  1149.0 64233.0       68.0     201.9   6617.0     6589.0
                  2     64.0   899.0 20451.6       73.5     122.6   7329.0     4255.0
                  3     64.0  1488.2 22945.1       81.9     139.3   9983.0     5351.0
                  4     64.0  1305.5 40318.1       83.7     158.5  10129.0     6521.0
```

### capabilities (N=16)

```
cfg_capabilities  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
           every     16.0   167.1 2216.3       54.5      89.2   1128.0     1547.0
         default     16.0   169.0 2246.4       54.5      89.6   1128.0     1547.0
```

### capabilities (N=64)

```
cfg_capabilities  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
           every     64.0  1083.0 64671.0       68.6     203.8   6617.0     6589.0
         default     64.0  1083.8 64176.3       67.9     202.9   6617.0     6589.0
```

### filters (N=16)

```
 cfg_filter_frac cfg_filter_kind  cfg_filter_values  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             0.0              eq                  1     16.0   167.3  2153.4       54.9      89.9   1128.0     1547.0
             0.5              eq                  1     16.0   319.5 11934.0       56.2      99.4   1784.0     1647.0
             1.0              in                 16     16.0   159.6  1570.8       54.8      72.6    802.0     1390.0
             0.5              eq                  4     16.0   332.5 11947.3       56.3      98.0   1784.0     1653.0
             0.5              eq                 16     16.0   332.4 12325.5       57.0      98.2   1786.0     1653.0
             0.5              in                  4     16.0   325.2  4572.7       55.3      90.7   1513.0     2429.0
             0.5              in                 16     16.0   336.1  4108.5       54.9      97.1   1466.0     2366.0
             1.0              eq                  1     16.0   192.2  4033.2       55.5      80.8   1025.0     1541.0
             1.0              eq                  4     16.0   187.0  2701.7       55.3      77.5   1036.0     1249.0
             1.0              eq                 16     16.0   184.5  2485.2       55.8      79.3   1038.0     1282.0
             1.0              in                  4     16.0   181.9  2699.3       54.7      85.9   1010.0     1626.0
```

### filters (N=64)

```
 cfg_filter_frac cfg_filter_kind  cfg_filter_values  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             0.0              eq                  1     64.0  1130.5  64483.3       68.1     202.9   6617.0     6589.0
             0.5              eq                  1     64.0  1442.7  59251.3       71.6     163.6   7719.0     7322.0
             1.0              in                 16     64.0   807.6  75685.3       66.6     158.9   4370.0     5901.0
             0.5              eq                  4     64.0  1365.9  90800.1       72.6     163.5   7756.0     7496.0
             0.5              eq                 16     64.0  1391.4  82762.9       72.3     167.2   7782.0     7601.0
             0.5              in                  4     64.0  1452.0 205705.6       74.4     265.3   8154.0     8245.0
             0.5              in                 16     64.0  1019.9 217037.8       72.2     256.9   6281.0     8343.0
             1.0              eq                  1     64.0   925.6  30657.1       66.7     130.5   4771.0     5278.0
             1.0              eq                  4     64.0   941.7  49318.5       67.4     140.1   4783.0     5390.0
             1.0              eq                 16     64.0   880.7 112156.8       67.8     161.0   4825.0     5752.0
             1.0              in                  4     64.0  1013.9 157526.5       68.6     177.7   5097.0     6070.0
```

### gb (N=16)

```
 cfg_gb_width cfg_gb_structure  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            0             same     16.0   440.8 2721.0       55.2      73.2   1474.0     1145.0
            1             same     16.0   574.2 1125.7       55.7      71.1   1463.0      978.0
            4             same     16.0   629.5 1381.7       55.8      76.6   1434.0      827.0
            4           nested     16.0   216.9 1759.4       55.6      71.6   1339.0     1189.0
            4           random     16.0   173.3 3525.5       54.9      92.8   1235.0     1923.0
            5             same     16.0   678.9 2095.6       56.0      80.5   1434.0      915.0
            5           nested     16.0   245.9  779.3       54.9      68.0   1267.0      923.0
            5           random     16.0   225.1 4466.3       55.3      82.4   1231.0     1914.0
            6             same     16.0   906.9 1261.1       56.2      75.1   1443.0      911.0
            6           nested     16.0   524.2 2006.4       56.4      77.2   1708.0     1224.0
            6           random     16.0   622.7 1469.9       57.9      80.4   2212.0     1323.0
            1           nested     16.0   563.2 1103.2       55.1      71.4   1463.0      978.0
            1           random     16.0   161.0 1760.2       54.4      71.5   1194.0     1130.0
            2             same     16.0   516.9 1388.7       55.4      78.5   1444.0      978.0
            2           nested     16.0   322.7 2059.3       55.4      73.7   1641.0     1243.0
            2           random     16.0   164.6 2205.5       54.0      89.5   1128.0     1547.0
            3             same     16.0   558.9 1541.8       55.1      81.1   1456.0      952.0
            3           nested     16.0   300.6 1506.7       55.5      69.1   1317.0     1096.0
            3           random     16.0   392.4 2046.6       56.4      84.4   1883.0     1481.0
```

### gb (N=64)

```
 cfg_gb_width cfg_gb_structure  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            0             same     64.0  3335.0  8038.3       75.8     111.7   8599.0     3238.0
            1             same     39.0  1298.6  1448.7       58.3      81.8   2145.0     1859.0
            4             same     39.0  1885.7  2939.1       59.5     105.6   2138.0     1760.0
            4           nested     64.0  1783.8 15949.9       68.8     150.6   6235.0     6742.0
            4           random     64.0  1034.9 43804.1       68.2     200.7   6008.0     8556.0
            5             same     39.0  2026.7  3408.3       59.3     103.5   2138.0     1760.0
            5           nested     64.0  1461.3 26697.9       69.1     161.4   6089.0     7588.0
            5           random     64.0  1065.9 14299.2       67.0     152.7   5663.0     5826.0
            6             same     39.0  2069.3  4114.5       59.8     104.3   2138.0     1760.0
            6           nested     64.0  1858.6 17805.8       69.9     157.3   6500.0     6987.0
            6           random     64.0  1947.9 26539.0       73.7     162.3   7645.0     6158.0
            1           nested     39.0  1293.0  1437.9       58.6      81.7   2145.0     1859.0
            1           random     64.0  1255.8 46236.9       66.1     146.8   5779.0     6274.0
            2             same     39.0  1510.6  1331.2       59.0      81.0   2145.0     1838.0
            2           nested     64.0  2214.8  5182.4       66.0     116.9   4485.0     3884.0
            2           random     64.0  1087.2 62840.8       68.1     202.8   6617.0     6589.0
            3             same     39.0  1657.7  1641.8       58.9      80.6   2138.0     1760.0
            3           nested     64.0  1819.1 19221.0       67.8     156.2   5770.0     5257.0
            3           random     64.0  1438.9 41624.6       69.5     178.1   6966.0     7298.0
```

### intervals (N=16)

```
 cfg_n_intervals cfg_interval_pool cfg_phases  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
               1           aligned       zero     16.0   161.9 2157.7       54.7      89.3   1128.0     1547.0
               1           aligned     random     16.0   376.8 1502.9       56.0      89.4   1727.0     1999.0
               4           coprime       zero     16.0   322.7 1968.1       55.8      80.7   1524.0     1690.0
               4           coprime     random     16.0   334.1 1680.8       55.6      74.6   1525.0     1602.0
               1           coprime       zero     16.0   166.7 1572.1       54.4      74.1   1128.0     1539.0
               1           coprime     random     16.0   377.7 1451.0       55.8      84.1   1474.0     2117.0
               2           aligned       zero     16.0   331.8 1994.5       55.6      82.7   1483.0     1572.0
               2           aligned     random     16.0   334.5 9185.4       55.3     140.9   1186.0     2192.0
               2           coprime       zero     16.0   315.3 1831.1       55.0      73.3   1470.0     1683.0
               2           coprime     random     16.0   344.9 2754.8       55.6      89.3   1474.0     1773.0
               4           aligned       zero     16.0   346.0 3223.9       55.1      85.6   1528.0     1711.0
               4           aligned     random     16.0   315.7 3115.2       55.1      80.6   1453.0     1555.0
```

### intervals (N=64)

```
 cfg_n_intervals cfg_interval_pool cfg_phases  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
               1           aligned       zero     64.0  1120.5  65546.7       68.6     203.2   6617.0     6589.0
               1           aligned     random     64.0  1197.6  42258.0       70.0     166.9   6801.0    10579.0
               4           coprime       zero     64.0  1213.7  68109.0       68.5     201.7   6735.0    10015.0
               4           coprime     random     64.0  1421.2  17747.4       70.7     146.4   7403.0     7857.0
               1           coprime       zero     64.0  1089.5  25637.6       69.1     147.8   6617.0     7292.0
               1           coprime     random     64.0  1326.6  21211.5       68.8     149.9   6788.0     7541.0
               2           aligned       zero     64.0  1338.3 101556.6       69.3     232.6   6859.0     9181.0
               2           aligned     random     64.0  1436.6 106146.0       71.1     199.1   7324.0    10685.0
               2           coprime       zero     64.0  1383.3  72206.9       69.9     195.5   6738.0     9108.0
               2           coprime     random     64.0  1301.1  18560.8       68.4     143.4   6788.0     7704.0
               4           aligned       zero     64.0  1202.0 107337.0       69.2     205.0   6966.0    10319.0
               4           aligned     random     64.0  1232.0 143157.6       69.6     212.5   6741.0    10625.0
```

### tables (N=16)

```
 cfg_n_tables  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            1     16.0   181.8 2239.8       54.9      90.4   1128.0     1547.0
            2     16.0   159.8 2537.1       54.4      78.5   1079.0     1409.0
            4     16.0   167.6 1496.2       53.9      71.8    979.0     1384.0
```

### tables (N=64)

```
 cfg_n_tables  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            1     64.0  1081.4  63863.7       68.7     203.8   6617.0     6589.0
            2     64.0  1063.0 156607.3       68.1     213.4   6441.0     7290.0
            4     64.0  1062.1 107889.4       67.7     171.5   6465.0     6362.0
```

### windows (N=16)

```
 cfg_n_windows cfg_window_pool  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             1          nested     16.0   351.2 1228.8       56.2      76.2   1865.0     1788.0
             1         coprime     16.0   342.4 3020.8       56.0      84.6   1898.0     2000.0
             2          nested     16.0   335.3 2668.5       55.0      83.5   1546.0     1398.0
             2         coprime     16.0   337.4 2620.5       55.2      88.3   1593.0     1476.0
             4          nested     16.0   318.0 8228.8       55.6      85.2   1695.0     1315.0
             4         coprime     16.0   327.1 1506.6       56.2      75.7   1708.0     1103.0
             7          nested     16.0   302.7 3739.5       55.6      91.1   1437.0     1555.0
             7         coprime     16.0   295.4 2145.6       55.4      81.6   1419.0     1390.0
```

### windows (N=64)

```
 cfg_n_windows cfg_window_pool  queries  s02_ms    s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             1          nested     64.0  1806.5  10411.7       73.2     170.4   8306.0     9063.0
             1         coprime     64.0  1684.2  31413.1       74.7     186.6   8501.0     8668.0
             2          nested     64.0  1249.8 188325.6       67.8     222.5   6272.0     8677.0
             2         coprime     64.0  1260.7 172913.4       68.2     272.7   6356.0     9275.0
             4          nested     64.0  1517.3 368347.0       71.4     319.7   7476.0     8560.0
             4         coprime     64.0  1451.9  41705.4       71.1     159.8   7596.0     7731.0
             7          nested     64.0   942.2 114948.6       68.3     186.1   5655.0     7902.0
             7         coprime     64.0   904.9  26064.7       67.8     160.5   5670.0     7205.0
```

## log-log regression (all ok jobs)

- **stage0_2_ms** correlation of logs: logical_candidates 0.94, memo_groups 0.69, queries 0.68, milp_variables 0.63, physical_candidates 0.62, distinct_group_bys 0.36, filtered_queries 0.27, distinct_windows 0.08, distinct_schedules 0.07
- **stage3_ms** correlation of logs: milp_variables 0.91, physical_candidates 0.89, memo_groups 0.81, queries 0.71, logical_candidates 0.68, distinct_group_bys 0.39, filtered_queries 0.35, distinct_windows 0.18, distinct_schedules 0.14
- **peak_rss_stage0_2_bytes** correlation of logs: logical_candidates 0.74, memo_groups 0.72, queries 0.70, physical_candidates 0.60, milp_variables 0.60, filtered_queries 0.55, distinct_group_bys 0.34, distinct_windows 0.06, distinct_schedules 0.04
- **peak_rss_stage3_bytes** correlation of logs: milp_variables 0.89, physical_candidates 0.88, memo_groups 0.80, logical_candidates 0.74, queries 0.73, filtered_queries 0.44, distinct_group_bys 0.39, distinct_schedules 0.10, distinct_windows 0.09

Stage 3 share of planning time: median 97%, p90 100%
