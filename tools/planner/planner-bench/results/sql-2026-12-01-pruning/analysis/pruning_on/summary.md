# Planner bench (SQL)

1563 jobs; outcomes: {'ok': 1563}

## Scaling: growth exponent (log-log slope vs queries)

| series | max N ok | S0–2 ms | S3 ms | peak RSS S0–2 | peak RSS S3 | logical cands | MILP vars |
|---|---|---|---|---|---|---|---|
| scale_baseline | 1024 | 1.44 | 1.34 | 0.32 | 0.38 | 1.32 | 1.14 |
| scale_high_sharing | 1024 | 1.43 | 1.33 | 0.34 | 0.40 | 1.24 | 1.10 |
| scale_low_sharing | 1024 | 1.32 | 1.53 | 0.30 | 0.44 | 1.19 | 1.20 |
| scale_only_count_distinct | 1024 | 1.22 | 0.97 | 0.36 | 0.35 | 1.17 | 0.97 |
| scale_only_quantile | 1024 | 1.17 | 1.29 | 0.25 | 0.44 | 1.04 | 1.02 |
| scale_only_sum | 1024 | 1.05 | 1.15 | 0.18 | 0.33 | 1.02 | 1.04 |
| scale_only_topk | 1024 | 1.25 | 1.30 | 0.51 | 0.51 | 1.22 | 1.06 |

## One factor at a time (median over seeds)

### accuracy (N=16)

```
cfg_accuracy  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
     uniform     16.0   173.6  145.3       54.3      61.4   1128.0      920.0
       mixed     16.0   164.4  233.4       54.5      62.7   1193.0     1108.0
       exact     16.0   153.4   55.4       53.8      58.2    983.0      431.0
      ignore     16.0   430.8  458.6       58.1      69.8   3760.0     2060.0
```

### accuracy (N=64)

```
cfg_accuracy  queries  s02_ms   s3_ms  rss02_mib  rss3_mib  logical  milp_vars
     uniform     64.0  1095.8  2795.3       69.3      99.4   6617.0     3369.0
       mixed     64.0  1128.6  7109.5       69.3     116.5   6986.0     5189.0
       exact     64.0  1063.1  1912.3       68.6      86.8   5974.0     1646.0
      ignore     64.0  2824.8 12388.1       93.1     151.8  21212.0     9418.0
```

### agg_mix (N=16)

```
                                       cfg_agg_mix  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                                               sum     16.0    12.3  501.9       51.3      59.1    265.0      945.0
                                             count     16.0     3.1   93.3       50.8      55.3     59.0      211.0
                                          quantile     16.0    41.1  813.5       53.9      71.1   1165.0     2538.0
                                    count_distinct     16.0    86.9   29.6       56.4      58.8   2004.0      127.0
                                              topk     16.0  1404.1  151.9       62.0      66.6   4629.0      439.0
                                               avg     16.0     2.3   25.5       49.1      52.5     36.0      127.0
                                               min     16.0    11.6  619.7       51.3      58.5    265.0      939.0
                                               max     16.0    11.5  620.1       50.9      58.0    265.0      939.0
sum,count,quantile,count_distinct,topk,avg,min,max     16.0    31.3  102.1       53.0      59.6    687.0      630.0
```

### agg_mix (N=64)

```
                                       cfg_agg_mix  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                                               sum     63.0    50.3 2575.6       56.0      77.9   1049.0     4555.0
                                             count     63.0    13.4  215.5       51.4      59.1    286.0     1060.0
                                          quantile     64.0   164.2 5472.3       62.7     143.3   3543.0     8853.0
                                    count_distinct     63.0   528.5   67.3       86.1      85.3  11020.0      409.0
                                              topk     64.0  5034.1 1488.4       91.9     118.3  15182.0     2212.0
                                               avg     63.0     8.7   34.6       50.8      54.3    130.0      409.0
                                               min     63.0    52.0 2297.2       55.5      80.5   1049.0     4555.0
                                               max     63.0    48.5 2276.4       56.4      81.7   1049.0     4555.0
sum,count,quantile,count_distinct,topk,avg,min,max     64.0   614.5 2523.0       63.1      85.2   3794.0     3134.0
```

### aggs_per_query (N=16)

```
 cfg_aggs_per_query  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                  1     16.0   164.3  141.5       54.4      61.0   1128.0      920.0
                  2     16.0   195.6  189.7       57.3      63.6   1847.0      715.0
                  3     16.0   500.9  164.3       58.8      65.1   2815.0      953.0
                  4     16.0   252.6  191.1       60.3      67.4   2658.0     1266.0
```

### aggs_per_query (N=64)

```
 cfg_aggs_per_query  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
                  1     64.0  1225.3 2690.7       69.1      99.0   6617.0     3369.0
                  2     64.0   986.1  669.2       73.5      90.5   7329.0     2641.0
                  3     64.0  1542.4  808.6       83.5     102.0   9983.0     3322.0
                  4     64.0  1255.9 1227.8       85.2     113.1  10129.0     4068.0
```

### capabilities (N=16)

```
cfg_capabilities  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
           every     16.0   165.3  140.3       54.6      60.8   1128.0      920.0
         default     16.0   166.9  141.2       54.2      61.3   1128.0      920.0
```

### capabilities (N=64)

```
cfg_capabilities  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
           every     64.0  1123.2 2651.8       68.8      98.8   6617.0     3369.0
         default     64.0  1094.8 2627.3       68.7      98.5   6617.0     3369.0
```

### filters (N=16)

```
 cfg_filter_frac cfg_filter_kind  cfg_filter_values  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             0.0              eq                  1     16.0   166.7  138.1       54.5      60.7   1128.0      920.0
             0.5              eq                  1     16.0   340.3  389.8       57.1      65.3   1784.0      747.0
             1.0              in                 16     16.0   161.4  137.2       54.8      60.4    802.0      764.0
             0.5              eq                  4     16.0   340.2  386.3       56.3      65.0   1784.0      750.0
             0.5              eq                 16     16.0   333.9  450.4       56.4      66.3   1786.0      750.0
             0.5              in                  4     16.0   343.2  387.9       55.1      63.8   1513.0     1201.0
             0.5              in                 16     16.0   349.9  264.6       55.4      62.7   1466.0     1167.0
             1.0              eq                  1     16.0   192.2  209.1       54.2      63.8   1025.0      794.0
             1.0              eq                  4     16.0   184.4  191.1       55.2      61.3   1036.0      699.0
             1.0              eq                 16     16.0   186.6  204.6       55.3      61.5   1038.0      722.0
             1.0              in                  4     16.0   199.4  219.9       54.5      61.6   1010.0      852.0
```

### filters (N=64)

```
 cfg_filter_frac cfg_filter_kind  cfg_filter_values  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             0.0              eq                  1     64.0  1118.2 2618.8       68.9      98.9   6617.0     3369.0
             0.5              eq                  1     64.0  1519.9 1658.4       71.9      91.7   7719.0     3776.0
             1.0              in                 16     64.0   873.1  937.7       65.8      84.1   4370.0     3240.0
             0.5              eq                  4     64.0  1417.9 1040.2       72.4      90.8   7756.0     3790.0
             0.5              eq                 16     64.0  1403.8 1695.1       72.4      90.4   7782.0     3860.0
             0.5              in                  4     64.0  1534.5 3511.3       75.3      99.9   8154.0     4104.0
             0.5              in                 16     64.0  1036.7 2331.9       71.2      97.7   6281.0     4293.0
             1.0              eq                  1     64.0   914.4  844.5       66.0      82.9   4771.0     2698.0
             1.0              eq                  4     64.0   892.0 1346.6       66.2      84.4   4783.0     2962.0
             1.0              eq                 16     64.0   906.2 1109.1       67.3      85.3   4825.0     3126.0
             1.0              in                  4     64.0  1057.4 1372.2       68.5      87.3   5097.0     3175.0
```

### gb (N=16)

```
 cfg_gb_width cfg_gb_structure  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            0             same     16.0   437.9  171.1       55.7      61.4   1474.0      665.0
            1             same     16.0   583.7  131.4       55.6      60.4   1463.0      496.0
            4             same     16.0   611.4   93.9       55.6      61.2   1434.0      435.0
            4           nested     16.0   199.9  182.3       55.2      61.2   1339.0      640.0
            4           random     16.0   169.0  250.7       55.0      63.2   1235.0     1024.0
            5             same     16.0   654.2  123.8       55.6      61.1   1434.0      455.0
            5           nested     16.0   253.8   78.3       55.5      60.5   1267.0      539.0
            5           random     16.0   229.5  193.5       55.0      63.4   1231.0      985.0
            6             same     16.0   905.0   95.6       56.1      60.9   1443.0      453.0
            6           nested     16.0   562.9  130.6       56.8      62.6   1708.0      658.0
            6           random     16.0   640.9   94.4       57.7      62.8   2212.0      716.0
            1           nested     16.0   594.2  132.9       55.1      60.2   1463.0      496.0
            1           random     16.0   166.1  105.1       54.4      60.4   1194.0      581.0
            2             same     16.0   502.4  120.0       55.4      60.3   1444.0      496.0
            2           nested     16.0   313.4  120.9       55.4      59.8   1641.0      630.0
            2           random     16.0   164.3  140.1       54.5      60.8   1128.0      920.0
            3             same     16.0   536.2   92.9       56.0      60.7   1456.0      475.0
            3           nested     16.0   306.0  118.3       55.4      60.6   1317.0      599.0
            3           random     16.0   382.3  112.8       56.4      61.8   1883.0      748.0
```

### gb (N=64)

```
 cfg_gb_width cfg_gb_structure  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            0             same     64.0  3115.0  668.3       75.2      84.0   8599.0     2086.0
            1             same     39.0  1367.8  196.2       59.2      65.6   2145.0      976.0
            4             same     39.0  1896.2  119.5       59.0      64.5   2138.0      913.0
            4           nested     64.0  1886.4  675.8       69.0      86.3   6235.0     3284.0
            4           random     64.0  1033.1 1722.6       68.3     101.1   6008.0     4400.0
            5             same     39.0  1958.6  119.8       59.8      65.8   2138.0      913.0
            5           nested     64.0  1471.4  874.5       68.8      90.9   6089.0     3741.0
            5           random     64.0   989.0  907.5       67.0      91.4   5663.0     3375.0
            6             same     39.0  2132.0  108.0       59.7      66.0   2138.0      913.0
            6           nested     64.0  1863.6  878.3       70.7      90.9   6500.0     3612.0
            6           random     64.0  1993.9 1022.1       73.9      92.1   7645.0     3114.0
            1           nested     39.0  1300.6  193.5       58.7      64.7   2145.0      976.0
            1           random     64.0  1215.5 1236.5       67.3      85.4   5779.0     3137.0
            2             same     39.0  1557.2  157.4       58.8      65.4   2145.0      960.0
            2           nested     64.0  2326.8  449.9       66.0      77.5   4485.0     1924.0
            2           random     64.0  1179.2 2690.3       68.8      98.5   6617.0     3369.0
            3             same     39.0  1701.5  114.8       58.9      64.4   2138.0      913.0
            3           nested     64.0  1939.3  502.3       68.2      81.3   5770.0     2567.0
            3           random     64.0  1398.9 1350.1       69.9      91.4   6966.0     3906.0
```

### intervals (N=16)

```
 cfg_n_intervals cfg_interval_pool cfg_phases  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
               1           aligned       zero     16.0   170.5  139.4       54.5      60.5   1128.0      920.0
               1           aligned     random     16.0   355.8  239.2       55.5      65.3   1727.0      984.0
               4           coprime       zero     16.0   344.1  176.0       55.1      61.4   1524.0      951.0
               4           coprime     random     16.0   347.2  135.7       55.2      61.8   1525.0      893.0
               1           coprime       zero     16.0   161.9  120.2       53.9      61.0   1128.0      911.0
               1           coprime     random     16.0   349.4  125.6       54.9      62.8   1474.0      999.0
               2           aligned       zero     16.0   323.1  319.8       54.9      65.3   1483.0      839.0
               2           aligned     random     16.0   339.3  297.2       54.8      64.9   1186.0     1088.0
               2           coprime       zero     16.0   315.1  229.5       54.9      63.3   1470.0      884.0
               2           coprime     random     16.0   366.1  180.9       55.0      63.7   1474.0      939.0
               4           aligned       zero     16.0   355.3  217.7       56.0      63.6   1528.0      956.0
               4           aligned     random     16.0   340.9  331.0       54.8      64.0   1453.0     1082.0
```

### intervals (N=64)

```
 cfg_n_intervals cfg_interval_pool cfg_phases  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
               1           aligned       zero     64.0  1086.6 2675.6       69.2      99.2   6617.0     3369.0
               1           aligned     random     64.0  1231.1 4314.5       70.3     112.1   6801.0     5396.0
               4           coprime       zero     64.0  1254.3 1254.0       69.6      93.3   6735.0     5095.0
               4           coprime     random     64.0  1461.8 1047.9       70.8      94.2   7403.0     4050.0
               1           coprime       zero     64.0  1170.8  711.1       69.5      86.9   6617.0     3721.0
               1           coprime     random     64.0  1337.5 1069.0       69.7      90.3   6788.0     3847.0
               2           aligned       zero     64.0  1363.9 1817.9       69.9     101.2   6859.0     4614.0
               2           aligned     random     64.0  1443.0 2186.9       71.5     109.4   7324.0     5751.0
               2           coprime       zero     64.0  1357.1 1822.0       70.0      99.9   6738.0     4552.0
               2           coprime     random     64.0  1340.1 1005.0       69.2      89.8   6788.0     4154.0
               4           aligned       zero     64.0  1256.3 4075.8       69.2     109.0   6966.0     5225.0
               4           aligned     random     64.0  1245.0 2912.2       70.3     113.1   6741.0     5560.0
```

### tables (N=16)

```
 cfg_n_tables  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            1     16.0   165.7  140.0       54.4      61.6   1128.0      920.0
            2     16.0   175.6  337.2       54.8      61.5   1079.0      823.0
            4     16.0   158.8  146.7       54.3      60.7    979.0      784.0
```

### tables (N=64)

```
 cfg_n_tables  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
            1     64.0  1162.7 2646.5       69.1      98.7   6617.0     3369.0
            2     64.0  1076.9 3727.6       68.9      93.3   6441.0     3666.0
            4     64.0  1117.3 2013.9       67.7      91.7   6465.0     3307.0
```

### windows (N=16)

```
 cfg_n_windows cfg_window_pool  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             1          nested     16.0   342.3  144.9       55.9      60.4   1865.0      963.0
             1         coprime     16.0   352.9  289.2       56.2      63.0   1898.0     1025.0
             2          nested     16.0   344.8  337.2       55.6      62.4   1546.0      848.0
             2         coprime     16.0   339.3  236.8       55.7      62.2   1593.0      888.0
             4          nested     16.0   324.3  319.8       55.7      61.3   1695.0      762.0
             4         coprime     16.0   326.7  113.1       55.8      59.9   1708.0      627.0
             7          nested     16.0   310.5  237.9       54.6      62.1   1437.0      841.0
             7         coprime     16.0   294.2  149.1       54.7      60.9   1419.0      721.0
```

### windows (N=64)

```
 cfg_n_windows cfg_window_pool  queries  s02_ms  s3_ms  rss02_mib  rss3_mib  logical  milp_vars
             1          nested     64.0  1865.4  842.8       75.1      94.1   8306.0     4581.0
             1         coprime     64.0  1758.2 1520.9       74.9     103.3   8501.0     4361.0
             2          nested     64.0  1246.6 1555.9       69.2      93.7   6272.0     4308.0
             2         coprime     64.0  1210.8 2302.5       68.9     102.3   6356.0     4535.0
             4          nested     64.0  1558.8 6361.1       71.1     115.3   7476.0     4252.0
             4         coprime     64.0  1444.6 1022.9       71.7      91.0   7596.0     3873.0
             7          nested     64.0   922.8 1759.7       67.7      91.0   5655.0     3923.0
             7         coprime     64.0   900.1 1075.0       67.7      89.4   5670.0     3593.0
```

## log-log regression (all ok jobs)

- **stage0_2_ms** correlation of logs: logical_candidates 0.95, memo_groups 0.71, queries 0.70, physical_candidates 0.67, milp_variables 0.66, filtered_queries 0.33, distinct_group_bys 0.33, distinct_schedules 0.11, distinct_windows 0.10
- **stage3_ms** correlation of logs: milp_variables 0.95, physical_candidates 0.94, memo_groups 0.89, queries 0.81, logical_candidates 0.74, filtered_queries 0.48, distinct_group_bys 0.40, distinct_schedules 0.25, distinct_windows 0.23
- **peak_rss_stage0_2_bytes** correlation of logs: logical_candidates 0.77, memo_groups 0.75, queries 0.72, physical_candidates 0.70, milp_variables 0.68, filtered_queries 0.59, distinct_group_bys 0.29, distinct_schedules 0.11, distinct_windows 0.09
- **peak_rss_stage3_bytes** correlation of logs: memo_groups 0.85, physical_candidates 0.84, milp_variables 0.84, queries 0.81, logical_candidates 0.78, filtered_queries 0.60, distinct_group_bys 0.35, distinct_schedules 0.20, distinct_windows 0.14

Stage 3 share of planning time: median 69%, p90 97%
