# README benchmark

The measurement behind the performance figure in the repository's README:
AsapDB, Prometheus and ClickHouse answering the same quantile queries over the
same synthetic request latencies.

## Setup

- **Data:** request latencies per service over 65 minutes, log-normal, from a
  fixed seed.
- **Queries:** p50, p90 and p99 per service over the last hour, at 5
  consecutive minutes: 15 requests, sent one at a time. No two are the same, so
  none is answered from a result cache.
- **Systems:** AsapDB built from `6a8009f`, Prometheus 3.17.0 and ClickHouse
  26.8.39.19, one at a time, each with its default settings. Prometheus and
  ClickHouse compute from raw samples; ClickHouse has no materialized view, and
  its `quantile` samples large groups.
- **AsapDB's workload:** 1% rank error with 1% failure probability, and a 100 ms
  latency bound per query. The bound matters: without it, the planner reads the
  raw samples at query time, which it costs lower for queries asked once a minute.
- **Host:** Intel Xeon E5-2683 v3, 56 hardware threads, 251 GB memory. Other
  light work was running on it.

## Results

### 10 services, one request every 2 ms (the README figure)

19.5 million samples; each query covers 18 million.

| | AsapDB | Prometheus | ClickHouse |
|---|---|---|---|
| Median latency | 13 ms | 9,484 ms | 41 ms |
| Slowest request | 1,039 ms | 32,104 ms | 69 ms |
| Server CPU per query | 9 ms | 11,385 ms | 1,385 ms |
| Peak resident memory while querying | 56 MiB | 737 MiB | 947 MiB |
| Server CPU to load the data | 20.1 s | 28.9 s | 21.1 s |
| Largest rank error | 0.0046 | 0.0000 | 0.0070 |

### 1,000 services, one request per second

3.9 million samples; each query covers 3.6 million.

| | AsapDB | Prometheus | ClickHouse |
|---|---|---|---|
| Median latency | 84 ms | 756 ms | 40 ms |
| Slowest request | 89 ms | 801 ms | 71 ms |
| Server CPU per query | 64 ms | 760 ms | 687 ms |
| Peak resident memory while querying | 155 MiB | 168 MiB | 1,427 MiB |
| Server CPU to load the data | 5.9 s | 11.3 s | 4.2 s |
| Largest rank error | 0.0078 | 0.0000 | 0.0000 |

## Reading the results

- AsapDB's query cost depends on the number of groups, not on the number of
  samples per group. It gains most when each group has many samples. With 1,000
  groups of 3,600 samples, ClickHouse answers faster than AsapDB, though it uses
  more CPU and memory.
- AsapDB's slowest request in the first table took about a second. One early
  request did so in each of several runs, and the time is spent in the server.
  The cause is not known yet.
- AsapDB's median latency for 10 services varied from 7 to 14 ms between runs.

## Run it

`run.py` needs Python 3, the three systems' binaries, ports 18088, 18123, 19000
and 19090, and about 5 minutes. `plot.py` needs matplotlib.

```sh
cargo build --release -p asapdb-server -p asapdb-cli
python3 eval/readme-benchmark/run.py --series 10 --interval-ms 2 \
  --asapdb-bin target/release --prometheus /path/to/prometheus \
  --clickhouse /path/to/clickhouse --work /tmp/readme-benchmark --out results.json
python3 eval/readme-benchmark/plot.py results.json .github/assets
```
