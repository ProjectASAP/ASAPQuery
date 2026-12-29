#!/usr/bin/env python3
"""Measures the README's performance figure: AsapDB, Prometheus and ClickHouse
answering the same quantile queries over the same synthetic samples.

    run.py --series 10 --interval-ms 2 --asapdb-bin target/release --prometheus <prometheus binary> \
           --clickhouse <clickhouse binary> --work <empty directory> --out results.json

Data: `--series` services, one request latency each every `--interval-ms` for
60 + EVALUATIONS minutes, log-normal values from a fixed seed. Queries: p50, p90
and p99 per service over the last hour, evaluated at EVALUATIONS consecutive
minutes. Every request is distinct, so no system can answer it from a result
cache.

Each system runs alone. For each it records the ingestion CPU time, then, for
the query phase only: each request's latency (sequential, whole response read),
the server's CPU time and its peak resident memory.
"""
import argparse, bisect, collections, http.client, json, os, random
import signal, statistics, subprocess, time, urllib.parse

WINDOW_S, EVALUATIONS = 3600, 5
QUANTILES = (0.5, 0.9, 0.99)
START_S = 1767225600  # 2026-01-01 00:00:00 UTC
DURATION_S = WINDOW_S + EVALUATIONS * 60
TIMES = [START_S + WINDOW_S + 60 * (i + 1) for i in range(EVALUATIONS)]
MAX_LATENCY_MS = 100.0  # each query's latency bound in AsapDB's workload
METRIC = "request_latency_ms"
TICK = os.sysconf("SC_CLK_TCK")


def promql(q):
    return f"quantile_over_time({q}, {METRIC}[1h])"


def sql(q, t):
    return (f"SELECT service, quantile({q})(value) FROM samples "
            f"WHERE ts > {(t - WINDOW_S) * 1000} AND ts <= {t * 1000} GROUP BY service FORMAT JSONCompact")


def write_data(path, series, interval_ms):
    """Writes the samples as CSV; returns each service's sorted values in the last query window."""
    rng = random.Random(1)
    scale = [rng.uniform(10, 200) for _ in range(series)]
    pool = [rng.lognormvariate(0, 0.6) for _ in range(1 << 20)]
    exact = collections.defaultdict(list)
    first_ms = (TIMES[-1] - WINDOW_S) * 1000
    with open(path, "w") as f:
        f.write("ts,service,value\n")
        for ts in range(START_S * 1000 + interval_ms, (START_S + DURATION_S) * 1000 + 1, interval_ms):
            at = rng.randrange(len(pool) - series)
            values = [round(scale[i] * pool[at + i], 3) for i in range(series)]
            f.writelines([f"{ts},s{i},{value}\n" for i, value in enumerate(values)])
            if ts > first_ms:
                for i, value in enumerate(values):
                    exact[f"s{i}"].append(value)
    for values in exact.values():
        values.sort()
    return exact


def write_workload(path, series, interval_ms):
    queries = [{
        "query": promql(q),
        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.01, "accuracy_metric": "rank",
                                      "accuracy_scope": "per_value"},
                         "max_latency_ms": MAX_LATENCY_MS},
        "predictability": {"predictable": {"known_at": None}},
    } for q in QUANTILES]
    source = {"series_count": series, "sample_interval": interval_ms, "metric_type": "gauge",
              "column_signs": {"value": "non_negative"}, "distinct_values_per_label": {"service": series}}
    json.dump({"query_workload": {"language": "promql", "repeating_queries": queries},
               "data_workload": {"arrival": {"ingesting": {"rows_per_second": series * 1000 / interval_ms}},
                                 "sources": {METRIC: source}}}, open(path, "w"), indent=2)


class Server:
    def __init__(self, name, args, port, ready, work):
        self.name, self.port = name, port
        self.log = open(f"{work}/{name}.log", "w")
        # Without its watchdog, ClickHouse serves from the process started here, the one measured.
        self.process = subprocess.Popen(args, stdout=self.log, stderr=self.log, cwd=work,
                                        env={**os.environ, "CLICKHOUSE_WATCHDOG_ENABLE": "0"})
        for _ in range(300):
            if self.process.poll() is not None:
                raise SystemExit(f"{name} exited, see {work}/{name}.log")
            try:
                if self.get(ready)[0] == 200:
                    return
            except OSError:
                pass
            time.sleep(0.1)
        raise SystemExit(f"{name} not ready")

    def get(self, path, method="GET", body=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=120)
        connection.request(method, path, body)
        response = connection.getresponse()
        return response.status, response.read(), response.headers

    def cpu_s(self):
        fields = open(f"/proc/{self.process.pid}/stat").read().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / TICK

    def reset_peak(self):
        open(f"/proc/{self.process.pid}/clear_refs", "w").write("5")

    def peak_mib(self):
        for line in open(f"/proc/{self.process.pid}/status"):
            if line.startswith("VmHWM"):
                return int(line.split()[1]) / 1024

    def settle(self):
        """Waits until background work (compaction, merges) is over."""
        for _ in range(60):
            before = self.cpu_s()
            time.sleep(1)
            if self.cpu_s() - before < 0.05:
                return

    def stop(self):
        self.process.send_signal(signal.SIGTERM)
        try:
            self.process.wait(20)
        except subprocess.TimeoutExpired:
            self.process.kill()


def measure(server, path_of, parse, exact, ingest_wall_s):
    server.settle()
    result = {"ingest_cpu_s": server.cpu_s(), "ingest_wall_s": ingest_wall_s}
    server.reset_peak()
    cpu, latencies, rank_errors = server.cpu_s(), [], []
    answers = []
    for t in TIMES:
        for q in QUANTILES:
            path = path_of(q, t)
            begin = time.perf_counter()
            status, body, headers = server.get(path)
            latencies.append((time.perf_counter() - begin) * 1000)
            assert status == 200, body[:300]
            assert headers.get("x-asap-execution", "plan") == "plan", dict(headers)
            answers.append((q, t, body))
    result.update(latency_ms=latencies, median_latency_ms=statistics.median(latencies),
                  query_cpu_ms=(server.cpu_s() - cpu) * 1000 / len(latencies), peak_memory_mib=server.peak_mib())
    for q, t, body in answers:
        rows = parse(json.loads(body))
        assert len(rows) == len(exact), len(rows)
        if t == TIMES[-1]:
            for service, value in rows.items():
                values = exact[service]
                low, high = bisect.bisect_left(values, value - 1e-9), bisect.bisect_right(values, value + 1e-9)
                rank_errors.append(max(0.0, low / len(values) - q, q - high / len(values)))
    result["rank_error_max"] = max(rank_errors)
    result["rank_error_p99"] = sorted(rank_errors)[int(0.99 * len(rank_errors))]
    server.stop()
    print(server.name, {k: round(v, 4) for k, v in result.items() if k != "latency_ms"}, flush=True)
    return result


def vector(body):
    return {r["metric"]["service"]: float(r["value"][1]) for r in body["data"]["result"]}


def main():
    p = argparse.ArgumentParser()
    for flag in ("asapdb-bin", "prometheus", "clickhouse", "work", "out"):
        p.add_argument("--" + flag, required=True, type=os.path.abspath)
    p.add_argument("--series", type=int, required=True)
    p.add_argument("--interval-ms", type=int, required=True)
    p.add_argument("--systems", nargs="+", default=["AsapDB", "Prometheus", "ClickHouse"])
    a = p.parse_args()
    os.makedirs(a.work, exist_ok=True)
    if os.listdir(a.work):
        raise SystemExit(f"{a.work} is not empty")
    csv = f"{a.work}/samples.csv"
    exact = write_data(csv, a.series, a.interval_ms)
    write_workload(f"{a.work}/workload.json", a.series, a.interval_ms)
    send = [f"{a.asapdb_bin}/asapdb-cli", "import", "--ingest-file", csv, "--ingest-metric-name", METRIC,
            "--ingest-value-col", "value", "--ingest-label-cols", "service", "--ingest-timestamp-col", "ts",
            "--ingest-batch-size", "5000"]
    query = lambda q, t: "/api/v1/query?" + urllib.parse.urlencode({"query": promql(q), "time": t})
    results = {}

    if "AsapDB" in a.systems:
        subprocess.run([f"{a.asapdb_bin}/asapdb-cli", "plan", "--workload", "workload.json", "--out", "plan.json"],
                       cwd=a.work, check=True)
        server = Server("asapdb", [f"{a.asapdb_bin}/asapdb-server", "--plan", "plan.json", "--workload", "workload.json",
                                   "--listen", "127.0.0.1:18088", "--no-forward", "--no-view-persistence",
                                   "--stream-start-ms", str(START_S * 1000),
                                   "--view-retention-margin-ms", str(EVALUATIONS * 60000)],
                        18088, "/api/v1/status/asap", a.work)
        begin = time.time()
        subprocess.run(send + ["--ingest-file-advance-watermark", "--server", "http://127.0.0.1:18088"], check=True)
        results["AsapDB"] = measure(server, query, vector, exact, time.time() - begin)

    if "Prometheus" in a.systems:
        server = Server("prometheus", [a.prometheus, "--config.file=/dev/null", "--storage.tsdb.path=prometheus-data",
                                       "--storage.tsdb.retention.time=10y", "--web.enable-remote-write-receiver",
                                       "--web.listen-address=127.0.0.1:19090"], 19090, "/-/ready", a.work)
        begin = time.time()
        subprocess.run(send + ["--server", "http://127.0.0.1:19090"], check=True)
        results["Prometheus"] = measure(server, query, vector, exact, time.time() - begin)

    if "ClickHouse" in a.systems:
        os.mkdir(f"{a.work}/clickhouse-data")
        server = Server("clickhouse", [a.clickhouse, "server", "--", "--path=clickhouse-data/", "--http_port=18123",
                                       "--tcp_port=19000", "--listen_host=127.0.0.1", "--logger.level=warning"],
                        18123, "/ping", a.work)
        begin = time.time()
        status, body, _ = server.get("/", "POST", "CREATE TABLE samples (ts Int64, service LowCardinality(String), "
                                     "value Float64) ENGINE = MergeTree ORDER BY (service, ts)")
        assert status == 200, body
        with open(csv, "rb") as f:
            status, body, _ = server.get("/?query=" + urllib.parse.quote("INSERT INTO samples FORMAT CSVWithNames"), "POST", f)
        assert status == 200, body
        results["ClickHouse"] = measure(server, lambda q, t: "/?query=" + urllib.parse.quote(sql(q, t)),
                                        lambda body: {r[0]: float(r[1]) for r in body["data"]}, exact, time.time() - begin)
    json.dump({"samples": a.series * DURATION_S * 1000 // a.interval_ms, "series": a.series,
               "samples_per_query": a.series * WINDOW_S * 1000 // a.interval_ms, "window_s": WINDOW_S, "requests": len(TIMES) * len(QUANTILES),
               "systems": results}, open(a.out, "w"), indent=2)


main()
