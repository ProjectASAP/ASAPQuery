# Wrong or missing results

Answers are empty, partial or wrong, or data does not seem to arrive.

## Data is not arriving

- Check `/api/v1/status/asap` and `asap_samples_total{outcome=...}`
  ([Monitoring](../operate/monitoring.md)). `unrouted` means no query of the workload
  reads the metric; `dropped_future` means the sender's clock is ahead.
- Remote Write gets 503: an ingest shard's queue holds more than
  `--max-queued-samples` samples; senders retry. When refreshes fall
  `--max-precompute-backlog` windows behind, ingestion waits, so the queues
  fill and the 503s follow.
- Remote Write gets 400 naming a sample: its value breaks the sign the
  workload declares for the metric ([Load data](../load-data.md#sign-checks)).
- The first window after start is skipped unless `--stream-start-ms` is
  set, so the first answers come one window later.
- OTLP over gRPC needs `--otlp-grpc-listen`; OTLP and `/api/v1/import` are
  not served with `--raw-store-url`.

## Change the configuration

- Send the metric the workload reads, with the name it reads; `unrouted`
  samples are not read by any planned query.
- Raise `--allowed-lateness-ms` when late samples are dropped or windows
  are answered from part of their samples
  ([Configuration](../operate/configuration.md)).
- An answer that differs from your database's on the same data, while
  every sample was accepted, is a bug: file an issue (below).

## File an issue

If none of this helps, open an issue at
<https://github.com/ProjectASAP/ASAPQuery/issues> with this repro bundle:

- the workload file and the plan file (`plan.json`), and
  `asapdb-cli plan --report report.json` for the same workload;
- the server's full command line (`asapdb-cli check` with the same flags
  checks it offline);
- the output of `asapdb-cli status` and a copy of `/metrics`;
- the query, the time range, and the response with its headers
  (`curl -sG -i …`);
- for wrong answers, the answer you expected and where it came from.

For contributors: [Wrong answers](../../developer-guide/debugging/wrong-answers.md).
