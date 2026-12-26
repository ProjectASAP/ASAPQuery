# Troubleshooting and FAQ

Common problems first, starting with "my query is not faster".

## My query is not faster

Look at the `x-asap-execution` header of the response:

- `forwarded` without `x-asap-forward-reason`: the query text is not one of
  the workload's queries. The text must match exactly; dashboard variables
  change it ([Limits in v1](../workload/v1-limits.md)).
- `forwarded` with `x-asap-forward-reason`: the query is planned, but its
  window is not stored yet (right after start, or older than the plan
  keeps) or the run failed. The reason says which.
- `plan`: AsapDB answered. Check `asap_phase_cpu_seconds_total{phase="query"}`
  on `/metrics` for its cost.

## Is the answer exact?

Only when the workload's accuracy target for that query is exact
(`max_error: 0.0`). Otherwise it is within the target, with the target's
failure probability ([Accuracy targets](../concepts/accuracy-targets.md)).
A forwarded answer is the other database's.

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

## FAQ

**The server refuses to start with my plan.** The plan was written for a
different workload than `--workload`, or, with `--no-forward`, it has a
query the server cannot run. The error says which.

**After a restart, old windows are missing.** Raw samples and open windows
are not persisted, and view files written for another plan or format are
set aside (`asap_view_files_set_aside_total`).

**Answers are partial for a while after a pause in the stream.** While no
sample arrives, event time is taken to advance with the wall clock, so a
window closes once no sample has come for `--allowed-lateness-ms` plus 1 s.
A stream whose event time runs slower than the wall clock, with gaps longer
than that, gets windows closed early: they are answered from part of their
samples until the late ones merge in. A larger `--allowed-lateness-ms`
avoids it.

**Can I change the workload while the server runs?** Not in v1: plan again
and restart.
