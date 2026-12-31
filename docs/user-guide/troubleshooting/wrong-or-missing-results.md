# Wrong or missing results

Answers are empty, partial or wrong, or data does not seem to arrive.

## Data is not arriving

- Check `/api/v1/status/asap` and `asap_samples_total{outcome=...}`
  ([Monitoring](../operate/monitoring.md)). `unrouted` means no query of the workload
  reads the metric; `dropped_future` means the sender's clock is ahead.
- Remote Write gets 503: an ingest shard's queue holds more than
  `ingest.max_queued_samples` samples; senders retry. When refreshes fall
  `ingest.max_precompute_backlog_windows` windows behind, ingestion waits, so the queues
  fill and the 503s follow.
- Remote Write gets 400 naming a sample: its value breaks the sign the
  workload declares for the metric ([Load data](../load-data.md#sign-checks)).
- The first window after start is skipped unless `ingest.stream_start_ms` is
  set, so the first answers come one window later.
- Only the listed `data_sources` are accepted, by default Prometheus Remote
  Write; another source's route answers 404. OTLP over gRPC also needs the
  `otlp` source's `grpc_listen`.

## Change the configuration

- Send the metric the workload reads, with the name it reads; `unrouted`
  samples are not read by any planned query.
- Raise `ingest.allowed_lateness_ms` when late samples are dropped or windows
  are answered from part of their samples
  ([Configuration](../operate/configuration.md)).
- An answer that differs from your database's on the same data, while
  every sample was accepted, is a bug: file an issue (below).

## File an issue

If none of this helps, open an issue with the [repro bundle](index.md#repro-bundle).

For contributors: [Wrong answers](../../developer-guide/debugging/wrong-answers.md).
