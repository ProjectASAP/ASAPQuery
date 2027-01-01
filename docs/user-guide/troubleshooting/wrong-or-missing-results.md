# Wrong or missing results

Answers are empty, partial or wrong, or data does not seem to arrive.

## Data is not arriving

- Run `asapdb status`. It says what happened to the samples: for example, no
  planned query reads the metric, or the time of a sample is too far ahead of the
  server's clock.
- Remote Write gets 503: the queue of an ingest thread is full
  (`ingest.max_queued_samples_per_thread`); senders retry. When
  `ingest.max_queued_windows` ended windows wait for their computation, AsapDB
  takes no more samples from the queues, so they fill and the 503s follow.
- Remote Write gets 400 naming a sample: its value breaks the sign the
  workload declares for the metric ([Load data](../load-data.md#sign-checks)).
- The first window after start is not computed unless `ingest.first_sample_timestamp_ms`
  is set ([The first window](../operate/configuration.md#the-first-window)), so the first answers come one window later.
  After a restart, or with an existing database, a query that reads raw samples is
  also not answered by the plan until all the samples that it reads arrived after
  the start. If the reason says that the raw
  samples are complete only after a time that is more than
  `ingest.allowed_lateness_ms` ahead of the server's clock, the clock of the
  sender of the first sample runs ahead: correct that clock.
- Only the listed `data_sources` are accepted, by default Prometheus Remote
  Write; another source's route answers 404. OTLP over gRPC also needs the
  `otlp` source's `grpc_listen`.

## Change the configuration

- Send the metric the workload reads, with the name it reads.
- Raise `ingest.allowed_lateness_ms` when late samples are dropped or windows
  are answered from part of their samples
  ([Configuration](../operate/configuration.md)).
- An answer that differs from your database's on the same data, while
  every sample was accepted, is a bug: file an issue (below).

## File an issue

If none of this helps, open an issue with the [repro bundle](index.md#repro-bundle).

For contributors: [Wrong answers](../../developer-guide/debugging/wrong-answers.md).
