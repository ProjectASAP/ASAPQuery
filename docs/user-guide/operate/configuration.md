# Configuration

Every setting, its default, and when to change it.

`asapdb serve` needs one input, a workload or a plan. Everything else has a
default. Put the settings you change in a YAML file and pass it with
`--config`:

```yaml
# asapdb.yaml
data_sources:
  - type: prometheus_remote_write
  - type: otlp
    grpc_listen: 0.0.0.0:4317

query_fallback:
  type: prometheus
  url: http://prometheus:9090

storage:
  data_dir: /var/lib/asapdb

threads:
  query: 8
```

```sh
asapdb check --workload workload.json --config asapdb.yaml
asapdb serve --workload workload.json --config asapdb.yaml
```

- `--listen` and `--data-dir` set `listen.http` and `storage.data_dir`.
- `--set threads.query=16` sets any key. The value is read as YAML, so a
  list or a group works too: `--set 'data_sources=[{type: otlp}]'`.
- A flag overrides the file. An unknown key is an error.
- A relative path in the file starts from the file's directory. A relative
  path in a flag starts from the working directory.

The [configuration file reference](../../cli-reference/configuration.md)
lists every key with its default. The settings below are the ones most often
changed.

## Settings

| Setting | Default | When to change |
|---|---|---|
| `listen.http` | `0.0.0.0:8088` | Another address or port |
| `data_sources` | `prometheus_remote_write` | Data arrives another way. Only the listed sources are accepted ([Load data](../load-data.md)) |
| `query_fallback` | none | Drop-in in front of Prometheus, VictoriaMetrics or ClickHouse. Without it, queries the plan does not cover are refused |
| `ingest.allowed_lateness_ms` | `15000` | Senders that deliver samples later than 15 s behind the newest |
| `ingest.stream_start_ms` | none | The stream starts with the server and its first window must not be skipped |
| `storage.data_dir` | `asapdb-data` | Keep the server's files on another disk |
| `storage.persist_views` | `true` | Tests and demos: `false` keeps views in memory only |
| `storage.view_cache_max_bytes` | from the cgroup's `memory.max` | Cap the memory of decoded views outside a cgroup |
| `ingest.max_queued_samples` | `2000000` | Remote Write gets 503 under bursts the server can absorb |
| `threads.ingest`, `threads.precompute`, `threads.query` | from the core count | Share the host with other services |
| `shutdown_timeout_seconds` | `20` | Long view syncs at shutdown |
| `log.level` | `info` | More or fewer log messages. The `RUST_LOG` environment variable overrides it |

`asapdb plan` and a server given a workload plan with the `planning`
settings: the deployment's capabilities, the cost inputs and the SQL tables.

To keep every raw sample in VictoriaMetrics, use the `--raw-store-url` flag
([Two ways to run](../two-ways-to-run.md)). It has no key in the file.

## Planning at startup

A server given `--workload` opens its ports, then plans. Until the plan is
ready, `asapdb status` prints `planning`, data and queries get 503, and OTLP
over gRPC gets `UNAVAILABLE`; Prometheus and OTLP senders retry both. The same
holds while the server then loads the plan and the stored views, with the
state `not ready`. If
planning fails, the server exits with the planner's error.

The server saves the plan in the data directory (`plan.json`) and reuses it at
the next start, unless the workload, the `planning` settings or the AsapDB
version changed. A changed plan discards the stored views. `asapdb --version`
prints the version, which includes the git commit the executable was built
from:

- A build with uncommitted changes always plans again, because its planner may
  differ from that of any earlier build. The log says so.
- A build without git data (a source archive, or an image built without
  `ASAPDB_COMMIT`) knows only the package version, and reuses the plan of any
  build of that version. To plan again, delete `plan-inputs.json`.

To review or fix a plan first, make it with `asapdb plan --workload
workload.json --out plan.json` and start the server with `--plan plan.json`.

## Docker

`deployment/docker-compose.yml` reads these environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKLOAD` | `docs/examples/planner-layering-example1.json` | The workload file the server plans at its first start |
| `PROMETHEUS_URL` | `http://host.docker.internal:9090` (a Prometheus on the Docker host) | Answers the queries the plan does not |
| `DATA_PLANE_PORT` | `8088` | The host port of the server |

```sh
WORKLOAD=/path/to/workload.json PROMETHEUS_URL=http://prometheus:9090 \
  docker compose -f deployment/docker-compose.yml up --build
```
