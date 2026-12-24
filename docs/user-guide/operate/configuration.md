# Configuration

Every setting, its default, and when to change it.

AsapDB is configured with command-line flags; there is no configuration
file. The [CLI reference](../../cli-reference/index.md#asapdb-server) lists
every `asapdb-server` flag with its default, grouped by topic and generated
from the code. The settings below are the ones most often changed.

## Settings

| Setting | Default | When to change |
|---|---|---|
| `--listen` | `0.0.0.0:8088` | Another address or port |
| `--prometheus-url` | `http://localhost:9090` | Drop-in in front of your Prometheus |
| `--no-forward` | off | Standalone: refuse queries the plan does not cover |
| `--raw-store-url` | off | Standalone with every raw sample kept in VictoriaMetrics |
| `--clickhouse-url` | none | Drop-in in front of ClickHouse |
| `--otlp-grpc-listen` | off | Senders that use OTLP over gRPC |
| `--allowed-lateness-ms` | `15000` | Senders that deliver samples later than 15 s behind the newest |
| `--stream-start-ms` | none | The stream starts with the server and its first window must not be skipped |
| `--view-dir` | `asap-views` | Keep views on another disk |
| `--no-view-persistence` | off | Tests and demos: keep views in memory only |
| `--view-cache-max-bytes` | from the cgroup's `memory.max` | Cap the memory of decoded views outside a cgroup |
| `--max-queued-samples` | `2000000` | Remote Write gets 503 under bursts the server can absorb |
| `--ingest-threads`, `--precompute-threads`, `--query-threads` | from the core count | Share the host with other services |
| `--shutdown-timeout-seconds` | `20` | Long view syncs at shutdown |

The planning side has its own flags (`asapdb-cli`): deployment
capabilities, cost inputs and SQL tables; see
[the CLI reference](../../cli-reference/index.md#asapdb-cli).

## Docker

`deployment/docker-compose.yml` reads these environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKLOAD` | `docs/examples/planner-layering-example1.json` | The workload file planned at start |
| `PROMETHEUS_URL` | `http://host.docker.internal:9090` (a Prometheus on the Docker host) | Answers the queries the plan does not |
| `DATA_PLANE_PORT` | `8088` | The host port of the server |

```sh
WORKLOAD=/path/to/workload.json PROMETHEUS_URL=http://prometheus:9090 \
  docker compose -f deployment/docker-compose.yml up --build
```
