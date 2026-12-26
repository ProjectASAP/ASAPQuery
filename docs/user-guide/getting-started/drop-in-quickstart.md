# Drop-in quickstart

AsapDB in front of Prometheus, with Grafana showing both side by side.

In drop-in mode Prometheus keeps all the data and answers every query
AsapDB was not told about. AsapDB gets a copy of the samples and answers
the workload's queries.

A packaged side-by-side demo stack (Prometheus, Grafana and AsapDB in one
Compose file) is not in this repository yet. These steps set it up with
your own Prometheus and Grafana.

## Start AsapDB in front of Prometheus

Plan Example 1 and serve it, forwarding everything else to your
Prometheus:

```sh
asapdb-cli plan --workload docs/examples/planner-layering-example1.json --out plan.json
asapdb-server --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://prometheus:9090
```

Or with Docker (`PROMETHEUS_URL` defaults to a Prometheus on the Docker
host):

```sh
PROMETHEUS_URL=http://prometheus:9090 docker compose -f deployment/docker-compose.yml up --build
```

## Send AsapDB a copy of the stream

Add AsapDB as a second Remote Write target in `prometheus.yml`:

```yaml
remote_write:
  - url: http://asapdb:8088/api/v1/write
```

## Compare in Grafana

Add `http://asapdb:8088` as a second Prometheus data source and open the
same panel on both data sources. Panels whose query is in the workload are
answered by AsapDB (`x-asap-execution: plan` in the browser's network
tab); every other panel is forwarded to Prometheus and looks the same.

## What runs

AsapDB stores only the metrics the workload's queries read, and keeps only
what its plan needs: summaries and the raw windows that are still to be
closed. Details: [Prometheus connector](../connectors/prometheus.md).
