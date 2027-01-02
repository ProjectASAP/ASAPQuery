# Drop-in quickstart

AsapDB in front of Prometheus or VictoriaMetrics, with Grafana showing both side by side.

In drop-in mode your database keeps all the data and answers every query
AsapDB was not told about. AsapDB gets the same samples and answers the
workload's queries.

A packaged side-by-side demo stack (database, Grafana and AsapDB in one
Compose file) is not in this repository yet. These steps set it up with
your own database and Grafana. Pick the path your samples take.

## Path 1: samples go through Prometheus

```text
targets ──samples──> Prometheus ──copy of the samples──> AsapDB
```

Prometheus keeps scraping its targets. Tell AsapDB where it is:

```yaml
# asapdb.yaml
existing_database:
  type: prometheus
  url: http://prometheus:9090
  ingest_through: existing_database
```

```sh
asapdb serve --workload docs/examples/planner-layering-example1.json \
  --config asapdb.yaml
```

Then add AsapDB as a Remote Write target in `prometheus.yml`:

```yaml
remote_write:
  - url: http://asapdb:8088/api/v1/write
```

## Path 2: samples go through AsapDB

```text
agent ──samples──> AsapDB ──every sample──> VictoriaMetrics
```

AsapDB writes every Remote Write request it accepts to VictoriaMetrics too:

```yaml
# asapdb.yaml
existing_database:
  type: victoriametrics
  url: http://victoriametrics:8428
  ingest_through: asapdb
```

```sh
asapdb serve --workload docs/examples/planner-layering-example1.json \
  --config asapdb.yaml
```

Then point your agent's `remote_write` at `http://asapdb:8088/api/v1/write`
instead of VictoriaMetrics.

## With Docker

`ASAPDB_CONFIG` names the same settings file:

```sh
WORKLOAD="$PWD/docs/examples/planner-layering-example1.json" ASAPDB_CONFIG="$PWD/asapdb.yaml" \
  docker compose -f deployment/standalone.yml up --build
```

The container must be able to reach the URL. For a database on the Docker host,
use `http://host.docker.internal:9090`.

Whatever sends samples to AsapDB must also reach it: Prometheus in path 1, your agent in
path 2. By default, only programs on the Docker host can. If the sender runs in a container
or on another machine, add `LISTEN_ADDRESS=0.0.0.0` to the command. AsapDB asks for no
password, so do this only on a network you trust. This opens Grafana too, so also set
`GRAFANA_PASSWORD` before the first start.

## Compare in Grafana

Add `http://asapdb:8088` as a second Prometheus data source and open the
same panel on both data sources. Panels whose query is in the workload are
answered by AsapDB (`x-asap-execution: plan` in the browser's network
tab); every other panel is answered by the existing database and looks the same.

## What runs

AsapDB stores only the metrics the workload's queries read, and keeps only
what its plan needs: summaries and the raw windows that are still to be
closed. Details: [Prometheus connector](../connectors/prometheus.md) and
[Two ways to run](../two-ways-to-run.md).
