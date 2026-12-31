# Two ways to run AsapDB

Standalone: AsapDB is your only database. Drop-in: AsapDB sits in front of the one you have.

One setting, `existing_database`, chooses between them.

| | Standalone | Drop-in |
|---|---|---|
| `existing_database` | left out (the default) | names your database |
| The workload's queries | Answered by AsapDB | Answered by AsapDB |
| Other queries | Refused with the reason | Answered by the existing database |
| [Raw samples](concepts/glossary.md) | AsapDB keeps only those its plan needs | The existing database keeps all of them |

## Standalone

```text
data sources ──samples──> AsapDB <──queries── Grafana
```

AsapDB plans the workload, keeps summaries, and answers. A query the plan does
not cover gets an error that says why. No configuration is needed.

## Drop-in

AsapDB answers your workload and sends every other query to the [existing
database](concepts/glossary.md) (Prometheus, VictoriaMetrics or ClickHouse). `ingest_through` says
which of the two your data sources send samples to. AsapDB cannot detect that,
so the setting has no default.

### Samples go through the existing database

Pick this when your database already gets the samples and can pass on a copy.
For example, Prometheus scrapes its targets and sends AsapDB a copy with
`remote_write`:

```text
targets ──samples──> Prometheus ──copy of the samples──> AsapDB <──queries── Grafana
                         ^                                  │
                         └───────── other queries ──────────┘
```

```yaml
existing_database:
  type: prometheus
  url: http://prometheus:9090
  ingest_through: existing_database
```

AsapDB does not write the samples it receives to the existing database.

### Samples go through AsapDB

Pick this when your senders can write to one address only, such as an agent with
one `remote_write` target. AsapDB writes every Remote Write request it accepts to
the existing database too:

```text
agent ──samples──> AsapDB ──every sample──────> VictoriaMetrics
                     ^    ──other queries─────>
                     │
                  queries
                  Grafana
```

```yaml
existing_database:
  type: victoriametrics
  url: http://victoriametrics:8428
  ingest_through: asapdb
```

This works with `type: victoriametrics` and with `prometheus_remote_write` as
the only data source. AsapDB passes each write on unchanged, as Prometheus
Remote Write to `/api/v1/write` of the database, and VictoriaMetrics is the only
database for which it supports that. `asapdb check` refuses any other combination.

Samples wait in memory until the database has taken them. When more than
`write_queue_max_bytes` wait, AsapDB answers 503 and the sender retries.

When you stop AsapDB, it takes no new writes and sends the waiting ones to the
database, for at most `shutdown_timeout_seconds`. If the database has not taken
them all by then, the rest is lost: the log says how many writes and bytes, and
the server exits with status 1. If AsapDB is killed, all samples that were
waiting are lost.

## Which one to pick

Pick drop-in when you already run Prometheus, VictoriaMetrics or ClickHouse and
want faster dashboards: queries AsapDB does not know keep working. Pick
standalone when every query you ask is in the workload.
