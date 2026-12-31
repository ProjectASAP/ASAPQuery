# Connect to other databases

Drop-in mode, one page per database: what works today and what is planned.

| Database | Status | How AsapDB connects |
|---|---|---|
| [Prometheus](prometheus.md) | Available | Gets a copy by `remote_write`; other PromQL queries go to it |
| [ClickHouse](clickhouse.md) | Available | Answers planned ClickHouse SQL; other SQL goes to it |
| [VictoriaMetrics](prometheus.md) | Available | Other PromQL queries go to it. It gets the samples first, or [through AsapDB](../two-ways-to-run.md#samples-go-through-asapdb) |
| Elasticsearch | Not supported | Its query routes are not served |

Each one is named by the [`existing_database` setting](../two-ways-to-run.md).
Every connector page covers how to point AsapDB at the database, how data
reaches AsapDB, and which queries are forwarded.
