# Connect to other databases

Drop-in mode, one page per database: what works today and what is planned.

| Database | Status | How AsapDB connects |
|---|---|---|
| [Prometheus](prometheus.md) | Available | Gets a copy by `remote_write`; forwards other PromQL queries to it (`query_fallback`) |
| [ClickHouse](clickhouse.md) | Available | Answers planned ClickHouse SQL; forwards other SQL to it (`query_fallback`) |
| VictoriaMetrics | Available | `query_fallback` forwards other PromQL queries to it. As a raw store (`--raw-store-url`): AsapDB forwards every Remote Write body to it, and it answers every other query and path |
| Elasticsearch | Not supported | Its query routes are not served |

Every connector page covers how to point AsapDB at the database, how data
reaches AsapDB, and which queries are forwarded.
