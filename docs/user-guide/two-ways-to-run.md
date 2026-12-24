# Two ways to run AsapDB

Standalone: AsapDB is your database. Drop-in: AsapDB sits in front of the one you have.

## Standalone

Data goes only into AsapDB. It plans, keeps summaries, and answers. A query
the plan does not cover has nowhere to go, so start the server with
`--no-forward`: such queries get an error that says why. To keep every raw
sample anyway, run in forward mode instead: `--raw-store-url` sends every
accepted Remote Write request to a VictoriaMetrics server, which also
answers the queries the plan does not cover.

## Drop-in

Your database keeps the data. Prometheus sends AsapDB a copy of the stream
with a second `remote_write` target, and AsapDB answers your workload and
forwards every other query to `--prometheus-url` (or ClickHouse queries to
`--clickhouse-url`).

| | Standalone | Standalone, forward mode | Drop-in |
|---|---|---|---|
| Where data goes | AsapDB | AsapDB, which forwards every Remote Write body to VictoriaMetrics | Your database, and a copy to AsapDB |
| Which queries AsapDB answers | The workload's | The workload's | The workload's |
| Other queries | Refused with the reason (`--no-forward`) | Forwarded to VictoriaMetrics | Forwarded to your database |
| Flags | `--no-forward` | `--raw-store-url` | `--prometheus-url`, `--clickhouse-url` |

## Which one to pick

Pick drop-in when you already run Prometheus or ClickHouse and want faster
dashboards without moving data: nothing changes for queries AsapDB does
not know. Pick standalone when AsapDB is the only store and every query
you ask is in the workload. Forward mode serves no OTLP or VictoriaMetrics
import route, since it forwards only Remote Write bodies.
