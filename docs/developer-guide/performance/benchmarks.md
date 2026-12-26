# Benchmarks

Measure a change before and after, alone or against other systems.

## Micro benchmarks

`crates/benchmarks/micro/` holds micro benchmarks of the data plane, built
as examples of `asap-data-plane-server`:

```sh
cargo run --release -p asap-data-plane-server --example ingest_bench -- 10000 300
```

Run the same benchmark on the base and on your branch, on an otherwise idle
machine. `crates/benchmarks/` measures the backend alone; it needs only this
repository ([Repository layout](../repo-layout.md#cratesbenchmarks-versus-eval)).

## Against other systems

`eval/` compares AsapDB with other systems and runs the live demo
([eval/README.md](https://github.com/ProjectASAP/ASAPQuery/blob/main/eval/README.md)). Benchmark suites shared across
projects live in the ASAPBench repository.

!!! note "Partial page"
    This page is not complete yet.
