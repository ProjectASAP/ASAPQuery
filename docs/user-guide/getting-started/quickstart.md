# Quickstart

Standalone AsapDB on your laptop in five minutes: start it, apply a workload, send data, run a query.

<details class="tip" markdown>
<summary>Using a coding agent (Claude Code, Codex, OpenCode)? Paste this prompt; it checks your machine read-only, then you run <code>scripts/quickstart.sh</code>.</summary>

A hosted coding agent sends what it reads and runs, and the output, to its
model provider. This prompt asks it to read only system facts (OS, tool
versions, free disk and memory, listening ports, and your Prometheus's
version) and no user data, and to make no network request but the one to
your Prometheus. Read the prompt before you paste it.

Paste it into your coding agent from the repository root. For drop-in mode
(AsapDB in front of your Prometheus), fill in `PROMETHEUS_URL`; otherwise
delete that line.

<!-- include: docs/_includes/prompts/install-check.txt -->
```text
You are checking whether this machine can install and run AsapDB, from a
checkout of github.com/ProjectASAP/ASAPQuery. Run only read-only checks:
do not install, build, start, stop, write or change anything, and do not
use sudo. Collect only system facts: the OS, tool versions and locations,
free disk and memory, listening ports and Prometheus's build info. Do not
read the contents of files outside this checkout, environment variables,
shell history, credentials or any user data; listing where a library is
installed is fine. Make no network request except the one Prometheus
probe in step 7. If a check needs a command that is missing, say so and
move on.

Optional, for drop-in mode (AsapDB in front of an existing Prometheus):
PROMETHEUS_URL=<your Prometheus base URL, e.g. http://localhost:9090>

Check and report:

1. OS and CPU architecture (uname -sm). Linux and macOS on x86_64 or arm64
   are expected to work.
2. A build method; one is enough:
   a. Docker: docker --version, and whether docker info succeeds as this
      user without sudo. If it fails with "permission denied", that is a
      blocker for Docker (not for building from source). The image is
      built locally from deployment/Dockerfile, which needs BuildKit
      (docker buildx version).
   b. From source: cargo --version and rustup show. The repository pins no
      toolchain (there is no rust-toolchain file and no rust-version in
      Cargo.toml); deployment/Dockerfile builds with Rust 1.99, so a stable
      Rust 1.99 or newer is the target. Also cmake --version, a C++
      compiler (c++ --version), make --version, and libclang (on Linux,
      list libclang*.so under /usr/lib or /usr/lib64, or run
      llvm-config --libdir; on macOS, the Xcode command line tools:
      xcode-select -p).
3. git --version, and whether this directory is a git checkout
   (git rev-parse --show-toplevel).
4. `curl --version` (scripts/quickstart.sh needs it to send its queries).
5. Disk and memory, against these measured needs:
   - From source: about 3 GB free where the checkout is (df -k .) for the
     release build, which goes in .asapdb-quickstart/target unless
     CARGO_TARGET_DIR is set, plus about 0.75 GB in ~/.cargo for downloaded
     crates (df -k on your home directory).
   - With Docker: about 8 GB free where Docker keeps its data, for the base
     images, the build cache and the image (about 100 MB itself). Find it
     with docker info --format '{{.DockerRootDir}}' and run df -k on it;
     with Docker Desktop that directory is inside its VM, so report the
     disk limit set in Docker Desktop's settings as not checked.
   - Memory for the build: at least 4 GB free. Each compiler or linker
     process peaks at about 2 GB and the build runs one per core (about
     25 GB in all on 56 cores). Memory: Linux free -g; macOS
     sysctl hw.memsize and vm_stat. From source, suggest
     CARGO_BUILD_JOBS set to about free GB / 2 when that is below the core
     count. The Docker build uses every core Docker has and cannot be
     limited from the command line; with Docker Desktop, its memory limit
     is docker info --format '{{.MemTotal}}' and should be at least
     2 GB per core it gives Docker.
   - Running the example needs under 1 GB.
6. Whether the default port of asapdb-server, 8088 (its --listen default,
   0.0.0.0:8088), is free: Linux: ss -ltn; macOS: lsof -nP -iTCP:8088
   -sTCP:LISTEN. If it is taken, note that scripts/quickstart.sh --port
   picks another one.
7. Only if PROMETHEUS_URL is set: whether
   `curl -fsS --max-time 5 $PROMETHEUS_URL/api/v1/status/buildinfo`
   answers with "status":"success", and the version it reports. If the
   URL is on localhost and the Docker build will be used, also check
   whether Prometheus listens only on 127.0.0.1 (ss -ltn or lsof as in
   step 6): the AsapDB container reaches it as host.docker.internal, so
   it must listen on more than 127.0.0.1.

End with:

- Verdict: READY (with the build method to use), READY WITH FIXES, or
  BLOCKED.
- For each blocker, the smallest fix, as a command for the user to run
  themselves. Never run fixes yourself, and never suggest running docker
  with sudo.
- Anything you could not check, and why.
- The next step: scripts/quickstart.sh --build docker (or --build source),
  with --mode drop-in --prometheus-url $PROMETHEUS_URL for drop-in mode.
```
<!-- end include -->

The agent ends with a verdict, the smallest fix for each blocker, and what
it could not check. Apply the fixes yourself, then run:

```sh
scripts/quickstart.sh
scripts/quickstart.sh --mode drop-in --prometheus-url http://localhost:9090   # drop-in
scripts/quickstart.sh --uninstall   # remove what it made
```

The work is split three ways:

- **The read-only prompt** above, which your coding agent runs: it checks
  the machine and reports whether it can build and run AsapDB, without
  installing or changing anything.
- **[`scripts/quickstart.sh`](https://github.com/ProjectASAP/ASAPQuery/blob/main/scripts/quickstart.sh)**,
  which you run yourself. It does the steps on this page (or the
  [Drop-in quickstart](drop-in-quickstart.md)'s), asking before each one,
  the same way every time ([The quickstart script](#the-quickstart-script)).
- **Judgment steps**, such as writing your own workload, stay with you and
  your agent ([Writing a workload](../workload/writing-a-workload.md)).

</details>

The manual steps follow. Or run `scripts/quickstart.sh` from the
repository root, which does them for you ([The quickstart script](#the-quickstart-script)).

This page runs the bundled Example 1 workload end to end:
[planner-layering-example1.json](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json) has two PromQL queries over
`http_requests_total`, each evaluated every 10 s:

- `sum by (job) (rate(http_requests_total[1m]))`
- `topk by (job) (10, sum_over_time(http_requests_total[1m]))`

A guide to writing your own workload is coming ([Writing a workload](../workload/writing-a-workload.md)).

## Start AsapDB

Build both executables from source (Rust stable, from the repository root):

```sh
cargo build --release -p asapdb-server -p asapdb-cli
```

They land in `target/release/`: `asapdb-cli` plans a workload, and
`asapdb-server` serves the plan. Or run both with Docker, which plans
Example 1 and serves it on port 8088, and skip to [Send sample data](#send-sample-data):

```sh
docker compose -f deployment/docker-compose.yml up --build
```

## Apply the example workload

Plan the workload once. `asapdb-cli` asks ASAPPlanner for the cheapest plan
this backend can run within each query's accuracy target, and writes it:

```sh
target/release/asapdb-cli plan \
  --workload docs/examples/planner-layering-example1.json --out plan.json
```

Serve the plan. The server listens on `0.0.0.0:8088`; queries the plan
does not cover are forwarded to `--prometheus-url`:

```sh
target/release/asapdb-server --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://localhost:9090
```

`--workload` lets the server check each sample's sign against what the
workload declares ([Load data](../load-data.md#sign-checks)).

## Send sample data

The bundled load generator sends 35 s of samples for 20 series of
`http_requests_total`:

```sh
cargo run --release -p asap-examples --example remote_write_load -- \
  127.0.0.1:8088 http_requests_total 0 20 1 35 $(($(date +%s) * 1000)) 1
```

With your own data, point Prometheus `remote_write` at
`http://localhost:8088/api/v1/write`, or use any path in [Load data](../load-data.md).

## Run a query

```sh
curl -sG -i http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'
```

The `x-asap-execution: plan` header says the plan answered it; a query the
plan does not cover carries `x-asap-execution: forwarded`. The first
window each refresh group sees is skipped (it may have started before the
server), and a window closes `--allowed-lateness-ms` (15 s) after a later
sample passes its end, so the first answers arrive at least one window
plus 15 s after samples start; until then the query is forwarded. The answer is a
plain Prometheus response: it carries no error bound. The bound is the
accuracy target the workload set for the query, which the plan meets
([Accuracy targets](../concepts/accuracy-targets.md)).

A range query over the last minute, one step every 10 s (Example 1's plan
keeps about a minute of history):

```sh
curl -sG http://localhost:8088/api/v1/query_range \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s) - 60))" \
  --data-urlencode "end=$(date +%s)" --data-urlencode 'step=10'
```

To use it from Grafana, add `http://localhost:8088` as a Prometheus data
source.

## The quickstart script

From the repository root:

```sh
scripts/quickstart.sh
```

It asks two things first:

- **Build method**: Docker (the default) builds an image named `asapdb`
  from `deployment/Dockerfile`, since no image is published yet (it needs
  Docker's buildx plugin); source builds with `cargo`. On a 56-core
  machine a first build took 6 minutes from source and 15 with Docker
  (base image and apt downloads included); a laptop takes longer.
- **Mode**: standalone (the default) refuses queries the plan does not
  cover (`--no-forward`); drop-in asks for your Prometheus URL, checks that
  it answers, and forwards those queries to it
  ([Two ways to run AsapDB](../two-ways-to-run.md)). With Docker, a
  Prometheus at `localhost` is reached from the container as
  `host.docker.internal` (only the hosts `localhost`, `127.0.0.1` and
  `[::1]` are rewritten), so it must listen on more than `127.0.0.1`. If
  the forwarded query fails, the script says so instead of finishing.

Then it copies the quickstart's example workload, plans it with
`asapdb-cli plan`, starts `asapdb-server`, sends synthetic samples and runs
two queries. For each it prints the answer and who answered: the plan
(`x-asap-execution: plan`), Prometheus (`forwarded`, with the reason in
`x-asap-forward-reason`), or nobody (`refused` in standalone mode). The
plan's first answer comes once its first windows close, within about a
minute of the first sample.

What it does and does not do:

- Asks before each step (`[Y/n]`); `--yes` takes every default, for CI,
  and so never says yes to a question whose default is no.
  `--dry-run` prints the steps and commands without running them.
- Never runs `sudo`. If Docker works only with `sudo`, it stops and says
  how to fix the permissions, or to use `--build source`.
- Sends no telemetry. It does use the network: the build downloads crates
  and git dependencies (source), or the Rust and Debian base images, the
  Dockerfile frontend, apt packages and the crates (Docker); drop-in mode
  queries your Prometheus. Nothing else leaves the machine.
- Checks first: free disk (3 GB for a source build; 8 GB where Docker
  keeps its data), `cmake`, a C++ compiler, `make` and libclang, or
  Docker without `sudo` and its buildx plugin, and that the port is free.
- Writes only in a new directory, `.asapdb-quickstart/` in the repository
  root, and stops if it already exists, so it never overwrites a file (the
  plan, the server's views, the source build's `target/` unless
  `CARGO_TARGET_DIR` is set, and logs in `.asapdb-quickstart/logs/`), plus
  the server it starts. On failure it prints the last 40 lines of the
  failing step's log.
- With Docker, if an image named `asapdb` exists (for example one you
  built following [Installation](installation.md)), asks, defaulting to
  no, whether to rebuild it; otherwise it uses that image and leaves it in
  place. With rootless Docker, it runs the containers as their default
  user; otherwise as you, so the files they write are yours.
- Leaves the server running on `127.0.0.1:8088` when it finishes. Pick
  another port with `--port`; use `--listen-host 0.0.0.0` when a
  Prometheus on another host sends it samples.

Every option:

```sh
scripts/quickstart.sh --help
scripts/quickstart.sh --yes --build source --mode standalone --port 18088
scripts/quickstart.sh --mode drop-in --prometheus-url http://localhost:9090
```

### Remove it

```sh
scripts/quickstart.sh --uninstall
```

It stops only the server the script started (the recorded process, if it
still serves this checkout's plan, or the container carrying this
checkout's label) and removes `.asapdb-quickstart/`, with the source build
in it. It removes the `asapdb` image only if the script built it and the
tag still names that build; one it rebuilt in place of yours only if you
say so; one it found and used, never.
Without `.asapdb-quickstart/` it removes nothing.

Left in place, as `--uninstall` prints for the build method used: after a
source build, the crates it downloaded into `~/.cargo` (about 0.75 GB) and
a `CARGO_TARGET_DIR` you set; after a Docker build, Docker's build cache,
with the Rust and Debian base images, the Dockerfile frontend and cargo's
registry, git and target caches (about 6 GB), which `docker builder prune`
removes.

## Next steps

- See how the engines run the plan:
  `target/release/asapdb-cli parallelism --plan plan.json --format html --out parallelism.html`.
- Watch the server's own measurements on `/metrics` ([Monitoring](../operate/monitoring.md)).
- Run AsapDB in front of Prometheus ([Drop-in quickstart](drop-in-quickstart.md)).
