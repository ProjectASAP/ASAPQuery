#!/usr/bin/env bash
# AsapDB quickstart: build AsapDB, plan the quickstart's example workload,
# serve it, send it synthetic samples and run a query, the steps of
# docs/user-guide/getting-started/quickstart.md (standalone) and
# docs/user-guide/getting-started/drop-in-quickstart.md (drop-in).
#
# Each step asks first. It never runs sudo and sends no telemetry. Network:
# the build downloads crates and git dependencies (cargo), or the Rust and
# Debian base images and their apt packages (docker build); drop-in mode
# queries your Prometheus. Nothing else leaves the machine. It writes only
# in a new directory, ./.asapdb-quickstart/ (repository root), and stops if
# that exists, so it never overwrites a file; plus the server it starts.
# --uninstall removes both.
#
# Portable to bash 3.2 (macOS): no associative arrays, no ${x,,}, no mapfile,
# no `timeout`, and no empty-array expansions under `set -u`.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/quickstart.sh [OPTIONS]

Builds AsapDB, plans the quickstart's example workload, serves it, sends
synthetic samples and runs a query. Each step asks first. It writes only in
a new ./.asapdb-quickstart/ and stops if that exists. Network: the build's
downloads (crates, git dependencies, Docker base images) and, in drop-in
mode, your Prometheus.

Options:
  --build docker|source   How to build AsapDB: a local Docker image named
                          asapdb from deployment/Dockerfile (default), or
                          cargo from this checkout
  --mode standalone|drop-in
                          Standalone (default): AsapDB is the only store and
                          refuses queries the plan does not cover. Drop-in:
                          it forwards them to your Prometheus
  --prometheus-url URL    Drop-in: your Prometheus (asked for if not given)
  --port N                Port asapdb-server listens on (default 8088)
  --listen-host ADDR      Address it listens on (default 127.0.0.1; 0.0.0.0
                          lets a Prometheus on another host remote_write to it)
  --yes                   Answer yes to every question (including rebuilding
                          an existing asapdb image and, with --uninstall,
                          removing it), with the defaults above for anything
                          not given (for CI)
  --dry-run               Print the steps and commands; run nothing
  --uninstall             Stop the server this script started and remove
                          ./.asapdb-quickstart/ (and the asapdb image, after
                          asking)
  -h, --help              Print this help
EOF
}

ROOT=$(cd "$(dirname "$0")/.." && pwd)
STATE="$ROOT/.asapdb-quickstart"
LOGS="$STATE/logs"
STARTED="$STATE/started"
IMAGE=asapdb
CONTAINER=asapdb-quickstart
WORKLOAD_SRC="$ROOT/docs/examples/planner-layering-example1.json"
# A query of the example workload, which the plan answers once its first
# windows close, and one outside it.
PLAN_QUERY='sum by (job) (rate(http_requests_total[1m]))'
OTHER_QUERY='up'
# How long to wait for the plan's first answer: the first window is skipped
# and a window closes 15 s (--allowed-lateness-ms) after it ends.
ANSWER_WAIT_SECONDS=180

BUILD=""
MODE=""
PROMETHEUS_URL=""
PORT=8088
LISTEN_HOST=127.0.0.1
YES=0
DRY_RUN=0
UNINSTALL=0
STEP_NO=0

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

# Value of option $1 given as "$2" (the next argument); fails when missing.
need_value() {
  if [ $# -lt 2 ] || [ -z "$2" ]; then die "$1 needs a value (see --help)"; fi
}

while [ $# -gt 0 ]; do
  case "$1" in
    --build) need_value "$@"; BUILD=$2; shift 2 ;;
    --build=*) BUILD=${1#*=}; shift ;;
    --mode) need_value "$@"; MODE=$2; shift 2 ;;
    --mode=*) MODE=${1#*=}; shift ;;
    --prometheus-url) need_value "$@"; PROMETHEUS_URL=$2; shift 2 ;;
    --prometheus-url=*) PROMETHEUS_URL=${1#*=}; shift ;;
    --port) need_value "$@"; PORT=$2; shift 2 ;;
    --port=*) PORT=${1#*=}; shift ;;
    --listen-host) need_value "$@"; LISTEN_HOST=$2; shift 2 ;;
    --listen-host=*) LISTEN_HOST=${1#*=}; shift ;;
    --yes|-y) YES=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

case "$BUILD" in ""|docker|source) ;; *) die "--build is docker or source, not '$BUILD'" ;; esac
case "$MODE" in ""|standalone|drop-in) ;; *) die "--mode is standalone or drop-in, not '$MODE'" ;; esac
case "$PORT" in ''|*[!0-9]*) die "--port is a number, not '$PORT'" ;; esac
if [ "$PORT" -lt 1 ] || [ "$PORT" -gt 65535 ]; then die "--port $PORT is out of range"; fi

# Address clients use to reach the server.
CLIENT_HOST=$LISTEN_HOST
[ "$LISTEN_HOST" = 0.0.0.0 ] && CLIENT_HOST=127.0.0.1
BASE_URL="http://$CLIENT_HOST:$PORT"

# ask QUESTION DEFAULT(Y|N): returns 0 for yes. --yes and --dry-run answer yes.
ask() {
  local answer hint="[Y/n]"
  [ "$2" = N ] && hint="[y/N]"
  if [ "$YES" = 1 ] || [ "$DRY_RUN" = 1 ]; then
    printf '%s %s yes\n' "$1" "$hint"
    return 0
  fi
  printf '%s %s ' "$1" "$hint"
  read -r answer || die "no answer (stdin closed); rerun with --yes to accept the defaults"
  case "$answer" in
    [Yy]|[Yy][Ee][Ss]) return 0 ;;
    [Nn]|[Nn][Oo]) return 1 ;;
    "") [ "$2" = Y ] ;;
    *) ask "$1" "$2" ;;
  esac
}

# choose QUESTION DEFAULT OTHER: prints the chosen value.
choose() {
  local answer
  if [ "$YES" = 1 ] || [ "$DRY_RUN" = 1 ]; then
    printf '%s\n' "$2"
    return
  fi
  printf '%s [1] %s (default)  [2] %s: ' "$1" "$2" "$3" >&2
  read -r answer || die "no answer (stdin closed); rerun with --yes to accept the defaults"
  case "$answer" in
    ""|1|"$2") printf '%s\n' "$2" ;;
    2|"$3") printf '%s\n' "$3" ;;
    *) choose "$1" "$2" "$3" ;;
  esac
}

print_cmd() {
  printf '  +'
  printf ' %q' "$@"
  printf '\n'
}

# step TITLE: announces a step and asks to run it; declining stops here,
# since every later step needs the earlier ones.
step() {
  STEP_NO=$((STEP_NO + 1))
  printf '\n==> Step %d: %s\n' "$STEP_NO" "$1"
  if ! ask "Run this step?" Y; then
    printf 'Stopped before step %d. Run scripts/quickstart.sh --uninstall to remove what earlier steps made.\n' "$STEP_NO"
    exit 0
  fi
}

fail_with_log() {
  printf 'error: %s\n' "$2" >&2
  if [ -s "$1" ]; then
    printf -- '--- last 40 lines of %s ---\n' "$1" >&2
    tail -n 40 "$1" >&2
    printf -- '---\n' >&2
  fi
  exit 1
}

# run_logged LOG CMD...: runs CMD with its output in $LOGS/LOG.log; on
# failure prints the log's last 40 lines and exits.
run_logged() {
  local log="$LOGS/$1.log"
  shift
  print_cmd "$@"
  [ "$DRY_RUN" = 1 ] && return 0
  printf '  (log: %s)\n' "${log#"$ROOT"/}"
  "$@" >"$log" 2>&1 || fail_with_log "$log" "command failed: $*"
}

# run_live LOG CMD...: run_logged, also showing the output (long builds).
run_live() {
  local log="$LOGS/$1.log"
  shift
  print_cmd "$@"
  [ "$DRY_RUN" = 1 ] && return 0
  printf '  (log: %s)\n' "${log#"$ROOT"/}"
  "$@" 2>&1 | tee "$log" || fail_with_log "$log" "command failed: $*"
}

record() {
  [ "$DRY_RUN" = 1 ] || printf '%s\n' "$1" >>"$STARTED"
}

# The value recorded for KEY in $STARTED (last one wins), or nothing.
recorded() {
  [ -f "$STARTED" ] || return 0
  sed -n "s/^$1=//p" "$STARTED" | tail -n 1
}

# 0 when Docker's daemon answers this user. Stops with how to fix it when the
# daemon refuses this user (it would need sudo), which this script never uses.
docker_usable() {
  local out
  command -v docker >/dev/null 2>&1 || return 1
  if out=$(docker info 2>&1); then
    return 0
  fi
  case "$out" in
    *"permission denied"*|*"Permission denied"*)
      cat >&2 <<'EOF'
error: Docker is installed, but this user cannot reach its daemon without sudo.
This script never runs sudo. Fix the permissions yourself, then rerun:
  - Linux: add your user to the docker group (as an administrator:
    usermod -aG docker <your user>), then log out and back in; or use
    rootless Docker (https://docs.docker.com/engine/security/rootless/).
  - macOS: use Docker Desktop, which needs no sudo.
Or build from source instead: scripts/quickstart.sh --build source
EOF
      exit 1 ;;
  esac
  printf 'Docker is installed but its daemon did not answer:\n%s\n' "$out" | tail -n 5 >&2
  return 1
}

# 0 when nothing listens on $CLIENT_HOST:$PORT (curl: 7 = connection refused).
port_free() {
  local rc=0
  curl -s -o /dev/null --max-time 2 "$BASE_URL/" || rc=$?
  [ "$rc" = 7 ]
}

server_running() {
  local pid container
  pid=$(recorded pid)
  container=$(recorded container)
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then return 0; fi
  if [ -n "$container" ] && command -v docker >/dev/null 2>&1 &&
    [ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null || true)" = true ]; then
    return 0
  fi
  return 1
}

uninstall() {
  local pid container target i
  printf 'Uninstall: stops the server this script started and removes %s\n' "${STATE#"$ROOT"/}/"
  if [ ! -d "$STATE" ] && ! { command -v docker >/dev/null 2>&1 && docker inspect "$CONTAINER" >/dev/null 2>&1; }; then
    printf 'Nothing to stop or remove: %s does not exist.\n' "${STATE#"$ROOT"/}/"
  elif ask "Stop the server and remove ${STATE#"$ROOT"/}/?" Y; then
    pid=$(recorded pid)
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      case "$(ps -p "$pid" -o comm= 2>/dev/null)" in
        *asapdb-server*)
          print_cmd kill "$pid"
          if [ "$DRY_RUN" = 0 ]; then
            kill "$pid"
            # asapdb-server syncs its views for up to --shutdown-timeout-seconds (20).
            i=0
            while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 30 ]; do sleep 1; i=$((i + 1)); done
            if kill -0 "$pid" 2>/dev/null; then print_cmd kill -9 "$pid"; kill -9 "$pid"; fi
          fi ;;
        *) printf 'Process %s is no longer asapdb-server; left alone.\n' "$pid" ;;
      esac
    fi
    container=$(recorded container)
    [ -n "$container" ] || container=$CONTAINER
    if command -v docker >/dev/null 2>&1 && docker inspect "$container" >/dev/null 2>&1; then
      print_cmd docker rm -f "$container"
      [ "$DRY_RUN" = 1 ] || docker rm -f "$container" >/dev/null
    fi
    target=$(recorded user_target_dir)
    [ -z "$target" ] || printf 'Kept your CARGO_TARGET_DIR %s.\n' "$target"
    print_cmd rm -rf "$STATE"
    [ "$DRY_RUN" = 1 ] || rm -rf "$STATE"
  fi
  if command -v docker >/dev/null 2>&1 && docker image inspect "$IMAGE" >/dev/null 2>&1; then
    if ask "Also remove the local Docker image '$IMAGE'?" N; then
      print_cmd docker image rm "$IMAGE"
      [ "$DRY_RUN" = 1 ] || docker image rm "$IMAGE" >/dev/null
    fi
  fi
  printf 'Uninstall done.\n'
}

if [ "$UNINSTALL" = 1 ]; then
  uninstall
  exit 0
fi

# --- Questions -------------------------------------------------------------

printf 'AsapDB quickstart (repository: %s)\n' "$ROOT"
[ "$DRY_RUN" = 1 ] && printf 'Dry run: printing the steps; nothing is run.\n'
[ -n "$BUILD" ] || BUILD=$(choose "Build method:" docker source)
[ -n "$MODE" ] || MODE=$(choose "Mode:" standalone drop-in)
if [ "$MODE" = drop-in ] && [ -z "$PROMETHEUS_URL" ]; then
  if [ "$YES" = 1 ] || [ "$DRY_RUN" = 1 ]; then
    PROMETHEUS_URL=http://localhost:9090
  else
    printf 'Prometheus URL [http://localhost:9090]: '
    read -r PROMETHEUS_URL || die "no answer (stdin closed); pass --prometheus-url"
    [ -n "$PROMETHEUS_URL" ] || PROMETHEUS_URL=http://localhost:9090
  fi
fi
PROMETHEUS_URL=${PROMETHEUS_URL%/}
printf 'Build: %s. Mode: %s.%s Server: %s\n' "$BUILD" "$MODE" \
  "$([ "$MODE" = drop-in ] && printf ' Prometheus: %s.' "$PROMETHEUS_URL")" "$BASE_URL"

# --- Read-only checks ------------------------------------------------------

if [ "$DRY_RUN" = 0 ]; then
  command -v curl >/dev/null 2>&1 || die "curl is needed to send queries; install it and rerun"
  if server_running; then
    die "a server this script started is still running; run scripts/quickstart.sh --uninstall first"
  fi
  if [ -e "$STATE" ]; then
    die "${STATE#"$ROOT"/}/ exists from an earlier run, and this script never overwrites files; run scripts/quickstart.sh --uninstall first"
  fi
  if [ "$BUILD" = docker ]; then
    docker_usable || die "Docker is not usable. Start it, or build from source: scripts/quickstart.sh --build source"
    # deployment/Dockerfile uses BuildKit cache mounts, which need buildx.
    docker buildx version >/dev/null 2>&1 ||
      die "Docker's buildx plugin is missing, and deployment/Dockerfile needs BuildKit. Install it (https://docs.docker.com/go/buildx/), or build from source: scripts/quickstart.sh --build source"
    if docker inspect "$CONTAINER" >/dev/null 2>&1; then
      die "a container named $CONTAINER exists; run scripts/quickstart.sh --uninstall first"
    fi
  else
    command -v cargo >/dev/null 2>&1 || die "cargo is not installed (https://rustup.rs), or use --build docker"
    command -v cmake >/dev/null 2>&1 || die "cmake is needed to build from source (see docs/user-guide/getting-started/installation.md)"
    command -v c++ >/dev/null 2>&1 || command -v g++ >/dev/null 2>&1 || command -v clang++ >/dev/null 2>&1 ||
      die "a C++ compiler is needed to build from source (see docs/user-guide/getting-started/installation.md)"
  fi
  port_free || die "port $PORT on $CLIENT_HOST is in use; pick another with --port"
  if [ "$MODE" = drop-in ]; then
    buildinfo=$(curl -fsS --max-time 5 "$PROMETHEUS_URL/api/v1/status/buildinfo" 2>&1) ||
      die "Prometheus at $PROMETHEUS_URL did not answer /api/v1/status/buildinfo: $buildinfo"
    case "$buildinfo" in
      *'"status":"success"'*) printf 'Prometheus answers: %s\n' "$(printf '%s' "$buildinfo" | grep -o '"version":"[^"]*"' || true)" ;;
      *) die "$PROMETHEUS_URL/api/v1/status/buildinfo is not a Prometheus answer: $buildinfo" ;;
    esac
  fi
  mkdir "$STATE" "$LOGS"
fi

# Server flags for the mode (the two ways to run in two-ways-to-run.md).
forward_flag() {
  if [ "$MODE" = standalone ]; then
    printf '%s\n' --no-forward
  else
    printf '%s\n' "--prometheus-url=$1"
  fi
}

# --- Build -----------------------------------------------------------------

if [ "$BUILD" = docker ]; then
  step "Build the Docker image '$IMAGE' from deployment/Dockerfile (a release build; takes minutes; downloads base images and crates)"
  if [ "$DRY_RUN" = 0 ] && docker image inspect "$IMAGE" >/dev/null 2>&1 &&
    ! ask "An image named '$IMAGE' exists. Rebuild it from this checkout, replacing it? (no: use it as is)" N; then
    printf '  using the existing image %s\n' "$IMAGE"
  else
    # BuildKit: the Dockerfile uses cache mounts.
    run_live build env DOCKER_BUILDKIT=1 docker build -f "$ROOT/deployment/Dockerfile" -t "$IMAGE" "$ROOT"
    record image=built
  fi
else
  if [ -n "${CARGO_TARGET_DIR:-}" ]; then
    record "user_target_dir=$CARGO_TARGET_DIR"
  else
    CARGO_TARGET_DIR="$STATE/target"
  fi
  export CARGO_TARGET_DIR
  BIN="$CARGO_TARGET_DIR/release"
  step "Build asapdb-server, asapdb-cli and the load generator with cargo (a release build into ${CARGO_TARGET_DIR#"$ROOT"/}; takes minutes; downloads crates and git dependencies)"
  # One cargo run: built separately, the load generator's dependency
  # features differ and cargo compiles most of the workspace a second time.
  (cd "$ROOT" && run_live build cargo build --release --locked \
    -p asapdb-server -p asapdb-cli -p asap-examples --bins --example remote_write_load)
fi

# --- Plan ------------------------------------------------------------------

step "Write the example workload and plan it with asapdb-cli plan"
print_cmd cp "$WORKLOAD_SRC" "$STATE/workload.json"
[ "$DRY_RUN" = 1 ] || cp "$WORKLOAD_SRC" "$STATE/workload.json"
if [ "$BUILD" = docker ]; then
  # Run as this user so the files it writes in the mounted directory are yours.
  run_logged plan docker run --rm --user "$(id -u):$(id -g)" -v "$STATE:/work" "$IMAGE" \
    asapdb-cli plan --workload /work/workload.json --out /work/plan.json
else
  run_logged plan "$BIN/asapdb-cli" plan --workload "$STATE/workload.json" --out "$STATE/plan.json"
fi

# --- Serve -----------------------------------------------------------------

step "Start asapdb-server on $LISTEN_HOST:$PORT ($MODE)"
if [ "$BUILD" = docker ]; then
  # A Prometheus on this host is host.docker.internal inside the container.
  container_prometheus=$PROMETHEUS_URL
  case "$PROMETHEUS_URL" in
    http://localhost*) container_prometheus="http://host.docker.internal${PROMETHEUS_URL#http://localhost}" ;;
    http://127.0.0.1*) container_prometheus="http://host.docker.internal${PROMETHEUS_URL#http://127.0.0.1}" ;;
  esac
  run_logged server-start docker run -d --name "$CONTAINER" --user "$(id -u):$(id -g)" \
    -p "$LISTEN_HOST:$PORT:8088" --add-host=host.docker.internal:host-gateway \
    -v "$STATE:/work" "$IMAGE" \
    asapdb-server --plan /work/plan.json --workload /work/workload.json \
    --listen 0.0.0.0:8088 --view-dir /work/views "$(forward_flag "$container_prometheus")"
  record "container=$CONTAINER"
else
  print_cmd "$BIN/asapdb-server" --plan "$STATE/plan.json" --workload "$STATE/workload.json" \
    --listen "$LISTEN_HOST:$PORT" --view-dir "$STATE/views" "$(forward_flag "$PROMETHEUS_URL")"
  if [ "$DRY_RUN" = 0 ]; then
    # In the background, so it keeps serving after this script ends.
    nohup "$BIN/asapdb-server" --plan "$STATE/plan.json" --workload "$STATE/workload.json" \
      --listen "$LISTEN_HOST:$PORT" --view-dir "$STATE/views" "$(forward_flag "$PROMETHEUS_URL")" \
      >"$LOGS/server.log" 2>&1 </dev/null &
    record "pid=$!"
  fi
fi

server_log() {
  if [ "$BUILD" = docker ]; then
    docker logs "$CONTAINER" >"$LOGS/server.log" 2>&1 || true
  fi
  printf '%s\n' "$LOGS/server.log"
}

if [ "$DRY_RUN" = 0 ]; then
  printf '  waiting for %s/api/v1/status/asap' "$BASE_URL"
  i=0
  until curl -fs -o /dev/null --max-time 2 "$BASE_URL/api/v1/status/asap"; do
    server_running || { printf '\n'; fail_with_log "$(server_log)" "asapdb-server exited"; }
    i=$((i + 1))
    [ "$i" -lt 60 ] || { printf '\n'; fail_with_log "$(server_log)" "asapdb-server did not answer within 60 s"; }
    printf '.'
    sleep 1
  done
  printf ' up\n'
fi

# --- Send samples ----------------------------------------------------------

if [ "$BUILD" = docker ]; then
  step "Send 60 s of samples for 20 series of http_requests_total (asapdb-cli import)"
  # The image has no load generator: write the same series (instance iN,
  # job job(N%16), counters) as a CSV covering the last 60 s, and import it
  # with the image's asapdb-cli.
  now_ms=$(($(date +%s) * 1000))
  print_cmd awk '...' ">" "$STATE/samples.csv"
  if [ "$DRY_RUN" = 0 ]; then
    awk -v now="$now_ms" 'BEGIN {
      print "ts,instance,job,value"
      for (t = 0; t < 60; t++)
        for (i = 0; i < 20; i++)
          printf "%d,i%d,job%d,%d\n", now - (59 - t) * 1000, i, i % 16, t * 1001 + i
    }' >"$STATE/samples.csv"
  fi
  run_logged load docker exec "$CONTAINER" asapdb-cli import --server http://127.0.0.1:8088 \
    --ingest-file /work/samples.csv --ingest-metric-name http_requests_total \
    --ingest-value-col value --ingest-label-cols instance,job --ingest-timestamp-col ts
else
  step "Send 35 s of samples for 20 series of http_requests_total (the quickstart's load generator)"
  run_logged load "$BIN/examples/remote_write_load" \
    "$CLIENT_HOST:$PORT" http_requests_total 0 20 1 35 "$(($(date +%s) * 1000))" 1
fi
[ "$DRY_RUN" = 1 ] || sed 's/^/  /' "$LOGS/load.log" | tail -n 3

# --- Query -----------------------------------------------------------------

HEADERS="$STATE/last-query.headers"
BODY="$STATE/last-query.json"

# query EXPR: runs an instant query; sets EXECUTION and REASON from the
# x-asap-execution and x-asap-forward-reason headers.
query() {
  curl -sG -D "$HEADERS" -o "$BODY" --max-time 30 "$BASE_URL/api/v1/query" \
    --data-urlencode "query=$1" || true
  EXECUTION=$(sed -n 's/^[Xx]-[Aa]sap-[Ee]xecution: *//p' "$HEADERS" | tr -d '\r')
  REASON=$(sed -n 's/^[Xx]-[Aa]sap-[Ff]orward-[Rr]eason: *//p' "$HEADERS" | tr -d '\r')
}

show_answer() {
  printf 'Query: %s\n' "$1"
  printf 'Answered by: %s' "${EXECUTION:-none}"
  case "$EXECUTION" in
    plan) printf ' (the plan; x-asap-execution: plan)\n' ;;
    forwarded) printf ' (Prometheus; x-asap-execution: forwarded%s)\n' "${REASON:+, x-asap-forward-reason: $REASON}" ;;
    refused) printf ' (not answered: the plan does not cover it and --no-forward is set%s)\n' "${REASON:+; reason: $REASON}" ;;
    *) printf '\n' ;;
  esac
  printf 'Answer:\n'
  # One series per line.
  awk '{ gsub(/\},\{"metric"/, "},\n{\"metric\""); print }' "$BODY" | sed 's/^/  /'
  printf '\n'
}

step "Run a query of the workload, and one outside it"
print_cmd curl -sG -i "$BASE_URL/api/v1/query" --data-urlencode "query=$PLAN_QUERY"
print_cmd curl -sG -i "$BASE_URL/api/v1/query" --data-urlencode "query=$OTHER_QUERY"
if [ "$DRY_RUN" = 0 ]; then
  # Until its first windows close the plan does not answer: the query is
  # refused (standalone) or forwarded (drop-in).
  printf '  waiting for the plan to answer (up to %d s; the first window is skipped and a window closes 15 s after it ends)' "$ANSWER_WAIT_SECONDS"
  waited=0
  while :; do
    query "$PLAN_QUERY"
    [ "$EXECUTION" = plan ] && grep -q '"status":"success"' "$BODY" && break
    server_running || { printf '\n'; fail_with_log "$(server_log)" "asapdb-server exited"; }
    [ "$waited" -lt "$ANSWER_WAIT_SECONDS" ] ||
      { printf '\n'; fail_with_log "$(server_log)" "the plan did not answer within $ANSWER_WAIT_SECONDS s (last: ${EXECUTION:-no answer} $REASON)"; }
    printf '.'
    sleep 5
    waited=$((waited + 5))
  done
  printf '\n\n'
  show_answer "$PLAN_QUERY"
  query "$OTHER_QUERY"
  show_answer "$OTHER_QUERY"
fi

# --- Done ------------------------------------------------------------------

if [ "$DRY_RUN" = 1 ]; then
  printf '\n==> Dry run done: nothing was run.\n'
  exit 0
fi

printf '==> Done. AsapDB is serving the example plan on %s.\n' "$BASE_URL"
printf "  Query it:     curl -sG -i %s/api/v1/query --data-urlencode 'query=%s'\n" "$BASE_URL" "$PLAN_QUERY"
printf '  Grafana:      add %s as a Prometheus data source\n' "$BASE_URL"
if [ "$MODE" = drop-in ]; then
  printf '  Copy your stream to it: in prometheus.yml, remote_write: [{url: http://<this host>:%s/api/v1/write}]\n' "$PORT"
  printf '    (start with --listen-host 0.0.0.0 when Prometheus runs elsewhere)\n'
fi
printf '  Files and logs: %s/\n' "${STATE#"$ROOT"/}"
printf '  Stop and remove it: scripts/quickstart.sh --uninstall\n'
