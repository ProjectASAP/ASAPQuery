#!/usr/bin/env bash
# AsapDB quickstart: build AsapDB, plan the quickstart's example workload,
# serve it, send it synthetic samples and run a query, the steps of
# docs/user-guide/getting-started/quickstart.md (standalone) and
# docs/user-guide/getting-started/drop-in-quickstart.md (drop-in).
#
# Each step asks first. It never runs sudo and sends no telemetry. Network:
# the build downloads crates and git dependencies (cargo), or the Rust and
# Debian base images, the Dockerfile frontend and apt packages (docker
# build); drop-in mode queries your Prometheus. Nothing else leaves the
# machine. It writes only in a new directory, ./.asapdb-quickstart/
# (repository root), and stops if that exists, so it never overwrites a
# file; plus the server it starts and, with Docker, the asapdb image.
# --uninstall removes those. It leaves the build's downloads: after a source
# build, crates in ~/.cargo (about 0.75 GB); after a Docker build, Docker's
# build cache, with the base images, the Dockerfile frontend and cargo's
# registry, git and target cache mounts (about 6 GB; `docker builder prune`
# removes it).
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
mode, your Prometheus. --uninstall leaves the build's caches: ~/.cargo
(source, about 0.75 GB) or Docker's build cache (about 6 GB).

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
  --yes                   Take the default answer of every question (yes,
                          except never rebuilding or removing an asapdb image
                          this script did not build), with the defaults above
                          for anything not given (for CI)
  --dry-run               Print the steps and commands; run nothing
  --uninstall             Stop the server this script started and remove
                          ./.asapdb-quickstart/ and the asapdb image if this
                          script built it
  -h, --help              Print this help
EOF
}

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
if [ ! -f "$ROOT/Cargo.toml" ] || [ ! -f "$ROOT/deployment/Dockerfile" ]; then
  printf 'error: %s is not an ASAPQuery checkout\n' "$ROOT" >&2
  exit 1
fi
STATE="$ROOT/.asapdb-quickstart"
LOGS="$STATE/logs"
STARTED="$STATE/started"
IMAGE=asapdb
CONTAINER=asapdb-quickstart
# Set on the container, so --uninstall removes only one this checkout's
# script started.
LABEL="asapdb-quickstart.state=$STATE"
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
# Docker: run the containers as you (cleared for rootless Docker).
USER_FLAG="--user=$(id -u):$(id -g)"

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

# ask QUESTION DEFAULT(Y|N): returns 0 for yes. --yes and --dry-run take the
# default, so they never say yes to a question whose default is no.
ask() {
  local answer hint="[Y/n]"
  [ "$2" = N ] && hint="[y/N]"
  if [ "$YES" = 1 ] || [ "$DRY_RUN" = 1 ]; then
    if [ "$2" = Y ]; then printf '%s %s yes\n' "$1" "$hint"; return 0; fi
    printf '%s %s no\n' "$1" "$hint"
    return 1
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

# need_free_gb DIR GB WHAT: stops unless DIR's file system has GB free.
need_free_gb() {
  local free_kb
  free_kb=$(df -Pk "$1" 2>/dev/null | awk 'NR == 2 { print $4 }')
  case "$free_kb" in ''|*[!0-9]*) printf 'note: could not read the free space of %s\n' "$1"; return 0 ;; esac
  if [ "$free_kb" -lt $(($2 * 1024 * 1024)) ]; then
    die "$((free_kb / 1024 / 1024)) GB free in $1, but $3 needs about $2 GB"
  fi
}

# 0 when libclang is installed where clang-sys looks for it by default.
libclang_found() {
  local f
  [ -n "${LIBCLANG_PATH:-}" ] && return 0
  if [ "$(uname -s)" = Darwin ]; then
    xcode-select -p >/dev/null 2>&1
    return
  fi
  command -v llvm-config >/dev/null 2>&1 && return 0
  for f in /usr/lib/libclang* /usr/lib64/libclang* /usr/lib/*/libclang* /usr/lib/llvm-*/lib/libclang*; do
    [ -e "$f" ] && return 0
  done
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
    [ "$(docker container inspect -f '{{.State.Running}}' "$container" 2>/dev/null || true)" = true ]; then
    return 0
  fi
  return 1
}

# leftovers BUILD: what the build of that method leaves, which uninstall keeps.
leftovers() {
  case "$1" in
    source) printf 'Left in place: the crates the build downloaded to ~/.cargo (about 0.75 GB).\n' ;;
    docker) printf "Left in place: Docker's build cache, with the rust and debian base images, the\nDockerfile frontend and cargo's registry, git and target caches (about 6 GB;\ndocker builder prune removes it).\n" ;;
  esac
}

# 0 when PID is the asapdb-server this checkout's script started.
our_server_pid() {
  case "$(ps -p "$1" -o comm= 2>/dev/null)" in *asapdb-server*) ;; *) return 1 ;; esac
  case "$(ps -p "$1" -o args= 2>/dev/null)" in *"$STATE/plan.json"*) return 0 ;; esac
  return 1
}

uninstall() {
  local pid container image image_id target build i
  if [ ! -d "$STATE" ]; then
    printf 'Nothing to remove: %s does not exist, so this script started nothing here.\n' "${STATE#"$ROOT"/}/"
    return 0
  fi
  printf 'Uninstall: stops the server this script started and removes %s\n' "${STATE#"$ROOT"/}/"
  ask "Stop the server and remove ${STATE#"$ROOT"/}/?" Y || return 0
  # Read what was started before removing the record.
  pid=$(recorded pid)
  container=$(recorded container)
  image=$(recorded image)
  image_id=$(recorded image_id)
  target=$(recorded user_target_dir)
  build=$(recorded build)
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    if our_server_pid "$pid"; then
      print_cmd kill "$pid"
      if [ "$DRY_RUN" = 0 ]; then
        # It may exit between the check and the kill.
        kill "$pid" 2>/dev/null || true
        # asapdb-server syncs its views for up to --shutdown-timeout-seconds (20).
        i=0
        while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 30 ]; do sleep 1; i=$((i + 1)); done
        if our_server_pid "$pid"; then
          print_cmd kill -9 "$pid"
          kill -9 "$pid" 2>/dev/null || true
        fi
      fi
    else
      printf 'Process %s is not the asapdb-server this script started; left alone.\n' "$pid"
    fi
  fi
  # The container is removed when it carries this checkout's label, recorded
  # or not (a `docker run` that failed after creating it records nothing).
  [ -n "$container" ] || container=$CONTAINER
  if command -v docker >/dev/null 2>&1 &&
    [ "$(docker container inspect -f '{{index .Config.Labels "asapdb-quickstart.state"}}' "$container" 2>/dev/null || true)" = "$STATE" ]; then
    print_cmd docker rm -f "$container"
    [ "$DRY_RUN" = 1 ] || docker rm -f "$container" >/dev/null || printf 'Could not remove container %s.\n' "$container"
  fi
  print_cmd rm -rf "$STATE"
  [ "$DRY_RUN" = 1 ] || rm -rf "$STATE"
  [ -z "$target" ] || printf 'Kept your CARGO_TARGET_DIR %s.\n' "$target"
  # Only while the tag still names the image this script built: a later
  # `docker build -t asapdb` of yours is kept.
  if [ -n "$image" ] && [ -n "$image_id" ] && command -v docker >/dev/null 2>&1 &&
    [ "$(docker image inspect -f '{{.Id}}' "$IMAGE" 2>/dev/null || true)" = "$image_id" ]; then
    # An image this script built is removed by default; one it rebuilt in
    # place of yours only when you say so.
    if [ "$image" = built ] && ask "Remove the Docker image '$IMAGE' this script built?" Y ||
      { [ "$image" = replaced ] && ask "Remove the Docker image '$IMAGE' (rebuilt by this script in place of yours)?" N; }; then
      print_cmd docker image rm "$IMAGE"
      [ "$DRY_RUN" = 1 ] || docker image rm "$IMAGE" >/dev/null ||
        printf 'Could not remove the image %s (a container may still use it).\n' "$IMAGE"
    fi
  fi
  leftovers "$build"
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
    if docker container inspect "$CONTAINER" >/dev/null 2>&1; then
      die "a container named $CONTAINER exists, which this script did not start from this checkout's state; remove it (docker rm -f $CONTAINER) or rename it"
    fi
    # Rootless Docker maps the container's root to you; elsewhere run as you
    # so the files written in the mounted directory are yours.
    case "$(docker info --format '{{.SecurityOptions}}' 2>/dev/null)" in
      *rootless*) USER_FLAG="" ;;
      *) USER_FLAG="--user=$(id -u):$(id -g)" ;;
    esac
    docker_root=$(docker info --format '{{.DockerRootDir}}' 2>/dev/null || true)
    if [ -n "$docker_root" ] && [ -d "$docker_root" ]; then
      need_free_gb "$docker_root" 8 "the Docker build (base images, build cache, image)"
    else
      printf "note: Docker's data directory is not on this host's file system (Docker Desktop's VM?); its free space was not checked (the build needs about 8 GB)\n"
    fi
  else
    command -v cargo >/dev/null 2>&1 || die "cargo is not installed (https://rustup.rs), or use --build docker"
    command -v cmake >/dev/null 2>&1 || die "cmake is needed to build from source (see docs/user-guide/getting-started/installation.md)"
    command -v c++ >/dev/null 2>&1 || command -v g++ >/dev/null 2>&1 || command -v clang++ >/dev/null 2>&1 ||
      die "a C++ compiler is needed to build from source (see docs/user-guide/getting-started/installation.md)"
    command -v make >/dev/null 2>&1 || die "make is needed to build from source (see docs/user-guide/getting-started/installation.md)"
    libclang_found || printf 'warning: libclang was not found (the build needs it for its HiGHS bindings; set LIBCLANG_PATH if it is installed elsewhere)\n'
    need_free_gb "$ROOT" 3 "the release build"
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
  record "build=$BUILD"
fi

# container_url URL: URL as the container reaches it. A loopback host
# (localhost, 127.0.0.1 or [::1], exactly) is this host, which the container
# reaches as host.docker.internal; any other host is kept as given.
container_url() {
  local scheme rest hostport path host port
  case "$1" in *://*) ;; *) printf '%s\n' "$1"; return ;; esac
  scheme=${1%%://*}
  rest=${1#*://}
  hostport=${rest%%/*}
  path=${rest#"$hostport"}
  case "$hostport" in
    \[*\]*) host="${hostport%%]*}]"; port=${hostport#"$host"} ;;
    *:*) host=${hostport%%:*}; port=":${hostport#*:}" ;;
    *) host=$hostport; port="" ;;
  esac
  case "$host" in
    localhost|127.0.0.1|"[::1]") host=host.docker.internal ;;
  esac
  printf '%s://%s%s%s\n' "$scheme" "$host" "$port" "$path"
}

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
  image_record=built
  if [ "$DRY_RUN" = 0 ] && docker image inspect "$IMAGE" >/dev/null 2>&1; then
    image_record=replaced
  fi
  if [ "$image_record" = replaced ] &&
    ! ask "An image named '$IMAGE' exists. Rebuild it from this checkout, replacing it? (no: use it as is)" N; then
    printf '  using the existing image %s, which --uninstall keeps\n' "$IMAGE"
  else
    # BuildKit: the Dockerfile uses cache mounts.
    run_live build env DOCKER_BUILDKIT=1 docker build -f "$ROOT/deployment/Dockerfile" -t "$IMAGE" "$ROOT"
    record "image=$image_record"
    [ "$DRY_RUN" = 1 ] || record "image_id=$(docker image inspect -f '{{.Id}}' "$IMAGE")"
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
  run_logged plan docker run --rm ${USER_FLAG:+"$USER_FLAG"} -v "$STATE:/work" "$IMAGE" \
    asapdb-cli plan --workload /work/workload.json --out /work/plan.json
else
  run_logged plan "$BIN/asapdb-cli" plan --workload "$STATE/workload.json" --out "$STATE/plan.json"
fi

# --- Serve -----------------------------------------------------------------

step "Start asapdb-server on $LISTEN_HOST:$PORT ($MODE)"
if [ "$BUILD" = docker ]; then
  container_prometheus=$(container_url "$PROMETHEUS_URL")
  # Recorded first: `docker run` may create the container and then fail.
  record "container=$CONTAINER"
  run_logged server-start docker run -d --name "$CONTAINER" --label "$LABEL" ${USER_FLAG:+"$USER_FLAG"} \
    -p "$LISTEN_HOST:$PORT:8088" --add-host=host.docker.internal:host-gateway \
    -v "$STATE:/work" "$IMAGE" \
    asapdb-server --plan /work/plan.json --workload /work/workload.json \
    --listen 0.0.0.0:8088 --view-dir /work/views "$(forward_flag "$container_prometheus")"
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

# From here a server runs: if the script stops early, say how to stop it.
DONE=0
on_exit() {
  if [ "$DONE" = 0 ] && [ "$DRY_RUN" = 0 ]; then
    printf '\nThe quickstart stopped early; its server may still run. Stop it and remove its files: scripts/quickstart.sh --uninstall\n' >&2
  fi
}
trap on_exit EXIT
trap 'exit 130' INT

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
  : >"$HEADERS"
  : >"$BODY"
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
  if [ "$MODE" = drop-in ] && { [ "$EXECUTION" != forwarded ] || ! grep -q '"status":"success"' "$BODY"; }; then
    hint=""
    [ "$BUILD" = docker ] && hint=" The container reaches it as $(container_url "$PROMETHEUS_URL"): a Prometheus that listens only on 127.0.0.1 cannot be reached from a container; make it listen on 0.0.0.0 (--web.listen-address) or pass a --prometheus-url the container can reach."
    fail_with_log "$(server_log)" "Prometheus did not answer the forwarded query '$OTHER_QUERY'.$hint"
  fi
fi

# --- Done ------------------------------------------------------------------

if [ "$DRY_RUN" = 1 ]; then
  printf '\n==> Dry run done: nothing was run.\n'
  exit 0
fi

DONE=1
printf '==> Done. AsapDB is serving the example plan on %s.\n' "$BASE_URL"
printf "  Query it:     curl -sG -i %s/api/v1/query --data-urlencode 'query=%s'\n" "$BASE_URL" "$PLAN_QUERY"
printf '  Grafana:      add %s as a Prometheus data source\n' "$BASE_URL"
if [ "$MODE" = drop-in ]; then
  printf '  Copy your stream to it: in prometheus.yml, remote_write: [{url: http://<this host>:%s/api/v1/write}]\n' "$PORT"
  printf '    (start with --listen-host 0.0.0.0 when Prometheus runs elsewhere)\n'
fi
printf '  Files and logs: %s/\n' "${STATE#"$ROOT"/}"
printf '  Stop and remove it: scripts/quickstart.sh --uninstall\n'
