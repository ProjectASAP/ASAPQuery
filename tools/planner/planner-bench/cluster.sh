#!/usr/bin/env bash
# usage: cluster.sh <command> --hosts <h0,h1,...> --remote-dir <dir> [options]
#
# commands and the options each needs besides --hosts and --remote-dir:
#   deploy  --bench-dir <dir> --shards <n> [--probe-dir <dir>]
#           copy planner_bench, the capabilities file, runner.py and each
#           node's shard (with only its workloads) to <remote-dir> on every
#           host. With --probe-dir, the nodes running shard 0 get the probe
#           jobs too.
#   launch  --shards <n> --runner-args "<runner.py limits>"
#           start the runner detached (setsid nohup) on every host; it keeps
#           running after this shell and SSH session end. A node deployed with
#           probe jobs runs them first.
#   status  results so far per node, by outcome.
#   collect --bench-dir <dir> --shards <n>
#           pull every node's results.jsonl, probe_results.jsonl and
#           runner.log into <bench-dir>/results/node<i>_*, and its plans into
#           <bench-dir>/plans/pruning_{on,off}/.
#   stop    kill the runner and any planner_bench on every host.
#
# Node i is the i-th host of --hosts (an ssh target, e.g. user@host). It runs
# shard i % shards, with search-space pruning on for i < shards and off
# otherwise: with 2 * shards hosts every job runs once per setting. The
# number of hosts must be a multiple of --shards.
#
# --runner-args is passed to runner.py as is, e.g. "--workers 3 --mem-gb 3
# --solo-mem-gb 10" for 8-core, 11 GB nodes; see runner.py for the limits.
#
# PLANNER_BENCH_BIN overrides the binary (default: this repo's release build).
set -euo pipefail

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//' >&2; exit 2; }
die() { echo "cluster.sh: $*" >&2; exit 2; }

[[ $# -ge 1 ]] || usage
cmd=$1
shift
hosts_csv="" remote="" shards="" bench="" probe="" runner_args=""
while [[ $# -gt 0 ]]; do
  [[ $# -ge 2 ]] || die "$1 needs a value"
  case $1 in
    --hosts) hosts_csv=$2 ;;
    --remote-dir) remote=$2 ;;
    --shards) shards=$2 ;;
    --bench-dir) bench=$2 ;;
    --probe-dir) probe=$2 ;;
    --runner-args) runner_args=$2 ;;
    *) die "unknown option $1" ;;
  esac
  shift 2
done

# need <flag>...: fail unless each flag was given.
need() {
  local f v
  for f in "$@"; do
    case $f in
      hosts) v=$hosts_csv ;; remote-dir) v=$remote ;; shards) v=$shards ;;
      bench-dir) v=$bench ;; runner-args) v=$runner_args ;;
    esac
    [[ -n $v ]] || die "$cmd needs --$f"
  done
}
need hosts remote-dir
IFS=, read -r -a hosts <<< "$hosts_csv"
nodes=${#hosts[@]}
case $cmd in
  deploy) need bench-dir shards ;;
  launch) need shards runner-args ;;
  collect) need bench-dir shards ;;
  status | stop) ;;
  *) die "unknown command $cmd" ;;
esac
if [[ -n $shards ]]; then
  [[ $shards =~ ^[1-9][0-9]*$ ]] || die "--shards must be a positive integer"
  (( nodes % shards == 0 )) || die "$nodes hosts is not a multiple of --shards $shards"
fi

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
bin=${PLANNER_BENCH_BIN:-$repo/target/release/planner_bench}
host() { echo "${hosts[$1]}"; }
pruning() { if (( $1 < shards )); then echo on; else echo off; fi; }
ssh_() { ssh -o StrictHostKeyChecking=no -o BatchMode=yes "$@"; }

case $cmd in
deploy)
  for ((i = 0; i < nodes; i++)); do
    stage=$(mktemp -d)
    mkdir -p "$stage/workloads" "$stage/catalogs"
    cp "$bin" "$here/runner.py" "$repo/tools/planner/dag-viewer/deployment-capabilities/every-summary-family.json" "$stage/"
    cp "$bench/shard$((i % shards)).jsonl" "$stage/shard.jsonl"
    python3 - "$bench" "$stage" "$stage/shard.jsonl" <<'EOF'
import json, shutil, sys
src, dst, shard = sys.argv[1:]
for line in open(shard):
    j = json.loads(line)["id"]
    shutil.copy(f"{src}/workloads/{j}.json", f"{dst}/workloads/")
    shutil.copy(f"{src}/catalogs/{j}.json", f"{dst}/catalogs/")
EOF
    if [[ $((i % shards)) == 0 && -n $probe ]]; then
      cp "$probe/shard0.jsonl" "$stage/probe.jsonl"
      cp "$probe"/workloads/* "$stage/workloads/"
      cp "$probe"/catalogs/* "$stage/catalogs/"
    fi
    ssh_ "$(host $i)" "mkdir -p $remote && python3 --version"
    tar -C "$stage" -czf - . | ssh_ "$(host $i)" "tar -C $remote -xzf -"
    echo "node$i ($(host $i)) deployed: shard $((i % shards)), pruning $(pruning $i), $(wc -l < "$stage/shard.jsonl") jobs"
    rm -rf "$stage"
  done
  ;;
launch)
  for ((i = 0; i < nodes; i++)); do
    ssh_ "$(host $i)" "cd $remote && if pgrep -f '^python3 runner.py' >/dev/null; then echo 'node$i: already running'; exit 0; fi; \
      setsid nohup bash -c '[ -f probe.jsonl ] && python3 runner.py $remote probe.jsonl probe_results.jsonl $runner_args --pruning $(pruning $i); \
      python3 runner.py $remote shard.jsonl results.jsonl $runner_args --pruning $(pruning $i)' > runner.log 2>&1 < /dev/null & echo node$i launched, pruning $(pruning $i)"
  done
  ;;
status)
  for ((i = 0; i < nodes; i++)); do
    echo "== node$i ($(host $i))"
    ssh_ "$(host $i)" "cd $remote && uptime && free -g | sed -n 2p && wc -l < shard.jsonl && \
      for f in probe_results.jsonl results.jsonl; do [ -f \$f ] && echo \$f && python3 -c \"
import json,collections,sys
print(dict(collections.Counter(json.loads(l)['outcome'] for l in open(sys.argv[1]))))\" \$f; done; tail -2 runner.log" || true
  done
  ;;
collect)
  mkdir -p "$bench/results"
  for ((i = 0; i < nodes; i++)); do
    for f in results.jsonl probe_results.jsonl runner.log; do
      scp -q -o StrictHostKeyChecking=no "$(host $i):$remote/$f" "$bench/results/node${i}_$f" 2>/dev/null || true
    done
    mkdir -p "$bench/plans/pruning_$(pruning $i)"
    ssh_ "$(host $i)" "cd $remote/plans && tar -cf - ." | tar -C "$bench/plans/pruning_$(pruning $i)" -xf - || true
  done
  ls -la "$bench/results"
  ;;
stop)
  for ((i = 0; i < nodes; i++)); do
    ssh_ "$(host $i)" "pkill -f '^python3 runner.py'; pkill -f '^$remote/planner_bench'; echo node$i stopped" || true
  done
  ;;
esac
