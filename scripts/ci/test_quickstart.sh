#!/usr/bin/env bash
# Tests of scripts/quickstart.sh that need no build: what --uninstall stops
# and removes, and declining a step. Run from the repository root, with no
# .asapdb-quickstart/ there. The Docker cases run only where Docker works
# and no image named asapdb exists (they never touch one).
set -euo pipefail

QS=scripts/quickstart.sh
STATE=.asapdb-quickstart
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}
[ ! -e "$STATE" ] || fail "$STATE exists; run $QS --uninstall first"

# A recorded pid that is not this checkout's asapdb-server is left alone:
# another program, or another asapdb-server (one not serving this
# checkout's $STATE/plan.json).
tmp=$(mktemp -d)
cp "$(command -v sleep)" "$tmp/asapdb-server"
for program in sleep "$tmp/asapdb-server"; do
  "$program" 300 &
  fake=$!
  mkdir "$STATE"
  printf 'pid=%s\n' "$fake" >"$STATE/started"
  bash "$QS" --uninstall --yes >/dev/null
  kill -0 "$fake" 2>/dev/null || fail "--uninstall killed $program, which it did not start"
  [ ! -e "$STATE" ] || fail "--uninstall left $STATE"
  kill "$fake"
done
rm -r "$tmp"
echo "ok: a pid that is not our server is left alone"

# Without the state directory there is nothing to remove.
out=$(bash "$QS" --uninstall --yes)
case "$out" in *"Nothing to remove"*) ;; *) fail "--uninstall without $STATE said: $out" ;; esac
echo "ok: nothing to remove without $STATE"

if docker info >/dev/null 2>&1 && ! docker image inspect asapdb >/dev/null 2>&1; then
  docker pull -q busybox:1.36 >/dev/null
  # An asapdb image the script did not build, or rebuilt in place of
  # yours, survives --uninstall --yes.
  for record in "" "image=replaced"; do
    docker tag busybox:1.36 asapdb
    mkdir "$STATE"
    printf '%s\n' "$record" >"$STATE/started"
    bash "$QS" --uninstall --yes >/dev/null
    docker image inspect asapdb >/dev/null 2>&1 || fail "--uninstall --yes removed an image it did not build ($record)"
    docker image rm asapdb >/dev/null
  done
  echo "ok: an asapdb image the script did not build survives --uninstall --yes"
  # A container with the recorded name but without this checkout's label
  # is left alone.
  docker create --name asapdb-quickstart busybox:1.36 >/dev/null
  mkdir "$STATE"
  printf 'container=asapdb-quickstart\n' >"$STATE/started"
  bash "$QS" --uninstall --yes >/dev/null
  docker inspect asapdb-quickstart >/dev/null 2>&1 || fail "--uninstall removed a container it did not start"
  docker rm asapdb-quickstart >/dev/null
  echo "ok: a container without our label is left alone"
else
  echo "skip: the Docker cases (no Docker, or an asapdb image exists)"
fi

# Declining the first step stops there and leaves only $STATE, which
# --uninstall removes. (Needs cargo, cmake, a C++ compiler and make.)
out=$(printf 'n\n' | bash "$QS" --build source --mode standalone --port 18087 2>&1) || fail "declining exited non-zero: $out"
case "$out" in *"Stopped before step 1"*) ;; *) fail "declining step 1 said: $out" ;; esac
if [ ! -d "$STATE" ] || [ -e "$STATE/target" ]; then fail "declining step 1 did not leave just $STATE"; fi
bash "$QS" --uninstall --yes >/dev/null
[ ! -e "$STATE" ] || fail "--uninstall after declining left $STATE"
echo "ok: declining a step stops there; --uninstall removes what it made"
