#!/bin/bash
# Download the pinned third-party binaries the VictoriaMetrics demo uses into
# $BIN_DIR (required), each checked against its pinned sha256.
# Already-present binaries are kept. Linux amd64 only.
#
#   BIN_DIR=$BIN_DIR scripts/fetch_binaries.sh            # everything
#   scripts/fetch_binaries.sh victoriametrics prometheus   # only these
set -euo pipefail
# The monitoring stack's pins and fetch_pins, from the one copy.
. "$(dirname "$(readlink -f "$0")")/../../deployment/monitoring/fetch_binaries.sh"

# name | file installed in BIN_DIR | url | sha256 of the download | path inside the archive
PINS=(
  "victoriametrics|victoria-metrics-v1.156.0|$GH/VictoriaMetrics/VictoriaMetrics/releases/download/v1.156.0/victoria-metrics-linux-amd64-v1.156.0.tar.gz|54409ea381db0316f0bf6f242c718bc498085eb1eb37520b73526e6d86891601|victoria-metrics-prod"
  "${MONITORING_PINS[@]}"
  # Brendan Gregg's FlameGraph scripts (stackcollapse-perf.pl, flamegraph.pl), as a directory.
  "flamegraph|FlameGraph-41fee1f|$GH/brendangregg/FlameGraph/archive/41fee1f99f9276008b7cd112fca19dc3ea84ac32.tar.gz|b1ba3aaaf296ab72ced4dca84514377a4b2c8122831d743f726c106d3d339c2a|DIR"
)

fetch_pins PINS "$@"
