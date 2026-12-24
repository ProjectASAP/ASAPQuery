#!/bin/bash
# Download the pinned release binaries of the monitoring stack into $BIN_DIR
# (required), each checked against its pinned sha256: Prometheus,
# node-exporter and process-exporter from their GitHub releases, Grafana
# from Grafana's download site. Binaries already present are kept. Linux
# amd64 only. run_binaries.sh calls it; eval/scripts/fetch_binaries.sh
# sources it for these pins and fetch_pins.
#
#   BIN_DIR=$BIN_DIR deployment/monitoring/fetch_binaries.sh [name ...]
set -euo pipefail
GH=https://github.com

# name | file installed in BIN_DIR | url | sha256 of the download | path inside the archive (DIR: the whole directory)
MONITORING_PINS=(
  "prometheus|prometheus-3.5.0|$GH/prometheus/prometheus/releases/download/v3.5.0/prometheus-3.5.0.linux-amd64.tar.gz|e811827af26d822afb09a4f28314f61b618b12cff5369835a67f674d8b46f39a|prometheus-3.5.0.linux-amd64/prometheus"
  "node_exporter|node_exporter-1.12.1|$GH/prometheus/node_exporter/releases/download/v1.12.1/node_exporter-1.12.1.linux-amd64.tar.gz|b51d8a76aa2a9156a55d501aca6276fae09e262259a5e4e831d2c2222f084e63|node_exporter-1.12.1.linux-amd64/node_exporter"
  "process_exporter|process-exporter-0.8.7|$GH/ncabatoff/process-exporter/releases/download/v0.8.7/process-exporter-0.8.7.linux-amd64.tar.gz|6d274cca5e94c6a25e55ec05762a472561859ce0a05b984aaedb67dd857ceee2|process-exporter-0.8.7.linux-amd64/process-exporter"
  # Grafana is a directory (binary + public assets), installed as BIN_DIR/grafana-12.4.14/.
  "grafana|grafana-12.4.14|https://dl.grafana.com/oss/release/grafana-12.4.14.linux-amd64.tar.gz|c19ea4f993bba6e88c1269502c5bed8f8a717d82a6f43b8cc3ee9c960bb5c462|DIR"
)

# Fetches each pin of the array named by $1 into $BIN_DIR whose name is in
# the remaining arguments (all when none). Each download is unpacked in a
# directory inside $BIN_DIR, so the final move is a rename on the same
# filesystem, and that directory is removed on any exit.
fetch_pins() {
  local -n pins=$1
  shift
  BIN_DIR=${BIN_DIR:?set BIN_DIR}
  mkdir -p "$BIN_DIR"
  local pin name file url sha inner
  for pin in "${pins[@]}"; do
    IFS='|' read -r name file url sha inner <<<"$pin"
    if [ $# -gt 0 ] && [[ ! " $* " == *" $name "* ]]; then continue; fi
    if [ -e "$BIN_DIR/$file" ]; then echo "have $BIN_DIR/$file"; continue; fi
    rm -rf -- "${BIN_DIR:?}/.fetch-$file"
    mkdir "${BIN_DIR:?}/.fetch-$file"
    trap 'rm -rf -- "${BIN_DIR:?}/.fetch-$file"' EXIT
    echo "fetch $name: $url"
    curl -fsSL --retry 3 -o "$BIN_DIR/.fetch-$file/archive.tar.gz" "$url"
    echo "$sha  $BIN_DIR/.fetch-$file/archive.tar.gz" | sha256sum -c --quiet - \
      || { echo "checksum mismatch for $name" >&2; exit 1; }
    mkdir "$BIN_DIR/.fetch-$file/x"
    tar xzf "$BIN_DIR/.fetch-$file/archive.tar.gz" -C "$BIN_DIR/.fetch-$file/x"
    if [ "$inner" = DIR ]; then
      mv "$BIN_DIR/.fetch-$file/x/"* "$BIN_DIR/$file"
    else
      chmod 0755 "$BIN_DIR/.fetch-$file/x/$inner"
      mv "$BIN_DIR/.fetch-$file/x/$inner" "$BIN_DIR/$file"
    fi
    rm -rf -- "${BIN_DIR:?}/.fetch-$file"
    trap - EXIT
    echo "installed $BIN_DIR/$file"
  done
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  fetch_pins MONITORING_PINS "$@"
fi
