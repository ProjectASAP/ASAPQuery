# syntax=docker/dockerfile:1
# The backend's binaries in one image: asapdb-cli (workload -> plan file)
# and asapdb-server (serves a plan: ingestion and query routes). Build from the
# repository root:
#
#   docker build -f deployment/Dockerfile -t asap-backend .
#   docker run --rm asap-backend asapdb-server --help
#
# deployment/docker-compose.yml plans a workload and serves the plan.
FROM rust:1.99.0-slim-bookworm AS build
# git: Cargo fetches the pinned git dependencies with the git CLI (.cargo/config.toml).
# make: tikv-jemalloc-sys builds jemalloc. cmake, g++, libclang-dev: highs-sys
# (the Planner's MILP solver) builds HiGHS and generates its bindings.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git make cmake g++ libclang-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p asapdb-cli -p asapdb-server \
 && install -m 0755 target/release/asapdb-cli target/release/asapdb-server /usr/local/bin/

FROM debian:bookworm-20261104-slim
RUN useradd --system --uid 10001 --home-dir /data asap \
 && mkdir /data && chown asap /data
COPY --from=build /usr/local/bin/asapdb-cli /usr/local/bin/asapdb-server /usr/local/bin/
USER asap
# asapdb-server writes its views (--view-dir, default asap-views) under the working directory.
WORKDIR /data
EXPOSE 8088
CMD ["asapdb-server", "--help"]
