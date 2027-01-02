# syntax=docker/dockerfile:1
# The asapdb executable in an image, published as ghcr.io/projectasap/asapdb
# (.github/workflows/docker-images.yml). To build it, from the repository root:
#
#   docker build -f deployment/Dockerfile -t asapdb \
#     --build-arg ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" .
#   docker run --rm asapdb serve --help
#
# ASAPDB_COMMIT becomes part of the version. A server plans again when its
# version changed, and at every start when the image does not know its commit or
# was built with uncommitted changes (`-dirty`).
#
# deployment/standalone.yml and deployment/drop-in.yml run it with Docker Compose.
FROM rust:1.99.0-slim-bookworm AS build
# git: Cargo fetches the pinned git dependencies with the git CLI (.cargo/config.toml).
# make: tikv-jemalloc-sys builds jemalloc. cmake, g++, libclang-dev: highs-sys
# (the Planner's MILP solver) builds HiGHS and generates its bindings.
RUN apt-get update \
 && apt-get install -y --no-install-recommends git make cmake g++ libclang-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ARG ASAPDB_COMMIT=
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    ASAPDB_COMMIT=$ASAPDB_COMMIT cargo build --release --locked -p asapdb \
 && install -m 0755 target/release/asapdb /usr/local/bin/ \
 # The licenses of the libraries in the executable ask for a copy of their text.
 && find LICENSE crates /usr/local/cargo/registry/src /usr/local/cargo/git/checkouts \
      /usr/local/rustup/toolchains/*/share/doc -type f \
      \( -iname 'license*' -o -iname 'copying*' -o -iname 'copyright*' -o -iname 'notice*' \) -print0 > /licenses \
 && tar --null --files-from=/licenses -czf /licenses.tar.gz

FROM debian:bookworm-20261104-slim
LABEL org.opencontainers.image.source=https://github.com/ProjectASAP/AsapDB \
      org.opencontainers.image.licenses=MIT
RUN useradd --system --uid 10001 --home-dir /data asap \
 && mkdir /data && chown asap /data
COPY --from=build /usr/local/bin/asapdb /usr/local/bin/
COPY --from=build /licenses.tar.gz /usr/share/doc/asapdb/
USER asap
# The server keeps its files in asapdb-data under the working directory (--data-dir).
WORKDIR /data
EXPOSE 8088
ENTRYPOINT ["asapdb"]
CMD ["--help"]
