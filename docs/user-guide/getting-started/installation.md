# Installation

Install AsapDB with Docker, Cargo, or from source.

## Docker image

There is no published image yet. Build one from the repository root:

```sh
docker build -f deployment/Dockerfile -t asapdb \
  --build-arg ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" .
```

`deployment/docker-compose.yml` uses that image to serve a workload ([Configuration](../operate/configuration.md#docker) lists its
environment variables).

## Cargo install

The crates are not published to crates.io yet. Install from a checkout
instead:

```sh
cargo install --locked --path bins/asapdb
```

## Build from source

You need a Rust stable toolchain and a C/C++ toolchain with `cmake` and
`libclang` (for the compression and protobuf dependencies):

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
cargo build --release -p asapdb
```

The executable is `target/release/asapdb`. Building from source is covered in more
detail in [Build and test](../../developer-guide/build-and-test.md).

## Check the install

```sh
asapdb --help
asapdb serve --help
```

`asapdb --help` lists the commands, and each command's `--help` its flags, as in the [CLI reference](../../cli-reference/index.md).
