# Installation

Install AsapDB with Docker, Cargo, or from source.

## Docker image

There is no published image yet. Build one from the repository root; it
holds both executables:

```sh
docker build -f deployment/Dockerfile -t asap-backend .
```

`deployment/docker-compose.yml` uses that image to plan a workload and
serve it ([Configuration](../operate/configuration.md#docker) lists its
environment variables).

## Cargo install

The crates are not published to crates.io yet. Install from a checkout
instead:

```sh
cargo install --locked --path bins/asapdb-server
cargo install --locked --path bins/asapdb-cli
```

## Build from source

You need a Rust stable toolchain and a C/C++ toolchain with `cmake` and
`libclang` (for the compression and protobuf dependencies):

```sh
git clone https://github.com/ProjectASAP/ASAPQuery-backend
cd ASAPQuery-backend
cargo build --release -p asapdb-server -p asapdb-cli
```

The executables are `target/release/asapdb-server` and
`target/release/asapdb-cli`. Building from source is covered in more
detail in [Build and test](../../developer-guide/build-and-test.md).

## Check the install

```sh
asapdb-server --help
asapdb-cli --help
```

Both print every flag, as listed in the [CLI reference](../../cli-reference/index.md).
