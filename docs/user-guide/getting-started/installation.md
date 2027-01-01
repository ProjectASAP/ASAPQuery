# Installation

To evaluate AsapDB, start with the [Quickstart](quickstart.md), which builds and runs all
components for you.

To install AsapDB, choose one of these methods:

| Method | Requirements |
|---|---|
| [Build the Docker image](#build-the-docker-image) | Docker |
| [Compile with Cargo](#compile-with-cargo) | Rust and a C++ compiler |

A prebuilt image is not available yet.

## Build the Docker image

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" \
  docker compose -f demo/standalone.yml build asapdb
```

Run AsapDB commands with the image:

```sh
docker run --rm asapdb --help
```

To deploy AsapDB and Grafana for your own queries and data, see
[Configuration](../operate/configuration.md#docker).

## Compile with Cargo

Requirements:

- [Rust](https://www.rust-lang.org/tools/install), the latest stable version
- A C++ compiler, `cmake` and `libclang`

On Debian or Ubuntu, install all requirements except Rust:

```sh
sudo apt-get install git make cmake g++ libclang-dev
```

Compile and install AsapDB:

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
cargo install --locked --path bins/asapdb
```

The `asapdb` command is now available in any directory. To modify AsapDB, see
[Build and test](../../developer-guide/build-and-test.md).
