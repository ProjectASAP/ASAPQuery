# Installation

To try AsapDB, start with the [Quickstart](quickstart.md), which downloads and runs all
components for you.

To install AsapDB, choose one of these methods:

| Method | Requirements |
|---|---|
| [Use the Docker image](#use-the-docker-image) | Docker |
| [Build the Docker image](#build-the-docker-image) | Docker with Docker Compose |
| [Compile with Cargo](#compile-with-cargo) | Rust and a C++ compiler |

## Use the Docker image

The image is available for `linux/amd64` and `linux/arm64`:

```sh
docker pull ghcr.io/projectasap/asapdb:main
```

Run AsapDB commands with the image:

```sh
docker run --rm ghcr.io/projectasap/asapdb:main --help
```

The tag `main` is the newest build of the `main` branch. To update the image, run
`docker pull` again.

To deploy AsapDB and Grafana for your own queries and data, see
[Configuration](../operate/configuration.md#docker).

## Build the Docker image

To build the image from source, for example after you change the code:

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
ASAPDB_TAG=local ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" \
  docker compose -f demo/standalone.yml build asapdb
docker run --rm ghcr.io/projectasap/asapdb:local --help
```

## Compile with Cargo

Requirements:

- [Rust](https://www.rust-lang.org/tools/install), the latest stable version
- A C++ compiler, `cmake` and `libclang`

On Debian or Ubuntu, install all requirements except Rust:

```sh
sudo apt-get update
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
