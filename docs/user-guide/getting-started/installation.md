# Installation

To only try AsapDB, go to the [Quickstart](quickstart.md): it builds everything for you.

To install AsapDB, choose one of these methods:

| Method | You need |
|---|---|
| [Build the Docker image](#build-the-docker-image) | Docker |
| [Compile with Cargo](#compile-with-cargo) | Rust and a C++ compiler |

There is no image to download yet.

## Build the Docker image

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" \
  docker compose -f demo/standalone.yml build asapdb
```

Run AsapDB commands through the image like this:

```sh
docker run --rm asapdb --help
```

To start AsapDB with Grafana, for your own queries and data, see
[Configuration](../operate/configuration.md#docker).

## Compile with Cargo

You need:

- [Rust](https://www.rust-lang.org/tools/install), the latest stable version
- A C++ compiler, `cmake` and `libclang`

On Debian or Ubuntu, this installs everything except Rust:

```sh
sudo apt-get install git make cmake g++ libclang-dev
```

Then compile and install AsapDB:

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
cargo install --locked --path bins/asapdb
```

You can now run `asapdb` from any folder. To change AsapDB's code, see
[Build and test](../../developer-guide/build-and-test.md).
