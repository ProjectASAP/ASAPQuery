# Installation

Install AsapDB, then follow a quickstart.

| Method | Best for | You need |
|---|---|---|
| [Docker](#docker) | Trying AsapDB without installing Rust | Docker |
| [Cargo](#cargo) | Running `asapdb` from any folder | Rust and a C++ compiler |
| [Build from source](#build-from-source) | Changing AsapDB's code | Rust and a C++ compiler |

There is no ready-made download yet, so every method starts by getting the code:

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
```

## Docker

Build the image, then check that it works:

```sh
docker build -f deployment/Dockerfile -t asapdb .
docker run --rm asapdb --help
```

To follow the [first quickstart](quickstart.md) with Docker, start AsapDB like this:

```sh
docker run --rm --name asapdb -p 8088:8088 \
  -v "$PWD/docs/examples/user-guide/quickstart-workload.json:/workload.json:ro" \
  asapdb serve --workload /workload.json
```

For every other command on that page, put `docker exec asapdb` in front. For example:

```sh
docker exec asapdb asapdb status
```

## Cargo

Install [what you need to build AsapDB](#what-you-need-to-build-asapdb), then run:

```sh
cargo install --locked --path bins/asapdb
```

## Build from source

Install [what you need to build AsapDB](#what-you-need-to-build-asapdb), then run:

```sh
cargo build --release --locked -p asapdb
export PATH="$PWD/target/release:$PATH"
```

The second line lets you type `asapdb` in this terminal. To work on the code, see
[Build and test](../../developer-guide/build-and-test.md).

## What you need to build AsapDB

- [Rust](https://www.rust-lang.org/tools/install), the latest stable version
- A C++ compiler, `cmake` and `libclang`

On Debian or Ubuntu, this installs everything except Rust:

```sh
sudo apt-get install git make cmake g++ libclang-dev
```

## Check the install

```sh
asapdb --help
```

This lists the commands. To see the options of one command, add `--help` to it, as in
`asapdb serve --help`.

## Next steps

- [Run AsapDB on its own](quickstart.md), with sample data.
- [Add AsapDB to your Prometheus](drop-in-quickstart.md).
