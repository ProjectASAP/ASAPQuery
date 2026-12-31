# Installation

Install the `asapdb` command, then follow a quickstart.

| Method | Best for | You need |
|---|---|---|
| [Docker](#docker) | Running AsapDB without a Rust toolchain | Docker |
| [Cargo](#cargo) | Having `asapdb` on your `PATH` | Rust and a C/C++ toolchain |
| [Build from source](#build-from-source) | Changing AsapDB | Rust and a C/C++ toolchain |

There is no published Docker image or crate yet, so every method starts from a
checkout:

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
```

## Docker

Build the image:

```sh
docker build -f deployment/Dockerfile -t asapdb .
```

The image runs `asapdb`, so its arguments are `asapdb`'s arguments:

```sh
docker run --rm asapdb --help
```

To follow the [standalone quickstart](quickstart.md) with Docker, start the
server like this:

```sh
docker run --rm --name asapdb -p 8088:8088 \
  -v "$PWD/docs/examples/planner-layering-example1.json:/workload.json:ro" \
  asapdb serve --workload /workload.json
```

Then run the other commands inside that container. For example, `asapdb status`
becomes:

```sh
docker exec asapdb asapdb status
```

## Cargo

Install the [build requirements](#build-requirements), then:

```sh
cargo install --locked --path bins/asapdb
```

## Build from source

Install the [build requirements](#build-requirements), then:

```sh
cargo build --release --locked -p asapdb
export PATH="$PWD/target/release:$PATH"
```

The executable is `target/release/asapdb`. The second line lets this terminal run
it as `asapdb`. [Build and test](../../developer-guide/build-and-test.md) has more
detail.

## Build requirements

Cargo and source builds need:

- Rust stable
- A C/C++ toolchain, `cmake` and `libclang`

On Debian or Ubuntu, this installs everything except Rust:

```sh
sudo apt-get install git make cmake g++ libclang-dev
```

## Check the install

```sh
asapdb --help
```

It lists the commands. `asapdb serve --help` lists the flags of one command.

## Next steps

- [Standalone quickstart](quickstart.md): AsapDB is your only database.
- [Drop-in quickstart](drop-in-quickstart.md): AsapDB sits in front of your Prometheus.
