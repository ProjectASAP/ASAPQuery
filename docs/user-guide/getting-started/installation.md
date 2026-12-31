# Installation

To try AsapDB with sample data, you do not need this page. Go straight to a quickstart:

- [Run AsapDB on its own](quickstart.md)
- [Run AsapDB with Prometheus](drop-in-quickstart.md)

To install AsapDB itself, choose one of these:

| Method | Best for | You need |
|---|---|---|
| [Download the Docker image](#download-the-docker-image) | Most people | Docker |
| [Build the Docker image](#build-the-docker-image) | Running your own changes in Docker | Docker |
| [Compile with Cargo](#compile-with-cargo) | Running AsapDB without Docker | Rust and a C++ compiler |

## Download the Docker image

```sh
docker pull ghcr.io/projectasap/asapdb:latest
```

Run AsapDB commands through the image like this:

```sh
docker run --rm ghcr.io/projectasap/asapdb:latest --help
```

## Build the Docker image

```sh
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
docker build -f deployment/Dockerfile -t ghcr.io/projectasap/asapdb:latest .
```

Your image has the same name as the downloaded one, so the quickstarts use it too. To
go back to the downloaded image, run `docker pull` as above.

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
