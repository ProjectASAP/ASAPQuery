# Installation

Choose one of these methods:

| Method | You need |
|---|---|
| [Download the Docker image](#download-the-docker-image) | Docker |
| [Build the Docker image](#build-the-docker-image) | Docker |
| [Compile with Cargo](#compile-with-cargo) | Rust and a C++ compiler |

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
docker build -f deployment/Dockerfile -t ghcr.io/projectasap/asapdb:latest \
  --build-arg ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" .
```

Your image has the same name as the downloaded one, so the quickstart uses it too. To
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
