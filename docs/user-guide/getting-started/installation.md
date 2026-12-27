# Installation

Install AsapDB with Docker, Cargo, or from source.

<details class="tip" markdown>
<summary>Using a coding agent (Claude Code, Codex, OpenCode)? Paste this prompt; it checks your machine read-only, then you run <code>scripts/quickstart.sh</code>.</summary>

The agent reads only system facts (OS, tool versions, free disk and
memory, listening ports, and your Prometheus's version), which a hosted
agent sends to its model provider, and makes no network request but the
one to your Prometheus. Read the prompt before you paste it. For drop-in
mode, fill in `PROMETHEUS_URL`; otherwise delete that line.

<!-- include: docs/_includes/prompts/install-check.txt -->
```text
You are checking whether this machine can install and run AsapDB, from a
checkout of github.com/ProjectASAP/ASAPQuery. Run only read-only checks:
do not install, build, start, stop, write or change anything, and do not
use sudo. Collect only system facts: the OS, tool versions and locations,
free disk and memory, listening ports and Prometheus's build info. Do not
read the contents of files outside this checkout, environment variables,
shell history, credentials or any user data; listing where a library is
installed is fine. Make no network request except the one Prometheus
probe in step 7. If a check needs a command that is missing, say so and
move on.

Optional, for drop-in mode (AsapDB in front of an existing Prometheus):
PROMETHEUS_URL=<your Prometheus base URL, e.g. http://localhost:9090>

Check and report:

1. OS and CPU architecture (uname -sm). Linux and macOS on x86_64 or arm64
   are expected to work.
2. A build method; one is enough:
   a. Docker: docker --version, and whether docker info succeeds as this
      user without sudo. If it fails with "permission denied", that is a
      blocker for Docker (not for building from source). The image is
      built locally from deployment/Dockerfile, which needs BuildKit
      (docker buildx version).
   b. From source: cargo --version and rustup show. The repository pins no
      toolchain (there is no rust-toolchain file and no rust-version in
      Cargo.toml); deployment/Dockerfile builds with Rust 1.99, so a stable
      Rust 1.99 or newer is the target. Also cmake --version, a C++
      compiler (c++ --version), make --version, and libclang (on Linux,
      list libclang*.so under /usr/lib or /usr/lib64, or run
      llvm-config --libdir; on macOS, the Xcode command line tools:
      xcode-select -p).
3. git --version, and whether this directory is a git checkout
   (git rev-parse --show-toplevel).
4. `curl --version` (scripts/quickstart.sh needs it to send its queries).
5. Disk and memory, against these measured needs:
   - From source: about 3 GB free where the checkout is (df -k .) for the
     release build, which goes in .asapdb-quickstart/target unless
     CARGO_TARGET_DIR is set, plus about 0.75 GB in ~/.cargo for downloaded
     crates (df -k on your home directory).
   - With Docker: about 8 GB free where Docker keeps its data, for the base
     images, the build cache and the image (about 100 MB itself). Find it
     with docker info --format '{{.DockerRootDir}}' and run df -k on it;
     with Docker Desktop that directory is inside its VM, so report the
     disk limit set in Docker Desktop's settings as not checked.
   - Memory for the build: at least 4 GB free. Each compiler or linker
     process peaks at about 2 GB and the build runs one per core (about
     25 GB in all on 56 cores). Memory: Linux free -g; macOS
     sysctl hw.memsize and vm_stat. From source, suggest
     CARGO_BUILD_JOBS set to about free GB / 2 when that is below the core
     count. The Docker build uses every core Docker has and cannot be
     limited from the command line; with Docker Desktop, its memory limit
     is docker info --format '{{.MemTotal}}' and should be at least
     2 GB per core it gives Docker.
   - Running the example needs under 1 GB.
6. Whether the default port of asapdb-server, 8088 (its --listen default,
   0.0.0.0:8088), is free: Linux: ss -ltn; macOS: lsof -nP -iTCP:8088
   -sTCP:LISTEN. If it is taken, note that scripts/quickstart.sh --port
   picks another one.
7. Only if PROMETHEUS_URL is set: whether
   `curl -fsS --max-time 5 $PROMETHEUS_URL/api/v1/status/buildinfo`
   answers with "status":"success", and the version it reports. If the
   URL is on localhost and the Docker build will be used, also check
   whether Prometheus listens only on 127.0.0.1 (ss -ltn or lsof as in
   step 6): the AsapDB container reaches it as host.docker.internal, so
   it must listen on more than 127.0.0.1.

End with:

- Verdict: READY (with the build method to use), READY WITH FIXES, or
  BLOCKED.
- For each blocker, the smallest fix, as a command for the user to run
  themselves. Never run fixes yourself, and never suggest running docker
  with sudo.
- Anything you could not check, and why.
- The next step: scripts/quickstart.sh --build docker (or --build source),
  with --mode drop-in --prometheus-url $PROMETHEUS_URL for drop-in mode.
```
<!-- end include -->

Then `scripts/quickstart.sh` builds, plans and serves the example, asking
before each step ([The quickstart script](quickstart.md#the-quickstart-script)).

</details>

## Docker image

There is no published image yet. Build one from the repository root; it
holds both executables:

```sh
docker build -f deployment/Dockerfile -t asapdb .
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
git clone https://github.com/ProjectASAP/AsapDB
cd AsapDB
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
