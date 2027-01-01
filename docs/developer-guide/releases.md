# Releases

How versions are numbered and shipped.

!!! note "Partial page"
    Only the Docker images are described yet.

## Docker images

The workflow `.github/workflows/docker-images.yml` builds and publishes three images, each
for `linux/amd64` and `linux/arm64`:

| Image | Content |
|---|---|
| `ghcr.io/projectasap/asapdb` | AsapDB, from `deployment/Dockerfile` |
| `ghcr.io/projectasap/asapdb-demo-sample-data` | The demo's data generator |
| `ghcr.io/projectasap/asapdb-demo-comparison` | The demo's comparison program |

The demo's tools come from the ASAPBench commits in `demo/comparison.yml`. To update a
tool, change its commit there.

| Event | Tags |
|---|---|
| Push to `main` | `main` and the full commit |
| Push of a release tag, e.g. `v0.6.0` | `v0.6.0`, `latest` and the full commit |
| Push of a pre-release tag, e.g. `v0.6.0-rc.1` | `v0.6.0-rc.1` and the full commit |

- **A push to `main` that changes nothing in the images builds nothing.** A commit that
  only changes documentation has no image. When several commits arrive during a build, only
  the newest one is built next.
- **The Compose files in `deployment/` and `demo/` use the tag `main`**, because most
  users have a checkout of `main`. `ASAPDB_TAG` selects another one.
- **A new image follows its commit after the build.** Until then, `main` is the image of
  an earlier commit.
- **To publish again**, start the workflow by hand on `main` or on a release tag. On
  another branch it only builds.
- **A pull request that changes how the images are built** builds them without publishing.
  The workflow does not run for forks.
