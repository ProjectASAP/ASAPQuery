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

A push to `main` publishes each image with two tags: `main` and the full commit.
Two more tags, the commit with `-amd64` or `-arm64` after it, hold the image of one
architecture.

- **A push to `main` that changes nothing in the images builds nothing.** A commit that
  only changes documentation has no image. When several commits arrive during a build, only
  the newest one is built next.
- **The Compose files in `deployment/` and `demo/` use the tag `main`**, because most
  users have a checkout of `main`. `ASAPDB_TAG` selects another one. The demo downloads
  a newer image at every `up`; a deployment does so only with `--pull always`, because an
  update can discard results that AsapDB has stored.
- **A new image follows its commit after the build.** Until then, `main` is the image of
  an earlier commit.
- **To publish again**, start the workflow by hand on `main`. On another branch it only
  builds. Do not re-run an old run: it would move the tag `main` back to its commit.
- **A pull request that changes how the images are built** builds them without publishing.
  The workflow does not run for forks.
