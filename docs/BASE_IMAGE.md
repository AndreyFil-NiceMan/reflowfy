# Reflowfy base image

The three Reflowfy service images (`api`, `reflow-manager`, `worker`) all build
`FROM` a shared **base image** that bakes `reflowfy` + all of its
dependencies into a virtualenv at `/opt/venv`, and ships `uv`. Dependencies are
installed **once** (in the base), instead of three times across the service builds.

- The service Dockerfiles only add the **user's** project dependencies, exactly as
  pinned in the project's `uv.lock`:
  `uv sync --locked --no-dev --no-install-project --no-install-package reflowfy --inexact`
  into the same `/opt/venv`. `--locked` fails the build when `uv.lock` is stale;
  `--no-install-package reflowfy` / `--inexact` keep the base image's reflowfy and
  its packages. The project's `pyproject.toml` still lists `reflowfy`, so `uv lock`
  checks your dependencies against reflowfy's own requirements.
- The dependency layer is built before `COPY src/`, so editing a pipeline does not
  reinstall anything; a BuildKit cache mount keeps uv's download cache across builds.
- Images run as the non-root user `10001` (group `0`, the OpenShift convention). On
  plain Kubernetes the chart's `podSecurityContext` needs `runAsUser: 10001` beside
  `runAsNonRoot: true`, for the `busybox` init container, which runs as root otherwise.
  OpenShift picks the UID itself: leave `runAsUser` out there.
- uv comes from `ghcr.io/astral-sh/uv` (build arg `UV_IMAGE`, pinned to the same
  version as CI).
- The base image is **published by the maintainer** on each release and
  distributed as a `tar.gz` attached to the GitHub Release.

## For end users — consume the base image

A GitHub Release is not a container registry, so the base image is shipped as a
loadable tar rather than something `docker pull` can fetch. One-time per version:

```bash
# 1. Download reflowfy-base-<version>.tar.gz from the GitHub Release, then:
docker load < reflowfy-base-<version>.tar.gz
# This loads local images: reflowfy-base:<version> and reflowfy-base:latest

# 2. Point your project at it (already the default in .env):
#    REFLOWFY_BASE_IMAGE=reflowfy-base:latest   (or reflowfy-base:<version>)

# 3. Build your service images as usual — they build FROM the loaded base:
reflowfy run --build      # local
reflowfy build            # build + push service images for deploy
```

`REFLOWFY_BASE_IMAGE` (in `.env`) controls which base image the service builds
use. It is consumed by `docker-compose.yml`, `reflowfy build`, and the E2E suite.

## For maintainers — publish the base image

Publishing is automated by `.github/workflows/release.yml`. When you **publish a
GitHub Release** whose tag matches `reflowfy.__version__` (e.g. tag `v1.0.12`
for version `1.0.12`), the workflow:

1. builds the wheel + sdist and uploads them to **PyPI** (Trusted Publishing / OIDC),
2. waits for PyPI to index the new version,
3. builds the base image from the published package,
4. `docker save`s it to `reflowfy-base-<version>.tar.gz`,
5. attaches that tar to the same Release.

### Release checklist

1. `python scripts/update_version.py <version>`: sets it in `reflowfy/__init__.py` and the
   Helm chart, which must match.
2. Commit and push.
3. Create a GitHub Release with tag `v<version>` (must match `__version__`) and
   publish it. The workflow does the rest.

### One-time PyPI setup (Trusted Publishing)

On PyPI, add a **trusted publisher** for the project pointing at this repo and
the `release.yml` workflow. No PyPI token/secret is stored in the repo.

### Build the base image manually

```bash
# Build + push to a registry (reads REFLOWFY_BASE_IMAGE / REFLOWFY_VERSION / PYTHON_IMAGE from env or .env)
./scripts/build_base_image.sh

# Build locally only (no push), e.g. to produce a tar yourself:
REFLOWFY_VERSION=1.0.12 ./scripts/build_base_image.sh --no-push
docker save reflowfy-base:1.0.12 | gzip > reflowfy-base-1.0.12.tar.gz
```

## E2E tests

E2E tests run against **unreleased** code, so they cannot use the published base.
`scripts/run_e2e_tests.sh` builds a local `reflowfy-base:local` from the freshly
built wheel and points the service builds at it via
`REFLOWFY_BASE_IMAGE=reflowfy-base:local`; the mock servers run that image as is.
reflowfy's dependencies are installed from the repo's `uv.lock` in a layer of their
own before the wheel is copied in, so a run reinstalls only the wheel and the
dependency layer is rebuilt only when `uv.lock` changes.
