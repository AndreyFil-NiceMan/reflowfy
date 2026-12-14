# Installation

> Online: https://reflowfy.dev/getting-started/installation

## Requirements

- Python 3.10 or newer
- [uv](https://docs.astral.sh/uv/) (recommended, and required by the scaffolded project's
  Docker builds) or pip
- Docker, only to run the full stack locally (`reflowfy run`) or build images (`reflowfy build`)
- `kubectl` and Helm 3, only to deploy (`reflowfy deploy`, `reflowfy check`)

## Install the CLI and framework

```bash
pip install reflowfy
```

Or with uv, as a global tool:

```bash
uv tool install reflowfy
```

Inside a project made by `reflowfy init`, `reflowfy` is already a dependency in
`pyproject.toml`, so `uv run reflowfy ...` uses the project's own version.

### Optional extras

| Need | Install |
|---|---|
| Test your pipelines with pytest (`reflowfy.testing`, the `mock_http` fixture) | `uv add --dev "reflowfy[test]"` |
| The S3 source (`s3_source`) | `uv add boto3` |

## Verify

```bash
reflowfy --version
# or
reflowfy version
```

```
reflowfy 1.1.14
```

## The base image (for Docker builds)

The service images your project builds (`api`, `reflow-manager`, `worker`) start `FROM` a
**base image** that already holds Reflowfy and its dependencies. It is published as a
`reflowfy-base-<version>.tar.gz` file attached to each GitHub Release (a release is not a
container registry, so it cannot be pulled). Load it once per version:

```bash
docker load < reflowfy-base-1.1.14.tar.gz
# loads reflowfy-base:1.1.14 and reflowfy-base:latest
```

`REFLOWFY_BASE_IMAGE` in your project's `.env` (default `reflowfy-base:latest`) chooses which
base image `reflowfy run --build` and `reflowfy build` use. The base image, not your lock file,
decides which Reflowfy version runs in the containers.

You do not need the base image for `reflowfy test` or for pytest: those run in your own Python
environment.

## Next

- [Quick Start](quick-start.md): scaffold a project and run your first pipeline.
- [`reflowfy docs`](../cli/docs.md): the same documentation, offline, in your terminal.
