# reflowfy version

> Online: https://reflowfy.dev/cli/version

Show the installed Reflowfy version.

## Usage

```bash
reflowfy version
```

Or the flag form:

```bash
reflowfy --version
reflowfy -v
```

## Output

```
reflowfy 1.1.14
```

## Notes

- `--version` / `-v` is eager: it prints the version and exits before any subcommand runs.
- Inside a uv project, `uv run reflowfy version` shows the version locked for the project, which
  can differ from a globally installed `reflowfy`.
- The version that runs in your containers is the one in the base image
  (`REFLOWFY_BASE_IMAGE`), not the one on your machine. See
  [Installation](../getting-started/installation.md#the-base-image-for-docker-builds).
- `reflowfy test -v` is a different flag: verbosity, not the version.
