# reflowfy docs and the agent skill

> Online: https://reflowfy.dev/cli/docs

Reflowfy ships a compact version of its documentation **inside the package**, so it is
available offline, matches the installed version, and can be given to coding agents (Claude Code,
OpenCode). Two commands use it:

- `reflowfy docs [TOPIC]` prints it in your terminal.
- `reflowfy skill install` writes it into a project as an agent skill, with an `AGENTS.md`.
  `reflowfy init` does the same by default (`--agent`).

## reflowfy docs

```bash
reflowfy docs            # list the topics
reflowfy docs testing    # print one topic (Markdown)
reflowfy docs overview   # the starting page: workflow, rules, which topic to read
```

| Topic | Covers |
|---|---|
| `overview` | Start here: workflow, rules, which topic to read |
| `pipeline` | Class attributes, hooks, parameters, typed `runtime_params` |
| `sources` | Reading data, splitting work into jobs, custom sources, secrets |
| `transformations` | Steps: batch, per-record, async, options, skipping, validation |
| `destinations` | Kafka, HTTP, `fan_out`, a destination per record |
| `chaining` | One pipeline starting another, `PushPipeline`, schedules, lifecycle chaining |
| `reliability` | Retries, dedup, rate limits, pause/cancel/retry, lifecycle hooks |
| `testing` | `reflowfy test`, `reflowfy.testing`, fixtures, mocking HTTP |
| `operations` | CLI, HTTP API, metrics, logs, deploy, environment variables |
| `recipes` | A complete worked example: paged API to routed Kafka, daily, deduplicated |

The text is plain Markdown on stdout, so it pipes into a pager or another tool
(`reflowfy docs pipeline | less`). An unknown topic exits with code 2 and lists the valid ones.
The `overview` page names the Reflowfy version it was written for.

## reflowfy skill install

Write the agent context into an existing project:

```bash
reflowfy skill install [PATH] [--agent claude|opencode|both] [--force]
```

| Argument / option | Default | Description |
|---|---|---|
| `PATH` | `.` | Project directory (must exist). |
| `--agent` | `both` | Which tool to write for: `claude`, `opencode` or `both`. |
| `--force` | off | Also overwrite an existing `AGENTS.md` / `CLAUDE.md`. |

What it writes:

| File | `claude` | `opencode` | `both` |
|---|---|---|---|
| `AGENTS.md`: project rules and commands for any agent | yes | yes | yes |
| `CLAUDE.md`: one line, `@AGENTS.md`, so Claude Code reads `AGENTS.md` | yes | | yes |
| The skill: `SKILL.md` (a router with the rules) and `references/<topic>.md` | `.claude/skills/reflowfy/` | `.opencode/skills/reflowfy/` | `.claude/skills/reflowfy/` (OpenCode reads it too) |

- **The skill folder belongs to Reflowfy.** It is rewritten on every install: run
  `reflowfy skill install` again after upgrading Reflowfy to refresh it.
- **`AGENTS.md` and `CLAUDE.md` are yours.** They are written only when missing, so you can edit
  them; `--force` replaces them.

The command reports each file as created, updated or kept:

```
  ✅ Created AGENTS.md
  ✅ Created CLAUDE.md
  ✅ Created .claude/skills/reflowfy/SKILL.md
  ✅ Created .claude/skills/reflowfy/references/pipeline.md
  ...
```

## In `reflowfy init`

`reflowfy init` installs the same context, controlled by `--agent`:

```bash
reflowfy init my_project                   # both (default)
reflowfy init my_project --agent claude
reflowfy init my_project --agent opencode
reflowfy init my_project --agent none      # no agent files
```

## What the agent is told

The scaffolded `AGENTS.md` points the agent at the skill (or at `reflowfy docs` when its tool has
no skills), lists the commands to use (`reflowfy test <pipeline> --no-input --json -p key=value`,
`reflowfy new …`, `uv run pytest`, `uv add`), and sets a few rules: typed parameters, no
per-execution state on the pipeline instance, credentials through `secret("ENV")`, and a test
with `reflowfy.testing.run_pipeline` for every pipeline. The skill's workflow is: scaffold with
`reflowfy new`, write the hooks, check with `reflowfy test`, add an offline test, and run the
full stack only when asked.
