# reflowfy docs and the agent skill

> Online: https://reflowfy.dev/cli/docs

Reflowfy ships **the pages of this documentation site inside the package**, so they are
available offline, match the installed version, and can be given to coding agents (Claude Code,
OpenCode). Two commands use them:

- `reflowfy docs [PAGE]` prints a page in your terminal.
- `reflowfy skill install` writes them into a project as an agent skill, with an `AGENTS.md`.
  `reflowfy init` does the same by default (`--agent`).

The bundled pages are a copy of this site taken when the release was built. Each starts with
its title and an `> Online:` line giving its address here.

## reflowfy docs

```bash
reflowfy docs                           # list the pages, by section
reflowfy docs operations/retries        # print one page (Markdown)
reflowfy docs retries                   # the last part of the id is enough when it is unique
reflowfy docs pipeline                  # the old topic names still work
reflowfy docs operations/retries --url  # print the page's address on this site
reflowfy docs overview                  # the skill's starting page: workflow, rules, which page to read
```

| Argument / option | Description |
|---|---|
| `PAGE` | A page id, as listed (`core-concepts/transformations`), its last part when unique (`transformations`), or `overview`. Leave out to list the pages. |
| `--url` | Print the page's live address instead of its text. |

A page id is its path on this site: `reflowfy docs sources/sql` prints [the SQL source page](../sources/sql.md).
The topic names of earlier releases are kept as aliases:

| Name | Page |
|---|---|
| `pipeline` | `core-concepts/pipelines/abstract-pipeline` |
| `sources` | `core-concepts/sources` |
| `transformations` | `core-concepts/transformations` |
| `destinations` | `core-concepts/destinations` |
| `chaining` | `operations/chaining` |
| `reliability` | `operations/retries` |
| `testing` | `testing/testing-pipelines` |
| `operations` | `operations/executions` |

The text is plain Markdown on stdout, so it pipes into a pager or another tool
(`reflowfy docs pipeline | less`). An unknown name exits with code 2 and suggests close page ids;
a name that matches several pages (`api` is both `sources/api` and `destinations/api`) exits 2
and lists them. The `overview` page names the Reflowfy version it ships with.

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
| The skill: `SKILL.md` (a router with the rules) and `docs/<page>.md`, this site's pages | `.claude/skills/reflowfy/` | `.opencode/skills/reflowfy/` | `.claude/skills/reflowfy/` (OpenCode reads it too) |

- **The skill folder belongs to Reflowfy.** It is rewritten on every install: run
  `reflowfy skill install` again after upgrading Reflowfy to refresh it. A file in it that this
  version does not ship is **removed** (a page the site dropped, or the `references/` folder of
  releases before the pages were bundled), so don't keep your own files there.
- **`AGENTS.md` and `CLAUDE.md` are yours.** They are written only when missing, so you can edit
  them; `--force` replaces them.

The command reports each file as created, updated, removed or kept:

```
  ✅ Created AGENTS.md
  ✅ Created CLAUDE.md
  ✅ Created .claude/skills/reflowfy/SKILL.md
  ✅ Created .claude/skills/reflowfy/docs/core-concepts/pipelines/abstract-pipeline.md
  ...
  🗑️ Removed .claude/skills/reflowfy/references/pipeline.md (no longer shipped)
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
