# reflowfy docs, reflowfy mcp and the agent skill

> Online: https://reflowfy.dev/cli/docs

The pages of this site are available to you and to coding agents (Claude Code, OpenCode)
without a browser:

- `reflowfy docs [PAGE]` prints a page in your terminal; `--search` finds one.
- `reflowfy mcp` serves them to an agent over MCP, offline.
- A docs server (this site deployed as one image, with an MCP server at `/mcp`) serves them to
  agents online, always current.
- `reflowfy skill install` sets a project's agents up: an `AGENTS.md`, the `reflowfy` skill, and
  the MCP server to read the pages from. `reflowfy init` does the same by default (`--agent`).

Each page starts with its title and an `> Online:` line giving its address on the site.

## Where the pages come from

`reflowfy docs` and `reflowfy mcp` read the first of:

1. **`REFLOWFY_DOCS`**: a folder or a `bundle.tar.gz` of the pages (for example baked into an
   image);
2. **the cache** (`~/.cache/reflowfy/docs`, or under `$XDG_CACHE_HOME`), filled by
   `reflowfy docs update` from your docs server: a docs fix reaches you without a new Reflowfy
   release;
3. **the copy inside the package**, taken from this site when the release was built.

`reflowfy docs` names the one it reads on its first line.

## reflowfy docs

```bash
reflowfy docs                           # list the pages, by section
reflowfy docs operations/retries        # print one page (Markdown)
reflowfy docs retries                   # the last part of the id is enough when it is unique
reflowfy docs pipeline                  # the old topic names still work
reflowfy docs operations/retries --url  # print the page's address on the site
reflowfy docs --search "retry a failed job"   # the best-matching sections, with their pages
reflowfy docs overview                  # the skill's starting page: workflow, rules, which page to read
reflowfy docs update --from https://docs.example.com   # download the docs server's pages
reflowfy docs update --reset            # drop them, read the package's copy again
```

| Argument / option | Description |
|---|---|
| `PAGE` | A page id, as listed (`core-concepts/transformations`), its last part when unique (`transformations`), or `overview`. Leave out to list the pages. `update` downloads them. |
| `--url` | Print the page's address instead of its text. |
| `--search`, `-s` | Search the pages; prints each matching section's page id, heading, address and a passage. |
| `--limit` | How many results `--search` prints (1-20, default 5). |
| `--from` | `update`: the docs server's address (default: `$REFLOWFY_DOCS_URL`). |
| `--reset` | `update`: remove the downloaded pages. |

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
and lists them. A search with no match, a failed `update`, or a `REFLOWFY_DOCS` that is not a
bundle exits 1.

`reflowfy docs update` takes the docs server's pages for the installed Reflowfy version when the
server has them, else its latest. It checks every page against the server's manifest before it
replaces the cache, so a broken download leaves the previous pages in place.

## reflowfy mcp

```bash
reflowfy mcp
```

An MCP server on stdin/stdout, started by a coding agent from its config (see below), not by
hand. It answers from the same pages as `reflowfy docs`, with no network, and has the same tools
as a docs server's `/mcp`:

| Tool | Input | Returns |
|---|---|---|
| `list_pages` | `section` (part of a sidebar section's name, optional) | every page: id, title, section, address, one-line description |
| `get_page` | `id`: a page id, its last part when unique, or a topic name | the page's Markdown |
| `search_docs` | `query`, `limit` (1-20, default 5) | the best-matching sections: page id, heading, address, passage |

All three also take `version`; `reflowfy mcp` serves one version (the one `reflowfy docs` names)
and refuses another. stdout carries only the protocol; its one line of status goes to stderr.

## The docs server

This site also runs as one image in your own cluster (see `deploy/openshift` in the docs
repository): the site, the pages as Markdown, and an MCP server at `/mcp` with the tools above.
An agent connected to it reads the current pages without a new Reflowfy release. The same server
publishes `/llms.txt` (an index of the pages) and `/llms-full.txt` (every page in one file) for
agents that only fetch URLs, and is where `reflowfy docs update` downloads from.

Give its address once, in `REFLOWFY_DOCS_URL` or `--docs-url`, and `reflowfy skill install` /
`reflowfy init` point the project's agents at it.

## reflowfy skill install

Write the agent context into an existing project:

```bash
reflowfy skill install [PATH] [--agent claude|opencode|both] [--docs remote|local|none] [--docs-url URL] [--force]
```

| Argument / option | Default | Description |
|---|---|---|
| `PATH` | `.` | Project directory (must exist). |
| `--agent` | `both` | Which tool to write for: `claude`, `opencode` or `both`. |
| `--docs` | `remote` when the docs server is known, else `local` | How the agents read the pages: `remote` (the docs server's `/mcp`), `local` (`reflowfy mcp`, offline) or `none`. |
| `--docs-url` | `$REFLOWFY_DOCS_URL` | The docs server's address, for `--docs remote`. |
| `--force` | off | Also overwrite an existing `AGENTS.md` / `CLAUDE.md` and `reflowfy-docs` MCP entry. |

What it writes:

| File | `claude` | `opencode` | `both` |
|---|---|---|---|
| `AGENTS.md`: project rules and commands for any agent | yes | yes | yes |
| `CLAUDE.md`: one line, `@AGENTS.md`, so Claude Code reads `AGENTS.md` | yes | | yes |
| The skill: `SKILL.md`, the workflow, the rules and which page to read when | `.claude/skills/reflowfy/` | `.opencode/skills/reflowfy/` | `.claude/skills/reflowfy/` (OpenCode reads it too) |
| The `reflowfy-docs` MCP server | `.mcp.json` | `opencode.json` | both |

The MCP entry, by `--docs`:

```json title=".mcp.json, --docs remote"
{"mcpServers": {"reflowfy-docs": {"type": "http", "url": "https://docs.example.com/mcp"}}}
```

```json title=".mcp.json, --docs local (in a uv project)"
{"mcpServers": {"reflowfy-docs": {"type": "stdio", "command": "uv", "args": ["run", "--quiet", "reflowfy", "mcp"]}}}
```

```json title="opencode.json, --docs remote"
{"$schema": "https://opencode.ai/config.json", "mcp": {"reflowfy-docs": {"type": "remote", "url": "https://docs.example.com/mcp", "enabled": true}}}
```

Outside a uv project (no `pyproject.toml`) the local command is `reflowfy mcp` itself.

- **The skill folder belongs to Reflowfy.** It is rewritten on every install: run
  `reflowfy skill install` again after upgrading Reflowfy to refresh it. A file in it that this
  version does not ship is **removed**: the `docs/` pages earlier releases copied there (the
  pages now come from the MCP server) and the older `references/` folder. Don't keep your own
  files there.
- **`AGENTS.md` and `CLAUDE.md` are yours.** They are written only when missing, so you can edit
  them; `--force` replaces them.
- **`.mcp.json` and `opencode.json` are shared.** The `reflowfy-docs` entry is added beside your
  other servers and settings; an existing `reflowfy-docs` entry is kept unless `--force`. A file
  that is not valid JSON is left alone, with a warning.

The command reports each file it wrote and where the agents read the pages:

```
  ✅ Created AGENTS.md
  ✅ Created CLAUDE.md
  ✅ Created .claude/skills/reflowfy/SKILL.md
  ✅ Created .mcp.json
  ✅ Created opencode.json
  📚 Docs: https://docs.example.com/mcp
```

## In `reflowfy init`

`reflowfy init` installs the same context, controlled by `--agent`, `--docs` and `--docs-url`:

```bash
reflowfy init my_project                   # both tools; docs from $REFLOWFY_DOCS_URL's server, else reflowfy mcp
reflowfy init my_project --agent claude
reflowfy init my_project --docs-url https://docs.example.com
reflowfy init my_project --docs local      # reflowfy mcp, offline
reflowfy init my_project --agent none      # no agent files
```

## What the agent is told

The scaffolded `AGENTS.md` points the agent at the skill and the `reflowfy-docs` MCP tools (or
at `reflowfy docs` when its tool has neither), lists the commands to use
(`reflowfy test <pipeline> --no-input --json -p key=value`, `reflowfy new …`, `uv run pytest`,
`uv add`), and sets a few rules: typed parameters, no per-execution state on the pipeline
instance, credentials through `secret("ENV")`, and a test with `reflowfy.testing.run_pipeline`
for every pipeline. The skill's workflow is: scaffold with `reflowfy new`, write the hooks, check
with `reflowfy test`, add an offline test, and run the full stack only when asked. It names the
page to read for each kind of task by id, which the agent passes to `get_page`.
