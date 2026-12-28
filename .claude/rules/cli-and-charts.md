---
paths:
  - "reflowfy/cli/**"
  - "reflowfy/helm/**"
  - "reflowfy/templates/**"
  - "reflowfy/agent/**"
  - "tests/cli/**"
---

# The CLI, scaffolding and Helm charts

`tests/cli` runs the venv's `reflowfy`, or with `REFLOWFY_CLI_FROM_SOURCE=1` (CI) the source. The
in-process tests, `tests/unit/test_cli_*.py`, fake `shutil.which` for docker, kubectl and helm;
mark a test `real_tools` to opt out.

- **`reflowfy/cli/`** — `typer` app (`main.py`); each subcommand registers itself from `commands/`
  (`init`, `new`, `run`, `build`, `check`, `deploy`, `test`). `reflowfy test` is `commands/test.py`
  (running batches, fixtures) + `preview_report.py` (options, `BatchReport`, rendering) +
  `preview_inputs.py` (finding the pipeline, collecting params). `--json` writes only the report to
  stdout (anything a pipeline prints, and the CLI's own progress and errors, go to stderr: the
  console follows `sys.stdout`, which is stderr until the report; it is not muted, or an error
  before the report would be lost); each batch carries `jobs`. typer 0.29+ vendors its own click
  (`typer._click`; the lock pins 0.24, but `pip install reflowfy` gets the latest): never call
  context-dependent `click` functions (`click.get_current_context()` crashed `--json`); take `ctx:
  typer.Context`. `cli/select.py` raises `typer.Abort` (the separate click package's `Abort` is not
  caught by such a typer). Commands that shell out call `cli/utils.require_tool` first, so a missing
  docker/kubectl/helm is a one-line error, not a traceback. `build` and `run --build` then ask
  Docker for the base image with a limit of `DOCKER_ANSWER_SECONDS` (20): a Docker that takes the
  question and never answers used to hang them silently (map: `docs/features/silent-docker.toml`). A
  parameter with `choices` (a `Literal`), and the pipeline when a file holds several, is picked with
  the arrow keys (`cli/select.py`: pure `split_keys`/`step`/`render`, `select` reads keys with
  `click.getchar` and redraws with Rich `Live`) when stdin and stdout are a terminal and
  `REFLOWFY_NO_MENU` is unset; otherwise the typed prompt, which also takes a row number. `-p` and
  `--no-input` never open it. Tests: `tests/unit/test_cli_select.py`,
  `test_cli_test_command.py::TestChoicePicker`, and `tests/cli/test_choice_picker.py` (a real
  pseudo-terminal).
  `reflowfy test` adds a batch's jobs up, one line per step (`preview_report.total_steps` over
  `BatchReport.job_steps`; `-v` prints each job, `--json` keeps every job's steps), and its text log
  lines leave out the execution id and the tested pipeline's name (`TextFormatter.leave_out`; JSON
  and Elasticsearch lines keep them). `reflowfy run --build` uses Docker's cache; `run -d` prints
  the addresses `docker compose port` reports. The scaffolded `pyproject.toml` has `reflowfy[test]`
  in its `dev` group (the images sync `--no-dev`). Map: `docs/features/everyday-loop.toml`.
  The CLI and the manager look for `.env` from the current folder up (`find_dotenv(usecwd=True)`);
  a bare `load_dotenv()` starts at the installed package, in whatever project's `.venv` that is.
  `.env.pipelines` and `deploy/values.yaml` go with that `.env`: `project_file()`. Files for the user's
  project are written by `core/text_file.write_file`, which leaves no half behind.
  `init` exits 1 on the first file it cannot write; only `uv lock` failing is a warning.
  A project's root holds `src/pipelines/` (or `pipelines/` itself, for a project without `src/`; the
  folder is `PIPELINE_MODULE`'s), or at least a `src/`: `cli/project.components_dir()`. Elsewhere
  `new` writes nothing and exits
  1, and `new`, `test` and `validate` print `not_in_project()`: `Run: cd <the project>`, looking one
  folder down, then up. `reflowfy test` takes `*.py` as a path, from the current folder, else from
  `components_dir()` (`pipelines/x.py` in the root); anything else is a name, whatever folder has it.
  Map: `docs/features/test-from-the-root.toml`. With no name it lists the pipelines (exit 2, or 1 when a file
  of the project is broken);
  `did_you_mean` is the one "closest name" hint. A new command needs a place in `main._BY_USE` (the
  order of `--help`) and a first docstring line that fits one row. Map:
  `docs/features/finding-your-way.toml`.
  **Who decides a chart setting** (`cli/helm_values.py` `HelmValues`), weakest first: chart defaults,
  deploy's own and `.env`, `deploy/values.yaml` (read when present; `reflowfy init` writes it, all
  commented out), `--values/-f` files, an option typed on the command line, `--set`. Helm ranks every
  `--set` above every `-f`, so `put` leaves a weaker setting out of `--set` when a file has it, and
  prints which one is not used. A check in `deploy.py` (Kafka, SASL, KEDA, token) must ask
  `values.get`/`is_on`, by chart key (options are mapped in `deploy_values.OPTIONS`), never the
  option alone, or it ignores the file. The chart prefers an
  `existingSecret` over the plain value, so such a pair goes through `put_credential`, which leaves the
  weaker one out. `.env` settings without
  an option are in `CHART_VALUES` (`cli/deploy_values.py`), run history in `HISTORY_VALUES` beside
  it; both are
  sent with `put` like the rest (`put_history`), never with a bare `--set`.
  Credentials (`is_secret_key`) go in a 0600 file passed last, never in `--set`. `--dry-run` runs
  `helm template` and prints each setting with its source; Secret data and variables named like a
  credential are hidden. No message quotes a value or a line of the file: it can hold a password.
  Another disk size or
  storage class for an existing database is refused before Helm runs. Map:
  `docs/features/helm-control.toml`.
  **Chart settings.** `api`, `reflowManager` and `worker` each take `extraEnv`, `extraEnvFrom`, node
  placement,
  labels, annotations, a service account and volumes; top-level `extraEnv`/`extraEnvFrom` reach all three. A
  service's own variables are a named template (`reflowfy.<service>.env`) that `reflowfy.env` merges
  with the user's: a name of the chart's own is replaced in place (a name twice in one container
  loses one of them on an upgrade, and `$(DATABASE_PASSWORD)` needs the variable before it). So a
  new variable goes
  in that template, never after it. A new setting goes in `values.yaml` **and** `values.schema.json`,
  which refuses unknown names (`postgresql` and `global` are open: Bitnami's);
  `test_the_schema_knows_every_setting_of_the_chart` compares them with the templates. Large numbers
  go through `int64`, else 1000000 from a values file is written `1e+06`. What the three pods share
  is in `_helpers.tpl` (`reflowfy.podMetadata`, `podCommon`, `waitFor`). Try KEDA without a cluster:
  `k3s server --disable-agent`, KEDA's CRDs and its operator image on the host network do
  0 to 1 and back. Map: `docs/features/helm-control.toml`.
  `reflowfy deploy --platform openshift|kubernetes` (`DEPLOY_PLATFORM`, default `openshift`): both
  run the same `helm upgrade --install`; `openshift` then runs `oc expose` for the two Routes,
  `kubernetes` (Rancher, any cluster) never calls `oc expose`, passes
  `--api-host`/`--manager-host`/`--ingress-class`/`--ingress-tls-secret` to the chart's `ingress.*`
  (`templates/ingress.yaml`, rendered only for the hosts given) and turns on
  `postgresql.primary.podSecurityContext` (fsGroup): without it the Bitnami image cannot create its
  data directory on a root-owned volume (seen on k3s; OpenShift's SCC supplies the group). Only the
  pod context: the container one makes the root filesystem read-only, untested with the official
  `postgres` image `.env` names. Helm stays the installer rather than `helm template | kubectl
  apply`: the chart's `lookup` keeps the rate-scheduler token across upgrades. Behind the Ingress,
  the chart sets `FORWARDED_ALLOW_IPS=*` on the API and the manager (uvicorn otherwise ignores
  `X-Forwarded-Proto` and redirects https clients to http, which costs them the token: 401) and a 5
  s `preStop` sleep (without it a redeploy answered 502 for 1-2 s); `NOTES.txt` warns when the TLS
  secret does not exist. Tried on k3s with nginx and Traefik. Maps:
  `docs/features/deploy-kubernetes.toml`, `deploy-kubernetes-tls.toml`. The bundled PostgreSQL's
  disk size cannot change on an existing StatefulSet (the chart's default went 1Gi → 10Gi in 1.1.17
  and broke every upgrade half way), so `existing_database_disk` reads it (and its storage class)
  from the cluster (`cli/utils.ask_cluster`: kubectl, else oc) and passes it on.

**Never change a default under `volumeClaimTemplates` or another immutable field without that.**
Map: `helm-control.toml`. An API server without pods is enough to try upgrades: `k3s server --disable-agent`.

- **`reflowfy/helm/reflowfy/`** — the one packaged Helm chart (api, reflow-manager, worker), used by
  `reflowfy deploy` for OpenShift/Kubernetes (KEDA-autoscaled workers). A service's pods get no
  Kubernetes token (`<service>.automountServiceAccountToken`, off); the collector's does, it lists
  the pods to scrape. The API waits for the manager only: it must start while Kafka is down.

## Agent context (skill, AGENTS.md, the reflowfy-docs MCP server)

Coding agents read the documentation **only from the reflowfy-docs server**
(github.com/AndreyFil-NiceMan/reflowfy-docs: the docs site's image, which serves the site and an MCP
server at `/mcp` with `list_pages` / `get_page` / `search_docs`). The package holds no pages:
`reflowfy/agent/content/` is `SKILL.md` and `AGENTS.md`, nothing else (the bundle in the wheel, its
cache, `reflowfy docs`, `reflowfy mcp` and `scripts/sync_agent_docs.py` were removed on 2026-12-14;
those commands now exit 2 like any unknown one). `reflowfy skill install [path] --agent
claude|opencode|both --docs-url URL` and `reflowfy init --agent/--docs-url` (agent default `both`,
`none` skips) write `AGENTS.md`, `CLAUDE.md` (`@AGENTS.md`), the skill folder with **only
`SKILL.md`** (`.claude/skills/reflowfy/`, which OpenCode v2 reads too, or
`.opencode/skills/reflowfy/`) and the `reflowfy-docs` entry (not `memory`: Claude Code reserves it)
`<url>/mcp` in `.mcp.json` (`type: http`) and/or `opencode.json` (`type: remote`). The address is
`--docs-url`, else `REFLOWFY_DOCS_URL` (`agent.resolve_docs_url`; a trailing `/mcp` is dropped).
There is no default address (each OpenShift deployment has its own Route): with none, no entry is
written, the command prints how to add one, and `init` still succeeds. The skill folder is rewritten
on every install and anything in it this version does not ship is removed (the old `docs/` and
`references/`); `AGENTS.md`/`CLAUDE.md` and an existing MCP entry only when missing (`--force`,
which also replaces an old `reflowfy mcp` entry); a config that is not JSON is left alone and
reported. Log `agent_context_installed` carries `docs_mcp` (true only when every config the install
touched now holds this server's entry: false with no address, a kept entry or an unreadable config)
and the file counts. `SKILL.md` frontmatter stays `name` + `description`; it routes to pages by id
and tells the agent, when the MCP tools are missing, to ask the user to run `skill install --docs-url`.

**Changing the framework's public surface means updating the docs site**: reflowfy-docs checks its
pages' Python blocks and that `SKILL.md` routes only to real pages against the installed reflowfy
(its `agent/tests`); here `tests/unit/test_agent_context.py` checks only `SKILL.md`/`AGENTS.md`
(frontmatter, version, imports, MCP-only wording) and install. Tests: that file and
`tests/cli/test_agent_context.py`. Map: `docs/features/agent-docs-bundle.toml`. Spec: reflowfy-docs
`docs/superpowers/specs/2026-12-14-docs-mcp-server.md`.
