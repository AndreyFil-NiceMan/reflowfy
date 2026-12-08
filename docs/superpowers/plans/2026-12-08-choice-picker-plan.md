# Plan: pick a parameter's value from a list in `reflowfy test`

Date: 2026-12-08. Status: done. `reflowfy/cli/select.py`, wired into `cli/commands/preview_inputs.py`.
Differences from the plan below: Esc and Ctrl-C exit 1 ("Aborted!", as the other prompts'
Ctrl-C does), not 130; and a read from the terminal is split into keys (`split_keys`),
since a held-down arrow or fast typing arrives as one chunk (`click.getchar` reads up to 32
bytes) and was ignored as one unknown key.

## The problem

A parameter declared with a fixed set of values:

```python
class DeployParams(RuntimeParams, total=False):
    env: Annotated[NotRequired[Literal["dev", "staging", "prod"]], Param("target", default="dev")]
```

becomes `PipelineParameter.choices` (`params_from_typeddict`, `core/abstract_pipeline.py`).
`reflowfy test` then prints `choices: ['dev', 'staging', 'prod']` and asks you to **type** one
(`collect_params`, `cli/commands/preview_inputs.py`). A typo is refused and asked again. The
values are known, so you should be able to move through them with the arrow keys and press Enter.

## What it will look like

```
  env (target)  str, choices: dev, staging, prod
    → env
      dev   (default)
    ❯ staging
      prod
```

- **↑/↓** (also `k`/`j`) move the cursor; **Enter** picks. **Home/End** jump to the ends.
  Typing a digit `1`–`9` jumps to that row.
- The cursor starts on the **default**, if there is one, else on the first value.
- An **optional parameter with no default** gets one more row, `(leave unset)`, as Enter does
  today. A required one doesn't get that row.
- After picking, the menu collapses to the same line other params print:
  `env = 'staging'`.
- **Ctrl-C** aborts as it does today ("Aborted!", exit 1). **Esc** also aborts; Enter is how you accept.
- Non-string choices (`Literal[1, 2, 3]`, `Literal[True, False]`) show their `repr` and return
  the real value, so no conversion is needed.

The same picker replaces the numbered menu shown when a file holds several pipelines
(`resolve_pipeline`: "Select pipeline number").

## When it is not shown (no change in behaviour)

- `-p env=prod` on the command line: used as it is, still checked against the choices (exit 2 if
  not one of them, as now).
- `--no-input`: the default, or exit 2 if the parameter is required.
- **stdin or stdout is not a terminal** (piped input, CI, the `tests/cli` subprocess suite): the
  current typed prompt stays, and it also accepts a row **number** (`2` → `staging`) as well as
  the value. Scripts and tests that feed answers on stdin keep working.
- `REFLOWFY_NO_MENU=1` forces the typed prompt in a terminal too, for terminals where raw key
  reading misbehaves.

## How it is built

**No new dependency.** Click (already installed with typer) reads one key at a time with
`click.getchar()` on Linux, macOS and Windows, including arrow keys. Rich (already used for every
prompt) draws the menu with `rich.live.Live`, which redraws it in place. questionary/InquirerPy
would also work, but they pull in prompt_toolkit for a single prompt in a package that also
ships in the service images.

New module `reflowfy/cli/select.py`:

| Piece | What it is | Why separate |
|---|---|---|
| `KEYS` | maps the raw sequences to actions: `"\x1b[A"`/`"\xe0H"` → up, `"\x1b[B"`/`"\xe0P"` → down, `"\r"`/`"\n"` → enter, digits, Home/End, Esc, Ctrl-C | each platform sends different bytes |
| `step(state, key) -> state` | pure: cursor index, done or aborted | unit-testable with no terminal |
| `render(options, state) -> Text` | pure: the rows, cursor, `(default)` mark | snapshot-testable |
| `select(title, options, default=None, allow_unset=False) -> Any` | the loop: `Live(render)`, `getchar`, `step` until done | the only part that touches the terminal |
| `interactive() -> bool` | `sys.stdin.isatty() and sys.stdout.isatty() and not REFLOWFY_NO_MENU` | one decision point |

In `preview_inputs.py`:
- `collect_params`, step 3: `if param.choices and interactive(): value = select(...)`, then skip
  the typed loop. The `(leave unset)` row returns a sentinel → `continue`, as Enter does now.
- The typed fallback: `_type_problem` also accepts `1..N` when `choices` is set, and maps the
  number to the value before checking.
- `resolve_pipeline`: the same `select` over the pipeline names when `interactive()`; the
  numbered prompt otherwise (unchanged).

Bool parameters keep `Confirm` (y/n already takes one key). Optional bools without a default keep
`_ask_optional_bool`.

## Tests

1. **Unit, `tests/unit/test_cli_select.py`** (no terminal):
   - `step`: down/up, wrapping (or stopping) at the ends, Home/End, digit jumps (an out-of-range
     digit is ignored), Enter, Esc, Ctrl-C. Run with POSIX and Windows key bytes.
   - `render`: the cursor row, the `(default)` mark, the `(leave unset)` row, and non-string
     values shown as `repr`.
   - `select` with `click.getchar` patched to a key sequence: it returns the value under the
     cursor; the cursor starts on the default; the unset sentinel works; Ctrl-C raises `Abort`.
   - `collect_params` with `interactive()` patched True: a `Literal` param goes through `select`,
     a non-choice param does not, `-p` and `--no-input` never open it.
   - Typed fallback: `2` → the second choice; `0` and `9` are refused and asked again.
2. **Real CLI in a pseudo-terminal, `tests/cli/test_choice_picker.py`.** Start `reflowfy test`
   under `pty` (stdlib) in a scaffolded project with a `Literal` param, send `↓ ↓ Enter`, and read
   `--json`: `params.env == "prod"`. Also: Enter alone gives the default; the 2-pipelines file
   picks the second pipeline with `↓ Enter`. POSIX only (`pty`); skipped on Windows.
3. **Existing `tests/cli` stdin tests** stay as they are: no terminal, so they exercise the typed
   fallback, plus one new case that answers with a number.

## Docs

- `CLAUDE.md`, the `reflowfy test` bullet: choices open a picker in a terminal, numbers or values
  are typed otherwise, and `REFLOWFY_NO_MENU`.
- `docs/TESTING_PIPELINES.md` (or the CLI guide): one short example with a `Literal` param.

## Observability

Interactive CLI input only: no job state, log line, stat or metric changes. Nothing to wire.

## Not in this plan (say if you want it)

- **`List[Literal[...]]`, a multi-select** (space to toggle). Today
  `params_from_typeddict` reads only a top-level `Literal`, so a list of choices has no `choices`
  at all; supporting it means a change there too (and in `/run` validation) and a checkbox picker.
- Type-to-filter for long choice lists (say 20+ values).

## Order

1. `cli/select.py` + its unit tests.
2. Wire into `collect_params` and `resolve_pipeline`; the numeric fallback.
3. The pty tests in `tests/cli`.
4. Docs.

One PR, about 250 lines plus tests.
