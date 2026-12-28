# Planning a new feature

A new feature is planned, read by three agents that did not write the plan, and approved by the
user before anything is built. A bug fix, a clean-up, a console change or a small addition to
something that is there skips this: its coverage map says why, `no_plan = "a bug fix: <which>"`.
When in doubt whether something is a feature: does a user write or see something new? Then plan it.

1. **Learn what is there.** Read `docs/reference/README.md` and
   the files of the areas it touches, `docs/factory/rulings.md`,
   `docs/factory/known-mistakes.md` and the rules files
   (`.claude/rules/`) of the areas it touches. Read the code of the nearest feature that exists:
   the new one should look like it.
2. **Write the plan.** `python3 scripts/feature_plan.py new docs/plans/<feature>.md` makes it, with
   its sections. Copy the user's own words into "The request": the readers start with an empty
   context, so what was only said in the chat is lost to them. The user story and what the user writes come first; the rest follows from them.
   "The steps" cuts the
   work into small pull requests (`docs/feature-workflow.md`, "Small pull requests").
   The table asks what happens with every feature Reflowfy has: find out in the code, do not
   guess. Run the example: a pipeline that does not register is no example. Do not ask the user yet, unless the request can mean two different features.
3. **Three readers**, each a fresh agent that gets only what
   `python3 scripts/feature_plan.py prompt <reader> <plan>` prints. Run them side by side.

   | Reader | Asks |
   |---|---|
   | `user` | Can I write my pipeline from this plan alone, and is it what I need? |
   | `expert` | Is each line of the table true in the code? |
   | `skeptic` | Is it needed, what is the smaller way, what hurts later? |

4. **Mend the plan**, and note under "What the readers found" what each found and what changed. A
   reader that found a blocker reads again: a fresh agent with `prompt <reader> <plan> 2` and the reader's first report. There is no third round:
   what is still open, or where two readers want opposite things, becomes a question for the user.
5. **Show the user one plan**, when `python3 scripts/feature_plan.py check <plan>` finds nothing
   missing: as a document they can comment on, with the questions first in the message. Only the
   user approves. Then write `Status: approved by the user on <date>` in it, and their answers in
   the plan; an answer that later changes would run into also goes in `rulings.md`.
6. **Build it.** Each promise becomes a `[[cover]]` entry, and the map names the plan and
   the step: `plan = "docs/plans/<feature>.md"`, `step = 1`. One step is one pull request, with a map
   of its own (`docs/features/<feature>-<step>.toml`). The review reads the code against that step of the plan. If building
   shows that something the user approved cannot be, stop and ask; do not change it quietly.

`FEATURES` in `scripts/feature_plan.py` is the list of the table. A feature that adds something
every later plan must think of adds its row there, and its row and file to `docs/reference/`.

**After each feature**, ask what the planner, a reader or the reviewer got wrong because nothing told
them. If a check can decide it, write the check (`tests/unit/test_house_rules.py`, or a type that
makes the mistake impossible) and no sentence. Else put it in the document it belongs to: what Reflowfy does in `docs/reference/`, how the
code works in `.claude/rules/`, what the user decided in `rulings.md`, a mistake made twice in
`known-mistakes.md`.
