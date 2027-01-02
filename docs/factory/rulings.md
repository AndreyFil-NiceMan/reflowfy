# Rulings

What the user has already decided. Read it before asking; add a line when they decide something
that a later change would run into. Newest first. A later ruling replaces an earlier one: change
the line, do not keep both. How to ask: 2 to 4 choices, what each costs, the one you recommend.

Always the user's, whatever is written here: merging, releasing, changing behaviour users rely on,
deleting data, editing the gates.

## How we work

| Date | Ruling |
|---|---|
| 2026-12-31 | A new part of how agents work here is tried on past work first, against a bar set before the trial, and dropped if it misses. Tried and dropped: a gate where the author answers for every connected feature (it named the forgotten case in 6 of 12 past changes, bar 8 of 10), and an extra reader for the impact on other features (5 or 6 of 7 known faults, today's reader 6). Kept: the routes (`routes.md`). |
| 2026-12-27 | No big pull request: work is split into steps, each a small pull request of its own. |
| 2026-12-26 | A new feature gets a plan that planning agents check first; the user sees the end plan (user story, how it fits what the framework has) before it is built. Anything else starts without approval, as ruled on 2026-12-20. |
| 2026-12-26 | Gates by lane, a new test must fail on the old code, a reader that looks for bugs, rules kept in their area's file. Only a change that crosses services needs new Docker or distributed tests. |
| 2026-12-26 | Lauren Tan's practices are the model for how agents work here: a check before a sentence, a run before an argument, more agents last. |
| 2026-12-26 | Clean-ups of the framework touch comments in tests, not the tests themselves. |
| 2026-12-22 | No nightly end-to-end run on GitHub. |
| 2026-12-20 | The e2e gate keeps asking that every changed line is reached in the services. |
| 2026-12-20 | Watching a pull request is part of the change: do not ask whether to. |

## The product

| Date | Ruling |
|---|---|
| 2027-01-02 | The part of a record an `api_destination(per_record=True)` sends is chosen with `body=` (a function of the record, or one value), beside `body_field`. `@destination` still asks for `per_record=True`: making it optional was offered and not chosen. |
| 2026-12-31 | A date parameter is written `since: datetime` or `day: date`, and the hooks get that object. The zone is one attribute of the pipeline, `timezone`, default Israel time (`Asia/Jerusalem`), not a setting per parameter; cron schedules follow it too. `since + timedelta(days=1)` is 24 real hours. The `str` form of 2026-12-30 keeps working. |
| 2026-12-30 | The pipeline's author sets the zone and the text format in which the hooks get a moment (`timezone=`, `text_format=` in `strftime` codes). Who starts the run picks no zone; callers always send a moment with its zone, except a person typing in `reflowfy test`: there a time without one is on the pipeline's clock (2026-12-31). |
| 2026-12-27 | A date parameter is `Param(format="date")` or `"datetime"`, to the second, and its value is text in Elasticsearch's format. The console's picker is like Kibana's: a calendar, a list of half hours, a field for the exact time. |
| 2026-12-27 | Failed records of all runs together have one limit in PostgreSQL that the user can change (1 GB); past it a job with failed records fails whole. Their contents are deleted once their retry went well. |
| 2026-12-26 | Failed records: PostgreSQL stores only the failed ones, with a limit per job; past it the whole job fails. The console has a button that runs only those again. `record_key` on a pipeline names a record in errors and logs. |
| 2026-12-26 | On the Executions page a column's name opens its filter and its arrow sorts; several pipelines are picked in the Pipeline column. Filters and order are of every run, not of the page shown. No "A to Z" wording. |
| 2026-12-25 | Archaeologist lists only sources of the project's `sources/` folder marked `-> BaseSource`, never pipelines, and says nothing in the panel about the ones left out. It pushes plain values, `[2838, …]`. |
| 2026-12-24 | The whole web console is built with shadcn/ui. |
| 2026-12-24 | Archaeologist is a side panel of three steps, not fields on the page and not a modal. |
| 2026-12-24 | A push pipeline's hook is `define_source(self, records, runtime_params)`; no setting names the key of a pushed record (`record_key`, of 2026-12-26, names one in errors). |
| 2026-12-23 | In `reflowfy deploy` a values file wins over `.env`. |
| 2026-12-30 | On the console's Pipelines page the list has no descriptions (they are in the pipeline's panel), every folder starts closed, and a folder's name has no `/` after it. |
| always | The web console is for a PC only: no phone sizes. |
