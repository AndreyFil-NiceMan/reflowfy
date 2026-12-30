# Plan: a datetime parameter in the pipeline's own time zone and format

Status: approved by the user on 2026-12-30

## The request

"In what format the date parameter in runtime params come in?" (2026-12-29). Then: "The new datetime parm is a allways with
z , utc , I want to be able to control it  make me a plan and show it to me" (2026-12-30). It is about `Param(format="datetime")`
of `docs/plans/date-params.md`, released since 1.3.2.

How it is read here: the **pipeline's author** controls in which time zone, and in which text format, the hooks get the moment.
The other reading, that whoever starts the run picks the zone in the form, is under "What is left out".

## The user story

As a pipeline author whose database holds local times, I want to say that a datetime parameter comes in Asia/Jerusalem time,
written as my database or my API writes it, so that
I can put `{{ since }}` in the query and need no conversion in the code.

Today the hooks and templates get the text exactly as it was sent. The console always sends UTC, `2026-12-27T15:30:00Z`; an API caller may send
`+02:00`, so one pipeline can see both. An author who needs local time converts it:
in PostgreSQL in the query, `{{ since }}::timestamptz AT TIME ZONE 'Asia/Jerusalem'`; elsewhere with three lines of Python in each hook
that reads it.

## What the user writes and sees

```python
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, sql_source

ISRAEL = "Asia/Jerusalem"
SHOP_TIME = "%Y-%m-%d %H:%M:%S"


class ChangedOrdersParams(RuntimeParams, total=False):
    since: Required[
        Annotated[str, Param("Updated from here", format="datetime", timezone=ISRAEL, text_format=SHOP_TIME)]
    ]
    until: Annotated[
        NotRequired[str], Param("Up to here", format="datetime", timezone=ISRAEL, text_format=SHOP_TIME)
    ]


class ChangedOrders(AbstractPipeline[ChangedOrdersParams]):
    name = "changed_orders"

    def define_source(self, runtime_params: ChangedOrdersParams):
        query = "SELECT * FROM orders WHERE updated_at >= {{ since }}::timestamp"  # 2026-12-27 17:30:00
        if "until" in runtime_params:
            query += " AND updated_at < {{ until }}::timestamp"
        return sql_source("postgresql://localhost/shop", query, id_column="id")

    def define_transformations(self, records, runtime_params: ChangedOrdersParams):
        return []

    def define_destination(self, records, runtime_params: ChangedOrdersParams):
        return console_destination()
```

Two new options, on `Param` and on the hand-written `PipelineParameter`, only with `format="datetime"`:

| Option | Type, default | Meaning |
|---|---|---|
| `timezone=` | a zone's name as `"Asia/Jerusalem"` or `"UTC"`, default `None` | The hooks get the moment in that zone, summer time included. `None`: the text as it was sent, as today. |
| `text_format=` | text of `strftime` codes, default `None` | How it is written. `None`: `2026-12-27T17:30:00+02:00`, and `Z` for UTC. Needs `timezone=`. Codes: `%Y %m %d %H %M %S %f %z %%`; anything else is written as it is. `%Y` is always four digits; `%z` writes `+0200`, without a colon. |

What was picked, 17:30 in Israel, sent as `2026-12-27T15:30:00Z`:

| Declared | Every hook and template gets |
|---|---|
| `format="datetime"` | `2026-12-27T15:30:00Z` |
| `timezone="UTC"` | `2026-12-27T15:30:00Z`, also when a caller sent `+02:00` |
| `timezone="Asia/Jerusalem"` | `2026-12-27T17:30:00+02:00` |
| `timezone="Asia/Jerusalem", text_format="%Y-%m-%d %H:%M:%S"` | `2026-12-27 17:30:00` |
| `timezone="Asia/Jerusalem", text_format="%d/%m/%Y"` | `27/12/2026` |

The value stays text: parameters travel as JSON. `validate_parameters`, `define_source`, the steps, the destination and the end-of-run
hooks all see the same text. **These shapes cannot be changed later** without breaking every pipeline that uses them. What
`text_format=` does not write is cut off: with `"%d/%m/%Y"` the pipeline gets the day and not the 17:30. With `timezone=` alone a fraction of a second stays as it was sent.

**What a caller sends does not change**: always a moment with its zone, `2026-12-27T15:30:00Z` or `+02:00`. That goes for the API, `-p`, a
`default=`, a schedule and `start_pipeline` too. Text in the pipeline's own format is refused there, since without a zone nobody can tell which moment it means.

**In the console** the picker stays on the reader's own clock. Under the field, after `Sent as 2026-12-27T15:30:00Z`, it says what
the pipeline gets: `The pipeline gets 2026-12-27 17:30:00 (Asia/Jerusalem)`. The run's page shows the parameters as they were sent, and Run again sends those.

| Mistake | What they are told |
|---|---|
| `timezone="Israel Time"`, `""`, `"+02:00"`, `"localtime"`, or a `ZoneInfo` object | `ChangedOrdersParams.since: timezone= is a zone's name, as "Asia/Jerusalem" or "UTC", got 'Israel Time'` |
| `timezone=` or `text_format=` without `format="datetime"` | `ChangedOrdersParams.since: timezone= and text_format= are for format="datetime"` |
| `text_format=` without `timezone=` | `ChangedOrdersParams.since: text_format= needs timezone=, the zone it is written in` |
| `text_format="yyyy-MM-dd"`, `"%B"` or `""` | `ChangedOrdersParams.since: text_format= is written with %Y %m %d %H %M %S %f %z, as "%Y-%m-%d %H:%M:%S", got 'yyyy-MM-dd'` |
| `text_format="%Y-%m-%dT%H:%M:%SZ"` with any zone but UTC, or one that ends in a fixed `+02:00` with any zone | `ChangedOrdersParams.since: text_format= ends in a fixed 'Z', which is wrong for Asia/Jerusalem; write %z, or timezone="UTC" for a Z` |
| `format="%Y-%m-%d"` | Today's message, which now ends `; for the way it is written: text_format=` |
| A caller sends `2026-12-27 17:30:00` | Today's message: `Parameter 'since' must be a date and time with a zone, as 2026-12-27T15:30:00Z, got '2026-12-27 17:30:00'` (422) |
| A caller sends `9999-12-31T23:59:59Z`, which is in the year 10000 there; or, where the offset is written, a moment before zones had whole minutes (`1900-01-01T00:00:00Z` is `+02:20:40`) | `Parameter 'since' cannot be written in Asia/Jerusalem time, got '9999-12-31T23:59:59Z'` (422) |

The declaration's mistakes are told at registration. A hand-written `PipelineParameter` with such a mistake is listed by `reflowfy validate`, and only its own runs are refused, as for a wrong `format`.

**Said in the docs**: text without a zone names two moments in the hour that repeats when summer time ends. Elasticsearch reads
text without a zone as UTC, so for `elastic_source` use `timezone=` alone, or nothing. Hand a moment to another pipeline with `timezone=` alone too. `Etc/GMT+2` means two hours *behind* UTC.

## How it fits what is there

| Feature | Answer | What happens |
|---|---|---|
| Sources and cutting into jobs | works | `{{ since }}` is the converted text, bound as text in SQL, as today. |
| Transformations | works | They read the converted text. |
| Destinations and fan-out | works | The same. |
| Retries | not affected | A job carries the converted text. |
| Rate limits and parking | not affected | `define_rate_limit` gets the converted text. |
| Duplicate protection | works | With a limit: where the parameter's text is part of what is hashed (the record, the destination, a `dedup_key` function, `job(records, since=…)`), adding `timezone=` to a deployed pipeline changes the hash, and records sent before can be sent once more. The docs say so. |
| Stopping and retrying a run | works | Retried jobs keep the text they have. End-of-run hooks get it converted from the stored, sent text. |
| DLQ | works | The entry keeps what was sent; it is converted when the run starts. |
| Schedules | works | `ScheduledRun(params=)` is checked by `reflowfy validate` and converted when it runs. |
| Pipelines that start pipelines | works | The child converts by its own declaration. A value the parent has in its own `text_format=` is refused, never guessed, by `start_pipeline` and by `run_pipeline` in an end-of-run hook alike; one with `timezone=` alone passes. |
| Secrets | not affected | A refusal hides the value of a parameter with a credential's name, as today. |
| `reflowfy test` and the testing toolkit | works | Same conversion, in `-p`, the prompt, `run_pipeline` and `make_params`. A fixture will save what was sent (today it saves the defaults applied), so it is converted when it is replayed. |
| Local and distributed mode | works | Converted on the manager, before the jobs are cut; the workers get finished text. A job's own params (`job(…, since=…)`) are the author's and stay as they are. |
| HTTP API | works | `GET /pipelines` adds `timezone` and `text_format` to the parameter. The run route's schema stays `date-time`, which is what it takes. |
| Web console | works | One line under the field. Runs hold what was sent, always with a zone, so Run again needs no change. |
| Logs, metrics and history | not affected | No new outcome. The run's row keeps the parameters as sent. |
| Deploy and upgrade | works | No database change. Upgrade the API, the manager and the workers before a pipeline uses the options: an older one cannot load `Param(timezone=)`. New dependency `tzdata` (zone names, data only), for images and Windows machines without them; an air-gapped mirror must carry it. |
| The docs site | works | `pipeline-parameters.md`, a part "In your own time zone". |

In the code: `AbstractPipeline.apply_defaults`, which every way in already calls before it validates (a run, the DLQ, schedules, a
started pipeline, the end-of-run hooks, the testing kit), also converts. One helper on `PipelineParameter` does it, and
`validate` asks the same helper, so the two cannot disagree. Until the check is over the result is a marked `str`, which a second
`apply_defaults` leaves and `validate` takes; text that only looks like it is refused. Right after the check the mark is taken off, in `resolve()`, the end-of-run hooks and
the testing kit, so every hook gets a plain `str` and what it hands to another pipeline is checked as any caller's text. Rows and the DLQ hold what was
sent. A value that cannot be read, or written in the zone, is left for `validate` to refuse, never raised. Two places need the conversion added: the
run of `reflowfy test` (`build_flat_params`) and the saved fixture (`testing/fixtures.py`).
Tried on 2026-12-30 with a small pipeline: `validate_parameters` and the hooks got `2026-12-27 17:30:00`, and the same text sent by a caller was refused.

## What is left out

- **The person who starts the run picks the zone.** They pick on their own clock and the moment is the same whatever the zone. A pipeline that needs their zone can take it as a second parameter.
- One zone for the whole project or pipeline: a constant does it, as `ISRAEL` above.
- Text in the pipeline's own format as input (`-p "since=2026-12-27 17:30:00"`): a stored run would hold a time without its zone, and Run again from another country would shift it.
- A template filter, `{{ since | tz("Asia/Jerusalem") }}`: it helps in templates only, not in the hooks.
- A `datetime` object, or a number (`epoch_millis`): the parameter is declared `str` and travels as JSON.
- `format="date"`: a day has no zone.
- Elasticsearch's own pattern letters (`yyyy-MM-dd`): the pipeline is Python, and so is `strftime`.
- Milliseconds alone: `%f` writes six digits.

## What changes for existing users

Nothing until they write `timezone=`. A parameter without it still arrives as it was sent.

## How we know it is done

1. Each row of the table "every hook and template gets" holds: winter, summer, both sides of the two clock changes, a sent `+05:30`, a fraction of 1 to 9 digits, the years 1, 1900 and 9999. (unit)
2. Each mistake of the table gives its message in both forms; a hand-written one raises nowhere and refuses only its own runs. (unit)
3. A run started with `15:30:00Z` reaches the source's template, the steps and the end-of-run hook as `17:30:00`, and its row keeps what was sent. (e2e)
4. One declaration gives the same text on every way in: a run, a default, a schedule, the DLQ, `start_pipeline`, `reflowfy test -p`, a replayed fixture, read inside a hook as a plain `str`. A parent's value in its own format is refused by a child with another zone, another format or none, from a step and from an end-of-run hook. (unit)
5. A parameter without `timezone=` arrives as it was sent, `+02:00` too. (unit)
6. `GET /pipelines` carries both options. (unit)
7. The console shows under the field the very text the pipeline gets, in another zone than the reader's and on both sides of a clock change. (browser)

## The steps

1. `timezone=` in the framework: the conversion, its mistakes, the API, `reflowfy test`, `docs/reference/` (promises 1 to 6 for it), with a small pull request in reflowfy-docs.
2. `text_format=` on top of it, with the mark and the fixture that saves what was sent, which only it needs (promises 1, 2, 4 and 6 for it), with its lines in reflowfy-docs.
3. The console's line under the field (promise 7), with a sentence in reflowfy-docs.

Each is fit to release without the next.

## Questions for the user

None open. Answered on 2026-12-30: 1 (a) and 2 (a), the zone and the text format, set by the author.

1. **Who controls it?** (a) The pipeline's author, in the code: recommended, and what this plan builds. (b) Whoever starts the run, with a zone list in the form: two runs of one pipeline could then get different zones, and the picker changes.
2. **How much?** (a) The zone and the text format: recommended, for APIs and databases that refuse `+02:00`; it departs from the ruling of 2026-12-27 that the text is in Elasticsearch's format. (b) The zone alone, `2026-12-27T17:30:00+02:00`: step 2 is not built; PostgreSQL's `::timestamp` takes that text already. (c) Neither, only a recipe in the docs with the conversion as it is done today.

## What the readers found

Round 1: none passed it. Text in the pipeline's own format was taken as input and converted a second time: several formats (`+02:00` written
by hand, `%d/%m`, a zone without a time) gave another moment then, and a run that held such text would have been shifted by Run again in the console, or read in another zone by a child pipeline. Now
only a moment with a zone is taken, and it is converted once. Also changed: `output=` is called `text_format=`; the workers do need the new
version; moments at the end of time are refused with a message; the console shows the text itself; the limit with duplicate protection; `tzdata` on every system; three
steps for two; and the two ways it can be done today are named.

Round 2: the skeptic passed it, and would build the zone alone (question 2). The user and the expert each had one blocker left, solved here as
they proposed; there is no third round, so nobody has read these two again: the mark went along when an end-of-run hook handed its value to another
pipeline, which then took it in the wrong zone (now the hooks get plain text); and the years 1 and 1900 were written in a way PostgreSQL misreads
(now four digits, or refused).

- user: open: its last blocker is solved as it proposed, and not read again
- expert: open: its last blocker is solved as it proposed, and not read again
- skeptic: pass
