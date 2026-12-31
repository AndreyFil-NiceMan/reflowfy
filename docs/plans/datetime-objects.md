# Plan: a date parameter as a real `datetime`

Status: approved by the user on 2026-12-31

## The request

"The date parm dx isn't good" (2026-12-31), a day after 1.3.5 shipped `Param(format="datetime", timezone=, text_format=)`
(`docs/plans/datetime-timezone.md`). A design review showed the same pipeline written both ways, and the user was asked "How should a
date parameter be written in a pipeline?" They chose **"Real datetime, zone on the pipeline"**: "You write `since: Required[datetime]` and
`timezone` once on the class; hooks get a real datetime. I write the plan for your OK first." The card also said: "Pipelines written the current
way keep working." Not chosen: "Keep text, make it shorter".

On the plan the user then said: "Please set it per pipeline , but the default is Israel time", "The cron get Israel time too", and "After that you can implement".

Earlier words that still hold: "The new datetime parm is a allways with z , utc , I want to be able to control it" (2026-12-30).

## The user story

As a pipeline author, I want a date parameter to be a Python `datetime` on my own clock, so that I can compare it, count with it and write it as I
like, with my editor's help and nothing new to learn.

Today it is text. The author nests `Required[Annotated[str, Param(...)]]`, repeats `timezone=` and `text_format=` on every parameter, and parses the
text again to count with it. The first thing they try, `since: Required[datetime]`, is refused. pyright finds no mistake in
`format="date", timezone="Nope"`.

## What the user writes and sees

```python
from datetime import datetime, timedelta

from typing_extensions import Required

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, sql_source


class ChangedOrdersParams(RuntimeParams, total=False):
    since: Required[datetime]
    until: datetime


class ChangedOrders(AbstractPipeline[ChangedOrdersParams]):
    name = "changed_orders"
    timezone = "Asia/Jerusalem"

    def validate_parameters(self, runtime_params: ChangedOrdersParams):
        errors = super().validate_parameters(runtime_params)
        if not errors and "until" in runtime_params:
            if runtime_params["until"] - runtime_params["since"] > timedelta(days=31):
                errors.append("at most 31 days at a time")
        return errors

    def define_source(self, runtime_params: ChangedOrdersParams):
        query = "SELECT * FROM orders WHERE updated_at >= {{ since }}"
        if "until" in runtime_params:
            query += " AND updated_at < {{ until }}"
        return sql_source("postgresql://localhost/shop", query, id_column="id")

    def define_transformations(self, records, runtime_params: ChangedOrdersParams):
        return []

    def define_destination(self, records, runtime_params: ChangedOrdersParams):
        print(f"since {runtime_params['since']:%d/%m/%Y}")  # since 27/12/2026
        return console_destination()
```

| Written | Every hook gets |
|---|---|
| `since: Required[datetime]`, optional: `since: datetime` in a `total=False` dict | a `datetime` with its zone (`ZoneInfo`), on the pipeline's clock: `datetime(2026, 12, 27, 17, 30, tzinfo=ZoneInfo("Asia/Jerusalem"))` |
| `day: Required[date]` | a `date` |
| `since: Annotated[datetime, Param("Updated from here", default="2026-01-01T00:00:00Z")]` | the same; `Param` only adds a description and a default, written as text |

`Optional[datetime]` and `datetime | None` are optional ones, as for the other types.

`timezone` on the pipeline is a zone's name. **Its default is `"Asia/Jerusalem"`** (the user's choice); a team elsewhere writes its own zone, or `timezone = "UTC"`.
It is the clock of the pipeline's `datetime` parameters and of its cron schedules. A `str` parameter with `format="datetime"` stays as it is today.

**Counting with it.** The value is a small subclass of `datetime`, so `isinstance`, pyright and every method work. It differs where Python's own class
goes wrong with a time zone, on the two nights the clock changes: every sum, difference and comparison goes by real time. Tried with a prototype in
Asia/Jerusalem, on Python 3.10, 3.13 and 3.14:

| Code | Python's own `datetime` | Here |
|---|---|---|
| `until - timedelta(hours=1)`, `until` = 03:00+03:00 on 2026-03-27 | 02:00+02:00, the same moment: an empty window | 01:00+02:00, an hour earlier |
| 01:45+03:00 `<` 01:15+02:00, half an hour later on 2026-10-25 | `False` | `True` |
| their difference | `-1 day, 23:30:00` | `0:30:00` |
| `+ timedelta(days=1)` from 13:00 on 2026-10-24 | 13:00 the next day | 12:00 the next day: 24 hours later (question 2) |

So `a + (b - a) == b` always holds, and windows cut by the hour, or a range cut into equal parts, leave no gap and no overlap. On every other night a day added keeps
the time. For the same time on another date, or a next midnight, the docs give `(midnight + timedelta(hours=36)).replace(hour=0, minute=0)`, or a `date` parameter.
What is computed from a parameter (`+`, `.replace()`, `.astimezone()`) is of the same class. A `date` parameter is a small subclass of `date` in the same way.
`str(since)`, `f"{since}"` and `{{ since }}` give `2026-12-27T17:30:00+02:00`, with a `T`, and `2026-12-27T15:30:00Z` in UTC.

**What a caller sends does not change**: `2026-12-27T15:30:00Z` or `+02:00`, from the console, the API, `-p`, a schedule. In Python code, `start_pipeline(params=)`,
`run_pipeline(params=)` and `make_params` also take a `datetime` with a zone, or a `date`. A hand-written `PipelineParameter` keeps `str` with `format=`.

**In a template** `{{ since }}` is the moment's text, `2026-12-27T17:30:00+02:00`, in SQL, Elasticsearch and URLs alike, and `{{ day }}` is `2026-12-27`.
`{{ since | urlencode }}` is right for a query string, and a method works too: `{{ since.strftime("%d/%m/%Y") }}`. Tried on PostgreSQL 16 with a session in UTC, a search from 17:30 in Jerusalem over rows at 17:29 and 17:31:

| Bound as | column `timestamp`, holding Israeli time | column `timestamptz` |
|---|---|---|
| text, as planned | 17:31, right | 17:31, right |
| a `datetime` object | 17:29 and 17:31, **wrong** | 17:31, right |

So a parameter's value is bound as its text, in a template and in `params=`, in planning and in the job. It is the text that `timezone=` on a `str` gives since
1.3.5, with the same limits: `{{ since }}::timestamptz` before `+ interval`, and `::timestamptz` for a `timestamp` column that holds UTC. MySQL, SQL Server and
Oracle are not tried. SQLite compares text, so there, and wherever the offset is refused, write `{{ since.strftime("%Y-%m-%d %H:%M:%S") }}`.
`{{ day }}` is text too, so `{{ day }}::date` before arithmetic. A `datetime` or `date` the author made is left alone: a lookup in a step binds it as an object, as today.
For "until now" write `until = runtime_params.get("until") or datetime.now(...)` and `params={"until": until.isoformat()}`.

| Mistake | What they are told |
|---|---|
| `timezone = "Israel Time"` on a pipeline with a `datetime` parameter | `changed_orders: timezone is a zone's name, as "Asia/Jerusalem" or "UTC", got 'Israel Time'` (at registration) |
| `Annotated[datetime, Param(format="datetime")]`, or `text_format=` | `ChangedOrdersParams.since is a datetime already: leave out format=; to write it another way: f"{since:%d/%m/%Y}"` |
| `Annotated[datetime, Param(timezone="Asia/Jerusalem")]` | `ChangedOrdersParams.since: the zone of a datetime is set once, on the pipeline: timezone = "Asia/Jerusalem"` |
| `default=datetime(...)` | `ChangedOrdersParams.since: write the default as text, as "2026-01-01T00:00:00Z"` |
| `list[datetime]`, `Union[datetime, int]` | today's refusal, which names what is allowed, with `datetime` and `date` in the list |
| A caller sends `2026-12-27 17:30:00` | today's message: `Parameter 'since' must be a date and time with a zone, as 2026-12-27T15:30:00Z, got '2026-12-27 17:30:00'` (422) |
| `start_pipeline(params={"since": datetime(2026, 12, 27)})`, without a zone | `Parameter 'since' must be a date and time with a zone, got a datetime without one: datetime(..., tzinfo=ZoneInfo("Asia/Jerusalem"))`; the same for `job(rows, since=...)`, when the jobs are planned |
| a `datetime` for a `date` parameter, or the reverse | `Parameter 'day' must be a day, as 2026-12-27, got a datetime: use .date()`; `Parameter 'since' must be a date and time with a zone, got a day` |
| the author's own `datetime.now(...)` in the config of a source that is cut into jobs | today's `SourceRoundTripError`, which will also say: write it with `.isoformat()` |
| `default="2026-01-01 00:00:00"` | today's, at registration: `ChangedOrdersParams.since has a default that fails: Parameter 'since' must be a date and time with a zone, ...` |
| `9999-12-31T23:59:59Z` in Jerusalem | today's: `Parameter 'since' cannot be written in Asia/Jerusalem time, got ...` (422) |
| `param_type=datetime` in `define_parameters()` | `Parameter 'since': a datetime is declared in the params type, since: datetime; here use str with format="datetime"` |

**Cron on the pipeline's clock.** `ScheduledRun(cron="0 6 * * *")` starts at 06:00 in the pipeline's zone, all year. Tried with croniter 6.2.2 in Asia/Jerusalem:

| Schedule | The night the clock goes forward | The night it goes back |
|---|---|---|
| `0 6 * * *` | 06:00 | 06:00 |
| `30 2 * * *`, a time that does not exist that night | 03:00, once | 02:30, once |
| `30 1 * * *`, a time that comes twice | 01:30 | once, at the first 01:30 (croniter alone gives both) |
| `0 * * * *`, `*/30 * * * *` | goes on, no hour that does not exist | goes on in real time, both hours |

So a schedule whose hour is a number or a list starts once, and one whose hour begins with `*` runs through both hours, as cron on Linux does.
The row of a schedule holds its zone (a new column; empty is UTC, how it was counted). At the first start of the new version the zone of each existing schedule changes, which is
logged (`schedule_updated`, with the zone). The next run is then the earlier of the one stored and the one on the new clock, so no day is left without its run by the upgrade.

## How it fits what is there

| Feature | Answer | What happens |
|---|---|---|
| Sources and cutting into jobs | works | `define_source` and `define_jobs` get objects. A source's config never holds a parameter's object where it is used: its text is written into the config where slices come out (`plan_slices`, which the manager and the testing kit share) and where every `fetch` is already wrapped (`wrap_source_class`), so the config of an own source, an API body, SQL `params=` and an Elasticsearch query hold the same text on a worker, in `run_pipeline` and in a step's lookup. An own source's constructor gets the date where a hook or a step builds it (as with any `date`), and what it keeps beside its config is that date in a lookup, on a worker too; as the job's source the testing kit rebuilds it as a worker does. If `define_source` writes a `datetime` of its own into a declared parameter, it is taken when it has a zone and refused at planning when it has none. |
| Transformations | works | They get objects on the worker too: the job's JSON holds text, and `run_job_records_async` makes objects of the declared parameters where it marks literals. |
| Destinations and fan-out | works | `define_destination` gets objects. In a record, a value from the parameters is a `datetime` like any other: the API and the brokers refuse it, with today's message that says to convert it, and `console_destination` prints it. The docs say `str(since)` in records. |
| Retries | works | A retried job reads its JSON again. A job queued, parked or retried from before the author changed `str` with `text_format=` to `datetime` holds text without a zone: it fails, naming the parameter, and is never guessed. |
| Rate limits and parking | works | `define_rate_limit` gets objects. In a parked plan the declared parameters are saved as text and read back as objects; without that a large job would silently stop being sliced (`can_save_untransformed`). Any other key that holds an object, `cutoff = since - timedelta(days=1)` from a step, keeps today's behaviour: the job is not parked, sends all in one delivery, and the log says so (`record_rate_park_unavailable`). |
| Duplicate protection | works | The hash code does not change, and `to_json_safe` is not touched, so what is stored stays valid. An author who moves a deployed pipeline from `str` to `datetime` and has the value in the record, in `job(...)` or in a `dedup_key` function changes the hash where the text changes. The docs say so. |
| Stopping and retrying a run | works | The run's row keeps the text that was sent; end-of-run hooks and a resumed run convert it again. |
| DLQ | works | The entry keeps what was sent. |
| Schedules | works | `ScheduledRun(params=)` takes text, as today: a `datetime` there is refused with "write a date as text". The cron is read in the pipeline's zone, as the table above says; pause, resume, `upcoming` and the console's list use the same zone. |
| Pipelines that start pipelines | works | A `datetime` in `params` is written as text with its offset before the request is saved; the child reads it by its own declaration. A text in no zone is refused, never guessed. |
| Secrets | not affected | A refusal hides the value of a parameter with a credential's name, as today. |
| `reflowfy test` and the testing toolkit | works | `-p`, the prompt, `run_pipeline` and `make_params` give objects. A fixture saves text with its offset and is replayed from it. |
| Local and distributed mode | works | Both go through the job's JSON. |
| HTTP API | works | Such a parameter is a string with format `date-time` or `date`, as the `str` form is; `GET /pipelines` gives the pipeline's zone as the parameter's `timezone`. |
| Web console | works | Schedules: the zone's name stands beside the cron where `UTC` stands now, and the expected runs on the timeline are counted in it. Else no change: the picker, and the line under the field, "The pipeline gets 2026-12-27T17:30:00+02:00 (Asia/Jerusalem)". |
| Logs, metrics and history | not affected | No new outcome. |
| Deploy and upgrade | works | One new column, `pipeline_schedules.timezone`, added at start as the others are; an older manager beside a new one does not read it, and counts its next run in UTC until it is gone. Upgrade API, manager and workers before a pipeline uses it: an older one refuses the annotation when it loads the pipeline. |
| The docs site | works | "Dates and times" of `pipeline-parameters.md` is written anew around `datetime`; the `str` form becomes a short part at its end. `recipes.md` and `sources/sql.md` follow. |

In the code: a `datetime` annotation becomes today's `PipelineParameter` (`str`, `format="datetime"`) with one more mark, that hooks get an object. So
the API, the console and the CLI see what they see today. `apply_defaults`, which every way in calls before `validate_parameters`, makes the object and puts
the pipeline's zone on it, for a params type that two pipelines share too. The subclass, one for a moment and one for a day, is the mark that tells a parameter's value from the author's own. It has no `__dict__`, since `to_json_safe` would write `{}` for one that has.

One function writes these values as text, one reads them. Written: the job's `runtime_params` and `job_params`, a source's config before it is used, the declared parameters of a parked plan, a fixture,
the row of `run_pipeline`, the params of `start_pipeline`. Read: on the worker, at the three places that already mark literals.

## What is left out

- A zone for one schedule: two pipelines, or the hour written for it.
- `list[datetime]`, choices of dates, `time`, and a zone of its own for one parameter: `since.astimezone(ZoneInfo("UTC"))` does it.
- Keys marked `internal=True`: what `define_source` writes there still reaches the steps as JSON gives it back, so a `datetime` arrives as text, as today. The docs say to declare them `str`.
- More than microseconds: Python has six digits. A longer fraction is cut in the object; `str` with `format="datetime"` keeps it.
- Removing `text_format=` or `timezone=` on a `str` parameter: they shipped in 1.3.5 and stay.

## What changes for existing users

**Every cron schedule moves**: it was UTC and is now Israel time, so `0 6 * * *` starts at 06:00 in Israel and not at 08:00 or 09:00. Who had converted by hand writes the local hour, or
`timezone = "UTC"` on the pipeline. It is a behaviour change the user chose; it goes first in the release notes and in the docs.

Nothing else at run time for a pipeline without a `datetime` or `date` parameter: they were refused until now (only `internal=True` keys could be annotated so,
and they stay as they are). An attribute `timezone` of the author's own is not looked at unless there is a `datetime` parameter or a schedule; pyright may say that its type differs
from the framework's `str`. The check for misspelt settings does not compare names with `timezone` on such a pipeline.

## How we know it is done

1. Each way in (a run, a default, the DLQ, a schedule, `start_pipeline`, an end-of-run hook, `reflowfy test`, `run_pipeline`, a replayed fixture) gives the hooks the same moment with the pipeline's `ZoneInfo`, compared by its text and its zone's key, in winter, summer and both hours of the clock change. (unit) Without `timezone` on the class it is Israel time; with `"UTC"` the text ends with `Z`. (unit)
2. The table "Counting with it"; over both clock changes `a + (b - a) == b`, and windows by a running hour, by an index and by a range cut in N parts have no gap and no overlap; `.astimezone()` gives what Python's own gives for each half hour of a year in five zones. (unit)
3. A run in Docker with `since=2026-12-27T15:30:00Z` gives `define_source`, a step, `define_destination` and the end-of-run hook the object, and the run's row keeps what was sent. (e2e)
4. The example's query returns only the 17:31 row on PostgreSQL, from a `timestamp` and a `timestamptz` column, cut into jobs by `id_column` and not; the bound value is the same text in planning and in the job. (e2e; the value in unit)
5. A value in an Elasticsearch query, an API body, an own source's config and a `define_jobs` record is the same text on a worker, in `run_pipeline` and in a step's lookup; in a record it is never `{}`. (unit)
6. An author's own `datetime` or `date` in a step's lookup is bound as an object; a `timestamptz` record keeps its text and its hash. (unit)
7. A parked job goes on with objects, and is still sliced before its transformations; with a moment a step wrote into another key it is sent whole, and logged. (e2e distributed; the second in unit)
8. A job that holds text without a zone for a `datetime` parameter fails and names it. (unit)
9. Each mistake of the table gives its message. (unit)
10. A pipeline with an own `timezone`, or `time_zone`, and no `datetime` parameter and no schedule registers and runs as before; the `str` forms give what they gave. (unit)
11. `GET /pipelines` and the OpenAPI document say the same for `datetime` as for the `str` form, with the pipeline's zone. (unit)
12. The table "Cron on the pipeline's clock", for the next run, resume and `upcoming`; an existing row in UTC gets the zone and the earlier next run, and a pipeline with `timezone = "UTC"` keeps its times. (unit; the new column on an old database in e2e)
13. The console shows a schedule's zone, and its expected runs on the timeline are the manager's, over both clock changes. (vitest)
14. pyright accepts the example and refuses `runtime_params["since"].upper()`. (unit, on the typing test)

## The steps

1. `date` parameters, end to end: the annotation and its subclass, the one function that writes and the one that reads, sources, the worker, the parked plan, fixtures, `start_pipeline`, their mistakes, `docs/reference/` (promises 1, 3, 5, 6, 7 and 9 for a day).
2. `datetime` parameters on top of it: the subclass, `timezone` on the pipeline, the binding, the messages, `docs/reference/`, and the two rows of `rulings.md` this replaces (the rest).
3. Cron in the pipeline's zone: the column, the next run, the sync, the answers of the API (promise 12). In the same release as step 2: `timezone` must not change its meaning later.
4. The console: the zone beside the cron, the expected runs (promise 13).
5. reflowfy-docs: also `operations/scheduling.md`; "Dates and times" written anew, after the release that has step 2.

## Questions for the user

1. **Does `timezone` on the pipeline also move its cron schedules?** (a) No, only its parameters, and the docs say so: recommended, a smaller change; someone may still expect `0 6 * * *` to mean 06:00 in Israel. (b) Yes, both: what the name suggests, but it needs its own work in the scheduler, with the hour that is skipped or comes twice, and must be in the same release, since adding it later would move schedules. (c) A name that says what it covers, `params_timezone`: nobody can misread it, and `timezone` stays free for the schedules. **The user chose (b), 2026-12-31, with Israel time as the default.**

2. **What is `since + timedelta(days=1)` on the two nights the clock changes?** (a) 24 real hours, so 13:00 becomes 12:00 or 14:00 on those nights: recommended, because no records are lost or sent twice when a run is cut into windows. (b) The same time on the clock, as Python does: then `a + (b - a)` is not always `b`, and an hour can be read twice or never on those nights. It cannot be changed after the release. **The user chose (a), 2026-12-31.**
3. **Is the 1.3.5 form still shown in the docs?** (a) In a short part at the end: recommended. (b) Not at all, though it keeps working.

## What the readers found

Round 1: none passed it. All three: hours and comparisons go wrong when the clock changes with Python's own class; now a small subclass, tried in a prototype.
The expert and the skeptic: the first plan bound every zoned `datetime` as text, which would have changed lookups of authors who use none of this, and
touching `to_json_safe` would have changed stored hashes; now only a parameter's own value is written, by one function. The expert: a value in an API body, an own
source or a `define_jobs` record would have failed the run, and `{{ since | urlencode }}` gave another text. The user: messages for more mistakes, `Z` in UTC,
records. The skeptic: options nobody would miss are gone (a zone for one parameter, a `datetime` as default), smaller steps, and choice (c) of question 1.


Round 2: none passed it, each with blockers that are solved here as they proposed; there is no third round, so nobody has read these solutions again.
The first repair let whole days keep the time on the clock and everything else go by real time. Two readers showed that windows cut by an index then lose an hour on
those nights, worse than Python's own class: now all is real time (question 2). `astimezone` to other zones was wrong by that repair; now compared with Python's own for every half hour
of a year in five zones. A `date` had no mark of its own; now it has. Text was written only for the worker, so the testing kit and lookups differed; now it is written before a
source is used. A key a step wrote came back from a parked job as text; now such a job is not parked, as today.

- user: open: its two blockers are solved as it proposed, and not read again
- expert: open: its three blockers are solved as it proposed, and not read again
- skeptic: open: its two blockers are solved as it proposed, and not read again; the rule for days became question 2

The part about cron and the default zone was written after the readers, from the user's answers; its table was tried with croniter, and no reader has read it.
