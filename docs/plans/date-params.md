# Plan: date and time parameters, picked in a calendar

Status: draft

## The request

"I want to create date param in the exisiting object Param that will show the user to pick a date
with calander and all" (2026-12-27). And the same day, of all work: "not make one big pr split it to steps and small PRs". After the plan for a day only: "No I want it to be able to select hour minutes and
seconds like elastic format" (2026-12-27).

## The user story

As a pipeline author, I want to say that a parameter is a date, so that whoever starts the pipeline
picks the day in a calendar and cannot start a run with a day that does not exist.

Today a date is a `str` with "YYYY-MM-DD" in its description. The console shows a plain text field,
and `2026-13-45` or `27/12/2026` starts a run that fails later, or silently finds no records.

## What the user writes and sees

```python
from typing_extensions import Annotated, NotRequired, Required

from reflowfy import AbstractPipeline, Param, RuntimeParams, console_destination, mock_source


class BackfillParams(RuntimeParams, total=False):
    from_day: Required[Annotated[str, Param("First day to send", format="date")]]
    to_day: Annotated[NotRequired[str], Param("Last day to send", format="date")]


class ReturnsBackfill(AbstractPipeline[BackfillParams]):
    name = "returns_backfill"

    def define_source(self, runtime_params: BackfillParams):
        first = runtime_params["from_day"]                # "2026-12-27", text
        last = runtime_params.get("to_day", first)
        return mock_source([{"id": 1, "from": first, "to": last}])

    def define_transformations(self, records, runtime_params: BackfillParams):
        return []

    def define_destination(self, records, runtime_params: BackfillParams):
        return console_destination()
```

| Option | Type, default | Meaning |
|---|---|---|
| `Param(format=)` | `"datetime"`, `"date"` or `None`, default `None` | `"datetime"`: a moment to the second, `2026-12-27T15:30:00Z`. `"date"`: a day, `YYYY-MM-DD`. For a `str` parameter (`Optional[str]` too). |
| `PipelineParameter(format=)` | the same | The same for a hand-written `define_parameters()`. |

**A moment** (`format="datetime"`) is written as Elasticsearch and Kibana write one:

```python
class SinceParams(RuntimeParams, total=False):
    since: Required[Annotated[str, Param("Updated from here", format="datetime")]]

# in define_source: {"range": {"updated_at": {"gte": "{{ since }}"}}}
```

It must say its time zone, `Z` or `+02:00`; three digits of a second may follow (`15:30:00.000Z`, as
Kibana copies it). Without a zone, Elasticsearch would read it as UTC and a database as its own zone, so it is refused.
In the console the reader picks and types on their own clock, `2026-12-27 17:30:00`, and the field says
what is sent: `Sent as 2026-12-27T15:30:00Z`. Kibana does the same. The hooks get the text that was sent.

**A day** (`format="date"`): the hooks get the text, `"2026-12-27"`: it goes as it is into a SQL or Elasticsearch template, and
`date.fromisoformat(...)` makes a `date` of it. It has no time and no time zone. **This cannot be
changed later** without breaking every pipeline that uses it, so approving the plan approves text.

A pipeline with two days checks their order in `validate_parameters`, which refuses the run before it
exists; the docs page shows it, and `created_at < {{ to_day }}::date + 1` for a whole last day in SQL.

**In the console, a moment**: a press on the field opens the picker, and typing in the field goes on. The calendar is
at the left; at the right the time is three boxes, hour, minute and second, with the choices of the box in use under
them (24 hours; minutes and seconds in fives, any other is typed). A pick moves on to the next box, the
arrow keys step. Under both: Now, 24 hours ago, Start of today, and Done. Escape closes the picker, not the side panel.
The user refused a first version with three scrolling columns (2026-12-27). Picking a day in an empty field gives 00:00:00. An earlier run's or a default's moment is
shown on the reader's clock; one that is not touched is sent again as it was, a fraction of a second included.
An hour that the clocks skip is refused. A picture: project files `date-params/3-redesign.png`.

**In the console, a day** (run panel, and the form that queues a run for later): a text field with a calendar button. The
calendar has a list of months and of years, weeks from Monday, and the buttons Today, Yesterday (the
reader's own day) and Clear. Typing the day works too; a wrong one is told under the field on Next. A
picture: project files `date-params/1-calendar.png`. The browser's own date field (which the form
has now, for demo data only) is replaced: the console is built with shadcn/ui, and that field shows a day in the
order of the browser's language.

**Left empty** (Clear, Enter at the prompt), an optional day is not sent. Sent as `""` it is refused; `null` is "not given", as for every parameter.

**In a terminal**, `reflowfy test` shows `(date YYYY-MM-DD, required)` and asks again after a wrong
day; at the end of piped input it stops, as today. `-p from_day=2026-12-27` works as before. **In Swagger** the parameter has the format `date`.

| Mistake | What they are told |
|---|---|
| `from_day=27/12/2026`, `2026-02-30`, `20261227`, `2026-1-5`, `2026-W52-7`, `2026-12-27T10:00` or `""` | `Parameter 'from_day' must be a date as YYYY-MM-DD, got '2026-02-30'` (422 from the API; under the field in the console) |
| `since=2026-12-27`, `2026-12-27 15:30:00`, `2026-12-27T15:30:00` (no zone), `…T24:00:00Z`, `now-1d` or `""` | `Parameter 'since' must be a date and time with a zone, as 2026-12-27T15:30:00Z, got '2026-12-27'`; in the console, `Enter a date and time, e.g. 2026-12-27 17:30:00.` |
| A `date` object, `start_pipeline(…, params={"from_day": date.today()})` | `Parameter 'from_day' must be a date as YYYY-MM-DD text, got a date object: use .isoformat()`, where it is not already made text on the way |
| `from_day: date` | Today's message, which now ends `For a day: Annotated[str, Param(format="date")]` |
| `Param(format="date")` on an `int`, a list, a `Literal` or a union | `BackfillParams.from_day: format="date" is for a str parameter` |
| `Param(format="day")` | `BackfillParams.from_day: format= is "datetime", "date" or left out, got 'day'` |
| `Param(internal=True, format="date")` | `BackfillParams.x: format= is for a parameter a caller gives, not for an internal key` |
| `Param(format="date", default="today")` | `BackfillParams.from_day has a default that fails: Parameter 'from_day' must be a date as YYYY-MM-DD, got 'today'` |

In a params type these mistakes are registration failures, as other wrong declarations are. A
hand-written `PipelineParameter` is first read after registration, so it never raises: `reflowfy
validate` and `GET /pipelines` list the same text as a problem (`pipeline 'x' parameter 'from_day': …`),
and every run of that pipeline is refused with it. The other pipelines are not touched.

## How it fits what is there

| Feature | Answer | What happens |
|---|---|---|
| Sources and cutting into jobs | works | The value is text: `{{ from_day }}` in SQL is bound as text, as today. |
| Transformations | works | They read the text from `runtime_params`. |
| Destinations and fan-out | works | The same. |
| Retries | not affected | The run keeps its parameters. |
| Rate limits and parking | not affected | They do not read parameters. |
| Duplicate protection | not affected | Parameters are not part of a record. |
| Stopping and retrying a run | works | "Retry failed" uses the stored text. |
| DLQ | works | The form has the same calendar. A wrong day is refused with 422 when it is queued, and checked again when it is due. |
| Schedules | works | `ScheduledRun(params={"from_day": "2026-13-01"})` is listed by `reflowfy validate`. A fixed day in a schedule is seldom wanted: leave the parameter optional and use today in `define_source`. |
| Pipelines that start pipelines | works | `start_pipeline(..., params={"from_day": "2026-12-27"})`; a wrong day raises `PipelineStartError`. |
| Secrets | works | The message quotes the value, but `***` when the parameter's name reads as a credential. |
| `reflowfy test` and the testing toolkit | works | The same check, in the prompt, `-p` and `reflowfy.testing`. An empty `-p to_day=`, let through for text today, is refused for a day. |
| Local and distributed mode | works | Text in the job message, as before. |
| HTTP API | works | `GET /pipelines` gives `"type": "string"` and `"format": "date"` or `"date-time"`, OpenAPI's names, as the run route's schema does. A `+` in a query string must be sent as `%2B`; the docs say to use `Z`. The manager does the check, one place for every way in. |
| Web console | works | `DateField` and `DateTimeField`, from the calendar of the Overview. `toPipeline` reads `string` with `format: date` as a day, and the form checks and trims it. An older API sends no `format`, and the field stays text. |
| Logs, metrics and history | not affected | No new outcome: a refused run is the 422 there is. |
| Deploy and upgrade | works | No database change, no new dependency. An older console shows a text field. |
| The docs site | works | `pipeline-parameters.md` (it says "There is no date type") and the recipes that ask for `YYYY-MM-DD`. |

In the code: `Param` and `PipelineParameter` get `format` as their last field, since both can be called by
position; `PipelineParameter.validate` checks the value (the pattern `[0-9]{4}-[0-9]{2}-[0-9]{2}` and `date.fromisoformat`; for a moment `T`, seconds and a zone, `Z` read as `+00:00` because Python 3.10 does not know it), so
every way in has the check. One `problem()` on it says what is wrong with a declaration that has a `format`, for both forms, and
`validate_parameters` adds it, also when the day is left out. `to_dict`, `ParameterInfo` and the run
route pass `format` on only when it is right: a wrong one would break the pipeline list. No job reads it.

In small pull requests, each whole by itself: 1. the framework (this plan, `format`, the check, API, terminal,
`docs/reference/`), with a small one in reflowfy-docs; 2. the calendar for a day in the console; 3. the hour, minute and second beside it, each with a sentence in reflowfy-docs. A
release between them does no harm: the field is still text, and the check works. The docs merge
after the release that has it: their examples run against the published reflowfy.

## What is left out

- Elasticsearch's date math (`now-1d/d`): a run that waits, or is started again, would mean another moment, and SQL does not know it.
- Picking a fraction of a second, and a range in one field: two parameters make a range.
- An annotation `day: date`: parameters travel as JSON, so the hook would get text while the type says `date`.
- A default that moves (`"today"`): when a run is queued or retried, which day is it, and in whose time zone? The author decides in `define_source`.
- Limits (`min`, `max`) and the order of two days: the author checks them in `validate_parameters`.

## What changes for existing users

Nothing until they write `format="date"`. A pipeline that does needs the new version on the API, the
manager and the workers, and refuses what it took before: a caller that sends `""` for "not given", or a run
queued earlier with `27/12/2026`.

## How we know it is done

1. A real day is accepted; each wrong form of the table is refused with its message. (unit)
2. `POST …/run` answers 422 for a wrong day and starts no run, `POST /dlq/schedule` queues none; a right one reaches the hooks as text. (e2e)
3. Each wrong declaration of the table gives its message, in both forms, `reflowfy validate` lists it, and the other pipelines and the OpenAPI document are still there, also after `format=date`, the class. A hand-written parameter without `format` is treated as before. (unit)
4. `GET /pipelines` and the OpenAPI document carry `format: date`. (unit)
5. `reflowfy test` shows the hint, asks again after a wrong day and refuses a wrong or empty `-p`, also for an optional day. (unit)
6. The console sends the picked and the typed day; Today and Yesterday are the reader's day in any time zone; a wrong day is told under its field; Clear leaves the day out. The parameters come as the API sends them. (browser)
7. The calendar works with the keyboard alone, the three boxes too. (browser)
8. A picked or typed moment is sent in UTC from any time zone, and one from an earlier run is shown on the reader's clock and sent unchanged; an hour the clocks skip is refused. (browser)

## Questions for the user

Answered on 2026-12-27: a time too, to the second, in Elasticsearch's format.

1. **Whose clock does the console show?** (a) The reader's own, sent in UTC (recommended: as Kibana does, and as the console
   shows every other time). (b) UTC, picked and sent: no conversion, but the reader does it in their head.

## What the readers found

Round 1: the user and the skeptic passed it, the expert did not. A hand-written `PipelineParameter`
with a wrong `format` would have stopped `validate`, the pipeline list or the API for every
pipeline; now it is listed and only its own runs are refused. Also changed: the DLQ already checks parameters when a run
is queued, what an empty day does, two mistakes nobody was told about (a `date` object, `day: date`),
the console's mapping and check, and how the pull requests are cut. The skeptic looked at
Airflow: it has the same `Param(format="date")` with a calendar.

Round 2: the expert passed it, with four corrections of how it is built, all taken.

After both rounds the user asked for hours, minutes and seconds. No reader has read that part; the pattern was
tried on Python 3.10 and 3.13 and the picker in a browser, and the review of the code checks it.

- user: pass
- expert: pass
- skeptic: pass
