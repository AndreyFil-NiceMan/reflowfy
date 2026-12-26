# Mistakes this project keeps making

The kinds of bug that came back in the hunts of December 2026 (112 bugs in the framework, 88 in the
console) and in plans. Planners, authors and reviewers read it. One line per kind, with the question to
ask and a real case; add a kind when it has happened twice, and drop one that a check now catches.

## Records

- **Lost because two places counted as one.** What makes two destinations, accounts, schemas or
  jobs different, and is all of it in the key? Two tenants with other tokens on one URL shared a
  hash, and the second got nothing.
- **Sent twice after an ordinary failure.** What if the worker dies after the write and before the
  job is saved? If another destination of the fan-out fails? If a part of a parked job was sent?
- **Changed under someone's feet.** Does a retry, a later step or another job hold the same list or
  dict? A batch step with `retry=` doubled an amount twice.
- **"Now" asked twice.** Is a time, a count or a query evaluated at planning and again in the job?
  `now-1h` in a split query lost and repeated documents.
- **Odd values.** NaN and Infinity are not JSON; whole numbers over 2^53 are rounded by the
  browser; None in a unique key never conflicts; an `Enum` or a `set` hashes differently per process.

## State and time

- **Two clocks.** Is a time written by one service and compared by another? Use the database's.
- **A cancelled task whose thread goes on.** What was started in a thread still writes after the job
  failed.
- **An upgrade half way.** An older worker with a newer manager, a run in flight, a row made by an
  old version.
- **Cached and never asked again.** A health check, a list of columns or a context kept with a
  connection: what does the second job see? What makes the key the same twice (an `id()` does not)?

## Secrets

- **A value in an error.** The driver's text quotes the record or the bound values; a traceback
  holds the cause too. Name the error's class and code, and raise `from None`.
- **Another way out.** Masked in the log, but not in the trace, the 500 answer, the OpenAPI
  document or the fixture file.

## Settings

- **Accepted and then ignored.** A misspelt or unsupported setting must fail where it is written.
- **A template that is filled in one place only.** The rendered setting is used everywhere, also
  for the client and the file pattern.
- **Two settings that meet.** The URL's own query and `params=`; `search_after` in the query and in
  the framework; a rate limit and a destination that sends everything at once.
- **Different on each way in.** The API, the console, a schedule, the DLQ, `start_pipeline` and
  `reflowfy test` must give a pipeline the same parameters.

## Telling the user

- **Success that was not.** No jobs, no data, everything skipped or a dropped destination must not
  look like an ordinary completed run.
- **The console invents an answer.** "Never run", "Unlimited", zero: is it known, or was the
  answer missing?
- **An older answer over a newer one.** Two requests of one page can return in the other order.
- **An example that does not run.** Run every example, in the docs and in a plan.
