# Watching a rate-limited delivery

For 100 records going to one destination at 5 records per minute, expect roughly one
successful send every 12 seconds. The initial bucket balance, retries and destination
latency affect completion time. The limit is shared across workers for the execution.

Use the pipeline hook `on_record_sent(self, record, destination, runtime_params)` for
per-record logs. Log a stable identifier and the destination. The hook receives the
transformed record after the connector reports success. Batch destinations report
the whole batch together. Concurrent HTTP requests may finish out of order.
A successful write can be reported again after a worker crash and replay.

Worker and live CLI sends support sync and async hooks. The queue holds 32 pending
callbacks per delivery. A full queue slows the sender. A hook exception is logged.
A five-second timeout skips remaining callbacks for that delivery. A synchronous
callback already running may finish later. Use the hook for observation only.

## Routing and parking

By default, initial destination selection sees the whole transformed job. For routing
that makes independent decisions per record, set `record_rate_windowed_routing = True`
on the pipeline class. With parking enabled, a tracked, rate-limited worker job then
routes its first window and saves the remainder before sending. The source and
transformations still process the initial job. Resumes route the next window.
Choose a destination that supports parking and keep saved data JSON serializable.
If a required window cannot be saved, the job fails to protect unsent records.

At 12 records per minute or below the manager allows one job in flight for that run
and checks when the next token is due. The worker checks the shared PostgreSQL bucket
before sending. A parked job frees the worker between windows. Raising or lifting
the limit wakes parked jobs while preserving retry delays. PostgreSQL returns only
the requested records on a limited resume and still processes the saved JSON on
the server. Set `RECORD_RATE_PARK_SECONDS=0` to disable parking.

At higher rates workers use refill estimates to reduce empty requests and stagger
repeated attempts under contention. Individual workers can receive unequal shares.
