# Rate limits, parked jobs, duplicate protection

## Rate limiting

**Jobs per minute (`rate_limit`).** One token bucket per execution, in Postgres. Precedence: `/run` `rate_limit` override, then the rate stored on the execution, then `define_rate_limit(params)`, then the `rate_limit` attribute. Nothing set means unlimited. The bucket row is deleted when the execution ends.

**Records per minute (`record_rate_limit`).** The same precedence, with `define_record_rate_limit(params)`. Workers take a token per record just before the send; a retry of the same send is free. A destination that sends a job in one request (`api_destination` outside a `@destination(per_record=True)`) refuses it. `reflowfy test` keeps to both limits.

**Parked jobs.** A job whose records would take longer than `RECORD_RATE_PARK_SECONDS` (30; 0 turns it off; a value that is not a number stops the worker and the manager at startup) does not hold its worker: it sends a part, saves the rest, goes back to `pending`, and any worker sends the next part when its tokens are due. A worker lost in the middle sends that part again. A job with values JSON cannot hold (dates, decimals), or one that sends to another pipeline, is not parked and waits in its worker.

`PATCH /executions/{id}/rate-limit` changes either rate while the run goes on. In the console: **Change limits** on a running or paused run (its Overview and Configuration tabs).

## Content deduplication

Set `enable_duplicate_records = False` and each record is hashed (pipeline, record identity, destination identity minus credentials, per-job params) and claimed in `processed_records`. Records already claimed by another job are dropped. A job with nothing new ends `deduplicated`; a partial one ends `completed` with `records_deduplicated`. `dedup_key` (field name or `staticmethod` callable) narrows the identity when a step stamps volatile fields. Claims expire after `CONTENT_DEDUP_RETENTION_HOURS` (24). A destination whose body carries the records needs `dedup_identity`.
