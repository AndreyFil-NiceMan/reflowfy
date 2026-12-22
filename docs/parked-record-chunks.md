# Parked record chunks

Upgrade the manager first so its normal schema initialization creates
`job_record_chunks`. Upgrade **all workers** before enabling
`REFLOWFY_PARK_CHUNKS=1` (Helm setting `worker.parkChunks`). The default is off.
Workers recognize the stored format independently of this setting. Turning it off
stops new chunked plans. Before rolling worker binaries back, drain existing
chunked plans, including failed jobs you intend to retry.

Chunks hold up to 100 records or 1 MiB of serialized JSON. A single oversized
record or oversized plan metadata causes an explicit failure before the first
send. Job ownership, plan metadata and chunks are saved in one transaction.
Successful completion and cancellation remove chunks. Failed jobs retain their
chunks for retries, and PostgreSQL cascades job deletion to the chunks.

Use a disposable PostgreSQL database to exercise storage and compatibility:
`REFLOWFY_TEST_CHUNK_DB=postgresql://localhost/test pytest tests/unit/test_park_chunks.py`.
