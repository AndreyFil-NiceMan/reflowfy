-- Run once on an existing PostgreSQL database using psql -f (autocommit).
\set ON_ERROR_STOP on

-- Serialize concurrent runs of this migration for the same jobs table.
SELECT pg_advisory_lock('jobs'::regclass::oid::bigint);

-- An interrupted concurrent build can leave an invalid index. Remove it before retrying.
SELECT format('DROP INDEX CONCURRENTLY %I.%I', ns.nspname, idx.relname)
FROM pg_index AS pi
JOIN pg_class AS idx ON idx.oid = pi.indexrelid
JOIN pg_namespace AS ns ON ns.oid = idx.relnamespace
WHERE pi.indrelid = 'jobs'::regclass
  AND NOT pi.indisvalid
  AND idx.relname IN (
    'ix_jobs_execution_state', 'ix_jobs_execution_parked',
    'ix_jobs_page', 'ix_jobs_pending_dispatch', 'ix_jobs_pending_retry'
  )
\gexec

CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_jobs_page
    ON jobs (execution_id, created_at, job_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_jobs_execution_state
    ON jobs (execution_id, state);
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_jobs_execution_parked
    ON jobs (execution_id, state, parked_sent)
    WHERE parked_sent IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_jobs_pending_dispatch
    ON jobs (execution_id, (parked_sent IS NULL), batch_number, created_at)
    WHERE state = 'pending';
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_jobs_pending_retry
    ON jobs (execution_id, next_attempt_at)
    WHERE state = 'pending' AND parked_sent IS NULL AND next_attempt_at IS NOT NULL;

SELECT pg_advisory_unlock('jobs'::regclass::oid::bigint);
