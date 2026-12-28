# ReflowManager Service

## Overview

ReflowManager is a standalone service that provides rate limiting, pipeline state management, and checkpointing for the Reflowfy framework.

## Architecture

## Architecture

```
API (FastAPI)
  ↓ HTTP
ReflowManager Service (FastAPI on port 8001)
  ↓
PostgreSQL (state + checkpoints)
  ↑             ↓
  │         Kafka Producer (rate limited) → Kafka (reflow.jobs)
  │             ↓
  └──────── Workers
```

## Features

### 1. Rate Limiting

- **Token Bucket Algorithm**: Smooth and efficient rate limiting
- **Global Rate Limiting**: Works across all API instances
- **Per-Pipeline Limits**: Override global rate limit per pipeline
- **Units**: all rate limits are expressed in **jobs per minute**
- **Database-Backed**: Tokens stored in PostgreSQL for consistency

### 2. Pipeline State Management

- **Execution Tracking**: Track all pipeline executions with state (pending, running, paused, completed, failed)
- **Job Counting**: Track total jobs dispatched, completed, and failed
- **Error Tracking**: Store error messages for failed executions
- **Runtime Parameters**: Store runtime parameters with each execution

### 3. Checkpointing (Pause/Resume)

- **Batch-Level Checkpoints**: Each job batch has a checkpoint
- **Offset Storage**: Store source-specific offset/cursor data
- **Pause/Resume**: Pause pipelines and resume from last checkpoint
- **State Recovery**: Resume pipelines even after service restarts

### 4. Job Dispatch

- **Rate-Limited Dispatch**: Automatically apply rate limits when sending to Kafka
- **Batch Dispatch**: Send multiple jobs in a batch for efficiency
- **Health Checks**: Verify Kafka connectivity before dispatch

## API Endpoints

### Execution Management

#### Create Execution

```bash
POST /executions
{
  "execution_id": "abc-123",
  "pipeline_name": "my_pipeline",
  "runtime_params": {"start_date": "2024-01-01"}
}
```

#### Get Execution

```bash
GET /executions/{execution_id}
```

Returns:

```json
{
	"execution_id": "abc-123",
	"pipeline_name": "my_pipeline",
	"state": "running",
	"jobs_dispatched": 150,
	"jobs_completed": 120,
	"jobs_failed": 2,
	"created_at": "2024-01-01T12:00:00Z"
}
```

#### Pause Execution

```bash
POST /executions/{execution_id}/pause
```

#### Resume Execution

```bash
POST /executions/{execution_id}/resume
```

### Checkpointing

#### Create Checkpoint

```bash
POST /checkpoints
{
  "execution_id": "abc-123",
  "batch_id": "batch-1",
  "processed_records": 1000
}
```

#### Get Checkpoints

```bash
GET /executions/{execution_id}/checkpoints
GET /executions/{execution_id}/checkpoints?state=completed
```

#### Update Checkpoint (Called by Workers)

```bash
PATCH /checkpoints/{batch_id}
{
  "state": "completed",
  "processed_records": 1000
}
```

### Job Dispatch

#### List Jobs and Errors

Use the paginated routes for large executions.

```text
GET /executions/{execution_id}/jobs/page?limit=100
GET /executions/{execution_id}/errors/page?limit=100
```

Both return an object with `items` and `next_cursor`. Pass the returned
`next_cursor` as the `cursor` query parameter to fetch the next page. A null
cursor means there are no further results. The default limit is 100 and the
maximum is 1000. Jobs also accepts a `state` filter. Keep the same filter
when following a cursor. Rows are ordered by creation time and job ID.
Changes to job state during traversal can affect filtered results.

The existing `/jobs` and `/errors` routes continue to return arrays. Jobs
supports `limit` and `offset` on the existing route. Omitting the limit
returns all jobs, and the existing errors route returns all failed jobs.

#### Dispatch Jobs to Kafka

```bash
POST /dispatch
{
  "execution_id": "abc-123",
  "pipeline_name": "my_pipeline",
  "jobs": [...],
  "rate_limit": 3000
}
```

Returns:

```json
{
	"execution_id": "abc-123",
	"total_jobs": 200,
	"dispatched": 150,
	"rate_limited": 50
}
```

### Statistics

#### Global Statistics

```bash
GET /statistics
```

Returns:

```json
{
	"active_executions": 5,
	"total_jobs_dispatched": 10000,
	"total_jobs_completed": 9500,
	"total_jobs_failed": 50
}
```

#### Execution Statistics

```bash
GET /executions/{execution_id}/stats
```

### Health Check

```bash
GET /health
```

## Configuration

### Environment Variables

| Variable                  | Default                                                  | Description                     |
| ------------------------- | -------------------------------------------------------- | ------------------------------- |
| `DATABASE_URL`            | `postgresql://reflowfy:reflowfy@localhost:5432/reflowfy` | PostgreSQL connection string    |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`                                         | Kafka broker addresses          |
| `KAFKA_TOPIC`             | `reflow.jobs`                                            | Kafka topic for job dispatch    |
| `HOST`                    | `0.0.0.0`                                                | Server host                     |
| `PORT`                    | `8001`                                                   | Server port                     |
| `LOG_LEVEL`               | `INFO`                                                   | Logging level                   |

### Job indexes on existing databases

The manager builds the missing job indexes itself after it starts, concurrently with
normal reads and writes. To build them at a time you choose, use the table owner to
apply the job index migration after the manager has applied its column migrations. Run
the script in psql's default autocommit mode so each statement can run independently.

```bash
psql "$DATABASE_URL" -f scripts/migrate_job_indexes.sql
```

New databases get the indexes when the manager creates the jobs table.

### Docker Deployment

```bash
# In a project made by `reflowfy init`
docker-compose up -d

# Check logs
docker-compose logs -f reflow-manager

# Check health
curl http://localhost:8001/health
```

### Standalone Deployment

```bash
# Set environment variables
export DATABASE_URL=postgresql://user:pass@host:5432/db
export KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# Run the service
python -m reflowfy.reflow_manager.app
```

## Database Schema

### Executions Table

```sql
CREATE TABLE executions (
    execution_id VARCHAR(255) PRIMARY KEY,
    pipeline_name VARCHAR(255) NOT NULL,
    state VARCHAR(50) NOT NULL,
    total_jobs INTEGER DEFAULT 0,
    jobs_dispatched INTEGER DEFAULT 0,
    jobs_completed INTEGER DEFAULT 0,
    jobs_failed INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    error_message TEXT,
    runtime_params JSONB
);
```

### Checkpoints Table

```sql
CREATE TABLE checkpoints (
    id SERIAL PRIMARY KEY,
    execution_id VARCHAR(255) REFERENCES executions(execution_id),
    batch_id VARCHAR(255) NOT NULL,
    offset_data JSONB,
    processed_records INTEGER DEFAULT 0,
    state VARCHAR(50) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    error_message TEXT
);
```

### Rate Limit State Table

```sql
CREATE TABLE rate_limit_state (
    pipeline_name VARCHAR(255) PRIMARY KEY,
    tokens FLOAT NOT NULL,
    max_tokens FLOAT NOT NULL,
    refill_rate FLOAT NOT NULL,  -- tokens per second (jobs_per_minute / 60)
    last_update TIMESTAMP NOT NULL
);
```

## Pause/Resume Example

### 1. Start a Pipeline

```bash
# Start execution via API
curl -X POST http://localhost:8000/pipelines/my_pipeline/run?start_date=2024-01-01
# Get execution_id from response
```

### 2. Monitor Progress

```bash
# Check execution state
curl http://localhost:8001/executions/abc-123

# Check checkpoints
curl http://localhost:8001/executions/abc-123/checkpoints
```

### 3. Pause Pipeline

```bash
# Pause the execution
curl -X POST http://localhost:8001/executions/abc-123/pause
```

### 4. Resume Pipeline

```bash
# Resume from last checkpoint
curl -X POST http://localhost:8001/executions/abc-123/resume
```

The pipeline will resume from where it left off, without reprocessing completed batches.

## Monitoring

### Health Check

```bash
curl http://localhost:8001/health
```

### Statistics Dashboard

```bash
# Global stats
curl http://localhost:8001/statistics

# Specific execution
curl http://localhost:8001/executions/abc-123/stats
```

### Database Queries

```bash
# Connect to database
docker-compose exec postgres psql -U reflowfy -d reflowfy

# Check active executions
SELECT execution_id, pipeline_name, state, jobs_dispatched, jobs_completed
FROM executions
WHERE state IN ('running', 'paused');

# Check rate limit state
SELECT * FROM rate_limit_state;
```

## Troubleshooting

### Service Won't Start

1. Check database connection:

   ```bash
   docker-compose ps postgres
   docker-compose logs postgres
   ```

2. Check database is initialized:

   ```bash
   docker-compose exec postgres psql -U reflowfy -d reflowfy -c "\dt"
   ```

3. Check ReflowManager logs:
   ```bash
   docker-compose logs reflow-manager
   ```

### Jobs Not Dispatching

1. Check rate limit state:

   ```bash
   curl http://localhost:8001/statistics
   ```

2. In `distributed` mode, check that the manager reaches your Kafka (the local stack has none):

   ```bash
   docker-compose logs reflow-manager
   ```

3. Check the execution's rate limit. There is no global limit: a run is limited
   only by the `/run` `rate_limit` override, the pipeline's `define_rate_limit()`
   or its `rate_limit` attribute, and is unlimited when none is set:
   ```bash
   curl http://localhost:8001/executions/<execution_id>/stats
   ```

### Pause/Resume Not Working

1. Check checkpoints exist:

   ```bash
   curl http://localhost:8001/executions/{execution_id}/checkpoints
   ```

2. Check execution state:
   ```bash
   curl http://localhost:8001/executions/{execution_id}
   ```

## Performance

- **Rate Limiting Overhead**: < 1ms per job dispatch (token bucket check)
- **Database Operations**: Batched for efficiency
- **Kafka Dispatch**: Async with batching support
- **Recommended Rate Limit**: 3000-30000 jobs/minute depending on job size

## Security

- Use strong database passwords in production
- Consider adding authentication to ReflowManager API
- Use TLS for database connections
- Network isolation for internal services

## API Documentation

Interactive API documentation available at:

- Swagger UI: `http://localhost:8001/docs`
- ReDoc: `http://localhost:8001/redoc`
