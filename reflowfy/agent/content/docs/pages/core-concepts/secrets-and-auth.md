# Secrets and API Auth

> Online: https://reflowfy.dev/core-concepts/secrets-and-auth

Three things keep credentials out of places they should not be:

- **`secret("ENV_NAME")`** keeps a source's credential out of job messages and the database: only the variable's name travels.
- **Redaction** hides credentials in every row the services return (jobs, executions, schedules, DLQ jobs).
- **`REFLOWFY_API_TOKEN`** puts a bearer token in front of the API and the ReflowManager.

## Why sources need `secret()`

A job message carries the source's configuration, which the worker uses to rebuild the source (see [Sources](./sources.md#planning-on-the-manager-fetching-on-the-worker)). A password written into that configuration is therefore copied into every job row in Postgres and every Kafka message of the run. `secret()` replaces the value with a reference:

```python
from reflowfy import AbstractPipeline, RuntimeParams, console_destination, secret, sql_source


class OrdersPipeline(AbstractPipeline[RuntimeParams]):
    name = "orders"

    def define_source(self, runtime_params: RuntimeParams):
        return sql_source(
            connection_url=secret("ORDERS_DB_URL"),
            query="SELECT * FROM orders",
            id_column="id",
        )

    def define_transformations(self, records, runtime_params):
        return []

    def define_destination(self, records, runtime_params):
        return console_destination()
```

How it works:

1. `secret("ORDERS_DB_URL")` reads the variable in the process that calls it and returns a string holding its value, so the source uses it like any other string. It remembers the variable's name (its `repr` is `secret('ORDERS_DB_URL')`, never the value).
2. When the run is planned, the configuration is serialized with `{"$secret": "ORDERS_DB_URL"}` in place of the value.
3. Each worker reads `ORDERS_DB_URL` from **its own** environment when it rebuilds the source.

Set the variable on the **manager and every worker**: the manager uses it to plan (an SQL source runs `MIN`/`MAX`, Elasticsearch counts and opens a point-in-time), the workers to fetch. If it is unset, `secret()` raises `SecretError` (exported from `reflowfy`):

```text
secret('ORDERS_DB_URL'): environment variable ORDERS_DB_URL is not set in this process
(the manager plans with it and every worker fetches with it, so set it on both)
```

There is no default value on purpose: a default would not travel with the name, so a worker without the variable would silently use something else. `reflowfy test` needs the variable in your shell too.

`secret()` works anywhere a source takes a string, including inside a tuple or dict:

```python
elastic_source(url="https://es:9200", index="logs-*", base_query={"query": {"match_all": {}}},
               auth=("reader", secret("ELASTIC_PASSWORD")))
id_based_api_source(base_url="https://api.example.com", endpoint_template="/users/{id}",
                    auth_type="bearer", auth_token=secret("USERS_API_TOKEN"))
s3_source(bucket="data", aws_access_key_id=secret("AWS_ACCESS_KEY_ID"),
          aws_secret_access_key=secret("AWS_SECRET_ACCESS_KEY"))
```

Destinations and transformations are built on the worker from `define_destination` / `define_transformations` and are not serialized, so reading a credential there with `os.environ` (or `secret()`, which fails clearly when the variable is missing) is enough.

### The warning for literal credentials

When a source configuration holds a literal credential at planning time, the manager logs a warning once per pipeline, source type and field:

```text
Source SqlSource field 'connection_url' holds a literal credential, which is stored in every
job row and Kafka message of this pipeline; pass it as secret("ENV_NAME") so only the
variable name is sent
```

Its `event` is `literal_secret_serialized`, with `source_type`, `field` and `pipeline_name`, so you can search for it in your logs. What counts as a credential is the list below.

### Credential fields per source

Each source declares the configuration keys that hold credentials (`secret_fields`):

| Source | Declared fields |
|---|---|
| `sql_source` | `connection_url` (only the password inside the URL) |
| `elastic_source` | `auth` |
| `s3_source` | `aws_secret_access_key` |
| `id_based_api_source` | `auth_token`, `headers` |
| custom source | whatever you list in `secret_fields` (see [Custom sources](../sources/custom-sources.md#credentials)) |

Beyond those, any key whose name looks like a credential, at any depth, is treated as one: names containing `password`, `passwd`, `pwd`, `secret`, `token`, `api_key` / `api-key` / `apikey`, `authorization`, `credential`, `cookie` or `private_key`, and the exact names `auth`, `basic_auth` and `http_auth`. So is the password of any `scheme://user:password@host` string.

### Testing a secret

`SourceFactory` (in `reflowfy.factories`) is what the manager uses to write a job's source and
what a worker uses to rebuild it, so a test can prove the value never travels and the worker reads
its own environment:

```python
# example: runs as-is
import json
import os

from reflowfy import SecretError, secret, sql_source
from reflowfy.factories import SourceFactory

os.environ["DOC_EVENTS_DB_URL"] = "postgresql://reader:s3cret@db/events"
source = sql_source(connection_url=secret("DOC_EVENTS_DB_URL"), query="SELECT 1")

descriptor = SourceFactory.serialize(source)  # what a job message carries
assert descriptor["config"]["connection_url"] == {"$secret": "DOC_EVENTS_DB_URL"}
assert "s3cret" not in json.dumps(descriptor)

os.environ["DOC_EVENTS_DB_URL"] = "postgresql://reader:other@db/events"  # the worker's value
rebuilt = SourceFactory.create(descriptor["type"], descriptor["config"])
assert rebuilt.config["connection_url"] == "postgresql://reader:other@db/events"

del os.environ["DOC_EVENTS_DB_URL"]
try:
    SourceFactory.create(descriptor["type"], descriptor["config"])
except SecretError:
    pass  # an unset variable fails the job, naming the variable
else:
    raise AssertionError("expected SecretError")
```

Through `reflowfy.testing.run_pipeline`, a missing variable does not raise: the result has
`ok == False` and the `SecretError` in `result.error`.

## Redaction in API responses

Every manager route that returns a job, execution, schedule or DLQ row (such as `/executions/{id}/jobs`, `/schedules` and `/dlq`) hides credentials in its `job_payload` and `runtime_params`:

- the source's declared credential fields, and any credential-named key at any depth, become `"***"`;
- a URL's password becomes `***` (`postgresql://app:***@db:5432/orders`);
- a `secret()` reference is shown as `{"$secret": "ENV_NAME"}`, since the name is not a secret;
- passwords inside URLs are also masked in the `error_message`, `hook_error` and `error` texts, since a driver error can quote its connection URL.

Only the responses are redacted; the stored rows are unchanged. That is why `secret()` matters: redaction keeps a literal password out of API responses, but not out of the database or Kafka.

The same applies to run parameters: a credential passed as a parameter (`{"api_token": "..."}` in `/run`) is hidden in responses by its key name but stored with the execution. Prefer environment variables for credentials.

## Bearer token for the API and the manager

Set `REFLOWFY_API_TOKEN` to a non-blank value on **both** the API and the ReflowManager (the same value; the API sends it to the manager on every call). Every route then requires:

```http
Authorization: Bearer <token>
```

```bash
curl -X POST http://localhost:8000/pipelines/orders/run \
  -H "Authorization: Bearer $REFLOWFY_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{}'
```

- `/health` and `/metrics` stay open, so liveness/readiness probes and Prometheus keep working.
- CORS preflight (`OPTIONS`) requests pass.
- Everything else answers `401` with `WWW-Authenticate: Bearer realm="reflowfy"`, the Swagger UI at `/docs` included.
- Each rejection is logged as `auth_rejected` with a `reason` of `missing` or `invalid`, never the token presented. At startup each service logs `auth_configured` saying whether authentication is on.
- Unset or empty, nothing changes: no authentication.

Workers serve no HTTP API and do not need the token.

### Docker Compose

The scaffolded `docker-compose.yml` passes `REFLOWFY_API_TOKEN: ${REFLOWFY_API_TOKEN:-}` to both `api` and `reflow-manager`, so set it in the project's `.env`:

```bash
# .env
REFLOWFY_API_TOKEN=change-me-to-a-long-random-string
```

Pipeline secrets used with `secret()` go in the same file, and must be passed to the `reflow-manager` service (which also runs the jobs in local mode) by adding them to its `environment:`:

```yaml
  reflow-manager:
    environment:
      ORDERS_DB_URL: ${ORDERS_DB_URL}
```

See [Docker Compose](../deployment/docker-compose.md).

### Helm

The chart's `auth` values set the token on the API and the manager:

```yaml
auth:
  apiToken: ''              # stored in a chart-managed Secret named <release>-api-token
  existingSecret: ''        # or: the name of a Secret you created
  existingSecretKey: token  # key of the token in that Secret
```

For example, create the Secret yourself and point the chart at it (`--set auth.existingSecret=reflowfy-api-token` on your `helm upgrade`, or the same in a values file):

```bash
kubectl create secret generic reflowfy-api-token --from-literal=token="$(openssl rand -hex 32)"
```

`reflowfy deploy` has no option for the token; set these values in the Helm release yourself. With neither value set, both services run without authentication. See [Kubernetes](../deployment/kubernetes.md).

The chart has no setting for your pipelines' own variables (those read by `secret()`). Add them to the `<release>-reflow-manager` and `<release>-worker` deployments yourself, for example from a Kubernetes Secret.
