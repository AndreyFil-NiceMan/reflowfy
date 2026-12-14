# Kubernetes / KEDA

> Online: https://reflowfy.dev/deployment/kubernetes

Reflowfy deploys to Kubernetes or OpenShift with a Helm chart that ships inside the package. In
the cluster the manager runs in `distributed` mode: jobs go to Kafka and a pool of workers,
optionally autoscaled by KEDA on consumer lag.

```mermaid
flowchart LR
    Client --> API["reflowfy-api<br/>:8000"] --> RM["reflowfy-reflow-manager<br/>:8001"]
    RM <--> PG[("PostgreSQL<br/>(chart or external)")]
    RM -->|reflow.jobs| K{{"Kafka<br/>(yours)"}}
    K --> W["reflowfy-worker x N"]
    W <--> PG
    KEDA["KEDA ScaledObject"] -.->|consumer lag| K
    KEDA -.->|scale 0..N| W
```

## Prerequisites

- A Kubernetes or OpenShift cluster, `kubectl` or `oc` logged in, and Helm 3.
- A container registry the cluster can pull from.
- A Kafka cluster, with the job topic created (default `reflow.jobs`). Its partition count is the
  most workers that can run jobs at once.
- [KEDA](https://keda.sh) installed in the cluster, if you want autoscaling.
- The Reflowfy base image loaded locally, to build your images
  (see [Installation](../getting-started/installation.md#the-base-image-for-docker-builds)).

## Deploy

Configure `.env` (see [Configuration](../getting-started/configuration.md)):

```bash
REGISTRY=registry.lab.local
PROJECT=data-team
NAMESPACE=data-team
KAFKA_BOOTSTRAP_SERVERS=kafka-1.prod:9092,kafka-2.prod:9092
KAFKA_SASL_USERNAME=reflowfy
KAFKA_SASL_PASSWORD=...
```

Then:

```bash
reflowfy build     # build and push the three images
reflowfy deploy    # helm upgrade --install reflowfy <bundled chart>
reflowfy check     # kubectl get pods for the release
```

`reflowfy deploy` installs the release `reflowfy` in `NAMESPACE`, sets the images to
`<registry>/<project>/reflowfy-<service>:<tag>` (tag: the installed Reflowfy version unless
`--tag`) with `pullPolicy: Always`, makes the API and manager Services `ClusterIP`, and on
OpenShift exposes them as the Routes `reflowfy-api` and `reflowfy-manager`. Every deploy rolls
the pods, even with an unchanged tag. See [`reflowfy deploy`](../cli/deploy.md) for every flag.

## What the chart deploys

| Resource | Notes |
|---|---|
| `reflowfy-api` Deployment + Service (8000) | Typed run routes, Swagger UI, `/health`, `/metrics`. |
| `reflowfy-reflow-manager` Deployment + Service (8001) | Planning, dispatch loop, schedules, recovery. `EXECUTION_MODE` is not set, so it runs `distributed`. |
| `reflowfy-worker` Deployment | Kafka consumers. `terminationGracePeriodSeconds: 120`. |
| `ScaledObject` + `TriggerAuthentication` | With KEDA enabled (SASL credentials passed to KEDA's Kafka scaler). |
| PostgreSQL (Bitnami subchart) | When `postgresql.enabled` (`--deploy-postgres`, the default). |
| Secrets | Kafka SASL, API token, Elasticsearch log password, when given as values. |

Init containers (`busybox`) wait for PostgreSQL and Kafka before the services start. All
services discover your pipelines from `PIPELINE_MODULE` (default `pipelines`) at startup.

## Chart values

The values `reflowfy deploy` sets come from its flags. Anything else can be set by running the
`helm` command it prints, with your own `--set` or `-f values.yaml`.

| Value | Default | Description |
|---|---|---|
| `kafka.external.bootstrapServers` | `kafka:9092` | Brokers (`--kafka`). |
| `kafka.topic` / `kafka.groupId` | `reflow.jobs` / `reflowfy-workers` | Job topic and workers' group. |
| `kafka.sasl.enabled` | `true` | SASL; `mechanism` `SCRAM-SHA-256`, `securityProtocol` `SASL_PLAINTEXT`. |
| `kafka.sasl.username` / `password` / `existingSecret` | `reflowfy` / | Credentials, or a secret with `username` and `password` keys. |
| `postgresql.enabled` | `true` | Deploy PostgreSQL; `false` uses `postgresql.external.*` (host, port, database, username, password or `existingSecret`). |
| `postgresql.auth.*` | `reflowfy` | Chart PostgreSQL credentials (`--postgres-password` sets both passwords). |
| `postgresql.route.enabled` | `false` | OpenShift passthrough Route (needs TLS and a non-default password). |
| `api.replicaCount` / `reflowManager.replicaCount` | `1` | Replicas. |
| `worker.replicaCount` | `1` | Workers without KEDA (`--workers`). |
| `worker.terminationGracePeriodSeconds` | `120` | Time a stopping worker has to finish its current job. |
| `worker.keda.enabled` | `false` | KEDA autoscaling (`--keda`). |
| `worker.keda.minReplicaCount` / `maxReplicaCount` | `0` / `100` | Scale bounds. |
| `worker.keda.lagThreshold` | `10` | Lag per replica. |
| `worker.keda.pollingInterval` / `cooldownPeriod` | `10` / `60` | Seconds. |
| `*.resources` | api/manager 250m/256Mi to 1 CPU/1Gi; worker 250m/256Mi to 2 CPU/2Gi | Requests and limits. |
| `reflowManager.pipelineModule` | `pipelines` | `PIPELINE_MODULE`. |
| `reflowManager.logLevel` | `INFO` | `LOG_LEVEL`. |
| `observability.environment` | `production` | Log tag `service.environment`. |
| `observability.logDestination` | `both` | `stdout`, `elastic` or `both`. |
| `observability.elasticLog.*` | | `url`, `index`, `username`, `password` or `existingSecret`, `verifyCerts`, `caCerts`. |
| `observability.otel.endpoint` | _(empty)_ | OTLP endpoint for traces; empty disables. |
| `auth.apiToken` / `auth.existingSecret` / `auth.existingSecretKey` | / / `token` | API authentication, below. |
| `global.imagePullSecrets` | `[]` | Pull secrets (`--image-pull-secret`). |
| `podSecurityContext` / `securityContext` | `{}` | Pod and container security contexts. The images run as UID `10001`, GID `0`, so `runAsNonRoot: true` works. |
| `busybox.image` | `busybox:1.36` | Init-container image. |

## API authentication

Set a token and both the API and the manager require `Authorization: Bearer <token>` on every
route except `/health` and `/metrics` (so probes and Prometheus keep working). The API forwards
the token to the manager.

```bash
# The chart stores it in a secret named <release>-api-token
helm upgrade reflowfy <chart> --reuse-values --set auth.apiToken="$(openssl rand -hex 32)"

# Or reference a secret you manage
kubectl create secret generic reflowfy-api-token --from-literal=token=...
helm upgrade reflowfy <chart> --reuse-values --set auth.existingSecret=reflowfy-api-token
```

`reflowfy deploy` has no flag for it: run the `helm` command it prints with the extra `--set`.
See [Secrets and auth](../core-concepts/secrets-and-auth.md).

## Your pipelines' environment variables

Credentials referenced with `secret("ENV")` are read from the environment of the process that
builds the source: set them on the **manager** (which plans with the source) **and** the
**workers**. The chart has no value for extra environment variables, so add them to those
deployments yourself, for example from a secret:

```bash
kubectl set env deployment/reflowfy-reflow-manager deployment/reflowfy-worker \
  --from=secret/orders-db
```

Check that they survive your next `reflowfy deploy` (a Helm upgrade re-renders the deployments).

## KEDA autoscaling

```bash
reflowfy deploy --keda --keda-min 0 --keda-max 20 --keda-lag-threshold 10
```

KEDA watches the lag of the workers' consumer group on the job topic and scales the worker
Deployment between the bounds: to zero when nothing is queued, up as jobs pile up. Workers
beyond the topic's partition count stay idle, so give the topic at least `--keda-max`
partitions. The manager keeps at most `MAX_IN_FLIGHT_JOBS` (1000) jobs dispatched per
execution, which bounds the lag one execution creates.

```bash
kubectl get scaledobject -n <namespace>
```

## Stopping workers safely

On SIGTERM (scale-down, rollout) a worker stops taking messages, finishes the job in hand, then
leaves the consumer group. A job longer than `terminationGracePeriodSeconds` (120 s) is killed;
once its lease expires (`JOB_RUNNING_LEASE_SECONDS`, 5 minutes) it is run again from the
start, re-sending what it had already written unless the pipeline deduplicates. A worker that
disappears without leaving the group holds its partitions for `KAFKA_SESSION_TIMEOUT_MS`
(10 s). A restarted manager resumes its executions; a replacement pod with a new name takes over
after `DRIVER_LEASE_SECONDS` (60 s). See [Executions](../operations/executions.md).

## External PostgreSQL

```bash
# .env
DEPLOY_POSTGRES=false
DATABASE_URL=postgresql://reflowfy:...@pg.prod:5432/reflowfy
```

`reflowfy deploy` splits the URL into `postgresql.external.*`. Behind PgBouncer, set
`DB_SESSION_KEEPALIVES=false` on the services (PgBouncer rejects the startup options Reflowfy
uses for TCP keepalives).

Finished executions and their jobs are deleted after `EXECUTION_RETENTION_HOURS` (24) by
default; set it to `0` on the manager to keep them.

## Monitoring

```bash
# Pods of the release
reflowfy check

# Executions (manager, through its Route or a port-forward)
kubectl port-forward svc/reflowfy-reflow-manager 8001:8001
curl localhost:8001/executions/<execution_id>/stats
curl localhost:8001/stats/overview

# Prometheus metrics: API and manager on /metrics of their port, workers on :9100/metrics
```

See [Observability](../operations/observability.md) for logs, metrics and job stats, and
[Executions](../operations/executions.md) for pause, resume, cancel and retry.
