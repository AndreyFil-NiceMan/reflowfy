# reflowfy deploy

> Online: https://reflowfy.dev/cli/deploy

Deploy the API, ReflowManager and workers to Kubernetes or OpenShift with the Helm chart that
ships inside the package. It runs `helm upgrade --install reflowfy <chart>` in your namespace,
then (on OpenShift) creates Routes for the API and the manager.

:::warning Build first
`reflowfy deploy` does **not** build images. Run [`reflowfy build`](./build.md) first; deploy
points the deployments at `<registry>/<project>/reflowfy-<service>:<tag>`.
:::

## Usage

```bash
reflowfy deploy [OPTIONS]
```

Options are read from flags, then the environment, then `.env` in the current directory.

## Prerequisites

1. `helm` (Helm 3) on `PATH` and `kubectl`/`oc` logged in to the cluster. A missing `helm`
   gives a one-line error.
2. The images built and pushed (`reflowfy build`), and the cluster able to pull them
   (`--image-pull-secret` for a private registry).
3. An existing Kafka cluster, with the job topic created (default `reflow.jobs`).
4. KEDA installed in the cluster, if you use `--keda`.

## Options

### Images

| Option | Env var | Default | Description |
|---|---|---|---|
| `--registry` | `REGISTRY` | _(required)_ | Registry the images were pushed to. |
| `--project` | `PROJECT` | the namespace | Path segment in the image names. Note that `reflowfy build` defaults it to `reflowfy`: set `PROJECT` in `.env` so both commands agree. |
| `-t`, `--tag` | `IMAGE_TAG` | installed Reflowfy version | Image tag to deploy. |
| `--image-pull-secret` | `IMAGE_PULL_SECRET` | | `imagePullSecret` for a private registry. |
| `--namespace` | `NAMESPACE` | `reflowfy` | Target namespace. |
| `--busybox-image` | `BUSYBOX_IMAGE` | `busybox:1.36` | Init-container image that waits for PostgreSQL and Kafka. |

Images are deployed with `pullPolicy: Always` and a fresh timestamp on every run, so pods roll
even when the tag did not change.

### Kafka

| Option | Env var | Default | Description |
|---|---|---|---|
| `--kafka` | `KAFKA_BOOTSTRAP_SERVERS` | _(required)_ | Broker address(es), comma-separated. |
| `--kafka-topic` | `KAFKA_TOPIC` | `reflow.jobs` | Job topic. |
| `--kafka-group-id` | `KAFKA_GROUP_ID` | `reflowfy-workers` | Workers' consumer group. |
| `--kafka-sasl` / `--no-kafka-sasl` | `KAFKA_SASL_ENABLED` | `--kafka-sasl` | SASL authentication. |
| `--kafka-username` | `KAFKA_SASL_USERNAME` | | SASL username. |
| `--kafka-password` | `KAFKA_SASL_PASSWORD` | | SASL password, stored in a chart-managed secret. Required with SASL unless `--kafka-existing-secret`. |
| `--kafka-existing-secret` | `KAFKA_SASL_EXISTING_SECRET` | | A secret with `username` and `password` keys, used instead. |

### Database

| Option | Env var | Default | Description |
|---|---|---|---|
| `--deploy-postgres` / `--no-deploy-postgres` | `DEPLOY_POSTGRES` | `--deploy-postgres` | Deploy PostgreSQL (Bitnami subchart). `--no-deploy-postgres` uses `DATABASE_URL` from the environment / `.env` (required then). |
| `--postgres-image` | `POSTGRES_IMAGE` | chart default | Custom PostgreSQL image (e.g. from an internal mirror). |
| `--postgres-password` | `POSTGRES_PASSWORD` | | Password for the `reflowfy` user and the superuser. Applied when the database is first created. |
| `--pg-route` / `--no-pg-route` | `POSTGRES_ROUTE_ENABLED` | `--no-pg-route` | OpenShift passthrough Route (TLS) so desktop pgAdmin/psql can connect. Requires `--postgres-password`. Publishes the database on the apps domain: turn it off afterwards. |

### Workers and KEDA

| Option | Env var | Default | Description |
|---|---|---|---|
| `--workers` | `WORKERS` | `1` | Worker replicas without KEDA. |
| `--keda` / `--no-keda` | `KEDA_ENABLED` | `--no-keda` | Autoscale workers on consumer-group lag. |
| `--keda-min` | `KEDA_MIN_REPLICAS` | `0` | Minimum workers. |
| `--keda-max` | `KEDA_MAX_REPLICAS` | `100` | Maximum workers. |
| `--keda-lag-threshold` | `KEDA_LAG_THRESHOLD` | `10` | Lag per replica that triggers a scale-up. |

### Logs

| Option | Env var | Description |
|---|---|---|
| `--log-destination` | `LOG_DESTINATION` | `stdout`, `elastic` or `both` (chart default `both`). |
| `--elastic-log-url` | `ELASTIC_LOG_URL` | Elasticsearch for shipped logs. |
| `--elastic-log-username` / `--elastic-log-password` | `ELASTIC_LOG_USERNAME` / `ELASTIC_LOG_PASSWORD` | Its credentials (the password goes into a chart-managed secret). |

## What it does not set

There is no flag for the API token (`REFLOWFY_API_TOKEN`) or for the environment variables your
pipelines read (`secret("ENV")`). The token is a chart value (`auth.apiToken` or
`auth.existingSecret`); see [Kubernetes](../deployment/kubernetes.md#api-authentication). The
command prints the full `helm` command (secret values masked) before it runs, which you can
reuse with extra `--set` values.

## Example

```bash
# .env
REGISTRY=registry.lab.local
PROJECT=data-team
NAMESPACE=data-team
KAFKA_BOOTSTRAP_SERVERS=kafka-1.prod:9092,kafka-2.prod:9092
KAFKA_SASL_PASSWORD=...
KEDA_ENABLED=true
KEDA_MAX_REPLICAS=20
```

```bash
reflowfy build
reflowfy deploy
reflowfy check
```

After the deploy, the command prints how to check the pods, routes and (with KEDA) the
`ScaledObject`:

```bash
oc get pods -n data-team
oc get routes -n data-team
oc get scaledobject -n data-team
```

See [Kubernetes / KEDA](../deployment/kubernetes.md) for the chart, its values and operations.
