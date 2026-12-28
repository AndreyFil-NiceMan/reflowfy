# Observability stack

Start your project with `reflowfy run`, then, in this repository:

```bash
docker compose -f deploy/observability/docker-compose.yml up -d
```

| Service     | URL                     | Notes                                  |
|-------------|-------------------------|----------------------------------------|
| Prometheus  | http://localhost:9090   | Scrapes `/metrics` at ports 8000 (api), 8001 (manager) and 9100 (a worker) of this machine: `prometheus.yml` |
| Grafana     | http://localhost:3000   | Anonymous admin; **Reflowfy Overview** dashboard auto-loaded |

## Grafana

The dashboard in `grafana/dashboards/reflowfy-overview.json` is provisioned from
`grafana/provisioning/`. Edit the JSON and restart Grafana to update, or edit in
the UI and re-export.

## Kibana (logs + APM)

Logs land in `reflowfy-logs-*` when `LOG_DESTINATION` includes `elastic`. Create
a data view for `reflowfy-logs-*` in Kibana to explore them; APM views appear
automatically once your APM Server ingests traces.

### Logs dashboard

`kibana/` holds a ready-made **Reflowfy logs** dashboard (Kibana 8.8+; checked on 8.8.0 and 8.15.0):

1. **Mappings, before logs arrive** (an existing daily index keeps its old mapping):
   `curl -X PUT "$ES/_index_template/reflowfy-logs" -H 'Content-Type: application/json' -d @kibana/index-template.json`
2. **Import**: Stack Management → Saved Objects → Import → `kibana/kibana-saved-objects.ndjson`
   (creates the `reflowfy-logs-*` data view, an errors saved search and the dashboard).
3. Open **Dashboards → Reflowfy logs**. To narrow it, type e.g. `pipeline_name: my_pipeline`
   or `execution_id: abc` in the query bar; every panel filters on those fields.

Sections: headline counts; per-pod jobs and errors (`kubernetes.pod.name`, so you can see which of several workers is failing); job health (outcomes, p95 duration, records written, failures by
error type); execution tracking (finished by state, runs accepted, stalls/lost leases);
warnings and errors by service and event, plus the error stream; schedulers and DLQ.

The import file is generated: edit `kibana/build_dashboard.py` and run
`python deploy/observability/kibana/build_dashboard.py`. The events and fields it uses are
listed in `docs/logging.md`.

See `../../docs/observability.md` for the full configuration reference.

## PostgreSQL monitoring

The provisioned **Reflowfy PostgreSQL** dashboard uses postgres_exporter metrics
and Kubernetes container metrics. Set the namespace and pod regular expressions
in Grafana to select the database pod. The default matches all pods. Container
panels require cAdvisor and kube-state-metrics scraping. The exporter target
must carry `namespace` and `pod` labels for the filters to work.

For the umbrella Helm chart, enable the bundled exporter with
`--set postgresql.metrics.enabled=true`. If using Prometheus Operator, also set
`--set postgresql.metrics.serviceMonitor.enabled=true` and supply any labels
required by your Prometheus selector through `postgresql.metrics.serviceMonitor.labels`.
Otherwise configure Prometheus to scrape the exporter service on port 9187.
The local Compose Prometheus configuration does not enable a PostgreSQL exporter
by default. External PostgreSQL deployments can supply their own exporter.

### Optional statement statistics

To collect statement statistics on the bundled PostgreSQL server, set
`postgresql.postgresqlSharedPreloadLibraries` to
`pgaudit,pg_stat_statements` in Helm values, preserving any other libraries
already configured. This requires a PostgreSQL restart. Verify the server image
contains the extension, then run `CREATE EXTENSION IF NOT EXISTS pg_stat_statements;`
in each database where statistics are needed using an appropriately privileged
account. Verify with `SHOW shared_preload_libraries;` and query
`pg_stat_statements` in that database.

Statement collection adds overhead and may expose query text to privileged
users. Restrict access to statistics. Exporting statement-level metrics requires
an exporter configuration that supports the extension; the dashboard above uses
standard database metrics and does not require it. Review exporter cardinality
before enabling statement-level series in production.
