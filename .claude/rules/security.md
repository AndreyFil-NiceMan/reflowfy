---
paths:
  - "reflowfy/core/secrets.py"
  - "reflowfy/core/api_auth.py"
  - "reflowfy/reflow_manager/redaction.py"
  - "reflowfy/factories/**"
  - "reflowfy/observability/access_log.py"
---

# Secrets, redaction, API auth

## Secrets and API auth

- **`secret("ENV")`** (`core/secrets.py`; export it from `reflowfy` in the exports PR) is a
  `str` subclass holding the variable's value but remembering its name. `SourceFactory.serialize`
  writes `{"$secret": "ENV"}`, `SourceFactory.create` reads the variable from the worker's own
  environment (`SecretError` naming it if unset; no default, since a default would not travel).
  The manager plans with it too (`split()` connects), so set it on both. A source config that
  holds a *literal* credential when serialized logs `literal_secret_serialized` once per
  pipeline/type/field.
- **The user's own variables** live in `.env.pipelines` (read by the CLI, where `.env` wins, and by
  compose's manager and api). On a cluster they come from a Secret named by `deploy --env-from-secret`
  (`PIPELINE_ENV_SECRET`, chart `extraEnvFrom`). `deploy` and `run` name the ones
  they do not pass on, never a value. Values are taken as written, `$` and quotes included: the
  scaffolded compose file reads the file with `format: raw` (Docker Compose 2.30), `kubectl create
  secret --from-env-file` does too, and the CLI does when that compose file says so
  (`deploy_values.load_pipelines_env`); a project without it keeps python-dotenv's reading, and
  `run` names the variables whose `$` Compose expands.
- **Redaction.** `BaseSource.secret_fields` names a source's credential keys (Sql:
  `connection_url` — only the URL's password; Elastic: `auth`; S3: `aws_secret_access_key`;
  API: `auth_token`, `headers`). `public_row(row)` (`reflow_manager/redaction.py`:
  `redact_row(row.to_dict())`) is how every route returns a stored row —
  `test_routes_return_stored_rows_only_through_public_row` fails on a bare `to_dict()` — and also
  masks URL passwords in `error_message`/`hook_error`. It hides `job_payload`/`runtime_params` in
  every
  manager route returning job, execution, schedule or DLQ rows: declared fields, any
  credential-named key at any depth (`password`, `token`, `api_key`, `Authorization`,
  `secret`…) and the password of any `scheme://user:pass@host`. Two values under a
  key are a login (username shown) only for `auth`, `basic_auth` and `http_auth`. The stored params
  and payloads are unchanged.
- **`REFLOWFY_API_TOKEN`** (`core/api_auth.py`): set (non-blank) on the API and the manager,
  every route but `/health` and `/metrics` needs `Authorization: Bearer <token>` (CORS
  preflight passes; the token is read per request). The API's `RunClient` sends it
  to the manager. Rejections log `auth_rejected` with `missing`/`invalid`, never the token.
  Helm: `auth.apiToken` or `auth.existingSecret` (api + reflow-manager only); compose:
  `${REFLOWFY_API_TOKEN:-}`. `/docs` is guarded too.
- Tests: `tests/unit/test_secrets.py`, `tests/unit/test_api_auth_and_redaction.py`.

- **A column for an error is `ErrorText`** (`store/storable.py`), which masks as it is written; a
  text cut to a length is masked before the cut. The CLI prints an
  error, and the code that raised it, through `cli/utils.error_text` (URL passwords only: the author
  needs the line a database quotes); a record it prints as it is.
- **Errors quote data.** Engines use `hide_parameters=True`, and any text of an error that leaves
  the process (log, route, job row) goes through `mask_error_text`. Request spans hide what the
  access log does (`tracing.hide_query_values`).
