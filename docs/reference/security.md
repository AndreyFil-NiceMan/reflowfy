# Secrets and access

## Secrets

`secret("ENV_NAME")` holds the value of an environment variable but serializes as `{"$secret": "ENV_NAME"}`, so the credential never travels in a job message. Each worker reads it from its own environment: locally from `.env.pipelines` (`reflowfy test` and docker compose), on a cluster from the Secret named by `reflowfy deploy --env-from-secret`. A literal credential in a source config logs `literal_secret_serialized`.

## Secrets and API auth

- `REFLOWFY_API_TOKEN` on the API and manager makes every route except `/health` and `/metrics` require `Authorization: Bearer <token>` (Helm: `auth.apiToken` or `auth.existingSecret`).
- Stored rows are returned through `public_row`, which hides declared credential fields, any credential-named key at any depth, and URL passwords. The text of an error is stored without URL passwords (as is the reason of a skipped record or a dropped job) and without the values a database quotes.
