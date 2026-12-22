-- =============================================================================
-- Example SQL Query Template
-- =============================================================================
-- Save your reusable query templates in this folder.
-- Use Jinja2-style placeholders ({{ param_name }}) for dynamic values
-- that will be resolved at runtime from pipeline parameters. Each value is
-- sent as a bind parameter, never pasted into the SQL, so it cannot inject.
-- A table or column name cannot be a bind parameter: write
-- {{ table_name | ident }} (letters, digits, _ and . only).
--
-- Usage in a pipeline:
--   def define_source(self, runtime_params):   # from reflowfy import secret, sql_source
--       return sql_source(
--           connection_url=secret("EVENTS_DB_URL"),   -- set it in .env.pipelines
--           query=self.load_query("example_query.sql"),
--           id_column="id",
--       )
--
-- example_query.json beside this file is an Elasticsearch one:
--   elastic_source(url=..., index=..., base_query=self.load_query("example_query.json"))
-- =============================================================================

SELECT
    id,
    event_type,
    user_id,
    status,
    created_at
FROM events
WHERE created_at >= {{ start_time }}::timestamp
  AND created_at <= {{ end_time }}::timestamp
ORDER BY created_at DESC;
