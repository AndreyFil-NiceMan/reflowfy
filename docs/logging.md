# Logging map

Every log line is one ECS-shaped JSON object (`LOG_JSON=false` gives text with the same context appended). Configured by `reflowfy/observability/logging.py`.

## How a line gets its fields

- **Always**: `@timestamp` (the record's own time), `log.level`, `logger`, `log.origin.*`, `message`, `service.name`/`.version`/`.environment`, `host.name`, `process.pid`.
- **Where it ran**: `host.name` and, in Kubernetes, `kubernetes.pod.name` (the replica that wrote the line), `kubernetes.namespace`, `kubernetes.node.name`. The Helm chart passes them from the downward API for the api, manager and workers; outside Kubernetes they are omitted.
- **Bound context** (`log_context(...)` / `@bind_log_context(...)` in `observability/context.py`): `execution_id`, `job_id`, `pipeline_name`, `pushed_records_count`, trace ids. Bound once per job (worker) or per execution (manager), so messages don't repeat them.
- **`extra={...}`**: any key is emitted as-is (nothing is dropped). `event` becomes `event.action`.
- **Errors**: `error.type`, `error.message`, `error.stack_trace` when `exc_info` is set.

## Field dictionary

| Field | Meaning |
|---|---|
| `event.action` | Stable snake_case name of what happened; filter on this, not the message. Low cardinality. |
| `execution_id`, `job_id`, `pipeline_name`, `schedule_name`, `dlq_job_id` | Identity |
| `state` | Execution/job state at that moment |
| `jobs_total/_completed/_failed/_dispatched/_pending/_in_flight/_cancelled/_due` | Job counts |
| `records_in`, `records_out` | Record counts |
| `records_skipped` | Records a per-record transformation dropped with `SkipRecord` (the reasons are in the message, not a field) |
| `transformation`, `mode`, `concurrency` | A transformation step: its name, how it ran (`sync` / `async` / `per_record`), records in flight at once (per_record only) |
| `duration_ms`, `destination_write_ms` | Timings |
| `skip_reason`, `reason` | Why a job was dropped / skipped |
| `error_type` | Exception class name |
| `failed_step` | On `job_failed`: the step the job failed in (`source.fetch`, `transform clean`, …); null when it failed outside one, e.g. in `define_destination` |
| `kafka_partition`, `kafka_offset` | Message position (worker) |
| `rate_limit`, `retry_in_s`, `retry_count` | Throttling / retry |

## Rules

- Never log record contents, runtime-param values or credentials (counts only: `param_count`).
- A new terminal state or silent short-circuit needs an `event`, a `JobStats` field and a metrics label (see CLAUDE.md, Observability).
- Threads do not inherit `log_context`: pass `execution_id` in `extra=` there (see `_PlanLease`).

## Events by module

<!-- Written by scripts/gen_log_events.py: do not edit. -->

- `analytics/queries.py`: `analytics_query`, `analytics_query_failed`
- `api/app.py`: `no_pipelines`, `pipeline_route_failed`, `routes_ready`, `routes_setup`, `service_listen`, `service_start`, `status_manager_unreachable`
- `api/event_routes.py`: `live_stream_lost`, `live_stream_unavailable`
- `api/routes.py`: `route_registered`, `run_failed`, `run_finished`, `run_requested`
- `api/run_client.py`: `execution_submit`, `execution_submit_confirmed`, `execution_submit_error`, `execution_submit_rejected`, `execution_submitted`
- `api/ui.py`: `ui_not_served`, `ui_served`
- `cli/commands/analytics_cmd.py`: `analytics_address_split`, `analytics_schema_initialized`, `analytics_unreachable`
- `cli/commands/test.py`: `pipeline_start_divergent`, `pipeline_start_follow_failed`, `pipeline_start_follow_skipped`, `pipeline_start_followed`, `preview_no_data`, `rate_limit_paced`
- `cli/commands/validate.py`: `project_validated`
- `core/abstract_pipeline.py`: `pipeline_not_describable`, `pipeline_register_failed`
- `core/api_auth.py`: `auth_configured`, `auth_rejected`
- `core/delivery.py`: `record_sent_hook_cancelled`, `record_sent_hook_failed`, `record_sent_hook_timeout`
- `core/health.py`: `health_check_failed`
- `core/http_errors.py`: `http_error_body`
- `core/pipeline_discovery.py`: `component_load_failed`, `component_loaded`, `discovery_done`, `discovery_empty`, `discovery_start`, `pipeline_code_problem`
- `core/pipeline_starts.py`: `pipeline_start_requested`
- `core/record_steps.py`: `record_skipped`
- `core/registry.py`: `pipeline_name_conflict`, `pipeline_registered`
- `core/request_checks.py`: `request_refused`
- `core/retry.py`: `step_retry`
- `core/spans.py`: `span_not_described`
- `destinations/api.py`: `api_params_field_unmatched`, `api_per_record_sent`, `api_request_without_body`, `api_requests_retried`, `api_response_body_error`, `health_check_failed`, `health_check_skipped`
- `destinations/delivered.py`: `destination_retry_resumed`
- `destinations/ibm_mq.py`: `ibm_mq_sent`
- `destinations/kafka.py`: `kafka_batch_sent`, `kafka_lag_check_error`, `kafka_lag_high`, `kafka_lag_not_checked`, `producer_setting_ignored`
- `destinations/pool.py`: `pool_closed`, `pool_config_invalid`, `pool_connection_close_error`, `pool_connection_created`, `pool_connection_evicted`, `pool_connection_reused`, `pool_opened`
- `destinations/rabbitmq.py`: `rabbitmq_batch_sent`
- `destinations/record.py`: `destination_optional_failed`, `destination_optional_unhealthy`, `destination_per_record`, `records_all_skipped`, `records_routed`, `records_skipped`
- `destinations/s3.py`: `s3_bucket_probe_forbidden`, `s3_key_repeated`, `s3_objects_written`
- `execution/content_dedup.py`: `dedup_account_unknown`, `dedup_literal_credential`
- `execution/job_runner.py`: `job_dropped`, `record_failed`, `records_skipped`, `skipjob_raised`
- `execution/record_rate.py`: `record_rate_db_error`, `record_rate_give_back_failed`, `record_rate_paced`, `record_rate_planned`, `record_rate_sent`, `record_rate_wait`, `record_rate_waiting`
- `execution/transformation_runner.py`: `step_blocks_event_loop`, `transform_declined`, `transform_per_record_start`
- `factories/source_factory.py`: `literal_secret_serialized`, `source_config_incomplete`
- `observability/tracing.py`: `tracing_enabled`, `tracing_error`, `tracing_flushed`, `tracing_setting_invalid`
- `reflow_manager/analytics_routes.py`: `analytics_stale_rows_hidden`
- `reflow_manager/analytics_sync.py`: `analytics_batch_resent`, `analytics_disabled`, `analytics_error_not_recorded`, `analytics_lease_freed`, `analytics_split_unchecked`, `analytics_sync_error`, `analytics_sync_failed`, `analytics_sync_lease`, `analytics_sync_start`, `analytics_synced`, `analytics_unreachable`, `analytics_values_changed`
- `reflow_manager/app.py`: `analytics_history_skipped`, `analytics_retry_waiting_for_sync`, `db_init`, `db_ready`, `driver_leases_released`, `execution_errors_capped`, `hooks_abandoned`, `recovery_check`, `recovery_found`, `recovery_none`, `recovery_resume_scheduled`, `recovery_scheduled`, `resume_failed`, `run_accepted`, `run_failed`, `run_refused_no_kafka`, `run_undeclared_params`, `scheduler_init_failed`, `scheduler_ready`, `service_config`, `service_listen`, `service_start`, `service_stop`, `service_stopped`, `stats_error`
- `reflow_manager/archaeologist.py`: `archaeologist_records_changed`, `archaeologist_run_started`, `archaeologist_search_failed`, `archaeologist_searched`, `archaeologist_source_left_out`
- `reflow_manager/content_dedup_scheduler.py`: `analytics_history_dropped`, `dedup_hashes_purged`, `executions_kept_for_child_runs`, `executions_purged`, `retention_waiting_for_analytics`, `run_requests_purged`, `sweeper_error`, `sweeper_start`
- `reflow_manager/database.py`: `db_connect_retry`, `index_build_skipped`, `index_build_waiting`, `index_built`, `index_check_failed`, `migration_skipped`, `schedules_table_replaced`
- `reflow_manager/dispatcher.py`: `job_payload_by_reference`, `job_unsendable`, `kafka_send_error`, `producer_reset`, `rate_limit_wait`
- `reflow_manager/dlq_routes.py`: `dlq_cancel_rejected`, `dlq_cancelled`, `dlq_dispatch_empty`, `dlq_dispatch_error`, `dlq_dispatch_rejected`, `dlq_dispatch_requested`, `dlq_schedule_rejected`, `dlq_scheduled`, `dlq_undeclared_params`
- `reflow_manager/dlq_scheduler.py`: `dlq_archived`, `dlq_dispatch_error`, `dlq_dispatched`, `dlq_due`, `dlq_job_due`, `dlq_poll_error`, `dlq_process`, `dlq_rescheduled`
- `reflow_manager/drive_loop.py`: `dispatch_db_error`, `dispatch_handed_over`, `dispatch_queue_unavailable`, `dispatch_skipped`, `dispatch_stalled`, `dispatch_stopped`, `dispatcher_close_error`, `driver_claim_db_error`, `driver_release_error`, `driver_replaced`, `driver_standby`, `empty_plan_settle_deferred`, `execution_drive_end`, `execution_finished`, `execution_no_data`, `execution_no_records`, `jobs_missing`, `lease_expired`, `mark_sent_error`, `no_data_check_error`, `orphaned_jobs_requeued`, `rate_bucket_cleanup_error`, `record_rate_in_flight_capped`, `record_rate_in_flight_uncapped`, `rollback_error`, `sent_jobs_unmarked`
- `reflow_manager/execution.py`: `execution_created`, `execution_transition_refused`, `failed_records_deleted`, `failed_records_not_deleted`, `terminal_listener_error`
- `reflow_manager/failed_records.py`: `failed_records_held`, `failed_records_requeued`
- `reflow_manager/job_manager.py`: `failed_records_returned`, `unstarted_jobs_cancelled`
- `reflow_manager/lease_keeper.py`: `driver_heartbeat_error`
- `reflow_manager/lifecycle.py`: `execution_chained`, `hook_failed`, `hook_fired`, `hook_lost`, `hook_recovered`, `hook_sweep_error`, `hooks_already_fired`, `rate_bucket_cleanup_error`, `record_rate_summary`, `record_rate_summary_error`
- `reflow_manager/live_feed.py`: `live_feed_execution_failed`, `live_feed_failed`, `live_feed_started`, `live_feed_stopped`
- `reflow_manager/local_dispatcher.py`: `local_dispatch_error`
- `reflow_manager/manager.py`: `manager_init`
- `reflow_manager/periodic.py`: `scheduler_already_running`, `scheduler_error`, `scheduler_start`, `scheduler_stopped`, `scheduler_stopping`
- `reflow_manager/pipeline_runner.py`: `execution_mode`, `plan_aborted`, `plan_complete`, `plan_heartbeat_error`, `plan_lease_error`, `plan_paused`, `plan_save`, `plan_split`, `plan_start`
- `reflow_manager/pipeline_scheduler.py`: `schedule_disabled`, `schedule_dispatched`, `schedule_due`, `schedule_reenabled`, `schedule_refused`, `schedule_registered`, `schedule_still_paused`, `schedule_sync_failed`, `schedule_trigger`, `schedule_trigger_error`, `schedule_updated`, `scheduler_poll_error`
- `reflow_manager/rate_limiter.py`: `rate_limit_changed`
- `reflow_manager/recovery.py`: `execution_resume`, `plan_abandoned`, `plan_waiting`, `resume_db_error`, `resume_nothing_to_do`, `resume_pipeline_missing`, `resume_skipped`
- `reflow_manager/schedule_routes.py`: `schedule_paused`, `schedule_resumed`
- `reflow_manager/start.py`: `db_close_error`, `dispatch_failed`, `execution_mark_failed_error`, `execution_mark_failed_retry`, `jobs_failed_with_run`, `runs_handed_over`, `runs_still_going`
- `reflow_manager/start_poller.py`: `pipeline_start_failed`, `pipeline_started`
- `reflow_manager/supervisor.py`: `dispatch_recovered`, `dispatch_recovery_error`, `dispatch_sweep_error`, `plan_recovery_error`
- `reflow_manager/system_health.py`: `system_health_probe_failed`
- `sources/api.py`: `ids_not_found`
- `sources/base.py`: `source_type_replaced`
- `sources/elastic.py`: `elastic_now_in_query_string`, `max_slices_capped`, `pit_close_error`, `range_missing_sort_field`, `range_windows_planned`, `source_aggs_ignored`, `source_option_ignored`, `source_page`, `source_planned`
- `sources/s3.py`: `s3_csv_extra_fields`, `s3_object_empty`
- `sources/sql.py`: `sql_duplicate_columns`, `sql_null_ids_planned`, `sql_time_column_unused`, `sql_windows_planned`
- `sources/step_fetch.py`: `fetch_blocks_event_loop`, `hook_fetch_not_kept`, `source_fetches`
- `store/db_settings.py`: `database_options_ignored`
- `store/leases.py`: `job_lease_too_short`
- `transformations/registry.py`: `transformation_registered`
- `worker/consumer.py`: `commit_failed_rebalance`, `consumer_connected`, `consumer_start_failed`, `consumer_start_retry`, `consumer_stopped`, `job_claim_abandoned`, `job_failed_recorded`, `job_payload_missing`, `job_received`, `message_bad_schema`, `message_empty`, `message_error`, `message_invalid`, `worker_stuck_exit`
- `worker/executor.py`: `destination_close_error`, `destination_send`, `destination_unhealthy`, `job_cancelled`, `job_completed`, `job_deduplicated`, `job_empty`, `job_failed`, `job_parked`, `job_paused`, `job_processing`, `job_redelivered`, `job_resumed`, `job_sent_nothing`, `job_timed_out`, `parked_plan_missing`, `pipeline_starts_dropped`, `pipelines_started`, `record_rate_job_too_long`, `record_rate_lookup_failed`, `record_rate_park_unavailable`, `record_rate_stopped`, `records_deduplicated`, `slice_drop_ignored`
- `worker/job_stats.py`: `transform_applied`
- `worker/job_store.py`: `db_update_error`, `dedup_waiting`, `failed_records_returned`, `heartbeat_error`, `job_cancelled`, `job_claim_check_error`, `job_claim_error`, `job_claim_lost`, `job_outcome_not_saved`, `job_retry_config_error`, `job_retry_exhausted`, `job_retry_scheduled`, `job_row_missing`, `job_status_saved`, `worker_db_recovered`, `worker_db_wait`
- `worker/main.py`: `service_config`, `service_start`, `service_stop`, `shutdown_drain`, `shutdown_forced`, `worker_crashed`, `worker_ready`
- `worker/parking.py`: `record_rate_park_unavailable`, `record_rate_plan_saved`
- `worker/presence.py`: `worker_heartbeat_failed`, `worker_heartbeat_restored`, `worker_registered`, `worker_stop_not_recorded`, `worker_stopped`
- `worker/record_claims.py`: `dedup_claims_not_ours`, `dedup_optional_released`, `dedup_release_failed`, `dedup_sent_kept`

<!-- end of the events -->
