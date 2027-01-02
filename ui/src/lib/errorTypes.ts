// The error types that `job_retry` never retries unless a pipeline says otherwise. Python matches
// them by class, subclasses too; a job row has only a name, so each of reflowfy's own is listed.
// tests/unit/test_console_error_types.py compares this with `default_never_retry()`.
const NEVER_RETRIED = new Set([
  'KeyError',
  'TypeError',
  'ValueError',
  'DedupKeyMissing',
  'HookResultError',
  'ParkChunkTooLarge',
  'PermanentDestinationError',
  'PipelineNotFoundError',
  'PipelineStartError',
  'RecordContractError',
  'RecordRateNotSupported',
  'RecordValidationError',
  'RemovedOption',
  'S3ContentError',
  'SecretError',
  'SourceContractError',
  'SourceRoundTripError',
  'SqlTemplateError',
  'StepOutputError',
  'TemplateError',
])

export const neverRetried = (errorType: string): boolean => NEVER_RETRIED.has(errorType)
