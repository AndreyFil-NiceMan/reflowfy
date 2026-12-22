"""
A transformation to share between pipelines:

    from transformations.example_transform import example_transform

    def define_transformations(self, records, runtime_params):
        return [example_transform]
"""

from typing import Any, Dict

from reflowfy import PipelineError, Records, get_logger, transformation

# The worker adds execution_id, job_id and pipeline_name to every line logged here.
logger = get_logger(__name__)


@transformation
def example_transform(records: Records, runtime_params: Dict[str, Any]) -> Records:
    """Mark each record of the job with the run that processed it.

    This one gets all the records of a job at once. For one record at a time, use
    @transformation(per_record=True) on a function of (record, runtime_params).
    """
    # Raising fails the job; the message ends up on the job, with this step's name.
    if runtime_params.get("strict") and not records:
        raise PipelineError("strict mode: expected at least one record")

    logger.info("Tagging %d records", len(records))
    for record in records:
        record["_processed_by"] = "reflowfy"
        record["_execution_id"] = runtime_params.get("execution_id", "unknown")
    return records
