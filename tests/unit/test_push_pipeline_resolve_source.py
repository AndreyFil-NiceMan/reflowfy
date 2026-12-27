"""PushPipeline.resolve_source and plan_batch: what one job of pushed records plans."""

import pytest

from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.destinations.console import console_destination
from reflowfy.execution.job_runner import plan_slices
from reflowfy.sources.base import BaseSource
from reflowfy.sources.mock import MockSource
from reflowfy.sources.static import StaticSource


class _ListSourcePipeline(PushPipeline):
    """Returns the current batch's ids directly as records (no fetch)."""

    name = "list_source_test"

    def define_source(self, params):
        return params["pushed_records"]

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        return console_destination()


class _RealSourcePipeline(PushPipeline):
    """Returns a real BaseSource (existing behaviour)."""

    name = "real_source_test"

    def define_source(self, params):
        return MockSource([{"id": params["pushed_records"][0]}])

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        return console_destination()


class _BadSourcePipeline(PushPipeline):
    name = "bad_source_test"

    def define_source(self, params):
        return 42  # not a BaseSource, not a list

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        return console_destination()


class TestResolveSource:
    def test_list_return_is_kept_as_records(self):
        pipeline = _ListSourcePipeline()
        batch_params = {"pushed_records": [101, 102]}
        assert pipeline.resolve_source(batch_params) == [101, 102]

    def test_base_source_is_passed_through(self):
        pipeline = _RealSourcePipeline()
        batch_params = {"pushed_records": [7]}
        source = pipeline.resolve_source(batch_params)
        assert isinstance(source, MockSource)
        assert isinstance(source, BaseSource)

    def test_invalid_return_raises_type_error(self):
        pipeline = _BadSourcePipeline()
        batch_params = {"pushed_records": [1]}
        with pytest.raises(TypeError):
            pipeline.resolve_source(batch_params)


class TestPlanBatch:
    def test_a_list_becomes_one_static_job_carrying_the_raw_records(self):
        planned = _ListSourcePipeline().plan_batch({}, [101, 102])
        (job,) = plan_slices(planned, {})
        assert isinstance(job.source, StaticSource)
        assert job.source.fetch({}) == [101, 102]
        assert job.params == {"pushed_records": [101, 102]}

    def test_without_define_source_the_batch_is_the_job_and_has_no_params(self):
        class _Default(PushPipeline):
            name = "push_default_plan_batch_test"

            def define_transformations(self, records, params):
                return []

            def define_destination(self, records, params):
                return console_destination()

        planned = _Default().plan_batch({"records": [{"a": 1}, {"a": 2}]}, [{"a": 1}])
        (job,) = plan_slices(planned, {})
        assert isinstance(job.source, StaticSource)
        assert job.source.fetch({}) == [{"a": 1}]
        assert job.params == {}


class TestPushedRecordsInHooks:
    """Every hook of a PushPipeline job reads its share in ``pushed_records``."""

    def _run(self, pipeline, batch):
        from reflowfy.execution.job_runner import run_job_records

        planned = pipeline.plan_batch({"records": batch}, batch)
        (slice_,) = list(plan_slices(planned, {}))
        params = dict(planned.params)
        records, out, _, destination = run_job_records(slice_.source, pipeline, params)
        return records, out, params, destination

    def test_default_mode_transformation_reads_pushed_records_as_pushed(self):
        from reflowfy.transformations.decorators import transformation

        seen = {}

        @transformation(name="push_hooks_read_pushed")
        def read_pushed(records, params):
            seen["pushed"] = params["pushed_records"]
            for record in records:
                record["id"] *= 10  # in place: pushed_records must not follow
            return records

        class _Default(PushPipeline):
            name = "push_hooks_default"

            def define_transformations(self, records, params):
                return [read_pushed()]

            def define_destination(self, records, params):
                seen["at_destination"] = params["pushed_records"]
                return console_destination()

        _, out, params, _ = self._run(_Default(), [{"id": 1}, {"id": 2}])

        assert out == [{"id": 10}, {"id": 20}]
        assert seen["pushed"] == [{"id": 1}, {"id": 2}]
        assert seen["at_destination"] == [{"id": 1}, {"id": 2}]
        assert params["pushed_records"] == [{"id": 1}, {"id": 2}]

    def test_define_source_mode_keeps_the_keys_not_the_fetched_records(self):
        _, _, params, _ = self._run(_RealSourcePipeline(), [7])
        assert params["pushed_records"] == [7]

    def test_a_define_jobs_override_gets_only_what_it_attached(self):
        from reflowfy.execution.job_runner import job, run_job_records

        class _OwnPlan(PushPipeline):
            name = "push_hooks_own_plan"

            def define_jobs(self, params):
                for parent in params["records"]:
                    yield job([{"child_of": parent["id"]}], parent_id=parent["id"])

            def define_transformations(self, records, params):
                return []

            def define_destination(self, records, params):
                return console_destination()

        pipeline = _OwnPlan()
        (planned,) = list(plan_slices(pipeline.define_jobs({"records": [{"id": 3}]}), {}))
        params = dict(planned.params)
        run_job_records(planned.source, pipeline, params)

        assert params == {"parent_id": 3}  # no pushed_records made up from its records

    def test_other_pipelines_get_no_pushed_records(self):
        from reflowfy.core.abstract_pipeline import AbstractPipeline
        from reflowfy.execution.job_runner import run_job_records

        class _Plain(AbstractPipeline):
            name = "push_hooks_plain"

            def define_source(self, params):
                return StaticSource([{"id": 1}])

            def define_transformations(self, records, params):
                return []

            def define_destination(self, records, params):
                return console_destination()

        params: dict = {}
        run_job_records(StaticSource([{"id": 1}]), _Plain(), params)
        assert "pushed_records" not in params


def test_a_local_run_gives_hooks_every_reserved_key_a_worker_job_has():
    # reflowfy test / reflowfy.testing used to leave out batch_number, total_batches,
    # retry_count and is_retry, so a hook reading one worked on a worker only.
    from reflowfy.core.execution_context import build_flat_runtime_params_from_metadata
    from reflowfy.execution.job_runner import preview_runtime_params

    flat = preview_runtime_params("p", {"env": "dev"})
    on_worker = build_flat_runtime_params_from_metadata({"runtime_params": {"env": "dev"}})

    assert set(flat) == set(on_worker)
    assert flat["env"] == "dev" and flat["pipeline_name"] == "p"
    assert (flat["batch_number"], flat["total_batches"]) == (1, 1)
    assert (flat["retry_count"], flat["is_retry"]) == (0, False)
    assert flat["execution_id"] and flat["batch_id"] and flat["created_at"]


def test_records_that_are_no_list_are_one_error():
    errors = _ListSourcePipeline().validate_parameters({"records": "x"})
    assert errors == ["Parameter 'records' must be array, got str"]


def test_records_that_cannot_be_compared_with_a_list_are_one_error():
    class Table:
        """As a pandas DataFrame: comparing it with a list raises."""

        def __eq__(self, other: object) -> bool:
            raise ValueError("ambiguous")

    errors = _ListSourcePipeline().validate_parameters({"records": Table()})
    assert errors == ["Parameter 'records' must be array, got Table"]
