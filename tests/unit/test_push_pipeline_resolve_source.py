"""PushPipeline.resolve_source and plan_batch: what one job of pushed records plans."""

import pytest

from reflowfy.core.push_pipeline import PushPipeline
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
        return MockSource([])


class _RealSourcePipeline(PushPipeline):
    """Returns a real BaseSource (existing behaviour)."""

    name = "real_source_test"

    def define_source(self, params):
        return MockSource([{"id": params["pushed_records"][0]}])

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        return MockSource([])


class _BadSourcePipeline(PushPipeline):
    name = "bad_source_test"

    def define_source(self, params):
        return 42  # not a BaseSource, not a list

    def define_transformations(self, records, params):
        return []

    def define_destination(self, records, params):
        return MockSource([])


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
                return MockSource([])

        planned = _Default().plan_batch({"records": [{"a": 1}, {"a": 2}]}, [{"a": 1}])
        (job,) = plan_slices(planned, {})
        assert isinstance(job.source, StaticSource)
        assert job.source.fetch({}) == [{"a": 1}]
        assert job.params == {}
