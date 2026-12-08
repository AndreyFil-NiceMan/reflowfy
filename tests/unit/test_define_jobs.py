"""Unit tests for the define_jobs hook and chunk() job sizing."""

import pytest

from reflowfy import chunk
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.planning import PlannedJob, ResolvedPlan
from reflowfy.execution.job_runner import plan_slices
from reflowfy.sources.mock import MockSource
from reflowfy.sources.static import StaticSource


class TestChunk:
    def test_size_one_gives_one_chunk_per_record(self):
        assert chunk([1, 2, 3], size=1) == [[1], [2], [3]]

    def test_default_size_is_one(self):
        assert chunk([1, 2, 3]) == [[1], [2], [3]]

    def test_remainder_lands_in_last_chunk(self):
        assert chunk([1, 2, 3], size=2) == [[1, 2], [3]]

    def test_size_larger_than_input_gives_single_chunk(self):
        assert chunk([1, 2, 3], size=10) == [[1, 2, 3]]

    def test_empty_records_gives_no_chunks(self):
        assert chunk([], size=5) == []

    def test_size_below_one_rejected(self):
        with pytest.raises(ValueError, match="must be >= 1"):
            chunk([1, 2, 3], size=0)


class TestPlanSlicesJobPlan:
    def test_list_of_chunks_becomes_one_static_source_per_chunk(self):
        slices = list(plan_slices(chunk([1, 2, 3], size=1), {}))

        assert len(slices) == 3
        assert all(isinstance(s.source, StaticSource) for s in slices)
        assert [s.source.fetch({}) for s in slices] == [[1], [2], [3]]

    def test_empty_chunks_produce_no_jobs(self):
        slices = list(plan_slices([[], [{"id": 1}], []], {}))

        assert len(slices) == 1
        assert slices[0].source.fetch({}) == [{"id": 1}]

    def test_empty_plan_produces_no_jobs(self):
        assert list(plan_slices([], {})) == []

    def test_source_element_splits_itself(self):
        # MockSource.split() chunks its data by batch_size -> 2 jobs
        plan = [[{"id": 0}], MockSource(data=[{"id": 1}, {"id": 2}], batch_size=1)]

        slices = list(plan_slices(plan, {}))

        assert len(slices) == 3
        assert [s.source.fetch({}) for s in slices] == [
            [{"id": 0}],
            [{"data": {"id": 1}}],
            [{"data": {"id": 2}}],
        ]

    def test_flat_record_list_is_rejected_with_a_hint(self):
        with pytest.raises(TypeError, match="chunk"):
            list(plan_slices([{"id": 1}, {"id": 2}], {}))

    def test_non_list_source_still_uses_split(self):
        source = MockSource(data=[{"id": 1}, {"id": 2}], batch_size=2)

        slices = list(plan_slices(source, {}))

        assert len(slices) == 1

    def test_source_without_split_is_a_single_job(self):
        class _DuckSource:
            def fetch(self, runtime_params, limit=None):
                return [{"id": 1}]

        source = _DuckSource()

        assert [s.source for s in plan_slices(source, {})] == [source]


class TestPlanSlicesStreaming:
    """define_jobs may yield: the plan is consumed lazily, never materialized."""

    def test_generator_plan_becomes_one_job_per_yield(self):
        def plan():
            for i in range(3):
                yield [{"id": i}]

        slices = list(plan_slices(plan(), {}))

        assert [s.source.fetch({}) for s in slices] == [[{"id": 0}], [{"id": 1}], [{"id": 2}]]

    def test_generator_plan_is_not_materialized(self):
        """An unbounded plan must be safe to consume one job at a time."""
        planned = 0

        def endless_plan():
            nonlocal planned
            while True:
                planned += 1
                yield [{"id": planned}]

        slices = plan_slices(endless_plan(), {})
        first = next(slices)

        assert first.source.fetch({}) == [{"id": 1}]
        assert planned == 1, "planning ran ahead of consumption"

    def test_generator_of_sources_still_splits_each_one(self):
        def plan():
            yield MockSource(data=[{"id": 1}, {"id": 2}], batch_size=1)

        assert len(list(plan_slices(plan(), {}))) == 2


class _DefineJobsPipeline(AbstractPipeline):
    name = "unit_define_jobs_pipeline"

    def define_jobs(self, runtime_params):
        return chunk([{"n": i} for i in range(3)], size=runtime_params["job_size"])

    def define_destination(self, records, runtime_params):
        return None

    def define_transformations(self, records, runtime_params):
        return []


class _DefineSourcePipeline(AbstractPipeline):
    name = "unit_define_source_pipeline"

    def define_source(self, runtime_params):
        return MockSource(data=[{"id": 1}], batch_size=1)

    def define_destination(self, records, runtime_params):
        return None

    def define_transformations(self, records, runtime_params):
        return []


class _NoHookPipeline(AbstractPipeline):
    name = "unit_no_hook_pipeline"

    def define_destination(self, records, runtime_params):
        return None

    def define_transformations(self, records, runtime_params):
        return []


class TestDefineJobsHook:
    def test_resolve_uses_define_jobs_plan(self):
        pipeline = _DefineJobsPipeline()

        plan = pipeline.resolve({"job_size": 1})

        assert len(list(plan_slices(plan.jobs, {}))) == 3

    def test_job_size_controls_job_count(self):
        pipeline = _DefineJobsPipeline()

        plan = pipeline.resolve({"job_size": 2})

        assert len(list(plan_slices(plan.jobs, {}))) == 2

    def test_define_jobs_defaults_to_define_source(self):
        pipeline = _DefineSourcePipeline()

        assert isinstance(pipeline.resolve({}).jobs, MockSource)

    def test_neither_hook_implemented_raises(self):
        with pytest.raises(NotImplementedError, match="define_source\\(\\) or define_jobs\\(\\)"):
            _NoHookPipeline().resolve({})


class TestPlanSlicesCarriesJobParams:
    """Params the planner attaches to a job must reach every job its source splits into."""

    def test_job_params_survive_a_source_that_splits_itself(self):
        source = MockSource(data=[{"id": 1}, {"id": 2}], batch_size=1)

        slices = list(plan_slices(PlannedJob(source, {"pushed_records": [7]}), {}))

        assert len(slices) == 2
        assert all(s.params == {"pushed_records": [7]} for s in slices)

    def test_a_list_of_records_is_one_job_carrying_them(self):
        slices = list(plan_slices(PlannedJob([{"id": 1}], {"current_id": 1}), {}))

        assert [(s.source.fetch({}), s.params) for s in slices] == [
            ([{"id": 1}], {"current_id": 1})
        ]


class TestJobHelper:
    """reflowfy.job() is how a custom plan says what one job is *about*."""

    def test_job_carries_its_records_and_params(self):
        from reflowfy import job

        assert job([{"n": 1}], current_id=7) == PlannedJob([{"n": 1}], {"current_id": 7})

    def test_job_params_reach_each_planned_slice(self):
        from reflowfy import job

        slices = list(plan_slices([job([{"n": i}], current_id=i) for i in (1, 2)], {}))

        assert [s.params for s in slices] == [{"current_id": 1}, {"current_id": 2}]

    def test_a_plan_without_job_falls_back_to_the_execution_params(self):
        """chunk() attaches nothing, so those jobs just get the execution's params."""
        slices = list(plan_slices(chunk([{"n": 1}, {"n": 2}], size=1), {}))

        assert all(s.params == {} for s in slices)
        plan = ResolvedPlan(params={"env": "prod"}, jobs=None)
        assert plan.job_params(slices[0]) == {"env": "prod"}

    def test_execution_only_params_reach_no_job(self):
        plan = ResolvedPlan({"records": [1, 2], "env": "prod"}, None, ("records",))

        assert plan.job_params(PlannedJob([], {"current_id": 1})) == {
            "env": "prod",
            "current_id": 1,
        }


class _RaisingPlanPipeline(AbstractPipeline):
    name = "unit_raising_define_jobs_pipeline"

    def define_jobs(self, runtime_params):
        yield [{"n": 1}]
        raise RuntimeError("parent lookup failed")

    def define_destination(self, records, runtime_params):
        return None

    def define_transformations(self, records, runtime_params):
        return []


def test_generator_define_jobs_errors_name_the_hook():
    """A yielding define_jobs runs during planning, not resolve() — still labelled."""
    from reflowfy.core.exceptions import PipelineError
    from reflowfy.reflow_manager.pipeline_runner import _iter_plan

    pipeline = _RaisingPlanPipeline()
    plan = pipeline.resolve({})

    with pytest.raises(PipelineError, match="define_jobs"):
        list(_iter_plan(pipeline.name, plan_slices(plan.jobs, {})))
