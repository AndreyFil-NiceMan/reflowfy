# Where to look

One question, one place. Read the row you need, not the folder.

| Question | Place |
|---|---|
| What can a user do with Reflowfy? | [reference/](reference/README.md): an index, then a small file per area |
| How does this code work, and what are its traps? | `.claude/rules/`: a file per area, loaded when you open its code |
| How do I make a change? | [feature-workflow.md](feature-workflow.md) |
| Which kind of work is this request, and what comes first? | [factory/routes.md](factory/routes.md) |
| How do I plan a feature? | [factory/planning.md](factory/planning.md); the plans are in [plans/](plans/) |
| What has the user decided? | [factory/rulings.md](factory/rulings.md) |
| Which bugs keep coming back? | [factory/known-mistakes.md](factory/known-mistakes.md) |
| What proves a feature? | `features/<feature>.toml`: its promises and their tests |
| How do the releases go? | [factory/releases.md](factory/releases.md) |
| Which log events are there? | [logging.md](logging.md) (generated), [observability.md](observability.md) |
| Which states can an object be in? | [state-machines.md](state-machines.md) |
| How fast is it, and what was measured? | [perf/](perf/) |
| How do I test a pipeline, or Reflowfy itself? | [TESTING_PIPELINES.md](TESTING_PIPELINES.md), [E2E_TESTING.md](E2E_TESTING.md) |
| How is it deployed? | [OPENSHIFT_DEPLOYMENT.md](OPENSHIFT_DEPLOYMENT.md), [BASE_IMAGE.md](BASE_IMAGE.md), [FRESH_PROJECT_GUIDE.md](FRESH_PROJECT_GUIDE.md) |
| More on one mechanism | [REFLOW_MANAGER.md](REFLOW_MANAGER.md), [enable_duplicate_records.md](enable_duplicate_records.md), [parked-record-chunks.md](parked-record-chunks.md), [record-rate-delivery.md](record-rate-delivery.md), [postgres-resilience.md](postgres-resilience.md) |
| The documentation users read | the `reflowfy-docs` repository |

**History, not the present:** `superpowers/`, [untangle-plan.md](untangle-plan.md),
[TEST_COVERAGE_PLAN.md](TEST_COVERAGE_PLAN.md) and [DX_IMPROVEMENT_PLAN.md](DX_IMPROVEMENT_PLAN.md)
say what was planned or done at a time. Do not take them for how things are.
