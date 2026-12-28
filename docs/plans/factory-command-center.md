# Plan: Reflowfy development factory and command center (phase 1)

Status: draft — proposal only; no runtime code or approvals

## The request

> Ok please make a plan not how to make framework , let’s try to make good code factory in reflowfy , I want to make good factory and ui for me to execute missions and track agents

The follow-up "Continue" asks to prepare an implementation-ready specification. The maintainer also requested an Engineering Intelligence workflow that collects recurring findings and successful lessons across all engineering activity, not only bugs. The maintainer also wants scheduled agents that proactively discover security, feature, bug-fix and other engineering opportunities. This plan deliberately targets Reflowfy, not a general-purpose agent framework. Reuse the existing factory practices in docs/factory, CLAUDE.md and .claude/rules; keep production execution independent.

## The user story

As the Reflowfy maintainer, I want to submit a mission, see exactly which agents and engineering stages are active, inspect evidence and intervene at approval boundaries, so I can run several engineering tasks without switching between terminals or losing their history. Today I run coding sessions manually and inspect Git/CI separately.

First usable mission: investigate a reproducible PostgreSQL dispatch or worker issue. The factory records the baseline, launches one bounded agent in a private workspace, shows its actions and test results, runs the required existing gates, and presents a patch and evidence for review. No automatic merge. A second mission may queue or execute in a different workspace within capacity.

## What the user writes and sees

### Launch and deployment

Proposed local, desktop-oriented development application under `factory/`, with its own pyproject/lockfile and web package. Suggested command after its implementation: `cd factory && uv run factory serve --repo ..`. It binds 127.0.0.1 by default and authenticates browser/API requests with a local session and CSRF protection. The UI is served from the same origin. No public bind in phase 1. Store state, logs and workspaces outside the checkout (local gitignored/private application data directory with owner-only permissions). No production wheel, service, deployment chart or dependency change is needed. All commands in this draft are proposed; none claim to work yet.

### User interface

- Missions: list with global filters for status, type, priority, branch and created time; create mission; queue, cancel and open details. Empty, loading, error and disconnected states are distinct.
- New mission: title (required, 1–120 characters); objective (required, 1–12,000 characters); type (bug, feature, review, optimization, investigate; default investigate); base branch (required; default main if it exists); priority (normal/high, default normal); agent provider (configured default); budget (optional maximum wall time and provider-reported token limit; default 30 minutes per attempt, 2 concurrent sessions). Configuration memory limits and provider choice are proposals; absence of usage is displayed as unknown, not zero. A branch/base commit resolves once at mission start and is persisted.
- Mission details: summary and state, execution DAG/list, child sessions, baseline and candidate commits, diff, artifacts, approval requests, test/gate results and redacted activity timeline. Every event has server timestamp and sequence. An interrupted stream visibly shows stale state and reconnects from its last sequence.
- Agents: live sessions with parent, task, provider/model if reported, workspace name, state, latest observed action, heartbeat, elapsed time, usage/cost if reported and logs. Show "waiting for provider" rather than inventing private reasoning. No nested-agent visibility guarantee unless the provider exposes events.
- Approvals: exact plan or patch hash, rationale, evidence and approve/reject action. Decisions are immutable audit events; any changed plan/diff invalidates the associated approval. A rejected plan creates a new revision only on user instruction.
- History: completed/failed/cancelled missions, test artifacts, PR link when explicitly created and its last checked status. No PR or merge is implied by an agent's own success message.
- Schedules: create, edit, enable/pause, run now and inspect recurring discovery missions. Show agent template, timezone, cadence, next/last run, status, budget, result counts and execution history. No schedule is enabled by default. A paused schedule stops new dispatches, not already-running missions.
- Opportunity Inbox: triage evidence-linked feature ideas, bug hypotheses, security findings, performance targets, test gaps, debt and process improvements. Show severity when established, impact, evidence confidence, estimated effort (explicitly uncertain), overlap with open work, source mission and approval state. Approve to create one normal mission, defer, reject or mark duplicate.
- Engineering Intelligence: searchable review inbox of observations from all missions, evidence links, duplicate groups, recurring patterns, successful approaches, cost and quality trends, and prevention/improvement proposals. Filter by category, component, mission, agent/provider, evidence status and date. Review, link, duplicate, reject or approve an observation or proposed follow-up. Show actual denominators, unknown metrics and last measured dates; no invented scores.
- Invalid input receives field errors. Duplicate submissions use an idempotency key. Insufficient permissions, unconfigured provider, missing executable, dirty base, forbidden path, exhausted budget and missing required gate are explicit failures/blocked states, never a silent success.

### Backend layout

```
factory/
  pyproject.toml
  src/reflowfy_factory/
    app.py               # FastAPI app / same-origin API
    domain.py            # typed mission, event, attempt, approval contracts
    store.py             # SQLite migrations, transactions and state transitions
    scheduler.py         # bounded queue, cancellation, crash reconciliation
    workspace.py         # pinned Git worktrees and candidate artifacts
    adapters/            # fake deterministic adapter, then one real provider
    workflows/           # explicit engineering stage definitions
    evaluation.py        # existing gates from trusted controller
    intelligence/       # observations, evidence, patterns and proposals
  frontend/              # React, TypeScript, shadcn/ui
  tests/
  README.md
```

Use a single local controller, SQLite WAL, short transactions, foreign keys, busy timeout and a single writer/transaction boundary. Agent subprocess I/O and network calls occur outside transactions. No Kafka, Redis, ClickHouse, Temporal, production database or Kubernetes in the first local implementation. Provider integration requires a small capability spike against installed CLI/SDK and local auth; don't assume a provider emits complete child-agent, cost, token, or resume events.

### State model

Mission: draft → queued → running → awaiting_approval (when required) → queued/running → succeeded or failed/cancelled/interrupted. Interrupted requires explicit retry/resume decision; no automatic rerun of unknown side effects. Queued cancellation is immediate. Active cancellation is requested, then terminal only after supervisor confirms process tree exited. If cancellation cannot be confirmed, show blocked/interrupted. Attempt states: queued, starting, working, waiting, evaluating, cancel_requested, succeeded, failed, cancelled, interrupted. State transitions compare expected version and are atomic with event writes. A mission succeeds only when the selected workflow's required evidence and approval requirements pass, not because an agent exits zero.

Minimum records:

| Table | Purpose |
|---|---|
| missions | identity, title/objective, priority/type, base ref/SHA, workflow revision, budget, version, status |
| stages | mission ID, stage key, dependency state, required evidence, status |
| attempts | stage ID, parent attempt ID, provider/session ID, workspace, process identity, attempt number, heartbeat, state, usage |
| events | monotonic integer sequence, unique event ID, server time, mission/stage/attempt IDs, typed payload, severity |
| artifacts | immutable path/URI relative to owned data root, kind, content hash, size and redaction status |
| approvals | mission/stage, subject hash, decision, time, actor; immutable |
| evaluations | base/candidate SHA, command/gate identity, exit/result, duration, artifact hashes |
| workspaces | pinned base, candidate branch/commit, owner mission, state |
| observations | typed engineering lesson, mission/stage/attempt, component, observed outcome, source commit, evidence links, validation state |
| patterns | versioned category/group definition, linked independent observations, recurrence/success counts and matching rationale |
| proposals | suggested ICM, test, workflow, skill or architecture improvement, evidence links, owner, approval, follow-up mission and verification outcome |
| schedules | versioned purpose, discovery template, scope, timezone, recurrence, next due time, budgets, overlap/missed-run policy, enabled flag |
| schedule_occurrences | unique schedule/occurrence key, intended time, schedule revision, resulting mission ID, skipped/coalesced/dispatched state and reason |
| opportunities | category, evidence-backed hypothesis, affected scope, impact/confidence/effort estimate, related observations, fingerprint, triage state and follow-up mission ID |

Store only normalized activity and bounded redacted output. Cap event payload/chunks and per-mission log/artifact bytes; on truncation emit an explicit event. Never store credentials or raw prompts/tool output that may contain production records by default. No automatic deletion of retained user artifacts without an approved retention policy; refuse additional data at configured limits.

### API contract

All mutation requests authenticate, validate, return a stable resource ID and use a client-generated idempotency key; optimistic version conflicts return 409. Read requests support pagination.

| Method/path (proposed) | Purpose |
|---|---|
| POST /api/missions | create draft |
| GET /api/missions | list/filter/paginate |
| GET /api/missions/{id} | snapshot with version and event cursor |
| POST /api/missions/{id}/start | resolve base; enqueue |
| POST /api/missions/{id}/cancel | request cancellation |
| POST /api/missions/{id}/retry | new attempt; never overwrite existing evidence |
| GET /api/missions/{id}/events | paginated event history |
| GET /api/events/stream | SSE: initial cursor, ordered replay, live tail and heartbeat |
| GET /api/attempts/{id} | current observed session and metadata |
| GET /api/artifacts/{id} | authorized bounded read with content type |
| POST /api/approvals/{id}/decision | approve/reject exact subject hash |
| GET /api/health | controller health, configured adapter capability and queue state |
| POST /api/missions/{id}/observations | append a structured, redacted observation with evidence references |
| GET /api/intelligence/observations | search/filter observations and validation state |
| GET /api/intelligence/patterns | grouped findings and independent occurrence counts |
| GET /api/intelligence/proposals | improvement proposals and their review/verification status |
| POST /api/schedules | create disabled recurring discovery schedule |
| GET /api/schedules | schedule definitions, next/last occurrence and status |
| PATCH /api/schedules/{id} | versioned edit or enable/pause |
| POST /api/schedules/{id}/run | manually queue an occurrence through same limits |
| GET /api/schedules/{id}/runs | paginated occurrence and mission history |
| GET /api/opportunities | filter/search prioritized discovery results |
| POST /api/opportunities/{id}/decision | confirm, reject, defer or link a duplicate and optionally create one follow-up mission |
| POST /api/intelligence/proposals/{id}/decision | approve or reject exact proposal revision using existing approval semantics |

SSE reconnect uses Last-Event-ID and persisted event sequence; deduplicate by event ID and reconcile with a cursor-consistent snapshot. A disconnected UI doesn't cancel or restart a mission. A later stale response cannot replace a higher-version snapshot.

### Execution and governance

1. Controller resolves the clean commit and creates an owned, isolated Git worktree/branch per attempt. Reject unowned paths, symlinks leaving the workspace and unexpected repository remotes. A worktree isolates Git changes only; it is not a security sandbox.
2. A bounded executor starts a fake adapter in tests; for real agents, require restricted OS/container isolation appropriate to the provider, allowlisted tool/command capabilities, no production secrets or agent access to controller database, auth tokens, host socket or approval authority. Provider credentials enter only via the approved adapter mechanism. No arbitrary shell commands sourced from user titles or provider output. The initial real adapter may remain disabled until these controls can be demonstrated.
3. Send the original mission, relevant repository docs, explicit stage contract and budget to the agent. Adapter normalizes observable events, handles disconnects and process group cancellation, and commits candidate artifacts only through controlled operations.
4. Scheduler owns concurrency and timeouts. Persist controller identity and process creation identity; on restart reconcile surviving children without trusting a reused PID. If process status cannot be proved, mark interrupted, preserve artifacts, require explicit retry. Do not dispatch a replacement while a previous process may still write.
5. Agents cannot edit gate definitions, tests to weaken requirements, policies, production secrets, CI workflows or the controller's trusted evaluation snapshot. Real provider execution remains opt-in until sandbox and gate integrity tests pass. The controller runs trusted evaluation against candidate source with candidate-specific build isolation; record exact command, base/candidate SHA and exit result. A missing gate is blocked. Candidate modifications of protected files are rejected and require maintainer decision outside this workflow; do not bypass existing gates.
6. For new feature missions, follow docs/factory/planning.md: three independent readers, mending, separate user approval of the exact plan, small ordered PRs and a coverage map for each applicable step. Feature gate verification must run against final diff. The existing gate lane remains authoritative for Reflowfy changes. For factory dev files, determine existing gate classification and seek separate user approval if adding/changing a mandatory gate is necessary. Never change scripts/feature_gate.py, .claude/settings*.json or .github/workflows/ in phase 1.
7. For bug/review/investigate tasks, use the least complex workflow that proves the outcome; reproduce before fixing. Optimization requires reproducible baseline and correctness constraints, but multiple competing candidates are a later phase.
8. Human-only merge, release, destructive cleanup, production access and edits to gate policies. Initial patch review is local; PR publishing is a separately approved explicit action once current gate requirements are satisfied. No hidden background PR publishing.

### Engineering Intelligence: continuous improvement across all engineering work

The purpose is to learn from successful and unsuccessful work, including how the engineering process itself performs. Findings are not limited to bugs or incidents. Every mission and stage may report a typed observation, including:

| Category | Example evidence | Potential improvement |
|---|---|---|
| Defects and reliability | reproducible failure, root cause, regression test, crash recovery result | invariant, fault test, prevention rule |
| Review and quality | recurring review comments, failed gate, missing requirement, effective review checklist | earlier check, review skill, stronger proof |
| Architecture and design | accepted/rejected designs, coupling, duplication, migration trade-off | architecture decision record, shared abstraction or refactoring mission |
| Performance and cost | baseline/candidate metrics, uncertainty, workload, elapsed time, reported tokens/cost | reproducible benchmark, optimization hypothesis, cheaper workflow |
| Planning and product | misunderstood requirements, omitted dependency, user clarification, accepted plan | planning checklist, reference-doc update or ruling with maintainer consent |
| Testing | flaky test, discovered edge case, effective fixture, coverage gap | deterministic test, reusable fixture or testing procedure |
| Agent execution | wasted retries, redundant tool calls, successful decomposition, missing context, failed delegation | routing experiment, improved skill or context selection |
| Successful engineering patterns | verified solution, reusable procedure, successful simplification, robust implementation | reusable skill or reference example |
| Operational/security observations | validated incident evidence, configuration risk, access boundary issue | reliability/security control, investigation mission |

Observation fields: stable ID, category and outcome (positive/negative/neutral), title, component, description, suspected or verified root cause, suggested lesson, source mission/stage/attempt and base/candidate commit, evidence artifact IDs, reproduction steps if relevant, baseline/comparator and units if measured, provider/model/workflow version if known, timestamps, confidence/validation state (reported, corroborated, verified, rejected, superseded). Do not persist unrestricted agent transcripts, secrets, production records, or unverified claims as facts. Record unknowns explicitly.

Capture automatically where the evidence is deterministic (gate result, benchmark, exit code, elapsed time), and allow agents to submit structured explanations and hypotheses at any stage, including aborted or failed missions. A summary is required for each completed stage or an explicit "no observation" if none is supported. Human-authored observations are supported. Agent reports are untrusted until checked. Evidence refers to immutable artifacts and source commits.

Start with deterministic grouping by normalized category, component, root-cause signature and evidence identity; maintain human-confirmed merge/split decisions. Count independent occurrences across missions/commits, not multiple reviewers describing one defect. Distinguish a recurring unresolved problem from a previously fixed issue that truly reappears. Do not infer causality or improvement solely from correlation. Similar success patterns can suggest reuse, not unconditional rules. A configurable repeat threshold (proposed default: 2 independent occurrences) creates a review suggestion, not an automatic policy. A critical single observation or high-value successful technique may also be proposed. Preserve distinct cases and disagreement.

The learning cycle:
1. Capture observations with evidence throughout missions.
2. Verify, deduplicate and group related items; measure incidence and success by task class and comparable workload.
3. Generate a concrete improvement proposal with evidence, expected benefit, risk, and validation plan. Prefer executable checks over prose when feasible.
4. User reviews and approves the exact proposal revision; rejected ideas remain historical and are not injected into active instructions.
5. Create a normal, separately approved engineering mission to implement the approved change. Existing ICM approval/gate rules still apply; gate definitions, policies and user rulings require explicit maintainer authorization.
6. Re-evaluate on held-out or later comparable missions; record recurrence, outcome, cost and regressions; mark ineffective or stale lessons for review.

The existing ICM stays authoritative: approved durable knowledge belongs in the appropriate existing artifact (area rules, skills, rulings.md, known-mistakes.md, reference docs, tests or benchmarks), not an unreviewed competing instruction store. The intelligence database preserves the raw evidence and lineage, and retrieval supplies only relevant verified observations, scoped to the project and instruction revision. Pin the ICM commit and selected context for each mission; approved updates influence new missions, while an active mission changes context only after explicit revision/reapproval. Never let a learning agent silently alter gates, approvals or instructions. No model fine-tuning in this release.

Metrics: findings per mission, independently recurring issues per 10 comparable missions, first-pass gate success, successful outcomes per task/strategy, human intervention rate, reported cost per validated outcome, elapsed time, review findings, applied proposal verification and regression rate. Compare within comparable task type/budget; report denominators and missing usage. A falling finding count alone is not evidence of improving quality.

### Proactive discovery and scheduled agents

The factory has two entry points into the same mission engine: a maintainer submits a mission manually, or an enabled schedule submits an occurrence. Scheduled agents use the same ICM context, isolation, event tracking, budgets, storage and approvals as manual missions. A scheduled agent is a reusable mission template with a scoped objective, sources, skill set, evidence/output contract and cadence; it is not a permanently running chat session.

Suggested templates and example cadences (disabled until the maintainer configures and enables them):

| Discovery template | Example cadence | What it looks for |
|---|---|---|
| Security researcher | Daily | authorized local repo/dependency review: insecure defaults, secrets exposure risks, vulnerable dependencies, authorization gaps; evidence and mitigation, not production probing |
| Bug hunter | Daily | suspicious code paths, previously reported failures, edge cases, reproduction opportunities |
| Product/feature scout | Weekly | gaps in documented user journeys, maintainer feedback, GitHub issues and existing capabilities; clearly label inferred demand |
| Performance scout | Weekly | existing benchmark evidence, costly paths and measurable optimization hypotheses |
| Reliability scout | Weekly | recovery, state transitions, retries, observability and documented guarantees |
| Test quality scout | Weekly | missing regression tests, flaky tests and weak assertions |
| Architecture/debt scout | Weekly | duplication, coupling, obsolete code and simplification opportunities |
| Engineering process scout | Weekly | recurring review feedback, slow or expensive missions, wasted agent effort and reusable successful approaches |
| Custom discovery | User configured | maintainer-defined prompt, approved sources/skills, output contract and budget |

Each report contains scope and pinned base commit, findings with evidence references, uncertainty, proposed outcome, impact and effort when estimable, related open issues/missions, and a suggested verification method. Distinguish confirmed defects/vulnerabilities from hypotheses and feature ideas. Rank for the maintainer using validated severity, estimated value, confidence, urgency, effort and overlap where known; no invented usage or priority values. Reuse intelligence observations and similarity grouping so repeated scans of the same unchanged issue update existing evidence rather than opening duplicate work.

The Opportunity Inbox is the Hotspan-inspired targeting layer: discovery produces proposals, not arbitrary implementation. Default scheduled missions are read-only against the owned repository and authorized test resources; no production credentials, public-target scanning, external disclosure, branch pushes or unapproved feature changes. A confirmed opportunity can be converted by the maintainer into a feature-planning, bug-fix, review or optimization mission with its own ICM workflow and approval. Scheduled security findings can be private/redacted, and their notification should avoid exposing secrets. A scheduled run with no evidence-backed opportunity records a successful no-findings result, distinct from an incomplete or failed scan.

Schedule semantics:
- Versioned cron/calendar expression in an explicit IANA timezone, validated on saving; show next occurrence preview and daylight-saving behavior. Resolve occurrences to unique UTC instants; when a local clock moves backward, the duplicate wall-clock occurrence runs once per documented policy; nonexistent times are skipped.
- Persist due occurrence and mission creation atomically using a unique (schedule ID, intended UTC occurrence) key. Restart/reconnect must not create duplicate missions; preserve original template revision and resolved base SHA.
- Default no overlap per schedule, skip missed occurrences while controller is stopped rather than replaying a backlog, and record skipped/coalesced reasons. Optional one catch-up later with explicit configuration. Run-now has a unique request id and obeys same overlap and budget restrictions.
- Bound per-occurrence wall time and cost/tokens where provider accounting permits, aggregate daily budget, concurrency and queue size; manual missions receive scheduling priority without starving discovery. Do not start new work on exhausted budget; show blocked/unknown accounting explicitly.
- Pausing/deleting/disabling stops new occurrences; handling existing missions is an explicit separate action. Preserve history; no destructive cleanup without approval. Server clock is authoritative and tests use fake clocks across DST, downtime, clock changes and restarts.
- On a local desktop, schedules run only while the factory controller is alive. The UI must show scheduler health, last heartbeat and missed runs. Always-on operation may later use a dedicated dev host, subject to approval.

This is a separate scheduler from Reflowfy's data-pipeline schedules. It does not use the production manager, Kafka, Postgres database or default GitHub nightly E2E. Discovery may use approved disposable dev tests only. A first scheduled scan can be a deterministic fake adapter fixture; live scheduling stays disabled until the provider and sandbox capability tests pass.

## How it fits what is there

The factory is a maintainer-only tool, not a pipeline feature. It uses repository files and existing test/benchmark commands, and must not import or call production control surfaces as part of agent execution. Main pyproject currently packages only reflowfy*; keep the separate factory project outside that namespace. The graph report's primary abstractions are pipeline/source/runner, not agent orchestration; its older names make current source/docs authoritative.

| Feature | Answer | What happens |
|---|---|---|
| Sources and cutting into jobs | not affected | No changes to source contracts, split or planning. |
| Transformations | not affected | No changes to pipeline APIs; tests are evidence only. |
| Destinations and fan-out | not affected | No production destination permissions by default. |
| Retries | not affected | Mission attempt retries are separate from job retry policy. |
| Rate limits and parking | not affected | Factory budgets are independent from pipeline limits. |
| Duplicate protection | not affected | Mission idempotency uses separate store, not record claims. |
| Stopping and retrying a run | not affected | Factory cancellation never calls production run endpoints. |
| DLQ | not affected | No dependency on the pipeline DLQ. |
| Schedules | not affected | Factory discovery schedules use a separate local scheduler and database; production data-pipeline schedules and the ruling against nightly GitHub E2E remain unchanged. |
| Pipelines that start pipelines | not affected | Mission stage graph is not pipeline chaining. |
| Secrets | not affected | Existing secret mechanism is unchanged; factory has disjoint restricted credentials. |
| `reflowfy test` and the testing toolkit | not affected | Existing tests are invoked as trusted gates, with disposable test resources. |
| Local and distributed mode | not affected | Factory is local; may invoke isolated dev test stack, not a deployed stack. |
| HTTP API | not affected | Separate factory API, separate local port; no production API modifications. |
| Web console | not affected | Separate desktop UI, same shadcn conventions; no bundled production pages. |
| Logs, metrics and history | not affected | Cursor-based factory events are stored separately; no ClickHouse/Postgres schema change. |
| Deploy and upgrade | not affected | Separate optional local project and state migrations; no Helm/wheel changes. |
| The docs site | not affected | Internal maintainer guide only; no end-user pipeline docs change. |

## What is left out

A reusable framework for other repositories, distributed agents, cloud hosting/multi-user access, always-on remote execution, unattended implementation of discovered opportunities, fully automated targeting/ROI allocation, evolutionary search, automatic semantic clustering, knowledge graph/embedding infrastructure, DPO/LoRA, ClickHouse and LLM training. No automatic merge/release or production incident action. Phase 2 may add competing candidates and experiment lineage once phase 1 reliably executes missions.

## What changes for existing users

Nothing in Reflowfy's import surface, production CLI, images, APIs, Helm, database schemas, resources or console. Factory installation is opt-in, and builds must prove it is absent from the shipped package. Local factory data has its own versioned migrations and backup/restore instructions. Never migrate, truncate or share production Postgres for factory state. In-progress work is pinned to base SHA and workflow revision even when main advances.

## How we know it is done

Each numbered promise below needs a test in the same PR as its code. For applicable existing normal/protected changes use a per-step coverage map and red-before-green proof. For isolated factory code use explicit dedicated tests and current gates without weakening them.

- P1: Startup is local only and a clean Reflowfy install/wheel has no runtime changes. Packaging smoke test and config tests.
- P2: Create/list/start/cancel/retry state transitions are atomic and validate conflict/idempotency. SQLite transaction and concurrent mutation tests.
- P3: Events persist in order; duplicate delivery and reconnect neither lose nor duplicate rendered state. API/SSE tests including interruption/reconnect.
- P4: Distinct attempts receive distinct workspaces, pinned bases and immutable candidate identities. Temporary real-Git tests including path traversal and concurrent work.
- P5: Fake agent deterministically emits lifecycle events, metrics and exit errors; scheduler honors concurrent session limit and time budget. Async fake-clock/process tests.
- P6: Cancel/restart does not leave an untracked writer or re-run unknown effects; errors visible. Real subprocess-process-tree tests, forced parent crash/restart, stale PID identity check.
- P7: API and UI never expose secrets, unredacted sensitive output, arbitrary filesystem paths, or approval bypasses. Boundary, CSRF, redaction, file access and sandbox tests.
- P8: Desktop UI creates missions, displays live agents and stage/dependency states, handles reconnect, shows explicit unknown/stale values, and supports approval/cancellation. Browser E2E against fake adapter + real persistence.
- P9: Approvals bind to immutable subjects; fresh changes invalidate approval; mandatory gates cannot be bypassed. Unit/integration tests with controlled candidates.
- P10: At least one supported real agent completes a low-risk Reflowfy investigation using the isolated executor; missing provider/capability/permission produces an honest disabled/blocked state. Opt-in live acceptance, no proprietary secrets in fixtures.
- P11: A completed mission includes a reviewable patch, test/gate evidence and cost if available; failure preserves evidence and never appears completed. End-to-end deterministic mission plus real read-only smoke.
- P12: User can inspect current and previous agent sessions, including children only if observable, with latest action and heartbeat. UI tests from actual event fixtures.
- P13: Observations of every supported category can be persisted, searched, and linked to immutable evidence, including failed missions; missing evidence stays unverified and duplicates cannot inflate occurrence counts. Unit and API tests including positive lessons and redaction.
- P14: Intelligence displays independent patterns and comparable metrics, supports human merge/split/reject, and creates evidence-linked improvement proposals without mutating ICM. Deterministic grouping, metric denominator and browser tests.
- P15: Approving a proposal binds to its revision and creates at most one follow-up mission; no gate, policy or rule changes happen automatically. New missions can retrieve approved contextual lessons while active ones remain pinned. Approval/idempotency, versioning and policy-boundary tests.
- P16: Enabled schedules create at most one mission per intended occurrence under clock changes, restarts, and repeated scheduler ticks. Test due scheduling, pause, DST, missed runs, overlap, manual run, budgets, and queue limits with a fake clock and SQLite persistence.
- P17: Discovery templates and custom schedules produce evidence-linked opportunities or explicit no-findings/failed outputs without writing source or bypassing authorization. Repeated findings on unchanged evidence deduplicate; approval creates at most one normal follow-up mission. Fake adapter and policy-boundary tests.
- P18: User can create, inspect, pause and run a schedule, see next/last occurrence and scheduler health, and review opportunities and related mission history. Browser E2E covers disconnect, empty/failed scans, duplicates, approval and disabled schedule states.

## The steps

1. Separate local package + typed domain and SQLite migrations (P1, P2 core). No real agents exposed.
2. Mission CRUD/state engine and atomic events/API auth (P2, P7).
3. Ordered event replay and SSE API, artifact limits/redaction (P3, P7).
4. Workspace manager with pinned commits, isolation boundary and temporary Git tests (P4, P7).
5. Scheduler + fake adapter, budget, process lifecycle and restart/cancel reconciliation (P5, P6).
6. Desktop UI mission list and creation, detail/timeline and live event state (P8, P12).
7. UI agent detail/logs/artifacts and approval inbox with immutable subject hashes (P7, P8, P9, P12).
8. Existing Reflowfy workflow/gate integration, evaluation artifact handling and guardrails (P9, P11). Keep publish disabled until all required gates and approval.
9. Provider capability spike and one restricted real adapter, opt-in test and read-only investigation mission (P10, P11).
10. Engineering Intelligence observation store, evidence references and collection from each stage (P13). Begin capture as soon as the initial runtime is usable; use fixtures for both positive and negative findings.
11. Intelligence inbox and pattern groups, duplicate handling and comparable trend metrics (P14). Split API and frontend into smaller PRs if necessary.
12. Improvement proposals, immutable approval and follow-up missions, approved-context retrieval and post-change verification (P15). No direct policy or gate edits.
13. Durable local schedule definitions, occurrence dispatch, fake-clock tests, missed-run/overlap/budget policy (P16).
14. Read-only discovery templates, evidence-linked opportunity inbox backend, deduplication and approved follow-up missions (P17).
15. Schedule management and Opportunity Inbox UI with scheduler health, history and triage controls (P18). Split screens into small PRs as required.
16. Acceptance run with fake and opted-in real provider; document setup, limitations and recovery. Demonstrate a positive and negative lesson, reviewed improvement proposal, and scheduled discovery run with duplicate prevention and approved follow-up. Add explicit validated PR creation only after separate user approval; no merge or release (P1–P18).

Each step is intended as a small PR of about 400 changed non-test/non-doc lines or less, split further if necessary. Tests ship with each change, main remains releasable, and unfinished surfaces stay disabled. Actual line counts and lane classification must be checked when implementing; no gate changes without user approval.

## Questions for the user

1. Execution locality: (A) local desktop only (recommended: low infrastructure cost and simpler safety); (B) dedicated remote development host (remote access/auth/sandbox work); (C) integrate into production UI (not recommended: risks coupling runtime and development). Default proposed A.
2. First real agent: (A) Claude Code first (recommended: current repository primarily documents Claude hooks); (B) Codex first; (C) both at once (slower/duplicated adapter work). Validate auth and observable events before choosing API/CLI specifics.
3. Autonomy: (A) local patch + human review (recommended first milestone); (B) open PR after explicit approval and verified gates (next small step); (C) unattended PR generation (defer). Always retain human merge/release.
4. Test-resource execution: (A) isolated existing dev stack on separate workspace/ports and no production access (recommended); (B) dedicated remote test environment (more setup and network/auth). No production test target.

## What the readers found

- user: open: independent review pending; no implementation approved.
- expert: open: independent review pending; confirm adapter capabilities, path isolation and current lane coverage before enabling real agents.
- skeptic: open: independent review pending; validate that fake adapter plus single real agent meets the smallest usable story.

This document is a draft and does not represent reader verdicts or completed tests. It should be reviewed by the three distinct planning readers prescribed in docs/factory/planning.md, revised against their findings and checked with scripts/feature_plan.py before final maintainer approval. No runtime code has been changed.
