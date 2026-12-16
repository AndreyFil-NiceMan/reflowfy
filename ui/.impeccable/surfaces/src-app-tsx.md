---
version: 1
slug: "src-app-tsx"
primary_target: "src/App.tsx"
related_targets: []
---

# Surface: Reflowfy console (all app screens)

Scope: the whole operator console in ui/ (overview, executions, execution detail, job detail, pipelines, run form, schedules, DLQ + archive, settings, command palette). Mode: Operate. Audience: pipeline engineers, on-call, analysts (PRODUCT.md). Job: see what is running and what is due, find why something failed, act on it. Proof: synthetic mock data shaped like the manager API, labelled as mock. Constraints: real Reflowfy vocabulary for states and actions; standard web controls.

## Direction contract

THESIS: Reflowfy's work is a timetable: executions depart, schedules are the next departures, jobs are passengers through states. The console is set in a station departure board's column rhythm instead of the category's card-grid dashboard.

OWN-WORLD: Board blue-black (#0d1b2e) shell rail and board panels with white and signal-amber text; cool platform-white ground for work areas; one clock red used for failure and the live clock's second hand only. Archivo (variable width: condensed for board columns, normal for UI), JetBrains Mono only for IDs and code. Hairline rules, square corners at 2px, tabular figures everywhere.

STORY: On-call opens Overview, reads the "Now running" board and "Next departures" in seconds, sees one execution flagged with failures, opens it, reads the failed jobs grouped by error type, and retries those by error text, or pauses a schedule with a reason. Analysts pick a pipeline, fill its typed form and start a run.

FIRST VIEWPORT: Left board-blue rail (nav, live clock). Top: system line (manager, workers, Kafka, Postgres). Main: "Now running" departure board full width (time, pipeline, via, mode, jobs progress, in-flight window, state), then a split: throughput over 6h with the incident onset marked | "Next departures" schedule board. Primary action "Run pipeline" top right.

FORM: Departure board (grounded list position 1, user chose the pick card); seed:adffe238ecf18889. Raises: in-flight window as a hard capacity bar (from the cassette j-card); fixed identity plate per pipeline (from the character catalog); record volumes on one fixed magnitude ramp (from the star atlas); failure carries a hatch pattern, not only colour (from the exposure record); destructive actions isolated by space (from the graphite console).

FINISH: "unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance"

Signature interaction: board values change with a short split-flap flip (instant under reduced motion).
