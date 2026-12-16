---
version: 1
slug: "src-app-tsx"
primary_target: "src/App.tsx"
related_targets: []
---

# Surface: Reflowfy console (all app screens)

Scope: the whole operator console in ui/ (overview, executions, execution detail, job detail, pipelines, run form, schedules, DLQ + archive, settings, command palette). Mode: Operate. Audience: pipeline engineers, on-call, analysts (PRODUCT.md). Job: see what is running and what is due, find why something failed, act on it. Proof: synthetic mock data shaped like the manager API, labelled as mock. Constraints: real Reflowfy vocabulary for states and actions; standard web controls. Redesign request (user's words): "I want it more tech like the framework" — replaces the departure-board world; product truth, screens and behaviour stay.

## Direction contract

THESIS: A Reflowfy pipeline is an engineered assembly: source, steps, destination, sharded into jobs across Kafka and workers. The console is drawn as a set of engineering drawing sheets of that assembly, instead of the category's neon-on-black metrics dashboard.

OWN-WORLD: Drafting-film white ground with ink-black linework; blueprint-blue (#0f2a4a family) rail; one diazo blue line colour for the live system and links. State lives in ISO 128 line types (continuous = completed, dashed = pending, dash-dot = dispatched, thick blue = running, phantom = cancelled) with 45° section hatching for failure, never colour alone. Barlow (DIN-lineage engineering lettering) for UI, Barlow Condensed uppercase for title-block labels and table heads, JetBrains Mono for every machine string (IDs, events, metric names, code). Square corners, 1px rules, zero shadows in the page.

STORY: On-call opens Overview and reads the live system schematic (API → manager → reflow.jobs partitions → 6 workers → destinations) with the degraded Kafka lag called out by a leader, then the Now running sheet; opens a failing execution, reads failed jobs grouped by error type, retries them by error text, or pauses a schedule with a reason. Engineers read each pipeline's sheet: title block, the job chain as a dimensioned schematic, and its code. Analysts fill a pipeline's typed form and see the exact request.

FIRST VIEWPORT: Blueprint rail (nav, live clock). Topbar with crumbs, search, "Run pipeline" top right. Main: the system schematic sheet full width (nodes as drawn blocks, flows as lines whose type shows state, leader callouts naming live figures, a title block in its corner), then the "Now running" table sheet with job flows drawn in line types.

FORM: Engineering drawing sheet (grounded list position 6); seed:60d43f8829d60edb. Raises: state as line form, not hue alone (from the emission-line rail); guide words naming the span in view on long lists (from the lexicon); a single tight type scale with rank by weight and case (from the timetable slide rack); nothing disappears, it is voided and struck (from the ticket wallet); a fixed drawing number per pipeline (from the character catalog); panels lose their boxes, sections separated by rules and headings (from the metro tiles).

FINISH: "unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance"

Signature interaction: the schematic is live: flows animate along their line (dash offset) at the measured rate, and hovering a node's leader highlights its rows below (static under reduced motion).
