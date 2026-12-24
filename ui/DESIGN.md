---
name: Reflowfy console
description: A business-grade operations console, light and dark, for Reflowfy pipelines, executions and jobs.
colors:
  main: "#1a7340"
  main-deep: "#166136"
  main-wash: "#e8f1ec"
  state-run: "#2450b8"
  state-run-wash: "#eaf0fb"
  ground: "#f5f6f8"
  surface: "#ffffff"
  surface-sunken: "#f7f8fa"
  ink: "#161b24"
  ink-secondary: "#3d4552"
  ink-muted: "#5b6472"
  hairline: "#e3e6eb"
  hairline-strong: "#c9ced6"
  state-ok: "#1d7a4c"
  state-ok-wash: "#e6f4ec"
  state-fail: "#c4302b"
  state-fail-wash: "#fdecea"
  state-warn: "#a35c00"
  state-warn-wash: "#fdf2e1"
  state-dedup: "#2b7480"
  state-dedup-wash: "#e3f1f3"
  state-idle: "#737c89"
  state-idle-wash: "#eef0f3"
  state-dispatch: "#8fa9e0"
typography:
  page-title:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "1.4375rem"
    fontWeight: 600
    lineHeight: 1.1
    letterSpacing: "-0.01em"
  stat-value:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "1.4375rem"
    fontWeight: 600
    lineHeight: 1.2
    fontFeature: "'tnum' 1"
  wordmark:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "1.1875rem"
    fontWeight: 700
    lineHeight: 1
    letterSpacing: "-0.01em"
  section-title:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 600
  panel-title:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 600
    letterSpacing: "0em"
  body:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.45
    fontFeature: "'tnum' 1"
  table:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    lineHeight: 1.45
  label:
    fontFamily: "IBM Plex Sans, system-ui, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 500
    letterSpacing: "0em"
  mono:
    fontFamily: "JetBrains Mono Variable, ui-monospace, SFMono-Regular, monospace"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.6
    letterSpacing: "-0.01em"
    fontFeature: "'calt' 0, 'liga' 0"
rounded:
  bar: "4px"
  radius: "6px"
  radius-lg: "10px"
  pill: "999px"
spacing:
  s-1: "4px"
  s-2: "8px"
  s-3: "12px"
  s-4: "16px"
  s-5: "24px"
  s-6: "32px"
  s-7: "48px"
components:
  button-primary:
    backgroundColor: "{colors.main}"
    textColor: "{colors.surface}"
    rounded: "{rounded.radius}"
    padding: "0 16px"
    height: "34px"
  button-primary-hover:
    backgroundColor: "{colors.main-deep}"
  button-secondary:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.radius}"
    padding: "0 16px"
    height: "34px"
  button-secondary-hover:
    backgroundColor: "{colors.surface-sunken}"
  button-danger:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.radius}"
    height: "34px"
  button-danger-hover:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.surface}"
  button-sm:
    height: "28px"
    padding: "0 12px"
    typography: "{typography.label}"
  input:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.radius}"
    padding: "0 12px"
    height: "36px"
  card:
    backgroundColor: "{colors.surface}"
    rounded: "{rounded.radius-lg}"
  panel-head:
    typography: "{typography.panel-title}"
    padding: "12px 16px"
    height: "48px"
  table-header:
    backgroundColor: "{colors.surface-sunken}"
    textColor: "{colors.ink-muted}"
    typography: "{typography.label}"
  nav-link-active:
    backgroundColor: "{colors.main-wash}"
    textColor: "{colors.main}"
    rounded: "{rounded.radius}"
    padding: "7px 12px"
  segmented-active:
    backgroundColor: "{colors.main}"
    textColor: "{colors.surface}"
    height: "28px"
  badge-running:
    backgroundColor: "{colors.state-run-wash}"
    textColor: "{colors.state-run}"
    rounded: "{rounded.radius}"
    height: "22px"
    padding: "0 8px"
  badge-completed:
    backgroundColor: "{colors.state-ok-wash}"
    textColor: "{colors.state-ok}"
    rounded: "{rounded.radius}"
    height: "22px"
  badge-failed:
    backgroundColor: "{colors.state-fail-wash}"
    textColor: "{colors.state-fail}"
    rounded: "{rounded.radius}"
    height: "22px"
  badge-paused:
    backgroundColor: "{colors.state-warn-wash}"
    textColor: "{colors.state-warn}"
    rounded: "{rounded.radius}"
    height: "22px"
  badge-deduplicated:
    backgroundColor: "{colors.state-dedup-wash}"
    textColor: "{colors.state-dedup}"
    rounded: "{rounded.radius}"
    height: "22px"
  badge-cancelled:
    backgroundColor: "{colors.state-idle-wash}"
    textColor: "{colors.ink-secondary}"
    rounded: "{rounded.radius}"
    height: "22px"
  tag:
    backgroundColor: "{colors.surface-sunken}"
    textColor: "{colors.ink-secondary}"
    rounded: "{rounded.radius}"
    height: "20px"
    padding: "0 6px"
  pill:
    backgroundColor: "{colors.surface-sunken}"
    textColor: "{colors.ink-secondary}"
    rounded: "{rounded.pill}"
    height: "22px"
    padding: "0 8px"
  progress-track:
    backgroundColor: "{colors.state-idle-wash}"
    rounded: "{rounded.pill}"
    height: "8px"
  timeline-bar:
    rounded: "{rounded.bar}"
    height: "16px"
  stat-row:
    backgroundColor: "{colors.surface}"
    rounded: "{rounded.radius-lg}"
    padding: "12px 16px"
  needs-level:
    backgroundColor: "{colors.surface-sunken}"
    textColor: "{colors.ink-secondary}"
    rounded: "{rounded.radius-lg}"
    padding: "12px 16px"
  code-block:
    backgroundColor: "{colors.surface-sunken}"
    textColor: "{colors.ink}"
    typography: "{typography.mono}"
    rounded: "{rounded.radius}"
    padding: "12px"
  signin-card:
    backgroundColor: "{colors.surface}"
    rounded: "{rounded.radius-lg}"
    padding: "32px"
    width: "400px"
---

# Design System: Reflowfy console

## Overview

**Creative North Star: "The Operations Ledger"**

The console reads like a well-kept ledger of work in motion: white cards on a cool grey ground, hairline rules, sentence-case headings and tabular figures, with colour spent only on state. It is a business tool for engineers, on-call and analysts, so every surface is calm by default and loud only where something needs a person. Structure (a run timeline per pipeline, a board of what runs now, status per service) carries the information; decoration carries none.

The world is flat, and light by default (dark below has the same roles). Cards sit on the ground with a one-pixel hairline and a barely-there shadow; the sidebar is the same white as the cards, separated by a rule, not by a dark slab. One main color marks what you can act on. It is green, and each reader can pick another in Settings. Every other hue is a state and means exactly one thing, whatever the main color is.

The direction replaced an earlier dark "departure board" world (blue-black boards, amber times, condensed display type, split-flap motion, square station plates). Nothing of that world is part of this system; several CSS custom properties still carry its names and are recorded below as aliases to rename.

**Key Characteristics:**
- Light shell: white sidebar, white cards (10px corners), grey ground, hairline borders.
- One typeface family (IBM Plex Sans) for all UI; JetBrains Mono only for machine strings.
- Colour is state: one hue per state, red only for failure, blue for running.
- Sentence case everywhere: table headers, section labels, nav groups.
- Tabular figures on by default; numbers line up in every table and stat.
- Panels that need a data level the deployment lacks collapse to one dashed notice.

## Colors

A cool neutral ground with one main color and a fixed set of state hues, each held to one meaning.

### Primary
- **Main** (#1a7340, green, by default): fills, such as primary buttons and the active segmented option. CSS: `--main`.
- **Main Ink** (white, or black on a light main color): what is written on Main. CSS: `--main-ink`.
- **Main Deep** (Main with 16% black, or 16% white under black ink): primary button hover. CSS: `--main-deep`.
- **Main Text** (Main, darkened, or lightened in dark, until it reads at 4.5:1 on the ground and on Main Wash): active nav text and icon, the logo, links, focus rings, the "now" line, trace bars, sparklines and "jobs finished" bars. CSS: `--main-text`.
- **Main Wash** (Main at 10% on white; in dark, Main Text at 14% on Surface): active nav background, info callout, focused board row, "due" pill. CSS: `--main-soft`.

**The picker.** Settings → Appearance takes any color (`src/components/ColorPicker.tsx`): a saturation and brightness area, a hue slider, a color code and eight quick colors. The choice is kept in the browser. `shades` in `src/lib/mainColor.ts` works out the rest, so every color stays readable (`tests/unit/mainColor.test.tsx`). Never write text or a thin line in `--main`: a reader may have picked yellow.

### Neutral
- **Ground** (#f5f6f8): page background and sign-in background. CSS: `--ground` (also `--board-raised`).
- **Surface** (#ffffff): cards, panels, sidebar, inputs, dialogs. CSS: `--surface` (also `--board`, `--bp-ink`).
- **Surface Sunken** (#f7f8fa): table headers, waterfall header, code blocks, tags, dialog footers, hover rows in the nav, the dashed level notice. CSS: `--surface-2` (also `--board-row`).
- **Ink** (#161b24): headings, primary cell text, destructive buttons. CSS: `--ink` (also `--board-ink`).
- **Ink Secondary** (#3d4552): body copy in dialogs and notices, nav links at rest. CSS: `--ink-2`.
- **Ink Muted** (#5b6472): meta lines, table headers, axis ticks, captions, the "synced" stamp. CSS: `--ink-3` (also `--bp-dim`, `--board-dim`).
- **Hairline** (#e3e6eb): every card border, row rule and divider. CSS: `--line` (also `--bp-line`; `--board-line` is a near-duplicate at #e6e8ec).
- **Hairline Strong** (#c9ced6): input and secondary-button borders, pending segments, skipped waterfall bars, the dashed notice border. CSS: `--line-strong`.

### State
- **Running** (#2450b8 on #eaf0fb): running bars, segments and badges, the capacity fill, the current checkpoint. CSS: `--run`, `--run-soft`.
- **Completed / OK** (#1d7a4c on #e6f4ec): completed bars, segments, badges, healthy service light. CSS: `--ok`, `--ok-soft`.
- **Failed** (#c4302b on #fdecea): failed bars, segments, badges, field errors, failure counts, the alert nav count, down service light. CSS: `--fail`, `--fail-soft`; `--hatch-fail` is its diagonal hatch used in badge dots, the error-type key and the throughput chart's failed bars.
- **Warning / Paused** (#a35c00 on #fdf2e1): paused bars and badges, degraded service light, the hot capacity fill, trace events. CSS: `--warn`, `--warn-soft`.
- **Deduplicated** (#2b7480 on #e3f1f3). CSS: `--dedup`, `--dedup-soft`.
- **Idle / Cancelled** (#737c89 on #eef0f3): cancelled bars and segments; the wash is the empty track of every progress bar and meter. CSS: `--idle`, `--idle-soft`.
- **Dispatched** (#8fa9e0): sent but not yet claimed, a lighter step of the running blue. CSS: `--dispatch`.

### Dark
The same roles on a blue-black ground: cards are a step lighter than the ground, headers and code a step lighter than the cards, and state hues are lighter with deep washes. Each color is written once in `src/index.css` as `light-dark(light, dark)`; the hexes in this file are the light ones.

| Role | Dark | State | Dark | Wash |
| --- | --- | --- | --- | --- |
| Ground | #0f1217 | Running | #86a6f2 | #1d2943 |
| Surface | #171b22 | Completed | #55be87 | #17301f |
| Surface Sunken | #1e232c | Failed | #f27a73 | #3d1d1d |
| Ink | #e6e9ee | Warning | #e0a04a | #35270f |
| Ink Secondary | #bcc3ce | Deduplicated | #5db3c1 | #143036 |
| Ink Muted | #98a1af | Idle | #8a93a1 | #282e38 |
| Hairline | #2a303a | Dispatched | #506bb0 | |
| Hairline Strong | #465060 | | | |

**Which one shows.** The device's setting, until the reader picks light or dark in Settings → Appearance or with the sun and moon button in the top bar (`src/lib/theme.ts`). The browser keeps the pick, and `public/theme.js` sets it before the first paint. A new color gets both values, and text on a solid state color is `--state-ink`, never white.

### Named Rules
**The One Meaning Rule.** Each state hue means one thing on every screen: blue runs, green completed, red failed, amber-brown paused or degraded, teal deduplicated, grey cancelled or idle, light blue dispatched. A hue never doubles as decoration. The main color is the exception the reader chooses, so a state is never shown by hue alone: it has its label beside it or in the legend.

**The Red Is Failure Rule.** Red appears only where something failed. Destructive actions (cancel, force fail) are ink, not red: outlined ink that fills ink on hover, set apart by a divider and by saying what they stop.

**The Legacy Alias Rule.** `--bp-*` and `--board*` are names from the replaced world that now hold light values. Read them by role (action, surface, ink, hairline), never by name; new code uses `--main`, `--main-text`, `--surface`, `--ink`, `--line` and the state tokens.

## Typography

**UI Font:** IBM Plex Sans (400, 500, 600, 700; fallback system-ui, sans-serif). A sober grotesque that reads as a business tool; `--font-cond` is now an alias of it.
**Mono Font:** JetBrains Mono Variable (fallback ui-monospace, SFMono-Regular, monospace), with ligatures and contextual alternates off so `>=` stays two characters.

Tabular figures are on for the whole document (`font-feature-settings: 'tnum' 1` on `:root`).

### Hierarchy
- **Page title** (600, 1.4375rem / 23px, line-height 1.1, -0.01em): one per page; also the sign-in heading.
- **Stat value** (600, 23px, tabular): the big figure in a stat-row cell.
- **Wordmark** (700, 19px, -0.01em): "Reflowfy" beside a 10px blue square.
- **Section title** (600, 16px): section bars between cards.
- **Panel title** (600, 14px, no tracking): the head of every card and board.
- **Body** (400, 14px, line-height 1.45): default text and nav links (500).
- **Table** (400, 13px): table cells, notices, waterfall rows; primary cell 600.
- **Label** (500, 12px, no tracking, sentence case): table headers, stat keys, meta lines, legends, tags, the synced stamp.
- **Mono** (12px in code blocks, 11.5px in logs and trace attributes, `max(0.92em, 12px)` inline, -0.01em): execution and job IDs, JSON, SQL slices, log lines, error messages, token input.

### Named Rules
**The Machine Strings Rule.** Mono is for strings a machine wrote or will read back: IDs, code, JSON, log lines, SQL, error messages. Pipeline names, labels, numbers and times are Plex Sans.

**The Sentence Case Rule.** Headers, nav groups and labels are sentence case with no letter-spacing. Uppercase tracked micro-labels belong to the replaced world.

## Layout

A fixed 232px sidebar (`--rail`) beside a fluid main column; a sticky 56px top bar holds breadcrumbs, the search trigger (280px, Ctrl K), the light and dark switch and the primary "Run pipeline" button. The page is a single grid column, max 1600px wide, padded 32px (48px at the bottom) with 32px between blocks.

Spacing uses a 4px-based scale: 4, 8, 12, 16, 24, 32, 48 (`--s-1` to `--s-7`). Card heads pad 12px 16px; card bodies 16px; table cells 9px 12px; board cells 10px 16px.

Overview order: page title with the time range on its right, the timeline (the lead), then Errors. Both cards are about the range in view, and nothing on the page repeats another page: service health is on System, coming runs are on the timeline and on Schedules, and nothing sits between the title and the timeline.

Breakpoints: at 1180px two-column grids collapse to one; at 860px the sidebar becomes an off-canvas drawer behind a menu button, page padding drops to 16px, boards and `.table.stack-sm` tables stack each row into a two-line grid (no sideways scroll), and the stat row goes 2 by 2. The Overview is made for a PC screen only.

## Elevation & Depth

Flat with tonal layering: grey ground, white cards, a sunken grey for headers and code. Shadows are structural hints, not lift.

**Shadow Vocabulary**
- **Card** (`0 1px 2px rgba(22, 27, 36, 0.05)`, `--shadow-card`): panels, boards, the service strip, stat row, sign-in card, pipeline chain steps.
- **Dialog** (`0 24px 48px -12px rgba(9, 18, 31, 0.35), 0 2px 6px rgba(9, 18, 31, 0.12)`): modal dialogs, the drawer and the command palette; backdrop `rgba(9, 18, 31, 0.5)`.
- **Toast** (`0 12px 24px -8px rgba(9, 18, 31, 0.4)`).
- **Focus halo on inputs** (`0 0 0 3px` Main Wash; Failed Wash when invalid).

### Named Rules
**The Hairline First Rule.** A card is defined by its 1px hairline; the card shadow only keeps it from looking printed. Nothing floats above the page except dialogs, drawers, the palette and toasts.

## Shapes

Gently rounded and consistent. Controls (buttons, inputs, selects, badges, tags, kbd, callouts, code blocks, nav links) use 6px (`--radius`). Containers (panels, boards, service strip, stat row, waterfall, dashed level notices, sign-in card) use 10px (`--radius-lg`). Tracks and counters are full pills (999px): progress bars, capacity meters, horizontal bars, nav counts, the mode pill, the "due" pill. Timeline bars are 4px; waterfall bars 3px; legend keys 2px.

Borders are 1px hairlines throughout. The two dashed forms carry meaning: a 1.5px dashed outline is a scheduled run not yet started, and a 1px dashed card is a panel the deployment has not turned on.

## Components

### App shell
Quiet and white. The sidebar is `--surface` with a right hairline: the logo of the docs site (`public/logo.svg`, 28px) beside "Reflowfy", nav groups labelled in 12px/500 sentence case, nav links 14px/500 Ink Secondary. Hover fills sunken grey; the current page fills Main Wash with Main text and icon and 600 weight. Counts are pills (sunken grey, hairline border); an alert count is solid red with white text. The foot, under a hairline, holds only what needs saying: runs failed in the last 6 h, the mock-data flag, the "Not updating" line. With none of them there is no foot. Last, at the bottom left, the environment box on sunken grey: Live or Demo, and the version. In a short window the nav links scroll and the box stays in view. Focus ring: 2px Main, 2px offset everywhere.

### Buttons
- **Primary**: Main fill, white 13px/600 text, 34px tall, 6px corners; hover deepens to Main Deep; active nudges down 1px.
- **Secondary**: white, Hairline Strong border, ink text; hover sunken grey with a muted border.
- **Danger**: outlined ink, 700 weight; hover fills ink with white text. A solid ink variant confirms in dialogs. Placed after a divider (`.danger-zone`, `.danger-sep`).
- **Ghost**: no border or fill; hover Idle Wash. Kibana links are small ghost buttons with an external-link icon.
- **Small** 28px, **icon** square. Disabled at 50% opacity, not-allowed cursor.

### Inputs and segmented control
Inputs and selects are 36px, white, Hairline Strong border, 6px corners; hover darkens the border, focus turns it the main color with a 3px Main Wash halo, invalid turns it red with a red-wash halo. Textareas switch to mono 13px. The segmented control is a 6px-rounded hairline group with 28px buttons; the pressed option fills Main with white text. A disabled option (a time range longer than the deployment keeps) stays visible at 55% opacity with a not-allowed cursor and a title that says why.

### Service strip
One white 10px card split into equal cells by hairlines, one per service: an 8px status light (green ok, amber-brown degraded, red down), the service name in 600 and a muted detail. On phones it wraps into a loose inline list without the detail.

### Time range
On the right of the Overview's title, three groups of 34px buttons: back, the range (clock icon, "Last 6 hours", chevron) and forward; zoom out, zoom in and undo; then Live with an 8px dot, Main while the page follows the clock and "Back to live" when it does not. The range opens a 440px card with quick ranges on the left and exact From and To fields on the right. A range past what the deployment keeps stays visible, disabled, with a title that says why. The range is in the page's address, so Back from a run returns to it.

### Timeline (signature)
The Overview's lead card, three columns on one shared axis: names (208px), the plot, and results (148px). The axis row (32px) holds the pipeline filter, round clock times, a Main "Now" label, and the "Failed" and "Success" headings.

- **Jobs lane** (96px): on the left the jobs finished (19px/600), the records out and the change against the period before; in the plot a histogram of jobs finished (completed green, failed hatched red on top, the peak named in the corner); on the right the success rate, the failures (attempts, where the history counted them) and what the rate was before.
- **One row per pipeline**: runs that overlap get 22px lanes of their own, four at most. Pipelines with failures come first, then those running, then by name. The row ends with its failed jobs in red and its success rate; red appears only where something failed.
- **Bars** are 18px buttons with 4px corners in the state colours (failed is hatched). A run that goes on although jobs failed ends in a 6px red tip. Wide bars of open runs say "done / total" or a percentage. Short runs of the same moment are one bar with their number, and a red foot when one of them failed; a click zooms in on them. A running bar goes on, pale, to where it should finish ("done 04:23").
- **Scheduled runs** are white with a 1.5px dashed outline, over a faint grey future.
- **Moving**: drag to zoom, Ctrl + scroll to zoom at the pointer, Shift + scroll to move, double-click to zoom out; with the plot focused + and - zoom, the arrows move and 0 returns to live. The buttons do all of it too. The gestures are named in the card's foot.
- **The legend is the state filter**: each state with its count, struck through when hidden.
- **Hover** shows the time under the pointer on the axis and a 290px card with the facts; a click opens the run panel.

### Run panel
A 420px panel at the right edge that is part of the page, not a dialog: the page shrinks beside it and stays in use. Progress, facts, the top error, then Open run, See errors and Zoom to this run. Escape closes it and gives the bar its focus back.

### Errors on the Overview
A full-width table of the range: error type, latest message (opens the run it came from), pipelines, when (24 red bars, 20px high at most, for the failures over the range, with the time of the last) and failed jobs. Pointing at a row fades the pipelines it did not hit to 28% on the timeline.

### Stacked progress bar
An 8px pill track (12px for the large variant) on Idle Wash, filled left to right by solid state segments: completed green, deduplicated teal, running blue, dispatched light blue, pending Hairline Strong, failed red, cancelled grey. Widths animate over 500ms. On the execution page a state legend under it doubles as a filter: 8px keys with 2px corners, 12px labels, 19px counts.

### Capacity meter
The in-flight window against `MAX_IN_FLIGHT_JOBS`: an 8px pill track on Idle Wash with a blue fill that turns amber-brown when hot, and a 12px muted label.

### State badge and tags
Badges are 22px, 6px corners, 12px/600 text with a 7px dot: running blue on blue wash (the dot pulses over 1.6s), completed green, failed red (hatched square dot), paused amber-brown, deduplicated teal, cancelled ink-secondary on idle wash, pending and dispatched outlined white. Tags are 20px, sunken grey with a hairline, 12px/500 Ink Secondary; parameter tags show key in Ink Secondary and value in 600 ink.

### Panels
White cards, 1px hairline, 10px corners, card shadow, overflow hidden. The head is 48px minimum, 12px 16px padding, a 14px/600 title, a 12px muted meta line and right-aligned tools; the body pads 16px.

### Stat row
Four equal cells in one 10px card divided by hairlines (2 by 2 on phones): a 12px muted key, a 23px/600 value and a 12px muted sub-line. Failure figures use `.fail-text` (red, 600).

### Tables
13px text, 9px 12px cells, hairline row rules. Headers are sticky, sentence case, 12px/500 Ink Muted on sunken grey with no tracking. Clickable rows highlight a pale tint of the main color on hover; the primary cell is 600 ink. Numeric columns right-align. `.table.stack-sm` turns each row into a grid of named cells (`s-a` to `s-e`) under 860px.

### Level notices and the synced stamp
`NeedsLevel` replaces a whole panel the deployment cannot fill: a sunken-grey block with a 1px dashed Hairline Strong border and 10px corners, a database icon, one line of what the panel would show, a muted "Needs analytics (ClickHouse history)" or "Needs telemetry (the collector)", and a link to Settings. `SyncedAgo` is a 12px muted "synced N s ago" with a history icon, shown only when history is on. `RangePicker` is the segmented control with ranges past Postgres retention disabled.

### Job trace waterfall
A 10px hairline card. Header row on sunken grey in 12px muted; each row is a two-column grid: span name (600, ellipsis) with mono attributes in 11.5px muted, and a track with a 12px bar in the main color (3px corners) placed by start and width, its duration in 11px muted at the right. Error spans turn bar and name red; skipped spans use Hairline Strong; span events are 12px amber-brown.

### Code blocks
Mono 12px on sunken grey, hairline border, 6px corners, 12px padding, line-height 1.6, preserved whitespace and horizontal scroll. `.code-log` is 11.5px with a 280px max height; `.code-src` drops the border for a top rule inside a card (420px max); `.code-wrap` wraps long lines.

### Sign-in card
Centred on the ground: a 400px white card, 10px corners, card shadow, 32px padding, 24px gaps, the logo and name, a 23px/600 heading with a 13px muted line, a mono token input with a show/hide icon button, and a primary button.

### Drawer, dialogs and command palette
Native `<dialog>` with a Hairline Strong border, 6px corners and the dialog shadow; it rises 8px over 200ms. Dialogs are 520px: head with a 19px title, body in Ink Secondary, footer on sunken grey with right-aligned actions. The drawer is a right-side sheet that slides in 32px over 240ms; the reader sets its width.

- **Width**: 720px at first, from 400px to the window less a 64px strip of page. The chosen width is kept for every drawer and the next visit; a smaller window holds it in without forgetting it.
- **Handle**: the left edge, an 18px hit area (36px for touch) with a 5 by 40px Hairline Strong grip; on hover, focus and drag the grip and the whole edge turn Main. Double-click goes back to 720px; from the keyboard, arrows move it 20px (100px with Shift), Home and End go to the narrowest and widest.
- **Expand**: a ghost icon button beside Close switches between the widest and the chosen width.
- **Under 860px** it fills the screen, with no handle and no expand button.
- **Content** follows the drawer's width, not the window's (container queries on `.drawer-body`): figures go 2 by 2 and form rows stack when it is narrow; key/value lists keep the key column to its text and let code blocks and the trace take the room.

The palette is a 640px dialog 12vh from the top with a 52px input, grouped results (8px 12px rows, 6px corners) and a hint footer.

### Callouts
Callouts are 6px hairline boxes with an icon: fail (red wash), warn (amber wash), info (Main Wash).

## Do's and Don'ts

### Do:
- **Do** use the main color (`--main`) for the one primary action per view, links and the current page; running work is always `--run`.
- **Do** colour bars, segments and badges by state with the fixed set, and keep red (#c4302b) for failure only.
- **Do** put cards on the ground as white, 10px-cornered panels with a 1px hairline (#e3e6eb) and `--shadow-card`.
- **Do** write table headers and labels in sentence case, 12px/500, Ink Muted on sunken grey (#f7f8fa).
- **Do** use JetBrains Mono, ligatures off, only for IDs, code, JSON, log lines, SQL and error messages.
- **Do** replace a panel the deployment cannot fill with one dashed `NeedsLevel` notice that says what it needs and links to Settings.
- **Do** show "synced N s ago" next to any figure read from history.
- **Do** label "Failed jobs" (latest attempt per job) and "Failures" (every attempt) as different counts wherever both appear.
- **Do** keep numbers tabular and right-aligned in numeric columns.

### Don't:
- **Don't** use red for destructive buttons; they are outlined ink (#161b24) set apart by a divider.
- **Don't** reintroduce the replaced departure-board devices: dark boards on a light page, amber times, condensed display type, uppercase tracked micro-labels, split-flap motion or station plates.
- **Don't** set pipeline names, labels or figures in mono.
- **Don't** reach for a legacy token name (`--bp-*`, `--board*`) in new code; use the role names.
- **Don't** show an unavailable panel as an error or an empty chart; it is one dashed notice.
- **Don't** add a second accent hue; a new meaning needs a new state, not a decoration.
