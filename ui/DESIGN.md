---
name: Reflowfy console
description: The operator console for Reflowfy, set as a station departure board.
colors:
  board: "#0d1b2e"
  board-raised: "#13253d"
  board-row: "#102138"
  board-line: "#24395a"
  board-ink: "#f3f5f8"
  board-dim: "#a3b3c9"
  amber: "#f5b72e"
  amber-ink: "#3a2700"
  ground: "#eef1f4"
  surface: "#ffffff"
  surface-2: "#f6f8fa"
  ink: "#0f1a28"
  ink-2: "#445266"
  ink-3: "#5f6c7d"
  line: "#d6dce4"
  line-strong: "#b9c2ce"
  run: "#1f5fd6"
  run-soft: "#e4ecfb"
  ok: "#1d7448"
  ok-soft: "#e1f1e8"
  fail: "#c8281e"
  fail-deep: "#8f1710"
  fail-soft: "#fbe6e4"
  warn: "#b36b00"
  warn-ink: "#7f4c00"
  warn-soft: "#fdf0d8"
  dedup: "#2a7280"
  dedup-soft: "#e0f0f2"
  idle: "#6b7685"
  idle-soft: "#eceff3"
  dispatch: "#7d9fd8"
  run-on-board: "#9cc1ff"
  ok-on-board: "#7fd6a3"
  fail-on-board: "#ff8a80"
  run-bar-on-board: "#5b93f5"
  ok-bar-on-board: "#3aa86d"
typography:
  clock:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1.75rem"
    fontWeight: 700
    lineHeight: 1
    letterSpacing: "0.01em"
    fontVariation: "'wdth' 75"
    fontFeature: "'tnum' 1"
  headline:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1.75rem"
    fontWeight: 700
    lineHeight: 1.1
    letterSpacing: "-0.015em"
    fontVariation: "'wdth' 88"
  board-time:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1.1875rem"
    fontWeight: 700
    letterSpacing: "0.01em"
    fontVariation: "'wdth' 75"
    fontFeature: "'tnum' 1"
  figure:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1.1875rem"
    fontWeight: 700
    letterSpacing: "-0.01em"
    fontVariation: "'wdth' 85"
    fontFeature: "'tnum' 1"
  title:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 700
    letterSpacing: "-0.005em"
  board-dest:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 650
    fontVariation: "'wdth' 82"
  body:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.45
    fontVariation: "'wdth' 100"
    fontFeature: "'tnum' 1"
  table:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    fontFeature: "'tnum' 1"
  label:
    fontFamily: "Archivo Variable, Archivo, system-ui, sans-serif"
    fontSize: "0.6875rem"
    fontWeight: 600
    letterSpacing: "0.08em"
  mono:
    fontFamily: "JetBrains Mono Variable, ui-monospace, SFMono-Regular, monospace"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.6
    letterSpacing: "-0.01em"
rounded:
  radius: "2px"
  dot: "50%"
spacing:
  s-1: "4px"
  s-2: "8px"
  s-3: "12px"
  s-4: "16px"
  s-5: "24px"
  s-6: "32px"
  s-7: "48px"
  rail: "232px"
components:
  button:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    typography: "{typography.table}"
    rounded: "{rounded.radius}"
    padding: "0 16px"
    height: "34px"
  button-hover:
    backgroundColor: "{colors.surface-2}"
  button-primary:
    backgroundColor: "{colors.board}"
    textColor: "{colors.board-ink}"
    rounded: "{rounded.radius}"
    padding: "0 16px"
    height: "34px"
  button-primary-hover:
    backgroundColor: "{colors.board-raised}"
  button-danger:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.radius}"
    padding: "0 16px"
    height: "34px"
  button-danger-hover:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.surface}"
  button-danger-solid:
    backgroundColor: "{colors.ink}"
    textColor: "{colors.surface}"
    rounded: "{rounded.radius}"
    height: "34px"
  button-sm:
    padding: "0 12px"
    height: "28px"
  input:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    typography: "{typography.body}"
    rounded: "{rounded.radius}"
    padding: "0 12px"
    height: "36px"
  board:
    backgroundColor: "{colors.board}"
    textColor: "{colors.board-ink}"
    rounded: "{rounded.radius}"
  board-row-hover:
    backgroundColor: "{colors.board-row}"
  panel:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.radius}"
  plate-code:
    backgroundColor: "{colors.board}"
    textColor: "{colors.amber}"
    rounded: "{rounded.radius}"
    size: "44px"
  mini-plate:
    backgroundColor: "{colors.board}"
    textColor: "{colors.amber}"
    rounded: "{rounded.radius}"
    width: "34px"
    height: "22px"
  boarding:
    backgroundColor: "{colors.amber}"
    textColor: "{colors.amber-ink}"
    rounded: "{rounded.radius}"
    padding: "0 5px"
  badge-running:
    backgroundColor: "{colors.run-soft}"
    textColor: "{colors.run}"
    rounded: "{rounded.radius}"
    padding: "0 8px"
    height: "22px"
  badge-failed:
    backgroundColor: "{colors.fail-soft}"
    textColor: "{colors.fail}"
    rounded: "{rounded.radius}"
    padding: "0 8px"
    height: "22px"
  badge-paused:
    backgroundColor: "{colors.warn-soft}"
    textColor: "{colors.warn-ink}"
    rounded: "{rounded.radius}"
    padding: "0 8px"
    height: "22px"
  nav-link:
    textColor: "{colors.board-dim}"
    rounded: "{rounded.radius}"
    padding: "7px 12px"
  nav-link-active:
    backgroundColor: "{colors.board-raised}"
    textColor: "{colors.board-ink}"
  toast:
    backgroundColor: "{colors.board}"
    textColor: "{colors.board-ink}"
    rounded: "{rounded.radius}"
    padding: "12px 16px"
---

# Design System: Reflowfy console

## Overview

**Creative North Star: "The Departure Board"**

Reflowfy's work is a timetable. Executions depart, schedules are the next departures, and jobs are passengers moving through states. The console is set in a station departure board's column rhythm rather than a card grid: blue-black boards carry what is happening now, in white and signal-amber type on hairline rules, and a cool platform-white ground holds the work areas where an operator reads detail and acts.

The board is the signature object. It appears on Overview ("Now running", "Next departures") and anywhere a list answers "what is moving or due". Everything around it is quieter: white panels with 1px rules, tables with uppercase column labels, and condensed Archivo figures that line up because every number is tabular. Board values that change flip in like a split-flap character, and only the characters that changed.

Colour carries meaning, never decoration. One clock red means failure (and the clock's second hand), amber means a departure time, a pipeline's identity plate or a departure that is boarding, and each job state owns one hue. Failure is never colour alone: it is hatched.

**Key Characteristics:**
- Blue-black board rail and board panels; platform-white work ground.
- Archivo variable width: condensed (wdth 70 to 88) for board columns, times, plates and figures; normal width (100) for UI text.
- Tabular figures everywhere, set on `:root`.
- Square corners at 2px; round only for status dots and markers.
- Hairline 1px rules instead of shadows on everything that sits in the page.
- Failure is hatched red; destructive actions are ink and isolated by space.

## Colors

Two surfaces, one signal colour, and a fixed hue per job state.

### Primary
- **Board Blue-Black** (#0d1b2e): the rail, every board, primary buttons, plates, selected segments, the selected palette row, toasts, completed checkpoints and the "ok" bars of the throughput chart. Raised board (#13253d) for hover and the current nav item; board row (#102138) for board row hover; board line (#24395a) for board rules.
- **Board Ink** (#f3f5f8) and **Board Dim** (#a3b3c9): text on the board; dim for column labels, "via" lines, links and footers.

### Secondary
- **Signal Amber** (#f5b72e): departure times, the clock's seconds, plate codes, the active nav icon, the in-flight capacity fill on the board, the current checkpoint, the lineage node for "this execution", the boarding tag, selection highlight and links inside toasts. Amber ink (#3a2700) is the only text colour set on amber.

### Tertiary (job states, one meaning each)
- **Run Blue** (#1f5fd6, soft #e4ecfb): running, focus rings, links, info callouts.
- **Ok Green** (#1d7448, soft #e1f1e8): completed.
- **Clock Red** (#c8281e, deep #8f1710, soft #fbe6e4): failed jobs and executions, invalid fields, failure counts, the incident onset line, the failing-run nav count, the clock's second-hand bar.
- **Warn Ochre** (#b36b00, ink #7f4c00, soft #fdf0d8): paused, warnings.
- **Dedup Teal** (#2a7280, soft #e0f0f2): deduplicated.
- **Dispatch Blue** (#7d9fd8): dispatched segments.
- **Idle Grey** (#6b7685, soft #eceff3): cancelled; idle tracks and neutral counts.
- **On the board** the same states lighten so they read on blue-black: run #9cc1ff, ok #7fd6a3, fail #ff8a80 for remark text, toast icons and sparklines; run #5b93f5 and ok #3aa86d for flow bars.

### Neutral
- **Platform Ground** (#eef1f4): the page behind work areas and the translucent topbar.
- **Surface** (#ffffff) and **Surface 2** (#f6f8fa): panels, inputs; table headers, code, dialog footers, folder heads.
- **Ink** (#0f1a28), **Ink 2** (#445266), **Ink 3** (#5f6c7d): text, secondary text, labels and hints.
- **Line** (#d6dce4) and **Line Strong** (#b9c2ce): hairline rules; control borders.

### Named Rules
**The One Red Rule.** Clock red (#c8281e) means failure, plus the live clock's second hand, and nothing else. A destructive button is never red.

**The Hatch Rule.** A failed segment, bar, legend key, error-type swatch or failed badge dot is drawn with the 135deg hatch (#c8281e 0 to 3px, #8f1710 3 to 6px), never a flat red fill, so failure reads without colour vision.

**The Amber Means Departure Rule.** Amber marks departure times, identity plates and the boarding state (plus the board's own focus ring and current-position markers). It is not a warning colour; warnings use ochre #b36b00.

## Typography

**Display and UI Font:** Archivo Variable (Archivo, system-ui, sans-serif), with its width axis doing the work of a second family: condensed for the board, normal for UI.
**Mono Font:** JetBrains Mono Variable (ui-monospace, SFMono-Regular, monospace), only for IDs, cron expressions, slices, folder paths, params and code.

Tabular figures (`'tnum' 1`) are on at `:root`; `.num` adds `white-space: nowrap`. The size scale is fixed at 11, 12, 13, 14, 16, 19, 23 and 28px (`--t-*`).

### Hierarchy
- **Clock** (700, 28px, line-height 1, wdth 75, 0.01em): the rail's live clock; seconds in amber.
- **Headline** (700, 28px, line-height 1.1, wdth 88, -0.015em): page and execution titles.
- **Board time** (700, 19px, wdth 75, amber): the departure time column. Figures and state-legend values share the 19px, wdth 85 setting; the error count goes to 23px.
- **Title** (700, 16px): section heads, board titles (wdth 80), plate names; panel heads drop to 14px.
- **Board destination** (650, 16px, board tables at wdth 82): the pipeline column of a board.
- **Body** (400, 14px, line-height 1.45, wdth 100): running text; light tables at 13px; meta and hints at 12 to 13px.
- **Label** (600, 11px, uppercase, 0.07 to 0.08em): column heads, rail section labels, palette groups, pipeline row cell labels.
- **Mono** (12 to 13px, -0.01em; inline `.mono` is max(0.92em, 12px)): IDs, cron, slices, params, code blocks (line-height 1.6), the records textarea.

### Named Rules
**The Mono Is Machine Text Rule.** JetBrains Mono appears only where the text is something a machine would match: an ID, a cron expression, a slice, a folder path, a param, a log or code. Labels, numbers and names stay in Archivo.

**The Width Axis Rule.** Board columns, times, plates, clocks and figures condense (wdth 70 to 88); everything an operator reads as prose stays at wdth 100.

## Layout

A fixed 232px board rail on the left, a sticky 56px topbar (crumbs, search, "Run pipeline"), and a page column padded 32px with 32px between sections, capped at 1600px. Spacing follows a 4px base (4, 8, 12, 16, 24, 32, 48). Overview runs the "Now running" board full width, then a 1.55fr / 1fr split (`grid-2`); `grid-2-even` splits evenly. Panels pad 16px with 12px by 16px heads at a 48px minimum height. Board rows pad 7px by 16px, light table rows 9px by 12px.

Breakpoints: at 1180px and below the two-column grids, the run form and the summary collapse to one column, and the state legend wraps to four. At 860px and below the rail becomes an off-canvas drawer opened from a menu button, page padding drops to 16px, and every board collapses to two-line departure rows (time spanning both lines; pipeline and state on the first; the job flow on the second), with header, mode, in-flight and rate columns hidden and no side scroll. Light tables marked `stack-sm` stack the same way.

### Named Rules
**The Two-Line Departure Rule.** At 860px and below a board never scrolls sideways: each row becomes time, pipeline, state over the job flow.

## Elevation & Depth

Flat. Everything in the page sits on hairline 1px rules and tonal contrast (board against ground, surface against ground); panels, boards, tables, figures and callouts carry no shadow. Shadows are reserved for what floats above the page.

**Shadow Vocabulary**
- **Overlay** (`0 24px 48px -12px rgba(9, 18, 31, 0.35), 0 2px 6px rgba(9, 18, 31, 0.12)`): dialogs, the drawer, the command palette.
- **Toast** (`0 12px 24px -8px rgba(9, 18, 31, 0.4)`): toasts.
- **Backdrop** (`rgba(9, 18, 31, 0.5)`; the mobile rail uses a 0.45 veil): behind modals and the open rail.
- **Focus halo** (`0 0 0 3px` of run-soft, or fail-soft when invalid): inputs on focus.

### Named Rules
**The Rules, Not Shadows Rule.** If it lives in the page it is separated by a 1px rule; only dialogs, the drawer, the palette and toasts cast a shadow.

## Shapes

Square corners at 2px (`--radius`) on buttons, inputs, badges, tags, panels, boards, plates, tabs' counts, toasts and dialogs. Circles are kept for status dots and point markers only: badge dots, service lights, magnitude dots and lineage nodes. The failed badge dot is the exception inside the exception: square and hatched. Bars (job flow, capacity) are flat rectangles; the capacity track is a 1px outlined box with a solid fill, read as a hard limit.

### Named Rules
**The Two-Pixel Rule.** Every container and control is 2px; only dots and markers round fully.

## Components

### Buttons
Plain, firm, labelled with exactly what they do. 34px tall (28px small), 0 16px padding, 13px 600 text, 1px line-strong border, 2px corners; hover darkens the border to ink 3 and fills surface 2; active nudges down 1px; disabled is 50% opacity.
- **Primary** is board blue-black with board ink text; hover goes to board raised. One per view, top right ("Run pipeline").
- **Danger** is ink-outlined (700 weight) and fills ink on hover; **danger solid** is ink with white text, used to confirm in a dialog. Destructive actions sit apart: in the execution header a 32px gap and a 1px rule separate the danger zone; in rows, `danger-sep` adds 16px plus a rule.
- **Ghost** has no border and fills idle soft on hover; **icon** buttons are square (34 or 28px).

### Inputs and selects
36px (30px small), 1px line-strong border, 2px corners, 14px text. Hover darkens the border; focus turns it run blue with a 3px run-soft halo; invalid turns it clock red with a fail-soft halo and a 12px red message. The records textarea is mono 13px. Field labels are 13px 600 with a quiet "required" marker; hints are 12px ink 3. Segmented controls put the pressed option on board blue-black.

### The departure board (signature)
Blue-black panel, 1px near-black border, 2px corners. Head: condensed 16px title, dim subtitle, dim links. Columns: uppercase 11px dim labels; time in amber 19px condensed; pipeline as mini plate plus 16px destination and a dim "via" line; mode as a 1px outlined platform box; job flow; in-flight capacity; remark in the board state colours. Rows hover to board row. A departure within five minutes gets an amber BOARDING tag that blinks slowly (still under reduced motion). Changed values flip in per character over 280ms.

### Job flow and capacity
The job flow is an 8px (14px large) bar of state segments in fixed order: completed, deduplicated, running, dispatched, pending (empty track), failed (hatched), cancelled. The in-flight capacity is an outlined track with an amber fill on the board and a board-blue fill on light panels, labelled "n / max in flight".

### Identity plate
A pipeline's fixed station code: a 44px blue-black square with an amber, 800 weight, wdth 70 uppercase code, beside the name and a route line (folder in mono, source → destination, a "push" tag). At row size the mini plate is 34 by 22px.

### Badges and tags
22px, 0 8px, 12px 600, 2px corners, soft state background with state text and a 7px dot; running pulses its dot. Pending and dispatched are outlined on surface. Tags are 20px, surface 2 with a 1px line. Param tags render `key=value` in mono.

### Navigation
The rail: amber square mark and condensed 800 wordmark, an environment box, nav links (dim 14px 500, 2px corners) that raise on hover, and an active link on board raised with a 1px board-line inset and an amber icon. Counts sit right: board-line neutral, amber for paused schedules, red for failing. The rail foot holds the live clock with its red second-hand bar and the mock-data flag. Tabs are 40px with a 2px board-blue underline when selected; tab counts go fail soft when alerting.

### Panels, figures, callouts
Panels are white with a 1px line and 2px corners. Figures are a ruled strip of label over a 19px condensed value with an optional note (red when bad). Callouts take soft state backgrounds (fail, warn, info) with a darker border and an icon in the state colour.

### Overlays
Dialogs (520px) and the right-hand drawer (720px) rise or slide in over 200 to 240ms on the standard ease; the dialog footer sits on surface 2. The command palette's selected row turns board blue-black. Toasts are small boards, bottom right.

## Do's and Don'ts

### Do:
- **Do** put what is running or due on a board (#0d1b2e) with amber (#f5b72e) departure times in condensed Archivo (wdth 75).
- **Do** hatch every failure mark with the 135deg #c8281e / #8f1710 pattern.
- **Do** make destructive buttons ink (#0f1a28) and isolate them with space and a 1px rule.
- **Do** keep every corner at 2px; round only status dots and markers.
- **Do** keep tabular figures on for every number.
- **Do** collapse boards to two-line rows at 860px and below.
- **Do** honour reduced motion: flips, pulses and the boarding blink become instant or stop.

### Don't:
- **Don't** use clock red (#c8281e) for a destructive action, a warning or decoration.
- **Don't** use amber as a warning colour; warnings are ochre (#b36b00).
- **Don't** set names, labels or numbers in JetBrains Mono.
- **Don't** put shadows on anything that sits in the page.
- **Don't** lay status out as a card grid; it belongs in board columns.
- **Don't** let a board scroll sideways on a phone.
