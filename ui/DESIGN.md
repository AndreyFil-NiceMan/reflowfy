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
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "1.4375rem"
    fontWeight: 600
    lineHeight: 1.1
    letterSpacing: "-0.01em"
  stat-value:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "1.4375rem"
    fontWeight: 600
    lineHeight: 1.2
    fontFeature: "'tnum' 1"
  wordmark:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "1.1875rem"
    fontWeight: 700
    lineHeight: 1
    letterSpacing: "-0.01em"
  section-title:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "1rem"
    fontWeight: 600
  panel-title:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 600
    letterSpacing: "0em"
  body:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.45
    fontFeature: "'tnum' 1"
  table:
    fontFamily: "Geist Variable, system-ui, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 400
    lineHeight: 1.45
  label:
    fontFamily: "Geist Variable, system-ui, sans-serif"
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
  control: "10px"
  card: "14px"
  pill: "999px"
spacing:
  s-1: "4px"
  s-2: "8px"
  s-3: "12px"
  s-4: "16px"
  s-5: "24px"
  s-6: "32px"
  s-7: "48px"
---

# Design System: Reflowfy console

## Overview

**Parts.** Buttons, fields, lists, tables, cards, dialogs and the rest are [shadcn/ui](https://ui.shadcn.com), copied into `src/components/ui`. They work on Base UI and are styled with Tailwind 4. See [Components](#components).

**Made for a PC screen.** There are no phone layouts; do not add any.

**Creative North Star: "The Operations Ledger"**

The console reads like a well-kept ledger of work in motion: white cards on a cool grey ground, hairline rules, sentence-case headings and tabular figures, with colour spent only on state. It is a business tool for engineers, on-call and analysts, so every surface is calm by default and loud only where something needs a person. Structure (a run timeline per pipeline, a board of what runs now, status per service) carries the information; decoration carries none.

The world is flat, and light by default (dark below has the same roles). Cards sit on the ground with a one-pixel hairline and a barely-there shadow; the sidebar is the same white as the cards, separated by a rule, not by a dark slab. One main color marks what you can act on. It is green, and each reader can pick another in Settings. Every other hue is a state and means exactly one thing, whatever the main color is.

The direction replaced an earlier dark "departure board" world (blue-black boards, amber times, condensed display type, split-flap motion, square station plates). Nothing of that world is part of this system; several CSS custom properties still carry its names and are recorded below as aliases to rename.

**Key Characteristics:**
- Light shell: white sidebar, white cards (14px corners), grey ground, hairline borders.
- One set of parts: shadcn/ui, in the console's own colors.
- One typeface family (Geist) for all UI; JetBrains Mono only for machine strings.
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

**The picker.** Settings → Appearance takes any color (`src/components/ColorPicker.tsx`): a saturation and brightness area, a hue slider, a color code, eight quick colors and a "Reset to default" button. The choice is kept in the browser; a reset forgets it. `shades` in `src/lib/mainColor.ts` works out the rest, so every color stays readable (`tests/unit/mainColor.test.tsx`). Never write text or a thin line in `--main`: a reader may have picked yellow.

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

**The Token Rule.** Colors are written once, in `src/index.css`. The shadcn names (`--primary`, `--card`, `--muted-foreground`, `--border`…) point to the tokens above, so a part in `src/components/ui` needs no color of its own. In Tailwind classes use those names, or the states: `text-fail`, `bg-warn-soft`, `text-link`. Never a palette color such as `bg-red-500`: it would ignore dark mode and the picked main color.

**The Legacy Alias Rule.** `--bp-*` and `--board*` are names from the replaced world that now hold light values. Read them by role (action, surface, ink, hairline), never by name; new code uses `--main`, `--main-text`, `--surface`, `--ink`, `--line` and the state tokens.

## Typography

**UI Font:** Geist Variable (fallback system-ui, sans-serif), the font of shadcn/ui. Both fonts are in the bundle (`@fontsource-variable`), so the console needs no internet.
**Mono Font:** JetBrains Mono Variable (fallback ui-monospace, SFMono-Regular, monospace), with ligatures and contextual alternates off so `>=` stays two characters.

Tabular figures are on for the whole document (`font-feature-settings: 'tnum' 1` on `html`).

### Hierarchy
- **Page title** (600, 1.4375rem / 23px, line-height 1.1, -0.01em): one per page; also the sign-in heading.
- **Stat value** (600, 23px, tabular): the big figure in a stat-row cell.
- **Wordmark** (700, 19px, -0.01em): "Reflowfy" beside the logo.
- **Section title** (600, 16px): section bars between cards.
- **Card title** (600, 16px): the head of every card.
- **Body** (400, 14px, line-height 1.45): default text and nav links (500).
- **Table** (400, 14px): table cells; the main cell 600, a second line under it 12px muted (`.sub`).
- **Label** (500, 12px, no tracking, sentence case): table headers, stat keys, meta lines, legends, tags, the synced stamp.
- **Mono** (12px in code blocks, 11.5px in logs and trace attributes, `max(0.92em, 12px)` inline, -0.01em): execution and job IDs, JSON, SQL slices, log lines, error messages, token input.

### Named Rules
**The Machine Strings Rule.** Mono is for strings a machine wrote or will read back: IDs, code, JSON, log lines, SQL, error messages. Pipeline names, labels, numbers and times are Geist.

**The Sentence Case Rule.** Headers, nav groups and labels are sentence case with no letter-spacing. Uppercase tracked micro-labels belong to the replaced world.

## Layout

A fixed sidebar beside a fluid main column. A sticky 56px top bar holds breadcrumbs, the search trigger (Ctrl K) and the light and dark switch. A run is started from the Pipelines page. The page is a single grid column with 24px of padding and 24px between blocks.

Spacing uses a 4px-based scale: 4, 8, 12, 16, 24, 32, 48 (`--s-1` to `--s-7`, or Tailwind's `1`, `2`, `3`, `4`, `6`, `8`, `12`).

Overview order: page title with the time range on its right, Jobs finished, the timeline (the lead), then Errors. All three are about the range in view, and nothing on the page repeats another page: service health is on System, coming runs are on the timeline and on Schedules.

## Elevation & Depth

Flat: grey ground, white cards with a 1px ring, a sunken grey for code and footers. Only what opens over the page has a shadow: lists, menus, tips, messages, dialogs and side panels. Dialogs and side panels darken the page behind them (black at 40%). They never blur it.

## Shapes

Every corner comes from `--radius` (10px): buttons and fields 10px, small ones a little less, cards 14px. Tracks, badges and counters are full pills. Timeline bars are 4px, job step bars 3px, legend keys 2px.

A 1.5px dashed outline means a scheduled run that has not started.

## Components

### Where things are

| Place | What it holds |
| --- | --- |
| `src/components/ui/*` | The shadcn/ui parts. Ours to edit: a change here reaches every screen |
| `src/components/controls.tsx` | The parts put together for the pages: `Pick` and `SearchPick` (lists), `ActionMenu`, `Tip`, `Segmented`, `Hint`, `Stat` |
| `src/components/overlays.tsx` | `Dialog`, `Drawer` (the side panel), the command palette, `useToast` |
| `src/index.css` | Tailwind, fonts, color tokens, the shadcn names and the base styles |
| `src/console.css` and the `.css` files beside a component | What no shadcn part covers: small layout classes (`page-head`, `filters`, `kv`, `sub`), the timeline, job steps, progress bars, the color picker. They are in Tailwind's `components` layer, so a Tailwind class on the element wins |

### Rules for parts

- **Use the part.** Never a raw `<button>`, `<select>`, `<dialog>` or `<table>` with a look of its own. Use `controls.tsx` and `overlays.tsx` before `components/ui`.
- **A link that looks like a button** is a `Link` with `className={buttonVariants({ variant: 'outline' })}`.
- **To make a part another element**, pass `render`: `<Card render={<section />} aria-labelledby="…">`. Base UI has no `asChild`.
- **To add a part**, run `npx shadcn@latest add <name>` in `ui/`. Then read what it wrote: remove what is for phones, `backdrop-blur`, and any color that is not a token. Do not let it overwrite a part we have changed.
- **No `<style>` at run time.** The API serves the console with `style-src 'self'`, and the browser blocks any `<style>` a library adds. `CSPProvider disableStyleElements` in `src/main.tsx` tells Base UI not to. A library that needs one cannot be used, and the policy is not loosened. `tests/e2e/demo/csp.spec.ts` opens the parts under it.

### App shell
The sidebar is white with a right hairline: the logo beside "Reflowfy", then links in two groups. The current page has a Main Wash fill with Main text. So has a page on its way while its code is fetched, with its icon pulsing. Counts are pills; paused schedules use the warning wash. The foot holds only what needs saying: the mock-data flag, the "Not updating" line. Last, at the bottom left, the environment box: Live or Demo, and the version. In a short window the links scroll and the box stays in view.

### Buttons
- **Default** (Main fill): the one main action of a view.
- **Outline**: every other action. **Ghost**: quiet ones, such as Close.
- An action that stops something is an outline button that says what it stops, set apart by a line (`.danger-zone`, `.danger-sep`). It is not red.
- Actions of a run that are used less are in its **More** menu.

### Fields and choices
A `Field` holds the label, the control and a hint; an error takes the hint's place, in red. Lists of a few choices are a `Pick`, long ones a `SearchPick` with a box to type in. Two to five short choices are a `Segmented`; the chosen one is a white tile on the grey track. A choice that is not possible stays visible, disabled.

A list or an object is a text box over the whole width of the form, which wraps and grows up to 160px, then scrolls; a list says under it how many items it holds. A closed step says a long list or object by its length ("order_ids=150 items"), so the parameters after it stay in sight. The button of a form in a side panel (`.form-go`) sticks to the panel's foot while the form is longer than the panel, and messages stand above it. Why the run was refused is over the button, and is scrolled into sight (`Refusal`).

A day is a text field with a calendar button at its right end (`DateField`), never the browser's own date field, which shows the day in the order of the browser's language. The calendar has lists of months and years, weeks from Monday, and Today, Yesterday and Clear under it. Picking closes it.

A moment is a text field too (`DateTimeField`), on the reader's clock, and says under it what is sent, in UTC, and what the pipeline gets when it has a clock of its own. A press on it opens a picker like Kibana's while typing goes on: the calendar, a list of half hours beside it, and under both a field for the exact time, the reader's zone and Now. Picking leaves it open.

### Time range
On the Overview's title row: back, the range and forward; zoom out, zoom in and undo; then Live with a dot, and "Back to live" when the page does not follow the clock. The range opens a popover with quick ranges on the left and a calendar on the right (shadcn's, two months where history is kept), with the time of day of both ends under it. Days picked are whole days until a time is typed. A range past what the deployment keeps stays visible, disabled, with a title that says why. The range is in the page's address, so Back from a run returns to it.

### Timeline (signature)
The Overview's lead card, three columns on one shared axis: names (208px), the plot, and results (148px). The axis row (32px) holds the pipeline filter, round clock times, a Main "Now" label, and the "Failed" and "Success" headings.

- **Folders**: pipelines stand under the folder their file is in, on a 32px row with an arrow and their number. The row ends with the folder's failed jobs and success. Closed, it draws when its pipelines ran as a thin strip, failed on top; partly failed is green with a red foot. A filter shows what it finds in closed folders too. The row's button is `components/folders.tsx`, shared by pages; each page remembers in the browser which ones were opened or closed. They start open on Overview and closed on Pipelines.
- **One row per pipeline**: runs that overlap get 22px lanes of their own, four at most. Pipelines with failures come first, then those running, then by name. The row ends with its failed jobs in red and its success rate; red appears only where something failed. These are of all the pipeline did in the range: the filters change what is drawn, not the numbers.
- **Bars** are 18px buttons with 4px corners in the state colours (failed is hatched). A failed run that got through all its jobs, some of them well, is "Partly failed": green, with as much of its right end hatched red as jobs failed (6px at least, or 40% of a narrow bar) and "4 failed" on it where there is room. A run that completed with no jobs is "No jobs": the green outline of a completed bar, empty, and its row ends with "No jobs" when none of the runs in range had any. A run that goes on although jobs failed ends in a 6px red tip (40% of a narrow bar). Wide bars of open runs say "done / total" or a percentage. Short runs of the same moment are one bar with their number, and a red foot when one of them failed, wholly or in part (grey when all were cancelled); a click zooms in on them, or at the closest zoom, where they still are one bar, lists them on Executions. A running bar goes on, pale, to where it should finish ("done 04:23").
- **Scheduled runs** are white with a 1.5px dashed outline, over a faint grey future.
- **Moving**: drag to zoom, Ctrl + scroll to zoom at the pointer, Shift + scroll to move, double-click to zoom out; with the plot focused + and - zoom, the arrows move and 0 returns to live. The buttons do all of it too. The gestures are named in the card's foot.
- **The legend is the state filter**: each state with its count, struck through when hidden.
- **Hover** shows the time under the pointer on the axis and a 290px card with the facts; a click opens the run panel.

### Run panel
A 420px panel at the right edge that is part of the page, not a dialog: the page shrinks beside it and stays in use. Progress, facts, the top error, then Open run, See errors and Zoom to this run. Escape closes it and gives the bar its focus back.

### Jobs finished (Overview)
Its own card above the timeline, so the numbers come first, always about every pipeline: finished, succeeded, failed (each job once, by its latest ending) and records out, each against the period before, beside a histogram of the range (completed green, failed hatched red on top). While a newly picked range is counted, the figures (and the timeline's results) are those of the range before, faded to 40%, and the histogram draws what it has of the new one, with Idle Wash over the parts not counted yet. Before the first count the figures are grey placeholders; a count that cannot be read is a dash each, with the reason in red over them. The page never adds up the runs it has in hand (only the demo does). A range that reaches back a day or more is counted by the history, whose bars are at least an hour wide. While ClickHouse does not answer, a range of at most the last 24 hours is read from Postgres, and a line over the cards says so.

### Errors on the Overview
A full-width table of the range: error type, latest message (opens the run it came from), pipelines, when (24 red bars, 20px high at most, for the failures over the range, with the time of the last) and failed jobs. Pointing at a row fades the pipelines it did not hit to 28% on the timeline. The rows stay, faded, while another range is read. "All errors" opens the shortest range of the Errors page that holds this one.

### Stacked progress bar
A pill track on Idle Wash, filled left to right by solid state segments: completed green, deduplicated teal, running blue, dispatched light blue, pending Hairline Strong, failed red, cancelled grey (`.seg-*`, also the dots of badges and legends). In a run's panel the states under it are buttons that open its jobs in that state.

### Badges
A state is an outline `Badge` with a dot in the state's color and its name in ink (`StateBadge`). Facts such as "No jobs" are a secondary badge. "4 records failed" (`FailedRecordsTag`: a completed run that set records aside) stands beside the state in Failed red, never instead of it (on Executions as a red line under the state, so the table fits a small PC); **Retry failed records** is then the run's primary button, unless jobs failed too. A warning such as "Paused" on a pipeline has the warning wash.

### Cards, figures and tables
A `Card` has a title, a muted line under it and its tools at the right. A table in a card runs edge to edge, with muted 12px sentence-case heads and hairlines between rows. Numbers align right. A row that opens something is highlighted on hover, and its main cell is a link or a button, so it can be reached from the keyboard. A figure is a `Stat`: muted name, 24px value, muted note; a failure is red.

### Lists that open a panel
Pipelines and Executions are one full-width table. A click on a row opens the item in the side panel over the list, and the page's address says which one (`/pipelines/<name>`, `?run=<id>`), so a link opens the same panel and Back closes it. The row that is open stays highlighted where its folder is open, and closing leaves the filters, the folders and the scroll as they were.

- **Folders** (`folders.tsx`): a row with an arrow, a folder icon, the name and the number of pipelines; a click anywhere on it opens it. Closed, it is as high as a pipeline's row and sums up its pipelines in the same columns: what is failing or running (else the newest run), the success of all their runs, and which runs next. Open, it is a lower, sunken row with the name only, and its pipelines stand indented under it. They start closed, and the browser remembers the ones opened. A pipeline's row has its name alone: what it is for is in its panel. A filter looks into closed folders too.
- **Connector icons** (`ConnectorIcon`): beside the source and the destination, in "From and to" and "What a job does", and nowhere else: a pipeline's name has no icon. In "From and to" the icon stands alone, and its name ("PostgreSQL", "HTTP API") shows when it is pointed at (`connectorName`). A source or destination that is a product shows that product's icon in one color, the ink of the text beside it (`productIcons.ts`); IBM MQ shows a queue, and what is no product (an HTTP API, pushed records, another pipeline) shows a plain icon. A list of destinations shows one icon for several, never the first one's alone, and its name lists each. Never a logo in its brand's colors: color is for state. An SQL source shows its database's icon when the connection URL names it, and a plain database when a `secret()` holds the URL.
- **Filters in the columns** (`ColumnHeader`, on Executions and in a run's Jobs tab): a column's name, with a funnel, opens its filter, and the arrow beside it sorts; a column with nothing to filter by sorts from its whole title. The arrow is faint until the list is sorted by it. First press: newest, most or longest first; a second turns it around. A filter's menu ticks several choices, each with the number of rows it would show, and stays open. What is filtered stands above the table as chips, with the number of rows that pass. Filters and order are the server's, so they are of every page, and the address keeps them. While the next answer is on its way the last one stays, dimmed.
- **What needs a person first**: on Pipelines the state filter is a `Segmented` with counts, and a failure is written in the row, not only colored.
- **The panel** starts with what stands now: for a failure, the alert with a link to it; then four facts. More is in tabs, kept in `?tab=` (a run's in `?view=`, since it opens over other panels). What can be done to it is at the top, beside Close: one main button, and the rest under More.
- **One number, one read**: what the list and the panel over it both say comes from the list's read, never from a second one. A rate says what it is of ("Runs succeeded"). A list cut short says how many more there are, and a link carries a number only when the page it opens shows that number.
- **A panel over another** (a run over its pipeline, a job over its run, Archaeologist over the run form) opens 80px narrower, so the one under it stays in sight, darkened. Each has its own width: dragging the one on top never moves the one under it. Closing it leads back to that one.
- **A pipeline and a run have no page of their own**; the panel holds everything. A run (`ExecutionPanel`) opens over whatever page or panel links to it (`RunLink`, `runAddress`), so the reader never leaves where they were: from Errors at its errors, from a job link at that job. An old `/executions/<id>` link opens it over the list.

### Level notices and the synced stamp
`NeedsLevel` replaces a panel the deployment cannot fill with one line of what it would show, what it needs, and a link to Settings. `SyncedAgo` is a muted "synced N s ago" with a history icon, shown only when history is on. When the sync found that the history is split over several servers (`HistorySplit`), it says so in red instead, and the System page says what to do.

### Job steps
One list in the job panel: a row per step with its records in and out, a time bar and how long it took. The bar starts where the step began. The step that failed is red and open; a declined one is muted. Select a row for its details.

### Running a pipeline
Run opens a side panel in steps (`RunDrawer`), never a page or a dialog, from the list, the pipeline's panel, search and "run again" on an execution. The address `/pipelines/<name>/run` opens it over the list.

- **Steps** (`arch-steps`, as in Archaeologist): only the open one shows its fields. A step that is done shows one line of what it holds and Change. A pipeline without parameters opens at the last step.
- **Starting** is only in the last step. A field that is wrong opens the step it is in.
- **The reader stays where they were.** A message links to the run.

### Dialogs, side panel and command palette
- **Dialog**: only to confirm an action or ask for one or two values. Never one that a link or button of navigation opens.
- **Small form** (`Popover`): one or two values for an action, under its button, so the page stays in view. Pausing a schedule is one (`PauseSchedule.tsx`).
- **Side panel** (`Drawer`): a pipeline, a run, the details of a job or a schedule, or a longer form. What it shows is in the page's address, and its row stays on Main Wash. It opens at the right, over the page, 720px at first and from 400px to the window less 64px. Its left edge has a tab with dots: drag it, double-click it to go back to 720px, or use the arrow keys, Home and End. The button beside Close switches between the widest and the chosen width. The browser keeps the width. A form in it that holds something typed is asked about before the panel closes or its page is left, by a link, search, Back or a reload (`useUnsaved`); an untouched one closes at once.
- **A panel opened from a panel** (a `Drawer` inside a `Drawer`: a run over its pipeline, a job over its run, Archaeologist) is 80px narrower for each one under it and darkens the one behind it, whose edge stays in sight. They share one width: resizing either moves both, and at the least width the one behind is 80px wider. Closing it leaves the other open.
- **Run panel** (Overview): part of the page, not a dialog; see above.
- **Command palette** (Ctrl K or /): a search box over grouped results. Its pages are the sidebar's (`lib/pages.ts`).

### Alerts and messages
An `Alert` stays on the page: plain, warning wash or failure wash, with an icon and at most one action. A message about an action just done is a toast at the bottom right. It goes by itself after a few seconds, but one that holds a link stays until it is closed or the link is followed.

## Do's and Don'ts

### Do:
- **Do** use the main color (`--main`) for the one primary action per view, links and the current page; running work is always `--run`.
- **Do** colour bars, segments and badges by state with the fixed set, and keep red (#c4302b) for failure only.
- **Do** put cards on the ground with `Card`, never a box styled by hand.
- **Do** write table headers and labels in sentence case, 12px/500, Ink Muted.
- **Do** use JetBrains Mono, ligatures off, only for IDs, code, JSON, log lines, SQL and error messages.
- **Do** replace a panel the deployment cannot fill with one `NeedsLevel` notice that says what it needs and links to Settings.
- **Do** show "synced N s ago" next to any figure read from history.
- **Do** label "Failed jobs" (latest attempt per job) and "Failures" (every attempt, those `job_retry` ran again too) as different counts wherever both appear.
- **Do** keep numbers tabular and right-aligned in numeric columns.

### Don't:
- **Don't** use red for destructive buttons; they are outline buttons set apart by a divider.
- **Don't** reintroduce the replaced departure-board devices: dark boards on a light page, amber times, condensed display type, uppercase tracked micro-labels, split-flap motion or station plates.
- **Don't** set pipeline names, labels or figures in mono.
- **Don't** reach for a legacy token name (`--bp-*`, `--board*`) in new code; use the role names.
- **Don't** show an unavailable panel as an error or an empty chart; it is one notice.
- **Don't** add a second accent hue; a new meaning needs a new state, not a decoration.
