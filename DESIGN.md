---
name: Flink State Lens
description: A compact Chinese inspection console with readable records and explicit result states.
colors:
  ink: "#173c3c"
  body: "#263f42"
  muted: "#526a6d"
  surface: "#fff"
  canvas: "#edf3f2"
  rail: "#f4f8f7"
  line: "#cddcda"
  accent: "#176f69"
  accent-hover: "#0c5954"
  selected: "#e1f1ec"
  focus: "#2563c7"
  amber: "#805207"
  amber-bg: "#fff5df"
  red: "#a82e39"
  red-bg: "#fff0f1"
  green: "#21633d"
  green-bg: "#eaf5ed"
  header: "#153f40"
  field-border: "#a6bfbc"
  quiet-border: "#b8cdca"
  table-head: "#edf4f1"
  inset: "#f5f8f7"
  tab-surface: "#f1f7f5"
typography:
  title:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif'
    fontSize: "21px"
    fontWeight: 650
    lineHeight: 1.2
  headline:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif'
    fontSize: "18px"
    fontWeight: 650
    lineHeight: 1.4
  body:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif'
    fontSize: "14px"
    fontWeight: 400
    lineHeight: 1.5
  label:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif'
    fontSize: "13px"
    fontWeight: 600
    lineHeight: 1.5
  caption:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif'
    fontSize: "12px"
    fontWeight: 400
    lineHeight: 1.5
  code:
    fontFamily: 'ui-monospace, "SFMono-Regular", Consolas, "Liberation Mono", monospace'
    fontSize: "13px"
    fontWeight: 400
    lineHeight: 1.8
rounded:
  control: "6px"
  inset: "4px"
  dialog: "10px"
spacing:
  xs: "4px"
  sm: "8px"
  md: "12px"
  lg: "16px"
  xl: "20px"
  xxl: "24px"
components:
  button-primary:
    backgroundColor: "{colors.accent}"
    textColor: "{colors.surface}"
    rounded: "{rounded.control}"
    padding: "7px 13px"
  button-primary-hover:
    backgroundColor: "{colors.accent-hover}"
  button-quiet:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.control}"
    padding: "7px 13px"
  button-quiet-hover:
    backgroundColor: "{colors.selected}"
  field:
    backgroundColor: "{colors.surface}"
    textColor: "{colors.ink}"
    rounded: "{rounded.control}"
    padding: "8px 10px"
  panel:
    backgroundColor: "{colors.surface}"
    rounded: "{rounded.control}"
  tabs:
    textColor: "{colors.muted}"
    padding: "11px 12px"
  tab-active:
    backgroundColor: "{colors.tab-surface}"
    textColor: "{colors.accent}"
  scope-trail:
    rounded: "{rounded.inset}"
    padding: "8px 10px"
  table:
    typography: "{typography.caption}"
  table-header:
    backgroundColor: "{colors.table-head}"
    padding: "10px 11px"
  status-complete:
    backgroundColor: "{colors.green-bg}"
    textColor: "{colors.green}"
    rounded: "{rounded.inset}"
    padding: "9px 12px"
  status-partial:
    backgroundColor: "{colors.amber-bg}"
    textColor: "{colors.amber}"
    rounded: "{rounded.inset}"
    padding: "9px 12px"
  notice-error:
    backgroundColor: "{colors.red-bg}"
    textColor: "{colors.red}"
    rounded: "{rounded.control}"
    padding: "13px 16px"
  value-dialog:
    rounded: "{rounded.dialog}"
    padding: "22px"
---

# Design System: Flink State Lens

## Overview

**Creative North Star: "The Evidence Index"**

This is a working inspection console: deep teal establishes the application frame, white surfaces hold the evidence, and pale green neutrals separate scope, navigation, and records. Compact Chinese tool copy and ordinary browser controls keep the interface familiar during technical investigation.

The system gives state and context a visible place. Selection uses a pale teal fill with a stronger text or border cue; completeness, partial reads, and errors pair restrained semantic color with explicit wording. Tables, forms, and an expandable operator rail supply the visual vocabulary. The identity is built in HTML, CSS, and a small inline SVG mark, without photographic or raster material.

**Key Characteristics:**

- White reading surfaces framed by deep teal and cool green neutrals.
- Compact Chinese system typography, technical monospace, and tabular figures.
- Bordered controls and containers with modest rounded corners.
- Explicit selection, scope, and result-state text.

Source of truth: `src/main/resources/web/styles.css`, `src/main/resources/web/index.html`, and `src/main/resources/web/app.js`. The surface contract is `.impeccable/surfaces/src-main-resources-web-index-html.md`; durable product context is in `PRODUCT.md`.

## Colors

The palette is cool, quiet, and technical: a single teal action accent, pale green structural neutrals, and semantic result colors.

### Primary

- **Deep Teal** (`accent`): primary actions, selected tabs, scope emphasis, checkboxes, and progress.
- **Deep Teal Hover** (`accent-hover`): primary-action hover state.
- **Header Teal** (`header`): the dark application header; the body remains light.
- **Selected Mint** (`selected`): selected navigation and secondary-action hover surfaces.

### Secondary

- **Complete Green** (`green`, `green-bg`): complete read status and successful decode labels.
- **Partial Amber** (`amber`, `amber-bg`): incomplete reads and raw or undecoded result labels.
- **Error Red** (`red`, `red-bg`): failures, invalid fields, and destructive removal text.
- **Focus Blue** (`focus`): keyboard focus only; distinct from selection and result meaning.

### Neutral

- **Ink** (`ink`): headings, labels, and control text.
- **Body** (`body`): ordinary reading text.
- **Muted** (`muted`): helper text, metadata, secondary navigation, and counts.
- **White Surface** (`surface`): panels, fields, and quiet buttons.
- **Cool Canvas** (`canvas`): page background.
- **Pale Rail** (`rail`): operator navigation background.
- **Structural Line** (`line`): container borders and dividers.
- **Field Border** (`field-border`) and **Quiet Border** (`quiet-border`): control boundaries.
- **Table Wash** (`table-head`), **Inset Wash** (`inset`), and **Tab Wash** (`tab-surface`): reading structure and active navigation surfaces.

**The State Has Words Rule.** Keep status wording visible alongside its semantic color; color alone does not identify completeness, decoding, or failure.

## Typography

**Body and heading font:** the native system sans stack with PingFang SC and Microsoft YaHei Chinese fallbacks. There is no separate display face.

**Technical font:** native monospace with SFMono-Regular, Consolas, and Liberation Mono fallbacks, used for identifiers, raw bytes, and value inspection.

The hierarchy stays compact. The title is a product identifier, not a promotional headline. Chinese interface labels keep their ordinary case, while file formats and technical names retain their native spelling.

### Hierarchy

- **Title:** application name; reduces to the headline size at the narrowest breakpoint.
- **Headline:** section headings and empty-state titles; local dialog and mobile adjustments remain component-specific.
- **Body:** page defaults; the root size increases by one pixel on wide desktop screens.
- **Label:** form labels and compact control text; ordinary action buttons use a slightly lighter weight (550).
- **Caption:** table content, metadata, navigation counts, and supporting copy. Small identifiers and status words use a local micro size (11px), not the general body role.
- **Code:** expanded technical values; table cells inherit the table size when monospace is applied.

**The Comparable Numbers Rule.** Use tabular figures for tables, counts, sizes, pagination, and subtask metrics so values remain easy to compare.

## Layout

The wide layout is a two-column working area: an operator rail and a flexible inspector. The main container is centered with a maximum width (1920px), desktop side padding (24px), and top margin (20px). The ordinary rail is fixed-width (255px); the inspector uses a zero-minimum flexible track to contain overflowing technical tables.

Import fields use an access/source split with a wider source area. Source fields and advanced options use a three-column grid, while inspector filters use a four-column main row and a separate secondary row. Panel padding stays near the larger spacing steps; fields use compact internal padding. A common border-and-corner treatment groups related work without a card dashboard.

At the wide-desktop breakpoint (1700px), the rail widens (290px), the root body size becomes (15px), and the tree gains height. At (1100px), the rail narrows (225px), source fields use two columns, and secondary filters wrap into two columns. At (800px), the rail moves above the inspector, the import sections stack, the primary filters become two columns, and outer padding tightens (14px). At (480px), source and secondary filter fields stack, action rows wrap or become full-width, and text inputs use (16px) for mobile entry.

Tables preserve column structure inside their own scroll containers. Ordinary data rows use a fixed-layout table with a minimum width (1130px); schema and file tables use (1000px), while diagnostics use (560px). Headers remain sticky, and the table viewport is bounded in height (580px). Do not shrink technical columns until they become unreadable to fit the entire table on a narrow screen.

## Elevation & Depth

Surfaces are flat at rest. Borders, pale fills, active underlines, and whitespace establish hierarchy. The value dialog alone receives a broad soft shadow and a dark translucent backdrop; it is a temporary reading layer rather than a repeating card treatment.

### Shadow Vocabulary

- **Value dialog:** `0 18px 80px #153f4038`; used with backdrop `#132e36a6` to separate expanded technical values from the workspace.

**The Flat Workspace Rule.** Use borders and tonal fills for ordinary panels, controls, and tables; reserve the shipped elevation treatment for modal value inspection.

## Shapes

Controls and main containers share gently rounded corners. Smaller inset structures, navigation rows, table viewports, and status bands use the tighter inset radius. The modal has a slightly softer corner. Tabs round only their upper corners and use a bottom edge to indicate the active view. The segmented mode switch has compact inner corners (3px).

Borders are thin and complete (1px) around fields, panels, and table viewports. The active tab has a stronger bottom stroke (3px). A circular health dot is the only recurring status geometry; health remains readable as text.

## Components

### Buttons

Compact actions use the shared control radius, a minimum height (36px), and the same horizontal/vertical padding. Primary actions use Deep Teal on white text; quiet actions use ink on white with a visible border. Hover deepens the primary teal or fills the quiet action with Selected Mint. Active press states use darker teal or a stronger pale fill. Disabled buttons reduce opacity (.52) and use the disabled cursor.

All keyboard-focusable controls share a clear focus outline (3px) with offset (3px). The short background and border transitions last (140ms) with `ease-out`; the reduced-motion preference disables transitions.

### Cards / Containers

Import and workspace containers are white, thinly bordered, and share the control corner. They remain flat. The rail uses Pale Rail with a divider; scope trails and other insets use tighter corners. Internal padding varies by purpose, typically (16–22px), rather than adding floating nested cards.

### Inputs / Fields

Fields use a white fill, ink text, a visible Field Border, the shared control radius, and minimum height (38px). Hover shifts the border to teal. Invalid fields use Error Red and visible validation copy. Disabled fields use a muted neutral fill and text. Inspector filters are more compact, with minimum height (35px); the mobile input size overrides their desktop text size. Helper copy appears immediately below the field and wraps long technical paths.

### Navigation

Tabs use ordinary text, thin shared dividers, and a teal active underline with Tab Wash. The tab list scrolls horizontally on narrow screens. Keyboard navigation supports arrow keys, Home, and End, with one selected tab in the tab order.

The operator rail uses expandable disclosure rows. Selected operators receive Selected Mint; the chosen subtask adds a border, stronger text, and `aria-current`. Operator identifiers are monospace. The rail gains a short scrollable tree above the inspector on narrow screens.

### Scope Trail

A bordered, pale breadcrumb strip carries the current snapshot, operator, subtask, and read page. Slash separators maintain the sequence; the final state is bold teal. Labels wrap rather than obscuring long identifiers. This is a compact reading-context component.

### Segmented Mode Switch

Decoded and raw views share a thin outlined container. The pressed option uses Selected Mint and stronger text; the other option stays muted. The state is exposed with `aria-pressed`, and the two labels stay visible.

### Record Tables

Use a pale header, thin row dividers, tabular figures, and a faint hover wash. Long values are single-line previews with ellipsis and a text-button affordance; opening one shows the value in a modal. Technical cells use monospace where appropriate. Empty fields remain visible as an em dash, while decode status is written explicitly.

### Status Bands and Notices

Read status is a compact bordered band above the results: neutral before reading, green for complete, amber for partial. Errors use a separate red notice or validation band. Status text describes the current action or result; it is not a decorative badge. Import progress uses a real progress element and textual transfer detail.

### Value Dialog

Expanded values use a wider modal (up to 920px) with viewport margins, a bounded scrolling monospace inset, and Close/Copy actions. Long content wraps, while explicit line breaks remain intact. Native dialog focus behavior and Escape dismissal remain available.

## Do's and Don'ts

### Do:

- **Do** preserve visible labels, scope context, and written result states.
- **Do** reuse the teal accent, pale selected fill, and semantic status pairs according to their existing roles.
- **Do** keep dense technical records aligned with tabular figures and bounded table scrolling.
- **Do** retain clear keyboard outlines and the reduced-motion override.
- **Do** use the Chinese system text stack and monospace for technical content.

### Don't:

- **Don't** use semantic amber, red, or green as interchangeable decorative accents.
- **Don't** replace active underlines, borders, or written states with color-only cues.
- **Don't** add resting shadows to every workspace panel.
- **Don't** hide long values permanently behind clipped previews; retain access to their expanded content.
