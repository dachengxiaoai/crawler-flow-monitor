# Design System: Synoptic Atmospheric Telemetry Command

## 1. Visual Theme & Atmosphere
A cockpit-dense, real-time telemetry command center modeled after high-altitude meteorological radar and synoptic atmospheric vector maps. The interface avoids generic neon aesthetics in favor of calibrated atmospheric slate depths, crisp hairline graticules, and fluid streamline particle dynamics. Every surface prioritizes immediate legibility of live script states, data lineage trajectories, model inference routing, and dataset completeness.
- **Density:** 9/10 (Cockpit Dense — crisp 1px hairlines, border-top dividers, tabular monospace readouts)
- **Variance:** 7/10 (Asymmetric 7:5 operational splits with dedicated flow-field focal zone)
- **Motion:** 8/10 (60fps canvas wind-stream particles, spring-physics micro-interactions, live telemetry pulses)

## 2. Color Palette & Roles
- **Atmospheric Slate** (`#0B0F14`) — Primary canvas background (never pure `#000000`)
- **Isobaric Panel** (`#111720`) — Primary surface container background
- **Radar Cell** (`#161E2A`) — Elevated interactive surface, table row hover, drawer background
- **Synoptic Ink** (`#E6EDF3`) — Primary text, high-contrast telemetry values
- **Barometric Slate** (`#7D8998`) — Secondary labels, metadata, axis markers, timestamps
- **Isobar Hairline** (`rgba(148, 163, 184, 0.14)`) — 1px structural borders and grid dividers
- **Synoptic Cyan** (`#22B8CF`) — Singular primary accent for active data streamlines, focus rings, active tab indicators (saturation calibrated below 80%)
- **Telemetry Emerald** (`#2BB673`) — Nominal stream status, verified dataset completion, healthy process heartbeat
- **Barometric Amber** (`#E5A93C`) — Backpressure, retry loops, stalled heartbeat warnings
- **Alert Crimson** (`#E05252`) — Failed tasks, pipeline ruptures, exception quarantine alerts

## 3. Typography Rules
- **Display & UI:** `Geist` (`'Geist', 'Segoe UI', system-ui, sans-serif`) — Track-tight (`-0.02em`), weight-driven hierarchy without oversized headers
- **Mono & Telemetry:** `JetBrains Mono` (`'JetBrains Mono', 'Cascadia Mono', Consolas, monospace`) — Mandatory for all numeric counts, percentages, RPS, PIDs, cursors, model throughput, and timestamps with `font-variant-numeric: tabular-nums`
- **Banned:** `Inter`, generic serif fonts (`Times New Roman`, `Georgia`), and emojis anywhere in the interface

## 4. Component Stylings
- **Buttons:** Sharp/slightly softened edges (`4px` radius), flat surface with `1px` hairline border, tactile `-1px` active translate, zero outer neon glows.
- **Panels & Cards:** Flat architectural compartments (`6px` radius) separated by `1px` Isobar Hairline borders and top status rules rather than heavy drop shadows.
- **Tables:** Semantic `<table>` with sticky uppercase monospace headers (`11px`, `0.06em` tracking), crisp row dividers, and row selection left-accent indicator.
- **Inputs & Filters:** Compact pill/segment toggles with `1px` hairline borders and crisp Synoptic Cyan active fill (`rgba(34, 184, 207, 0.14)`).
- **Loaders & Live Indicators:** Subtle pulsing status dots (`transform` / `opacity` only) and inline segmented progress bars; no generic spinners.

## 5. Layout Principles
- **Asymmetric Cockpit Grid:** Upper `7:5` split pairing the full meteorological streamline topology canvas (left) with Model Routing & Dataset Completeness panels (right); lower `7:5` split pairing the Registered Task Execution Matrix (left) with Failure Quarantine & Local OS Process Radar (right).
- **Viewport Discipline:** Minimum `100dvh` full-bleed layout on desktop (`>= 1280px`) with clean single-column collapse below `1024px`.
- **No Overlapping Text:** Every telemetry label, canvas node card, and HUD readout occupies an explicit spatial zone.

## 6. Motion & Interaction
- **Streamline Particle Physics:** Continuous 60fps vector particles flowing along cubic-Bezier lineage paths with exponential trail fade; particle velocity and density scale directly with live task throughput (`rec/s`), shifting hue to Amber/Crimson on retry/failure turbulence.
- **Micro-Interactions:** Hardware-accelerated `transform` and `opacity` transitions (`cubic-bezier(0.22, 1, 0.36, 1)`) for drawers, hover states, and task selection highlights.

## 7. Anti-Patterns (Banned)
- No pure `#000000` black backgrounds
- No AI purple/magenta neon gradients or outer glow shadows
- No `Inter` font or serif typography
- No emojis anywhere in headers, tables, or status tags
- No 3-column equal-card generic dashboard grids
- No `LABEL // YEAR` decorative separator clichés
- No fabricated static metrics — all UI telemetry binds directly to live backend snapshots and `psutil` host readouts
