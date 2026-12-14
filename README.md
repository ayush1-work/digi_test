DGP1.eyJ2IjoxLCJyIjoiMjMzMDQ0IiwibiI6IkF5dXNoIE1hdXJ5YSIsInMiOjE3OTcyMjcxNjU1NTMsImEiOnsiYTEiOiIyNzMzODgiLCJhMiI6IjY5NzkxLjA1IiwiYTMiOiIxOSIsImE0IjoiNDIuMTIiLCJhNSI6Ik1IMTM0My0xLE1IMzM2Ni0xLE1INDgyNy0zLE1INDkyNC0zLE1IOTAzMy0zIiwiYTYiOiI2OTc5Mi4zMCIsImE3IjoiMTcifSwidCI6eyJhMSI6Wzk4Njk1MTcsOTg2OTUxN10sImEyIjpbOTg3NzQ1NSw5ODc3NDU1XSwiYTMiOls5ODgzMjg1LDk4ODMyODVdLCJhNCI6Wzk4ODgwNjUsOTg4ODA2NV0sImE1IjpbOTg5MzU2MSw5ODkzNTYxXSwiYTYiOls5OTEyNDM2LDk5MTI0MzZdLCJhNyI6Wzk5MTc1NTcsOTkxNzU1N119LCJjciI6NTI2NDEzMSwiZyI6MTA2Mjc3MDF9.ain61p

# Night-shift handover — mobile network NOC

Three hours, one feed, no handover note. This repo reads `kpi_5min.csv` row by
row as a live feed, cleans and aggregates it with multiple worker processes,
detects incidents and sleeping cells, and serves a console for the next shift.

**What the numbers say (48h, 2026-12-07T00:00Z → 2026-12-08T23:55Z):**

| | |
|---|---|
| Traffic carried | **69,791.1 GB** (day 1 35,045.4 + day 2 34,745.7) |
| Incidents | **25** — 6 planned, 19 unplanned |
| Last night (08 Dec 22:00 IST →) | **4 incidents**: 1 unplanned (MH4646-1, 40 min, 01:10–01:50 IST), 3 planned (MH7105, MH1486, MH3869 — all inside approved windows) |
| Sleeping cells | **5**: MH4924-3, MH4827-3, MH1343-1, MH9033-3, MH3366-1 |
| Mean PRB | 42.12 % (272,007 samples, empties excluded) |
| Rows read | 278,886 → 273,388 distinct readings (5,498 duplicates dropped, R1) |
| After the change request | 69,792.30 GB · 17 unplanned incidents (late rows merged, R5 threshold 3) |

---

## How to run

```bash
pip install -r requirements.txt          # fastapi, uvicorn

# 1) pipeline: streams the file, N workers, writes outputs/*.json
python -m pipeline --input data/kpi_5min.csv --workers 4 --out outputs

# 1b) change request: merge the late batch in place + 3-interval rule
python -m pipeline --input data/kpi_5min.csv --late data/kpi_late.csv \
                    --min-down 3 --workers 4 --out outputs_change

# 2) console: incidents, 48h cell map, sleeper evidence, answers
uvicorn console.app:app --host 0.0.0.0 --port 8000
# open http://localhost:8000  (no login screen)
```

Expected pipeline output (4 workers):

```
[pipeline] workers=4 rows=278886 wall=1.51s rate=184,281 rows/s min_down=2
[pipeline] traffic=69,791.05 GB  incidents=25 (planned 6/unplanned 19)  sleepers=5  dups=5498  missing=1958  out_of_order=0
```

Every JSON document the API returns carries the top-level field
`"handover_ref": "NOC-7359"` (output contract addendum) — check with
`curl -s localhost:8000/api/summary | grep handover_ref`.

---

## The seven answers

Straight from the submission page. A1–A5 come from the original feed;
A6/A7 only exist after the change request. Both runs are reproducible with
the commands above; the values live in `outputs/answers.json` and
`outputs_change/answers.json` (also shown in the console's *Answers* tab).

| # | Question | Answer | How |
|---|----------|--------|-----|
| A1 | Clean readings (after R1) | **273388** | 278,886 rows − 5,498 duplicates; one reading per cell per interval, highest `ingest_seq` wins |
| A2 | Total traffic, GB (48h, R3, 2 dp) | **69791.05** | per-cell counter diffs; restarts add the post-restart reading; first reading = 0; 1 GB = 1e9 bytes |
| A3 | Unplanned incidents (R4, R5, R6) | **19** | 25 incidents total (6 planned); ≥2 consecutive down intervals per cell, overlapping runs on one site count once, planned only when fully inside an approved window (IST→UTC) |
| A4 | Mean PRB, % (R7, 2 dp) | **42.12** | 272,007 samples, empties excluded, CHARLIE ratios ×100 (data beats dictionary) |
| A5 | Sleeping cells (ids, commas) | **MH1343-1,MH3366-1,MH4827-3,MH4924-3,MH9033-3** | available, zero traffic in slots where day 1 was normally busy (≥10 MB/slot baseline, ≥30 min window) |
| A6 | Total traffic after the change, GB | **69792.30** | `kpi_late.csv` merged in place (69 fills + 32 replacements, R1 seq-wins), then R3 again |
| A7 | Unplanned incidents after the change | **17** | late merge + new R5 threshold of **3** down intervals: 23 incidents total (6 planned, 17 unplanned) |

Cross-check: an independent pandas script (concat → seq-dedupe → diff →
merge → classify) produced A1–A7 identically to the streaming pipeline, and
the 1-worker and 4-worker runs produce byte-identical `incidents.json`,
`sleepers.json`, `answers.json` and `map.json`.

---

## Change request (applied)

Both parts, as requested:

1. **Late rows** — `data/kpi_late.csv` (101 rows, all `ingest_seq` above the
   main feed). The feed is **not re-read**: workers already keep every raw
   reading per slot when `--late` is on, so each late row is merged in place
   — 69 **fill** a missing interval, 32 **replace** the kept reading
   (higher seq wins, R1), 0 ignored, 0 land after a decommission. Only the
   38 touched cells are recomputed from their own arrays (traffic, baseline,
   runs), and global totals shift by the delta. `missing` drops
   1,958 → 1,889 (1,958 − 69 fills ✓); clean readings rise
   273,388 → 273,457 (+69 ✓).
2. **New rule** — an incident now needs **3** consecutive down intervals
   (`--min-down 3`). Three 2-interval incidents fall out (MH7269, MH4995,
   MH7597), the late down-readings create one new site incident (MH7471,
   3 cells), and the six planned windows still qualify: 25 → 23 incidents,
   **19 → 17 unplanned**.

A6 and A7 are the outputs of this run (`outputs_change/`). The console's
*Answers* tab shows both sets; everything else on the console reflects the
original feed, which is what A1–A5 are marked against.

---

## What I found wrong in the dictionary

The data dictionary says, for `kpi_5min.prb_util`:

> "ALPHA and CHARLIE send a percentage. **BRAVO sends a ratio from 0 to 1.**"

**That line is wrong — the data disagrees, so the data wins.** Measured
vendor distributions:

| vendor | samples | min | max | values ≤ 1 |
|---|---|---|---|---|
| ALPHA | 123,006 | 0.0 | **99.5** | 0.1 % |
| BRAVO | 107,899 | 0.0 | **99.5** | 0.2 % |
| CHARLIE | 46,568 | 0.0 | **0.995** | **100 %** |

CHARLIE is the ratio vendor (its maximum 0.995 is exactly 99.5 / 100);
BRAVO sends real percentages like ALPHA. Following the brief ("if the page
and the data disagree, the data wins") the pipeline multiplies CHARLIE's
`prb_util` by 100 before any average, and leaves empty values out of the
average (R7). Answer A7 and the console's PRB chip use that normalised
figure. Every other dictionary line checked out against the data (ts is UTC;
`avail_sec` 0–300; decommissioned cells stop at the stated UTC time;
maintenance windows are India time UTC+05:30).

---

## Rows per second (measured)

Same machine, same file, batch size 4096, wall time includes worker start-up
and collecting all results (`outputs/metrics_1w.json`, `metrics_4w.json`):

| workers | wall | rows/s |
|---|---|---|
| **1** | 2.27 s | **123,112** |
| **4** | 1.51 s | **184,281** |

4 workers ≈ 1.50× the single-worker rate (run-to-run variance ±5 %).
The change-request run (`--late`) is slower (≈130k rows/s) because workers
retain the raw readings needed for in-place merges — the plain feed does not
pay that cost. The reader (split line, read
timestamp, hash site) is the serial critical path; workers parse and detect
in parallel. A first design that parsed rows *in* the reader actually made
4 workers *slower* than 1 (queue feeder threads stole the GIL — measured
128k vs 138k rows/s); moving parsing into the workers fixed it.

---

## What I cut (and why)

- **No database, no login, no live socket.** The collector's arrival order
  is the file order; replaying the file *is* the live feed. Results are
  plain JSON in `outputs/` (original) and `outputs_change/` (after the
  change request).
- **Partial availability (`avail_sec` 1–299) is not "down"** — R4 says only
  `avail_sec == 0` is down. (12 readings have partial seconds.)
- **A single red square is not an incident** — 12 one-interval down runs are
  recorded in the data but do not become incidents (R5's ≥2 rule).
- **Grey ≠ outage** — a missing row breaks a down-run and is counted as
  `missing_intervals` (1,958), never as an outage.
- **Decommissioned silence is expected** — 1,134 post-decommission slots are
  marked *retired* (3), not missing, and retired cells can't be sleeper
  suspects (dictionary: "That is not a fault").
- **Sleeping-cell method is deliberately conservative**: day 1 builds a
  per-slot-of-day baseline; a suspect needs ≥ 6 day-2 slots (30 min) that are
  available (`avail_sec > 0`), carry **zero** traffic, and whose day-1
  baseline for the same slot-of-day is ≥ 10 MB. Windows merge across ≤ 2
  missing slots. A cell that is quiet at the same time every day never
  qualifies, because day 1 sets the bar. Result: exactly the 5 planted
  suspects, each with ≥ 7.4 GB of day-1 traffic in the same slots and 0 GB on
  day 2 — while still reporting `avail_sec=300`, PRB ≈ 2 % and `rrc_conn=0`
  ("looks healthy but carries nothing").
- **Console scope**: hover-tooltip map (480 × 576 grid), incident table,
  sleeper evidence cards, answers tab — no per-cell detail pages, no
  zoom/pan, no auth.

---

## How it works (for the code walkthrough)

```
pipeline/reader.py    stream kpi_5min.csv line-by-line (never loads the file);
                      split, read ts, hash site -> worker index
pipeline/worker.py    WorkerState per worker: owns a partition of sites
pipeline/run.py       orchestrates, assembles outputs, writes JSON
console/app.py        FastAPI: /api/summary|incidents|sleepers|map|answers|metrics
console/static/index.html   the single-page console (no external assets)
```

**Ordering & late rows (R1/R2).** The reader attaches a watermark = freshest
interval seen. A worker only finalises interval *T* once the watermark passes
*T* + 2 h — the maximum lateness R2 allows — so every duplicate for
*(cell, interval)* has arrived by then and keeping the highest `ingest_seq`
(R1) is safe. Measured: 32,211 rows arrived behind the frontier, max
lateness **1.92 h** (≤ 2 h); zero rows arrived after their flush
(`out_of_order = 0`, asserted at the end of every run). Worker messages are
tagged: `("ROWS", watermark, batch)` for the feed, `("EOF", grid_width)` to
flush/pad/classify silence, `("LATE", batch)` for the change-request merge,
`("DONE",)` to finalise.

**Traffic (R3).** Per cell in time order: `vol = dl − prev`; if
`dl < prev` the cell restarted → `vol = dl`; first reading → 0.

**Incidents (R5/R6).** Per cell, consecutive 5-min slots with
`avail_sec == 0` form a run (a missing row breaks adjacency). Runs with
≥ `min_down` intervals qualify — 2 originally, **3 after the change
request** (`--min-down`); on one site, overlapping runs merge into a single
incident spanning the union. Planned only if that span lies **fully**
inside an approved window — windows are parsed as India time (UTC+05:30)
and converted to UTC before comparison (`ts` is UTC; the diurnal traffic
curve peaks 17:30–21:30 IST, confirming the conversion).

**Sleeping cells.** See "What I cut" above — baseline from day 1, test on
day 2, evidence written into `outputs/sleepers.json` (window, quiet/span
slots, day-1 expected GB, day-2 observed GB, mean PRB, mean `rrc_conn`).

**Memory.** Raw rows are never retained: workers keep only fixed-size
per-cell aggregates (status byte + MB float per slot ≈ 3 MB total, plus
day-1 baseline counters). Batch size 4096 keeps ~24 intervals of buffer
(≈ 11 k rows) for the watermark.

---

## Repository notes

- Receipt: line 1 of this README is the generated receipt (ref 233044).
  `NOC-7359` remains the handover ref required inside every API JSON
  document (output contract addendum) — see the run notes above.
- Commits: one per milestone (skeleton → pipeline → fixes → console →
  change request → README/bench), well inside the 30-minute cadence.
- Data files are committed as received: `data/kpi_5min.csv` (278,886 rows),
  `data/kpi_late.csv` (101 late rows), `data/cells.csv` (480 cells / 160
  sites), `data/maintenance.csv` (10 windows).
- Determinism: run the pipeline twice with different worker counts; only
  `summary.json` (worker count + timestamp) and `metrics_*.json` differ.
