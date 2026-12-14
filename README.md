RECEIPT: <paste your receipt here>

# NOC console: 480 cells, 48 hours

Python 3.13, standard library only. No packages to install.

## How to run
The data files (`kpi_5min.csv`, `cells.csv`, `maintenance.csv`) sit next to the code.
```
python pipeline.py --workers 4           # full run: writes out/results.json and saves clean state to out/state.pkl
python pipeline.py --late kpi_late.csv   # change request: patch the saved state with the late rows (no re-read)
```
Options: `--workers N` (default 4), `--data <folder with the csvs>`, `--out <file>`.
```
python server.py                         # console on http://localhost:8000 (reads out/results.json)
python test_rules.py                     # hand-made checks for R1 to R7 and the change request
```

## Console (`web/index.html`, served by `server.py`)
No login and no build step: plain HTML, CSS and JavaScript, served by Python's built-in HTTP server.
- **Handover note**: plain-English bullets for the next shift (last night, the longest outage, sleeping cells), written from the data.
- **Tiles**: traffic, unplanned/planned incidents, sleeping cells, mean PRB, clean readings.
- **What broke**: an incidents table with filters (unplanned, last night, planned, all), planned tickets, and approved windows where nothing happened. Click a row to jump to that site's rows on the map, with the outage outlined.
- **Cells over time (the map)**: one row per cell, one column per 5 minutes.
  - All 480 cells are shown as labelled rows in a scrolling box.
  - The 54 cells that went down or fell asleep come first, in the order their trouble started, so they read as a timeline. The other 426 follow by name.
  - Filters, combinable, with live counts:
    - **Show**: all cells (480), went down (65, any down slot), asleep (6), partly up (380), decommissioned (6)
    - **Vendor**: ALPHA, BRAVO, CHARLIE
  - Only three colours carry meaning by default: working, down and asleep. A missing row is left empty.
  - "Partly up" (`avail_sec` from 1 to 299: 794 slots on 380 cells, at most 7 per cell) is not down by R4, so it is drawn as working. Only under the "Partly up" filter is it shown in amber.
  - Decommissioned cells (6, from `cells.csv` `status`/`decommissioned_at`) are grey after their decommission time.
  - Hover shows time (IST and UTC), status, traffic, users and PRB.
- **Sleeping cells**: one card per suspect. It shows the evidence (users, traffic and PRB, yesterday → today) and a chart of 8 Dec against the same time on 7 Dec, with the sleep shaded.
- Night (dark) and day (light) themes. The status colours were checked for colour-blind separation in both.
- Times are shown in IST, because the NOC and the maintenance tickets use it; the tooltip also gives UTC.

**API**: every response carries `"handover_ref": "NOC-2601"`, including errors.

| Endpoint | Returns |
|---|---|
| `/api/summary` | answers, pipeline stats, maintenance windows |
| `/api/incidents` | incidents with cells, times, planned/ticket |
| `/api/sleeping` | sleeping-cell suspects with evidence |
| `/api/cells` | per-cell 576-slot status, traffic, users, PRB (feeds the map) |

## Change request (late rows + 3-in-a-row)
**What changed**
1. `kpi_late.csv`: 92 rows held by an offline collector, all more than 2 hours late. They break R2, so the stream would drop them as "too late". R1 still applies.
2. An incident now needs **3** down intervals in a row, not 2.

**How it is done without re-reading the feed**
- A full run saves its clean readings to `out/state.pkl`: per cell and interval, the winning `ingest_seq`, the raw byte counter, PRB, users and status.
- `--late` loads that state and merges each late row by R1:
  - It fills a gap if the slot is empty.
  - It replaces the reading if its `ingest_seq` is higher.
  - Otherwise it is ignored.
- Only the 32 touched cells get their traffic recomputed. A filled gap or replaced counter changes the delta of the next reading, so the cell's whole series is recomputed, which is cheap.
- Incidents and sleeping cells are then rebuilt from the patched state.
- Applying the same file twice changes nothing.
- Patch time: about 5 ms, against about 0.4 s for the full stream.
- The 3-in-a-row rule is one constant, `detect.MIN_DOWN = 3`.

**Effect**

| | Before | Rule 3 only | Rule 3 + late rows |
|---|---|---|---|
| Clean readings | 272,791 | 272,791 | 272,857 (66 gaps filled, 26 replaced) |
| Total traffic GB | 70,516.78 | 70,516.78 | **70,519.14** |
| Incidents (unplanned / planned) | 30 (25 / 5) | 25 (20 / 5) | 26 (**21** / 5) |
| Sleeping cells | 6 | 6 | 6 (unchanged) |

- The 3-in-a-row rule removes the five 10-minute incidents: MH7368, MH6233, MH4070, MH3309 and MH3466.
- The late rows reveal one new **unplanned** incident: all 3 cells of **MH8147**, 8 Dec 09:20 to 09:50 IST. Before, it was hidden behind missing rows; MH8147 had the most gaps in the feed.
- An independent from-scratch recount (both files, deduplicated by R1, no streaming) gives the same numbers.

## Incidents (R5, R6)
- A cell incident is a run of 3 or more (2 before the change request) `avail_sec == 0` intervals in a row. A missing row breaks a run; it is not down.
- Runs on the same site that overlap in time are one incident. Runs that only touch end-to-start are not merged ("overlap" is read strictly).
- An incident is **planned** only if it lies fully inside a maintenance window for its site, after converting the window from IST to UTC. Anything sticking out of a window, even slightly, is unplanned.
- An approved window with no outage creates nothing ("approved does not mean the work happened").

**Result before the change request (2 in a row): 30 incidents, 25 unplanned and 5 planned.** After it: 26, 21 unplanned and 5 planned (see above).
- The 5 planned ones are MH2144, MH2949 and MH5131 (night of 7 to 8 Dec IST), and MH5246 and MH2298 (night of 8 to 9 Dec IST).
- 4 approved windows saw no outage: MH9966, MH6824, MH4486 and MH6352.
- Last night (night of 8 to 9 Dec IST, the end of the feed): one unplanned incident, MH6779-1, 01:05 to 01:55 IST, alongside the two planned windows.

## How the pipeline works
- The main process reads `kpi_5min.csv` one line at a time, like a live feed. It never loads the file into memory.
- Each cell is always sent to the same worker (cell number mod N), in batches of 2,000 rows. The queues are bounded, so a slow worker slows down the reader instead of filling memory.
- Each worker keeps only the last 2 hours of rows per cell. It finalises an interval once the newest interval seen is more than 2 hours (24 intervals) past it (R2).
  - Before that, duplicates are resolved: the highest `ingest_seq` wins (R1).
  - On finalising, in time order: traffic = this counter minus the previous one; a lower reading means a restart, so traffic = the reading; the first reading counts as 0 (R3). Down = `avail_sec == 0` (R4). PRB is scaled to 0 to 100 (CHARLIE sends 0 to 1).
- The main process merges the workers' per-cell series. The output (480 cells × 576 intervals) is far smaller than the input.
- Results with 1 and 4 workers are identical. The total traffic was also checked against a separate, non-streaming calculation: both give 70,516.778 GB.

## What I found wrong in the data dictionary
**The `prb_util` line has BRAVO and CHARLIE swapped.**
The dictionary says: "ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."
The data says the opposite for BRAVO and CHARLIE:

| Vendor | Cells | Min | Max | Mean | Scale in the data |
|---|---|---|---|---|---|
| ALPHA | 216 | 0 | 99.5 | 42.1 | percentage (as documented) |
| BRAVO | 165 | 0 | 99.5 | 42.0 | **percentage** (dictionary says ratio) |
| CHARLIE | 99 | 0 | 0.995 | 0.42 | **ratio** (dictionary says percentage) |

No cell mixes the two scales. The data wins: the pipeline multiplies CHARLIE PRB by 100 and leaves BRAVO as it is.
Following the dictionary would have divided BRAVO's real percentages by 100 and left CHARLIE near 0%, so every CHARLIE cell would look idle.

## Other things the data showed
| Check | Finding | What the pipeline does |
|---|---|---|
| Rows | 278,268 rows, 272,791 unique (cell, interval) | |
| Duplicates | 5,477 readings sent twice; 2,244 of the copies have different values | Highest `ingest_seq` wins (R1) |
| Late rows | Latest row is 115 min behind the newest one seen; none over 2 h | Hold a 2 h window before finalising (R2) |
| Time zones | KPI `ts` is UTC; `maintenance.csv` is IST (UTC+5:30) | Convert windows to UTC. Without this, every planned outage looks unplanned |
| Counter restarts | 81 times `dl_bytes_total` went down | Volume = the reading itself (R3) |
| Partial availability | Values like 221 or 178 seconds | Not down; only `avail_sec == 0` is down (R4) |
| Decommissioned | 6 cells; each stops sending exactly at `decommissioned_at` | Silence after that is not a gap |
| Missing rows | 2,002 missing readings on 463 active cells | Grey on the map, never "down" |
| Empty PRB | 1,359 rows | Left out of the average (R7) |

## Sleeping cells (own method, `detect.sleeping`)
A day-2 slot is **asleep** when:
- the cell says it is available (`avail_sec > 0`),
- it serves nobody (0 connected users, under 1 MB), and
- the **same cell at the same time on day 1** was busy (5 or more users, or 50 MB or more).

A cell is a suspect when it has **30 minutes or more** of such slots in a row.
- Comparing a cell with itself at the same time of day ignores cells that are quiet every night. About 35 cells sit at 0 users from midnight to about 5 a.m. IST on both days, and none of them is flagged.
- A missing row, or a day-1 slot with no data, neither breaks nor extends a run.
- PRB is not used to decide, because a sleeping cell still shows about 2% PRB (control traffic). It is shown as evidence only.

**Result: 6 suspects, all on day 2:**

| Cell | Asleep (IST, 8 Dec) | Users yesterday → today | MB yesterday same time → today |
|---|---|---|---|
| MH8697-3 | 13:35 to 18:30 | 86 → 0 | 44,891 → 0 |
| MH1039-1 | 09:30 to 13:50 | 75 → 0 | 35,114 → 0 |
| MH1643-3 | 15:40 to 18:15 | 91 → 0 | 24,570 → 0 |
| MH3397-3 | 12:40 to 15:30 | 48 → 0 | 14,807 → 0 |
| MH3343-2 | 12:45 to 17:05 | 33 → 0 | 12,678 → 0 |
| MH2052-2 | 10:10 to 13:40 | 24 → 0 | 6,867 → 0 |

How sure: no other cell has even one 30-minute stretch like this. Loosening the rule (traffic under 10% of yesterday, or users under 20% of yesterday) finds the same 6. Every suspect wakes up afterwards and carries normal traffic again.
Side check: the CHARLIE suspect shows 2% PRB while asleep, the same as the ALPHA suspects. That confirms the ×100 fix.

## What I cut
- **No database and no framework.** Results are one JSON file, re-read on each API call. That is fine for 480 cells; a real feed would need a store.
- **The day-2 sleeping baseline is one day (day 1, same slot).** With more history, I would use the median of the same slot over several days.
- **The map has no table twin.** Its values are reachable by hover, and the incidents and sleeping cells it shows are in tables and cards.
- **No live push.** The pipeline runs as a batch over the file; the console shows its last output (refresh after a re-run).
- **The reader is single-threaded**, so speed stops growing after 2 workers. The next step would be to split the file by byte range into several readers.
- **`out/state.pkl` is a pickle.** It is fine as a local checkpoint, but it should not be loaded from someone you don't trust.

## Speed (rows per second)
| Workers | Rows/s |
|---|---|
| 1 | ~640,000 (0.43 s) |
| 4 | ~1,200,000 (0.23 s) |

Measured from the first line read to the last worker result, on a Windows 11 laptop with Python 3.13. Worker start-up is not included.
Speed stops growing after 2 workers: measured 2 → ~1,200,000, 4 → ~1,140,000, 8 → ~1,110,000 rows/s.
At that point the single reader process (reading and splitting lines) is the bottleneck, not the workers.
