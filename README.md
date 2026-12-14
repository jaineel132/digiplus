RECEIPT: <paste your receipt here>

# NOC console: 480 cells, 48 hours

Python 3.13, standard library only. No packages to install.

## How to run
The data files (`kpi_5min.csv`, `cells.csv`, `maintenance.csv`) sit next to the code.
```
python pipeline.py --workers 4      # writes out/results.json and prints a summary
```
Options: `--workers N` (default 4), `--data <folder with the csvs>`, `--out <file>`.
```
python test_rules.py                # hand-made checks for R1 to R7
```

## Incidents (R5, R6)
- A cell incident is a run of 2 or more `avail_sec == 0` intervals in a row. A missing row breaks a run; it is not down.
- Runs on the same site that overlap in time are one incident. Runs that only touch end-to-start are not merged ("overlap" is read strictly).
- An incident is **planned** only if it lies fully inside a maintenance window for its site, after converting the window from IST to UTC. Anything sticking out of a window, even slightly, is unplanned.
- An approved window with no outage creates nothing ("approved does not mean the work happened").

**Result: 30 incidents, 25 unplanned and 5 planned.**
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

## What I cut
_(filled in at the end)_

## Speed (rows per second)
| Workers | Rows/s |
|---|---|
| 1 | ~640,000 (0.43 s) |
| 4 | ~1,200,000 (0.23 s) |

Measured from the first line read to the last worker result, on a Windows 11 laptop with Python 3.13. Worker start-up is not included.
Speed stops growing after 2 workers: measured 2 → ~1,200,000, 4 → ~1,140,000, 8 → ~1,110,000 rows/s.
At that point the single reader process (reading and splitting lines) is the bottleneck, not the workers.
