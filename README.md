RECEIPT: <paste your receipt here>

# NOC console: 480 cells, 48 hours

Python 3.13, standard library only. No packages to install.

## How to run
_(filled in when the pipeline is ready)_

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
| 1 | _todo_ |
| 4 | _todo_ |
