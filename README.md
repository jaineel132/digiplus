RECEIPT: DGP1eyJ2IjoxLCJyIjoiMjQxMjYyIiwibiI6IkphaW5lZWwgSmF5ZXNoIFBhbmNoYWwiLCJzIjoxNzk3MjI3MTQzMjU2LCJhIjp7ImExIjoiMjcyNzkxIiwiYTIiOiI3MDUxNi43OCIsImEzIjoiMjUiLCJhNCI6IjQyLjA4IiwiYTUiOiJNSDg2OTctMyxNSDEwMzktMSxNSDE2NDMtMyxNSDMzOTctMyxNSDMzNDMtMixNSDIwNTItMiIsImE2IjoiNzA1MTkuMTQiLCJhNyI6IjIxIn0sInQiOnsiYTEiOlszNDQwNjU5LDM0NDA2NTldLCJhMiI6WzM1MTY0ODIsMzUxNjQ4Ml0sImEzIjpbMzg0OTc1OCwzODQ5NzU4XSwiYTQiOlszOTExMzgzLDM5MTEzODNdLCJhNSI6WzQ1Njc5OTIsNDU2Nzk5Ml0sImE2IjpbNTM2Njc1Miw1MzY2NzUyXSwiYTciOls1Mzc1MTcyLDUzNzUxNzJdfSwiY3IiOjQ3ODAwMDAsImciOjk1Nzc5Njl9.1umexhq

## How to run
Python 3 (tested on 3.13), standard library only. Nothing to install. Run from the repository folder; the CSV files sit next to the code.
```
python pipeline.py --workers 4           # stream kpi_5min.csv, write out/results.json
python pipeline.py --late kpi_late.csv   # change request: merge the late rows into the saved state
python server.py                         # console on http://localhost:8000
python test_rules.py                     # checks for R1 to R7 and the change request
```

## What I found wrong in the dictionary
The `prb_util` line has BRAVO and CHARLIE swapped.
- The dictionary says: "ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."
- In the data, **BRAVO sends a percentage** (0 to 99.5, mean 42.0) and **CHARLIE sends a ratio** (0 to 0.995, mean 0.42).
- ALPHA is a percentage, as documented.
- No cell mixes the two scales.

The pipeline follows the data: it multiplies CHARLIE's PRB by 100 and leaves BRAVO as it is.

## What I cut
- **No database and no framework.** The results are one JSON file, which the API reads on each request.
- **The sleeping-cell baseline is a single day** (same cell, same time on day 1). With more history, I would use the median of several days.
- **The map has no table view.** Its values are available by hover.
- **No live push.** The pipeline runs over the file as a batch; refresh the console after a re-run.
- **The reader is a single process**, so speed stops growing after 2 workers. The next step would be splitting the file by byte range across several readers.
- **The saved state (`out/state.pkl`) is a pickle.** It is fine as a local checkpoint, but should not be loaded from an untrusted source.

## Rows per second
| Workers | Rows per second | Time for 278,268 rows |
|---|---|---|
| 1 | ~430,000 | 0.64 s |
| 4 | ~1,000,000 | 0.28 s |

Measured as the median of 3 runs, from the first line read to the last worker result (process start-up not included), on a Windows 11 laptop with Python 3.13.
