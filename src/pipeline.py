"""Stream kpi_5min.csv through N worker processes and write out/results.json.

Usage: python src/pipeline.py --workers 4                 full run, saves clean state to out/state.pkl
       python src/pipeline.py --late data/kpi_late.csv   change request: patch the saved state with late rows
"""
import argparse, csv, json, os, pickle, time
from datetime import datetime, timezone
from multiprocessing import Process, Queue

import detect

FEED_START = datetime(2026, 12, 7, tzinfo=timezone.utc)
N = 576                    # 48 h of 5-minute intervals
DAY2 = 288                 # first interval of day 2
LATE = 24                  # R2: a row is at most 2 h (24 intervals) late
BATCH = 2000               # rows per message to a worker
RATIO_VENDORS = {'CHARLIE'}  # send PRB as 0-1. Dictionary says BRAVO; the data says CHARLIE.
MISSING, UP, PARTIAL, DOWN, DECOM = 0, 1, 2, 3, 4  # status codes per interval
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # repository folder


def idx_of(ts):
    """'2026-12-07T00:05:00Z' -> 1"""
    t = datetime.fromisoformat(ts.replace('Z', '+00:00'))
    return int((t - FEED_START).total_seconds()) // 300


def parse(line, vendors):
    """CSV line -> (cell, ts, seq, bytes, prb 0-100 or None, avail, rrc)."""
    seq, ts, cell, by, prb, rrc, _, _, av = line.rstrip('\n').split(',')
    p = float(prb) * (100 if vendors[cell] in RATIO_VENDORS else 1) if prb else None
    return cell, ts, int(seq), int(by), p, int(av), float(rrc)


def new_series():
    return {'done': -1, 'restarts': 0, 'seq': [None] * N, 'bytes': [None] * N, 'vol': [None] * N,
            'prb': [None] * N, 'rrc': [None] * N, 'status': bytearray(N)}


def store(s, i, seq, by, prb, av, rrc):
    """Put one clean reading into a cell's series."""
    s['seq'][i], s['bytes'][i], s['prb'][i], s['rrc'][i] = seq, by, prb, rrc
    s['status'][i] = DOWN if av == 0 else PARTIAL if av < 300 else UP   # R4


def derive_volume(s):
    """R3, in time order over the cell's clean readings. Used by the stream and by the late-row patch."""
    prev, s['restarts'] = None, 0
    for i, by in enumerate(s['bytes']):
        if by is None:
            s['vol'][i] = None
            continue
        if prev is None:
            s['vol'][i] = 0                   # first reading counts as zero
        elif by < prev:
            s['vol'][i] = by                  # counter restarted
            s['restarts'] += 1
        else:
            s['vol'][i] = by - prev
        prev = by


def worker(q, out, vendors):
    """Owns a fixed set of cells. Dedups, waits for late rows, then finalises."""
    buf = {}     # cell -> {idx: (seq, bytes, prb, avail, rrc)}   only the last ~2 h
    cells = {}   # cell -> finalised series
    stats = {'duplicates': 0, 'too_late': 0, 'out_of_range': 0}

    def finalize(cell, upto):
        b, s = buf[cell], cells[cell]
        for i in [k for k in b if k < upto]:
            store(s, i, *b.pop(i))
            s['done'] = max(s['done'], i)

    while (msg := q.get()) is not None:
        wm, rows = msg
        for i, line in rows:
            cell, _, seq, by, prb, av, rrc = parse(line, vendors)
            if not 0 <= i < N:
                stats['out_of_range'] += 1
                continue
            if cell not in cells:
                buf[cell], cells[cell] = {}, new_series()
            if i <= cells[cell]['done']:      # older than R2 allows: already finalised
                stats['too_late'] += 1
                continue
            b = buf[cell]
            if i in b:
                stats['duplicates'] += 1
                if seq < b[i][0]:             # R1: highest ingest_seq wins
                    continue
            b[i] = (seq, by, prb, av, rrc)
        for cell in buf:
            finalize(cell, wm - LATE)
    for cell, s in cells.items():
        finalize(cell, N)
        derive_volume(s)
    out.put((stats, cells))


def apply_late(series, vendors, path):
    """Change request: merge rows that came more than 2 h late, without re-reading the main feed.
    R1 still applies: a late row only wins over a reading we have if its ingest_seq is higher."""
    st = {'late_rows': 0, 'late_filled_gaps': 0, 'late_replaced': 0, 'late_ignored': 0}
    touched = set()
    with open(path, newline='') as f:
        next(f)
        for line in f:
            cell, ts, seq, by, prb, av, rrc = parse(line, vendors)
            i = idx_of(ts)
            st['late_rows'] += 1
            s = series.setdefault(cell, new_series())
            old = s['seq'][i]
            if old is not None and seq <= old:
                st['late_ignored'] += 1
                continue
            st['late_filled_gaps' if old is None else 'late_replaced'] += 1
            store(s, i, seq, by, prb, av, rrc)
            touched.add(cell)
    for cell in touched:                      # only affected cells are recomputed
        derive_volume(series[cell])
    st['late_cells_touched'] = len(touched)
    return st


def run(data, workers):
    with open(os.path.join(data, 'cells.csv'), newline='') as f:
        meta = list(csv.DictReader(f))
    route = {c['cell_id']: n % workers for n, c in enumerate(meta)}   # a cell always goes to the same worker
    vendors = {c['cell_id']: c['vendor'] for c in meta}

    qs = [Queue(maxsize=8) for _ in range(workers)]   # bounded: back-pressure keeps memory flat
    out = Queue()
    procs = [Process(target=worker, args=(q, out, vendors)) for q in qs]
    for p in procs:
        p.start()

    t0 = time.perf_counter()
    batches = [[] for _ in range(workers)]
    wm, rows, unknown, idx_cache = -1, 0, 0, {}
    with open(os.path.join(data, 'kpi_5min.csv'), newline='') as f:
        next(f)                                      # header
        for line in f:                               # one row at a time, as a live feed
            # ponytail: plain split, the file has no quoted fields; switch to csv.reader if that changes
            _, ts, cell, _ = line.split(',', 3)
            i = idx_cache.get(ts)
            if i is None:
                i = idx_cache[ts] = idx_of(ts)
            wm = max(wm, i)                          # newest interval seen so far
            w = route.get(cell)
            if w is None:
                unknown += 1
                continue
            rows += 1
            batches[w].append((i, line.rstrip('\n')))
            if len(batches[w]) >= BATCH:
                qs[w].put((wm, batches[w]))
                batches[w] = []
    for w, q in enumerate(qs):
        q.put((wm, batches[w]))
        q.put(None)
    results = [out.get() for _ in procs]             # read before join, or big results deadlock
    for p in procs:
        p.join()
    secs = time.perf_counter() - t0

    stats = {'rows': rows, 'unknown_cell': unknown}
    series = {}
    for st, cells in results:
        for k, v in st.items():
            stats[k] = stats.get(k, 0) + v
        series.update(cells)
    stats.update(workers=workers, seconds=round(secs, 2), rows_per_sec=round(rows / secs))
    return meta, series, stats


def build(meta, series, stats, maintenance):
    """Turn per-cell series into the results document."""
    total = [0, 0]                 # bytes day 1, day 2
    prb_sum = prb_n = readings = missing = down = restarts = 0
    cells_out = []
    for c in meta:
        s = series.get(c['cell_id']) or new_series()
        status = bytearray(s['status'])
        decom = idx_of(c['decommissioned_at']) if c['decommissioned_at'] else None
        if decom is not None:
            for i in range(max(decom, 0), N):
                if status[i] == MISSING:
                    status[i] = DECOM     # silence after decommissioning is expected
        for i in range(N):
            if s['vol'][i] is not None:
                total[i >= DAY2] += s['vol'][i]
            if s['prb'][i] is not None:   # R7: empty PRB left out
                prb_sum += s['prb'][i]
                prb_n += 1
        readings += sum(1 for x in status if x in (UP, PARTIAL, DOWN))
        missing += status.count(MISSING)
        down += status.count(DOWN)
        restarts += s['restarts']
        p = [x for x in s['prb'] if x is not None]
        cells_out.append({
            'cell_id': c['cell_id'], 'site_id': c['site_id'], 'cluster': c['cluster'],
            'vendor': c['vendor'], 'band_mhz': int(c['band_mhz']), 'decommissioned_at': c['decommissioned_at'] or None,
            'status': ''.join(map(str, status)),
            'traffic_gb': round(sum(v for v in s['vol'] if v is not None) / 1e9, 3),
            'prb_avg': round(sum(p) / len(p), 2) if p else None,
            'vol_mb': [None if v is None else round(v / 1e6, 1) for v in s['vol']],
            'prb': [None if v is None else round(v, 1) for v in s['prb']],
            'rrc': [None if v is None else round(v, 1) for v in s['rrc']],
        })
    stats.update(readings=readings, missing=missing, down_intervals=down, restarts=restarts)
    summary = {
        'traffic_gb_total': round(sum(total) / 1e9, 3),
        'traffic_gb_day1': round(total[0] / 1e9, 3),
        'traffic_gb_day2': round(total[1] / 1e9, 3),
        'prb_avg_network': round(prb_sum / prb_n, 2),
    }
    windows = detect.load_windows(maintenance, FEED_START)
    incs = detect.incidents({c['cell_id']: c['status'] for c in cells_out},
                            {c['cell_id']: c['site_id'] for c in cells_out}, windows, FEED_START)
    summary.update(incidents_total=len(incs),
                   incidents_unplanned=sum(not i['planned'] for i in incs),
                   incidents_planned=sum(i['planned'] for i in incs))
    sleepers = detect.sleeping(cells_out, DAY2, FEED_START)
    summary.update(clean_readings=readings, sleeping_cells=[s['cell_id'] for s in sleepers],
                   incident_min_down_intervals=detect.MIN_DOWN, late_rows_applied='late_rows' in stats)
    return {'summary': summary, 'pipeline': stats, 'incidents': incs, 'sleeping': sleepers,
            'maintenance': windows, 'cells': cells_out,
            'feed_start': FEED_START.isoformat(), 'intervals': N, 'day2_start': DAY2}


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--data', default=os.path.join(ROOT, 'data'))
    ap.add_argument('--out', default=os.path.join(ROOT, 'out', 'results.json'))
    ap.add_argument('--state', default=os.path.join(ROOT, 'out', 'state.pkl'), help='clean readings saved by a full run')
    ap.add_argument('--late', help='change request: merge this file of >2 h late rows into the saved state')
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.state) or '.', exist_ok=True)
    if a.late:
        with open(a.state, 'rb') as f:        # no re-read of the main feed
            meta, series, stats = pickle.load(f)
        t0 = time.perf_counter()
        stats.update(apply_late(series, {c['cell_id']: c['vendor'] for c in meta}, a.late))
        stats['late_seconds'] = round(time.perf_counter() - t0, 3)
    else:
        meta, series, stats = run(a.data, a.workers)
    with open(a.state, 'wb') as f:
        pickle.dump((meta, series, stats), f)
    with open(os.path.join(a.data, 'maintenance.csv'), newline='') as f:
        maintenance = list(csv.DictReader(f))
    doc = build(meta, series, stats, maintenance)
    os.makedirs(os.path.dirname(a.out) or '.', exist_ok=True)
    with open(a.out, 'w') as f:
        json.dump(doc, f, separators=(',', ':'))
    print(json.dumps({'summary': doc['summary'], 'pipeline': doc['pipeline']}, indent=2))
