"""Incident detection (R5, R6). Pure functions over per-cell status strings, so they are easy to test."""
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
DOWN = '3'


def down_runs(status):
    """Runs of 2+ consecutive DOWN intervals -> [(first_idx, last_idx)]. A missing row breaks a run (R4)."""
    runs, start = [], None
    for i, s in enumerate(status + '0'):      # sentinel closes a run at the end
        if s == DOWN:
            if start is None:
                start = i
        elif start is not None:
            if i - start >= 2:                # R5: 2 or more in a row
                runs.append((start, i - 1))
            start = None
    return runs


def load_windows(rows, feed_start):
    """maintenance.csv rows (IST) -> windows in minutes from feed start (UTC)."""
    def mins(s):
        t = datetime.strptime(s, '%Y-%m-%d %H:%M').replace(tzinfo=IST)
        return (t - feed_start).total_seconds() / 60
    return [{'ticket': r['ticket'], 'site_id': r['site_id'], 'activity': r['activity'],
             'start_ist': r['start_ist'], 'end_ist': r['end_ist'],
             'start_min': mins(r['start_ist']), 'end_min': mins(r['end_ist'])} for r in rows]


def incidents(status_by_cell, site_of, windows, feed_start):
    """R5: per-cell down runs, merged per site when they overlap in time. R6: planned if fully inside a site window."""
    by_site = {}
    for cell, status in status_by_cell.items():
        for a, b in down_runs(status):
            by_site.setdefault(site_of[cell], []).append((a, b, cell))

    out = []
    for site, runs in by_site.items():
        runs.sort()
        groups = []
        for a, b, cell in runs:
            if groups and a <= groups[-1]['end']:            # overlaps the current group
                g = groups[-1]
                g['end'] = max(g['end'], b)
                g['runs'].append((cell, a, b))
            else:
                groups.append({'start': a, 'end': b, 'runs': [(cell, a, b)]})
        for g in groups:
            s_min, e_min = g['start'] * 5, (g['end'] + 1) * 5   # interval i covers [5i, 5i+5) minutes
            win = next((w for w in windows if w['site_id'] == site
                        and w['start_min'] <= s_min and e_min <= w['end_min']), None)
            start = feed_start + timedelta(minutes=s_min)
            end = feed_start + timedelta(minutes=e_min)
            out.append({
                'site_id': site,
                'cells': sorted({c for c, _, _ in g['runs']}),
                'start': start.strftime('%Y-%m-%dT%H:%M:%SZ'),
                'end': end.strftime('%Y-%m-%dT%H:%M:%SZ'),
                'start_ist': start.astimezone(IST).strftime('%Y-%m-%d %H:%M'),
                'end_ist': end.astimezone(IST).strftime('%Y-%m-%d %H:%M'),
                'start_idx': g['start'], 'end_idx': g['end'],
                'duration_min': e_min - s_min,
                'down_intervals': sum(b - a + 1 for _, a, b in g['runs']),
                'planned': win is not None,
                'ticket': win['ticket'] if win else None,
                'activity': win['activity'] if win else None,
                'runs': [{'cell_id': c, 'start_idx': a, 'end_idx': b} for c, a, b in g['runs']],
            })
    out.sort(key=lambda x: (x['start_idx'], x['site_id']))
    for n, inc in enumerate(out, 1):
        inc['id'] = f'INC-{n:03d}'
    return out
