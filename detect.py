"""Incident detection (R5, R6). Pure functions over per-cell status strings, so they are easy to test."""
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))
DOWN = '3'
MIN_DOWN = 3   # R5 after the change request (was 2)


def down_runs(status, min_down=None):
    """Runs of MIN_DOWN+ consecutive DOWN intervals -> [(first_idx, last_idx)]. A missing row breaks a run (R4)."""
    min_down = min_down or MIN_DOWN
    runs, start = [], None
    for i, s in enumerate(status + '0'):      # sentinel closes a run at the end
        if s == DOWN:
            if start is None:
                start = i
        elif start is not None:
            if i - start >= min_down:         # R5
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


# Sleeping cells: our own method.
# A day-2 slot is "asleep" when the cell is available (avail_sec > 0) but serves nobody (0 users, < 1 MB),
# while the SAME cell at the SAME time on day 1 was busy (>= 5 users or >= 50 MB).
# Comparing a cell with itself at the same time of day ignores cells that are quiet every night.
# A cell is a suspect when it has a run of >= 6 such slots (30 min). Missing rows do not break a run.
# ponytail: one day of history as the baseline; with more days, use the median of the same slot over past days.
MIN_RUN, IDLE_MB, BUSY_RRC, BUSY_MB = 6, 1.0, 5, 50.0


def _asleep(c, i, j):
    """True / False, or None when it can't be judged (today idle but yesterday's slot missing or down)."""
    now_idle = (c['status'][i] in '12' and c['vol_mb'][i] is not None and c['vol_mb'][i] < IDLE_MB
                and c['rrc'][i] == 0)
    if now_idle and c['status'][j] not in '12':
        return None
    was_busy = (c['status'][j] in '12' and ((c['rrc'][j] or 0) >= BUSY_RRC or (c['vol_mb'][j] or 0) >= BUSY_MB))
    return now_idle and was_busy


def sleeping(cells, day2, feed_start):
    """-> suspects with evidence, most traffic lost first."""
    out = []
    for c in cells:
        runs, start, last = [], None, None
        for i in range(day2, len(c['status'])):
            if c['status'][i] == '0':                 # missing row: neither breaks nor extends a run
                continue
            asleep = _asleep(c, i, i - day2)
            if asleep is None:                        # no baseline for this slot: neither breaks nor extends
                continue
            if asleep:
                if start is None:
                    start = i
                last = i
            elif start is not None:
                runs.append((start, last))
                start = None
        if start is not None:
            runs.append((start, last))
        runs = [r for r in runs if sum(c['status'][k] != '0' for k in range(r[0], r[1] + 1)) >= MIN_RUN]
        if not runs:
            continue
        a, b = max(runs, key=lambda r: r[1] - r[0])
        now = [k for k in range(a, b + 1) if c['status'][k] != '0']
        prev = [k - day2 for k in now if c['status'][k - day2] in '12']
        avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None
        start = feed_start + timedelta(minutes=5 * a)
        end = feed_start + timedelta(minutes=5 * (b + 1))
        out.append({
            'cell_id': c['cell_id'], 'site_id': c['site_id'], 'vendor': c['vendor'],
            'start': start.strftime('%Y-%m-%dT%H:%M:%SZ'), 'end': end.strftime('%Y-%m-%dT%H:%M:%SZ'),
            'start_ist': start.astimezone(IST).strftime('%Y-%m-%d %H:%M'),
            'end_ist': end.astimezone(IST).strftime('%Y-%m-%d %H:%M'),
            'start_idx': a, 'end_idx': b, 'duration_min': 5 * (b + 1 - a), 'runs': len(runs),
            'evidence': {
                'avail_sec_avg': 300 if all(c['status'][k] == '1' for k in now) else 'partial',
                'mb_today': round(sum(c['vol_mb'][k] or 0 for k in now), 1),
                'mb_yesterday_same_time': round(sum(c['vol_mb'][k] or 0 for k in prev), 1),
                'users_today_avg': avg([c['rrc'][k] for k in now if c['rrc'][k] is not None]),
                'users_yesterday_avg': avg([c['rrc'][k] for k in prev if c['rrc'][k] is not None]),
                'prb_today_avg': avg([c['prb'][k] for k in now if c['prb'][k] is not None]),
                'prb_yesterday_avg': avg([c['prb'][k] for k in prev if c['prb'][k] is not None]),
            },
        })
    out.sort(key=lambda s: -s['evidence']['mb_yesterday_same_time'])
    return out
