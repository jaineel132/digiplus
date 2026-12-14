"""Tiny hand-made checks for every rule. Run: python tests/test_rules.py"""
import os, sys, tempfile
from datetime import timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'src'))
import detect
import pipeline as P

S = P.FEED_START


def ts(i):
    return (S + timedelta(minutes=5 * i)).strftime('%Y-%m-%dT%H:%M:%SZ')


def test_down_runs():
    assert detect.MIN_DOWN == 3                           # change request: 3 in a row (was 2)
    assert detect.down_runs('1311') == []                 # a single red square is not an incident
    assert detect.down_runs('13311') == []                # 2 in a row is no longer enough
    assert detect.down_runs('13311', 2) == [(1, 2)]       # ...but was under the old rule
    assert detect.down_runs('133311') == [(1, 3)]
    assert detect.down_runs('133033') == []               # missing row is not down and breaks the run
    assert detect.down_runs('21333') == [(2, 4)]          # run at the very end; partial (2) is not down


def test_site_merge_and_planned():
    site = {'S-1': 'S', 'S-2': 'S', 'T-1': 'T'}
    # S-1 down 1-3, S-2 down 3-5: overlap -> one incident for site S. T-1 separate site.
    incs = detect.incidents({'S-1': '13331111', 'S-2': '11133311', 'T-1': '11333111'}, site, [], S)
    assert [(i['site_id'], i['start_idx'], i['end_idx'], len(i['cells'])) for i in incs] == [('S', 1, 5, 2), ('T', 2, 4, 1)]
    # Same site, no overlap -> two incidents.
    assert len(detect.incidents({'S-1': '13331111', 'S-2': '11111333'}, site, [], S)) == 2
    # Planned only if fully inside a window of the same site. Incident covers minutes 5..25.
    w = lambda site, a, b: {'ticket': 'C', 'site_id': site, 'activity': '', 'start_ist': '', 'end_ist': '', 'start_min': a, 'end_min': b}
    one = {'S-1': '1333311'}
    assert detect.incidents(one, site, [w('S', 0, 30)], S)[0]['planned']
    assert detect.incidents(one, site, [w('S', 5, 25)], S)[0]['planned']           # exact fit
    assert not detect.incidents(one, site, [w('S', 10, 30)], S)[0]['planned']      # starts before the window
    assert not detect.incidents(one, site, [w('S', 0, 20)], S)[0]['planned']       # ends after the window
    assert not detect.incidents(one, site, [w('T', 0, 30)], S)[0]['planned']       # other site's window


def test_ist_windows():
    w = detect.load_windows([{'ticket': 'C', 'site_id': 'S', 'activity': '', 'start_ist': '2026-12-07 05:30',
                              'end_ist': '2026-12-07 06:30'}], S)[0]
    assert (w['start_min'], w['end_min']) == (0, 60)      # 05:30 IST is 00:00 UTC


def test_sleeping():
    D = 12                                                # pretend a "day" is 12 slots
    def cell(cid, status, mb, rrc):
        return {'cell_id': cid, 'site_id': cid[:-2], 'vendor': 'ALPHA', 'status': status,
                'vol_mb': mb, 'rrc': rrc, 'prb': [2.0] * len(status)}
    busy, idle = ([500.0] * D, [80] * D), ([0.0] * D, [0] * D)
    sleeper = cell('S-1', '1' * 24, busy[0] + idle[0], busy[1] + idle[1])             # busy yesterday, empty today
    night = cell('N-1', '1' * 24, idle[0] + idle[0], idle[1] + idle[1])               # quiet both days: not asleep
    down = cell('D-1', '1' * 12 + '3' * 12, busy[0] + idle[0], busy[1] + idle[1])     # off, not asleep
    short = cell('T-1', '1' * 24, busy[0] + [0.0] * 5 + [500.0] * 7, busy[1] + [0] * 5 + [80] * 7)  # only 25 min
    gap = cell('G-1', '1' * 5 + '0' + '1' * 18, busy[0] + idle[0], busy[1] + idle[1])  # yesterday missing a slot
    got = {s['cell_id']: s for s in detect.sleeping([sleeper, night, down, short, gap], D, S)}
    assert sorted(got) == ['G-1', 'S-1']
    assert got['S-1']['duration_min'] == 60 and got['S-1']['evidence']['users_yesterday_avg'] == 80
    assert got['G-1']['runs'] == 1 and got['G-1']['duration_min'] == 60   # the gap did not split the sleep


def test_pipeline_rules():
    cells = 'cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\nA-1,A,C,ALPHA,700,active,\nB-1,B,C,CHARLIE,700,active,\n'
    rows = [  # ingest_seq, interval, cell, bytes, prb, avail
        (1, 0, 'A-1', 1000, '10', 300),
        (2, 1, 'A-1', 1500, '', 300),       # empty PRB left out of the average (R7)
        (3, 3, 'A-1', 2500, '20', 0),       # interval 2 is missing; this one is down
        (4, 1, 'A-1', 1600, '30', 300),     # duplicate of interval 1, higher seq wins (R1)
        (5, 4, 'A-1', 400, '40', 300),      # counter went down: restart, volume = 400 (R3)
        (6, 2, 'B-1', 9000, '0.5', 300),    # CHARLIE sends a ratio: 0.5 -> 50%
        (7, 0, 'B-1', 8000, '0.1', 300),    # late row, arrives after interval 2 (R2)
        (8, 40, 'A-1', 500, '10', 300),     # pushes the watermark forward so earlier intervals finalise
    ]
    with tempfile.TemporaryDirectory() as d:
        open(os.path.join(d, 'cells.csv'), 'w').write(cells)
        with open(os.path.join(d, 'kpi_5min.csv'), 'w') as f:
            f.write('ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n')
            for seq, i, c, by, prb, av in rows:
                f.write(f'{seq},{ts(i)},{c},{by},{prb},0,0,0,{av}\n')
        for workers in (1, 2):
            meta, series, stats = P.run(d, workers)
            a, b = series['A-1'], series['B-1']
            assert a['vol'][:5] == [0, 600, None, 900, 400]   # first=0, 1600-1000, missing, 2500-1600, restart
            assert a['status'][:5] == bytes([P.UP, P.UP, P.MISSING, P.DOWN, P.UP])
            assert a['prb'][:2] == [10.0, 30.0]                # duplicate replaced its empty PRB
            assert a['restarts'] == 1
            assert b['vol'][:3] == [0, None, 1000] and b['prb'][2] == 50.0
            assert stats['duplicates'] == 1 and stats['too_late'] == 0
            assert a['vol'][40] == 100                       # 500 - 400
            doc = P.build(meta, series, stats, [])
            assert doc['summary']['incidents_total'] == 0   # one down interval is not an incident

        # Change request: rows more than 2 h late, merged into the saved series (no re-read of the feed).
        with open(os.path.join(d, 'late.csv'), 'w') as f:
            f.write('ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n')
            f.write(f'20,{ts(2)},A-1,2000,5,0,0,0,300\n')    # fills the gap at interval 2
            f.write(f'21,{ts(4)},A-1,3000,5,0,0,0,300\n')    # replaces interval 4 (seq 21 > 5): no restart now
            f.write(f'3,{ts(1)},A-1,999,5,0,0,0,300\n')      # seq 3 < kept seq 4: ignored (R1)
        st = P.apply_late(series, {'A-1': 'ALPHA', 'B-1': 'CHARLIE'}, os.path.join(d, 'late.csv'))
        assert (st['late_filled_gaps'], st['late_replaced'], st['late_ignored']) == (1, 1, 1)
        a = series['A-1']
        assert a['vol'][:5] == [0, 600, 400, 500, 500]       # 2000-1600, 2500-2000, 3000-2500
        assert a['vol'][40] == 500 and a['restarts'] == 1    # 500 < 3000: the restart moved to interval 40
        assert a['status'][2] == P.UP


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
