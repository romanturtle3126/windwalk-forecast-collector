"""Show one day of saved forecasts beside what was observed, and flag anything missed.

    python report.py              # the most recent day that has observations
    python report.py 2026-12-27   # a chosen day (Toronto local date)

Writes reports/forecast_vs_observed_<date>.html. Times on the page are Toronto local time.
"""
import csv
import datetime as dt
import glob
import html
import os
import sys
from collections import defaultdict
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')
TOR = ZoneInfo('America/Toronto')
UTC = dt.timezone.utc
LEADS = [1, 6, 24, 48]        # "about this many hours ahead"
RUN_HOURS = (0, 6, 12, 18)    # HRDPS runs, UTC
EXPECTED_PER_RUN = 49 * 4     # forecast hours 0-48, four variables
RUN_READY_AFTER = dt.timedelta(hours=8)  # by then a run's files should all have been collected
COLLECTOR_EVERY = dt.timedelta(hours=2)


def t(s):
    return dt.datetime.strptime(s, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=UTC)


def rows(pattern):
    out = []
    for p in sorted(glob.glob(os.path.join(DATA, pattern))):
        with open(p, newline='', encoding='utf-8') as f:
            out += list(csv.DictReader(f))
    return out


def load():
    fc = {}  # (issued, valid, point, variable) -> value; later copies replace earlier ones
    for r in rows('forecasts/hrdps_*.csv'):
        fc[(t(r['issued_utc']), t(r['valid_utc']), r['point'], r['variable'])] = float(r['value'])
    obs = {}
    for r in rows('observations/obs_*.csv'):
        if r['obs_utc'] and r['obs_utc'] != 'Z':
            obs[(t(r['obs_utc']), r['station'])] = r
    log = rows('collector_log.csv')
    return fc, obs, log


def pick(fc, valid, lead, var, point='airport'):
    """The forecast for `valid` made `lead` to `lead`+5 hours earlier (runs are 6 hours apart)."""
    for extra in range(6):
        issued = valid - dt.timedelta(hours=lead + extra)
        if issued.hour in RUN_HOURS and (issued, valid, point, var) in fc:
            return fc[(issued, valid, point, var)], lead + extra
    return None, None


def num(v, nd=0):
    return '—' if v in (None, '') else f'{float(v):.{nd}f}'


def compass(d):
    if d in (None, ''):
        return ''
    return ['N', 'NNE', 'NE', 'ENE', 'E', 'ESE', 'SE', 'SSE', 'S', 'SSW', 'SW', 'WSW', 'W', 'WNW', 'NW', 'NNW'][round(float(d) / 22.5) % 16]


def main():
    fc, obs, log = load()
    now = dt.datetime.now(UTC)
    if len(sys.argv) > 1:
        day = dt.date.fromisoformat(sys.argv[1])
    else:
        days = sorted({k[0].astimezone(TOR).date() for k in obs if k[1] == 'CYTZ'})
        day = days[-1] if days else now.astimezone(TOR).date()
    start = dt.datetime.combine(day, dt.time(0), TOR).astimezone(UTC)
    hours = [start + dt.timedelta(hours=h) for h in range(24)]

    # ---- the day, hour by hour (airport point vs Billy Bishop airport observations)
    body = []
    for v in hours:
        o = obs.get((v, 'CYTZ'), {})
        lt = v.astimezone(TOR)
        cells = [f"<td>{int(lt.strftime('%I'))} {lt.strftime('%p')}</td>"]
        cells.append(f"<td class=obs>{num(o.get('wind_kmh_10min'))} <small>{compass(o.get('dir_deg_10min'))}</small></td>"
                     f"<td class=obs>{num(o.get('gust_kmh_10min'))}</td><td class=obs>{num(o.get('temp_c'), 1)}</td>")
        for L in LEADS:
            w, used = pick(fc, v, L, 'wind_kmh')
            d, _ = pick(fc, v, L, 'dir_deg')
            g, _ = pick(fc, v, L, 'gust_kmh')
            tc, _ = pick(fc, v, L, 'temp_c')
            err = ''
            if w is not None and o.get('wind_kmh_10min') not in (None, ''):
                diff = w - float(o['wind_kmh_10min'])
                err = f" <small class={'hi' if abs(diff) >= 10 else 'lo'}>{diff:+.0f}</small>"
            cells.append(f"<td>{num(w)} <small>{compass(d)}</small>{err}</td><td>{num(g)}</td><td>{num(tc, 1)}</td>"
                         if w is not None else "<td colspan=3 class=none>not collected</td>")
        body.append('<tr>' + ''.join(cells) + '</tr>')

    # ---- every expected forecast run: complete, partial or missing
    issued_all = sorted({k[0] for k in fc})
    run_rows = []
    if issued_all:
        r = issued_all[0]
        while r + RUN_READY_AFTER <= now or r in issued_all:
            n = len({(k[1], k[3]) for k in fc if k[0] == r and k[2] == 'airport'})
            status = 'complete' if n >= EXPECTED_PER_RUN else ('MISSING' if n == 0 else f'partial: {n} of {EXPECTED_PER_RUN} files')
            if r + RUN_READY_AFTER > now and n < EXPECTED_PER_RUN:
                status = f'still arriving: {n} of {EXPECTED_PER_RUN}'
            cls = 'ok' if status == 'complete' else ('wait' if status.startswith('still') else 'bad')
            run_rows.append(f"<tr><td>{r:%Y-%m-%d %H}Z</td><td>{r.astimezone(TOR):%a %b %d, %I %p}</td><td class={cls}>{status}</td></tr>")
            r += dt.timedelta(hours=6)

    # ---- collector runs and gaps between them
    log_rows = []
    prev = None
    for L in log:
        s = t(L['started_utc'])
        if prev and s - prev > COLLECTOR_EVERY + dt.timedelta(minutes=50):
            log_rows.append(f"<tr><td colspan=6 class=bad>Gap of {(s - prev).total_seconds() / 3600:.1f} hours: scheduled run(s) missed. "
                            f"Notices wait up to a day on the server, so nothing is lost unless the gap passes 24 hours.</td></tr>")
        log_rows.append(f"<tr><td>{s.astimezone(TOR):%b %d %I:%M %p}</td><td>{L['notices']}</td><td>{L['forecast_files']}</td>"
                        f"<td>{L['obs_files']}</td><td>{L['failed']}</td><td>{html.escape(L['error'] or '')}</td></tr>")
        prev = s
    if prev and now - prev > COLLECTOR_EVERY + dt.timedelta(minutes=50):
        log_rows.append(f"<tr><td colspan=6 class=bad>No run for {(now - prev).total_seconds() / 3600:.1f} hours (until this page was made).</td></tr>")

    # ---- how wrong, so far, by hours ahead (all collected data)
    err_rows = []
    for L in LEADS:
        e = []
        for (ts, st), o in obs.items():
            if st != 'CYTZ' or o.get('wind_kmh_10min') in (None, ''):
                continue
            w, _ = pick(fc, ts, L, 'wind_kmh')
            if w is not None:
                e.append(w - float(o['wind_kmh_10min']))
        if e:
            err_rows.append(f"<tr><td>about {L} h ahead</td><td>{len(e)}</td><td>{sum(map(abs, e)) / len(e):.1f}</td><td>{sum(e) / len(e):+.1f}</td></tr>")
        else:
            err_rows.append(f"<tr><td>about {L} h ahead</td><td>0</td><td>—</td><td>—</td></tr>")

    lead_heads = ''.join(f'<th colspan=3>Forecast about {L} h ahead</th>' for L in LEADS)
    sub = '<th>Wind</th><th>Gust</th><th>°C</th>' * (len(LEADS) + 1)
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Forecasts vs observed, {day}</title><style>
:root{{color-scheme:light dark;--bg:#f6f8f9;--card:#fff;--ink:#171c1f;--soft:#4f585d;--line:#d3dadd;--obs:#eaf3f8;--ok:#0b6b3a;--bad:#b3261e;--wait:#7a5a00}}
@media(prefers-color-scheme:dark){{:root{{--bg:#0d1214;--card:#161d20;--ink:#e2e7ea;--soft:#a9b4b9;--line:#2d383d;--obs:#17313d;--ok:#6fd39b;--bad:#ffb4ab;--wait:#f0c35a}}}}
body{{margin:0;background:var(--bg);color:var(--ink);font:15px/1.4 system-ui,Segoe UI,Roboto,Arial,sans-serif}}
main{{max-width:1200px;margin:0 auto;padding:24px 16px 60px;display:grid;gap:20px}}h1{{font-size:26px;margin:0}}h2{{font-size:19px;margin:0 0 8px}}p{{margin:0 0 8px}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:16px 18px;overflow-x:auto}}
table{{border-collapse:collapse;width:100%;font-size:13.5px}}td,th{{padding:4px 7px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}
td:first-child,th:first-child{{text-align:left}}.obs{{background:var(--obs)}}small{{color:var(--soft)}}.soft{{color:var(--soft)}}
.none{{color:var(--soft);text-align:center;font-style:italic}}.ok{{color:var(--ok);font-weight:600}}.bad{{color:var(--bad);font-weight:600}}.wait{{color:var(--wait);font-weight:600}}
small.hi{{color:var(--bad);font-weight:600}}
</style></head><body><main>
<div><h1>Forecasts beside what happened: {day:%A %B %d, %Y}</h1>
<p class=soft>Billy Bishop airport, wind at 10 m in km/h. Observed = Environment Canada airport station (10-minute average, strongest gust in the last 10 minutes).
Forecasts = Environment Canada HRDPS model at the grid point nearest the airport. Small signed numbers are forecast minus observed (red when 10 km/h or more).
This is airport wind, not street wind.</p></div>
<section class=card><h2>Hour by hour</h2><table><tr><th rowspan=2>Hour</th><th colspan=3 class=obs>Observed</th>{lead_heads}</tr><tr>{sub}</tr>{''.join(body)}</table></section>
<section class=card><h2>How wrong so far (wind speed, all saved days)</h2><table><tr><th>Forecast</th><th>Hours compared</th><th>Average miss, km/h</th><th>Average bias, km/h</th></tr>{''.join(err_rows)}</table>
<p class=soft style="margin-top:6px">Bias above zero means the forecast was windier than observed. These numbers become meaningful after a few weeks.</p></section>
<section class=card><h2>Every forecast run since collection began</h2><table><tr><th>Run (UTC)</th><th>Toronto time</th><th>Files saved for the airport point</th></tr>{''.join(run_rows) or '<tr><td colspan=3>None yet</td></tr>'}</table></section>
<section class=card><h2>Collector runs</h2><table><tr><th>Started</th><th>Notices read</th><th>Forecast files</th><th>Observation files</th><th>Failed</th><th>Problem</th></tr>{''.join(log_rows) or '<tr><td colspan=6>None yet</td></tr>'}</table></section>
<p class=soft><small>Data Source: Environment and Climate Change Canada. Made by collector/report.py.</small></p>
</main></body></html>"""
    os.makedirs(os.path.join(HERE, 'reports'), exist_ok=True)
    out = os.path.join(HERE, 'reports', f'forecast_vs_observed_{day}.html')
    open(out, 'w', encoding='utf-8').write(page)
    print('Wrote', out)


if __name__ == '__main__':
    main()
