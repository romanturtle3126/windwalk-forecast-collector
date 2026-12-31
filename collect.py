"""Collect Environment Canada HRDPS forecasts and live airport observations for downtown Toronto and Vancouver.

What it does, each time it runs:
  1. Connects to Environment Canada's notification service (AMQPS, as their usage policy requires
     for scheduled collection) and reads every "new file" notice that arrived since the last run.
     The notices wait in named queues on their server for up to a day between runs.
  2. Keeps only the files we need: HRDPS 10 m wind speed, 10 m wind direction, 10 m gust and
     2 m temperature for every forecast hour (0 to 48), and hourly observations from
     Billy Bishop airport (CYTZ), Toronto City (CXTO), Vancouver Harbour (CYHC) and Vancouver airport (CYVR).
  3. Downloads each file once, reads the values at our points (POINTS below),
     deletes the file, and appends the numbers to CSV files in data/.
  4. Does the same for PROGNOS, the forecast the app itself shows (Environment Canada's regional forecast, corrected
     with the airport's own history): wind speed and direction at CYTZ and CYVR for forecast hours 0 to 24.
  5. Looks back three days for PROGNOS files and airport measurements that were missed because a run came too late,
     and downloads just those by name (Environment Canada keeps them about 30 days). The first time a station
     is collected, it looks back as far as those 30 days allow.
  6. Writes one line per run to data/collector_log.csv, so a missed run is easy to spot.

Run it by hand with:   python collect.py
Nothing here needs a key or an account.
"""
import csv
import datetime as dt
import gzip
import json
import os
import re
import socket
import sys
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

import amqp

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')
PENDING = os.path.join(DATA, 'pending.json')
USER_AGENT = 'toronto-wind-walk-prototype/0.1 (non-commercial research collector)'

BROKER = 'dd.weather.gc.ca:5671'
EXCHANGE = 'xpublic'
# Notices wait on Environment Canada's server this long after our last visit (1 day, as they suggest).
QUEUE_EXPIRE_MS = 24 * 3600 * 1000
# Named as their documentation asks: q_anonymous.subscribe.<config>.<who>
QUEUE_PREFIX = 'q_anonymous.subscribe.windwalk-toronto'

POINTS = {
    # The airport point is the one the app uses: the street estimate is a share of open airport wind.
    'airport': (43.6275, -79.3962),   # Billy Bishop Toronto City Airport (CYTZ)
    'downtown': (43.6465, -79.3830),  # Front St and Bay St, the centre of the mapped area
    # Vancouver, from 31 Dec 2026. 'airport' and 'downtown' above keep meaning Toronto.
    'vancouver_harbour': (49.2869, -123.1060),  # Vancouver Harbour station (CYHC), on the water beside downtown
    'vancouver_airport': (49.1947, -123.1840),  # Vancouver International Airport (CYVR)
}
VARIABLES = {
    # file name part: (our name, convert from file units)
    'WIND_AGL-10m': ('wind_kmh', lambda v: v * 3.6),
    'WDIR_AGL-10m': ('dir_deg', lambda v: v),
    'GUST_AGL-10m': ('gust_kmh', lambda v: v * 3.6),
    'TMP_AGL-2m': ('temp_c', lambda v: v - 273.15),
}
HRDPS_FILE = re.compile(r'(\d{8})T(\d{2})Z_MSC_HRDPS_(' + '|'.join(VARIABLES) + r')_RLatLon0\.0225_PT(\d{3})H\.grib2$')
# The app's own forecast. One small file per forecast hour holds every station in Canada; we keep these.
# Vancouver Harbour (CYHC) has no PROGNOS forecast (checked 30 Dec 2026).
PROGNOS_STATIONS = {'CYTZ': 'airport', 'CYVR': 'vancouver_airport'}
PROGNOS_VARIABLES = {
    # file name part: (our name, unit the file must use)
    'LightGBM_WindSpeed_AGL-10m': ('wind_kmh', 'km/h'),
    'WDLASSO2_WindDir_AGL-10m': ('dir_deg', None),
}
PROGNOS_LEADS = range(0, 25)
PROGNOS_FILE = re.compile(r'(\d{8})T(\d{2})Z_MSC_RDPS-PROGNOS-(' + '|'.join(PROGNOS_VARIABLES) + r')_PT(\d{3})H\.json$')
SERVER = 'https://dd.weather.gc.ca'
# Repairing gaps: how far back to look, how old a file must be before we call it missed, and the most files per run.
FILL_DAYS = 3
FILL_AFTER = {'prognos': dt.timedelta(hours=8), 'obs': dt.timedelta(hours=3)}
FILL_MAX_FILES = 700
STATIONS = ('CYTZ', 'CXTO', 'CYHC', 'CYVR')
# Word in the station's file names: AUTO = automatic station, MAN = observers on duty (Vancouver airport).
FILL_STATIONS = {'CYTZ': 'AUTO', 'CYHC': 'AUTO', 'CYVR': 'MAN'}
# A station we have nothing from yet: fetch what Environment Canada still has (about 30 days), once.
FIRST_FILL_DAYS = 29
SWOB_FILE = re.compile(r'(\d{4}-\d{2}-\d{2}-\d{4})-(' + '|'.join(STATIONS) + r')-(?:AUTO|(?<=CYVR-)MAN)(-[A-Z]{2}[A-Z])?-swob\.xml$')

# Forecast hours are split over several queues because one queue holds at most 10,000 notices
# and every forecast hour folder announces about 400 files per run.
LEAD_GROUPS = [range(0, 10), range(10, 20), range(20, 30), range(30, 40), range(40, 49)]


def queue_plan():
    plan = []
    for i, leads in enumerate(LEAD_GROUPS):
        keys = [f'v02.post.*.WXO-DD.model_hrdps.continental.2.5km.*.{h:03d}' for h in leads]
        plan.append((f'{QUEUE_PREFIX}-hrdps{i}', keys))
    plan.append((f'{QUEUE_PREFIX}-prognos', [f'v02.post.*.WXO-DD.model_rdps.stat-post-processing.*.{h:03d}' for h in PROGNOS_LEADS]))
    plan.append((f'{QUEUE_PREFIX}-obs', [f'v02.post.*.WXO-DD.observations.swob-ml.*.{s}' for s in STATIONS]))
    return plan


def now_utc():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def iso(t):
    return t.strftime('%Y-%m-%dT%H:%M:%SZ')


# ---------------------------------------------------------------- step 1: read notices
def drain_queues(log):
    """Read every waiting notice; return the download links we want. Unwanted notices are dropped."""
    wanted = []
    for attempt in range(3):  # the notice service occasionally times out; try again before giving up
        conn = amqp.Connection(BROKER, userid='anonymous', password='anonymous', ssl=True, connect_timeout=30)
        try:
            conn.connect()
            break
        except (socket.timeout, OSError):
            if attempt == 2:
                raise
            time.sleep(30)
    try:
        for name, keys in queue_plan():
            ch = conn.channel()
            ch.queue_declare(name, durable=True, auto_delete=False, arguments={'x-expires': QUEUE_EXPIRE_MS})
            for k in keys:
                ch.queue_bind(name, EXCHANGE, k)
            ch.basic_qos(0, 1000, False)
            seen = [0]

            def on_message(msg, ch=ch):
                seen[0] += 1
                body = msg.body.decode() if isinstance(msg.body, bytes) else msg.body
                parts = body.split()
                if len(parts) >= 3:  # v02 notice: "<time> <base url> <relative path>"
                    url = parts[1].rstrip('/') + '/' + parts[2].lstrip('/')
                    if HRDPS_FILE.search(url) or PROGNOS_FILE.search(url) or SWOB_FILE.search(url):
                        wanted.append(url)
                ch.basic_ack(msg.delivery_tag)

            ch.basic_consume(name, callback=on_message)
            quiet = 0
            while quiet < 2:  # stop once the queue has been empty for two short waits
                try:
                    conn.drain_events(timeout=4)
                    quiet = 0
                except socket.timeout:
                    quiet += 1
            ch.close()
            log['notices'] += seen[0]
            log['queues'].append(f'{name.rsplit("-", 1)[-1]}:{seen[0]}')
    finally:
        conn.close()
    return wanted


# ---------------------------------------------------------------- step 2/3: download and read
def download(url, path, tries=3):
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT})
            with urllib.request.urlopen(req, timeout=60) as r, open(path, 'wb') as f:
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            return
        except Exception:
            if k == tries - 1:
                raise
            time.sleep(5 * (k + 1))


def read_hrdps(url, received):
    import eccodes as ec
    m = HRDPS_FILE.search(url)
    day, run, var, lead = m.group(1), m.group(2), m.group(3), int(m.group(4))
    issued = dt.datetime.strptime(day + run, '%Y%m%d%H').replace(tzinfo=dt.timezone.utc)
    name, convert = VARIABLES[var]
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'f.grib2')
        download(url, path)
        with open(path, 'rb') as fh:
            g = ec.codes_grib_new_from_file(fh)
            try:
                for point, (lat, lon) in POINTS.items():
                    n = ec.codes_grib_find_nearest(g, lat, lon)[0]
                    rows.append({
                        'issued_utc': iso(issued), 'valid_utc': iso(issued + dt.timedelta(hours=lead)), 'lead_h': lead,
                        'point': point, 'variable': name, 'value': round(convert(n['value']), 2),
                        'grid_lat': round(n['lat'], 4), 'grid_lon': round(n['lon'], 4), 'received_utc': received,
                    })
            finally:
                ec.codes_release(g)
    return issued, rows


def read_prognos(url, received):
    m = PROGNOS_FILE.search(url)
    day, run, var, lead = m.group(1), m.group(2), m.group(3), int(m.group(4))
    issued = dt.datetime.strptime(day + run, '%Y%m%d%H').replace(tzinfo=dt.timezone.utc)
    name, unit = PROGNOS_VARIABLES[var]
    # Compressed, a file is about 70 KB instead of 2 MB.
    req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT, 'Accept-Encoding': 'gzip'})
    with urllib.request.urlopen(req, timeout=60) as r:
        body = r.read()
    if body[:2] == b'\x1f\x8b':
        body = gzip.decompress(body)
    found = {f['properties'].get('ade_id'): f['properties'] for f in json.loads(body)['features']}
    rows = []
    for station, point in PROGNOS_STATIONS.items():
        here = found.get(station)
        # They sometimes leave a station out. Save that as an empty value (never 0), so it is not fetched again.
        value = here['forecast_value'] if here else None
        if here and unit and here.get('unit') != unit:
            raise ValueError(f"unit is {here.get('unit')}, expected {unit}")
        rows.append({
            'issued_utc': iso(issued), 'valid_utc': iso(issued + dt.timedelta(hours=lead)), 'lead_h': lead,
            'point': point, 'variable': name, 'value': '' if value is None else round(float(value), 2),
            'grid_lat': '', 'grid_lon': '', 'received_utc': received,  # a station forecast, so there is no grid point
        })
    return issued, rows


def missed_files(now):
    """Links of PROGNOS files and airport measurements from the last few days that we should have but don't."""
    def saved(folder, prefix, key, days):
        out = set()
        for month in {f'{now - dt.timedelta(days=d):%Y-%m}' for d in range(days + 2)}:
            path = os.path.join(DATA, folder, f'{prefix}_{month}.csv')
            if os.path.exists(path):
                with open(path, newline='', encoding='utf-8') as f:
                    out |= {key(r) for r in csv.DictReader(f)}
        return out

    links, first = [], []
    hour = now.replace(minute=0, second=0)
    have = saved('observations', 'obs', lambda r: (r['obs_utc'], r['station']), FIRST_FILL_DAYS)
    known = {station for _, station in have}
    for s, kind in FILL_STATIONS.items():
        for h in range((FILL_DAYS if s in known else FIRST_FILL_DAYS) * 24):
            t = hour - dt.timedelta(hours=h)
            if now - t >= FILL_AFTER['obs'] and (iso(t), s) not in have:
                (links if s in known else first).append(
                    f'{SERVER}/{t:%Y%m%d}/WXO-DD/observations/swob-ml/{t:%Y%m%d}/{s}/{t:%Y-%m-%d-%H%M}-{s}-{kind}-swob.xml')
    have = saved('forecasts', 'prognos', lambda r: (r['issued_utc'], int(r['lead_h']), r['variable']), FILL_DAYS)
    run = hour.replace(hour=hour.hour // 6 * 6)
    for k in range(FILL_DAYS * 4):
        t = run - dt.timedelta(hours=6 * k)
        if now - t < FILL_AFTER['prognos']:
            continue
        for lead in PROGNOS_LEADS:
            for part, (name, _) in PROGNOS_VARIABLES.items():
                if (iso(t), lead, name) not in have:
                    links.append(f'{SERVER}/{t:%Y%m%d}/WXO-DD/model_rdps/stat-post-processing/{t:%H}/{lead:03d}/'
                                 f'{t:%Y%m%dT%H}Z_MSC_RDPS-PROGNOS-{part}_PT{lead:03d}H.json')
    return links[:FILL_MAX_FILES] + first  # the first look back happens only once, so it is not cut short


SWOB_FIELDS = {
    'air_temp': 'temp_c',
    'avg_wnd_spd_10m_pst2mts': 'wind_kmh_2min', 'avg_wnd_dir_10m_pst2mts': 'dir_deg_2min',
    'avg_wnd_spd_10m_pst10mts': 'wind_kmh_10min', 'avg_wnd_dir_10m_pst10mts': 'dir_deg_10min',
    'max_wnd_gst_spd_10m_pst10mts': 'gust_kmh_10min', 'max_wnd_gst_spd_10m_pst1hr': 'gust_kmh_1hr',
    # Toronto City has no 10 m wind sensor; this is wind at rain-gauge height, not comparable.
    'avg_wnd_spd_pcpn_gag_pst10mts': 'gauge_wind_kmh_10min',
}
OBS_COLUMNS = ['obs_utc', 'station', *SWOB_FIELDS.values(), 'file', 'received_utc']


def read_swob(url, received):
    req = urllib.request.Request(url, headers={'User-Agent': USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as r:
        root = ET.fromstring(r.read())
    vals = {}
    for el in root.iter():
        if el.tag.endswith('element') and el.get('name'):
            vals[el.get('name')] = el.get('value')
    m = SWOB_FILE.search(url)
    row = {'obs_utc': (vals.get('date_tm') or '')[:19] + 'Z', 'station': m.group(2),
           'file': url.rsplit('/', 1)[-1], 'received_utc': received}
    for src, col in SWOB_FIELDS.items():
        v = vals.get(src)
        try:
            row[col] = float(v) if v not in (None, '', 'MSNG') else ''
        except ValueError:
            row[col] = ''
    return row


# ---------------------------------------------------------------- saving
FC_COLUMNS = ['issued_utc', 'valid_utc', 'lead_h', 'point', 'variable', 'value', 'grid_lat', 'grid_lon', 'received_utc']


def append(path, columns, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    new = not os.path.exists(path)
    with open(path, 'a', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=columns)
        if new:
            w.writeheader()
        w.writerows(rows)


def main():
    started = now_utc()
    log = {'started_utc': iso(started), 'notices': 0, 'queues': [], 'forecast_files': 0, 'obs_files': 0,
           'failed': 0, 'still_pending': 0, 'runs_touched': '', 'error': ''}
    pending = json.load(open(PENDING)) if os.path.exists(PENDING) else []
    try:
        pending += drain_queues(log)
    except Exception as e:  # keep going with anything already pending
        log['error'] = f'notice service: {type(e).__name__}: {e}'[:200]
    # Same file can be announced by more than one server: keep one link per file name.
    unique = {}
    for url in pending:
        unique.setdefault(url.rsplit('/', 1)[-1], url)
    nothing_reached = not unique
    try:
        missed = [u for u in missed_files(started) if u.rsplit('/', 1)[-1] not in unique]
    except Exception as e:  # repairing is extra: never let it stop the normal collection
        missed = []
        log['error'] = log['error'] or f'looking for gaps: {type(e).__name__}: {e}'[:200]
    unique.update((u.rsplit('/', 1)[-1], u) for u in missed)
    filling, filled = set(missed), 0
    received = iso(now_utc())
    fc_rows, app_rows, obs_rows, retry, runs = [], [], [], [], set()
    for fname, url in sorted(unique.items()):
        try:
            if HRDPS_FILE.search(url):
                issued, rows = read_hrdps(url, received)
                fc_rows += rows
                runs.add(issued.strftime('%m-%d %HZ'))
                log['forecast_files'] += 1
            elif PROGNOS_FILE.search(url):
                issued, rows = read_prognos(url, received)
                app_rows += rows
                runs.add(issued.strftime('app %m-%d %HZ'))
                log['forecast_files'] += 1
            else:
                obs_rows.append(read_swob(url, received))
                log['obs_files'] += 1
            filled += url in filling
        except Exception as e:
            if url in filling:  # looked for again next run anyway; a report the airport never made is not a failure
                if not (isinstance(e, urllib.error.HTTPError) and e.code == 404):
                    log['failed'] += 1
                continue
            log['failed'] += 1
            # Files stay on the server for about a day; try again next run unless clearly gone.
            if not (isinstance(e, urllib.error.HTTPError) and e.code == 404):
                retry.append(url)
            if not log['error']:
                log['error'] = f'{fname}: {type(e).__name__}: {e}'[:200]
    groups = {}
    for r in fc_rows:
        groups.setdefault((os.path.join(DATA, 'forecasts', f"hrdps_{r['issued_utc'][:7]}.csv"), 'fc'), []).append(r)
    for r in app_rows:
        groups.setdefault((os.path.join(DATA, 'forecasts', f"prognos_{r['issued_utc'][:7]}.csv"), 'fc'), []).append(r)
    for r in obs_rows:
        groups.setdefault((os.path.join(DATA, 'observations', f"obs_{(r['obs_utc'] or received)[:7]}.csv"), 'obs'), []).append(r)
    for (path, kind), rows in groups.items():
        append(path, FC_COLUMNS if kind == 'fc' else OBS_COLUMNS, rows)
    os.makedirs(DATA, exist_ok=True)
    json.dump(retry, open(PENDING, 'w'), indent=0)
    log['still_pending'] = len(retry)
    log['runs_touched'] = ' '.join(sorted(runs))
    log['queues'] = ' '.join(log['queues'] + [f'filled:{filled}'])
    log['finished_utc'] = iso(now_utc())
    append(os.path.join(DATA, 'collector_log.csv'),
           ['started_utc', 'finished_utc', 'notices', 'queues', 'forecast_files', 'obs_files', 'failed',
            'still_pending', 'runs_touched', 'error'], [log])
    print(json.dumps(log, indent=1))
    # Fail loudly (GitHub e-mails the owner) only if nothing could be reached at all.
    if log['error'].startswith('notice service') and nothing_reached:
        sys.exit(1)


if __name__ == '__main__':
    main()
