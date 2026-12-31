# Forecast collector

Saves Environment Canada's HRDPS weather forecasts for downtown Toronto and downtown Vancouver every time a new one comes out,
plus what was actually measured at the airport, so we can later measure how wrong forecasts are
1, 6, 24 and 48 hours ahead. Old forecasts are hard to get after the fact, which is why this starts early.

## What it saves

| File | What is in it |
|---|---|
| `data/forecasts/hrdps_YYYY-MM.csv` | One row per forecast value: when the forecast was issued, the hour it is for, how many hours ahead, which point (`airport` or `downtown` for Toronto; `vancouver_harbour` or `vancouver_airport`), and the value (wind km/h, direction in degrees the wind comes from, gust km/h, temperature °C). All times UTC. |
| `data/forecasts/prognos_YYYY-MM.csv` | The same columns for **PROGNOS**, the forecast the app itself shows: wind speed and direction at Billy Bishop airport (`airport`) and Vancouver airport (`vancouver_airport`), 0 to 24 hours ahead. There is none for Vancouver Harbour. An empty value means Environment Canada left the airport out of that file. |
| `data/observations/obs_YYYY-MM.csv` | Measurements from Billy Bishop airport (CYTZ), Toronto City (CXTO), Vancouver Harbour (CYHC, on the water beside downtown) and Vancouver airport (CYVR). CXTO has no 10 m wind sensor; its `gauge_wind` is at rain-gauge height and is not comparable. |
| `data/collector_log.csv` | One line per collector run: how many notices it read, files saved, failures. |
| `reports/forecast_vs_observed_<date>.html` | Toronto only. The latest day side by side, every forecast run marked complete / partial / MISSING, and gaps between collector runs. |

Forecasts come every 6 hours (00, 06, 12, 18 UTC), each 0 to 48 hours ahead.

## How it follows Environment Canada's rules

Their usage policy says scheduled collection must use their AMQPS notification service, not repeated
downloads or folder listings, and that archives must come from the Datamart, not GeoMet. So `collect.py`:

- keeps seven named queues on their server (`q_anonymous.subscribe.windwalk-toronto-…`) that collect
  "new file" notices for up to a day between runs,
- reads those notices, keeps only 4 HRDPS variables, 2 PROGNOS variables and 4 stations, downloads each file once,
  reads the points we need and deletes the file,
- looks back three days for PROGNOS files and airport measurements that were missed because a run came too late, and
  downloads only those, by name (in the log: `filled:` and a number),
- sends a clear User-Agent and no "no-cache" headers.

About 200 forecast files (about 2 MB each) are downloaded per forecast run, roughly 1.6 GB a day.
PROGNOS adds 200 small files a day (about 15 MB in all). That is far below their 86,400 requests-a-day level, but it is still whole-country files to read a few
points: if they ever ask, we can switch to fewer variables or fewer runs.

Vancouver was added on 31 December 2026. Its forecasts come from the same whole-country files, so they need no extra
downloads; only its small measurement files are extra. The first run also fetched the measurements still online (about 30 days).

Credit required by their licence: **Data Source: Environment and Climate Change Canada.**

## Running it by hand

```
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python collect.py
.venv\Scripts\python report.py
```

## Running it on a schedule

`.github/workflows/collect.yml` is asked to run every hour on GitHub's free computers (GitHub Actions; GitHub often starts
scheduled runs late or skips some) and saves
the data back into this repository. It needs no keys: Environment Canada's service is anonymous.
