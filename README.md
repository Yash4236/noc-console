DGP1.eyJ2IjoxLCJyIjoiMjMzMDA4IiwibiI6Illhc2ggRGF2ZSIsInMiOjE3OTcyMzQ4MzI1MTksImEiOnsiYTEiOiIyNzMyNTkiLCJhMiI6Ijc0NTAzLjk3IiwiYTMiOiIyMyIsImE0IjoiNDIuMTMiLCJhNSI6Ik1IMjIyOC0xLCBNSDI2NDMtMSwgTUgyNjQzLTMsIE1IMzE0MS0yLCBNSDYzNTEtMSwgTUg3NDQ1LTIiLCJhNiI6Ijc0NTEwLjI5IiwiYTciOiIxOSJ9LCJ0Ijp7ImExIjpbNTIxMyw1MjEzXSwiYTIiOls3NDQxLDc0NDFdLCJhMyI6Wzk2ODQsOTY4NF0sImE0IjpbMTIxODcsMTIxODddLCJhNSI6WzE1NjU4LDE1NjU4XSwiYTYiOls3NjgyNTcsNzY4MjU3XSwiYTciOls3NzA3NDcsNzcwNzQ3XX0sImNyIjo3NTk2NjIsImciOjc3ODA2NX0.11o63dy

# NOC console: streaming pipeline, detection and web console

A mobile network has 480 cells that each send one row every 5 minutes. This repo reads that feed as a stream,
applies the rules R1-R7, finds incidents and sleeping cells, and shows the result in a web console.
Python standard library only: no `pip install`, no database, no login.


## How to run

```bash
# 1. put the three files you downloaded into ./data  (they are git-ignored on purpose)
mkdir -p data && cp ~/Downloads/{kpi_5min,cells,maintenance}.csv data/

# 2. run the original feed (streams it with 4 worker processes, writes ./out/*.json and prints the answers)
python3 -m noc.pipeline --workers 4

# After the change request, include its late rows and raise the incident threshold:
python3 -m noc.pipeline --workers 4 --late data/kpi_late.csv --incident-min 3

# 3. open the console (builds ./out first if it is missing)
python3 -m noc.server            # then open http://127.0.0.1:8000
```

Other commands:

```bash
python3 -m unittest discover -s tests -v           # 13 rule tests on tiny synthetic feeds
python3 tests/reference.py data out/summary.json   # independent in-memory re-implementation, compares A1-A4
python3 -m noc.bench --workers 1 4 --repeat 3      # rows/second
python3 -m noc.pipeline --help                     # e.g. --incident-min 3, --sleep-min 24, --kpi - (read stdin)
```

Tested with Python 3.12. It only uses the standard library, so any recent Python 3 should work.

## Answers (before the change request)

| # | Question | Answer |
|---|---|---|
| A1 | Clean readings (R1) | **273,259** (278,766 rows read, 5,507 duplicates collapsed) |
| A2 | Total traffic, GB (R3) | **74,503.97** |
| A3 | Unplanned incidents (R4-R6) | **23** (29 incidents in total, 6 planned) |
| A4 | Mean PRB, % (R7) | **42.13** |
| A5 | Sleeping cells | **MH2228-1, MH2643-1, MH2643-3, MH3141-2, MH6351-1, MH7445-2** |
| A6 | Traffic after the change request, GB | **74,510.29** |
| A7 | Unplanned incidents after the change request | **19** |

Two independent implementations agree on A1-A4: the streaming pipeline and `tests/reference.py` (a simple
in-memory version written separately). The pipeline gives identical output with 1 and 4 workers.

## What is wrong in the data dictionary

The dictionary says: *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*
**It is CHARLIE that sends the 0-1 ratio, not BRAVO.** Evidence, from the whole feed (also shown in `out/summary.json`
under `prb_scale_check` and on the console):

| vendor | raw min | raw max | raw mean |
|---|---|---|---|
| ALPHA | 0.0 | 99.5 | 42.16 |
| BRAVO | 0.0 | 99.5 | 42.11 |
| CHARLIE | 0.0 | **0.995** | **0.42** |

BRAVO looks exactly like ALPHA, so it is a percentage. CHARLIE is the ratio, so I multiply CHARLIE by 100.
Following the dictionary instead (scaling BRAVO) would give a different, wrong A4; not scaling anything gives 33.62.
The data wins, as the brief says. The one-line switch is `PRB_RATIO_VENDORS` in `noc/config.py`.

## How it works

```
kpi_5min.csv --(one line at a time)--> reader --route by site--> worker 1..N --> merge --> out/*.json --> API --> console
```

* **Streaming.** `noc/pipeline.py` reads the file line by line and never holds it in memory. Rows are batched
  (2,000 lines) into bounded queues, so a slow worker slows the reader instead of growing memory (the behaviour you want on a live feed).
  `--kpi -` reads from stdin.
* **Workers.** Rows are routed by *site*, so the 3 cells of a site always meet in the same worker. That makes
  incident merging local; the workers never talk to each other. Each worker is a `Shard` in `noc/core.py`.
* **Late and duplicate rows (R1, R2).** A worker buffers an interval until it is more than 2 hours older than the newest
  interval it has seen. By R2 nothing more can arrive for it, so it is then finalised in time order. Memory is
  therefore about 2 hours of rows, not the file. A duplicate keeps the row with the highest `ingest_seq`.
  Supplemental rows supplied with `--late` are seeded before the main feed advances the watermark, so a late replacement
  still competes under R1. Unexpected rows that arrive after finalisation are counted (`late_rule_violations`, 0 here).
* **Traffic (R3).** In time order per cell: first reading counts 0; if the counter went up, volume is the difference;
  if it went down the cell restarted and volume is the reading. The difference is against the *previous reading in time*,
  also when rows in between are missing. 86 restarts in this data. 1 GB = 1,000,000,000 bytes.
* **Incidents (R4-R6).** Down means `avail_sec == 0` only; a missing row is not down and also breaks a run of down intervals.
  The original threshold was 2+ consecutive down intervals; the change request raises it to 3 (`--incident-min 3`).
  Incidents on one site that overlap in time become one (intervals are half-open,
  so merely touching does not merge; it makes no difference to the result here). An incident is *planned* only if it lies fully
  inside a maintenance window of its site; windows are converted from IST to UTC (minus 5:30).
  8 lone red squares are not incidents; they are drawn lighter on the map.
* **Sleeping cells.** See below.
* **PRB (R7).** CHARLIE x100 (see above). Empty values are left out (1,376 of the clean readings).

### Sleeping-cell method

A cell is a suspect when, in one stretch of at least 12 intervals (1 hour), it reports `avail_sec > 0` (it says it is on),
carried 0 bytes, had 0 connected users and 0 call attempts, **while the same 5-minute slot 24 hours earlier was busy**.
Comparing with its own yesterday is what separates a sleeping cell from one that is quiet every night
(78 cells are quiet at the same time on both days and are correctly *not* flagged). Down, missing and decommissioned
intervals can never be suspect. Up to 2 missing rows are bridged inside a stretch.

The data separates cleanly: the six suspects have 33-55 such intervals (2.75-4.6 hours) on day 2 (MH2228-1 in two
stretches of 21 and 19 intervals separated by a single interval); no other cell has more than 4 in a row.
Each suspect stays 100 % available but carries nothing, with PRB near 2 % instead of about 55-70 % in
the same window yesterday. The console shows the evidence for each. Limitation: the method needs a day of history,
so it cannot flag a problem that was already there on day 1.

## Console

Single page, no login, served by `noc/server.py` from `web/index.html`:

* **What broke last night**: incidents of the last 12 h of the feed (17:30-05:30 IST), unplanned first; filter chips for all/unplanned/planned; click a row to jump to it on the map. Lists approved maintenance windows where no outage was seen.
* **Network over time**: traffic per 5 minutes and number of cells down.
* **Cell map**: all 480 cells x 576 intervals, IST axis, filters (cluster, vendor, problems only, find cell), hover and click.
* **Sleeping-cell suspects**: day 1 vs day 2 traffic chart plus yesterday-vs-today evidence for each.

### API

`/api/health`, `/api/summary`, `/api/incidents`, `/api/sleeping`, `/api/heatmap`, `/api/timeseries`, `/api/cells/<cell_id>`.
Every JSON document the API returns, errors included, has the top-level field `"handover_ref": "NOC-9773"`
(required by the output contract addendum; set once in `noc/config.py`).

## Performance (rows per second)

Measured with `python3 -m noc.bench --workers 1 4 --repeat 3` on 278,766 rows (median of 3, whole streaming phase:
read + route + process + flush):

| workers | rows/second |
|---|---|
| 1 | 141,866 |
| 4 | 387,806 |

These numbers were measured on Windows; Python reported **8 CPUs** (`os.cpu_count() == 8`). At the measured medians,
4 workers processed 387,806 rows/second versus 141,866 with 1 worker (about 2.73x throughput).

## What I cut

* No live push: the console loads the JSON once per page load (the pipeline is streaming, the console is not).
* No database and no history between runs: `out/` is rebuilt from the feed each time.
* No geographic map: `cells.csv` has no coordinates, so "map of all cells over time" is the cell x time grid.
* No zoom on the time axis; a fixed 2 px per interval. Rows can be made taller.
* Sleeping-cell detection needs 24 h of history (above) and uses fixed thresholds (1 hour), not a learned model.
* The console was manually checked in a real browser against the live API: KPI cards, incident table, cell map, six
  sleeping-cell cards, and incident-row navigation. `tools/smoke_console.js` is an additional jsdom smoke test.
* No authentication, as the brief asked.

## Layout

```
noc/config.py     constants and thresholds (change request = edit here or use a CLI flag)
noc/core.py       Shard: streaming per-site engine (R1-R7, sleeping cells)
noc/pipeline.py   reader, routing, worker processes, CLI
noc/report.py     answers, incidents, planned/unplanned, JSON documents
noc/server.py     JSON API + static console
noc/bench.py      rows/second
web/index.html    the console
tests/            rule tests + independent reference implementation
tools/            console smoke test (dev only)
```
