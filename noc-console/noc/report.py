"""Turns the shard results into the answers and the JSON documents the console reads.

Every JSON document carries the top-level field "handover_ref" (see config.HANDOVER_REF).
"""
import json
import os
from array import array
from datetime import datetime, timedelta, timezone

from . import config as C
from .core import (ST_MISSING, ST_OK, ST_DOWN, ST_PARTIAL, ST_QUIET, ST_DECOM, ST_PLANNED, ST_BLIP,
                   ts_to_slot)

LAST_NIGHT_HOURS = 12     # "last night" = the final 12 hours of the feed (17:30-05:30 IST)


def iso(sec):
    return datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ist(sec):
    return (datetime.fromtimestamp(sec, timezone.utc) + timedelta(minutes=C.IST_OFFSET_MIN)).strftime("%Y-%m-%d %H:%M")


def ist_to_epoch(text):
    dt = datetime.strptime(text.strip(), "%Y-%m-%d %H:%M")
    return int((dt - timedelta(minutes=C.IST_OFFSET_MIN)).replace(tzinfo=timezone.utc).timestamp())


def _arr(code, raw):
    a = array(code)
    a.frombytes(raw)
    return a


def write_json(path, doc):
    doc = dict(doc)
    doc = {"handover_ref": C.HANDOVER_REF, **{k: v for k, v in doc.items() if k != "handover_ref"}}
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(doc, f, separators=(",", ":"))
    os.replace(tmp, path)


def build_outputs(results, cells, maint, cfg, perf, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    meta = {c["cell_id"]: c for c in cells}
    base = ts_to_slot(cfg.get("start", C.FEED_START))
    sleep_min = cfg.get("sleep_min", C.SLEEP_MIN_INTERVALS)

    # ---- merge counters -------------------------------------------------------------
    cnt = {}
    prb_raw = {}
    cell_res = {}
    incidents_raw = []
    cell_incidents = []
    for r in results:
        for k, v in r["counters"].items():
            cnt[k] = cnt.get(k, 0) + v
        for vendor, st in r["prb_raw"].items():
            m = prb_raw.setdefault(vendor, [st[0], st[1], 0.0, 0])
            m[0] = min(m[0], st[0]); m[1] = max(m[1], st[1]); m[2] += st[2]; m[3] += st[3]
        cell_res.update(r["cells"])
        incidents_raw.extend(r["incidents"])
        cell_incidents.extend(r["cell_incidents"])

    n = max((len(v["status"]) for v in cell_res.values()), default=0)
    drops = [0] * n
    calls = [0] * n
    for r in results:
        d = _arr("q", r["drops"]); c = _arr("q", r["calls"])
        for i in range(len(d)):
            drops[i] += d[i]; calls[i] += c[i]

    order = sorted(meta, key=lambda cid: (meta[cid]["cluster"], meta[cid]["site_id"], cid))
    status = {}
    vol = {}
    rrc = {}
    prb = {}
    for cid in order:
        r = cell_res[cid]
        s = bytearray(r["status"]); s.extend(bytes(n - len(s)))
        status[cid] = s
        v = _arr("q", r["vol"]); v.extend([0] * (n - len(v))); vol[cid] = v
        x = _arr("i", r["rrc"]); x.extend([0] * (n - len(x))); rrc[cid] = x
        p = _arr("f", r["prb"]); p.extend([float("nan")] * (n - len(p))); prb[cid] = p

    # ---- decommissioned cells: silence after the date is expected, not a fault -------
    for cid, m in meta.items():
        if m.get("decommissioned_at"):
            first = ts_to_slot(m["decommissioned_at"]) - base
            for i in range(max(first, 0), n):
                if status[cid][i] == ST_MISSING:
                    status[cid][i] = ST_DECOM

    # ---- incidents: R5 merge (done per site in the shard) + R6 planned/unplanned -----
    windows = []
    for w in maint:
        windows.append({"ticket": w["ticket"], "site": w["site_id"], "activity": w["activity"],
                        "start": ist_to_epoch(w["start_ist"]), "end": ist_to_epoch(w["end_ist"]),
                        "start_ist": w["start_ist"], "end_ist": w["end_ist"]})
    feed_end = (base + n) * C.STEP_SEC
    incidents = []
    for inc in sorted(incidents_raw, key=lambda x: (x["start"], x["site"])):
        s_sec, e_sec = inc["start"] * C.STEP_SEC, inc["end"] * C.STEP_SEC
        win = next((w for w in windows if w["site"] == inc["site"] and w["start"] <= s_sec and e_sec <= w["end"]), None)
        cells_l = sorted(inc["cells"])
        incidents.append({
            "site": inc["site"], "cluster": meta[cells_l[0]]["cluster"], "cells": cells_l, "n_cells": len(cells_l),
            "vendors": sorted({meta[c]["vendor"] for c in cells_l}),
            "start_utc": iso(s_sec), "end_utc": iso(e_sec), "start_ist": ist(s_sec), "end_ist": ist(e_sec),
            "duration_min": (e_sec - s_sec) // 60,
            "planned": win is not None,
            "ticket": win["ticket"] if win else None, "activity": win["activity"] if win else None,
            "last_night": e_sec > feed_end - LAST_NIGHT_HOURS * 3600,
            "_s": inc["start"] - base, "_e": inc["end"] - base,
        })
    for i, inc in enumerate(incidents, 1):
        inc["id"] = f"INC-{i:03d}"
        for cid in inc["cells"]:
            for k in range(inc["_s"], min(inc["_e"], n)):
                if status[cid][k] == ST_DOWN and inc["planned"]:
                    status[cid][k] = ST_PLANNED
    # approved windows where no outage was seen ("approved does not mean the work happened")
    no_work = []
    for w in windows:
        hit = [i for i in incidents if i["site"] == w["site"]
               and ts_to_slot(i["start_utc"]) * C.STEP_SEC < w["end"] and ts_to_slot(i["end_utc"]) * C.STEP_SEC > w["start"]]
        w2 = {k: w[k] for k in ("ticket", "site", "activity", "start_ist", "end_ist")}
        w2["outage_seen"] = bool(hit)
        if not hit:
            no_work.append(w2)
    windows_out = [{k: w[k] for k in ("ticket", "site", "activity", "start_ist", "end_ist")} for w in windows]

    # ---- sleeping cells --------------------------------------------------------------
    suspects = []
    day = C.SLOTS_PER_DAY
    for cid in order:
        runs = [r for r in cell_res[cid]["sleep_runs"] if r[2] >= sleep_min]
        if not runs:
            continue
        rs, re_ = min(r[0] for r in runs) - base, max(r[1] for r in runs) - base
        flagged = sum(r[2] for r in runs)
        for r in runs:
            for k in range(r[0] - base, r[1] - base + 1):
                if status[cid][k] in (ST_OK, ST_PARTIAL):
                    status[cid][k] = ST_QUIET
        span = range(rs, re_ + 1)
        y_idx = [k - day for k in span if 0 <= k - day < n]
        def mean(a, idx):
            vals = [a[i] for i in idx if a[i] == a[i]]
            return sum(vals) / len(vals) if vals else None
        up = sum(1 for k in span if status[cid][k] in (ST_OK, ST_PARTIAL, ST_QUIET))
        seen = sum(1 for k in span if status[cid][k] != ST_MISSING)
        d2 = [i for i in range(day, min(2 * day, n))]
        suspects.append({
            "cell_id": cid, "site": meta[cid]["site_id"], "cluster": meta[cid]["cluster"],
            "vendor": meta[cid]["vendor"], "band_mhz": meta[cid]["band_mhz"],
            "quiet_from_utc": iso((base + rs) * C.STEP_SEC), "quiet_to_utc": iso((base + re_ + 1) * C.STEP_SEC),
            "quiet_from_ist": ist((base + rs) * C.STEP_SEC), "quiet_to_ist": ist((base + re_ + 1) * C.STEP_SEC),
            "flagged_intervals": flagged, "span_intervals": re_ - rs + 1, "hours": round((re_ - rs + 1) * 5 / 60, 2),
            "available_pct_in_window": round(100.0 * up / seen, 1) if seen else None,
            "evidence": {
                "traffic_mb_per_interval_yesterday": round(mean(vol[cid], y_idx) / 1e6, 1) if y_idx else None,
                "traffic_mb_per_interval_today": round(mean(vol[cid], span) / 1e6, 1),
                "connected_users_yesterday": round(mean(rrc[cid], y_idx), 1) if y_idx else None,
                "connected_users_today": round(mean(rrc[cid], span), 1),
                "prb_pct_yesterday": round(mean(prb[cid], y_idx), 1) if y_idx else None,
                "prb_pct_today": round(mean(prb[cid], span), 1),
            },
            "series": {   # day 1 vs day 2 per interval, MB, for the console chart
                "day1_mb": [round(vol[cid][i] / 1e6, 1) for i in range(0, min(day, n))],
                "day2_mb": [round(vol[cid][i] / 1e6, 1) for i in d2],
                "window": [rs - day, re_ - day],
            },
        })
    normally_quiet = sum(1 for cid in order if cell_res[cid]["nq_max"] >= sleep_min)

    # ---- network time series ---------------------------------------------------------
    gb = []
    down_cells = []
    missing_cells = []
    for k in range(n):
        gb.append(round(sum(vol[c][k] for c in order) / C.BYTES_PER_GB, 3))
        st = [status[c][k] for c in order]
        down_cells.append(sum(1 for x in st if x in (ST_DOWN, ST_PLANNED, ST_BLIP)))
        missing_cells.append(sum(1 for x in st if x == ST_MISSING))
    drop_rate = [round(100.0 * drops[k] / calls[k], 3) if calls[k] else 0 for k in range(n)]

    # ---- answers ---------------------------------------------------------------------
    unplanned = [i for i in incidents if not i["planned"]]
    answers = {
        "A1_clean_readings": cnt["clean"],
        "A2_total_traffic_gb": round(cnt["total_vol"] / C.BYTES_PER_GB, 2),
        "A3_unplanned_incidents": len(unplanned),
        "A4_mean_prb_pct": round(cnt["prb_sum"] / cnt["prb_n"], 2),
        "A5_sleeping_cells": [s["cell_id"] for s in suspects],
    }
    restarts = sum(r["restarts"] for r in cell_res.values())
    summary = {
        "answers": answers,
        "feed": {"start_utc": iso(base * C.STEP_SEC), "end_utc": iso((base + n) * C.STEP_SEC), "intervals": n,
                 "cells": len(meta), "expected_readings": len(meta) * n},
        "counts": {
            "rows_read": cnt["rows_read"], "duplicate_rows_collapsed": cnt["rows_read"] - cnt["clean"] - cnt["bad_rows"] - cnt["unknown_cell"] - cnt["late_violations"],
            "clean_readings": cnt["clean"], "missing_readings": len(meta) * n - cnt["clean"],
            "bad_rows": cnt["bad_rows"], "unknown_cell_rows": cnt["unknown_cell"],
            "late_rule_violations": cnt["late_violations"], "counter_restarts": restarts,
            "prb_empty": cnt["prb_null"], "prb_out_of_range": cnt["prb_out_of_range"],
            "incidents_total": len(incidents), "incidents_planned": len(incidents) - len(unplanned),
            "incidents_unplanned": len(unplanned),
            "single_interval_down_blips": sum(s.count(ST_BLIP) for s in status.values()),
            "sleeping_cells": len(suspects), "normally_quiet_cells_not_flagged": normally_quiet,
            "approved_windows_without_outage": len(no_work),
        },
        "prb_scale_check": {v: {"raw_min": round(s[0], 4), "raw_max": round(s[1], 4), "raw_mean": round(s[2] / s[3], 4)}
                            for v, s in sorted(prb_raw.items())},
        "prb_ratio_vendors_applied": list(cfg.get("ratio_vendors", C.PRB_RATIO_VENDORS)),
        "perf": perf,
        "last_night": {"hours": LAST_NIGHT_HOURS, "from_ist": ist(feed_end - LAST_NIGHT_HOURS * 3600), "to_ist": ist(feed_end)},
        "config": {"incident_min_intervals": cfg.get("incident_min", C.INCIDENT_MIN_INTERVALS),
                   "sleep_min_intervals": sleep_min},
    }

    # ---- heatmap ---------------------------------------------------------------------
    heat = {
        "start_utc": iso(base * C.STEP_SEC), "step_sec": C.STEP_SEC, "intervals": n, "ist_offset_min": C.IST_OFFSET_MIN,
        "legend": {"0": "no row", "1": "ok", "2": "down (unplanned)", "3": "partly available", "4": "sleeping suspect",
                   "5": "decommissioned", "6": "down (planned)", "7": "single red square"},
        "cells": [{"id": cid, "site": meta[cid]["site_id"], "cluster": meta[cid]["cluster"], "vendor": meta[cid]["vendor"],
                   "band": meta[cid]["band_mhz"],
                   "s": "".join(map(str, status[cid]))} for cid in order],
    }
    ts_doc = {"start_utc": iso(base * C.STEP_SEC), "step_sec": C.STEP_SEC, "traffic_gb": gb, "down_cells": down_cells,
              "missing_cells": missing_cells, "drop_call_rate_pct": drop_rate}

    for inc in incidents:
        inc.pop("_s"); inc.pop("_e")
    write_json(os.path.join(out_dir, "summary.json"), summary)
    write_json(os.path.join(out_dir, "incidents.json"), {"incidents": incidents, "maintenance_windows": windows_out,
                                                         "approved_windows_without_outage": no_work})
    write_json(os.path.join(out_dir, "sleeping.json"), {"suspects": suspects, "method": SLEEP_METHOD,
                                                       "normally_quiet_cells_not_flagged": normally_quiet})
    write_json(os.path.join(out_dir, "heatmap.json"), heat)
    write_json(os.path.join(out_dir, "timeseries.json"), ts_doc)
    return summary


SLEEP_METHOD = ("A cell is a suspect when, for at least {min} intervals in one stretch, it reports avail_sec > 0 "
                "(it says it is on), carried 0 bytes, had 0 connected users and 0 call attempts, while the same "
                "5-minute slot 24 hours earlier was busy. A cell that was equally quiet at the same time the day "
                "before is normal (night-time quiet), not asleep. Cells that are down, missing or decommissioned "
                "are never suspects.")


def print_answers(summary):
    a = summary["answers"]
    print("\n==== ANSWERS (before the change request) ====")
    print(f"A1 clean readings        : {a['A1_clean_readings']:,}")
    print(f"A2 total traffic (GB)    : {a['A2_total_traffic_gb']:,.2f}")
    print(f"A3 unplanned incidents   : {a['A3_unplanned_incidents']}")
    print(f"A4 mean PRB (%)          : {a['A4_mean_prb_pct']:.2f}")
    print(f"A5 sleeping cells        : {', '.join(a['A5_sleeping_cells'])}")
    c = summary["counts"]
    print(f"\n(duplicates collapsed {c['duplicate_rows_collapsed']:,}; late-rule violations {c['late_rule_violations']}; "
          f"bad rows {c['bad_rows']}; counter restarts {c['counter_restarts']}; empty PRB {c['prb_empty']:,})")
