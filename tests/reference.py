"""Independent, deliberately simple, in-memory re-implementation of the rules.

NOT the pipeline: it loads the whole file and is only used to cross-check the pipeline's answers.
    python tests/reference.py data/ out/summary.json
"""
import csv
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone


def T(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def main(data_dir, summary_path):
    cells = {r["cell_id"]: r for r in csv.DictReader(open(f"{data_dir}/cells.csv"))}
    best = {}
    for r in csv.DictReader(open(f"{data_dir}/kpi_5min.csv")):
        k = (r["cell_id"], r["ts"])
        if k not in best or int(r["ingest_seq"]) > int(best[k]["ingest_seq"]):
            best[k] = r
    by_cell = defaultdict(list)
    for (cid, ts), r in best.items():
        by_cell[cid].append((T(ts), r))
    total = prb_sum = prb_n = 0
    downs = defaultdict(list)
    for cid, items in by_cell.items():
        items.sort(key=lambda x: x[0])
        prev = None
        for t, r in items:
            ctr = int(r["dl_bytes_total"])
            total += 0 if prev is None else (ctr - prev if ctr >= prev else ctr)
            prev = ctr
            if r["prb_util"] != "":
                v = float(r["prb_util"])
                prb_sum += v * 100 if v <= 1.0 and cells[cid]["vendor"] == "CHARLIE" else v
                prb_n += 1
            if int(r["avail_sec"]) == 0:
                downs[cid].append(t)
    step = timedelta(minutes=5)
    per_cell_inc = []
    for cid, ts_ in downs.items():
        ts_.sort()
        s = p = ts_[0]
        n = 1
        for t in ts_[1:] + [None]:
            if t is not None and t - p == step:
                n += 1
            else:
                if n >= 2:
                    per_cell_inc.append((cells[cid]["site_id"], s, p + step))
                if t is not None:
                    s, n = t, 1
            if t is not None:
                p = t
    per_cell_inc.sort()
    merged = []
    for site, s, e in per_cell_inc:
        if merged and merged[-1][0] == site and s < merged[-1][2]:
            merged[-1][2] = max(merged[-1][2], e)
        else:
            merged.append([site, s, e])
    wins = []
    for r in csv.DictReader(open(f"{data_dir}/maintenance.csv")):
        f = lambda x: (datetime.strptime(x, "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)).replace(tzinfo=timezone.utc)
        wins.append((r["site_id"], f(r["start_ist"]), f(r["end_ist"])))
    unplanned = [m for m in merged if not any(w[0] == m[0] and w[1] <= m[1] and m[2] <= w[2] for w in wins)]
    ref = {"A1_clean_readings": len(best), "A2_total_traffic_gb": round(total / 1e9, 2),
           "A3_unplanned_incidents": len(unplanned), "A4_mean_prb_pct": round(prb_sum / prb_n, 2)}
    got = json.load(open(summary_path))["answers"]
    ok = True
    for k, v in ref.items():
        flag = "OK " if got[k] == v else "DIFF"
        ok &= got[k] == v
        print(f"{flag} {k}: pipeline={got[k]} reference={v}")
    print("sleeping (pipeline only):", got["A5_sleeping_cells"])
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data", sys.argv[2] if len(sys.argv) > 2 else "out/summary.json")
