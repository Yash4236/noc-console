"""Streaming pipeline: reads kpi_5min.csv one line at a time and fans rows out to worker processes.

    python -m noc.pipeline --kpi data/kpi_5min.csv --cells data/cells.csv \
        --maintenance data/maintenance.csv --out out --workers 4

Routing is by site (every cell of a site goes to the same worker), so incident merging
needs no coordination between workers. Queues are bounded, so a slow worker slows the
reader down instead of letting memory grow (the same behaviour you want on a live feed).
"""
import argparse
import csv
import multiprocessing as mp
import sys
import time

from . import config as C
from .core import Shard
from .report import build_outputs, print_answers

KPI_HEADER = ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util", "rrc_conn", "drop_calls",
              "call_attempts", "avail_sec"]


def read_cells(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def read_maintenance(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def assign_workers(cells, n):
    """Balanced and deterministic: sites sorted, dealt round-robin to workers."""
    sites = sorted({c["site_id"] for c in cells})
    site_w = {s: i % n for i, s in enumerate(sites)}
    return {c["cell_id"]: site_w[c["site_id"]] for c in cells}


def worker_main(idx, cell_rows, cfg, late_lines, in_q, out_q):
    shard = Shard(cell_rows, cfg)
    shard.feed_late(late_lines)
    while True:
        batch = in_q.get()
        if batch is None:
            break
        shard.feed(batch)
    shard.flush()
    out_q.put((idx, shard.result()))


def stream_file(path, cells, cfg, n_workers, batch_size=2000, progress=False, late_path=None):
    """Returns (list_of_shard_results, rows_read, elapsed_seconds)."""
    cell_w = assign_workers(cells, n_workers)
    per_worker = [[] for _ in range(n_workers)]
    for c in cells:
        per_worker[cell_w[c["cell_id"]]].append((c["cell_id"], c["site_id"], c["vendor"]))

    late_by_worker = [[] for _ in range(n_workers)]
    late_rows = 0
    if late_path:
        with open(late_path, "r", newline="") as f:
            header = f.readline().strip().split(",")
            if header != KPI_HEADER:
                raise SystemExit(f"unexpected late-feed header: {header}")
            for line in f:
                fields = line.split(",", 3)
                w = cell_w.get(fields[2], 0) if len(fields) > 2 else 0
                late_by_worker[w].append(line)
                late_rows += 1

    ctx = mp.get_context()
    in_qs = [ctx.Queue(maxsize=16) for _ in range(n_workers)]
    out_q = ctx.Queue()
    procs = [ctx.Process(target=worker_main, args=(i, per_worker[i], cfg, late_by_worker[i], in_qs[i], out_q), daemon=True)
             for i in range(n_workers)]
    for p in procs:
        p.start()

    t0 = time.perf_counter()
    rows = late_rows
    bufs = [[] for _ in range(n_workers)]
    f = sys.stdin if path == "-" else open(path, "r", newline="")
    try:
        header = f.readline().strip().split(",")
        if header != KPI_HEADER:
            raise SystemExit(f"unexpected header: {header}")
        get_w = cell_w.get
        for line in f:                      # one line at a time: the file is never loaded
            rows += 1
            w = get_w(line.split(",", 3)[2], 0)   # unknown cell ids go to worker 0, which counts them
            b = bufs[w]
            b.append(line)
            if len(b) >= batch_size:
                in_qs[w].put(b)
                bufs[w] = []
            if progress and rows % 50000 == 0:
                print(f"  ... {rows:,} rows", file=sys.stderr)
        for w in range(n_workers):
            if bufs[w]:
                in_qs[w].put(bufs[w])
            in_qs[w].put(None)
    finally:
        if f is not sys.stdin:
            f.close()

    results = [None] * n_workers
    for _ in range(n_workers):
        idx, res = out_q.get()
        results[idx] = res
    elapsed = time.perf_counter() - t0
    for p in procs:
        p.join()
    return results, rows, elapsed


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--kpi", default="data/kpi_5min.csv", help="feed file, or - for stdin")
    ap.add_argument("--late", help="supplemental late rows to apply before processing the main feed")
    ap.add_argument("--cells", default="data/cells.csv")
    ap.add_argument("--maintenance", default="data/maintenance.csv")
    ap.add_argument("--out", default="out")
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--batch", type=int, default=2000, help="lines per message to a worker")
    ap.add_argument("--start", default=C.FEED_START, help="UTC start of the feed")
    ap.add_argument("--incident-min", type=int, default=C.INCIDENT_MIN_INTERVALS, help="R5: down intervals in a row")
    ap.add_argument("--sleep-min", type=int, default=C.SLEEP_MIN_INTERVALS, help="intervals needed to call a cell asleep")
    ap.add_argument("--progress", action="store_true")
    a = ap.parse_args(argv)

    cells = read_cells(a.cells)
    maint = read_maintenance(a.maintenance)
    cfg = {"start": a.start, "incident_min": a.incident_min, "sleep_min": a.sleep_min}
    results, rows, elapsed = stream_file(a.kpi, cells, cfg, a.workers, a.batch, a.progress, late_path=a.late)
    perf = {"workers": a.workers, "rows": rows, "seconds": round(elapsed, 3), "rows_per_sec": round(rows / elapsed)}
    summary = build_outputs(results, cells, maint, cfg, perf, a.out)
    print_answers(summary)
    print(f"\nstreamed {rows:,} rows in {elapsed:.2f}s with {a.workers} worker(s): {rows / elapsed:,.0f} rows/s")
    print(f"outputs written to {a.out}/")
    return summary


if __name__ == "__main__":
    main()
