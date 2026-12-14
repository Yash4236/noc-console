"""Measure streaming throughput (rows/second) for different worker counts.

    python -m noc.bench --kpi data/kpi_5min.csv --workers 1 4 --repeat 3

Measures reading + routing + per-row processing + final flush, i.e. the whole streaming phase;
report building afterwards is excluded. The median of the repeats is reported.
"""
import argparse
import os
import statistics

from . import config as C
from .pipeline import read_cells, stream_file


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kpi", default="data/kpi_5min.csv")
    ap.add_argument("--cells", default="data/cells.csv")
    ap.add_argument("--workers", type=int, nargs="+", default=[1, 4])
    ap.add_argument("--repeat", type=int, default=3)
    a = ap.parse_args()
    cells = read_cells(a.cells)
    cfg = {"start": C.FEED_START}
    print(f"cpu cores visible: {os.cpu_count()}")
    print("| workers | rows | seconds (median) | rows/second (median) | runs (rows/s) |")
    print("|---|---|---|---|---|")
    for w in a.workers:
        rates, secs, rows = [], [], 0
        for _ in range(a.repeat):
            _res, rows, el = stream_file(a.kpi, cells, cfg, w)
            rates.append(rows / el)
            secs.append(el)
        print(f"| {w} | {rows:,} | {statistics.median(secs):.2f} | {statistics.median(rates):,.0f} | "
              f"{', '.join(f'{r:,.0f}' for r in rates)} |")


if __name__ == "__main__":
    main()
