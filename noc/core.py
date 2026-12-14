"""Streaming per-shard engine.

A Shard owns every cell of a set of sites (rows are routed by site, so the three cells of a
site always land in the same shard and incidents on one site can be merged locally).

Memory per cell is bounded: only the rows of the last ~2 hours are buffered (R2), plus a
24 h ring of "was this slot busy" for the sleeping-cell baseline, plus the output arrays
(one byte of status per interval). The input file is never held in memory.
"""
from array import array
from datetime import datetime, timezone
import math

from . import config as C

ST_MISSING, ST_OK, ST_DOWN, ST_PARTIAL, ST_QUIET, ST_DECOM, ST_PLANNED, ST_BLIP = range(8)

_slot_cache = {}


def ts_to_slot(ts):
    """'2026-12-07T00:05:00Z' -> absolute 5-minute slot number (epoch // 300). Cached: only 576 distinct strings."""
    s = _slot_cache.get(ts)
    if s is None:
        dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        s = int(dt.timestamp()) // C.STEP_SEC
        _slot_cache[ts] = s
    return s


class CellState:
    __slots__ = ("cid", "site", "vendor", "ratio", "pending", "prev_ctr",
                 "run_start", "run_last", "run_n",
                 "sr_start", "sr_last", "sr_n", "sleep_runs",
                 "nq_n", "nq_max", "ring",
                 "status", "vol", "rrc", "prb", "restarts", "rows")

    def __init__(self, cid, site, vendor, ratio):
        self.cid, self.site, self.vendor, self.ratio = cid, site, vendor, ratio
        self.pending = {}                 # slot -> row tuple (not yet final)
        self.prev_ctr = None
        self.run_start = self.run_last = None
        self.run_n = 0
        self.sr_start = self.sr_last = None
        self.sr_n = 0
        self.sleep_runs = []              # (start_slot, last_slot, n_flagged)
        self.nq_n = 0
        self.nq_max = 0
        self.ring = [None] * C.SLOTS_PER_DAY   # slot % 288 -> (slot, vol, rrc)
        self.status = bytearray()
        self.vol = array("q")
        self.rrc = array("i")
        self.prb = array("f")
        self.restarts = 0
        self.rows = 0


def _grow(cell, n):
    if len(cell.status) < n:
        extra = n - len(cell.status)
        cell.status.extend(bytes(extra))
        cell.vol.extend([0] * extra)
        cell.rrc.extend([0] * extra)
        cell.prb.extend([math.nan] * extra)


class Shard:
    def __init__(self, cells, cfg=None):
        """cells: iterable of (cell_id, site_id, vendor)."""
        cfg = cfg or {}
        self.min_run = cfg.get("incident_min", C.INCIDENT_MIN_INTERVALS)
        self.sleep_min = cfg.get("sleep_min", C.SLEEP_MIN_INTERVALS)
        self.sleep_gap = cfg.get("sleep_gap", C.SLEEP_GAP_TOLERANCE)
        ratio_vendors = set(cfg.get("ratio_vendors", C.PRB_RATIO_VENDORS))
        self.base = ts_to_slot(cfg.get("start", C.FEED_START))
        self.cells = {cid: CellState(cid, site, vendor, vendor in ratio_vendors) for cid, site, vendor in cells}
        self.max_slot = None
        self.final_below = -1             # every slot < final_below is final
        self.cell_incidents = []          # (site, cell, start_slot, last_slot)
        # counters
        self.rows_read = 0
        self.bad_rows = 0
        self.unknown_cell = 0
        self.dup_seen = 0
        self.late_violations = 0          # rows that broke R2 (arrived after their interval was final)
        self.clean = 0
        self.total_vol = 0
        self.prb_sum = 0.0
        self.prb_n = 0
        self.prb_null = 0
        self.prb_out_of_range = 0
        self.prb_raw = {}                 # vendor -> [min, max, sum, n]  (evidence for the dictionary check)
        self.drops = array("q")
        self.calls = array("q")

    # ------------------------------------------------------------------ input
    def feed(self, lines):
        for line in lines:
            self.feed_line(line)

    def feed_line(self, line):
        self._feed_line(line, advance=True)

    def feed_late(self, lines):
        """Seed supplemental rows without advancing the normal-feed watermark."""
        for line in lines:
            self._feed_line(line, advance=False)

    def _feed_line(self, line, advance):
        self.rows_read += 1
        p = line.rstrip("\r\n").split(",")
        if len(p) != 9:
            self.bad_rows += 1
            return
        try:
            seq = int(p[0])
            slot = ts_to_slot(p[1])
            ctr = int(p[3])
            rrc = int(float(p[5])) if p[5] else 0
            drops = int(p[6]) if p[6] else 0
            calls = int(p[7]) if p[7] else 0
            avail = int(p[8])
        except ValueError:
            self.bad_rows += 1
            return
        cell = self.cells.get(p[2])
        if cell is None:
            self.unknown_cell += 1
            return
        if slot < self.final_below:       # R2 says this cannot happen; count it if it does
            self.late_violations += 1
            return
        row = (seq, ctr, p[4], rrc, drops, calls, avail)
        cur = cell.pending.get(slot)
        if cur is None:
            cell.pending[slot] = row
        else:                             # R1: highest ingest_seq wins
            self.dup_seen += 1
            if seq > cur[0]:
                cell.pending[slot] = row
        if advance and (self.max_slot is None or slot > self.max_slot):
            self.max_slot = slot
            self._advance(slot - C.LATE_SLOTS)

    # -------------------------------------------------------------- finalising
    def _advance(self, below):
        """Finalise, in time order, every buffered interval older than the 2-hour lateness window."""
        if below <= self.final_below:
            return
        self.final_below = below
        for cell in self.cells.values():
            pend = cell.pending
            if not pend:
                continue
            ready = [s for s in pend if s < below]
            if ready:
                ready.sort()
                for s in ready:
                    self._finalize(cell, s, pend.pop(s))

    def flush(self):
        """End of feed: everything left is final."""
        for cell in self.cells.values():
            for s in sorted(cell.pending):
                self._finalize(cell, s, cell.pending[s])
            cell.pending.clear()
            self._close_run(cell)
            self._close_sleep(cell)
        self.cell_incidents.sort(key=lambda x: (x[0], x[2]))

    def _finalize(self, cell, slot, row):
        _seq, ctr, prb_s, rrc, drops, calls, avail = row
        self.clean += 1
        cell.rows += 1

        # R3 traffic from a running counter
        prev = cell.prev_ctr
        if prev is None:
            vol = 0                        # a cell's first reading counts as zero
        elif ctr >= prev:
            vol = ctr - prev
        else:
            vol = ctr                      # counter went down -> restart -> the reading itself is the volume
            cell.restarts += 1
        cell.prev_ctr = ctr
        self.total_vol += vol

        # R7 PRB (percentage 0..100; ratio vendors are scaled up). Empty values are left out.
        prb = math.nan
        if prb_s:
            raw = float(prb_s)
            st = self.prb_raw.get(cell.vendor)
            if st is None:
                self.prb_raw[cell.vendor] = [raw, raw, raw, 1]
            else:
                if raw < st[0]: st[0] = raw
                if raw > st[1]: st[1] = raw
                st[2] += raw; st[3] += 1
            prb = raw * 100.0 if cell.ratio else raw
            if prb < 0 or prb > 100:
                self.prb_out_of_range += 1
            self.prb_sum += prb
            self.prb_n += 1
        else:
            self.prb_null += 1

        idx = slot - self.base
        if idx >= 0:
            _grow(cell, idx + 1)
            cell.vol[idx] = vol
            cell.rrc[idx] = rrc
            cell.prb[idx] = prb
            if avail == 0:
                code = ST_DOWN
            elif avail < C.STEP_SEC:
                code = ST_PARTIAL
            else:
                code = ST_OK
            cell.status[idx] = code
            if idx >= len(self.drops):
                extra = idx + 1 - len(self.drops)
                self.drops.extend([0] * extra)
                self.calls.extend([0] * extra)
            self.drops[idx] += drops
            self.calls[idx] += calls

        # R4/R5 down runs: only avail_sec == 0 is down; a missing interval breaks a run
        if avail == 0:
            if cell.run_n and slot == cell.run_last + 1:
                cell.run_n += 1
            else:
                self._close_run(cell)
                cell.run_start = slot
                cell.run_n = 1
            cell.run_last = slot
        elif cell.run_n:
            self._close_run(cell)

        # Sleeping cell: up (avail > 0), nothing carried, but the same slot 24 h earlier was busy
        quiet = avail > 0 and vol == 0 and rrc == 0 and calls == 0
        ring_i = slot % C.SLOTS_PER_DAY
        y = cell.ring[ring_i]
        has_base = y is not None and y[0] == slot - C.SLOTS_PER_DAY
        expected = has_base and (y[1] > 0 or y[2] > 0)
        cell.ring[ring_i] = (slot, vol, rrc)
        if quiet and expected:
            if cell.sr_n and slot - cell.sr_last <= 1 + self.sleep_gap:
                cell.sr_n += 1
            else:
                self._close_sleep(cell)
                cell.sr_start = slot
                cell.sr_n = 1
            cell.sr_last = slot
        elif cell.sr_n:
            self._close_sleep(cell)
        # "normally quiet" decoys: quiet now AND quiet in the same slot yesterday -> not asleep
        if quiet and has_base and not expected:
            cell.nq_n += 1
            if cell.nq_n > cell.nq_max:
                cell.nq_max = cell.nq_n
        else:
            cell.nq_n = 0

    def _close_run(self, cell):
        if cell.run_n >= self.min_run:
            self.cell_incidents.append((cell.site, cell.cid, cell.run_start, cell.run_last))
        elif cell.run_n:
            idx = cell.run_start - self.base
            if idx >= 0:
                for i in range(idx, idx + cell.run_n):
                    cell.status[i] = ST_BLIP      # a lone red square is not an incident
        cell.run_n = 0
        cell.run_start = cell.run_last = None

    def _close_sleep(self, cell):
        if cell.sr_n >= 3:
            cell.sleep_runs.append((cell.sr_start, cell.sr_last, cell.sr_n))
        cell.sr_n = 0
        cell.sr_start = cell.sr_last = None

    # ----------------------------------------------------------------- output
    def merged_incidents(self):
        """R5: incidents of cells on the same site that overlap in time are one incident.
        Intervals are half-open [start, last+1); touching but not overlapping stays separate."""
        by_site = {}
        for site, cid, s, last in self.cell_incidents:
            by_site.setdefault(site, []).append((s, last + 1, cid))
        out = []
        for site, items in by_site.items():
            items.sort()
            cur = None
            for s, e, cid in items:
                if cur and s < cur["end"]:
                    cur["end"] = max(cur["end"], e)
                    cur["cells"].add(cid)
                else:
                    if cur:
                        out.append(cur)
                    cur = {"site": site, "start": s, "end": e, "cells": {cid}}
            if cur:
                out.append(cur)
        return out

    def result(self):
        """Everything the parent needs, as plain picklable data."""
        cells = {}
        for cid, c in self.cells.items():
            cells[cid] = {
                "status": bytes(c.status), "vol": c.vol.tobytes(), "rrc": c.rrc.tobytes(), "prb": c.prb.tobytes(),
                "restarts": c.restarts, "rows": c.rows, "sleep_runs": c.sleep_runs, "nq_max": c.nq_max,
            }
        return {
            "counters": {k: getattr(self, k) for k in (
                "rows_read", "bad_rows", "unknown_cell", "dup_seen", "late_violations", "clean",
                "total_vol", "prb_sum", "prb_n", "prb_null", "prb_out_of_range")},
            "prb_raw": self.prb_raw,
            "incidents": self.merged_incidents(),
            "cell_incidents": self.cell_incidents,
            "cells": cells,
            "drops": self.drops.tobytes(), "calls": self.calls.tobytes(),
        }
