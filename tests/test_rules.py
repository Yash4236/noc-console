"""Rule tests on tiny synthetic feeds. Run: python -m unittest discover -s tests -v"""
import json
import os
import tempfile
import unittest

from noc import config as C
from noc.core import Shard, ts_to_slot
from noc.report import build_outputs

T0 = "2026-12-07T00:00:00Z"


def ts(slot):
    s = ts_to_slot(T0) + slot
    from datetime import datetime, timezone
    return datetime.fromtimestamp(s * 300, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def row(seq, slot, cell, ctr=0, prb="10.0", rrc=5, drops=0, calls=3, avail=300):
    return f"{seq},{ts(slot)},{cell},{ctr},{prb},{rrc},{drops},{calls},{avail}\n"


CELLS = [("S1-1", "S1", "ALPHA"), ("S1-2", "S1", "ALPHA"), ("S1-3", "S1", "ALPHA"),
         ("S2-1", "S2", "CHARLIE"), ("S2-2", "S2", "BRAVO")]


def run(lines, cells=CELLS):
    sh = Shard(cells)
    sh.feed(lines)
    sh.flush()
    return sh


def meta():
    return [{"cell_id": c, "site_id": s, "cluster": "CL-01", "vendor": v, "band_mhz": "700", "status": "active",
             "decommissioned_at": ""} for c, s, v in CELLS]


class TestRules(unittest.TestCase):
    def test_r1_duplicate_highest_seq_wins(self):
        sh = run([row(1, 0, "S1-1", 100), row(3, 0, "S1-1", 900), row(2, 0, "S1-1", 500), row(4, 1, "S1-1", 1000)])
        self.assertEqual(sh.clean, 2)
        self.assertEqual(sh.dup_seen, 2)
        self.assertEqual(sh.total_vol, 100)       # 1000 - 900: the ingest_seq 3 reading won

    def test_r3_first_reading_zero_increase_and_restart(self):
        sh = run([row(1, 0, "S1-1", 1000), row(2, 1, "S1-1", 1500), row(3, 2, "S1-1", 200), row(4, 3, "S1-1", 260)])
        # first = 0, +500, restart -> 200, +60
        self.assertEqual(sh.total_vol, 500 + 200 + 60)
        self.assertEqual(sh.cells["S1-1"].restarts, 1)

    def test_r3_time_order_not_arrival_order(self):
        # slot 1 arrives before slot 0 (late row); the diff must still be slot1 - slot0
        sh = run([row(1, 1, "S1-1", 700), row(2, 0, "S1-1", 400), row(3, 2, "S1-1", 800)])
        self.assertEqual(sh.total_vol, 300 + 100)

    def test_r3_gap_uses_previous_reading_in_time_order(self):
        sh = run([row(1, 0, "S1-1", 100), row(2, 5, "S1-1", 600)])
        self.assertEqual(sh.total_vol, 500)

    def test_r4_missing_row_is_not_down_and_breaks_a_run(self):
        sh = run([row(1, 0, "S1-1", avail=0), row(2, 2, "S1-1", avail=0)])     # slot 1 missing
        self.assertEqual(sh.merged_incidents(), [])

    def test_r5_two_in_a_row_is_an_incident_one_is_not(self):
        sh = run([row(1, 0, "S1-1", avail=0), row(2, 1, "S1-1", avail=0), row(3, 2, "S1-1"),
                  row(4, 5, "S1-2", avail=0), row(5, 6, "S1-2")])
        inc = sh.merged_incidents()
        self.assertEqual(len(inc), 1)
        self.assertEqual((inc[0]["start"] - ts_to_slot(T0), inc[0]["end"] - ts_to_slot(T0)), (0, 2))

    def test_r5_overlapping_cells_on_one_site_merge_other_sites_do_not(self):
        lines = [row(1, 0, "S1-1", avail=0), row(2, 1, "S1-1", avail=0),
                 row(3, 1, "S1-2", avail=0), row(4, 2, "S1-2", avail=0), row(5, 3, "S1-2", avail=0),
                 row(6, 0, "S2-1", avail=0), row(7, 1, "S2-1", avail=0)]
        inc = run(lines).merged_incidents()
        self.assertEqual(sorted((i["site"], len(i["cells"])) for i in inc), [("S1", 2), ("S2", 1)])

    def test_r7_prb_ratio_vendor_scaled_empty_ignored(self):
        sh = run([row(1, 0, "S2-1", prb="0.50"), row(2, 1, "S2-1", prb=""), row(3, 0, "S2-2", prb="30.0")])
        self.assertEqual(sh.prb_n, 2)
        self.assertAlmostEqual(sh.prb_sum / sh.prb_n, (50.0 + 30.0) / 2)
        self.assertEqual(sh.prb_null, 1)

    def test_late_row_after_final_is_counted_not_applied(self):
        lines = [row(1, 0, "S1-1", 10), row(2, 40, "S1-1", 20), row(3, 1, "S1-1", 15)]  # slot 1 arrives 40 slots late
        sh = run(lines)
        self.assertEqual(sh.late_violations, 1)

    def test_seeded_late_row_uses_r1_without_advancing_watermark(self):
        sh = Shard(CELLS)
        sh.feed_late([row(3, 0, "S1-1", 900)])
        sh.feed([row(1, 0, "S1-1", 800), row(2, 1, "S1-1", 1000), row(4, 30, "S1-1", 1200)])
        sh.flush()
        self.assertEqual(sh.clean, 3)
        self.assertEqual(sh.dup_seen, 1)
        self.assertEqual(sh.late_violations, 0)
        self.assertEqual(sh.total_vol, 300)

    def test_r5_incident_threshold_can_be_raised_to_three(self):
        two_down = Shard(CELLS, {"incident_min": 3})
        two_down.feed([row(1, 0, "S1-1", avail=0), row(2, 1, "S1-1", avail=0)])
        two_down.flush()
        self.assertEqual(two_down.merged_incidents(), [])

        three_down = Shard(CELLS, {"incident_min": 3})
        three_down.feed([row(1, 0, "S1-1", avail=0), row(2, 1, "S1-1", avail=0),
                         row(3, 2, "S1-1", avail=0)])
        three_down.flush()
        self.assertEqual(len(three_down.merged_incidents()), 1)

    def test_r6_planned_only_when_fully_inside_window(self):
        from datetime import datetime, timedelta
        def ist_of(slot):
            t = datetime.strptime(ts(slot), "%Y-%m-%dT%H:%M:%SZ") + timedelta(minutes=330)
            return t.strftime("%Y-%m-%d %H:%M")
        lines = []
        seq = 1
        for slot in range(0, 30):
            for cid, _, _ in CELLS:
                down = (cid in ("S1-1", "S1-2") and 4 <= slot <= 7) or (cid == "S2-1" and 10 <= slot <= 13)
                lines.append(row(seq, slot, cid, ctr=slot * 10, avail=0 if down else 300)); seq += 1
        # S1 window covers slots 3..9 (incident 4..8 inside -> planned); S2 window covers 10..12 only (incident 10..14 sticks out)
        maint = [{"ticket": "T1", "site_id": "S1", "activity": "x", "start_ist": ist_of(3), "end_ist": ist_of(9)},
                 {"ticket": "T2", "site_id": "S2", "activity": "y", "start_ist": ist_of(10), "end_ist": ist_of(13)}]
        sh = run(lines)
        with tempfile.TemporaryDirectory() as d:
            s = build_outputs([sh.result()], meta(), maint, {}, {"workers": 1}, d)
            with open(os.path.join(d, "incidents.json")) as fh:
                inc = json.load(fh)
            self.assertEqual(inc["handover_ref"], "NOC-9773")
            by_site = {i["site"]: i for i in inc["incidents"]}
        self.assertTrue(by_site["S1"]["planned"])
        self.assertFalse(by_site["S2"]["planned"])
        self.assertEqual(s["answers"]["A3_unplanned_incidents"], 1)

    def test_sleeping_cell_vs_normally_quiet_cell(self):
        lines = []
        seq = 1
        for slot in range(576):
            day2 = slot >= 288
            sod = slot % 288
            for cid, _, _ in CELLS[:3]:
                busy = True
                if cid == "S1-1" and day2 and 100 <= sod < 130:      # goes silent while "available"
                    busy = False
                if cid == "S1-2" and 0 <= sod < 60:                  # quiet at this time every day -> normal
                    busy = False
                lines.append(row(seq, slot, cid, ctr=slot * 1000 + (0 if busy else 0), rrc=4 if busy else 0,
                                 calls=2 if busy else 0))
                seq += 1
        # make the counter actually stand still while quiet
        fixed = []
        ctr = {c: 0 for c, _, _ in CELLS}
        for ln in lines:
            p = ln.strip().split(",")
            if int(p[5]) > 0:
                ctr[p[2]] += 1000
            p[3] = str(ctr[p[2]])
            fixed.append(",".join(p) + "\n")
        sh = run(fixed)
        runs = [(c, [r for r in st.sleep_runs if r[2] >= 12]) for c, st in sh.cells.items()]
        flagged = [c for c, r in runs if r]
        self.assertEqual(flagged, ["S1-1"])
        self.assertGreaterEqual(sh.cells["S1-2"].nq_max, 12)


if __name__ == "__main__":
    unittest.main()
