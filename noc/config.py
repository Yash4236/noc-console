"""All tunable constants live here so a change request is a one-line edit.

Every value can also be overridden from the command line (see pipeline.py).
"""

HANDOVER_REF = "NOC-9773"        # must appear at the top level of every JSON document the API returns

STEP_SEC = 300                    # one interval = 5 minutes
SLOTS_PER_DAY = 288
LATE_SLOTS = 24                   # R2: a row arrives at most 2 hours (24 intervals) after its interval
BYTES_PER_GB = 1_000_000_000      # R3: 1 GB = 1,000,000,000 bytes
IST_OFFSET_MIN = 330              # maintenance.csv is in India time (UTC+05:30)

FEED_START = "2026-12-07T00:00:00Z"

# R5: how many down intervals in a row make an incident
INCIDENT_MIN_INTERVALS = 2

# Data dictionary says BRAVO sends a 0..1 ratio. The DATA says CHARLIE does (see README).
PRB_RATIO_VENDORS = ("CHARLIE",)

# Sleeping-cell method (see README): "available + nothing carried while yesterday's same slot was busy"
SLEEP_MIN_INTERVALS = 12          # at least 1 hour of such intervals in one run
SLEEP_GAP_TOLERANCE = 2           # missing rows we may bridge inside a run (a missing row is not evidence either way)
