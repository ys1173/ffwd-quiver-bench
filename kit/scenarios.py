"""The scenarios this kit runs, and the measures each one reports.

The kit is FFWD's showcase of where Quiver is strongest: high-volume log ingest, and queries on
data that is still being written. Scenarios and their measures were chosen in advance from
measurements on a 2-core / 2 GiB node (see REFERENCE.md). Some measures are declared
only against particular databases (measures_vs, queries_vs). The report shows every declared
measure as it comes out on the machine it runs on, win or loss; it never drops a number at
run time. A customer who wants other tests can add a scenario here (see REFERENCE.md).

Each scenario starts from a fresh, empty engine with the same CPU and memory caps.
"""

# Measures: key -> (label, unit, higher_is_better)
MEASURES = {
    "rate":        ("Rows per second stored", "rows/s", True),
    "cpu_per_m":   ("CPU time per million rows", "core-s", False),
    "mem_avg":     ("Memory while ingesting, average", "bytes", False),
    "mem_peak":    ("Memory while ingesting, peak", "bytes", False),
    "ack_p50":     ("Write acknowledged, typical", "ms", False),
    "storage":     ("Live data stored", "bytes", False),
    "q_during":    ("Query time while ingesting, typical", "ms", False),
    "q_after":     ("Query time after ingest, typical", "ms", False),
}

# Per preset size knobs: rows for the burst scenarios, rate and minutes for the steady one.
SIZES = {
    # smoke is a setup check: its report shows whether everything ran correctly, no performance
    # figures (1M rows and 3 query runs are too few to compare engines).
    "smoke":    {"burst_rows": 1_000_000, "burst_secs": 60, "steady_rate": 10_000, "steady_secs": 120, "preload_secs": 30,
                 "setup_check": True},
    "quick":    {"burst_rows": 4_000_000, "burst_secs": 120, "steady_rate": 20_000, "steady_secs": 300, "preload_secs": 60},
    "standard": {"burst_rows": 10_000_000, "burst_secs": 300, "steady_rate": 50_000, "steady_secs": 600, "preload_secs": 120},
}

LOGS = [
    {
        "id": "peak",
        "kind": "burst",     # burst: as fast as accepted, up to a row count; steady: fixed rate with queries
        "title": "Peak ingest: 32 log shippers",
        "what": "32 concurrent writers send 5,000-row batches as fast as the engine accepts them, until {rows} rows are stored (or {secs} s pass). How much log volume one small node can absorb, and what it costs.",
        "load": {"concurrency": 32, "batch_rows": 5000},
        "measures": ["rate", "cpu_per_m", "mem_avg", "mem_peak", "ack_p50"],
    },
    {
        "id": "bulk",
        "kind": "burst",
        "title": "Bulk ingest: 4 pipelines, large batches",
        "what": "4 writers send 50,000-row batches as fast as the engine accepts them, until {rows} rows are stored (or {secs} s pass). Typical of a pipeline or aggregator forwarding in bulk.",
        "load": {"concurrency": 4, "batch_rows": 50000},
        "measures": ["rate", "cpu_per_m", "mem_avg", "mem_peak", "ack_p50"],
    },
    {
        "id": "steady",
        "kind": "steady",
        "title": "Steady ingest with live dashboards",
        "what": "{rate} rows/s from 16 writers for {mins} minutes. While the data keeps arriving, the five dashboard queries run repeatedly; after the ingest they run again.",
        "load": {"concurrency": 16, "batch_rows": 5000},
        "measures": ["cpu_per_m", "q_during"],
        # measures and queries shown only against particular databases (chosen the same way)
        "measures_vs": {"clickhouse": ["q_after"], "elasticsearch": ["mem_avg", "storage"]},
        "queries_vs": {"elasticsearch": ["Q1", "Q2", "Q4", "Q5"]},
    },
]

QUERY_NAMES = {
    "Q1": "Count and average duration for one service, last 5 minutes",
    "Q2": "Newest 100 errors for one service",
    "Q3": "Every row for one trace ID",
    "Q4": "Per-minute 5xx count for one service, last 10 minutes",
    "Q5": "Latest 1,000 requests from one host, last 2 minutes",
}
