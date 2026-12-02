#!/usr/bin/env python3
"""Measure paired relaxed world runs and enforce the candidate's tail budget."""

import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path, help="baseline chunkdb_server_bench")
    parser.add_argument("after", type=Path, help="candidate chunkdb_server_bench")
    parser.add_argument("output_dir", type=Path, help="new directory for raw reports and logs")
    parser.add_argument("--runs", type=int, default=12, help="number of paired runs")
    parser.add_argument("--profile", choices=("repro", "sustained"), default="repro",
                        help="issue reproduction or sustained world traffic through a revision extension")
    parser.add_argument("--request-timing", type=int, help="sample one in N requests for diagnosis")
    args = parser.parse_args()
    if args.runs < 1 or (args.request_timing is not None and args.request_timing < 1):
        parser.error("run count and request timing interval must be positive")

    builds = {"before": args.before.resolve(strict=True), "after": args.after.resolve(strict=True)}
    args.output_dir.mkdir()
    # With the candidate's 1,048,576-token first reservation, 1.6M world
    # requests cross the extension trigger and the original ceiling.
    requests = 1600000 if args.profile == "sustained" else 200000
    workload = [
        "--server-mode", "spawn", "--port", "0", "--tests", "world", "--keyspace", "2048",
        "--clients", "16", "--server-workers", "16", "--pipeline", "1",
        "--durability-mode", "relaxed", "--requests", str(requests), "--seed", "1337",
        "--system-stats", "--report-cpu", "--output", "json",
    ]
    if args.request_timing is not None:
        workload.extend(["--request-timing", str(args.request_timing)])

    failed = False
    for run in range(1, args.runs + 1):
        order = ("before", "after") if run % 2 else ("after", "before")
        for side in order:
            stem = args.output_dir / f"{side}-{run:02d}"
            report = stem.with_suffix(".json")
            log = stem.with_suffix(".log")
            with report.open("w", encoding="utf-8") as stdout, log.open("w", encoding="utf-8") as stderr:
                result = subprocess.run([str(builds[side]), *workload], stdout=stdout, stderr=stderr, check=False)
            if result.returncode:
                print(f"{side} run {run} failed with exit {result.returncode}. See {log}", flush=True)
                failed = True
                continue
            row, = json.loads(report.read_text(encoding="utf-8"))["results"]
            if row["test"] != "world" or row["completed_requests"] != requests:
                raise ValueError(f"incomplete world result in {report}")
            maximum = row["latency_ms"]["max"]
            stats = row["system"]
            slow = stats["requests_over_100ms"]
            extensions = stats["engine_version_clock_extensions"]
            if args.profile == "sustained" and extensions < 1:
                print(f"{side} run {run} had no completed revision extension in the measured window", flush=True)
                failed = True
            over_budget = maximum > 100 or slow > 0
            failed |= side == "after" and over_budget
            print(f"{side} run {run}: {row['throughput_req_s']:.0f} req/s, "
                  f"max {maximum:.3f} ms, {slow} requests at or above 100 ms, {extensions} revision extensions"
                  f"{' (over budget)' if over_budget else ''}", flush=True)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
