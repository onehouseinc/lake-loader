#!/usr/bin/env python3
"""Summarizes the run reports of the VARIANT shredding benchmark.

Reads every <experiment-id>.json report written by IncrementalLoader --metrics-output-path, groups
runs by cell (the `cell` each run recorded; see matrix.cells) and arm, and writes:

  summary.json  every number below, for tools and for later --baseline comparisons
  summary.md    tables for people: per cell and metric, the median of each arm, their spread
                across repeats, and the shredded/unshredded ratio
  summary.csv   the same rows as summary.md

It also flags a cell whose VARIANT layout fingerprints differ between repeats, and runs that
failed or whose arm guard failed; those runs are left out of the medians.

With --baseline <summary.json>, each median is compared with the baseline's. A cell whose layout
differs from the baseline's is flagged: its timing change may come from the layout change.

Usage: summarize.py <report dir> [<report dir> ...] --output-dir <dir> [--baseline <summary.json>]
"""

import argparse
import csv
import glob
import hashlib
import json
import os
import statistics
import sys

ARMS = ("Shredded", "Unshredded")

# (key, label, lower is better). Ratios and changes are reported as shredded over unshredded,
# and new over baseline.
METRICS = [
    ("bulk_insert_ms", "bulk_insert time (ms, round 0)", True),
    ("bulk_insert_records_per_sec", "bulk_insert records/sec", False),
    ("upsert_ms", "upsert time (ms, rounds 1+)", True),
    ("upsert_records_per_sec", "upsert records/sec", False),
    ("compaction_ms", "compaction time (ms, all runs)", True),
    ("table_bytes", "table bytes on storage", True),
    ("file_count", "data files", True),
    ("average_file_bytes", "average file bytes", None),
    ("peak_jvm_heap_bytes", "peak executor heap (bytes)", True),
    ("jvm_gc_ms", "GC time (ms, all phases)", True),
    ("executor_run_ms", "task run time (ms, all phases)", True),
    ("base_file_shredded_fraction", "shredded fraction, base files", None),
    ("log_file_shredded_fraction", "shredded fraction, native log files", None),
]


def load_reports(report_dirs):
    """Returns the parsed reports in the given directories, skipping files that are not reports."""
    reports = []
    for report_dir in report_dirs:
        for path in sorted(glob.glob(os.path.join(report_dir, "*.json"))):
            with open(path) as handle:
                try:
                    report = json.load(handle)
                except json.JSONDecodeError as error:
                    print(f"WARN: skipping {path}: not JSON ({error})", file=sys.stderr)
                    continue
            metadata = report.get("runMetadata") or {}
            if not all(key in metadata for key in ("table_type", "shape", "payload_size", "arm")):
                print(f"WARN: skipping {path}: no benchmark run metadata", file=sys.stderr)
                continue
            report["_path"] = path
            reports.append(report)
    return reports


def layout_signature(report):
    """Short hash of every layout fingerprint and file count in a run, by file kind and column."""
    layout = report.get("shreddingLayout")
    if not layout:
        return None
    entries = sorted(
        (kind["fileKind"], column["column"], entry["fingerprint"], entry["fileCount"])
        for kind in layout["fileKinds"]
        for column in kind["columns"]
        for entry in column["layouts"])
    return hashlib.sha256(json.dumps(entries).encode()).hexdigest()[:12]


def shredded_fraction(report, file_kind):
    """Typed bytes over all value bytes, across every VARIANT column of one kind of file."""
    layout = report.get("shreddingLayout")
    if not layout:
        return None
    typed = value = 0
    for kind in layout["fileKinds"]:
        if kind["fileKind"] != file_kind:
            continue
        for column in kind["columns"]:
            column_bytes = column["bytes"]
            typed += column_bytes["typedBytes"]
            value += (column_bytes["typedBytes"] + column_bytes["residualValueBytes"]
                      + column_bytes["fieldFallbackBytes"])
    return typed / value if value else None


def records_per_sec(rounds):
    duration_ms = sum(r["durationMs"] for r in rounds)
    return sum(r["inputRecords"] for r in rounds) * 1000.0 / duration_ms if duration_ms else None


def run_metrics(report):
    """The numbers of one run that the summary compares."""
    rounds = sorted(report.get("rounds", []), key=lambda r: r["round"])
    bulk = [r for r in rounds if r["round"] == 0]
    upserts = [r for r in rounds if r["round"] > 0]
    phases = report.get("phases", [])
    table = (report.get("table") or {}).get("total") or {}
    return {
        "bulk_insert_ms": sum(r["durationMs"] for r in bulk) if bulk else None,
        "bulk_insert_records_per_sec": records_per_sec(bulk) if bulk else None,
        "upsert_ms": sum(r["durationMs"] for r in upserts) if upserts else None,
        "upsert_records_per_sec": records_per_sec(upserts) if upserts else None,
        "compaction_ms": sum(c["durationMs"] for c in report.get("compactions", []) if c["success"]) or None,
        "table_bytes": table.get("totalBytes"),
        "file_count": table.get("fileCount"),
        "average_file_bytes": table.get("averageFileBytes"),
        "peak_jvm_heap_bytes": max((p["peakJvmHeapBytes"] for p in phases), default=None) or None,
        "jvm_gc_ms": sum(p["jvmGcTimeMs"] for p in phases) if phases else None,
        "executor_run_ms": sum(p["executorRunTimeMs"] for p in phases) if phases else None,
        "base_file_shredded_fraction": shredded_fraction(report, "BaseFile"),
        "log_file_shredded_fraction": shredded_fraction(report, "NativeLogFile"),
    }


def run_problem(report):
    """Why a run cannot be used, or None when it can."""
    if report.get("runError"):
        return f"run failed: {report['runError']}"
    retried = [r["round"] for r in report.get("rounds", []) if r.get("attempts", 1) > 1]
    if retried:
        return f"rounds {retried} needed retries, so their metrics include failed attempts"
    guard = (report.get("shreddingLayout") or {}).get("armGuard")
    if guard is None:
        return "no arm guard result (run without --variant-arm, or the layout could not be read)"
    if not guard["passed"]:
        return "arm guard failed: " + "; ".join(guard["messages"])
    return None


def distribution(values):
    """Median, min, max and spread (max - min, as a share of the median) of the non-empty values."""
    values = [v for v in values if v is not None]
    if not values:
        return None
    median = statistics.median(values)
    return {
        "n": len(values),
        "median": median,
        "min": min(values),
        "max": max(values),
        # Spread needs at least two runs; with one it says nothing about noise.
        "spread": ((max(values) - min(values)) / median if median else 0.0) if len(values) > 1 else None,
    }


# Settings a cell's runs record in their metadata, kept with the cell in the summary.
CELL_SETTINGS = ("sweep", "table_type", "shape", "payload_size", "keys", "nesting", "variant_columns",
                 "records", "partitions", "write_parallelism", "drift_keys")

# The cell setting each sweep varies, and the metrics its table lines up.
SWEEP_FACTORS = {
    "payload": "payload_size",
    "keys": "keys",
    "nesting": "nesting",
    "columns": "variant_columns",
    "scale": "records",
    "drift": "drift_keys",
    "partitions": "partitions",
}
SWEEP_METRICS = [
    ("bulk_insert_ms", "bulk_insert ms"),
    ("upsert_ms", "upsert ms"),
    ("executor_run_ms", "task run ms"),
    ("table_bytes", "table bytes"),
    ("peak_jvm_heap_bytes", "peak heap"),
]


def summarize(reports):
    cells = {}
    problems = []
    for report in reports:
        metadata = report["runMetadata"]
        cell_key = metadata.get("cell") or f"{metadata['table_type']}/{metadata['shape']}/{metadata['payload_size']}"
        arm = metadata["arm"]
        problem = run_problem(report)
        if problem:
            problems.append({"experimentId": report["experimentId"], "cell": cell_key, "arm": arm,
                             "problem": problem})
            continue
        cell = cells.setdefault(cell_key, {
            "settings": {key: metadata[key] for key in CELL_SETTINGS if key in metadata},
            "arms": {},
        })
        runs = cell["arms"].setdefault(arm, [])
        runs.append({
            "experimentId": report["experimentId"],
            "repeat": metadata.get("repeat"),
            "layoutSignature": layout_signature(report),
            "metrics": run_metrics(report),
        })

    for cell in cells.values():
        for arm, runs in cell["arms"].items():
            signatures = sorted({run["layoutSignature"] for run in runs if run["layoutSignature"]})
            cell.setdefault("layouts", {})[arm] = {
                "signatures": signatures,
                "stableAcrossRepeats": len(signatures) <= 1,
            }
            cell.setdefault("metrics", {})[arm] = {
                key: distribution([run["metrics"][key] for run in runs]) for key, _, _ in METRICS
            }
        cell["ratios"] = {}
        shredded = cell["metrics"].get("Shredded", {})
        unshredded = cell["metrics"].get("Unshredded", {})
        for key, _, _ in METRICS:
            if shredded.get(key) and unshredded.get(key) and unshredded[key]["median"]:
                cell["ratios"][key] = shredded[key]["median"] / unshredded[key]["median"]

    excluded = {problem["experimentId"] for problem in problems}
    used = [r for r in reports if r["experimentId"] not in excluded]
    environments = {
        "hudi_commit": sorted({r["runMetadata"].get("hudi_commit", "unknown") for r in used}),
        "lakeloader_commit": sorted({r["runMetadata"].get("lakeloader_commit", "unknown") for r in used}),
        "cluster_spec": sorted({r["runMetadata"].get("cluster_spec", "unknown") for r in used}),
        "spark_version": sorted({((r.get("environment") or {}).get("sparkVersion") or "unknown") for r in used}),
    }
    return {"schemaVersion": 1, "runs": len(used), "runsLeftOut": len(problems), "environment": environments,
            "cells": dict(sorted(cells.items())), "problems": problems}


def sort_value(value):
    """Orders sweep values numerically by their first number, e.g. "5000000;1000000" by 5000000.
    "-" (no drift, the base cell) sorts first."""
    if value in (None, "-"):
        return (0, float("-inf"))
    head = str(value).split(";")[0]
    try:
        return (0, float(head))
    except ValueError:
        return (1, str(value))


def sweeps(summary):
    """For each sweep, the base cell and the sweep's cells ordered by the setting the sweep varies."""
    base = [(key, cell) for key, cell in summary["cells"].items() if cell["settings"].get("sweep") == "base"]
    result = {}
    for sweep, setting in SWEEP_FACTORS.items():
        members = [(key, cell) for key, cell in summary["cells"].items() if cell["settings"].get("sweep") == sweep]
        if not members:
            continue
        rows = []
        for key, cell in sorted(base + members, key=lambda item: sort_value(item[1]["settings"].get(setting))):
            row = {"cell": key, "value": cell["settings"].get(setting)}
            for metric, _ in SWEEP_METRICS:
                unshredded = cell["metrics"].get("Unshredded", {}).get(metric)
                shredded = cell["metrics"].get("Shredded", {}).get(metric)
                row[metric] = {
                    "unshredded": unshredded["median"] if unshredded else None,
                    "shredded": shredded["median"] if shredded else None,
                    "ratio": cell["ratios"].get(metric),
                }
            fraction = cell["metrics"].get("Shredded", {}).get("base_file_shredded_fraction")
            row["shredded_fraction"] = fraction["median"] if fraction else None
            rows.append(row)
        result[sweep] = {"setting": setting, "rows": rows}
    return result


def write_sweeps(out, sweep_tables):
    """One table per sweep: each metric's shredded/unshredded ratio as the factor grows."""
    if not sweep_tables:
        return
    out.write("\n## Sweeps\n\nEach sweep changes one setting of the base cell. Columns are shredded over "
              "unshredded medians, with the shredded median in parentheses.\n")
    for sweep, table in sweep_tables.items():
        out.write(f"\n### {sweep} (varies `{table['setting']}`)\n\n")
        columns = [table["setting"], "cell"] + [label for _, label in SWEEP_METRICS] + ["shredded fraction"]
        out.write("| " + " | ".join(columns) + " |\n")
        out.write("|" + "---|" * len(columns) + "\n")
        for row in table["rows"]:
            values = [str(row["value"]), row["cell"]]
            for metric, _ in SWEEP_METRICS:
                ratio = row[metric]["ratio"]
                shredded = row[metric]["shredded"]
                values.append(f"{ratio:.2f}x ({format_number(shredded)})" if ratio else format_number(shredded))
            values.append(format_number(row["shredded_fraction"]))
            out.write("| " + " | ".join(values) + " |\n")


def compare_with_baseline(summary, baseline):
    """Median change of every metric against the baseline, and cells whose layout changed."""
    comparison = {}
    for cell_key, cell in summary["cells"].items():
        baseline_cell = baseline["cells"].get(cell_key)
        if not baseline_cell:
            continue
        for arm in cell["metrics"]:
            if arm not in baseline_cell["metrics"]:
                continue
            changes = {}
            for key, _, _ in METRICS:
                new = cell["metrics"][arm].get(key)
                old = baseline_cell["metrics"][arm].get(key)
                if new and old and old["median"]:
                    changes[key] = new["median"] / old["median"] - 1.0
            layout_matches = (cell["layouts"][arm]["signatures"]
                              == baseline_cell["layouts"][arm]["signatures"])
            comparison.setdefault(cell_key, {})[arm] = {"changes": changes, "layoutMatchesBaseline": layout_matches}
    return comparison


def format_number(value):
    if value is None:
        return ""
    if isinstance(value, float) and value < 10:
        return f"{value:.3f}"
    return f"{value:,.0f}"


def table_rows(summary, comparison):
    rows = []
    for cell_key, cell in summary["cells"].items():
        for key, label, _ in METRICS:
            shredded = cell["metrics"].get("Shredded", {}).get(key)
            unshredded = cell["metrics"].get("Unshredded", {}).get(key)
            if not shredded and not unshredded:
                continue
            row = {
                "cell": cell_key,
                "metric": label,
                "unshredded_median": unshredded["median"] if unshredded else None,
                "unshredded_spread": unshredded["spread"] if unshredded else None,
                "shredded_median": shredded["median"] if shredded else None,
                "shredded_spread": shredded["spread"] if shredded else None,
                "shredded_over_unshredded": cell["ratios"].get(key),
                "repeats": max(d["n"] for d in (shredded, unshredded) if d),
            }
            if comparison is not None:
                arms = comparison.get(cell_key, {})
                row["shredded_vs_baseline"] = arms.get("Shredded", {}).get("changes", {}).get(key)
                row["unshredded_vs_baseline"] = arms.get("Unshredded", {}).get("changes", {}).get(key)
            rows.append(row)
    return rows


def write_markdown(path, summary, rows, comparison):
    with open(path, "w") as out:
        out.write("# VARIANT shredding write benchmark\n\n")
        out.write(f"{summary['runs']} runs summarized, {summary['runsLeftOut']} left out. ")
        for key, values in summary["environment"].items():
            out.write(f"{key}: {', '.join(values)}. ")
        out.write("\n\nSpread is (max - min) / median across repeats. The ratio is shredded over unshredded.\n")
        if comparison is not None:
            out.write("Baseline columns are the change of each median against the baseline.\n")

        flagged = [(cell_key, arm)
                   for cell_key, cell in summary["cells"].items()
                   for arm, layout in cell["layouts"].items()
                   if not layout["stableAcrossRepeats"]]
        changed = [(cell_key, arm)
                   for cell_key, arms in (comparison or {}).items()
                   for arm, result in arms.items()
                   if not result["layoutMatchesBaseline"]]
        if flagged or changed or summary["problems"]:
            out.write("\n## Flags\n\n")
            for cell_key, arm in flagged:
                out.write(f"- {cell_key} {arm}: VARIANT layout differs between repeats\n")
            for cell_key, arm in changed:
                out.write(f"- {cell_key} {arm}: VARIANT layout differs from the baseline; "
                          "timing changes may come from the layout change\n")
            for problem in summary["problems"]:
                out.write(f"- {problem['experimentId']}: {problem['problem']}\n")

        columns = ["metric", "unshredded", "spread", "shredded", "spread", "ratio"]
        if comparison is not None:
            columns += ["shredded vs baseline", "unshredded vs baseline"]
        write_sweeps(out, summary.get("sweeps"))

        current_cell = None
        for row in rows:
            if row["cell"] != current_cell:
                current_cell = row["cell"]
                out.write(f"\n## {current_cell} ({row['repeats']} repeats)\n\n")
                out.write("| " + " | ".join(columns) + " |\n")
                out.write("|" + "---|" * len(columns) + "\n")
            values = [
                row["metric"],
                format_number(row["unshredded_median"]),
                f"{row['unshredded_spread']:.1%}" if row["unshredded_spread"] is not None else "",
                format_number(row["shredded_median"]),
                f"{row['shredded_spread']:.1%}" if row["shredded_spread"] is not None else "",
                f"{row['shredded_over_unshredded']:.2f}x" if row["shredded_over_unshredded"] else "",
            ]
            if comparison is not None:
                for key in ("shredded_vs_baseline", "unshredded_vs_baseline"):
                    values.append(f"{row[key]:+.1%}" if row.get(key) is not None else "")
            out.write("| " + " | ".join(values) + " |\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("report_dirs", nargs="+", help="directories holding run report JSON files")
    parser.add_argument("--output-dir", required=True, help="where summary.json, .md and .csv go")
    parser.add_argument("--baseline", help="summary.json of the baseline to compare with")
    args = parser.parse_args()

    reports = load_reports(args.report_dirs)
    if not reports:
        sys.exit("No benchmark run reports found")
    summary = summarize(reports)
    summary["sweeps"] = sweeps(summary)
    comparison = None
    if args.baseline:
        with open(args.baseline) as handle:
            comparison = compare_with_baseline(summary, json.load(handle))
        summary["baselineComparison"] = comparison

    os.makedirs(args.output_dir, exist_ok=True)
    with open(os.path.join(args.output_dir, "summary.json"), "w") as out:
        json.dump(summary, out, indent=2)
    rows = table_rows(summary, comparison)
    write_markdown(os.path.join(args.output_dir, "summary.md"), summary, rows, comparison)
    with open(os.path.join(args.output_dir, "summary.csv"), "w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0].keys()) if rows else ["cell"])
        writer.writeheader()
        writer.writerows(rows)

    print(f"Summarized {summary['runs']} runs in {len(summary['cells'])} cells; "
          f"{summary['runsLeftOut']} run(s) left out. Wrote {args.output_dir}/summary.{{json,md,csv}}")


if __name__ == "__main__":
    main()
