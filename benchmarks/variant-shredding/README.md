# VARIANT shredding write benchmark

A rerunnable benchmark of Hudi's VARIANT write path, with shredding on (the default) and off. It
records a baseline that later changes to the shredding write path can be measured against.

The benchmark compares two **arms** on identical input:

| Arm | Hudi write option | Role |
|---|---|---|
| Unshredded | `hoodie.parquet.variant.write.shredding.enabled=false` | reference |
| Shredded | defaults (shredding and schema inference on) | measured, also as a ratio to unshredded |

Every run writes a JSON report (`IncrementalLoader --metrics-output-path`) and checks the VARIANT
layout of the table it wrote against its arm (`--variant-arm`), failing the run when they disagree.

## What runs

Each run loads one fixed dataset into a fresh Hudi table over `ROUNDS` commits: round 0 is a
`bulk_insert`, later rounds are `upsert`s of new and existing keys. One run therefore covers
several write paths:

| Table type | Covers |
|---|---|
| `cow` | bulk_insert, copy-on-write upsert |
| `mor_v9` | bulk_insert, merge-on-read upsert into Avro log files (table version 9), compaction |
| `mor_v10` | bulk_insert, merge-on-read upsert into native parquet log files (table version 10), compaction |

For MOR, Avro log blocks stay unshredded and shred at compaction, while native parquet logs shred
at write. Both need a run, because the cost moves between ingestion and compaction.

The matrix is table type × shape (`Stable`, `Heterogeneous`, `WideSparse`) × VARIANT payload size
(~1KB, ~10KB) × arm × `REPEATS`, plus one copy-on-write run with `MANY_PARTITIONS` partitions in
both arms, which keeps many files, and so many shredding inference buffers, open at once. With
the defaults that is 3 × 3 × 2 × 2 × 3 = 108 runs plus 6.

Everything a baseline depends on is pinned:

- **Input:** generated once per shape and payload size and never regenerated.
- **Write options:** the same for every run except the arm's shredding switch:
  - automatic cleaning off, so file counts and sizes do not depend on when the cleaner ran
  - fixed write parallelism and Spark shuffle partitions (adaptive coalescing off), so records are
    split into the same files on any cluster, each file samples the same records, and so infers
    the same layout
  - table version 9 or 10
  - no retries inside a run, so timings never include a failed attempt
- **Spark settings:** `spark.executor.metrics.pollingInterval` set, so peak executor heap is sampled.
- **Reports:** each one records the Hudi and lake-loader commits, `CLUSTER_SPEC`, the Spark and
  Hudi versions, the Spark conf, and the full generator and loader arguments.

## Steps

All settings are in [`benchmark.env`](benchmark.env). Override any of them by exporting a variable
of the same name, or point `CONFIG_FILE` at a copy. Run the scripts from the lake-loader root.

### 1. Build

Hudi from `apache/hudi` master, with the Spark 4.1 bundle (JDK 17):

```bash
mvn clean install -DskipTests -Dspark4.1 -pl packaging/hudi-spark-bundle,hudi-utilities -am
```

lake-loader, against it (JDK 17):

```bash
mvn clean package -Pspark4.1
```

The cluster needs Spark 4.1.1 on Java 17, with the same Hudi bundle on its classpath (for example
through `--jars` in `SPARK_SUBMIT_ARGS`). On Spark 3.x or 4.0, Hudi silently writes VARIANT
unshredded; the arm guard fails such runs.

### 2. Configure

Export `BENCHMARK_ROOT` once in your shell; every command below assumes it:

```bash
export BENCHMARK_ROOT=s3://<bucket>/variant-shredding-benchmark
```

Set at least:

| Variable | What |
|---|---|
| `SPARK_SUBMIT_ARGS` | master, deploy mode, executor sizes, `--jars` for the Hudi bundle |
| `HUDI_REPO`, `LAKE_LOADER_REPO` | checkouts the jars were built from; their commits go into the reports |
| `CLUSTER_SPEC` | e.g. `emr-7.x;r6i.4xlarge x10;spark 4.1.1` |
| `BENCHMARK_ROOT` | **required**: where everything goes, e.g. `s3://<bucket>/variant-shredding-benchmark`: `input/` for the datasets, `runs/<RUN_NAME>/` for each recording's tables and reports |
| `RUN_NAME` | name of this recording: `baseline` (the default) for the baseline, a new name for every later run |

### 3. Generate the fixed datasets (once)

```bash
benchmarks/variant-shredding/generate-datasets.sh
```

Rounds that already exist are skipped, so rerunning it never changes data a baseline was recorded on.

### 4. Run the matrix

```bash
benchmarks/variant-shredding/run-matrix.sh
```

Successful runs are recorded in `COMPLETED_RUNS_FILE`, kept per `RUN_NAME` under
`~/.lake-loader-benchmarks/` on the machine that runs the script, so resume from that machine. Rerunning resumes, skipping them and retrying failed ones. The script exits non-zero and lists any failed runs. A run fails when the
write fails or its arm guard fails, and it still writes its report, which says why.

To run part of the matrix, override the dimension, e.g. `TABLE_TYPES=cow SHAPES=Stable`.

### 5. Summarize

Copy the recording's reports locally, then summarize them:

```bash
benchmarks/variant-shredding/fetch-reports.sh reports/
```

```bash
benchmarks/variant-shredding/summarize.py reports/ --output-dir summary/
```

This writes `summary/summary.md` (tables), `summary.csv` and `summary.json`. For each cell and
arm it gives the median of every metric over the repeats, the spread
((max − min) / median), and the shredded/unshredded ratio. It flags:

- a cell whose layout fingerprints differ between repeats
- runs left out because they failed, failed their arm guard, or needed retries

### 6. Store the baseline

Keep `summary.json` together with the reports at the agreed location. It is what later runs are
compared with.

## Comparing a later run with the baseline

Use the same datasets and settings under a new `RUN_NAME`, so the baseline's tables, reports and
completed-run list stay untouched. Skip step 3; the datasets already exist.

```bash
RUN_NAME=after-change-1 benchmarks/variant-shredding/run-matrix.sh
```

```bash
RUN_NAME=after-change-1 benchmarks/variant-shredding/fetch-reports.sh reports-new/
```

Don't `source benchmark.env` in your own shell: it would leave `REPORT_ROOT` and friends set
there, and later commands would keep pointing at that recording.

```bash
benchmarks/variant-shredding/summarize.py reports-new/ --output-dir summary-new/ --baseline summary/summary.json
```

Each median gets a change against the baseline. Compare like for like only:

- **Same environment:** the same cluster spec, data size and matrix settings. `summary.md` lists
  the commits and cluster specs it saw.
- **Same layout:** a cell whose VARIANT layout fingerprints differ from the baseline's is flagged.
  Inference picked a different layout, so the timing change may come from that rather than from
  the write path. Report the layout change next to the timing change.

Fingerprints describe the physical parquet schema. The same logical layout can be encoded in more
than one way: an array shredded by bulk_insert and by upsert has been seen as both the 2-level
`array` and the 3-level `list`/`element` form. A changed fingerprint is a prompt to look, not
proof that inference changed.

## Expected outcomes by shape

- **Stable:** every key shreds into a typed column.
- **Heterogeneous:** each value keeps its key's type with probability `--variant-type-consistency`
  (0.5 by default). Locally, inference gave no key a typed column below about 0.999, so values land
  in per-key fallback blobs.
- **WideSparse:** inference shreds nothing; files look unshredded even in the shredded arm. The
  arm guard passes such runs with a note, since that is a valid inference result, not a broken run.

## Smoke test on one machine

`local-launcher.sh` runs the same scripts in Spark local mode, without a Spark install (JDK 17 and
the Hudi snapshot in `~/.m2` needed), with tiny settings:

```bash
LAUNCHER=benchmarks/variant-shredding/local-launcher.sh \
BENCHMARK_ROOT=/tmp/vsb COMPLETED_RUNS_FILE=/tmp/vsb/completed-runs.txt \
ROUNDS=3 RECORDS_PER_ROUND=4000,2000 PARTITIONS=2 WRITE_PARALLELISM=4 REPEATS=2 \
PAYLOAD_SIZES=1024 MANY_PARTITIONS=20 MANY_PARTITIONS_PAYLOAD_SIZE=1024 \
HUDI_REPO=../hudi LAKE_LOADER_REPO=. \
bash -c 'benchmarks/variant-shredding/generate-datasets.sh && benchmarks/variant-shredding/run-matrix.sh'
```

```bash
BENCHMARK_ROOT=/tmp/vsb benchmarks/variant-shredding/fetch-reports.sh /tmp/vsb/fetched
```

```bash
benchmarks/variant-shredding/summarize.py /tmp/vsb/fetched --output-dir /tmp/vsb/summary
```
