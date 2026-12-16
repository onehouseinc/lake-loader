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

**Write-only.** This measures what shredding costs when writing, not what it buys: the payoff is
on reads that project individual VARIANT fields (e.g. `variant_get(v, '$.k1', 'long')`), which
read one typed column instead of every row's whole value. A write slowdown in these results has to
be weighed against a read benchmark run on the finished tables, which this runbook does not include.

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

The matrix is a list of cells in [`matrix.cells`](matrix.cells), each run in both arms,
`REPEATS` times. Rather than the full cross product of every setting, it varies one factor at a
time from a single base cell (COW, Stable, ~1KB payload, 8 keys, flat, 2 VARIANT columns):

| Sweep | Varies | Cells beyond the base cell |
|---|---|---|
| core | table type × shape | COW, MOR v9 and MOR v10, each with Stable, Heterogeneous and WideSparse |
| payload | bytes per VARIANT value | ~10KB |
| keys | keys per object | 64, 128, 160, 256: on both sides of Spark 4.1's 300 shredded fields per file |
| nesting | object nesting depth | 3 |
| columns | VARIANT columns per record | 1, 8 |
| scale | rows per file | 5× the records in 5× fewer files, about 125K rows each |
| drift | keys added in later rounds | 8 keys in round 0, 16 in later rounds |
| partitions | open files at once | 200 partitions |

That is 20 cells, so 20 × 2 arms × 3 repeats = 120 runs with the defaults. The summary lines each
sweep up against the base cell, so it shows whether shredding's cost grows linearly with the factor
or changes shape somewhere, such as past the shredded-field cap.

**The data is synthetic.** String values are random and unique (drawn from 88 characters), so the
large-payload cells are mostly incompressible strings, and no cell has number-heavy JSON or
repeated values. Real JSON (enums, status codes, metrics) dictionary-encodes and compresses well
once shredded, so table size and write I/O here likely understate shredding's benefit.

Everything a baseline depends on is pinned:

- **Input:** generated once per distinct set of data settings among the cells, and never
  regenerated. Cells with the same data settings share a dataset.
- **Write options:** the same for every run except the arm's shredding switch:
  - automatic cleaning off, so file counts and sizes do not depend on when the cleaner ran
  - fixed write parallelism, Spark shuffle partitions (adaptive coalescing off) and input splits, so
    records are split into the same files on any cluster, each file samples the same records, and so
    infers the same layout
  - table version 9 or 10
  - no retries inside a run, so timings never include a failed attempt
- **Run order:** both arms of a cell run back to back, and the arm that goes first alternates between
  cells and repeats, so neither always gets the warmer cluster.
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

To run part of the matrix, name cells or sweeps, e.g. `CELLS="base drift"` or `SWEEPS="core keys"`
(selecting sweeps always keeps the base cell, since every sweep is read against it).
Start with the smallest cells and check the reports before running the rest.

### 5. Summarize

Copy the recording's reports locally, then summarize them:

```bash
benchmarks/variant-shredding/fetch-reports.sh reports/
```

```bash
benchmarks/variant-shredding/summarize.py reports/ --output-dir summary/
```

This writes `summary/summary.md` (tables), `summary.csv` and `summary.json`. It has one table per
sweep, lining its cells up against the base cell, then for each cell and arm it gives the median of every metric over the repeats, the spread
((max − min) / median), and the shredded/unshredded ratio. It flags:

- a cell whose layout fingerprints differ between repeats
- runs left out because they failed, failed their arm guard, or needed retries

### 6. Store the baseline

Keep `summary.json` together with the reports at the agreed location. It is what later runs are
compared with.

## Running on Kubernetes

`eks-launcher.sh` runs every step as a `SparkApplication` of the
[Spark operator](https://github.com/kubeflow/spark-operator) instead of through `spark-submit`. It
uses the public Spark image: an init container copies the jars from S3 into each pod, so there is no
image to build. It needs:

- the Spark operator on the cluster, watching `EKS_NAMESPACE`, with its webhook enabled (it adds the
  init container and the jars volume to the pods)
- a service account that may create executor pods, read the jars, and read and write
  `BENCHMARK_ROOT`, through an IAM role for service accounts (IRSA)
- `kubectl`, pointed at the cluster by `KUBECONFIG`, and `jq` on the machine that runs the scripts
- four jars in S3: lake-loader first, then the Hudi Spark 4.1 bundle, and the `hadoop-aws` and AWS SDK
  bundle versions that match the Hadoop version Spark ships with

```bash
export LAUNCHER=benchmarks/variant-shredding/eks-launcher.sh
export BENCHMARK_ROOT=s3a://<bucket>/variant-shredding-benchmark
export EKS_AWS_REGION=<region> EKS_NAMESPACE=<namespace> EKS_SERVICE_ACCOUNT=<service account>
export EKS_JAR_URIS="s3://<bucket>/jars/lake-loader-0.2.jar s3://<bucket>/jars/<hudi bundle>.jar s3://<bucket>/jars/hadoop-aws-<version>.jar s3://<bucket>/jars/bundle-<version>.jar"
export EKS_EXECUTOR_INSTANCES=2 EKS_EXECUTOR_CORES=14 EKS_EXECUTOR_MEMORY=40g
```

`BENCHMARK_ROOT` must start with `s3a://` here, and `SPARK_SUBMIT_ARGS` is not used. The default sizes
only suit a smoke test; keep the same sizes for every run being compared, and set
`EKS_INSTANCE_TYPE` to pin the node type. The other settings are at the top of the script. With
`EKS_DRY_RUN=true` it prints the application instead of submitting it; since the scripts would record
such runs as completed, use it on the launcher alone:

```bash
EKS_DRY_RUN=true benchmarks/variant-shredding/eks-launcher.sh ai.onehouse.lakeloader.IncrementalLoader -e test
```

The machine running the scripts has to stay on: it submits the runs one at a time. If its login to the
cluster expires, the launcher waits and carries on after a new login; the application itself keeps
running. Ctrl-C deletes the running application and stops the matrix; without a valid login it cannot
delete it, and says so. To stop it from elsewhere, signal the whole process group: killing only
`run-matrix.sh` leaves its current run going. Completed and timed-out applications are deleted, and
failed ones are kept for a day to look into (`EKS_KEEP_FAILED`, `EKS_TTL_SECONDS`).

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
the Hudi snapshot in `~/.m2` needed), with the tiny cells of
[`matrix-smoke.cells`](matrix-smoke.cells):

```bash
LAUNCHER=benchmarks/variant-shredding/local-launcher.sh \
CELLS_FILE=benchmarks/variant-shredding/matrix-smoke.cells \
BENCHMARK_ROOT=/tmp/vsb COMPLETED_RUNS_FILE=/tmp/vsb/completed-runs.txt \
ROUNDS=3 REPEATS=2 HUDI_REPO=../hudi LAKE_LOADER_REPO=. \
bash -c 'benchmarks/variant-shredding/generate-datasets.sh && benchmarks/variant-shredding/run-matrix.sh'
```

```bash
BENCHMARK_ROOT=/tmp/vsb benchmarks/variant-shredding/fetch-reports.sh /tmp/vsb/fetched
```

```bash
benchmarks/variant-shredding/summarize.py /tmp/vsb/fetched --output-dir /tmp/vsb/summary
```
