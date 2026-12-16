#!/usr/bin/env bash
# Shared settings and helpers for the VARIANT shredding benchmark scripts. Sourced, not run.

set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_FILE="${CONFIG_FILE:-$BENCH_DIR/benchmark.env}"
# shellcheck source=benchmark.env
source "$CONFIG_FILE"

# Write parallelism of the run being launched; run-matrix.sh sets it per cell.
WRITE_PARALLELISM="${WRITE_PARALLELISM:-200}"
# Input splits Spark sizes its file reads for, in place of the cluster's total cores.
INPUT_SPLITS=200

# Spark settings every benchmark run needs, whatever the cluster.
# - pollingInterval: lets Spark sample executor heap per task, for the reports' peak heap.
# - shuffle partitions fixed, without adaptive coalescing: round 0's input is sorted before the
#   bulk_insert, so this decides how records are split into files, whatever the cluster size.
# - input splits fixed: Spark otherwise sizes them from the cluster's total cores, and the sort
#   picks its range bounds by sampling each split, so files would hold different records on
#   clusters of different sizes.
# - Kryo and the Hudi extension and catalog: what Hudi's Spark integration expects.
benchmark_spark_conf() {
  BENCHMARK_SPARK_CONF=(
  spark.sql.shuffle.partitions=$WRITE_PARALLELISM
  spark.sql.adaptive.coalescePartitions.enabled=false
  spark.sql.files.minPartitionNum=$INPUT_SPLITS
  spark.executor.metrics.pollingInterval=1s
  spark.serializer=org.apache.spark.serializer.KryoSerializer
  spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar
  spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension
  spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog
  )
}

log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"
}

# Runs a lake-loader main class through the configured launcher.
# Usage: run_lake_loader <main class> <args...>
run_lake_loader() {
  local main_class=$1
  shift
  benchmark_spark_conf
  if [[ "$LAUNCHER" == "spark-submit-launcher" ]]; then
    local conf_args=()
    local conf
    for conf in "${BENCHMARK_SPARK_CONF[@]}"; do
      conf_args+=(--conf "$conf")
    done
    # SPARK_SUBMIT_ARGS is split on spaces on purpose: it holds several arguments.
    # shellcheck disable=SC2086
    spark-submit --class "$main_class" "${conf_args[@]}" $SPARK_SUBMIT_ARGS "$LAKE_LOADER_JAR" "$@"
  else
    BENCHMARK_SPARK_CONF="${BENCHMARK_SPARK_CONF[*]}" "$LAUNCHER" "$main_class" "$@"
  fi
}

# Lowercases text; macOS ships bash 3.2, which has no ${var,,}.
lower() {
  echo "$1" | tr '[:upper:]' '[:lower:]'
}

# Prints the selected cells of CELLS_FILE, one per line, without comments or blank lines, in the
# column order documented there. CELLS and SWEEPS narrow the selection.
selected_cells() {
  local fields
  while read -r -a fields; do
    [[ ${#fields[@]} -eq 0 || "${fields[0]}" == \#* ]] && continue
    if [[ ${#fields[@]} -ne 12 ]]; then
      echo "Cell '${fields[0]}' in $CELLS_FILE has ${#fields[@]} columns, expected 12" >&2
      exit 1
    fi
    local cell=${fields[0]} sweep=${fields[11]}
    [[ -n "$CELLS" && " $CELLS " != *" $cell "* ]] && continue
    # Every sweep is read against the base cell, so selecting sweeps always keeps it.
    [[ -n "$SWEEPS" && "$sweep" != "base" && " $SWEEPS " != *" $sweep "* ]] && continue
    echo "${fields[*]}"
  done <"$CELLS_FILE"
}

# Folder of the fixed dataset a cell uses. Cells with the same data settings share a dataset.
# Usage: dataset_path <shape> <payload> <keys> <nesting> <columns> <records> <partitions> <drift>
dataset_path() {
  local shape=$1 payload=$2 keys=$3 nesting=$4 columns=$5 records=$6 partitions=$7 drift=$8
  local name="$(lower "$shape")-${payload}-k${keys}-n${nesting}-c${columns}-r${records//,/_}-p${partitions}"
  if [[ "$drift" != "-" ]]; then
    name="${name}-drift${drift}"
  fi
  echo "$DATA_ROOT/$name"
}

# Commit of a git checkout, or "unknown" when there is none.
commit_of() {
  local repo=$1
  if [[ -n "$repo" ]] && git -C "$repo" rev-parse HEAD >/dev/null 2>&1; then
    local commit
    commit=$(git -C "$repo" rev-parse --short=12 HEAD)
    if [[ -n "$(git -C "$repo" status --porcelain --untracked-files=no)" ]]; then
      commit="$commit-dirty"
    fi
    echo "$commit"
  else
    echo "unknown"
  fi
}

# The report metadata is passed as key=value,key=value, so values must not hold either separator.
metadata_value() {
  local value=$1
  value=${value//,/;}
  echo "${value//=/:}"
}
