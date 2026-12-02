#!/usr/bin/env bash
# Runs the VARIANT shredding benchmark matrix: every table type x shape x payload size, in both
# arms, REPEATS times, plus the many-partitions memory run. Each run loads one fixed dataset into
# a fresh Hudi table and writes a report to REPORT_ROOT, with the arm guard applied.
#
# Successful runs are recorded in COMPLETED_RUNS_FILE and skipped next time, so an interrupted
# matrix resumes by running the script again; failed runs are retried. Rounds are not retried
# inside a run (--max-retries 0), so a run's timings never include a failed attempt. A failed run
# does not stop the matrix; failures are listed at the end and the script then exits non-zero.
#
# Usage: run-matrix.sh

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

HUDI_COMMIT=$(commit_of "$HUDI_REPO")
LAKE_LOADER_COMMIT=$(commit_of "$LAKE_LOADER_REPO")
FAILED_RUNS=()
mkdir -p "$(dirname "$COMPLETED_RUNS_FILE")"
touch "$COMPLETED_RUNS_FILE"

# Hudi write options for one run, as key=value,key=value.
write_options() {
  local table_type=$1 arm=$2
  local options="hoodie.clean.automatic=false"
  options+=",hoodie.bulkinsert.shuffle.parallelism=$WRITE_PARALLELISM"
  options+=",hoodie.upsert.shuffle.parallelism=$WRITE_PARALLELISM"
  options+=",hoodie.insert.shuffle.parallelism=$WRITE_PARALLELISM"
  if [[ "$table_type" == "mor_v9" ]]; then
    options+=",hoodie.write.table.version=9"
  else
    options+=",hoodie.write.table.version=10"
  fi
  if [[ "$arm" == "Unshredded" ]]; then
    options+=",hoodie.parquet.variant.write.shredding.enabled=false"
  fi
  echo "$options"
}

# Runs one benchmark run. Usage: run_one <experiment id> <dataset> <table type> <shape> <payload> <arm> <repeat>
run_one() {
  local experiment_id=$1 dataset=$2 table_type=$3 shape=$4 payload_size=$5 arm=$6 repeat=$7
  if grep -qx "$experiment_id" "$COMPLETED_RUNS_FILE"; then
    log "Skipping $experiment_id: already completed"
    return 0
  fi

  local options
  options=$(write_options "$table_type" "$arm")
  local metadata="hudi_commit=$HUDI_COMMIT,lakeloader_commit=$LAKE_LOADER_COMMIT"
  metadata+=",cluster_spec=$(metadata_value "$CLUSTER_SPEC")"
  metadata+=",table_type=$table_type,shape=$shape,payload_size=$payload_size,arm=$arm,repeat=$repeat"

  local mode_args=(--write-mode copy-on-write)
  if [[ "$table_type" == mor_* ]]; then
    mode_args=(--write-mode merge-on-read --async-compaction true
      --compaction-frequency-commits "$COMPACTION_FREQUENCY_COMMITS" --run-final-compaction true)
  fi

  log "Running $experiment_id"
  if run_lake_loader ai.onehouse.lakeloader.IncrementalLoader \
    -i "$dataset" \
    -o "$TABLE_ROOT/$experiment_id" \
    -e "$experiment_id" \
    --number-rounds "$ROUNDS" \
    --format hudi \
    --initial-operation-type bulk_insert \
    --operation-type upsert \
    --max-retries 0 \
    "${mode_args[@]}" \
    --initial-options "$options" \
    --options "$options" \
    --metrics-output-path "$REPORT_ROOT" \
    --variant-arm "$arm" \
    --run-metadata "$metadata"; then
    echo "$experiment_id" >>"$COMPLETED_RUNS_FILE"
  else
    log "FAILED $experiment_id"
    FAILED_RUNS+=("$experiment_id")
  fi
}

# Repeats run outermost and arms innermost, so both arms of a cell run back to back and slow
# drift on the cluster affects them alike.
for repeat in $(seq 1 "$REPEATS"); do
  for table_type in $TABLE_TYPES; do
    for shape in $SHAPES; do
      for payload_size in $PAYLOAD_SIZES; do
        for arm in $ARMS; do
          experiment_id=$(lower "${table_type}_${shape}_${payload_size}_${arm}_r${repeat}")
          run_one "$experiment_id" "$(dataset_path "$shape" "$payload_size")" \
            "$table_type" "$shape" "$payload_size" "$arm" "$repeat"
        done
      done
    done
  done
  if [[ "$MANY_PARTITIONS" -gt 0 ]]; then
    for arm in $ARMS; do
      experiment_id=$(lower "cow_${MANY_PARTITIONS_SHAPE}_${MANY_PARTITIONS_PAYLOAD_SIZE}_p${MANY_PARTITIONS}_${arm}_r${repeat}")
      run_one "$experiment_id" "$(many_partitions_dataset_path)" \
        "cow_p$MANY_PARTITIONS" "$MANY_PARTITIONS_SHAPE" "$MANY_PARTITIONS_PAYLOAD_SIZE" "$arm" "$repeat"
    done
  fi
done

if [[ ${#FAILED_RUNS[@]} -gt 0 ]]; then
  log "${#FAILED_RUNS[@]} run(s) failed: ${FAILED_RUNS[*]}"
  exit 1
fi
log "All runs finished. Reports are in $REPORT_ROOT"
