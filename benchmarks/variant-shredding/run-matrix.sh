#!/usr/bin/env bash
# Runs the VARIANT shredding benchmark matrix: every selected cell of CELLS_FILE, in both arms,
# REPEATS times. Each run loads the cell's fixed dataset into a fresh Hudi table and writes a report
# to REPORT_ROOT, with the arm guard applied and the cell's settings pinned to the report.
#
# Successful runs are recorded in COMPLETED_RUNS_FILE and skipped next time, so an interrupted
# matrix resumes by running the script again; failed runs are retried. Rounds are not retried
# inside a run (--max-retries 0), so a run's timings never include a failed attempt. A failed run
# does not stop the matrix; failures are listed at the end and the script then exits non-zero.
#
# Usage: run-matrix.sh

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

# Reading the cells once up front fails fast on a malformed cells file or an empty selection.
selected=$(selected_cells)
if [[ -z "$selected" ]]; then
  echo "No cells selected from $CELLS_FILE (CELLS='$CELLS', SWEEPS='$SWEEPS')" >&2
  exit 1
fi

HUDI_COMMIT=$(commit_of "$HUDI_REPO")
LAKE_LOADER_COMMIT=$(commit_of "$LAKE_LOADER_REPO")
FAILED_RUNS=()
mkdir -p "$(dirname "$COMPLETED_RUNS_FILE")"
touch "$COMPLETED_RUNS_FILE"

# Hudi write options for one run, as key=value,key=value.
write_options() {
  local table=$1 arm=$2
  local options="hoodie.clean.automatic=false"
  options+=",hoodie.bulkinsert.shuffle.parallelism=$WRITE_PARALLELISM"
  options+=",hoodie.upsert.shuffle.parallelism=$WRITE_PARALLELISM"
  options+=",hoodie.insert.shuffle.parallelism=$WRITE_PARALLELISM"
  if [[ "$table" == "mor_v9" ]]; then
    options+=",hoodie.write.table.version=9"
  else
    options+=",hoodie.write.table.version=10"
  fi
  if [[ "$arm" == "Unshredded" ]]; then
    options+=",hoodie.parquet.variant.write.shredding.enabled=false"
  fi
  echo "$options"
}

# Runs one cell in one arm. Usage: run_one <repeat> <arm> <cell columns...>
run_one() {
  local repeat=$1 arm=$2
  local cell=$3 table=$4 shape=$5 payload=$6 keys=$7 nesting=$8 columns=$9 records=${10}
  local partitions=${11} parallelism=${12} drift=${13} sweep=${14}
  local experiment_id
  experiment_id=$(lower "${cell}_${arm}_r${repeat}")
  if grep -qx "$experiment_id" "$COMPLETED_RUNS_FILE"; then
    log "Skipping $experiment_id: already completed"
    return 0
  fi

  WRITE_PARALLELISM=$parallelism
  local dataset options
  dataset=$(dataset_path "$shape" "$payload" "$keys" "$nesting" "$columns" "$records" "$partitions" "$drift")
  options=$(write_options "$table" "$arm")
  local metadata="hudi_commit=$HUDI_COMMIT,lakeloader_commit=$LAKE_LOADER_COMMIT"
  metadata+=",cluster_spec=$(metadata_value "$CLUSTER_SPEC")"
  metadata+=",cell=$cell,sweep=$sweep,table_type=$table,shape=$shape,payload_size=$payload"
  metadata+=",keys=$keys,nesting=$nesting,variant_columns=$columns,records=$(metadata_value "$records")"
  metadata+=",partitions=$partitions,write_parallelism=$parallelism,drift_keys=$drift"
  metadata+=",arm=$arm,repeat=$repeat"

  local mode_args=(--write-mode copy-on-write)
  if [[ "$table" == mor_* ]]; then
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
    --run-metadata "$metadata" </dev/null; then
    echo "$experiment_id" >>"$COMPLETED_RUNS_FILE"
  else
    log "FAILED $experiment_id"
    FAILED_RUNS+=("$experiment_id")
  fi
}

# Arms in the order ARMS gives them, or reversed when the argument is odd.
arms_in_order() {
  local reversed="" arm
  if (($1 % 2 == 0)); then
    echo "$ARMS"
    return
  fi
  for arm in $ARMS; do
    reversed="$arm${reversed:+ $reversed}"
  done
  echo "$reversed"
}

# Repeats run outermost and arms innermost, so both arms of a cell run back to back and slow
# drift on the cluster affects them alike. The arm that runs first alternates from one cell to the
# next and from one repeat to the next, so neither arm always gets the warmer cluster; each cell's
# order is balanced over an even number of repeats, and off by one over an odd number. Cells are
# read on file descriptor 3, so nothing a run starts can consume them, and in this shell, so
# FAILED_RUNS keeps what the loop adds.
for repeat in $(seq 1 "$REPEATS"); do
  cell_index=0
  while read -r -a cell_columns <&3; do
    # Assigned first, so a failure stops the script rather than skipping the cell.
    arm_order=$(arms_in_order $((repeat - 1 + cell_index)))
    for arm in $arm_order; do
      run_one "$repeat" "$arm" "${cell_columns[@]}"
    done
    cell_index=$((cell_index + 1))
  done 3< <(selected_cells)
done

if [[ ${#FAILED_RUNS[@]} -gt 0 ]]; then
  log "${#FAILED_RUNS[@]} run(s) failed: ${FAILED_RUNS[*]}"
  exit 1
fi
log "All runs finished. Reports are in $REPORT_ROOT"
