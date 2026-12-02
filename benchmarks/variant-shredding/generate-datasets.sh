#!/usr/bin/env bash
# Generates the fixed input datasets of the VARIANT shredding benchmark: one per distinct set of
# data settings among the selected cells of CELLS_FILE. Rounds that already exist are skipped
# (--skip-if-exists), so rerunning never regenerates data a baseline was recorded on.
#
# Usage: generate-datasets.sh

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

# Reading the cells once up front fails fast on a malformed cells file or an empty selection.
selected=$(selected_cells)
if [[ -z "$selected" ]]; then
  echo "No cells selected from $CELLS_FILE (CELLS='$CELLS', SWEEPS='$SWEEPS')" >&2
  exit 1
fi

# Generates rounds [start_round, start_round + rounds) of one dataset.
# Usage: generate_rounds <path> <shape> <payload> <keys> <nesting> <columns> <records> <partitions> <start round> <rounds>
generate_rounds() {
  local path=$1 shape=$2 payload=$3 keys=$4 nesting=$5 columns=$6 records=$7 partitions=$8
  local start_round=$9 rounds=${10}
  local sparse_args=()
  if [[ "$shape" == "WideSparse" ]]; then
    sparse_args=(--variant-keys-per-record "$WIDE_SPARSE_KEYS_PER_RECORD")
  fi
  run_lake_loader ai.onehouse.lakeloader.ChangeDataGenerator \
    -p "$path" \
    --start-round "$start_round" \
    --number-rounds "$rounds" \
    --number-records-per-round "$records" \
    --total-partitions "$partitions" \
    --num-partitions-to-update "$partitions" \
    --update-ratio "$UPDATE_RATIO" \
    --number-columns "$NUMBER_COLUMNS" \
    --record-size "$RECORD_SIZE" \
    --num-variant-columns "$columns" \
    --variant-payload-size "$payload" \
    --variant-shape "$shape" \
    --variant-num-keys "$keys" \
    --variant-nesting-depth "$nesting" \
    ${sparse_args[@]+"${sparse_args[@]}"} \
    --skip-if-exists true </dev/null
}

generated=" "
# The cells are read on file descriptor 3, so nothing the generator runs can consume them.
while read -r cell table shape payload keys nesting columns records partitions parallelism drift sweep <&3; do
  path=$(dataset_path "$shape" "$payload" "$keys" "$nesting" "$columns" "$records" "$partitions" "$drift")
  if [[ "$generated" == *" $path "* ]]; then
    continue
  fi
  generated="$generated$path "
  WRITE_PARALLELISM=$parallelism
  log "Generating $path for cell $cell"
  if [[ "$drift" == "-" || "$ROUNDS" -lt 2 ]]; then
    generate_rounds "$path" "$shape" "$payload" "$keys" "$nesting" "$columns" "$records" "$partitions" 0 "$ROUNDS"
  else
    # Round 0 with the cell's keys; later rounds, and their updates, with the drifted key count.
    generate_rounds "$path" "$shape" "$payload" "$keys" "$nesting" "$columns" "$records" "$partitions" 0 1
    generate_rounds "$path" "$shape" "$payload" "$drift" "$nesting" "$columns" "$records" "$partitions" \
      1 "$((ROUNDS - 1))"
  fi
done 3< <(selected_cells)

log "All datasets are in $DATA_ROOT"
