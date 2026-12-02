#!/usr/bin/env bash
# Generates the fixed input datasets of the VARIANT shredding benchmark: one per shape and payload
# size, plus the many-partitions dataset. Rounds that already exist are skipped (--skip-if-exists),
# so rerunning never regenerates data a baseline was recorded on.
#
# Usage: generate-datasets.sh

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

# Generates one dataset. Usage: generate_dataset <path> <shape> <payload size> <partitions>
generate_dataset() {
  local path=$1 shape=$2 payload_size=$3 partitions=$4
  local key_args=(--variant-num-keys "$VARIANT_NUM_KEYS")
  if [[ "$shape" == "WideSparse" ]]; then
    key_args=(--variant-num-keys "$WIDE_SPARSE_NUM_KEYS" --variant-keys-per-record "$WIDE_SPARSE_KEYS_PER_RECORD")
  fi
  log "Generating $path (shape=$shape, payload=$payload_size, partitions=$partitions)"
  run_lake_loader ai.onehouse.lakeloader.ChangeDataGenerator \
    -p "$path" \
    --number-rounds "$ROUNDS" \
    --number-records-per-round "$RECORDS_PER_ROUND" \
    --total-partitions "$partitions" \
    --num-partitions-to-update "$partitions" \
    --update-ratio "$UPDATE_RATIO" \
    --number-columns "$NUMBER_COLUMNS" \
    --record-size "$RECORD_SIZE" \
    --num-variant-columns "$NUM_VARIANT_COLUMNS" \
    --variant-payload-size "$payload_size" \
    --variant-shape "$shape" \
    "${key_args[@]}" \
    --skip-if-exists true
}

for shape in $SHAPES; do
  for payload_size in $PAYLOAD_SIZES; do
    generate_dataset "$(dataset_path "$shape" "$payload_size")" "$shape" "$payload_size" "$PARTITIONS"
  done
done

if [[ "$MANY_PARTITIONS" -gt 0 ]]; then
  generate_dataset "$(many_partitions_dataset_path)" "$MANY_PARTITIONS_SHAPE" \
    "$MANY_PARTITIONS_PAYLOAD_SIZE" "$MANY_PARTITIONS"
fi

log "All datasets are in $DATA_ROOT"
