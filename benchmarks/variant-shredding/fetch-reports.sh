#!/usr/bin/env bash
# Copies one recording's run reports (REPORT_ROOT for RUN_NAME) into a local directory, ready for
# summarize.py. It reads the settings in its own process, so nothing left over in your shell from
# another recording can redirect it.
#
# Usage: RUN_NAME=<recording> fetch-reports.sh <local directory>

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ $# -ne 1 ]]; then
  echo "Usage: RUN_NAME=<recording> $0 <local directory>" >&2
  exit 1
fi
destination=$1
mkdir -p "$destination"

log "Copying reports of recording '$RUN_NAME' from $REPORT_ROOT to $destination"
if [[ "$REPORT_ROOT" == s3://* || "$REPORT_ROOT" == s3a://* ]]; then
  aws s3 sync "${REPORT_ROOT/#s3a:\/\//s3://}" "$destination" --exclude "*" --include "*.json"
else
  cp "$REPORT_ROOT"/*.json "$destination"/
fi
log "Copied $(find "$destination" -maxdepth 1 -name '*.json' | wc -l | tr -d ' ') report(s)"
