#!/usr/bin/env bash
# CL61 ceilometer data pipeline wrapper.
# Activates the conda environment and delegates to run_pipeline.py.
#
# Usage:
#   bash run_ceil_ingest.sh [--dry-run] [--site W08D-NEIU]
#
# Required env vars (set before running or add to ~/.bashrc):
#   export BEEHIVE_USERNAME=your_username
#   export BEEHIVE_PASSWORD=your_password
#
# To run in background:
#   nohup bash run_ceil_ingest.sh > logs/ceil_$(date +%Y%m%d).out 2>&1 &

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

source ~/.bashrc
micromamba activate data

python "$DIR/run_pipeline.py" --config "$DIR/ceil_pipeline.yaml" "$@"
