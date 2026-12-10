#!/bin/bash
# Launch the dispatcher on the login node.
# Marco Miani - The Cyprus Institute - 2026
set -euo pipefail

# Resolve the project directory even when called from another working directory.
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

# Read the environment name from JSON and initialize the installed Conda shell hook.
conda_env=$(python3 -c 'import json; print(json.load(open("config.json"))["slurm"]["conda_environment"])')
conda_base=$("${CONDA_EXE:-conda}" info --base)
source "$conda_base/etc/profile.d/conda.sh"
conda activate "$conda_env"

# Forward options such as --dry-run or --apply and flush output into the caller's log.
python -u pipeline_python/dispatcher.py "$@"
