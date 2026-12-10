#!/bin/bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

conda_env=$(python3 -c 'import json; print(json.load(open("config.json"))["slurm"]["conda_environment"])')
conda_base=$("${CONDA_EXE:-conda}" info --base)
source "$conda_base/etc/profile.d/conda.sh"
conda activate "$conda_env"

python -u pipeline_python/dispatcher.py "$@"
