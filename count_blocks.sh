#!/bin/bash
# Count pipeline blocks by status in PostgreSQL.
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

conda_env=$(python3 -c 'import json; print(json.load(open("config.json"))["slurm"]["conda_environment"])')
conda_base=$("${CONDA_EXE:-conda}" info --base)
source "$conda_base/etc/profile.d/conda.sh"
conda activate "$conda_env"

# Reuse the dispatcher's readiness and recovery logic without submitting a job.
ensure_postgres() {
    ./dispatch.sh --ensure-postgres
}

ensure_postgres

python - <<'PY'
import json
import os
from pathlib import Path

from pipeline_python.database import connect

with connect() as connection, connection.cursor() as cursor:
    cursor.execute("""
        SELECT count(*) FILTER (WHERE status = 'RUNNING'),
               count(*) FILTER (WHERE status = 'PENDING'),
               count(*) FILTER (WHERE status = 'COMPLETED'),
               count(*)
        FROM blocks
    """)
    running, pending, completed, total = cursor.fetchone()

print(f"Running: {running}")
print(f"Pending: {pending}")
print(f"Completed: {completed} / {total}")

print("\nCompleted and validated output files")
config_path = Path("config.json").resolve()
paths = json.loads(config_path.read_text())["paths"]
output = config_path.parent / paths["root"] / paths["output"]

def raise_walk_error(error):
    raise error

try:
    files = sorted(
        str(path.relative_to(output))
        for directory, _, filenames in os.walk(output, onerror=raise_walk_error)
        for filename in filenames
        if (path := Path(directory) / filename).is_file()
    )
except OSError:
    print("Output directory is missing or inaccessible.")
else:
    if files:
        print(*files, sep="\n")
    else:
        print(f"No completed output files found in\n{paths['output']}.")
PY

echo ""
echo "----"
echo ""

squeue -u "$USER"
