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
PY

squeue -u "$USER"
