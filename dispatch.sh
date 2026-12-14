#!/bin/bash -l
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

ensure_postgres() {
    local settings host port node pg_ctl data_dir log_file dbname dbuser remote_command
    settings=$(python - <<'PY'
import json
import os
import pwd
from pathlib import Path

database = json.loads(Path("config.json").read_text())["database"]
server = database.get("managed_server")
host = os.environ.get("PGHOST", database.get("host"))
port = str(os.environ.get("PGPORT", database.get("port")))
if server and (host, port) == (server["host"], str(server["port"])):
    print(host, port, server["node"], server["pg_ctl"],
          Path(server["data_directory"]).resolve(), Path(server["log_file"]).resolve(),
          os.environ.get("PGDATABASE", database.get("dbname") or ""),
          os.environ.get("PGUSER", database.get("user") or pwd.getpwuid(os.geteuid()).pw_name),
          sep="\n")
PY
)
    if [[ -z "$settings" ]]; then
        return
    fi
    {
        read -r host
        read -r port
        read -r node
        read -r pg_ctl
        read -r data_dir
        read -r log_file
        read -r dbname
        read -r dbuser
    } <<< "$settings"
    if pg_isready -q -h "$host" -p "$port" -d "$dbname" -U "$dbuser" -t 3; then
        return
    fi

    if [[ "$(hostname -s)" != "$node" ]]; then
        if [[ "${1:-}" == --ensure-postgres ]]; then
            echo "PostgreSQL must start on $node." >&2
            return 1
        fi
        printf -v remote_command '%q ' env "CONDA_EXE=$conda_base/bin/conda" "$PWD/dispatch.sh" --ensure-postgres
        if ! ssh -n -T -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=10 \
            -o IdentitiesOnly=yes -i "$HOME/.ssh/cerra_postgres_recovery" -- "$node" "$remote_command"; then
            echo "PostgreSQL startup over SSH on $node failed. Check $log_file on $node." >&2
            return 1
        fi
    elif ! bash -s -- "$node" "$pg_ctl" "$data_dir" "$log_file" <<'BASH'
set -euo pipefail
node=$1
pg_ctl=$2
data_dir=$3
log_file=$4

if [[ "$(hostname -s)" != "$node" ]]; then
    echo "PostgreSQL must start on $node." >&2
    exit 1
fi

# Serialize startup attempts on the database node.
exec 9>"$data_dir/.dispatch-start.lock"
flock -w 65 9
if "$pg_ctl" -D "$data_dir" status >/dev/null; then
    exit 0
else
    status=$?
    if [[ "$status" != 3 ]]; then
        exit "$status"
    fi
fi
echo "Starting PostgreSQL on $node."
# Keep the server process from inheriting the startup lock.
"$pg_ctl" -D "$data_dir" -l "$log_file" -w -t 60 start 9>&-
BASH
    then
        echo "PostgreSQL startup on $node failed. Check $log_file on $node." >&2
        return 1
    fi
    if ! pg_isready -q -h "$host" -p "$port" -d "$dbname" -U "$dbuser" -t 5; then
        echo "PostgreSQL at $host:$port is still unavailable. Check $log_file on $node." >&2
        return 1
    fi
}

ensure_postgres "${1:-}"
if [[ "${1:-}" == --ensure-postgres ]]; then
    exit 0
fi

# Forward options such as --dry-run or --apply and flush output into the caller's log.
exec python -u pipeline_python/dispatcher.py "$@"
