#!/bin/bash
#SBATCH --job-name=cerra_pipeline
#SBATCH --account=climate
#SBATCH --partition=milan
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=24:00:00
#SBATCH --open-mode=append
#SBATCH --output=logs/cerra_%j.out
#SBATCH --error=logs/cerra_%j.err

# Run one CERRA block on a compute node.
# Marco Miani - The Cyprus Institute - 2026
# The dispatcher overrides the resource and log defaults above at submission.
set -euo pipefail

# Slurm may copy this script to its spool directory. Use the original submit directory.
cd "${SLURM_SUBMIT_DIR:?Submit from the project directory}"

# Select the cluster CDO module. An empty override uses the Conda tools.
cdo_module=${CERRA_CDO_MODULE-CDO/2.0.6-gompi-2022a}
if [[ -n "$cdo_module" ]]; then
    module purge
    module load "$cdo_module"
    module list
fi

# Use the environment supplied by the dispatcher or read JSON for a direct submission.
conda_env=${2:-$(python3 -c 'import json; print(json.load(open("config.json"))["slurm"]["conda_environment"])')}
conda_base=$("${CONDA_EXE:-conda}" info --base)
source "$conda_base/etc/profile.d/conda.sh"
conda activate "$conda_env"

# The first batch argument identifies the block to read from PostgreSQL.
BLOCK_ID="${1:?Missing block ID}"

# Record the compute-node identity and start time for troubleshooting.
echo "Job ID: $SLURM_JOB_ID"
echo "Block ID: $BLOCK_ID"
echo "Hostname: $(hostname)"
echo "Start: $(date)"

# This CDO build exits 1 for -V. Check that it can execute an operator.
cdo -s -output -const,1,r1x1
grib_ls -V

# Check the worker's Python dependencies before it records a block attempt.
python -c "import cdsapi, ecmwf.datastores, eccodes, xarray, numpy, scipy, netCDF4, psycopg, pyproj; print('All Python dependencies OK')"

# Process the selected month, reusing verified inputs.
python -u pipeline_python/pipeline.py \
    --block-id "$BLOCK_ID"

echo "End: $(date)"
