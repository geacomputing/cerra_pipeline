#!/bin/bash
#SBATCH --job-name=cerra_pipeline
#SBATCH --account=climate
#SBATCH --partition=milan
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --time=24:00:00
#SBATCH --output=logs/cerra_%j.out
#SBATCH --error=logs/cerra_%j.err

set -euo pipefail

cd "${SLURM_SUBMIT_DIR:?Submit from the project directory}"

# HPC modules
cdo_module=${CERRA_CDO_MODULE-CDO/2.0.6-gompi-2022a}
if [[ -n "$cdo_module" ]]; then
    module purge
    module load "$cdo_module"
    module list
fi

# Python environment
conda_env=${2:-$(python3 -c 'import json; print(json.load(open("config.json"))["slurm"]["conda_environment"])')}
conda_base=$("${CONDA_EXE:-conda}" info --base)
source "$conda_base/etc/profile.d/conda.sh"
conda activate "$conda_env"

# Block ID
BLOCK_ID="${1:?Missing block ID}"

# Environment diagnostics
echo "Job ID: $SLURM_JOB_ID"
echo "Block ID: $BLOCK_ID"
echo "Hostname: $(hostname)"
echo "Start: $(date)"

# This CDO build exits 1 for -V. Check that it can execute an operator.
cdo -s -output -const,1,r1x1
grib_ls -V

python -c "import cdsapi, eccodes, xarray, numpy, scipy, netCDF4, psycopg, pyproj; print('All Python dependencies OK')"

# Run pipeline
python -u pipeline_python/pipeline.py \
    --block-id "$BLOCK_ID"

echo "End: $(date)"
