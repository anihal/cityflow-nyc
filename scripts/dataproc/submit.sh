#!/usr/bin/env bash
# Run a CityFlow Spark job on the Dataproc master over IAP SSH.
# Usage: scripts/dataproc/submit.sh <module> [args...]
# Example: scripts/dataproc/submit.sh cityflow.batch.smoke --service green --year 2024 --month 1
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <module> [args...]" >&2
  exit 2
fi

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

# Extra spark-submit flags. Defaults keep the job small on the shared cluster.
CITYFLOW_SPARK_ARGS="${CITYFLOW_SPARK_ARGS:---conf spark.dynamicAllocation.maxExecutors=8 --executor-memory 4g --executor-cores 2}"

"${REPO_ROOT}/scripts/dataproc/package.sh"

dp_ssh --command="mkdir -p ${CITYFLOW_DATAPROC_WORKDIR}"
dp_scp "${REPO_ROOT}/dist/cityflow.zip" "${REPO_ROOT}/scripts/dataproc/run.py" \
  "${CITYFLOW_DATAPROC_WORKDIR}/"

# Quote every value for the remote shell.
lake_q="$(printf '%q' "${CITYFLOW_DATAPROC_LAKE}")"
job_args=""
for a in "$@"; do
  job_args+=" $(printf '%q' "$a")"
done

remote_cmd="cd ${CITYFLOW_DATAPROC_WORKDIR} && CITYFLOW_LAKE_URI=${lake_q} spark-submit \
--master yarn --deploy-mode client \
--conf spark.executorEnv.CITYFLOW_LAKE_URI=${lake_q} \
${CITYFLOW_SPARK_ARGS} --py-files cityflow.zip run.py${job_args}"

echo "remote: ${remote_cmd}"
dp_ssh --command="${remote_cmd}"
