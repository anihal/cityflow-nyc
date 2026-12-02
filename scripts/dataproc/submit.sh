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

# Driver location. "cluster" (default) runs the driver in a YARN container: the master node
# caps each user at 3 GB, so client-mode drivers from Airflow and manual runs can be killed.
CITYFLOW_DEPLOY_MODE="${CITYFLOW_DEPLOY_MODE:-cluster}"

"${REPO_ROOT}/scripts/dataproc/package.sh"

# Each submission gets its own remote folder, so parallel jobs never overwrite each other's zip.
job_dir="${CITYFLOW_DATAPROC_WORKDIR}/jobs/$(date +%Y%m%d%H%M%S)-$$"
dp_ssh --command="mkdir -p ${job_dir}"
dp_scp "${REPO_ROOT}/dist/cityflow.zip" "${REPO_ROOT}/scripts/dataproc/run.py" "${job_dir}/"

# Quote every value for the remote shell.
lake_q="$(printf '%q' "${CITYFLOW_DATAPROC_LAKE}")"
job_args=""
for a in "$@"; do
  job_args+=" $(printf '%q' "$a")"
done

submit_cmd="CITYFLOW_LAKE_URI=${lake_q} spark-submit \
--master yarn --deploy-mode ${CITYFLOW_DEPLOY_MODE} \
--conf spark.executorEnv.CITYFLOW_LAKE_URI=${lake_q} \
--conf spark.yarn.appMasterEnv.CITYFLOW_LAKE_URI=${lake_q} \
${CITYFLOW_SPARK_ARGS} --py-files cityflow.zip run.py${job_args}"

# In cluster mode the driver's stdout lands in YARN logs: print it here, without YARN's headers.
remote_cmd="cd ${job_dir} && { ${submit_cmd}; } 2>&1 | tee submit.log; rc=\${PIPESTATUS[0]}
if [ ${CITYFLOW_DEPLOY_MODE} = cluster ]; then
  app=\$(grep -o 'application_[0-9]*_[0-9]*' submit.log | head -1)
  for i in 1 2 3 4 5 6; do
    out=\$(yarn logs -applicationId \$app -log_files stdout 2>/dev/null \\
      | grep -vE '^(Container|LogAggregationType|LogLastModifiedTime|LogLength|LogContents|LogType|End of LogType|=+|\\*+)' \\
      | grep -v '^\\s*\$')
    [ -n \"\$out\" ] && break; sleep 5
  done
  echo \"\$out\"
fi
cd && rm -rf ${job_dir}; exit \$rc"

echo "remote: ${submit_cmd}"
dp_ssh --command="${remote_cmd}"
