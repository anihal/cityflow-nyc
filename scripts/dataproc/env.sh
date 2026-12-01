# Shared settings for the Dataproc scripts. Source this file; do not run it.
# Override any value with an environment variable of the same name.

CITYFLOW_DATAPROC_HOST="${CITYFLOW_DATAPROC_HOST:-nyu-dataproc-m}"
CITYFLOW_DATAPROC_ZONE="${CITYFLOW_DATAPROC_ZONE:-us-central1-f}"
# Remote user (OS Login name of your NYU account). Used for the HDFS home path.
CITYFLOW_DATAPROC_USER="${CITYFLOW_DATAPROC_USER:-na4132_nyu_edu}"
CITYFLOW_DATAPROC_LAKE="${CITYFLOW_DATAPROC_LAKE:-hdfs:///user/${CITYFLOW_DATAPROC_USER}/cityflow}"
CITYFLOW_DATAPROC_WORKDIR="${CITYFLOW_DATAPROC_WORKDIR:-cityflow}" # relative to the remote home
CITYFLOW_TLC_BASE_URL="${CITYFLOW_TLC_BASE_URL:-https://d37ci6vzurychx.cloudfront.net}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Run a command on the master. Extra args go to gcloud (for example --command=...).
# OS Login picks the remote user from the active gcloud account.
dp_ssh() {
  gcloud compute ssh "${CITYFLOW_DATAPROC_HOST}" \
    --zone="${CITYFLOW_DATAPROC_ZONE}" --tunnel-through-iap --quiet "$@"
}

# Copy local files to the master. Last arg is the remote path, relative to the remote home.
dp_scp() {
  local dest="${!#}"
  local n=$(($# - 1))
  gcloud compute scp "${@:1:$n}" "${CITYFLOW_DATAPROC_HOST}:${dest}" \
    --zone="${CITYFLOW_DATAPROC_ZONE}" --tunnel-through-iap --quiet
}
