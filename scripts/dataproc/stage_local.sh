#!/usr/bin/env bash
# Copy a local file to the Dataproc master and put it in the HDFS lake.
# Usage: scripts/dataproc/stage_local.sh <local path> <lake subpath>
# A lake subpath that ends in "/" is a folder: the file keeps its name.
# Example: scripts/dataproc/stage_local.sh data/raw/weather/central_park_2024.csv raw/weather/
# The put overwrites the file in HDFS (-f).
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <local path> <lake subpath>" >&2
  exit 2
fi

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

src="$1"
subpath="$2"
if [[ ! -f "${src}" ]]; then
  echo "no such file: ${src}" >&2
  exit 2
fi

name="$(basename "${src}")"
lake="${CITYFLOW_DATAPROC_LAKE%/}"
subpath="${subpath#/}"
if [[ "${subpath}" == */ || -z "${subpath}" ]]; then
  dest="${lake}/${subpath}${name}"
else
  dest="${lake}/${subpath}"
fi
remote_dir="${CITYFLOW_DATAPROC_WORKDIR}/stage"

dp_ssh --command="mkdir -p ${remote_dir}"
dp_scp "${src}" "${remote_dir}/${name}"

remote_args="$(printf '%q ' "${remote_dir}/${name}" "${dest}")"
dp_ssh --command="bash -s -- ${remote_args}" <<'REMOTE'
set -euo pipefail
file="$1"; dest="$2"
trap 'rm -f "${file}"' EXIT
hdfs dfs -mkdir -p "$(dirname "${dest}")"
hdfs dfs -put -f "${file}" "${dest}"
echo "put  ${dest} ($(hdfs dfs -du -s "${dest}" | awk '{print $1}') bytes)"
REMOTE
