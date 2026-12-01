#!/usr/bin/env bash
# Download TLC Parquet files on the Dataproc master and put them in the HDFS lake.
# Usage: scripts/dataproc/stage_raw.sh <service> <YYYY-MM> [<YYYY-MM>]
# The second month is the inclusive end of the range. Files that exist in HDFS are skipped.
# The zone lookup CSV goes to <lake>/raw/zones/.
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
  echo "usage: $0 <service> <YYYY-MM> [<YYYY-MM>]" >&2
  exit 2
fi

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

service="$1"
start="$2"
end="${3:-$2}"

# Prefixes match TLC_SERVICES in src/cityflow/config.py.
case "${service}" in
  yellow) prefix="yellow_tripdata" ;;
  green) prefix="green_tripdata" ;;
  fhv) prefix="fhv_tripdata" ;;
  fhvhv) prefix="fhvhv_tripdata" ;;
  *)
    echo "unknown service: ${service} (use yellow, green, fhv, fhvhv)" >&2
    exit 2
    ;;
esac

for m in "${start}" "${end}"; do
  if ! [[ "${m}" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ ]]; then
    echo "bad month: ${m} (use YYYY-MM)" >&2
    exit 2
  fi
done
if [[ "${start}" > "${end}" ]]; then
  echo "start month ${start} is after end month ${end}" >&2
  exit 2
fi

# Build the list of file names, start to end inclusive.
files=""
y=$((10#${start%-*}))
mo=$((10#${start#*-}))
while :; do
  ym="$(printf '%04d-%02d' "${y}" "${mo}")"
  files+=" ${prefix}_${ym}.parquet"
  [[ "${ym}" == "${end}" ]] && break
  mo=$((mo + 1))
  if ((mo > 12)); then
    mo=1
    y=$((y + 1))
  fi
done

lake="${CITYFLOW_DATAPROC_LAKE%/}"
remote_args="$(printf '%q ' "${lake}" "${service}" "${CITYFLOW_TLC_BASE_URL}")${files}"

# The remote script comes on stdin and reads its settings from the positional args.
dp_ssh --command="bash -s -- ${remote_args}" <<'REMOTE'
set -euo pipefail
lake="$1"; service="$2"; base="$3"; shift 3
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

stage() {  # stage <url> <hdfs dir> <file name>
  local url="$1" dir="$2" name="$3"
  if hdfs dfs -test -e "${dir}/${name}"; then
    echo "skip ${dir}/${name} (exists)"
    return 0
  fi
  echo "get  ${url}"
  if ! curl -fsSL --retry 3 -o "${tmp}/${name}" "${url}"; then
    echo "FAIL download ${url}" >&2
    rm -f "${tmp}/${name}"
    return 1
  fi
  hdfs dfs -mkdir -p "${dir}"
  hdfs dfs -put -f "${tmp}/${name}" "${dir}/${name}"
  rm -f "${tmp}/${name}"
  echo "put  ${dir}/${name}"
}

rc=0
for name in "$@"; do
  stage "${base}/trip-data/${name}" "${lake}/raw/tlc/${service}" "${name}" || rc=1
done
stage "${base}/misc/taxi_zone_lookup.csv" "${lake}/raw/zones" "taxi_zone_lookup.csv" || rc=1
exit "${rc}"
REMOTE
