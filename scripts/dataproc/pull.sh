#!/usr/bin/env bash
# Copy a lake folder from HDFS on the Dataproc master to data/<subpath> on this machine.
# Usage: scripts/dataproc/pull.sh <subpath>
# Example: scripts/dataproc/pull.sh agg/zone_hour
# <subpath> must be under agg/, ref/ or _runs. The local copy replaces data/<subpath>,
# except _runs: run folders are added, so run rows written on this machine stay.
# Set CITYFLOW_DATA_DIR to use another local data dir.
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 <subpath>   (for example agg/zone_hour, ref/zones, _runs)" >&2
  exit 2
fi

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

subpath="${1%/}"
if ! [[ "${subpath}" =~ ^(agg|ref)/[A-Za-z0-9_./=-]+$ || "${subpath}" =~ ^_runs(/[A-Za-z0-9_.=-]+)?$ ]] \
  || [[ "${subpath}" == *..* ]]; then
  echo "bad subpath: ${subpath} (use agg/<name>, ref/<name> or _runs)" >&2
  exit 2
fi

data_dir="${CITYFLOW_DATA_DIR:-${REPO_ROOT}/data}"
lake="${CITYFLOW_DATAPROC_LAKE%/}"
name="$(basename "${subpath}")"
archive="pull-${name}-$$.tgz"
remote_archive="${CITYFLOW_DATAPROC_WORKDIR}/${archive}"
remote_args="$(printf '%q ' "${lake}/${subpath}" "${name}" "${remote_archive}")"

# The remote script comes on stdin and reads its settings from the positional args.
dp_ssh --command="bash -s -- ${remote_args}" <<'REMOTE'
set -euo pipefail
src="$1"; name="$2"; archive="$3"
tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT
mkdir -p "$(dirname "${archive}")"
hdfs dfs -get "${src}" "${tmp}/${name}"
tar -czf "${archive}" -C "${tmp}" "${name}"
echo "packed ${src} ($(du -sh "${tmp}/${name}" | cut -f1)) -> ${archive}"
REMOTE

tmp="$(mktemp -d)"
cleanup() {
  rm -rf "${tmp}"
  dp_ssh --command="rm -f $(printf '%q' "${remote_archive}")" >/dev/null 2>&1 || true
}
trap cleanup EXIT

gcloud compute scp "${CITYFLOW_DATAPROC_HOST}:${remote_archive}" "${tmp}/${archive}" \
  --zone="${CITYFLOW_DATAPROC_ZONE}" --tunnel-through-iap --quiet
tar -xzf "${tmp}/${archive}" -C "${tmp}"

dest="${data_dir}/${subpath}"
mkdir -p "$(dirname "${dest}")"
if [[ "${subpath}" == _runs* ]]; then
  # Run ids are unique, so merging never mixes two runs.
  mkdir -p "${dest}"
  cp -R "${tmp}/${name}/." "${dest}/"
else
  rm -rf "${dest}"
  mv "${tmp}/${name}" "${dest}"
fi
echo "pulled ${lake}/${subpath} -> ${dest} ($(du -sh "${dest}" | cut -f1))"
