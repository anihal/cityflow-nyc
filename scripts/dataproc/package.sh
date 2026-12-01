#!/usr/bin/env bash
# Build dist/cityflow.zip with the cityflow package, for spark-submit --py-files.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${REPO_ROOT}/dist/cityflow.zip"

mkdir -p "${REPO_ROOT}/dist"
rm -f "${OUT}"
(cd "${REPO_ROOT}/src" && zip -qr "${OUT}" cityflow -x '*__pycache__*' '*.pyc')
echo "built ${OUT}"
