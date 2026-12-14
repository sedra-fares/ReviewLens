#!/bin/bash
set -euo pipefail
set +x
umask 077
cd "$(dirname "$0")/.."
if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  echo "Usage: scripts/run-demo.sh {demo|discussion|backup} [--check] [--skip-llm]"
  echo "       scripts/run-demo.sh --check [--skip-llm]"
  exit 0
fi
python=${REVIEWLENS_PYTHON:-"$PWD/.venv/bin/python"}
command -v "$python" >/dev/null || { echo "Install the project Python requirements or set REVIEWLENS_PYTHON." >&2; exit 1; }
exec "$python" -B scripts/demo_runner.py "$@"
