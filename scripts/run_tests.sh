#!/usr/bin/env bash
# Run the full pfdb test suite with the standard library (no third-party deps).
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHONPATH="${PWD}${PYTHONPATH:+:${PYTHONPATH}}" \
  python3 -m unittest discover -s tests -p 'test_*.py' -v "$@"
