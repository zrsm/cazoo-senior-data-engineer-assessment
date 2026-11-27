#!/usr/bin/env bash
set -euo pipefail

# Ensure the mounted output directory is writable by the non-root app user.
if [[ -d /output ]]; then
  chown -R appuser:appuser /output 2>/dev/null || true
fi

exec gosu appuser python -m knmi_extremes "$@"
