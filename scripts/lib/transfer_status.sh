#!/bin/bash

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Package managers and Buildah share exit codes for download and configuration failures.
# Reserve EX_TEMPFAIL for transport errors after the tool's own retries are exhausted.
with_transfer_status() (
  if [[ "${GITLAB_CI:-}" != true ]]; then
    exec "$@"
  fi

  set -o pipefail
  local log status=0
  log=$(mktemp) || return 1
  trap 'rm -f "$log"' EXIT
  "$@" 2>&1 | tee "$log" || status=$?
  if (( status == 0 )); then
    return 0
  fi

  # Ignore earlier warnings, such as a mirror failure followed by a successful download.
  if tail -n 20 "$log" | grep -Ei \
    -e 'curl( error|:) \((5|6|7|18|28|52|55|56)\)' \
    -e 'temporary failure (in name resolution|resolving)|could not resolve host|failed to connect to' \
    -e 'connection (timed out|reset by peer|refused)|i/o timeout|no route to host' \
    -e '(status code:?|returned error:|failed to fetch [^ ]+) +(408|429|500|502|503|504)\b' \
    >/dev/null; then
    echo "Transient transfer failure detected." >&2
    return 75
  fi
  return "$status"
)
