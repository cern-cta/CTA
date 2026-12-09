#!/bin/bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

usage() {
  echo "Usage: $0 [--cta-version <source version>]"
  echo "Build the Python artifact bundle in build/python (requires uv and initialized protobuf sources)."
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --cta-version)
      [[ $# -ge 2 && -n "$2" ]] || { echo "--cta-version requires a value" >&2; exit 1; }
      # Hatch consumes the shared version variable; keep it inside the Python build boundary.
      export CTA_VERSION_BASE="$2"
      shift 2
      ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 1 ;;
  esac
done

# Requires uv and the initialized protobuf submodule.
# Build wheels from source archives, and clear stale versions before preparing the image input bundle.
uv build --all-packages --clear --out-dir build/python
uv export --locked --all-packages --all-extras --no-default-groups --no-emit-workspace \
  --no-header --no-annotate --output-file build/python/requirements.txt > /dev/null
cp .python-version build/python/.python-version
