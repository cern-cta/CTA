#!/bin/bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

# Requires uv and the initialized protobuf submodule. CTA_VERSION_BASE optionally selects the version.
# Build wheels from source archives, and clear stale versions before preparing the image input bundle.
uv build --all-packages --clear --out-dir build/python
uv export --locked --all-packages --all-extras --no-default-groups --no-emit-workspace \
  --no-header --no-annotate --output-file build/python/requirements.txt > /dev/null
cp .python-version build/python/.python-version
