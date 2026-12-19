#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Source this file before building or publishing the docs.
# It installs the Python dependencies pinned in this checkout's uv.lock.

set -euo pipefail

export UV_PROJECT_ENVIRONMENT="$CI_PROJECT_DIR/.venv"
uv sync --locked --only-group docs
export PATH="$UV_PROJECT_ENVIRONMENT/bin:$PATH"
# Make repository Markdown extensions importable by mike and Zensical.
export PYTHONPATH="$CI_PROJECT_DIR${PYTHONPATH:+:$PYTHONPATH}"
