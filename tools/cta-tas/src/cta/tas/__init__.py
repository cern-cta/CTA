# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tape Alerting System: detect recurring tape and drive failures from finished tape sessions."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("cta-tas")
except PackageNotFoundError:
    __version__ = "UNKNOWN"
