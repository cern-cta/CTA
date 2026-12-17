# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Checking the health of the servers of a gRPC service, such as the CTA frontends behind a DNS alias."""

from cta.sdk._native import check_health

__all__ = ["check_health"]
