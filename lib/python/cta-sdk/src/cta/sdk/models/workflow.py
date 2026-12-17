# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""The workflow events, which disk systems send to CTA with a [WorkflowClient][cta.sdk.workflow.WorkflowClient].

Unlike the other models, they are not resources: they are created to be sent, and have no key.
"""

from cta.sdk._native import Archive, CancelRetrieve, Create, Delete, FileInfo, Requester, Retrieve

__all__ = ["Archive", "CancelRetrieve", "Create", "Delete", "FileInfo", "Requester", "Retrieve"]
