# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Alerting checks evaluated over the tape sessions of each tape or drive."""

import logging
from collections import defaultdict
from collections.abc import Iterable, Sequence
from typing import get_args

from cta.tas.config import JobConfig, ResourceType
from cta.tas.models import Alert, TapeSession

logger = logging.getLogger(__name__)


def evaluate(job: JobConfig, resource_id: str, session: TapeSession, earlier: Sequence[TapeSession]) -> Alert | None:
    """Evaluate a job for one session of a tape or drive.

    Args:
        job: The job to evaluate.
        resource_id: The VID or drive name shared by ``session`` and ``earlier``.
        session: The session that may trigger the alert.
        earlier: Older sessions of the same tape or drive within the window, newest first.

    Returns:
        The alert when the job's thresholds are reached, otherwise None.
    """
    match job.check:
        case "consecutive_failures":
            if not session.failed:
                return None
            matching = [session]
            for other in earlier:
                if other.succeeded:
                    break
                if other.failed:
                    matching.append(other)
        case "mount_count":
            matching = [session, *earlier]
        case "errors":
            if not session.has_any_error(job.error_names):
                return None
            matching = [session, *(s for s in earlier if s.has_any_error(job.error_names))]
        case _:
            raise ValueError(f"Job {job.name!r}: unknown check {job.check!r}")

    alert = Alert(
        job=job.name,
        resource_type=job.resource_type,
        resource_id=resource_id,
        sessions=matching,
        matching_sessions_threshold=job.matching_sessions_threshold,
        distinct_counterpart_ids_threshold=job.distinct_counterpart_ids_threshold,
    )
    return alert if alert.should_raise else None


def group_by_resource(sessions: Iterable[TapeSession], resource_type: ResourceType) -> dict[str, list[TapeSession]]:
    """Group sessions by VID or drive name, each group sorted oldest first; sessions without one are skipped."""
    sessions_by_resource: defaultdict[str, list[TapeSession]] = defaultdict(list)
    for session in sessions:
        if (resource_id := session.resource_id(resource_type)) is not None:
            sessions_by_resource[resource_id].append(session)
    for history in sessions_by_resource.values():
        history.sort(key=lambda s: s.time)
    return sessions_by_resource


def scan(
    sessions: Sequence[TapeSession],
    jobs: Iterable[JobConfig],
    already_raised: Iterable[tuple[str, ResourceType, str]] = (),
) -> list[Alert]:
    """Run every job over the sessions and return the new alerts.

    Each session is evaluated against the older sessions of its tape or drive, so a condition that occurred within the
    window is detected even when later sessions no longer satisfy it.
    At most one alert is raised per job and resource, and none for the ``(job name, resource_type, resource_id)``
    triples in ``already_raised``.
    """
    raised = set(already_raised)
    sessions_by_type = {rtype: group_by_resource(sessions, rtype) for rtype in get_args(ResourceType)}
    alerts: list[Alert] = []

    for job in jobs:
        logger.debug("Running job %s", job.name)
        for resource_id, history in sessions_by_type[job.resource_type].items():
            key = (job.name, job.resource_type, resource_id)
            if key in raised:
                logger.debug("Alert %s for %s %s already raised, skipping", *key)
                continue
            for i, session in enumerate(history):
                earlier = history[i - 1 :: -1] if i else []
                if alert := evaluate(job, resource_id, session, earlier):
                    alerts.append(alert)
                    raised.add(key)
                    break
    return alerts
