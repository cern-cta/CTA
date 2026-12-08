# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Alerting checks evaluated over the tape sessions of each tape or drive."""

import logging
from collections import defaultdict
from collections.abc import Iterable, Sequence

from cta.tas.config import JobConfig, Target
from cta.tas.models import Alert, TapeSession

logger = logging.getLogger(__name__)


def evaluate(job: JobConfig, unit: str, session: TapeSession, earlier: Sequence[TapeSession]) -> Alert | None:
    """Evaluate a job for one session of a unit.

    Args:
        job: The job to evaluate.
        unit: The VID or drive name shared by ``session`` and ``earlier``.
        session: The session that may trigger the alert.
        earlier: Older sessions of the same unit within the window, newest first.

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
        target=job.target,
        item=unit,
        sessions=matching,
        threshold_failure=job.threshold_failure,
        threshold_units=job.threshold_units,
    )
    return alert if alert.should_raise else None


def group_by_unit(sessions: Iterable[TapeSession], target: Target) -> dict[str, list[TapeSession]]:
    """Group sessions by VID or drive name, each group sorted oldest first; sessions without one are skipped."""
    groups: defaultdict[str, list[TapeSession]] = defaultdict(list)
    for session in sessions:
        if (unit := session.unit(target)) is not None:
            groups[unit].append(session)
    for history in groups.values():
        history.sort(key=lambda s: s.time)
    return groups


def scan(
    sessions: Sequence[TapeSession],
    jobs: Iterable[JobConfig],
    already_raised: Iterable[tuple[str, str]] = (),
) -> list[Alert]:
    """Run every job over the sessions and return the new alerts.

    Each session is evaluated against the older sessions of its unit, so a condition that occurred within the
    window is detected even when later sessions no longer satisfy it.
    At most one alert is raised per job and unit, and none for ``(job name, unit)`` pairs in ``already_raised``.
    """
    raised = set(already_raised)
    groups = {target: group_by_unit(sessions, target) for target in ("tape", "drive")}
    alerts: list[Alert] = []

    for job in jobs:
        logger.debug("Running job %s", job.name)
        for unit, history in groups[job.target].items():
            if (job.name, unit) in raised:
                logger.debug("Alert %s for %s %s already raised, skipping", job.name, job.target, unit)
                continue
            for i, session in enumerate(history):
                if alert := evaluate(job, unit, session, history[i - 1 :: -1] if i else []):
                    alerts.append(alert)
                    raised.add((job.name, unit))
                    break
    return alerts
