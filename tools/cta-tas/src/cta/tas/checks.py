# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Alert definitions evaluated over the tape sessions of each tape or drive."""

import logging
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from typing import get_args

from cta.tas.config import AlertConfig, ResourceType
from cta.tas.models import Alert, TapeSession

logger = logging.getLogger(__name__)


def _failure_runs(history: Sequence[TapeSession]) -> Iterator[list[TapeSession]]:
    """Yield the runs of failed sessions not interrupted by a successful one, newest first."""
    run: list[TapeSession] = []
    for session in history:
        if session.succeeded:
            if run:
                yield run
            run = []
        elif session.failed:
            run.append(session)
    if run:
        yield run


def evaluate(alert_config: AlertConfig, resource_id: str, history: Sequence[TapeSession]) -> Alert | None:
    """Evaluate an alert definition over the sessions of one tape or drive.

    Args:
        alert_config: The alert definition to evaluate.
        resource_id: The VID or drive name shared by the sessions.
        history: The sessions of that tape or drive within the window, newest first.

    Returns:
        The alert for the newest set of matching sessions reaching the alert's thresholds, otherwise None.
    """
    match alert_config.type:
        case "consecutive_failures":
            candidates: Iterable[list[TapeSession]] = _failure_runs(history)
        case "mount_count":
            candidates = [list(history)]
        case "errors":
            candidates = [[s for s in history if s.has_any_error(alert_config.error_names)]]
        case _:
            raise ValueError(f"Alert {alert_config.name!r}: unknown type {alert_config.type!r}")

    for matching in candidates:
        alert = Alert(
            name=alert_config.name,
            type=alert_config.type,
            resource_type=alert_config.resource_type,
            resource_id=resource_id,
            sessions=matching,
            matching_sessions_threshold=alert_config.matching_sessions_threshold,
            distinct_counterpart_ids_threshold=alert_config.distinct_counterpart_ids_threshold,
        )
        if alert.should_raise:
            return alert
    return None


def group_by_resource_id(sessions: Iterable[TapeSession], resource_type: ResourceType) -> dict[str, list[TapeSession]]:
    """Group sessions by VID or drive name, each group sorted newest first; sessions without one are skipped."""
    sessions_by_resource_id: defaultdict[str, list[TapeSession]] = defaultdict(list)
    for session in sessions:
        if (resource_id := session.resource_id(resource_type)) is not None:
            sessions_by_resource_id[resource_id].append(session)
    for history in sessions_by_resource_id.values():
        history.sort(key=lambda s: s.time, reverse=True)
    return sessions_by_resource_id


def scan(
    sessions: Sequence[TapeSession],
    alert_configs: Iterable[AlertConfig],
    already_raised: Iterable[tuple[str, ResourceType, str]] = (),
) -> list[Alert]:
    """Evaluate every alert definition over the sessions and return the new alerts.

    Each alert definition sees the whole window of every tape or drive, so a condition that occurred within the
    window is detected even when later sessions no longer satisfy it.
    At most one alert is raised per name and resource, and none for the ``(name, resource_type, resource_id)``
    triples in ``already_raised``.
    """
    raised = set(already_raised)
    sessions_by_resource_type = {rtype: group_by_resource_id(sessions, rtype) for rtype in get_args(ResourceType)}
    alerts: list[Alert] = []

    for alert_config in alert_configs:
        logger.debug("Evaluating alert %s", alert_config.name)
        for resource_id, history in sessions_by_resource_type[alert_config.resource_type].items():
            key = (alert_config.name, alert_config.resource_type, resource_id)
            if key in raised:
                logger.debug("Alert %s for %s %s already raised, skipping", *key)
                continue
            if alert := evaluate(alert_config, resource_id, history):
                alerts.append(alert)
                raised.add(key)
    return alerts
