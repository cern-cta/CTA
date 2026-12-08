# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""PostgreSQL access: finished tape sessions in, raised alerts out."""

from types import TracebackType
from typing import Any

import psycopg
from cta.tas.config import DatabaseConfig
from cta.tas.models import Alert, TapeSession
from psycopg import sql
from psycopg.rows import DictRow, dict_row

_SESSIONS_QUERY = """
    SELECT time, drive_name, host_name, logical_library, mount_type, status, tape_pool, vid, vo, fields
    FROM {schema}.tape_session_finished
    WHERE instance = %(instance)s AND time > now() - make_interval(hours => %(hours)s)
"""

_RAISED_QUERY = """
    SELECT DISTINCT alert_name, item
    FROM {schema}.tas_alerts_raised
    WHERE instance = %(instance)s AND time > now() - make_interval(hours => %(hours)s)
"""

_INSERT_ALERT = """
    INSERT INTO {schema}.tas_alerts_raised (
        time, instance, alert_name, target, item, session_count, units, mount_ids,
        threshold_failure, threshold_units, action, action_error
    ) VALUES (
        %(time)s, %(instance)s, %(alert_name)s, %(target)s, %(item)s, %(session_count)s, %(units)s, %(mount_ids)s,
        %(threshold_failure)s, %(threshold_units)s, %(action)s, %(action_error)s
    )
"""


class TasDatabase:
    """Connection to the monitoring database, used as a context manager.

    Each recorded alert is committed immediately so that it deduplicates later runs even if this one fails.
    """

    def __init__(self, config: DatabaseConfig, instance: str):
        self._config = config
        self._schema = sql.Identifier(config.schema)
        self._instance = instance
        self._conn: psycopg.Connection[DictRow] | None = None

    def __enter__(self) -> TasDatabase:
        # psycopg ignores parameters set to None, leaving them to libpq's environment and ~/.pgpass defaults.
        cfg = self._config
        self._conn = psycopg.Connection[DictRow].connect(
            host=cfg.host,
            port=cfg.port,
            dbname=cfg.dbname,
            user=cfg.user,
            password=cfg.password,
            sslmode=cfg.sslmode,
            autocommit=True,
            row_factory=dict_row,
        )
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _execute(self, query: str, params: dict[str, Any]) -> psycopg.Cursor[DictRow]:
        if self._conn is None:
            raise RuntimeError("TasDatabase used outside of its context manager")
        return self._conn.execute(sql.SQL(query).format(schema=self._schema), params)  # type: ignore[arg-type]

    def fetch_sessions(self, hours: int) -> list[TapeSession]:
        """Return this instance's tape sessions finished within the last ``hours``."""
        rows = self._execute(_SESSIONS_QUERY, {"instance": self._instance, "hours": hours}).fetchall()
        return [TapeSession.from_row(row) for row in rows]

    def fetch_raised(self, hours: int) -> set[tuple[str, str]]:
        """Return the ``(alert name, item)`` pairs raised for this instance within the last ``hours``."""
        rows = self._execute(_RAISED_QUERY, {"instance": self._instance, "hours": hours}).fetchall()
        return {(row["alert_name"], row["item"]) for row in rows}

    def record_alert(self, alert: Alert) -> None:
        self._execute(
            _INSERT_ALERT,
            {
                "time": alert.time,
                "instance": self._instance,
                "alert_name": alert.job,
                "target": alert.target,
                "item": alert.item,
                "session_count": len(alert.sessions),
                "units": alert.units,
                "mount_ids": alert.mount_ids,
                "threshold_failure": alert.threshold_failure,
                "threshold_units": alert.threshold_units,
                "action": alert.action,
                "action_error": alert.action_error,
            },
        )
