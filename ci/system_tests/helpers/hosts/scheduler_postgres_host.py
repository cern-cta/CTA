# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Mapping
from typing import Any

from system_tests.helpers.connections.remote_connection import RemoteConnection

from .remote_host import RemoteHost


def sql_literal(value: Any) -> str:
    """Return the SQL literal for one Python value."""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


class SchedulerPostgresHost(RemoteHost):
    """The postgres scheduler DB pod.

    Only present when the postgres scheduler is deployed: see the `scheduler_postgres` fixture,
    which skips a test rather than handing back a host that does not exist.
    """

    def __init__(self, conn: RemoteConnection) -> None:
        super().__init__(conn)

    def run_sql(self, sql: str) -> str:
        """Run one statement against the scheduler DB and return its unaligned, header-less output."""
        # POSTGRES_USER and POSTGRES_DB are set as environment variables on the scheduler postgres pod
        return self.exec_with_output(
            f'psql -q -t -A -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "{sql}"'
        )

    def insert_row(
        self,
        table: str,
        values: Mapping[str, Any],
        *,
        returning: str | None = "JOB_ID",
        on_conflict_do_nothing: bool = False,
    ) -> str:
        """Insert one row from a column name to value mapping, and return the `returning` column.

        Useful for seeding e.g. the failed job queues directly, to exercise failure scenarios which
        cannot be triggered reliably by driving an actual archive/retrieve through the system. See
        system_tests.helpers.scheduler_rows for the seed rows of the job queues. Pass
        returning=None for a row with no generated id to read back.
        """
        # The statement is built from the literals the callers define; a table/column name cannot be
        # bound as a query parameter anyway
        columns = ", ".join(values)
        literals = ", ".join(sql_literal(value) for value in values.values())
        sql = f"INSERT INTO {table} ({columns}) VALUES ({literals})"  # noqa: S608
        if on_conflict_do_nothing:
            sql += " ON CONFLICT DO NOTHING"
        if returning is None:
            self.run_sql(sql)
            return ""
        result = self.run_sql(sql + f" RETURNING {returning}")
        assert result.isdigit(), f"unexpected {returning} returned by the insert into {table}: '{result}'"
        return result
