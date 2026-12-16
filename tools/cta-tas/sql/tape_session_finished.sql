-- SPDX-FileCopyrightText: 2026 CERN
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Finished cta-taped tape sessions, read by cta-tas.
-- Source: influx measurement ctataped_tapeSessionFinished
-- Tags are columns, fields are stored in the JSONB `fields` column.
-- Monthly partitions named tape_session_finished_pYYYYMM, managed by maintenance.run_retention().

CREATE TABLE retention_3m.tape_session_finished (
    time        TIMESTAMPTZ NOT NULL,

    drive_name       TEXT NOT NULL,
    host_name         TEXT,
    instance         TEXT,
    logical_library  TEXT,
    mount_type       TEXT,
    sched_backend    TEXT,
    status           TEXT,
    tape_pool        TEXT,
    vid              TEXT,
    vo               TEXT,
    log_schema_version TEXT,

    fields           JSONB NOT NULL,

    PRIMARY KEY (time, drive_name),

    CONSTRAINT tape_session_finished_fields_check
        CHECK (jsonb_typeof(fields) = 'object')
) PARTITION BY RANGE (time);

CREATE INDEX ON retention_3m.tape_session_finished (time);
CREATE INDEX ON retention_3m.tape_session_finished (drive_name);
CREATE INDEX ON retention_3m.tape_session_finished (host_name);
CREATE INDEX ON retention_3m.tape_session_finished (instance);
CREATE INDEX ON retention_3m.tape_session_finished (logical_library);
CREATE INDEX ON retention_3m.tape_session_finished (mount_type);
CREATE INDEX ON retention_3m.tape_session_finished (sched_backend);
CREATE INDEX ON retention_3m.tape_session_finished (status);
CREATE INDEX ON retention_3m.tape_session_finished (tape_pool);
CREATE INDEX ON retention_3m.tape_session_finished (vid);
CREATE INDEX ON retention_3m.tape_session_finished (vo);
