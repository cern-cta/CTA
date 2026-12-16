-- SPDX-FileCopyrightText: 2026 CERN
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Alerts raised by cta-tas, one row per (alert name, tape or drive) alert.
-- Read back by cta-tas to avoid raising the same alert twice within its rolling window, and by dashboards.
-- Monthly partitions named tas_alerts_raised_pYYYYMM, managed by maintenance.run_retention().

CREATE TABLE retention_3m.tas_alerts_raised (
    time                                 TIMESTAMPTZ NOT NULL,

    instance                             TEXT NOT NULL,
    alert_name                           TEXT NOT NULL,     -- name of the cta-tas alert definition
    alert_type                           TEXT NOT NULL,     -- 'consecutive_failures', 'session_count' or 'session_errors'
    resource_type                        TEXT NOT NULL,     -- 'tape' or 'drive'
    resource_id                          TEXT NOT NULL,     -- VID or drive name

    session_count                        INTEGER NOT NULL,  -- number of sessions matching the alert definition
    counterpart_ids                      TEXT[] NOT NULL,   -- distinct drives (tape alert) or VIDs (drive alert) involved
    mount_ids                            TEXT[] NOT NULL,   -- mount IDs of the matching sessions, newest first
    min_matching_sessions                INTEGER NOT NULL,
    min_distinct_counterparts            INTEGER NOT NULL,

    action                               TEXT,              -- 'tape disabled', 'tape repacking-disabled', 'drive down', or NULL when no action was taken
    action_error                         TEXT,              -- error reported by CTA when the action failed

    PRIMARY KEY (time, alert_name, resource_type, resource_id, instance),

    CONSTRAINT tas_alerts_raised_resource_type_check CHECK (resource_type IN ('tape', 'drive'))
) PARTITION BY RANGE (time);

CREATE INDEX ON retention_3m.tas_alerts_raised (time);
CREATE INDEX ON retention_3m.tas_alerts_raised (instance, alert_name, resource_id, time);
CREATE INDEX ON retention_3m.tas_alerts_raised (resource_type, resource_id);
