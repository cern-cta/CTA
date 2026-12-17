# cta-tas

The Tape Alerting System (`cta-tas`) detects recurring tape and drive failures from finished cta-taped sessions.

Each run reads the sessions of the instances selected by `instance_filter` finished within the rolling window from the PostgreSQL table `retention_3m.tape_session_finished`, evaluates the configured alerts per tape and per drive, and records each new alert in `retention_3m.tas_alerts_raised`.
An alert already recorded with the same name for the same tape or drive within the window is not raised again.
Alerts with `perform_cta_action = true` also disable the tape or put the drive down, through the admin API of the user scheduler backend or, when one is configured, the repack API that manages it.

The input and output tables are defined in [sql/tape_session_finished.sql](sql/tape_session_finished.sql) and [sql/tas_alerts_raised.sql](sql/tas_alerts_raised.sql), and [cta-tas.example.toml](src/cta/tas/cta-tas.example.toml) documents the configuration and available alert types.

```bash
cta-tas --config-file /etc/cta/cta-tas.toml --dry-run -vv
```

`--dry-run` logs the alerts that would be raised without taking any action or writing to the database.
