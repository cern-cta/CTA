# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Command-line entry point of the Tape Alerting System."""

import logging
from pathlib import Path
from typing import Protocol

import click
from cta.common.config import CtaConfigLoader
from cta.common.logging import configure_logging
from cta.tas import __version__
from cta.tas.actions import CtaAdminAPIs, apply_action
from cta.tas.checks import scan
from cta.tas.config import TasConfig
from cta.tas.models import Alert, AlertRef, TapeSession
lazy from cta.tas.database import TasDatabase

logger = logging.getLogger("cta-tas")


class AlertStore(Protocol):
    def fetch_sessions(self, hours: int) -> list[TapeSession]: ...
    def fetch_raised_alert_ref(self, hours: int) -> set[AlertRef]: ...
    def record_alert(self, alert: Alert) -> None: ...


def run_scan(config: TasConfig, store: AlertStore, apis: CtaAdminAPIs | None, dry_run: bool) -> list[Alert]:
    """Scan the rolling window, react to and record every new alert, and return the new alerts.

    In dry-run mode alerts are only logged; ``apis`` may then be None.
    """
    window = config.rolling_window_hours
    sessions = store.fetch_sessions(window)
    already_raised = store.fetch_raised_alert_ref(window)
    logger.info(
        "Scanning %d session(s) from the last %dh, %d alert(s) already raised",
        len(sessions),
        window,
        len(already_raised),
    )

    alerts = scan(sessions, config.alerts, already_raised)
    for alert in alerts:
        logger.warning(
            "Raising alert %s for %s %s", alert.describe(window), alert.config.resource_type, alert.resource_id
        )
        if dry_run:
            continue
        if alert.config.perform_cta_action and apis is not None:
            apply_action(alert, apis, window)
        store.record_alert(alert)

    logger.info("Scan complete: %d new alert(s)", len(alerts))
    return alerts


@click.command("cta-tas", context_settings={"help_option_names": ["-h", "--help"]})
@click.version_option(__version__, prog_name="cta-tas")
@click.option(
    "--config-file",
    "-C",
    type=click.Path(path_type=Path, dir_okay=False),
    default=CtaConfigLoader.find_default_config_file(project_name="cta", file_name="cta-tas.toml"),
    show_default=True,
    help="Path to the TOML configuration file.",
)
@click.option(
    "--rolling-window-hours",
    "-t",
    type=click.IntRange(min=1),
    help="How many hours back to examine. Overrides the config file.",
)
@click.option("--dry-run", "-d", is_flag=True, help="Log alerts without taking actions or recording them.")
@click.option("--verbose", "-v", count=True, help="Increase log verbosity (-v: INFO, -vv: DEBUG).")
def main(config_file: Path | None, rolling_window_hours: int | None, dry_run: bool, verbose: int) -> None:
    """Tape Alerting System: detect recurring tape and drive failures.

    Reads the finished tape sessions of the selected instances from PostgreSQL, evaluates the configured alerts and
    records new alerts in the tas_alerts_raised table, optionally disabling the tape or putting the drive down.
    """
    if config_file is None:
        raise click.UsageError("No configuration file found; pass --config-file or create /etc/cta/cta-tas.toml")
    try:
        config = (
            CtaConfigLoader(TasConfig)
            .load_from_toml(config_file)
            .set("rolling_window_hours", value=rolling_window_hours)
            .set("logging", "level", value={0: None, 1: "INFO"}.get(verbose, "DEBUG"))
            .get_safe_config()
        )
    except (OSError, ValueError, TypeError) as exc:
        raise click.ClickException(f"Invalid configuration {config_file}: {exc}") from exc

    configure_logging(config.logging)
    if not config.alerts:
        logger.warning("No alerts configured in %s, nothing to do", config_file)
        return
    if dry_run:
        logger.warning("Dry run: no action will be taken and no alert recorded")

    apis = None
    if not dry_run and any(a.perform_cta_action for a in config.alerts):
        try:
            apis = CtaAdminAPIs.from_config(config.cta_admin_apis)
        except ValueError as exc:
            raise click.ClickException(f"Invalid configuration {config_file}: {exc}") from exc

    try:
        with TasDatabase(config.database, config.instance_filter) as store:
            run_scan(config, store, apis, dry_run)
    except ValueError as exc:
        raise click.ClickException(f"Invalid configuration {config_file}: {exc}") from exc


if __name__ == "__main__":
    main()
