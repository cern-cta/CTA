# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""CTA reactions to raised alerts: disabling tapes and putting drives down."""

import logging
from dataclasses import dataclass

from cta.sdk import get_cta_client
from cta.sdk.client.protocol import CtaClient
from cta.sdk.exceptions import CtaSdkError
from cta.sdk.models import TapeState
from cta.tas.config import CtaAdminAPIConfig, CtaAdminAPIsConfig
from cta.tas.models import Alert

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CtaAdminAPIs:
    """The CTA clients of the user and, optionally, repack scheduler backends, with their scheduler namespaces.

    Without a repack client the user client handles every action.
    """

    user: CtaClient
    user_scheduler_namespace: str | None = None
    repack: CtaClient | None = None
    repack_scheduler_namespace: str | None = None

    @classmethod
    def from_config(cls, config: CtaAdminAPIsConfig) -> CtaAdminAPIs:
        def client(api: CtaAdminAPIConfig) -> CtaClient:
            return get_cta_client(
                "GRPC",
                api.endpoint,
                auth_method=api.auth_method,
                jwt_token_file=api.jwt_token_file,
                ca_cert_file=api.ca_cert_file,
                server_name_override=api.server_name_override,
                timeout=config.timeout,
            )

        if not config.repack.is_configured:
            return cls(user=client(config.user))
        return cls(
            user=client(config.user),
            user_scheduler_namespace=config.user.scheduler_namespace,
            repack=client(config.repack),
            repack_scheduler_namespace=config.repack.scheduler_namespace,
        )

    @property
    def for_repacking_tapes(self) -> CtaClient:
        return self.repack or self.user

    def for_scheduler_namespace(self, namespace: str | None) -> CtaClient | None:
        if self.repack is None:
            return self.user
        clients = {self.user_scheduler_namespace: self.user, self.repack_scheduler_namespace: self.repack}
        return clients.get(namespace) if namespace else None


def _disable_tape(alert: Alert, apis: CtaAdminAPIs, reason: str) -> None:
    # The catalogue is shared, so either frontend reports the tape state.
    state = apis.user.tape.get(alert.resource_id).state
    match state:
        case TapeState.ACTIVE:
            apis.user.tape.change_state(alert.resource_id, state=TapeState.DISABLED, reason=reason)
            alert.action = "tape disabled"
        case TapeState.REPACKING:
            # A repacking tape can only move to REPACKING_DISABLED, through the repack backend if there is one.
            apis.for_repacking_tapes.tape.change_state(
                alert.resource_id, state=TapeState.REPACKING_DISABLED, reason=reason
            )
            alert.action = "tape repacking-disabled"
        case _:
            logger.info("Tape %s is already %s, leaving it unchanged", alert.resource_id, state.value)


def _put_drive_down(alert: Alert, apis: CtaAdminAPIs, reason: str) -> None:
    namespace = alert.scheduler_namespace
    if (client := apis.for_scheduler_namespace(namespace)) is None:
        alert.action_error = f"no admin API configured for scheduler namespace {namespace!r}"
        logger.error("Cannot put drive %s down: %s", alert.resource_id, alert.action_error)
        return
    client.drive.down(alert.resource_id, reason=reason)
    alert.action = "drive down"


def apply_action(alert: Alert, apis: CtaAdminAPIs, window_hours: int) -> None:
    """Disable the alerted tape or put the alerted drive down, recording the outcome on the alert.

    With a repack API, repacking tapes are disabled through it and drives are put down through the API of
    the scheduler namespace of their newest matching session; everything else goes through the user API.
    """
    reason = f"[TAS]: {alert.describe(window_hours)}"
    try:
        if alert.config.resource_type == "tape":
            _disable_tape(alert, apis, reason)
        else:
            _put_drive_down(alert, apis, reason)
    except CtaSdkError as exc:
        alert.action_error = str(exc)
        logger.error(  # noqa: TRY400
            "Action for alert %s on %s %s failed: %s",
            alert.config.name,
            alert.config.resource_type,
            alert.resource_id,
            exc,
        )
    else:
        if alert.action:
            logger.info("Action for alert %s: %s %s", alert.config.name, alert.action, alert.resource_id)
