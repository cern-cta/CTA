# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import entry_log
from cta.sdk.daos.cta_admin._wrapper import FLAG, CtaAdminWrapper
from cta.sdk.daos.protocols import TapeDao
from cta.sdk.models import LabelFormat, Tape, TapeLog, TapeMetadata, TapeState, TapeStatistics, VerificationStatus

# The protobuf names are not all in upper case.
_LABEL_FORMATS: dict[str, LabelFormat] = {
    "CTA": LabelFormat.CTA,
    "OSM": LabelFormat.OSM,
    "Enstore": LabelFormat.ENSTORE,
    "EnstoreLarge": LabelFormat.ENSTORE_LARGE,
}


def _tape_log(raw_log: dict[str, Any] | None) -> TapeLog | None:
    """Convert a cta-admin tape log (`labelLog`, ...), absent if the operation never took place."""
    if not raw_log:
        return None
    return TapeLog(raw_log["drive"], datetime.fromtimestamp(int(raw_log["time"]), tz=UTC))


class TapeDaoCtaAdmin(TapeDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "tape"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> Tape:
        verification_status = VerificationStatus.from_json(raw_data["verificationStatus"])

        return Tape(
            vid=raw_data["vid"],
            media_type_name=raw_data["mediaType"],
            vendor=raw_data["vendor"],
            purchase_order=raw_data["purchaseOrder"],
            logical_library_name=raw_data["logicalLibrary"],
            physical_library_name=raw_data["physicalLibrary"],
            tape_pool_name=raw_data["tapepool"],
            virtual_organization_name=raw_data["vo"],
            encryption_key_name=r if (r := raw_data["encryptionKeyName"]) else None,
            capacity=int(raw_data["capacity"]),
            format=_LABEL_FORMATS[raw_data["labelFormat"]],
            state=TapeState[raw_data["state"]],
            state_reason=raw_data["stateReason"],
            verification_status=verification_status,
            statistics=TapeStatistics(
                physical_usage=int(raw_data["occupancy"]),
                logical_usage=int(raw_data["masterDataInBytes"]),
                is_dirty=raw_data["dirty"],
                last_fseq=int(raw_data["lastFseq"]),
                is_full=raw_data["full"],
                file_count=int(raw_data["nbMasterFiles"]),
            ),
            metadata=TapeMetadata(
                entry_log(raw_data["creationLog"]),
                entry_log(raw_data["lastModificationLog"]),
                raw_data["comment"],
                label=_tape_log(raw_data.get("labelLog")),
                last_write=_tape_log(raw_data.get("lastWrittenLog")),
                last_read=_tape_log(raw_data.get("lastReadLog")),
                update_state_time=datetime.fromtimestamp(int(raw_data["stateUpdateTime"]), tz=UTC),
                update_state_info=raw_data["stateModifiedBy"],
                write_mount_count=int(raw_data["writeMountCount"]),
                read_mount_count=int(raw_data["readMountCount"]),
            ),
        )

    @override
    def get(self, vid: str, /) -> Tape:
        return self.raw_data_to_resource(self._wrapper.get("tape", {"vid": vid}))

    @override
    def list(
        self,
        /,
        *,
        media_type_name: str | None = None,
        vendor: str | None = None,
        logical_library_name: str | None = None,
        tape_pool_name: str | None = None,
        virtual_organization_name: str | None = None,
        full: bool | None = None,
        disk_file_ids: Iterable[str] | None = None,
        state: TapeState | None = None,
        purchase_order: str | None = None,
        physical_library_name: str | None = None,
        missing_file_copies: bool = False,
    ) -> Iterator[Tape]:
        if disk_file_ids is not None:
            # this will be removed when the cta-admin backend is removed, and the frontend will handle this filtering.
            raise NotImplementedError("the cta-admin backend cannot filter tapes by disk file ID")

        filters = {}
        filters |= {} if media_type_name is None else {"mediatype": media_type_name}
        filters |= {} if vendor is None else {"vendor": vendor}
        filters |= {} if logical_library_name is None else {"logicallibrary": logical_library_name}
        filters |= {} if tape_pool_name is None else {"tapepool": tape_pool_name}
        filters |= {} if virtual_organization_name is None else {"virtualorganisation": virtual_organization_name}
        filters |= {} if full is None else {"full": str(full).lower()}
        filters |= {} if state is None else {"state": state.name}
        filters |= {} if purchase_order is None else {"purchaseorder": purchase_order}
        filters |= {} if physical_library_name is None else {"physicallibrary": physical_library_name}
        filters |= {"missingfilecopies": FLAG} if missing_file_copies is True else {}
        if not filters:
            filters = {"all": FLAG}

        yield from (
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.iter(self.resource_type, filters=filters)
        )

    @override
    def delete(self, vid: str, /) -> None:
        self._wrapper.delete(self.resource_type, {"vid": vid})

    @override
    def reclaim(self, vid: str, /) -> None:
        self._wrapper.reclaim(self.resource_type, {"vid": vid})

    @override
    def create(
        self,
        vid: str,
        /,
        *,
        media_type_name: str,
        vendor: str,
        logical_library_name: str,
        tape_pool_name: str,
        full: bool = False,
        purchase_order: str | None = None,
        comment: str,
    ) -> None:
        data = {
            "mediatype": media_type_name,
            "vendor": vendor,
            "logicallibrary": logical_library_name,
            "tapepool": tape_pool_name,
            "full": str(full).lower(),
        }
        data |= {} if purchase_order is None else {"purchaseorder": purchase_order}
        data |= {"comment": comment}
        self._wrapper.create(
            self.resource_type,
            {
                "vid": vid,
            },
            data=data,
        )

    @override
    def update(
        self,
        vid: str,
        /,
        *,
        media_type_name: str | None = None,
        vendor: str | None = None,
        logical_library_name: str | None = None,
        tape_pool_name: str | None = None,
        verification_status: VerificationStatus | None = None,
        full: bool | None = None,
        purchase_order: str | None = None,
        dirty: bool | None = None,
        encryption_key_name: str | None = None,
        comment: str | None = None,
    ) -> None:
        data = {}
        data |= {} if media_type_name is None else {"mediatype": media_type_name}
        data |= {} if vendor is None else {"vendor": vendor}
        data |= {} if logical_library_name is None else {"logicallibrary": logical_library_name}
        data |= {} if tape_pool_name is None else {"tapepool": tape_pool_name}
        data |= {} if verification_status is None else {"verificationstatus": verification_status.to_json()}
        data |= {} if full is None else {"full": str(full).lower()}
        data |= {} if purchase_order is None else {"purchaseorder": purchase_order}
        data |= {} if dirty is None else {"dirtybit": str(dirty).lower()}
        data |= {} if encryption_key_name is None else {"encryptionkeyname": encryption_key_name}
        data |= {} if comment is None else {"comment": comment}

        self._wrapper.update(
            self.resource_type,
            {
                "vid": vid,
            },
            data=data,
        )

    @override
    def change_state(
        self,
        vid: str,
        /,
        *,
        state: TapeState,
        reason: str,
    ) -> None:
        self._wrapper.update(self.resource_type, {"vid": vid}, data={"state": state.name, "reason": reason})
