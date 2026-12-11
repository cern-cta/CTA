# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Callable, Iterable, Iterator
from dataclasses import asdict
from typing import Any, override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.protocols import TapeFileDao
from cta.sdk.daos.protocols._file_identity import ArchiveFileIdentity, DiskFileIdentity, file_identity
from cta.sdk.exceptions import BackendError, ResourceNotFoundError
from cta.sdk.models import TapeFile


def file_matcher(args: tuple[object, ...]) -> tuple[Callable[[TapeFile], bool], dict[str, Any]]:
    """Resolve the "by archive id" / "by disk file" overloads into a predicate.

    Returns:
        The predicate and the identity as a dict, for error reporting.

    Raises:
        TypeError: If `args` matches neither overload (see `file_identity`).
    """
    identity = file_identity(args)
    match identity:
        case ArchiveFileIdentity(archive_id):
            return (lambda f: f.archive_id == archive_id), asdict(identity)
        case DiskFileIdentity(disk_file_id, disk_instance_name):
            return (
                lambda f: f.disk_file.id == disk_file_id and f.disk_file.disk_instance_name == disk_instance_name
            ), asdict(identity)


class TapeFileDaoMock(TapeFileDao):
    """Mock implementation of the tape file Dao.

    Note:
        Tape files are keyed on disk by (archive_id, vid, fseq), but the Dao looks them up by
        (archive_id, vid) or by disk file, so every operation scans the directory rather than
        addressing a file directly. Prefer `list` over repeated `get`, as with the CTA_ADMIN backend.
    """

    resource_type = TapeFile

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def get_all_copies(self, *args: Any) -> tuple[TapeFile, ...]:
        matches, identity = file_matcher(args)
        copies = tuple(tape_file for tape_file in self._handler.iter(self.resource_type) if matches(tape_file))
        if not copies:
            raise ResourceNotFoundError(self._handler.class_to_dir_name(self.resource_type), identity)
        return copies

    @override
    def get(self, *args: Any, vid: str) -> TapeFile:
        matches, identity = file_matcher(args)
        try:
            return next(
                tape_file
                for tape_file in self._handler.iter(self.resource_type)
                if matches(tape_file) and tape_file.vid == vid
            )
        except StopIteration as e:
            raise ResourceNotFoundError(
                self._handler.class_to_dir_name(self.resource_type), {**identity, "vid": vid}
            ) from e

    @override
    def list(
        self,
        *,
        vid: str | None = None,
        disk_file_ids: Iterable[str] | None = None,
        disk_instance_name: str | None = None,
    ) -> Iterator[TapeFile]:
        ids = None if disk_file_ids is None else set(disk_file_ids)
        # The same checks as the frontend and the catalogue
        if vid is None and ids is None and disk_instance_name is None:
            raise BackendError("Must specify at least one search option", 1, "tapefile ls")
        if ids is not None and disk_instance_name is None:
            raise BackendError("Disk file IDs are ambiguous without disk instance name", 1, "tapefile ls")

        yield from (
            tape_file
            for tape_file in self._handler.iter(self.resource_type)
            if (vid is None or tape_file.vid == vid)
            and (ids is None or tape_file.disk_file.id in ids)
            and (disk_instance_name is None or tape_file.disk_file.disk_instance_name == disk_instance_name)
        )

    @override
    def delete(self, *args: Any, vid: str, reason: str) -> None:
        copies = self.get_all_copies(*args)
        if len(copies) == 1:
            raise BackendError("This file has only one copy", 1, args)

        tape_file = self.get(*args, vid=vid)
        self._handler.delete(self.resource_type, tape_file.archive_id, tape_file.vid, tape_file.fseq)
