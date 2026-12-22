# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import shlex
from types import TracebackType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from system_tests.helpers.hosts import CtaToolsCliHost

# RAII structures that create a temporary entry in the catalogue and clean up after themselves


class TempDiskInstanceSpace:
    def __init__(
        self,
        cta_tools_cli: CtaToolsCliHost,
        dis_name: str,
        di_name: str,
        *,
        free_space_query_url: str = "eosSpace:default",
        refresh_interval: int = 10,
    ) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.dis_name = dis_name
        self.di_name = di_name
        self.free_space_query_url = free_space_query_url
        self.refresh_interval = refresh_interval

    def __enter__(self) -> TempDiskInstanceSpace:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json ds ls")
        self.cta_tools_cli.exec(
            f"cta-admin dis add -n {shlex.quote(self.dis_name)} --di {shlex.quote(self.di_name)} "
            f"-i {self.refresh_interval} -u {shlex.quote(self.free_space_query_url)} "
            "-m 'Add temp disk instance space'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin dis rm -n {shlex.quote(self.dis_name)} --di {shlex.quote(self.di_name)}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json ds ls")
        return False


class TempDiskSystem:
    def __init__(
        self,
        cta_tools_cli: CtaToolsCliHost,
        ds_name: str,
        di_name: str,
        dis_name: str,
        file_regexp: str,
        *,
        targeted_free_space: int = 1,
        sleep_time: int = 20,
    ) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.ds_name = ds_name
        self.di_name = di_name
        self.dis_name = dis_name
        self.file_regexp = file_regexp
        self.targeted_free_space = targeted_free_space
        self.sleep_time = sleep_time

    def __enter__(self) -> TempDiskSystem:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json ds ls")
        self.cta_tools_cli.exec(
            f"cta-admin ds add -n {shlex.quote(self.ds_name)} --di {shlex.quote(self.di_name)} "
            f"--dis {shlex.quote(self.dis_name)} -r {shlex.quote(self.file_regexp)} "
            f"-f {self.targeted_free_space} -s {self.sleep_time} -m 'Add temp disk system'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin ds rm -n {shlex.quote(self.ds_name)}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json ds ls")
        return False


class TempLogicalLibrary:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, ll_name: str, pl_name: str) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.ll_name = ll_name
        self.pl_name = pl_name

    def __enter__(self) -> TempLogicalLibrary:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json ll ls")
        self.cta_tools_cli.exec(
            f"cta-admin ll add --name {self.ll_name} --pl {self.pl_name} --comment 'Add temp logical library'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin ll rm --name {self.ll_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json ll ls")
        return False


class TempPhysicalLibrary:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, pl_name: str) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.pl_name = pl_name

    def __enter__(self) -> TempPhysicalLibrary:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json pl ls")
        self.cta_tools_cli.exec(f"cta-admin pl add --name {self.pl_name} --ma man --mo mod --npcs 3 --npds 4")
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin pl rm --name {self.pl_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json pl ls")
        return False


class TempMountPolicy:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, mp_name: str) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.mp_name = mp_name

    def __enter__(self) -> TempMountPolicy:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json mp ls")
        self.cta_tools_cli.exec(
            f"cta-admin mp add -n {self.mp_name} --ap 2 --aa 2 --rp 2 --ra 1 -m 'Add temp mount policy'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin mp rm --name {self.mp_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json mp ls")
        return False


class TempVirtualOrganization:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, vo_name: str, di_name: str, extra_flags: str = "") -> None:
        self.cta_tools_cli = cta_tools_cli
        self.vo_name = vo_name
        self.di_name = di_name
        self.extra_flags = extra_flags

    def __enter__(self) -> TempVirtualOrganization:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json vo ls")
        self.cta_tools_cli.exec(
            f"cta-admin vo add --vo '{self.vo_name}' --rmd 1 --wmd 1 --di '{self.di_name}' -m 'Add "
            f"temp virtual organization' {self.extra_flags}"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin vo rm --vo {self.vo_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json vo ls")
        return False


class TempStorageClass:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, sc_name: str, vo_name: str, copies: int = 1) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.sc_name = sc_name
        self.vo_name = vo_name
        self.copies = copies

    def __enter__(self) -> TempStorageClass:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json sc ls")
        self.cta_tools_cli.exec(
            f"cta-admin sc add -n {self.sc_name} -c {self.copies} --vo {self.vo_name} -m 'Add temp storage class'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin sc rm --name {self.sc_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json sc ls")
        return False


class TempTapePool:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, tp_name: str, vo_name: str) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.tp_name = tp_name
        self.vo_name = vo_name

    def __enter__(self) -> TempTapePool:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json tp ls")
        self.cta_tools_cli.exec(
            f"cta-admin tp add -n '{self.tp_name}' --vo {self.vo_name} -p 0 -m 'Add temp tape pool'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin tp rm --name {self.tp_name}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json tp ls")
        return False


class TempArchiveRoute:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, sc_name: str, tp_name: str, copynb: int) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.tp_name = tp_name
        self.sc_name = sc_name
        self.copynb = copynb

    def __enter__(self) -> TempArchiveRoute:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json archiveroute ls")
        self.cta_tools_cli.exec(
            f"cta-admin archiveroute add --storageclass '{self.sc_name}' --tapepool {self.tp_name} "
            f"--copynb {self.copynb} -m 'Add temp archive route'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(
            f"cta-admin archiveroute rm --storageclass '{self.sc_name}' --copynb {self.copynb} "
            f"--archiveroutetype DEFAULT"
        )
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json archiveroute ls")
        return False


class TempTape:
    def __init__(self, cta_tools_cli: CtaToolsCliHost, vid: str, ll_name: str, tp_name: str) -> None:
        self.cta_tools_cli = cta_tools_cli
        self.vid = vid
        self.ll_name = ll_name
        self.tp_name = tp_name

    def __enter__(self) -> TempTape:
        self.ls_before = self.cta_tools_cli.exec_with_output("cta-admin --json ta ls --all")
        self.cta_tools_cli.exec(
            f"cta-admin ta add -v {self.vid} --mt LTO9 --ve tempvendor -l {self.ll_name} -t "
            f"{self.tp_name} -f false --purchaseorder temporder -m 'Add temp tape'"
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        self.cta_tools_cli.exec(f"cta-admin ta rm -v {self.vid}")
        assert self.ls_before == self.cta_tools_cli.exec_with_output("cta-admin --json ta ls --all")
        return False
