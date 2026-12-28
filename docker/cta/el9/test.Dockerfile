# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest@sha256:7493b374badc9ac2ff0474287edc336c7c65e3b3bea09615c32b17c27fb06772

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs createrepo epel-release almalinux-release-devel postgresql-server util-linux valgrind && \
    dnf clean all --enablerepo=\*
