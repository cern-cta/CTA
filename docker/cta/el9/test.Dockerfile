# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest@sha256:4c92661780d706bb73f21434d3dab8176ea550c5522e83640ed7699c9243ddd3

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs createrepo epel-release almalinux-release-devel postgresql-server util-linux valgrind && \
    dnf clean all --enablerepo=\*
