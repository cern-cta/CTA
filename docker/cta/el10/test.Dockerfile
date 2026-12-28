# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# CI installs the packages under test and configures PostgreSQL as root.
FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:b6c5631361fda17195a2721ace032864969dd94d6568ed932cc60d6bde5dda41

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs createrepo_c epel-release postgresql-server util-linux valgrind && \
    dnf clean all --enablerepo=\*
