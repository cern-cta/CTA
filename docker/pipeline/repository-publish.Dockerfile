# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:b6c5631361fda17195a2721ace032864969dd94d6568ed932cc60d6bde5dda41

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs epel-release && \
    dnf install -y --nodocs krb5-workstation openssh-clients xrootd-client && \
    dnf clean all --enablerepo=\*

# Verify the client tools without contacting a repository or obtaining credentials.
RUN command -v kinit && command -v ssh && command -v xrdfs && command -v xrdcp && \
    dnf repoquery --help >/dev/null
