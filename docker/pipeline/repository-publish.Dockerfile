# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:77f4efc262a4d4f15674876eda1cfa99336f4a46723e6b3e8fe1067409d037ec

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y epel-release dnf-plugins-core && \
    dnf config-manager --set-enabled crb && \
    dnf install -y git curl jq python3 krb5-workstation rsync openssh-clients xrootd-client && \
    dnf clean all --enablerepo=\*

# Verify the client tools without contacting a repository or obtaining credentials.
RUN command -v kinit && command -v xrdfs && command -v xrdcp && \
    dnf repoquery --help >/dev/null
