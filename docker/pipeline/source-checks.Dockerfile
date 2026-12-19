# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:77f4efc262a4d4f15674876eda1cfa99336f4a46723e6b3e8fe1067409d037ec AS cppcheck-build

ARG CPPCHECK_VERSION=2.20.0
# CI uses built-in checks, not custom PCRE1 regex rules (unavailable on EL10).
# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs git-core gcc-c++ make python3 which && \
    dnf clean all --enablerepo=\* && \
    git clone --depth=1 --branch "${CPPCHECK_VERSION}" https://github.com/danmar/cppcheck /tmp/cppcheck && \
    make -C /tmp/cppcheck install MATCHCOMPILER=yes FILESDIR=/usr/share/cppcheck \
        CXXFLAGS="-O2 -DNDEBUG -Wall -Wno-sign-compare -Wno-unused-function" -j 4

FROM docker.io/almalinux/10-minimal:latest@sha256:59186585abee4673468ea8c7167917c76fa7e751206f4903a856d8a23cc3ed5f

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN microdnf install -y --nodocs --setopt=install_weak_deps=0 epel-release && \
    microdnf install -y --nodocs --setopt=install_weak_deps=0 git-core jq patch bat ShellCheck libstdc++ && \
    microdnf clean all

COPY --from=cppcheck-build /usr/bin/cppcheck /usr/bin/cppcheck
COPY --from=cppcheck-build /usr/share/cppcheck /usr/share/cppcheck

# The minimal image has no system Python. Expose the pinned interpreter as both python and python3.
COPY --from=ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/cta/python
ENV UV_PYTHON_BIN_DIR=/opt/cta/bin
ENV PATH="/opt/cta/bin:${PATH}"
COPY .python-version /opt/cta/.python-version
RUN uv python install --default "$(cat /opt/cta/.python-version)"
