# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# The oldest platform supported: the native module of cta-sdk works with its glibc and the later ones.
FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest@sha256:4c92661780d706bb73f21434d3dab8176ea550c5522e83640ed7699c9243ddd3

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y epel-release dnf-plugins-core && \
    dnf config-manager --set-enabled crb && \
    dnf install -y git curl jq python3 bat graphviz gcc protobuf-compiler \
        clang krb5-devel krb5-server krb5-workstation && \
    dnf clean all --enablerepo=\*

# Rust toolchain for the native module of cta-sdk
RUN curl -O https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init && \
    chmod +x rustup-init && \
    ./rustup-init -y --no-modify-path --default-toolchain nightly --profile minimal \
        --component clippy,rustfmt,rust-docs && \
    rm rustup-init
ENV PATH="/root/.cargo/bin:${PATH}"

# Put the pinned Python first on PATH without replacing /usr/bin/python3, which OS tools use.
COPY --from=ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/cta/python
ENV UV_PYTHON_BIN_DIR=/opt/cta/bin
ENV PATH="/opt/cta/bin:${PATH}"
COPY .python-version /opt/cta/.python-version
RUN uv python install --default "$(cat /opt/cta/.python-version)"
