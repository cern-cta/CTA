# SPDX-FileCopyrightText: 2025 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Dockerfile used for building CTA rpms

# CI installs source-package build dependencies at runtime, which requires root.
FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:77f4efc262a4d4f15674876eda1cfa99336f4a46723e6b3e8fe1067409d037ec

# Build helpers must support the distribution Python; newer Python tooling belongs in the Python CI image.
ARG CARGO_CYCLONEDX_VERSION="=0.5.9"
ARG SCCACHE_VERSION="=0.18.0"

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y epel-release dnf-plugins-core git python3-dnf-plugin-versionlock && \
    dnf config-manager --set-enabled crb && \
    dnf install -y gcc gcc-c++ cmake rpm-build make ninja-build \
        systemd-devel clang-tools-extra corrosion && \
    dnf clean all --enablerepo=\*

# Install rustup and nightly toolchain
RUN curl -O https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init && \
    chmod +x rustup-init && \
    ./rustup-init -y --no-modify-path --default-toolchain nightly && \
    rm rustup-init

ENV PATH="/root/.cargo/bin:${PATH}"

# Add cargo-cyclonedx, so that we can generate SBOMs
RUN cargo install cargo-cyclonedx@${CARGO_CYCLONEDX_VERSION}

# Keep the tool installs separate so changing sccache preserves the cargo-cyclonedx layer.
# hadolint ignore=DL3059
RUN cargo install sccache@${SCCACHE_VERSION} --locked --no-default-features

