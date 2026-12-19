# SPDX-FileCopyrightText: 2025 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Dockerfile used for building CTA rpms

FROM gitlab-registry.cern.ch/linuxsupport/alma9-base:latest@sha256:4c92661780d706bb73f21434d3dab8176ea550c5522e83640ed7699c9243ddd3

# Build helpers must support the distribution Python; newer Python tooling belongs in the Python CI image.
ARG CARGO_CYCLONEDX_VERSION="=0.5.9"
ARG SCCACHE_VERSION="=0.18.0"

# cta-dev enables clang-format locally. CI runs formatting in source-checks and avoids
# pulling in a second GCC toolchain through clang-tools-extra.
ARG WITH_CLANG_TOOLS

# GCC Toolset ships sanitizer linker libraries separately from the compiler.
# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs epel-release almalinux-release-devel git-core python3-dnf-plugin-versionlock && \
    dnf install -y --nodocs gcc-toolset-14-gcc-c++ \
      gcc-toolset-14-libasan-devel gcc-toolset-14-libubsan-devel gcc-toolset-14-libtsan-devel \
      cmake3 rpm-build dnf-plugins-core make ninja-build \
      systemd-devel corrosion ${WITH_CLANG_TOOLS:+clang-tools-extra} && \
    dnf clean all --enablerepo=\*

# Select GCC 14 for CMake and tools that invoke the compiler directly.
ENV PATH="/opt/rh/gcc-toolset-14/root/usr/bin:${PATH}"
ENV CC="/opt/rh/gcc-toolset-14/root/usr/bin/gcc"
ENV CXX="/opt/rh/gcc-toolset-14/root/usr/bin/g++"

# Match rust-toolchain.toml so rustup can use the checkout without downloading missing components.
# The default profile would also install the offline Rust manuals.
RUN curl --fail --location --proto '=https' --proto-redir '=https' \
      -O https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init && \
    chmod +x rustup-init && \
    ./rustup-init -y --no-modify-path --default-toolchain nightly \
        --profile minimal --component clippy,rustfmt && \
    rm rustup-init

ENV PATH="/root/.cargo/bin:${PATH}"

# cargo-cyclonedx generates the Rust SBOM. Keep both installs and cleanup in one layer
# so the image never stores Cargo's download cache. CI caches its own CARGO_HOME.
RUN cargo install cargo-cyclonedx@${CARGO_CYCLONEDX_VERSION} && \
    cargo install sccache@${SCCACHE_VERSION} --locked --no-default-features && \
    rm -rf /root/.cargo/registry /root/.cargo/git
