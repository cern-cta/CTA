# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:77f4efc262a4d4f15674876eda1cfa99336f4a46723e6b3e8fe1067409d037ec

ARG CARGO_DENY_VERSION="=0.20.2"
ARG CARGO_MACHETE_VERSION="=0.9.2"
ARG CARGO_NEXTEST_VERSION="=0.9.145"
ARG CARGO_SONAR_VERSION="=1.6.0"
ARG CARGO_LLVM_COV_VERSION="=0.9.1"
ARG TAPLO_VERSION="=0.10.0"

# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3041
RUN dnf install -y --nodocs epel-release dnf-plugins-core && \
    dnf config-manager --set-enabled crb && \
    dnf install -y --nodocs git-core curl jq python3 bat gcc gcc-c++ make \
        openssl-devel pkgconf-pkg-config protobuf-compiler && \
    dnf clean all --enablerepo=\*

# Coverage needs llvm-tools-preview in addition to the components in rust-toolchain.toml.
# Hard-link identical copies of libLLVM so rustc and the coverage tools can each use their expected path.
RUN curl -O https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init && \
    chmod +x rustup-init && \
    ./rustup-init -y --no-modify-path --default-toolchain nightly --profile minimal \
        --component clippy,rustfmt,llvm-tools-preview && \
    hardlink --ignore-time --respect-name /root/.rustup/toolchains && \
    rm rustup-init

ENV PATH="/root/.cargo/bin:${PATH}"

# Add other Rust code checking tools
RUN cargo install cargo-deny@${CARGO_DENY_VERSION} \
                  cargo-llvm-cov@${CARGO_LLVM_COV_VERSION} \
                  cargo-machete@${CARGO_MACHETE_VERSION} \
                  cargo-nextest@${CARGO_NEXTEST_VERSION} \
                  cargo-sonar@${CARGO_SONAR_VERSION} \
                  taplo-cli@${TAPLO_VERSION} && \
    rm -rf /root/.cargo/registry /root/.cargo/git /tmp/cargo-install*
