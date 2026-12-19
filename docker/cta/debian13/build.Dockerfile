# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Build from the repository root: podman build -f docker/cta/debian13/build.Dockerfile .
# CI installs source-package build dependencies at runtime, which requires root.
FROM debian:13-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2

# Build helpers must support the distribution Python; newer Python tooling belongs in the Python CI image.
ARG CTA_DEPENDENCY_REPOSITORY=https://cta-public-repo.web.cern.ch/testing/cta-6/debian
ARG CARGO_CYCLONEDX_VERSION="=0.5.9"
ARG SCCACHE_VERSION="=0.18.0"

# Base build tools belong in the image; build-essential also supplies dpkg-dev.
# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3008
RUN test "$(dpkg --print-architecture)" = amd64 && \
    apt-get update && apt-get install -y --no-install-recommends \
      build-essential fakeroot ca-certificates python3 curl && \
    rm -rf /var/lib/apt/lists/*

# This repository is intentionally unsigned until repository signing is deployed.
RUN printf 'deb [arch=amd64 trusted=yes] %s trixie main\n' "$CTA_DEPENDENCY_REPOSITORY" \
    > /etc/apt/sources.list.d/cta-dependencies.list

# Backported debhelper restores stop-on-removal handling when --no-start is used.
# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3008
RUN printf 'deb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg] https://deb.debian.org/debian trixie-backports main\n' \
      > /etc/apt/sources.list.d/debian-backports.list && \
    apt-get update && apt-get install -y --no-install-recommends -t trixie-backports debhelper && \
    rm -rf /var/lib/apt/lists/*

COPY project.json /opt/cta/project.json
COPY scripts/project-json/generate_build_requires.py /opt/cta/scripts/project-json/generate_build_requires.py
RUN apt-get update && apt-get satisfy -y --no-install-recommends \
      "$(python3 /opt/cta/scripts/project-json/generate_build_requires.py --platform debian13)" && \
    rm -rf /var/lib/apt/lists/*

# Match rust-toolchain.toml so rustup can use the checkout without downloading missing components.
# The default profile would also install the offline Rust manuals.
RUN curl --fail --location --proto '=https' --proto-redir '=https' \
      https://static.rust-lang.org/rustup/dist/x86_64-unknown-linux-gnu/rustup-init \
      -o /tmp/rustup-init && chmod +x /tmp/rustup-init && \
    /tmp/rustup-init -y --no-modify-path --default-toolchain nightly \
        --profile minimal --component clippy,rustfmt && \
    rm /tmp/rustup-init
ENV PATH="/root/.cargo/bin:${PATH}"

# cargo-cyclonedx generates the Rust SBOM. Keep both installs and cleanup in one layer
# so the image never stores Cargo's download cache. CI caches its own CARGO_HOME.
RUN cargo install cargo-cyclonedx@${CARGO_CYCLONEDX_VERSION} && \
    cargo install sccache@${SCCACHE_VERSION} --locked --no-default-features && \
    rm -rf /root/.cargo/registry /root/.cargo/git

# PostgreSQL server tools are needed by the scheduler's unit-test fixture.
ENV PATH="/usr/lib/postgresql/17/bin:${PATH}"
