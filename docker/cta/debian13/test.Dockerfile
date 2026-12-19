# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# CI installs the packages under test and configures PostgreSQL as root.
FROM debian:13-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2

ARG CTA_DEPENDENCY_REPOSITORY=https://cta-public-repo.web.cern.ch/testing/cta-6/debian

# Preinstall test infrastructure; CTA artifacts still supply their declared library dependencies.
# Remove the slim image's dpkg exclusions after setup so CTA installation tests include manuals and examples.
# OS packages intentionally receive repository fixes on image rebuild.
# hadolint ignore=DL3008
RUN test "$(dpkg --print-architecture)" = amd64 && \
    apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates dpkg-dev postgresql util-linux valgrind && \
    rm -rf /var/lib/apt/lists/* && \
    rm -f /etc/dpkg/dpkg.cfg.d/docker

# Match the build image's unsigned vendored dependency repository.
RUN printf 'deb [arch=amd64 trusted=yes] %s trixie main\n' "$CTA_DEPENDENCY_REPOSITORY" \
    > /etc/apt/sources.list.d/cta-dependencies.list

# PostgreSQL server tools are needed by the scheduler's unit-test fixture.
ENV PATH="/usr/lib/postgresql/17/bin:${PATH}"
