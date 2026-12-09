# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Few notes on decisions that may seem strange at first sight:
# - Alma10-minimal vs alma. The minimal image is significantly smaller. The main difference is that it comes with microdnf instead of dnf
# - We install and remove cta-release in the same layer to minimise image size. Putting it in the base image would increase the image size substantially
# - note sharing=locked and id for concurrency (dnf caching is not thread safe)
# - Base-image digests are updated by Renovate; repository packages receive fixes on rebuild
# - dnf clean is unnecessary because the package caches are BuildKit cache mounts and are not committed to the image
# - package_context is an external BuildKit build context supplied by the build command
# - Containers log to stdout by default. The CI deployment overrides this command to exercise file logging and mirrors that file to stdout

# =========================================================================
# CERN CA CERTIFICATES
# =========================================================================
FROM gitlab-registry.cern.ch/linuxsupport/alma10-base:latest@sha256:7002f355b8da9e81c9118bf247a2a02722c04e8ecb4c95a360d4be030463b3c2 AS cern-ca

# =========================================================================
# GRPC HEALTH PROBE
# =========================================================================
FROM docker.io/almalinux/10-minimal:latest@sha256:59186585abee4673468ea8c7167917c76fa7e751206f4903a856d8a23cc3ed5f AS grpc-health-probe

# Download once for frontend readiness checks and tools-image diagnostics.
RUN curl -fL --proto "=https" --proto-redir "=https" \
    https://github.com/grpc-ecosystem/grpc-health-probe/releases/download/v0.4.59/grpc_health_probe-linux-amd64 \
    -o /grpc-health-probe && \
    echo "b74ea9e3fe0e4fb19008a77422b6475e29141b30833a6f82c18941bf6eb6a136  /grpc-health-probe" > /tmp/grpc-health-probe.sha256 && \
    sha256sum -c /tmp/grpc-health-probe.sha256 && \
    rm /tmp/grpc-health-probe.sha256 && \
    chmod 0755 /grpc-health-probe

# =========================================================================
# 1. REPO BUILDER
# Used to feed the RPMs to the other stages
# =========================================================================
FROM docker.io/almalinux/10-minimal:latest@sha256:59186585abee4673468ea8c7167917c76fa7e751206f4903a856d8a23cc3ed5f AS repo-builder

# hadolint ignore=DL3040,DL3041
RUN --mount=type=cache,target=/var/cache/dnf,sharing=locked \
    --mount=type=cache,target=/var/cache/yum,sharing=locked \
    # Add some basic flags to all (micro)dnf commands to improve speed
    printf '%s\n' '[main]' 'keepcache=True' 'tsflags=nodocs' 'install_weak_deps=False' > /etc/dnf/dnf.conf && \
    microdnf install -y createrepo_c

# hadolint ignore=DL3022
COPY --from=package_context . /rpms

# Ensure this is recreated correctly.
RUN /bin/bash -o pipefail -c \
    'find /rpms -type f -name "*.rpm" -print0 | sort -z | xargs -0 sha256sum > /rpms/.rpm-hash && createrepo_c /rpms'

# =========================================================================
#  2. BASE IMAGE
# =========================================================================
FROM docker.io/almalinux/10-minimal:latest@sha256:59186585abee4673468ea8c7167917c76fa7e751206f4903a856d8a23cc3ed5f AS base

ARG SUPPRESS_BUILD_SERVICE_STDOUT=false

COPY build-service.sh /usr/local/bin/build-service.sh

COPY etc/yum.repos.d-internal/ /tmp/internal-repos/

# The upstream AlmaLinux image does not include the CERN root CAs so we copy them here explicitly
COPY --from=cern-ca /etc/ssl/certs/CERN-bundle.pem /etc/pki/ca-trust/source/anchors/CERN-bundle.pem

# Core dependencies are independent of the changing CTA RPM repository.
# Downloaded packages stay in cache mounts, outside the image layers.
# hadolint ignore=DL3040,DL3041
RUN --mount=type=cache,target=/var/cache/dnf,sharing=locked \
    --mount=type=cache,target=/var/cache/yum,sharing=locked \
    # Add some basic flags to all (micro)dnf commands to improve speed and reduce image size
    printf '%s\n' '[main]' 'keepcache=True' 'tsflags=nodocs' 'install_weak_deps=False' > /etc/dnf/dnf.conf && \
    # Add the CERN root CAs to the system trust store before accessing package repositories
    update-ca-trust && \
    # EL10 minimal omits useradd (shadow-utils) and nologin (util-linux).
    # Basic utilities: tar for kubectl cp, jq for tests and convenience,
    # and procps-ng for process utilities used in tests.
    # Requiring sudo is not ideal, but we need an update of the tests to be able to do without it.
    # Anyway, by setting allowPrivilegeEscalation: false in Kubernetes, sudo is unusable anyway
    microdnf install -y shadow-utils util-linux tar jq sudo procps-ng && \
    # Ensure consistent user and group IDs for CTA services
    # cta-runtime adds this user already, but it gives no guarantees on its IDs.
    # We need the IDs to be stable for Kubernetes.
    groupadd -g 1000 cta && \
    useradd -m -u 1000 -g cta cta && \
    # Ensure cta-versionlock can update the versionlock file (file needs to exist)
    mkdir -p /etc/yum/pluginconf.d && \
    touch /etc/yum/pluginconf.d/versionlock.list && \
    # Ensure we can execute the script that installs packages
    chmod +x /usr/local/bin/build-service.sh && \
    # Configure CTA after OS installation; always refresh metadata for rebuilt same-version RPMs.
    printf '%s\n' '[cta]' 'name=Repo containing CTA RPMS' 'baseurl=file:///mnt/rpms' 'metadata_expire=0' 'gpgcheck=0' 'enabled=1' 'priority=2' > /etc/yum.repos.d/cta.repo && \
    echo 'cta ALL=(ALL) NOPASSWD: ALL' > /etc/sudoers.d/cta && \
    chmod 0440 /etc/sudoers.d/cta && \
    # For runtime state configured with --runtime-dir
    install -d -o cta -g cta -m 0750 /run/cta && \
    # Prevent parallel service builds from sharing the base image's RPM lock
    rm -f "$(rpm --eval '%{_dbpath}')/.rpm.lock"

# Bind-mounted RPM changes do not reliably invalidate Podman RUN caches.
# Copy their checksums after OS installation to preserve that layer across RPM rebuilds.

# hadolint ignore=DL3022
COPY --from=repo-builder /rpms/.rpm-hash /tmp/cta-rpm-hash

# =========================================================================
#  SERVICE cta-taped
# =========================================================================
FROM base AS cta-taped

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-taped \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-taped \
    /usr/local/bin/build-service.sh "cta-taped cta-tape-label cta-readtp cta-test-external-tape-formats cta-eosdf mt-st lsscsi sg3_utils"

# See https://github.com/kubernetes/enhancements/blob/master/keps/sig-security/2763-ambient-capabilities/README.md
RUN setcap \
    cap_sys_rawio=+ep /usr/bin/cta-taped \
    cap_sys_rawio=+ep /usr/bin/cta-tape-label

USER cta
ENTRYPOINT ["/usr/bin/cta-taped"]
CMD ["--config=/etc/cta/cta-taped.toml", "--config-strict", "--runtime-dir=/run/cta"]

# =========================================================================
#  SERVICE cta-rmcd
# =========================================================================
FROM base AS cta-rmcd

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-rmcd \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-rmcd \
    /usr/local/bin/build-service.sh "cta-rmcd cta-smc sg3_utils lsscsi mtx mt-st"

USER cta
ENTRYPOINT ["/usr/bin/cta-rmcd"]
CMD ["--config=/etc/cta/cta-rmcd.toml", "--config-strict", "--runtime-dir=/run/cta"]

# =========================================================================
#  SERVICE cta-maintd
# =========================================================================
FROM base AS cta-maintd

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-maintd \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-maintd \
    /usr/local/bin/build-service.sh "cta-maintd"

USER cta
ENTRYPOINT ["/usr/bin/cta-maintd"]
CMD ["--config=/etc/cta/cta-maintd.toml", "--config-strict", "--runtime-dir=/run/cta"]

# =========================================================================
#  SERVICE cta-admin-api
# =========================================================================
FROM base AS cta-admin-api

COPY --from=grpc-health-probe /grpc-health-probe /usr/local/bin/grpc-health-probe

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-admin-api \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-admin-api \
    /usr/local/bin/build-service.sh "cta-admin-api cta-catalogue-utils krb5-workstation"

USER cta
ENTRYPOINT ["/usr/bin/cta-admin-api"]
CMD ["--config=/etc/cta/cta-admin-api.toml", "--config-strict", "--runtime-dir=/run/cta"]

# =========================================================================
#  SERVICE cta-workflow-api
# =========================================================================
FROM base AS cta-workflow-api

COPY --from=grpc-health-probe /grpc-health-probe /usr/local/bin/grpc-health-probe

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-workflow-api \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-workflow-api \
    /usr/local/bin/build-service.sh "cta-workflow-api"

USER cta
ENTRYPOINT ["/usr/bin/cta-workflow-api"]
CMD ["--config=/etc/cta/cta-workflow-api.toml", "--config-strict", "--runtime-dir=/run/cta"]

# =========================================================================
#  TOOLS cta-tools
# =========================================================================
# Install the reusable wheel bundle without retaining build inputs or uv in the tools image.
FROM base AS python-builder
COPY --from=ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d /uv /usr/local/bin/uv
# hadolint ignore=DL3022
COPY --from=python_context . /tmp/cta-python
ENV UV_PYTHON_INSTALL_DIR=/opt/cta/python
ENV UV_NO_CACHE=1
RUN uv venv --managed-python --python "$(cat /tmp/cta-python/.python-version)" /opt/cta/venv && \
    uv pip install --python /opt/cta/venv/bin/python --require-hashes --no-deps -r /tmp/cta-python/requirements.txt && \
    uv pip install --python /opt/cta/venv/bin/python --no-deps /tmp/cta-python/*.whl && \
    uv pip check --python /opt/cta/venv/bin/python

FROM base AS cta-tools
COPY --from=python-builder /opt/cta /opt/cta
ENV PATH="/opt/cta/venv/bin:${PATH}"

COPY --from=grpc-health-probe /grpc-health-probe /usr/local/bin/grpc-health-probe

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-tools \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-tools \
    /usr/local/bin/build-service.sh "cta-admin cta-catalogue-utils cta-scheduler-utils cta-tools-rs \
      cta-smc cta-tape-label krb5-workstation bc systemd-libs mt-st sg3_utils"

RUN cta --help && \
    python -c 'import cta.sdk.client.grpc.protobuf_api; import cta.tapeserver.sdk; import cta.common; from pyudev import Context; Context()'

RUN cat <<'EOF' >> /etc/bashrc

# load auto-completion for cta-* commands
if [ -f /usr/share/bash-completion/completions/cta-* ]; then
    source /usr/share/bash-completion/completions/cta-*
fi
EOF

CMD ["/bin/bash"]

# =========================================================================
#  TOOLS cta-debug
# =========================================================================
FROM base AS cta-debug

ARG ENABLE_INTERNAL_REPOS
ARG ENABLE_ORACLE_SUPPORT

# This image is also gigantic, so we don't build it by default.
# In CI this is a manual job; for local development, use `cta-dev debug`
RUN --mount=type=bind,from=repo-builder,source=/rpms,target=/mnt/rpms \
    --mount=type=cache,target=/var/cache/dnf,id=dnf-cta-debug \
    --mount=type=cache,target=/var/cache/yum,id=yum-cta-debug \
    /usr/local/bin/build-service.sh "cta-* cta-*-debuginfo* gdb"

CMD ["/bin/bash"]
