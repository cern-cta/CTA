#!/bin/bash

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Lint and render the CI Helm charts locally or in CI, without a Kubernetes cluster.

set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../../scripts/lib/log_utils.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../utils/helm_utils.sh"

usage() {
  echo "Usage: $0 [output-directory]"
  echo "Requires Bash, Helm 3 and access to the chart repositories."
}

case "${1:-}" in
  --help)
    usage
    exit 0 ;;
  -*) log_error "Unsupported option: $1"; usage >&2; exit 2 ;;
esac
[[ "$#" -le 1 ]] || { usage >&2; exit 2; }
check_helm_installed

# Resolve output paths before switching to the temporary chart copy.
source_dir=$(CDPATH='' cd "$(dirname "${BASH_SOURCE[0]}")/../orchestration" && pwd)
output=${1:-"$source_dir/../../build/helm-checks"}
mkdir -p "$output"
output=$(CDPATH='' cd "$output" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 1' HUP INT TERM

# Prepare clean dependencies without changing the developer's chart archives or locks.
log_task "Preparing a temporary chart copy..."
tar -C "$source_dir" --exclude=charts --exclude=Chart.lock -cf "$work/source.tar" helm presets
tar -C "$work" -xf "$work/source.tar"
cd "$work"
update_local_cta_chart_dependencies

# Infrastructure also needs the pinned upstream telemetry charts.
log_run helm dependency update helm/ci-infra

log_run helm dependency update helm/eos --skip-refresh

# dCache consumes the infrastructure database Secret through upstream template helpers.
log_run helm dependency update helm/dcache

# Lint and render identical values, keeping manifests as CI artifacts.
render() {
  local chart=$1
  local scenario=$2
  shift 2
  log_task "Checking $scenario ($chart)..."
  helm lint --strict "helm/$chart" "$@"
  helm template check "helm/$chart" --namespace chart-check "$@" > "$output/$scenario.yaml"
}

render cta cta-production --set image.tag=chart-check

render cta cta-virtual-drives -f presets/cta/ci.yaml -f presets/cta/virtual-drives.yaml
render cta cta-virtual-drives-scale -f presets/cta/ci.yaml \
  -f presets/cta/virtual-drives.yaml -f presets/cta/scheduler/postgres.yaml \
  -f presets/cta/tests/stress.yaml -f presets/cta/tests/stress-postgres.yaml \
  -f presets/cta/tests/stress-scale.yaml -f presets/cta/tests/virtual-drives-scale.yaml
render eos eos-stress-scale --set-string server.global.tag=chart-check \
  -f presets/eos/auth-jwt.yaml -f presets/eos/stress.yaml -f presets/eos/stress-scale.yaml

# Render multiple tape drives for each scheduler backend.
for backend in vfs postgres ceph; do
  render cta "cta-$backend" \
    -f presets/cta/ci.yaml \
    -f presets/cta/auth/admin-api-jwt.yaml \
    -f presets/cta/auth/workflow-api-jwt.yaml \
    -f "presets/cta/scheduler/$backend.yaml" \
    --set image.tag=chart-check \
    --set 'taped.drives[0].name=test-drive,taped.drives[0].device=/dev/nst0' \
    --set 'taped.drives[0].controlPath=/dev/sg0,taped.drives[0].logicalLibraryName=test-library' \
    --set 'taped.drives[1].name=second-drive,taped.drives[1].device=/dev/nst1' \
    --set 'taped.drives[1].controlPath=/dev/sg1,taped.drives[1].logicalLibraryName=test-library'
  render cta-tools "tools-$backend" \
    -f presets/cta/ci.yaml \
    -f presets/cta/auth/admin-api-jwt.yaml \
    -f "presets/cta/scheduler/$backend.yaml" \
    --set backend.enabled=true,cli.enabled=true,reset.catalogue=true,reset.scheduler=true \
    --set catalogue.existingSecret=external-catalogue,scheduler.existingSecret=external-scheduler
done

# Authentication changes also affect principals, probes and API configuration references.
render cta cta-kerberos-mtls \
  -f presets/cta/ci.yaml \
  -f presets/cta/auth/admin-api-kerberos.yaml -f presets/cta/auth/workflow-api-mtls.yaml

# Disabled mTLS probes must not require a client identity.
render cta cta-mtls-without-probes \
  --set image.tag=chart-check,workflowApi.config.auth.method=mtls \
  --set workflowApi.probes.startup.enabled=false,workflowApi.probes.readiness.enabled=false,workflowApi.probes.liveness.enabled=false

# Cover administration modes independently of the scheduler backend matrix.
render cta-tools tools-default
render cta-tools tools-liquibase \
  --set liquibase.enabled=true,liquibase.catalogueSourceVersion=15.0,liquibase.catalogueDestinationVersion=16.0

# Exercise optional infrastructure provisioning and telemetry.
render ci-infra infra-virtual-tapes -f presets/infra/virtual-tapes.yaml
render ci-infra infra-virtual-tapes-lifecycle \
  -f presets/infra/virtual-tapes.yaml -f presets/infra/virtual-tapes-lifecycle.yaml
render ci-infra infra-virtual-tapes-stress -f presets/infra/virtual-tapes-stress.yaml
render ci-infra infra-virtual-tapes-stress-scale \
  -f presets/infra/virtual-tapes-stress.yaml -f presets/infra/virtual-tapes-stress-scale.yaml
render ci-infra infra-default
render ci-infra infra-postgres \
  -f presets/infra/scheduler-postgres.yaml -f presets/infra/dcache.yaml
render ci-infra infra-external --set postgres.instances.ci-catalogue-db=null,postgres.instances.ci-scheduler-db=null,secretFiles.cta-scheduler-connection-string=null,persistentVolumeClaims.scheduler-vfs-pvc=null
render ci-infra infra-telemetry -f presets/infra/telemetry.yaml
render dcache dcache

log_success "Chart checks passed. Rendered manifests: $output"
