#!/bin/bash

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail
umask 077

: "${NAMESPACE:?NAMESPACE must be set}"
: "${KRB5_REALM:?KRB5_REALM must be set}"
: "${KRB5_ADMIN_PRINC_NAME:?KRB5_ADMIN_PRINC_NAME must be set}"
: "${KRB5_ADMIN_PRINC_PWD:?KRB5_ADMIN_PRINC_PWD must be set}"
: "${CTA_ADMIN_PRINCIPAL:?CTA_ADMIN_PRINCIPAL must be set}"

dnf install -y --disablerepo='*' --enablerepo=baseos --setopt=install_weak_deps=0 --nodocs krb5-workstation python3

run_kadmin() {
  printf '%s\n' "$KRB5_ADMIN_PRINC_PWD" |
    timeout 10s kadmin -r "$KRB5_REALM" -p "$KRB5_ADMIN_PRINC_NAME/admin" "$@"
}

# The KDC and this Job start together; bound both individual requests and the startup wait.
deadline=$((SECONDS + 120))
until run_kadmin getprivs >/dev/null 2>&1; do
  if (( SECONDS >= deadline )); then
    echo "Kerberos administration service did not become available within 120 seconds." >&2
    exit 1
  fi
  sleep 1
done

if ! run_kadmin getprinc "$CTA_ADMIN_PRINCIPAL" >/dev/null; then
  run_kadmin addprinc -randkey "$CTA_ADMIN_PRINCIPAL"
fi

# Re-export existing keys on retry; never invalidate keytabs mounted by running API pods.
mkdir -p /keytabs
run_kadmin ktadd -norandkey -k /keytabs/cta-admin-api.krb5.keytab "$CTA_ADMIN_PRINCIPAL"
python3 /scripts/create_k8s_secrets.py --namespace "$NAMESPACE" --dir /keytabs --update-existing
