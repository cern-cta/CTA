#!/bin/bash

# SPDX-FileCopyrightText: 2025 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail

SECRETS_DIR="/secrets"
: "${NAMESPACE:?NAMESPACE env var must be set}"
: "${CTA_ADMIN_API_HOST:?CTA_ADMIN_API_HOST env var must be set}"
: "${CTA_WORKFLOW_API_HOST:?CTA_WORKFLOW_API_HOST env var must be set}"
: "${KRB5_REALM:?KRB5_REALM must be set}"
: "${KRB5_ADMIN_PRINC_NAME:?KRB5_ADMIN_PRINC_NAME must be set}"
: "${KRB5_ADMIN_PRINC_PWD:?KRB5_ADMIN_PRINC_PWD must be set}"
: "${CTA_ADMIN_PRINCIPAL:?CTA_ADMIN_PRINCIPAL must be set}"

# --- Setup --- #

mkdir -p "$SECRETS_DIR"
# Limit repository metadata downloads; PyJWT comes from PyPI to avoid enabling EPEL.
dnf install -y --disablerepo='*' --enablerepo=baseos,appstream --setopt=install_weak_deps=0 --nodocs \
  krb5-workstation openssl python3-pip python3-cryptography
python3 -m pip install --disable-pip-version-check --no-cache-dir --no-deps --only-binary=:all: pyjwt

# --- SSS Keytabs --- #

# Write the SSS keytab format directly to avoid installing xrootd-server just for xrdsssadmin.
generate_sss_key() {
  local user="$1" group="$2" name="$3" id="$4"
  local key
  key=$(openssl rand -hex 32)
  printf '0 u:%s g:%s n:%s N:%s c:%s e:0 f:0 k:%s\n' \
    "$user" "$group" "$name" "$id" "$(date +%s)" "$key"
}

# Arguments are user:group pairs supplied by credentialGeneration.sssUsers.
# Each EOS test identity has a distinct key, also accepted by the EOS servers.
: > "$SECRETS_DIR/eos.keytab"
sss_key_id=100
for identity in "$@"; do
  sss_user=${identity%%:*}
  sss_group=${identity#*:}
  generate_sss_key "$sss_user" "$sss_group" "eos-$sss_user" "$sss_key_id" > "$SECRETS_DIR/eos-$sss_user.keytab"
  cat "$SECRETS_DIR/eos-$sss_user.keytab" >> "$SECRETS_DIR/eos.keytab"
  sss_key_id=$((sss_key_id + 1))
done

# XRootD clients select the last distinct key: preserve daemon authentication for EOS internals, taped and maintd.
generate_sss_key daemon daemon ctaeos+ "$sss_key_id" >> "$SECRETS_DIR/eos.keytab"

# --- Certificates --- #

# Generate CA key and cert
openssl genrsa -passout pass:1234 -des3 -out $SECRETS_DIR/ca.key.pem 4096
openssl req -passin pass:1234 -new -x509 -days 365 -key $SECRETS_DIR/ca.key.pem -out $SECRETS_DIR/ca.crt.pem -subj "/C=CH/ST=Geneva/L=Geneva/O=Test/OU=Test/CN=Root CA"

# Usage: generate_signed_cert <file_prefix> <primary_dns_name> [additional_dns_name...]
generate_signed_cert() {
  local file_prefix="$1"
  local host="$2"
  local subject_alt_names="DNS:$host"
  local key="$SECRETS_DIR/${file_prefix}.key.pem"
  local pub="$SECRETS_DIR/${file_prefix}.pub.pem"
  local csr="$SECRETS_DIR/${file_prefix}.csr.pem"
  local crt="$SECRETS_DIR/${file_prefix}.crt.pem"

  shift 2
  # Add optional DNS Subject Alternative Name entries so the certificate is valid for aliases of the primary host.
  for alt_name in "$@"; do
    subject_alt_names+=",DNS:$alt_name"
  done

  echo "Generating cert/key pair '$file_prefix' for '$host'"

  openssl genrsa -passout pass:1234 -des3 -out $key 4096
  openssl rsa -passin pass:1234 -in $key -pubout -out $pub
  openssl req -passin pass:1234 -new -key $key -out $csr \
    -subj "/C=CH/ST=Geneva/L=Geneva/O=Test/OU=Server/CN=$host" \
    -addext "subjectAltName=$subject_alt_names"
  openssl x509 -req -passin pass:1234 -days 365 -in $csr -CA $SECRETS_DIR/ca.crt.pem -CAkey $SECRETS_DIR/ca.key.pem \
    -set_serial 01 -copy_extensions copy -out $crt
  openssl rsa -passin pass:1234 -in $key -out $key
  rm -f $csr
}

# Keep JWT key generation and its dependent token generation in one worker.
generate_jwt_secrets() {
  # Generate a keypair for signing JWT tokens
  openssl genrsa -passout pass:1234 -des3 -out $SECRETS_DIR/jwt.key.pem 4096
  openssl rsa -passin pass:1234 -in $SECRETS_DIR/jwt.key.pem -out $SECRETS_DIR/jwt.key.pem
  openssl rsa -in $SECRETS_DIR/jwt.key.pem -pubout -out $SECRETS_DIR/jwt.pub.pem

  # Generate JWT tokens for all subjects, along with the JWKS file.
  # audiences (`cta-admin` / `cta-wfe`) are used to distinguish the APIs.
  python3 /scripts/generate_jwt.py \
    --output-dir "$SECRETS_DIR" \
    --pub "$SECRETS_DIR/jwt.pub.pem" \
    --key "$SECRETS_DIR/jwt.key.pem" \
    --jwks jwks.json \
    --issuer cta \
    --audience cta-admin \
    --sub ctaadmin1 \
    --gen 0

  python3 /scripts/generate_jwt.py \
    --output-dir "$SECRETS_DIR" \
    --pub "$SECRETS_DIR/jwt.pub.pem" \
    --key "$SECRETS_DIR/jwt.key.pem" \
    --issuer cta \
    --audience cta-wfe \
    --sub ctaeos \
    --gen 0
}

generate_kerberos_keytab() (
  umask 077
  run_kadmin() {
    printf '%s\n' "$KRB5_ADMIN_PRINC_PWD" |
      timeout 10s kadmin -r "$KRB5_REALM" -p "$KRB5_ADMIN_PRINC_NAME/admin" "$@"
  }

  # The KDC starts alongside this Job; bound requests and the startup wait.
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
  # Export existing keys without invalidating keytabs already held by consumers.
  run_kadmin ktadd -norandkey -k "$SECRETS_DIR/cta-admin-api.krb5.keytab" "$CTA_ADMIN_PRINCIPAL"
)

# Generate independent credential files in parallel, then publish after every worker succeeds.
generation_pids=()
generate_kerberos_keytab &
generation_pids+=("$!")
generate_signed_cert server-admin "$CTA_ADMIN_API_HOST" &
generation_pids+=("$!")
generate_signed_cert server-wfe "$CTA_WORKFLOW_API_HOST" &
generation_pids+=("$!")
generate_signed_cert ctaeos-self-signed eos-mgm.biglab localhost ctaeos &
generation_pids+=("$!")
generate_signed_cert dcache-self-signed dcache &
generation_pids+=("$!")
generate_jwt_secrets &
generation_pids+=("$!")

# With set -e, a failed worker stops the script before any secrets are uploaded.
for pid in "${generation_pids[@]}"; do
  wait "$pid"
done

chmod 0644 $SECRETS_DIR/ca.key.pem
chmod 0644 $SECRETS_DIR/server-admin.key.pem
chmod 0644 $SECRETS_DIR/server-wfe.key.pem

# --- Generate K8s secrets for all of these --- #

python3 /scripts/create_k8s_secrets.py \
  --namespace "$NAMESPACE" \
  --dir "$SECRETS_DIR"
