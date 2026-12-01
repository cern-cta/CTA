#!/bin/bash

# SPDX-FileCopyrightText: 2024 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -e

# Restrict metadata downloads to the repository containing the KDC and its dependencies.
dnf install -y --disablerepo='*' --enablerepo=baseos --setopt=install_weak_deps=0 --nodocs krb5-server openssl

echo "Initialising key distribution center... "
KRB5_DB_MASTER_KEY=$(openssl rand -base64 32)
kdb5_util create -s -r $KRB5_REALM -P $KRB5_DB_MASTER_KEY
kadmin.local -r $KRB5_REALM addprinc -pw $KRB5_ADMIN_PRINC_PWD $KRB5_ADMIN_PRINC_NAME/admin

krb5kdc
kadmind -nofork
