# cta

`cta` is the command-line interface provided by `cta-cli` for managing CTA resources and local tape hardware.
It uses [`cta-sdk`](../../dev/guides/python/cta-sdk/index.md) to communicate with CTA and the optional [`cta-tapeserver-sdk`](../../dev/guides/python/cta-tapeserver-sdk/index.md) for tape-server operations.

Commands support table, JSON, and raw output, with configuration supplied through TOML files and command-line options.

## Installation

!!! abstract "Base install"
    ```bash
    python3 -m pip install cta-cli \
        --extra-index-url https://cta-public-repo.web.cern.ch/cta-operations/stable/pypi/simple/
    ```

!!! abstract "Install with tape-server extra"
    ```bash
    python3 -m pip install 'cta-cli[tapeserver]' \
        --extra-index-url https://cta-public-repo.web.cern.ch/cta-operations/stable/pypi/simple/
    ```

The `tapeserver` extra installs [`cta-tapeserver-sdk`](../../dev/guides/python/cta-tapeserver-sdk/index.md) and enables local hardware commands.
See the [system requirements](../../dev/guides/python/cta-tapeserver-sdk/index.md#system-requirements) for tape-server setup.

### Prerequisites

- Python 3.15 or later, in a virtual environment.
- The Kerberos library of the system (`krb5-libs`, or `libgssapi-krb5-2` on Debian).
- A reachable [admin API](../deploy-and-configure/configuration/admin-frontend.md), and either a JWT token or a Kerberos ticket of a CTA administrator.
  The commands for the local tape hardware do not need it.

## Configuration

`cta-cli` reads configuration from the following sources, in order of decreasing precedence:

1. Command-line flags (e.g. `--format`, `--log-level`).
2. The TOML file pointed at by `--config-file` / `-C`, defaulting to `/etc/cta/cta-cli.toml`.
3. Built-in defaults (see [AppConfig](../../api/python/cta-cli/reference/config.md#cta.cli.config.AppConfig)).

### Admin API

The commands managing CTA resources connect to the admin API, which has no default address: set it in `[backends.GRPC]`.

=== "JWT"

    ```toml
    [backends.GRPC]
      endpoint       = "cta-admin-api.example.org:17017"
      jwt_token_file = "/etc/cta/admin-jwt-token"
    ```

=== "Kerberos"

    ```toml
    [backends.GRPC]
      endpoint    = "cta-admin-api.example.org:17017"
      auth_method = "kerberos"
    ```

    The commands use the ticket of the user running them, as given by `kinit`.

The connection uses TLS, and trusts the certificate authorities of the system unless `ca_cert_file` is set.
See [Authentication Configuration](../deploy-and-configure/configuration/authentication.md) for the settings of the API.

!!! warning "Deprecated"
    `backend = "CTA_ADMIN"` runs the `cta-admin` command instead, with the settings in `[backends.CTA_ADMIN]`. It will be removed.
    `cta-admin` then authenticates with JWT or Kerberos too, as set in its own [configuration](../deploy-and-configure/configuration/admin-frontend.md#client-side-configuration): SSS keytabs only work with the `cta-admin` of the CTA versions before 6.

### Reference configuration file

An example file is shipped with the package; you can dump it from the install directory:

!!! example "Print the bundled example config"
    ```bash
    python3 -c "import importlib.resources, cta.cli; \
        print(importlib.resources.files('cta.cli').joinpath('cta-cli.example.toml').read_text())"
    ```

```toml
--8<-- "tools/cta-cli/src/cta/cli/cta-cli.example.toml"
```

### Environment variables

| Variable | Effect |
| --- | --- |
| `KRB5CCNAME` | Credential cache with the Kerberos ticket, if it is not the default one of the system. |
| `CTAXrdSecSSSKT` | Only with the deprecated `CTA_ADMIN` backend and the `cta-admin` of the CTA versions before 6: overrides the SSS keytab path. Takes precedence over `[backends.CTA_ADMIN].sss_keytab_file` when set and readable. |

## Usage

See [Command Examples](cta-usage.md) for daily operator tasks.


## License

GPL-3.0-or-later
Copyright © 2026 CERN
