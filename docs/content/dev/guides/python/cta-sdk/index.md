# Overview

`cta-sdk` provides a typed Python interface for administering CTA resources.
Its `CtaClient` exposes resource DAOs such as `TapeDao` and `DriveDao`, which return typed models.
The `GRPC` backend connects to the admin API of the frontend through the Rust client of CTA.
The `CTA_ADMIN` backend, which is deprecated, runs `cta-admin` and parses its output for the caller.

The SDK supports streaming results, authentication with JWT tokens or Kerberos, and backend interfaces defined with Python protocols.

## Architecture
```mermaid
flowchart
    subgraph PYTHON SDK
        cli[[Cli implementation]]
        grpc[["gRPC implementation (Rust client)"]]
        interface(Cta Client Interface)
    end

    external-tool[External Tool]


    frontend[\Frontend/]
    cta_admin[cta-admin]
    catalogue[(Catalogue)]
    object_store[(ObjectStore)]

    cli -- through --> cta_admin -- queries --> frontend
    grpc -- queries --> frontend
    frontend .-> catalogue & object_store 
    interface --> grpc
    interface --> cli

    external-tool --> interface

```


### Code structure

`CtaClient` exposes a DAO for each supported CTA resource.  
Diagram here only shows one daos/resource (`drive`) with two different "backends" implementation examples (`CLI` and `NOOP`).

```mermaid
classDiagram
    class CtaClient {
        <<protocol>>
        +cta_version dict[str, Any] 
        +drive DriveDao
        ...
    }

    class DriveDao{
        <<protocol>>
        +get(string name) Drive
        +list(bool all = False) Iterator~Drive~
        +delete(string name,bool force = False)
        +update(string name,string comment)
        +up(string name,string reason,bool force = False )
        +down(string name,string reason = None)
    }

    class Drive{
        +name: str
        +logical_library: str
        +host: str
        ...
    }

    CtaClient --> DriveDao : drive

    CtaClient <|-- CtaClientCtaAdmin: implements
    CtaClient <|-- CtaClientNOOP: implements

    CtaClientCtaAdmin --> DriveDaoCtaAdmin : drive
    CtaClientNOOP --> DriveDaoNOOP : drive


    DriveDao <|-- DriveDaoCtaAdmin: implements
    DriveDao <|-- DriveDaoNOOP: implements

```

### DAOs 

For the available resource DAOs, see [CtaClient Reference ](../../../../api/python/cta-sdk/reference/client.md) 

### Backends

Select a backend with the `get_cta_client` factory function:

| Backend | Use |
| --- | --- |
| `GRPC` | All resources, through the admin API. |
| `CTA_ADMIN` | Deprecated. All resources, through the `cta-admin` command, which cannot restore the files of the recycle bin. |
| `MOCK` | Local development and tests, without a CTA instance. |

!!! note "See also"
    [CtaClient reference](../../../../api/python/cta-sdk/reference/client.md)

!!! info
    The `MOCK` backend needs the `cattrs` package.

!!! info
    The backends only cover the administration of CTA. To send workflow events as a disk system does, such as archiving or retrieving a file, use the [workflow client](../../../../api/python/cta-sdk/reference/workflow.md).

## Installation

!!! abstract "Command"
    ```bash
    python3 -m pip install --extra-index-url https://cta-public-repo.web.cern.ch/cta-operations/stable/pypi/simple/ cta-sdk
    ```

## configuration

The only configuration provided for now, is during the backend instantiation when getting a CtaClient object. The backend can be configured by passing parameters to the `get_cta_client()` function, or directly by using the corresponding CtaClient implementation as `CtaClientCtaAdmin`.

The `GRPC` backend authenticates with a JWT token, read from a file when the first command opens the connection:

???+ Example
    ```python
    from cta.sdk import get_cta_client

    cta_client = get_cta_client(
        "GRPC",
        "cta-admin-api.example.org:17017",          # Admin API; http://host:port connects without TLS
        jwt_token_file="/etc/cta/token.jwt",        # JWT token
        ca_cert_file="/etc/cta/ca.pem",             # Optional CA certificates (default: those of the system)
        timeout=60,                                 # Seconds to wait for the frontend (default: 60)
    )
    ```

It can authenticate with the Kerberos ticket of the user instead, such as the one given by `kinit`:

???+ Example
    ```python
    cta_client = get_cta_client(
        "GRPC",
        "cta-admin-api.example.org:17017",
        auth_method="kerberos",
    )
    ```

Each command then starts with a negotiation, as the frontend accepts a Kerberos token for one command only. A long-running program only needs to keep its ticket valid.

The timeout applies to the connection, to the answer to a command, and to each record of a listing rather than to the whole listing.

The deprecated `CTA_ADMIN` backend has its own settings. The SSS keytab is only used by the `cta-admin` of the CTA versions before 6: the later ones authenticate with JWT or Kerberos, as set in `cta_conf_file`.

??? Example
    ```python
    from cta.sdk import get_cta_client

    # Create client with custom configuration
    cta_client = get_cta_client(
        "CTA_ADMIN",
        exec_path="/usr/bin/cta-admin",        # Path to cta-admin executable
        timeout=60,                             # Command timeout in seconds (default: 60)
        sss_keytab_file="/etc/cta/tape-local.sss.keytab",  # XRootD SSS keytab, before CTA 6
        cta_conf_file="/etc/cta/cta-cli.conf"  # Optional CTA configuration file to specify the frontend to talk too
    )
    ```

!!! note
    See also [CtaClient reference](../../../../api/python/cta-sdk/reference/client.md).

`CTAXrdSecSSSKT` environment variable can be used to override the keytab file location.

??? Example
    ```python
    import os

    # Override keytab file location
    os.environ['CTAXrdSecSSSKT'] = '/path/to/custom.keytab'

    # Create client - will use the custom keytab if readable
    cta_client = get_cta_client("CTA_ADMIN")
    ```

!!! note
    If `CTAXrdSecSSSKT` is set and the file is readable, it takes precedence over the `sss_keytab_file` parameter. If the keytab file is not available or not readable, the SDK does not set a keytab override.

## Native module

The `GRPC` backend, the workflow client and the models are implemented in Rust, in the `cta-sdk-native` crate (`lib/rust/cta-sdk-native`), and installed as the private module `cta.sdk._native`.
Building `cta-sdk` from a checkout therefore needs a Rust toolchain, `protoc`, `clang` and the Kerberos headers (`krb5-devel`); installing a wheel does not.
The module uses the Kerberos library of the system (`krb5-libs`, or `libgssapi-krb5-2` on Debian), which must be installed.
The wheels work with the Python version required by the package and the later ones, on the platforms with at least the glibc of EL9.

The models support the same operations as dataclasses, such as `dataclasses.replace`, and raise a `TypeError` when an attribute is given a value of another type.
Their type stubs are generated: after changing a native class, run `uv sync` then `lib/python/cta-sdk/scripts/gen_native_stubs.py`.

## Usage

See [Usage](api-usage.md) for examples.

## Type Support and IDE Integration

The SDK includes type annotations and defines its resource models in `cta.sdk.models`.



## License

GPL-3.0-or-later  
Copyright © 2026 CERN
