# Python workspace

Shared Python libraries for CTA and [cta-cli](../../tools/cta-cli/README.md).
Dependencies and tool configuration are managed in the root [pyproject.toml](../../pyproject.toml).

## Setup

The native module of `cta-sdk` requires a Rust toolchain, `protoc`, `clang`, the Kerberos headers (`krb5-devel`) and the submodule below in order to be built.
The Kerberos tests also need a KDC (`krb5-server` and `krb5-workstation`), and are skipped without it.

Run from the repository root:

```sh
git submodule update --init lib/protobuf/external/xrootd-ssi-protobuf-interface
uv sync --locked --all-packages --all-extras --group dev
```

## Development

```sh
uv run --no-sync pytest
uv run --no-sync ruff check .
uv run --no-sync ruff format . --check
uv run --no-sync pyright --pythonpath .venv/bin/python
uv run --no-sync cta --help
uv build --wheel --all-packages --out-dir build/python
```

- System tests run separately; see [ci/system_tests](../../ci/system_tests/README.md).
- Update dependencies in the appropriate `pyproject.toml`, then run `uv lock`.
- Package versions come from CTA Git tags through the shared [version helper](../../ci/build/cta_version.py).
  Hatch builds the packages, and maturin builds `cta-sdk`; explicit CI release tags supply release versions.
  Local builds always use `<major>.dev1`; CI development builds use `<major>.dev<pipeline>+g<sha>[.dirty]`.
- `cta-udev` is packaged separately as an RPM.

Imported from [cta-operations-utilities](https://gitlab.cern.ch/cta/cta-operations-utilities) at commit `af96ab9dc8893a1d2e5f988ad8da9f6f7fa05c1a`.
