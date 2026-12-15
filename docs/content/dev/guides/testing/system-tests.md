# System Tests

These Python tests exercise deployed CTA instances. Prepare the environment with [Environment Setup](../../getting-started/environment-setup.md), including `cta-dev install` for the test dependencies. C++ and Python tooling tests are covered separately under [Unit Tests](unit-tests.md).

## Run a suite

Run the `client` suite against your deployed instance:

```bash
cta-dev test client
```

This suite covers a broad range of CTA workflows and takes a few minutes to run. Use `cta-dev test --help` to list suites, or `cta-dev test` to choose interactively.

To rebuild, redeploy, and run the suite in one command:

```bash
cta-dev all client
```

For deployment options and replacement behaviour, see [cta-dev Reference](../tools-and-environment/cta-dev.md#deployment-options).

## Lifecycle and cleanup

When running a test suite, `cta-dev` includes:

```text
setup -> selected suite -> verification -> teardown
```

Setup prepares the catalogue, tapes, and disk-system resources.
Verification checks for unexpected errors, core dumps, and restarts.
Teardown drops and recreates the catalogue and removes test directories.
Deployment reset options do not change this test lifecycle.
Use disposable test environments; for explicit phase selection, see [Run pytest directly](#run-pytest-directly).

The configuration in `ci/system_tests/pytest.ini` stops execution at the first failure (`-x`). Verification and teardown are ordinary tests in this sequence, so they may not run after a failure. Inspect the retained state before cleaning it up.

Run phases individually for manual testing or cleanup:

```bash
cta-dev test setup
# Perform manual work against the prepared instance.
cta-dev test verification
cta-dev test teardown
```

To clean leftovers before a fresh test flow:

```bash
cta-dev test client --teardown-first
```

On a normal run, this moves teardown before setup; it does not add a second teardown at the end. Run `cta-dev test teardown` afterwards if you need final cleanup.

## Virtual drives for stress tests

The `stress-test` and manual `stress-scale-test` CI jobs use filesystem-backed virtual drives instead of mhvtl.
The scale job runs the same stress workload with 100 drives across four logical libraries.
Set `USE_VIRTUAL_DRIVES=false` on the stress job to use hardware and `NUM_HARDWARE_DRIVES` to select the hardware drive count.
For virtual drives, `VIRTUAL_LIBRARY_TOPOLOGY` selects a library inventory override and `VIRTUAL_DRIVE_GROUPS` selects a CTA values file with replica counts and PVC assignments.

For a local deployment, pass `--virtual-drives` to `ci/orchestration/create_instance.sh`, alongside the usual deployment options.
The chart defaults to one library with ten 64 MiB tapes, a 1 GiB PVC, no simulated mount delay and no throttling.
The script enables `virtualTapeLibrary` in `ci-infra` and selects the CTA `virtual-drives.yaml` preset, which starts two tape daemons against the default library.
It disables rmcd and the host `/dev` mount.
Run `pytest tests/stress_test.py --namespace <namespace> --setup` from `ci/system_tests` to register the virtual libraries and tapes before the workload.

For the stress workload, additionally select `--infra-values presets/infra/virtual-tapes-stress.yaml`.
The CI stress jobs select this preset explicitly; it sets the stress tape capacity, simulated delays, file-rate limits and a 50 GiB PVC per library.

Configure `virtualTapeLibrary` through `--infra-values <file>` using the defaults in `ci/orchestration/helm/ci-infra/values.yaml`, including tape capacity, file-rate limits, mount delay and storage class.
Infrastructure overrides retain the default local catalogue and VFS scheduler resources unless their map entries are removed with `null` overrides.
Connection Secret options disable the corresponding local component automatically.
For direct Helm use, `virtualTapeLibrary.enabled` controls provisioning and defaults to `false`.
The cluster must provision the requested PVCs; use ReadWriteMany storage when drives span nodes, or arrange same-node placement for ReadWriteOnce storage.
Define media types once under `virtualTapeLibrary.mediaTypes`, then reference them from each library’s `tapes` inventory:

```yaml
virtualTapeLibrary:
  enabled: true
  mediaTypes:
    SIM_TEST:
      cartridge: GENERIC
      capacityBytes: 1000000000
  libraries:
    SIM_LIB_1:
      mountDurationMinMs: 0
      mountDurationMaxMs: 0
      tapes:
        - mediaType: SIM_TEST
          vidPrefix: A
          count: 100
    SIM_LIB_2:
      mountDurationMinMs: 0
      mountDurationMaxMs: 0
      tapes:
        - mediaType: SIM_TEST
          vidPrefix: B
          count: 100
```

Each inventory entry has a globally unique prefix of one or two uppercase letters or digits and a count from 1 to 9,999, keeping VIDs within six characters.
Drives select the media type using the longest matching VID prefix.
A library can reference multiple media types.
Set each library’s `mountDurationMinMs` and `mountDurationMaxMs` to bound the uniformly sampled robot transport time during mounting, excluding time waiting for the robot.
Equal bounds give a fixed duration; both zero disable the delay, and the maximum must be at least the minimum.
Configure virtual tape daemons through `--cta-values` using `taped.virtualLibraries`:

```yaml
taped:
  virtualLibraries:
    - name: SIM_LIB_1
      replicas: 2
      existingClaim: ci-virtual-tapes-sim-lib-1
```

Each group names a provisioned library and its PVC; each daemon mounts only that PVC.
The CTA chart generates drive names and virtual device paths, using one StatefulSet per drive as it does for explicit `taped.drives` entries.
Choose either `taped.drives` or `taped.virtualLibraries`; a group with zero replicas starts no daemons.
`--taped-replicas` and `--one-logical-library` apply to hardware discovery only; virtual replica counts are explicit per library.
Hardware deployment fails if fewer drives are discovered than requested.

To reproduce the 100-daemon scale topology, add these overrides to `--virtual-drives`:

```sh
--infra-values presets/infra/virtual-tapes-stress.yaml \
--infra-values presets/infra/virtual-tapes-stress-scale.yaml \
--cta-values presets/cta/tests/virtual-drives-scale.yaml
```

The library presets provision four libraries with 100 tapes each; the CTA preset assigns 25 daemons to each library.
Helm generates `config/<library>/library.toml` with robot timing settings, and `config/media-types.toml` with catalogue properties and simulation settings.
The shared media-type file uses a `[[media_types]]` list with explicit names and nested `[media_types.simulation]` settings.
Each cartridge has stationary metadata in `config/<library>/tapes/<VID>.toml`, containing `media_type = "SIM_TEST"` (or another configured name).
Taped resolves this reference against the shared definitions; VIDs do not encode media types.
Generated TOML keys use snake_case; Helm values retain their camelCase names.

Within `contents/<library>/`, cartridge files move between `slots/`, `changer/`, and `drives/<drive>/` to represent their physical location.
A `.loaded` marker in the drive directory records that the mounted cartridge is loaded in the drive mechanism.
Mounting creates the marker; unloading saves the cartridge and removes the marker, leaving the cartridge in the drive until robotic dismount.

Libraries are keyed by logical library name, so Helm overrides can update one library without replacing the others.
Set an unwanted library entry to `null` to remove it, including the default `SIM_LIB_1` when defining a different inventory.
Logical library names retain their case and underscores in CTA configuration and simulator paths.
PVC and initialization Job names combine the infrastructure release name, `virtual-tapes`, and the library name lowercased with underscores replaced by hyphens.
For example, `SIM_LIB_1` uses `ci-virtual-tapes-sim-lib-1` with infrastructure release `ci`; use that PVC name in `taped.virtualLibraries[].existingClaim`.
Helm rejects logical names that normalize to the same Kubernetes name, such as `SIM_LIB_1` and `sim-lib-1`.
The deployment script waits for infrastructure initialization Jobs before starting CTA services.
Set `volumeName` on a library entry to bind its PVC to a particular PersistentVolume.
Initialization creates empty cartridge files and their TOML metadata from the configured prefixes, counts and media types, and refuses existing library directories, including partially initialized ones.
System-test setup assumes a clean library and registers cartridges discovered in `slots/`, reading each cartridge’s metadata to select its catalogue media type.
Completed Jobs do not rerun when configuration changes; use a fresh deployment and storage when changing the library inventory or drive configuration.

Virtual tapes hold their block stream in memory and save it to the PVC on unload.
Setting a media type's `persistOnFlush` to `true` also saves on flush, at the cost of additional I/O.
These drives exercise scheduling and file transfer without emulating SCSI, encryption or hardware failures.
Namespace deletion removes the PVCs; backing storage follows the StorageClass reclaim policy.

## Service lifecycle tests

The lifecycle suite checks runtime files, log rotation, and graceful shutdown and recovery.
Deploy with its preset before running the suite:

```bash
cta-dev deploy --cta-values presets/cta/tests/lifecycle.yaml
cta-dev test lifecycle
```

The preset limits buffering and job fetching so the busy tape-daemon restart tests leave a scheduler backlog, and disables automatic drive recovery so the tests control when work resumes.
CI applies this preset automatically.

For virtual drives, also select the lifecycle infrastructure preset:

```bash
cta-dev deploy --virtual-drives \
  --infra-values presets/infra/virtual-tapes-lifecycle.yaml \
  --cta-values presets/cta/tests/lifecycle.yaml
cta-dev test lifecycle
```

The infrastructure preset increases each of the ten default tapes to 256 MiB and the library PVC to 4 GiB.
This provides space for the separate 1 GiB archive and retrieve restart datasets, which remain on tape across test cases.
The lifecycle CI job includes this capacity preset; it only takes effect when virtual drives are enabled.

Restart tests require Kubernetes and interrupt services; run them without concurrent transfer tests.
The SIGTERM check signals the daemon inside its pod and verifies a clean container restart, rather than pod deletion.

## Expected restarts

Verification rejects unexpected CTA container restarts and pod replacements since the environment fixture started.
Declare intentional changes with the `restart_expectations` fixture:

```python
with restart_expectations.expect_container_restarts(daemon, count=1):
    # Signal the daemon and wait for recovery.
    ...

with restart_expectations.expect_pod_replacement(daemon):
    daemon.restart(wait_for_restart=True)
```

These Kubernetes-only checks require the exact expected change and reject unrelated restarts.
Teardown uses `reset_after_teardown()` to establish a fresh baseline after deliberate cleanup.

## Select tests

Place `cta-dev` options before the suite name; arguments after it are forwarded to pytest:

```bash
cta-dev test --namespace my-feature client
cta-dev test client -k test_simple_archive_retrieve
```

The [`-k` filter](https://docs.pytest.org/en/stable/how-to/usage.html#specifying-which-tests-to-run) selects tests within the suite before the lifecycle tests are added. Setup, verification, and teardown still accompany a matching selection. Some workflow tests depend on earlier tests in the suite, so selecting one test is only valid if its prerequisites are satisfied; lifecycle setup alone may not provide them.

## Resume after a failure

Resume against the existing instance, retaining the state from the failed run:

```bash
# Rerun only recorded failures in the selected flow.
cta-dev test client --lf

# Resume at the earliest recorded failure and continue the remaining flow.
cta-dev test client --ff
```

These are CTA-specific rerun semantics applied to the ordered lifecycle. For example, `--ff` after a suite failure continues with the remaining suite tests, verification, and teardown. After a verification failure it resumes there, then runs teardown. With no matching recorded failures, both options select no tests.

The failure record comes from [pytest's local cache](https://docs.pytest.org/en/stable/how-to/cache.html), not from the deployed instance. The upstream rerun behaviour differs from CTA's lifecycle-aware handling described above. Reuse the same suite, configuration, and environment when resuming. After redeployment or cleanup, run the full lifecycle instead of using `--lf` or `--ff`. In particular, use `cta-dev all client` without rerun flags when rebuilding and replacing the instance. During reruns, `--teardown-first` does not prepend cleanup.

## Run pytest directly

Use pytest directly when working on the runner or needing explicit lifecycle control. From the repository root, activate the environment created by `cta-dev install`, then change to the test directory:

```bash
source .venv/bin/activate
cd ci/system_tests
python -m pytest tests/client_test.py --namespace dev --setup --verification --teardown
```

Unlike `cta-dev test client`, a direct invocation requires explicit lifecycle flags. Keep this working directory: lifecycle collection and default configuration paths are relative to it.

| Option | Purpose |
| --- | --- |
| `--setup` | Include preparation before the selected tests. |
| `--verification` | Include checks after the selected tests. |
| `--teardown` | Include cleanup at the end. |
| `--teardown-first` | Place cleanup at the start of a normal run. |
| `--test-config <path>` | Select test parameters; the default is `config/test_params.toml`. |
| `--connection-config <path>` | Use a YAML host-connection configuration instead of namespace discovery. Supply this or `--namespace`, not both. |

For connection-file structure, see `TestEnv.from_config` in `helpers/test_env.py`. The `cta-dev` wrapper supplies a namespace, so use direct pytest invocation for `--connection-config`. Run `python -m pytest --help` for available options; see also the [pytest invocation guide](https://docs.pytest.org/en/stable/how-to/usage.html).

## Write system tests

Keep suite files directly under `ci/system_tests/tests/`, named `<suite>_test.py`, so `cta-dev` can discover them. Put supporting code and data in subdirectories. The directory map is in `ci/system_tests/README.md`.

- Test one behaviour at a time. Prefer independent, repeatable tests that create their own resources and do not modify objects owned by other tests.
- Where a workflow shares expensive setup, keep ordering dependencies explicit and check the state the test relies on. Reordering or filtering such tests can break the flow.
- Clean up resources within the test or its fixtures where practical; otherwise, cover them in teardown. Account for interrupted runs when preparing the next run.
- Use shared [pytest fixtures](https://docs.pytest.org/en/stable/how-to/fixtures.html) for test setup and the `env` host interfaces for service operations. Run `cta-admin` through the `cta_tools_cli` fixture and direct catalogue commands through `cta_tools_backend`. Use the common `env.disk_client` and `env.disk_instance` interfaces for portable disk-system operations, and integration-specific helpers when testing EOS-specific behaviour.
- Put reusable service operations in the corresponding host helper. Pass parameters such as file count and size rather than hardcoding assumptions.
- Prefer Python for control flow. Use remote shell scripts when needed, for example to avoid excessive remote calls, and place them under `tests/remote_scripts/<hostname>/`.

Validate new tests with their intended lifecycle and backend. If they depend on earlier tests, run that sequence as well as any supported individual selection.

## Investigate failures

Start with the failing assertion and test output. Use [Working with Development Pods](../tools-and-environment/development-pods.md) for inspection commands and [Debugging](../tools-and-environment/debugging.md) for service failures and core dumps. For failures in CI, see [job logs and artifacts](ci/pipelines.md#investigating-ci-failures).
