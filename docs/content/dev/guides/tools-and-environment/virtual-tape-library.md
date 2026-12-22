# Filesystem-backed Virtual Tape Library

Use CTA’s filesystem-backed virtual tape library to test scheduling, archiving and retrieval without SCSI devices.
The tape daemon keeps the loaded tape in memory and saves it to a file.
You can set the capacity of each tape type, the mount delay and the number of files a drive can read or write per second.
The library does not emulate SCSI commands, encryption or hardware failures.
To test CTA with emulated SCSI drives and media changers, use [mhVTL](mhvtl.md).

- For a development or CI deployment, [deploy virtual drives with `cta-dev`](cta-dev.md#filesystem-backed-virtual-drives).
  See [Custom libraries and drives](../testing/system-tests.md#custom-libraries-and-drives) to change the number of tapes or drives.
- To add a virtual drive to an existing CTA installation, follow [Manual provisioning](#manual-provisioning).

## Library layout

Each [tape daemon](../../../concepts/components/tape-daemon.md) runs one virtual drive and a media changer in the same process.
You do not need `cta-rmcd` for virtual drives.
Each logical library has one directory under `config/` and one under `contents/`.
All drives in the library share these directories.

The changer moves each `<VID>.tape` file between `slots/` and `drives/` via `changer/`.
The corresponding `<VID>.toml` file stays in `config/`.

You can choose the library root.
The examples use `/var/lib/cta/vtl/`.

```text
/var/lib/cta/vtl/
├── config/
│   ├── media-types.toml        # Capacity and simulation settings for each media type
│   └── SIM_LIB_1/              # Logical library name in the CTA catalogue
│       ├── library.toml        # Mount duration
│       └── tapes/
│           ├── A0001.toml      # Media type of cartridge A0001
│           ├── A0002.toml      # Media type of cartridge A0002
│           └── A0003.toml      # Media type of cartridge A0003
└── contents/
    └── SIM_LIB_1/
        ├── changer/            # Holds the cartridge in transit
        │   └── .lock           # Persistent file that processes lock with flock
        ├── drives/
        │   ├── drive1/         # Idle drive
        │   └── drive2/         # Idle drive
        └── slots/
            ├── A0001.tape      # Cartridge available to mount
            ├── A0002.tape      # Cartridge available to mount
            └── A0003.tape      # Cartridge available to mount
```

## One library per host

You can scale out without a shared filesystem by provisioning a separate logical library on each host.
Keep `config/` and `contents/` on local storage and run all drives for that library on the same host.
For example, two hosts can use `/var/lib/cta/vtl/`, with `SIM_LIB_1` on the first host and `SIM_LIB_2` on the second.

You only need a shared filesystem if multiple hosts access the same library.
The shared filesystem must support `flock` across hosts.

## Manual provisioning

This example adds two virtual drives and three `SIM_TEST` tapes to an existing CTA installation.
Both instances of `cta-taped` run on the same host.

### Prepare the library directory

Create the library root with an account that can write to `/var/lib/cta/`.
Run the remaining filesystem commands from the library root.

```bash
mkdir -p /var/lib/cta/vtl/{config,contents}
cd /var/lib/cta/vtl
```

The packaged `cta-taped` service runs as `cta`.
Ensure that the accounts running `cta-taped` and `cta-tape-label` can read `config/` and read and write `contents/`, including their files and subdirectories.

### Define media types

All libraries under the same root share `config/media-types.toml`.
Add a `[[media_types]]` entry for each media type:

```toml
[[media_types]]
name = "SIM_TEST"
cartridge = "GENERIC"
capacity_bytes = 67108864  # 64 MiB

[media_types.simulation]
# Maximum number of files per second to write. 0 means no write limit
max_write_rate_hz = 0     
# Maximum number of files per second to read. 0 means no read limit
max_read_rate_hz = 0      
# Save pending changes on each tape flush
persist_on_flush = true   
```

### Configure a library

Use the logical library name from the catalogue under both `config/` and `contents/`.

```bash
mkdir -p config/SIM_LIB_1/tapes 
mkdir -p contents/SIM_LIB_1/slots
```

Set the mount delay in `config/SIM_LIB_1/library.toml`.

```toml
[library]
# Minimum number of seconds a mount takes 
mount_duration_min_ms = 5000
# Maximum number of seconds a mount takes
mount_duration_max_ms = 5000  # Equal bounds give a fixed 5 s mount delay
```

### Provision tapes

Use this loop only for new VIDs:

```bash
for vid in A0001 A0002 A0003; do
  echo 'media_type = "SIM_TEST"' > "config/SIM_LIB_1/tapes/$vid.toml"
  touch "contents/SIM_LIB_1/slots/$vid.tape"
done
```

### Configure drives

Set `device` in both [tape daemon](../../../ops/deploy-and-configure/configuration/tape-daemon.md) configurations to the same library root.
Use `virtual:` followed by an absolute local path.
CTA also accepts `virtual:///var/lib/cta/vtl` for the same directory.
Relative paths and hostnames are invalid.

```toml
[drive]
name = "drive1"
device = "virtual:/var/lib/cta/vtl"
logical_library_name = "SIM_LIB_1"
control_path = "bogus"             # Unused for virtual libraries
```

Follow the [configuration requirements for multiple drives on one host](../../../ops/deploy-and-configure/configuration/tape-daemon.md#prepare-the-deployment).
Optionally, check the drive configurations before labelling.

```bash
for drive in drive1 drive2; do
  cta-taped --config "/etc/cta/cta-taped-$drive.toml" --config-check
done
```

### Register and label tapes

Register the library and media type with the same names, cartridge type and capacity as in the TOML files.

```bash
cta-admin logicallibrary add --name SIM_LIB_1 --comment "Virtual library"
cta-admin mediatype add --name SIM_TEST --cartridge GENERIC 
  --capacity 67108864 --comment "Virtual tape"
```

Replace `testpool` with an existing tape pool (without encryption).

```bash
for vid in A0001 A0002 A0003; do
  cta-admin tape add --vid "$vid" --mediatype SIM_TEST --logicallibrary SIM_LIB_1 \
    --tapepool testpool --vendor virtual --purchaseorder test --full false \
    --comment "Virtual tape"
done
```

Label the blank tapes before starting the daemons.
If the daemon is already running, wait for the drive to report `Down` and check that it is empty.

```bash
for vid in A0001 A0002 A0003; do
  cta-tape-label --drive drive1 --vid "$vid"
done
```

`cta-tape-label` creates the changer and drive directories as needed.
It skips the simulated mount delay but still waits if another drive is using the changer.

Check that each labelled tape is back in its slot and has a non-zero size (tape labelling writes the volume header).

```bash
ls -l /var/lib/cta/vtl/contents/SIM_LIB_1/slots/
```

Once done, start the tape daemons (or put them `Up`) and the setup is ready.
Note that you still need to add archive routes etc. to ensure data can be written to tapes, but this is outside of the scope of this walkthrough.

## Mount, unload and dismount

The following examples show `contents/SIM_LIB_1/` as the changer moves `A0001.tape` from its slot to `drive1` and back.
The second drive stays empty and `A0002` and `A0003` stay in their slots.

The virtual changer in `cta-taped` or `cta-tape-label` creates `changer/.lock` on the first mount or dismount.
It takes an exclusive `flock` on this file for each move, including the simulated mount delay.
The lock is released when the move ends or the process exits.
Leave the file in place so all processes lock the same file.
Drives can transfer data concurrently once the changer has loaded their tapes.

Both `cta-taped` and `cta-tape-label` use `rmcd.request_timeout_secs` from the tape daemon configuration to limit the wait for the lock.
The simulated mount delay starts after the changer acquires the lock.

### Mount

Before moving the cartridge out of its slot, the changer creates `drives/drive1/.reserved` to reserve the destination.
While the cartridge is in `changer/`, the drive directory contains no tape.
The drive uses this marker to distinguish a mount in progress (`NotReady`) from an empty drive (`Absent`).

```text
Idle                          Mounting

SIM_LIB_1/                    SIM_LIB_1/
├── changer/                  ├── changer/
│   └── .lock                 │   ├── .lock
├── drives/                   │   └── A0001.tape
│   ├── drive1/               ├── drives/
│   └── drive2/               │   ├── drive1/
└── slots/                    │   │   └── .reserved
    ├── A0001.tape            │   └── drive2/
    ├── A0002.tape            └── slots/
    └── A0003.tape                ├── A0002.tape
                                  └── A0003.tape
```

### Load and unload

The changer moves the cartridge into the drive and creates `.loaded`.
The drive reports `Ready` only when both the cartridge and `.loaded` are present.

On unload, the drive saves changes and removes `.loaded`.
The drive now reports `NotReady`, but the cartridge remains in the drive until dismount.

```text
Loaded                        Unloaded

SIM_LIB_1/                    SIM_LIB_1/
├── changer/                  ├── changer/
│   └── .lock                 │   └── .lock
├── drives/                   ├── drives/
│   ├── drive1/               │   ├── drive1/
│   │   ├── .loaded           │   │   ├── .reserved
│   │   ├── .reserved         │   │   └── A0001.tape
│   │   └── A0001.tape        │   └── drive2/
│   └── drive2/               └── slots/
└── slots/                        ├── A0002.tape
    ├── A0002.tape                └── A0003.tape
    └── A0003.tape
```

### Dismount

The changer moves the cartridge through `changer/` back to its slot.
It then removes the drive's `.reserved` marker so that the next mount can reserve the drive.

```text
Dismounted

SIM_LIB_1/
├── changer/
│   └── .lock
├── drives/
│   ├── drive1/
│   └── drive2/
└── slots/
    ├── A0001.tape
    ├── A0002.tape
    └── A0003.tape
```

## Persistence

Each drive holds the entire contents of its loaded tape in memory.
Allow enough memory for all tapes that the drives on a host can load at the same time.

By default, the drive saves pending changes to the `.tape` file on each tape flush and on unload.
Set `persist_on_flush = false` for a media type to save changes only on unload.
The stress and scale tests use this setting to avoid rewriting the entire tape on each flush.

With this setting, `flush()` returns successfully without saving the changes to disk.
CTA can then record files in the catalogue while their contents are still only in memory.
If the tape daemon exits unexpectedly before unload, the drive loses those files and recalls from that tape fail.
Set `persist_on_flush = true` for tests that simulate unexpected termination of the tape daemon.

Each save writes the full cartridge to a temporary file and renames it over the previous file.
Allow enough free disk space for one temporary copy per drive that can save concurrently.

## Fault injection

A media type can inject transfer faults for failure-scenario tests.
Set `transfer_failure_rate` or `retrieve_failure_rate` to the fraction of files that fail once (`0.0` to `1.0`, default off).
The drive then throws at the HDR1 label of an affected file, before the tape records anything of it.
The tape daemon applies its normal error policy.
A write fault ends the session and the scheduler requeues its remaining work.
A read fault fails only the one file and the mount continues.

A hash of the archive file id selects the affected files, and a spent-fault marker under `faults/` on the library volume limits each file to one fault per direction.
No retry budget can therefore run out from injection alone.
The marker directory is only shared within one library volume, so a failure test runs all drives of a tape pool on one library.
The `stress-scale-fail-test` job uses these settings; see [Stress Tests](../testing/stress-tests.md#failure-scenario-run).

## Interrupted moves

If an interrupted move leaves a cartridge in `changer/`, the next mount or dismount returns it to its slot.
The next mount on the empty drive reuses `.reserved` without a separate cleanup step.

If the slot already contains a cartridge with the same VID, recovery stops.
Stop all clients of the library and inspect both files before retrying.

```text
Interrupted mount             After cartridge recovery

SIM_LIB_1/                    SIM_LIB_1/
├── changer/                  ├── changer/
│   ├── .lock                 │   └── .lock
│   └── A0001.tape            ├── drives/
├── drives/                   │   ├── drive1/
│   ├── drive1/               │   │   └── .reserved
│   │   └── .reserved         │   └── drive2/
│   └── drive2/               └── slots/
└── slots/                        ├── A0001.tape
    ├── A0002.tape                ├── A0002.tape
    └── A0003.tape                └── A0003.tape
```
