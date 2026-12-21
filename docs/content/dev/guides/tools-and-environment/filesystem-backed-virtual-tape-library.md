# Filesystem-backed Virtual Tape Library

Use the virtual tape library to test CTA scheduling, archiving and retrieval without tape hardware.
You can set the capacity of each tape type, the mount delay and the number of files a drive can read or write per second.
The library does not emulate SCSI commands, encryption or hardware failures.

- For a development or CI deployment, [deploy virtual drives with `cta-dev`](cta-dev.md#filesystem-backed-virtual-drives).
  See [Custom libraries and drives](../testing/system-tests.md#custom-libraries-and-drives) to change the number of tapes or drives.
- To add a virtual drive to an existing CTA installation, follow [Manual provisioning](#manual-provisioning).

## Library layout

Each [tape daemon](../../../concepts/components/tape-daemon.md) runs one virtual drive and a media changer in the same process.
You do not need `cta-rmcd` for virtual drives.
Each logical library has one directory under `config/` and one under `contents/`.
All drives in the library share these directories.

The changer moves each `<VID>.tape` file between `slots/` and a drive via `changer/`.
The corresponding `<VID>.toml` file stays in `config/`.

```text
/var/lib/cta/virtual-library/
├── config/
│   ├── media-types.toml        # Capacity and simulation settings for each media type
│   └── SIM_LIB_1/              # Logical library name in the CTA catalogue
│       ├── library.toml        # Mount duration and changer timeout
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
For example, two hosts can use `/var/lib/cta/virtual-library/`, with `SIM_LIB_1` on the first host and `SIM_LIB_2` on the second.

You only need a shared filesystem if multiple hosts access the same library.
By default, it must support `flock` across hosts.

## Manual provisioning

This example adds two virtual drives and three `SIM_TEST` tapes to an existing CTA installation.
Both instances of `cta-taped` run on the same host.

### Prepare the library directory

Create the library root with an account that can write to `/var/lib/cta/`.
Run the remaining filesystem commands from the library root.

```bash
mkdir -p /var/lib/cta/virtual-library/{config,contents}
cd /var/lib/cta/virtual-library
```

The packaged `cta-taped` service runs as `cta`.
Ensure that the accounts running `cta-taped` and `cta-tape-label` can read `config/` and read and write `contents/`, including their files and subdirectories.

### Define media types

All libraries under the same root share `config/media-types.toml`.
Add a `[[media_types]]` entry for each media type.
The example defines a 64 MiB tape with no limit on the number of files read or written per second.

```toml
[[media_types]]
name = "SIM_TEST"
cartridge = "GENERIC"
capacity_bytes = 67108864  # 64 MiB

[media_types.simulation]
max_write_rate_hz = 0     # No write limit
max_read_rate_hz = 0      # No read limit
persist_on_flush = false  # Save on unload only
```

### Configure a library

Use the logical library name from the catalogue under both `config/` and `contents/`.

```bash
mkdir -p config/SIM_LIB_1/tapes contents/SIM_LIB_1/slots
```

Set the mount delay and the maximum wait for the changer in `config/SIM_LIB_1/library.toml`.

```toml
[library]
mount_duration_min_ms = 5000
mount_duration_max_ms = 5000  # Equal bounds give a fixed 5 s mount delay
changer_timeout_ms = 30000    # Wait up to 30 s for the robot
```

### Provision tapes

Use this loop only for new VIDs.
Running it for a mounted tape would create a second cartridge in `slots/`.

```bash
for vid in A0001 A0002 A0003; do
  echo 'media_type = "SIM_TEST"' > "config/SIM_LIB_1/tapes/$vid.toml"
  touch "contents/SIM_LIB_1/slots/$vid.tape"
done
```

### Configure drives

Create a [tape daemon configuration](../../../ops/deploy-and-configure/configuration/tape-daemon.md) for each drive.
Name each file `/etc/cta/cta-taped-<drive>.toml` so that `cta-tape-label` can find it.

For `/etc/cta/cta-taped-drive1.toml`, set the following values in the existing `[drive]` section.

```toml
[drive]
name = "drive1"
device = "virtual:///var/lib/cta/virtual-library"
logical_library_name = "SIM_LIB_1"
control_path = "smc0"
```

In `/etc/cta/cta-taped-drive2.toml`, set `name = "drive2"`.
Both drives use the same logical library and the same `virtual://` path to the library root.
The configuration requires a control path, but the virtual changer ignores the SCSI address.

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
cta-admin mediatype add --name SIM_TEST --cartridge GENERIC \
  --capacity 67108864 --comment "Virtual tape"
```

Replace `testpool` with an existing tape pool without encryption.

```bash
for vid in A0001 A0002 A0003; do
  cta-admin tape add --vid "$vid" --mediatype SIM_TEST --logicallibrary SIM_LIB_1 \
    --tapepool testpool --vendor virtual --purchaseorder test --full false \
    --comment "Virtual tape"
done
```

Label the blank tapes with `drive1` before starting the daemons.
If the daemon is already running, wait for the drive to report `Down` and check that it is empty.
Labelling overwrites tape contents.

```bash
for vid in A0001 A0002 A0003; do
  cta-tape-label --drive drive1 --vid "$vid"
done
```

`cta-tape-label` creates the changer and drive directories as needed.
It skips the simulated mount delay but still waits if another drive is using the changer.

Check that each labelled tape is back in its slot and has a non-zero size.

```bash
ls -l /var/lib/cta/virtual-library/contents/SIM_LIB_1/slots/
```

### Start the tape daemons

Start each daemon in a separate terminal.

```bash
cta-taped --config /etc/cta/cta-taped-drive1.toml
```

```bash
cta-taped --config /etc/cta/cta-taped-drive2.toml
```

Use `cta-admin drive ls` to check the [desired and reported states](../../../concepts/components/tape-daemon.md#desired-and-reported-state) of both drives.

## Mount, unload and dismount

The following examples show `contents/SIM_LIB_1/` as the changer moves `A0001.tape` from its slot to `drive1` and back.
The second drive stays empty and `A0002` and `A0003` stay in their slots.

By default, the virtual changer in `cta-taped` or `cta-tape-label` creates `changer/.lock` on the first mount or dismount.
It takes an exclusive `flock` on this file for each move, including the simulated mount delay.
The lock is released when the move ends or the process exits.
Leave the file in place so all processes lock the same file.
Drives can transfer data concurrently once the changer has loaded their tapes.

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

The drive saves changes on unload.
If `persist_on_flush` is true for the media type, the drive also saves changes on each flush.
If the process exits unexpectedly, the tape loses any changes since the last save.

Each save writes the full cartridge to a temporary file and renames it over the previous file.
Allow enough free disk space for one temporary copy per drive that can save concurrently.

## Interrupted moves

If an interrupted move leaves a cartridge in `changer/`, the next mount or dismount returns it to its slot.
Returning the cartridge to its slot leaves `.reserved` in place, so a new mount on that drive still fails.

`cta-taped` clears the reservation during drive cleanup after a failed tape session.
If the daemon itself exits, cleanup on the next Down-to-Up transition requires [`drive.lifecycle.eject_on_up = true`](../../../ops/deploy-and-configure/configuration/tape-daemon.md#choose-how-to-prepare-the-drive).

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
