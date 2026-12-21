# Filesystem-backed Virtual Tape Library

The virtual tape library lets the [tape daemon](tape-daemon.md) archive and retrieve files without tape hardware.
The simulation models tape capacity, mount delays and file rates.
It exercises scheduling and file transfers without emulating SCSI commands, encryption or hardware failures.

`cta-taped` runs the virtual drive and media changer in the same process.
Virtual drives do not require `cta-rmcd`.
The daemons share a filesystem so that any drive in the library can mount a tape written by another drive.

The standalone `cta-vtl` library in `lib/cpp/cta-vtl/` implements the virtual drive, in-memory tape and media changer.
The drive factory in `taped/drive/` and the media changer factory in `lib/cpp/cta-mediachanger-client/` select adapters for devices configured with `virtual://`.
The adapters translate between the hardware interfaces and the virtual library.

For a deployment example, see [Virtual drives with `cta-dev`](../../guides/tools-and-environment/cta-dev.md#filesystem-backed-virtual-drives) and [Custom libraries and drives](../../guides/testing/system-tests.md#custom-libraries-and-drives).

!!! info

    The virtual tape library and its drives go by many names, including but not limited to: StressDrive, MockDrive, VtlDrive, ScrewDrive and TapeishDrive.
    However, to keep the implementation somewhat reasonable to follow, the internals use the terminology "virtual drive/library".

## Library layout

Each cartridge has a volume identifier (VID) and a single `<VID>.tape` file.
The file follows the same path through the directories as a cartridge through a physical library.
The robot takes the cartridge from a slot, carries it to a drive and later returns it to the slot.

Directories represent locations and marker files record additional state.
For example, you can see which cartridge the robot is carrying by looking in `contents/<library>/changer/`.

| Path relative to the shared directory | Contents |
| --- | --- |
| `config/media-types.toml` | Capacity and simulation settings for each media type |
| `config/<library>/library.toml` | Mount duration and changer timeout |
| `config/<library>/tapes/<VID>.toml` | Media type of the cartridge |
| `contents/<library>/slots/` | Cartridges available to mount |
| `contents/<library>/changer/` | Cartridge in transit and the changer lock |
| `contents/<library>/drives/<drive>/` | Cartridge in the drive and markers for the drive state |

## Manual provisioning

This example adds one drive and one blank tape to an existing CTA installation.
You need access to `cta-admin` and an existing tape pool.

Choose a shared filesystem that enforces `flock` across all hosts that access the library.
If the filesystem cannot provide this, see [Filesystems without shared locking](#filesystems-without-shared-locking) before deploying.
All tape daemons and the labelling tool need read access to `config/` and read and write access to `contents/`.

### Create the library and a blank tape

Use a new directory so that you do not create a second cartridge for a VID already in a drive or in transit.
Run these commands as the tape daemon user with write access to the parent directory.

```bash
(
  set -e
  mkdir /var/lib/cta/virtual-library
  cd /var/lib/cta/virtual-library
  mkdir -p config/SIM_LIB_1/tapes contents/SIM_LIB_1/slots
  touch contents/SIM_LIB_1/slots/A0001.tape
)
```

An empty `.tape` file represents a blank cartridge.
Save the following three files relative to `/var/lib/cta/virtual-library/`.

`config/SIM_LIB_1/library.toml`

```toml
[library]
mount_duration_min_ms = 5000
mount_duration_max_ms = 5000  # Equal bounds give a fixed 5 s mount delay
changer_timeout_ms = 30000    # Wait up to 30 s for the robot
```

`config/SIM_LIB_1/tapes/A0001.toml`

```toml
media_type = "SIM_TEST"
```

`config/media-types.toml`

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

### Configure the drive

Create `/etc/cta/cta-taped-drive1.toml` from a working [tape daemon configuration](../../../ops/deploy-and-configure/configuration/tape-daemon.md).
Update the existing `[drive]` section.

```toml
[drive]
name = "drive1"
device = "virtual:///var/lib/cta/virtual-library"
logical_library_name = "SIM_LIB_1"
control_path = "smc0"
```

The `virtual://` URI points to the directory containing both `config/` and `contents/`.
The configuration requires a control path, but the virtual changer ignores the SCSI address.

In this example, `cta-tape-label` creates `changer/` and `drives/drive1/` under `contents/SIM_LIB_1/` when you label the first tape.
If you start `cta-taped` first, it creates these directories instead.
Both tools manage the marker files automatically.

### Register and label the tape

Register the logical library, media type and tape in the catalogue.
Use the same names and capacity as in the TOML files.
Replace `testpool` with your tape pool.

```bash
cta-admin logicallibrary add --name SIM_LIB_1 --comment "Virtual library"
cta-admin mediatype add --name SIM_TEST --cartridge GENERIC \
  --capacity 67108864 --comment "Virtual tape"
cta-admin tape add --vid A0001 --mediatype SIM_TEST --logicallibrary SIM_LIB_1 \
  --tapepool testpool --vendor virtual --purchaseorder test --full false \
  --comment "Virtual tape"
```

On the tape server, label the new blank tape before starting the daemon.
The `--drive drive1` option selects `/etc/cta/cta-taped-drive1.toml`.
Labelling overwrites tape contents, so check the VID and drive configuration first.

```bash
cta-tape-label --drive drive1 --vid A0001
```

`cta-tape-label` skips the simulated mount delay to save time when labelling many tapes.
It still waits for the robot if another drive is using it.

After labelling, check that `contents/SIM_LIB_1/slots/A0001.tape` exists and has a non-zero size.

### Start the drive

Start one tape daemon per drive.
Each daemon registers its drive with CTA on startup.

```bash
cta-taped --config /etc/cta/cta-taped-drive1.toml
```

From an administration shell, check the drive state.
If the drive is Down, bring it Up.

```bash
cta-admin drive ls drive1
cta-admin drive up drive1 --reason "Virtual library ready"
```

### Add tapes or drives

To add a tape of the same type, choose a VID that is unique across CTA.
Copy `config/SIM_LIB_1/tapes/A0001.toml` to `config/SIM_LIB_1/tapes/<VID>.toml` and create an empty `contents/SIM_LIB_1/slots/<VID>.tape`.
Register only the new tape and label it with an idle drive in the Down state.

To add a drive, give the new daemon a unique drive name and its own configuration file.
Use the same library root and logical library name.
Follow the [requirements for multiple drives on one host](../../../ops/deploy-and-configure/configuration/tape-daemon.md#prepare-the-deployment) if the daemons share a host.

## Mount, unload and dismount

The file trees follow `A0001.tape` from its slot to `drive1` and back.

The virtual media changer moves a cartridge by renaming its file twice.
It holds the changer lock across both moves, including the simulated mount delay.
Only one robot move can run at a time in each library.
Drives can transfer data concurrently once the robot has loaded them.

### Mount

Before moving the cartridge out of its slot, the changer creates `drives/drive1/.lock` to reserve the destination.
While the cartridge is in `changer/`, the drive directory contains no tape.
The drive uses the marker to distinguish a mount in progress (`NotReady`) from an empty drive (`Absent`).

```text
Idle                        Mounting
SIM_LIB_1/                  SIM_LIB_1/
|-- changer/                |-- changer/
|   `-- .lock               |   |-- .lock
`-- slots/                  |   `-- A0001.tape
    `-- A0001.tape          `-- drives/drive1/
                                `-- .lock
```

### Load and unload

The changer moves the cartridge into the drive and creates `.loaded`.
The drive reports `Ready` only when both the cartridge and `.loaded` are present.

On unload, the drive saves changes and removes `.loaded`.
The drive now reports `NotReady`, but the cartridge remains in the drive until dismount.
The marker lets the drive change state without moving the cartridge file.

```text
Loaded                      Unloaded
SIM_LIB_1/                  SIM_LIB_1/
|-- changer/                |-- changer/
|   `-- .lock               |   `-- .lock
`-- drives/drive1/          `-- drives/drive1/
    |-- .lock                   |-- .lock
    |-- .loaded                 `-- A0001.tape
    `-- A0001.tape
```

### Dismount

The changer moves the cartridge through `changer/` back to its slot.
It then removes the drive's `.lock` marker so that the next mount can reserve the drive.

```text
Dismounted
SIM_LIB_1/
|-- changer/
|   `-- .lock
`-- slots/
    `-- A0001.tape
```

## Persistence

Each drive holds the entire contents of its loaded tape in memory.
When sizing a host, allow for all tapes its drives can load at the same time.

The drive saves changes on unload.
If `persist_on_flush` is true for the media type, the drive also saves changes on each flush.
If the process exits unexpectedly, the tape loses any changes since the last save.

Each save writes the full cartridge to a temporary file and renames it over the previous file.
Allow enough free disk space for one temporary copy per drive that can save concurrently.

## Interrupted moves

By default, the changer takes an exclusive `flock` on `changer/.lock` for each move.
The file exists even when the robot is idle.
Do not delete it while using `flock`, as all clients must lock the same inode.

If the daemon dies during the mount delay, the kernel releases the changer lock when the last descriptor closes.
The cartridge remains in `changer/` and the drive stays reserved.

The next mount or dismount automatically returns the cartridge to its slot after acquiring the changer lock.
If the slot already contains a cartridge with the same VID, recovery stops to avoid overwriting it.
In that case, stop all clients of the library and investigate both files before retrying.

```text
Interrupted mount           After cartridge recovery
SIM_LIB_1/                  SIM_LIB_1/
|-- changer/                |-- changer/
|   |-- .lock               |   `-- .lock
|   `-- A0001.tape          |-- drives/drive1/
`-- drives/drive1/          |   `-- .lock
    `-- .lock               `-- slots/
                                `-- A0001.tape
```

The drive's `.lock` marker still prevents a new mount on `drive1`.
A cleaner session can request a dismount without a VID.
The changer returns any cartridge in the drive to its slot and clears the drive markers.
In this example the drive is already empty, so cleanup only removes `drives/drive1/.lock`.

## Filesystems without shared locking

If the filesystem cannot enforce `flock` across nodes, pass `-DCTA_VIRTUAL_CHANGER_MARKER_LOCK=ON` to CMake.
Use the same locking method for all instances of `cta-taped` and `cta-tape-label` that access the library.
With this option, the changer creates `changer/.lock` exclusively and removes it when it releases the robot.

A process that dies while holding the marker leaves the robot unavailable.
Stop all clients of the library before removing a stale marker.
Also remove the persistent `changer/.lock` file while the library is idle when switching from `flock` to marker locking.
