# Filesystem-backed Virtual Tape Library

The virtual tape library lets the [tape daemon](tape-daemon.md) archive and retrieve files without tape hardware.
Each daemon uses a virtual drive and a virtual media changer in place of a SCSI drive and the connection to `cta-rmcd`.
The daemons share a filesystem so that any drive in the library can mount a tape written by another drive.

See [Deploy virtual drives](../../guides/tools-and-environment/cta-dev.md#filesystem-backed-virtual-drives) for local setup and [Custom libraries and drives](../../guides/testing/system-tests.md#custom-libraries-and-drives) for the Helm values.

## Library layout

Each cartridge has a volume identifier (VID) and a single `<VID>.tape` file.
The directory that contains the file tells you where the cartridge is.
For example, to see which tape the robot is moving, look in `contents/<library>/changer/`.

| Path relative to the shared directory | Contents |
| --- | --- |
| `config/media-types.toml` | Capacity and simulation settings for each media type |
| `config/<library>/library.toml` | Mount duration and changer timeout |
| `config/<library>/tapes/<VID>.toml` | Media type of the cartridge |
| `contents/<library>/slots/` | Cartridges available to mount |
| `contents/<library>/changer/` | Cartridge in transit and the changer lock |
| `contents/<library>/drives/<drive>/` | Cartridge in the drive and markers for the drive state |

## Mount, unload and dismount

The virtual media changer moves a cartridge by renaming its file twice.
It holds the changer lock across both moves, including the simulated mount delay.
Only one robot move can run at a time in each library.
Drives can transfer data concurrently once the robot has loaded them.

```text
Mount      Slot -> Changer -> Loaded drive
Unload     Loaded drive -> Unloaded drive
Dismount   Unloaded drive -> Changer -> Slot
```

The changer creates `drives/<drive>/.lock` to reserve the drive before it takes the cartridge from its slot.
It creates `.loaded` when the cartridge reaches the drive.
The drive reads the tape blocks and file marks into memory when the tape daemon checks that the drive is ready.

On unload, the drive saves changes and removes `.loaded`.
The cartridge still occupies the drive.
On dismount, the changer returns the cartridge to its slot and removes the drive's `.lock` marker.

## Interrupted moves

By default, the changer takes an exclusive `flock` on `changer/.lock`.
The file stays in place so that all daemons lock the same inode.
The kernel releases the lock when the last descriptor closes, even if the daemon dies.

After acquiring the lock, the changer checks for a cartridge in transit.
Only an interrupted move can leave a cartridge there after the lock changes hands.
The changer returns the cartridge to its slot before it starts the requested operation.
If the slot already contains a cartridge, recovery fails to avoid overwriting it.

The drive's occupancy marker survives a process exit.
A cleaner session can request a dismount without a VID.
The changer then returns any cartridge in that drive to its slot and clears the drive markers, even if the drive was already empty.

### Filesystems without shared locking

If the filesystem cannot enforce `flock` across nodes, pass `-DCTA_VIRTUAL_CHANGER_MARKER_LOCK=ON` to CMake.
All daemons that use the library must use the same locking method.
With this option, the changer creates `changer/.lock` exclusively and removes it when it releases the robot.

A process that dies while holding the marker leaves the robot unavailable.
Stop all clients of the library before removing a stale marker.
Also remove the persistent `changer/.lock` file while the library is idle when switching from `flock` to marker locking.

## Persistence and simulation limits

The drive writes a temporary file and renames it over the cartridge file when it saves changes.
By default, a process that exits before unload loses all changes since the tape was loaded.
With `persistOnFlush` enabled for the media type, the drive also saves changes on each flush.
Recovery of a cartridge can only restore the last saved contents.

The simulation models tape capacity, mount delays and file rates.
It exercises scheduling and file transfers without emulating SCSI commands, encryption or hardware failures.
