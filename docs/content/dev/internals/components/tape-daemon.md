# Tape Daemon Internals

The [tape daemon concepts](../../../concepts/components/tape-daemon.md) describe the lifetimes, state transitions, and transfer pipelines.
This page explains the implementation boundaries and invariants to preserve when changing `cta-taped`.
Paths below are relative to the repository root.

## Code map

| Area | Entry points and responsibility |
| --- | --- |
| Process integration | `taped/cta-taped.cpp` enters the common runtime; `TapedApp` constructs the catalogue, scheduler context, and daemon and exposes stop and health callbacks. |
| Daemon lifetime | `taped/TapeDaemon` manages registration and successive drive sessions; `DriveStartupPolicy` separates startup policy from execution. |
| Hardware ownership | `taped/session/DriveSession` prepares the drive, selects scheduler mounts, and decides whether another tape session may run. |
| Cartridge and transfer lifetime | `taped/session/TapeSession` assembles the archive or retrieve pipeline and coordinates completion and reporting. |
| Hardware boundary | `taped/drive/` provides drive operations, emptiness probing, and cleanup; cartridge movements go through `MediaChangerFacade`. |
| State and diagnostics | `catalogue/TapeDrivesCatalogueState` separates desired-state requests from reported state; `TapeSessionTracker` and `TapeSessionReporter` collect and publish session progress and outcomes. |

`TapeDaemon::registerDrive()` stores the scheduler backend name in drive configuration before marking registration complete.

`SchedulerContext` encapsulates scheduler backend setup.
Transfer code works through scheduler mount and job interfaces; backend-specific lifecycle work belongs outside the transfer pipeline.

## Ownership and cleanup

Tape-session cleanup establishes reuse after a normal transfer.
Do not add physical cleanup to drive-session destruction or daemon shutdown: hardware ownership may already have ended.
If a tape session throws without returning an outcome, recovery runs under the existing drive ownership before another mount is allowed, independently of `drive.lifecycle.eject_on_up`.

`DriveCleaner` runs after all other operations on the drive have stopped; the enclosing drive session reports the final `Down` status when required.
Cleanup proceeds as follows:

1. **Open the drive.** Report `Unloading` and open the drive, or use the already-open connection.
   If opening fails, ask the robot to remove the cartridge without specifying its identifier (an empty VID); the drive cannot be reused even if removal succeeds.
2. **Check readiness.** Poll while a tape in the drive is still loading or becoming ready, without waiting for an absent cartridge to arrive.
   The readiness timeout includes time spent opening the drive and reporting progress.
   Check at least once, even if the timeout has expired; it limits retries, not individual commands or the total cleanup time.
   If readiness times out, or the drive reports no media or a condition that polling cannot resolve, skip reading the label and continue cleanup.
   Device or command errors prevent reuse, but cleanup continues.
3. **Clear drive settings.** Attempt to clear the encryption key and disable logical block protection, even if the drive is empty.
   Attempt both operations; either failure prevents reuse, but cleanup continues.
4. **Read the label and unload.** Ask the tape driver whether a tape is present; if this check fails, assume one may be present.
   If the driver reports no tape, finish cleanup without unloading or contacting the robot; any earlier failures still prevent reuse.
   When a tape may be present and is ready, rewind and try to read its label.
   Reading requires the label format recorded in the catalogue for the supplied VID; if that VID is unknown or reading fails, continue without a label.
   Attempt to unload any tape that may be present, continuing even if unloading fails.
5. **Return the cartridge to the library.** If the presence check did not report an empty drive, report `Unmounting` and ask the robot to remove the cartridge, even if unloading failed.
   Use the VID read from the label, or the supplied VID if no label was read.
   If removal fails, retry with an empty VID to bypass the robot's cartridge-name check; if no VID is known, make only this attempt.
6. **Handle failed removal.** If the robot cannot remove the cartridge, prevent drive reuse and attempt to disable the supplied VID in the catalogue (`ACTIVE` → `DISABLED`, `REPACKING` → `REPACKING_DISABLED`).
   An unknown VID or a tape in another state is left unchanged; catalogue errors are logged.
7. **Decide whether the drive can be reused.** The driver must have reported no tape or robotic dismount must have succeeded.
   The drive must also be usable, the encryption key cleared, and logical block protection disabled.
   Unexpected cleanup failures also prevent reuse; a label or unload failure alone does not.
   If the cleaner opened the drive, it also reads, logs and clears tape alerts; failure to read these alerts does not prevent reuse.

`DriveReservation` currently tracks ownership within the process only.
It does not exclude another process from the device and is not a SCSI reservation.

## Worker lifetime and completion

Pipeline workers borrow session resources, including buffers, reporting objects, and hardware interfaces.
All workers must stop before those resources are destroyed or recovery cleanup accesses the drive.

`WorkerFailureHandling.hpp` deliberately exits without stack unwinding when an exception escapes worker startup or joining and termination cannot be established.
Ordinary exception recovery here could destroy borrowed state or operate the drive while a worker still uses it.
This path requires recovery on restart and cannot guarantee final reporting or cartridge cleanup.

The [transfer pipeline description](../../../concepts/components/tape-daemon.md#transfer-threads-and-buffers) explains archive flush boundaries and retrieval completion after tape cleanup.

## Outcomes and state publication

`DriveSession` reports `Preparing` before acquiring hardware, `Up` after successful preparation, and `Down` after releasing ownership.
Cleanup reports its tape-session phases while the drive remains `Preparing`; an emptiness probe has no tape session.

`TapeDrivesCatalogueState` maps drive and session reports to the existing catalogue status field without changing desired state.
`Preparing` maps to `Starting`; active session phases take precedence, while Loading, Finalizing, and Finished leave the previous status unchanged.
Legacy clients can therefore display Up during preparation; this does not establish readiness for scheduled work.

`TapeSessionResult` separates session success from drive reusability.
A failed session can leave the drive reusable; successful transfers can still be followed by cleanup or reporting failures.
Do not use either property as a substitute for the other.

Failure counters identify failed operations, not root causes; informational events and TapeAlerts alone do not mark a session unsuccessful.
The [diagnostics reference](../../../ops/run-and-maintain/monitoring/tape-session-diagnostics.md) documents the published fields.

Finishing a drive session must not overwrite a newer desired `Up` simply because it reports `Down`.
Failure and shutdown paths explicitly request desired `Down` and preserve an existing specific reason where possible.
That preservation currently uses a non-atomic read and update, so a concurrent desired-state change can be overwritten.
