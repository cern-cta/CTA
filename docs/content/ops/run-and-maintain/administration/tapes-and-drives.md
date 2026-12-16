!!! info "Documentation incomplete"

    This page contains TODOs for unfinished documentation. Address the marked items before removing this notice.

# Tapes, Drives, and Libraries

Day-to-day procedures for tape hardware and inventory.

## Register and commission resources

TODO: Document libraries, drives, media types, tape registration, and labelling.

## Change resource state

After requesting desired `Down`, wait for reported `Down` before accessing the drive hardware.
The daemon may still be finishing a tape session and cleanup while stopping.
Reported `Down` confirms that the daemon has stopped using the drive; it does not prove that the drive is empty.
See [Drive state and hardware access](../../../concepts/components/tape-daemon.md#drive-state-and-hardware-access) for the state model.

TODO: Document drive enable/disable commands and tape-state transitions. See [Tape Lifecycle](../../../concepts/tape/lifecycle.md).

## Encryption

Encryption is configured per tape pool in the catalogue.
The catalogue stores key names; the actual encryption keys should be supplied separately on the tape servers.
Before enabling encryption on a pool, [configure the taped](../../deploy-and-configure/configuration/tape-daemon.md#set-up-encryption) so that it knows where to find the encryption keys.

### Create an encrypted pool

The simplest way to start encrypting new archives is to create a separate tape pool.
Existing tapes can stay in their current pools and remain available for retrieval.
Create the new pool with a key name that exactly matches an entry in the servers' key files:

```sh
cta-admin tapepool add --name ENCRYPTED_POOL --vo VO --partialtapesnumber 1 --encryptionkeyname atlas_v1 --comment "Encrypted archives"
cta-admin tapepool ls --tapepool ENCRYPTED_POOL
```

Choose the VO and number of partial tapes to your liking.
Setting a nonempty key name also enables the pool's encrypted flag; check that the listing shows `encrypt` as true.

Assign labelled, empty tapes to the new pool, or configure a supply pool to provide them.
For an already registered and labelled empty tape:

```sh
cta-admin tape ch --vid EMPTY_VID --tapepool ENCRYPTED_POOL
```

For new media, follow [Media Initialisation](media-initialisation.md) first.

CTA records the pool's key name on each tape when it first writes to it, then uses that recorded name for reads and appends.
After the first write, check the tape's encryption key name and test a retrieval:

```sh
cta-admin tape ls --vid VID
```

### Enable encryption on an existing pool

If you need to reuse an existing pool, stop new archive mounts and let active writes finish before changing its key name with `cta-admin tapepool ch --tapepool POOL --encryptionkeyname atlas_v1`.
Before resuming writes, provide empty tapes and keep previously written, unencrypted tapes out of the pool's write candidates:

- Mark them full with `cta-admin tape ch --vid VID --full true`; they remain in the pool and available for retrieval.
- Or move them to another pool without encryption enabled using `cta-admin tape ch --vid VID --tapepool UNENCRYPTED_POOL`; their existing data remains unchanged and available for retrieval.

Otherwise, an attempt to append to a nonempty unencrypted tape in the encrypted pool fails and disables that tape.

### Rotate or stop assigning keys

Give each new key a distinct name, for example `atlas_v1`, then `atlas_v2`.
Do not change the key stored under an existing name in the JSON file.
Tapes written with `atlas_v1` still need its original key to be read.
To rotate a key, add `atlas_v2` alongside `atlas_v1` on all relevant tape servers, then update the pool:

```sh
cta-admin tapepool ch --tapepool POOL --encryptionkeyname atlas_v2
```

The new name applies to tapes that have no recorded key when first written.
Existing encrypted tapes keep their original key for both reads and appends, so retain the old keys for as long as those tapes need them.

To stop assigning encryption keys to new tapes, clear the pool's key name:

```sh
cta-admin tapepool ch --tapepool POOL --encryptionkeyname ""
```

This clears the pool's encrypted flag but leaves existing tapes' keys unchanged.
Keep daemon encryption enabled and the corresponding keys available while encrypted tapes remain in use.

## Verify and reclaim tapes

TODO: Document verification, reclamation prerequisites, and validation of the result. See [Tape Verification](../../tools/tape-verification.md) for verification-tool configuration and usage.

## Mounting and Unmounting a tape

TODO: Document prerequisites, mounting and unmounting commands, and checks before returning the drive to service. See [cta-smc](../../tools/cta-smc.md) for command syntax.

## Hardware maintenance

For new hardware, see [Hardware Installation](../../deploy-and-configure/deployment/tape-servers.md#commissioning-hardware). For existing hardware, follow [Hardware Replacement](#hardware-replacement) below.

## Labeling a tape

See [Media Initialisation](media-initialisation.md) for preparing, registering, and labelling media before use.

## Startup probing and stuck media

TODO: Document checking whether a tape is already loaded, interpreting probing and cleanup failures, and the conditions for operator intervention. Link drive state checks to [Tape Daemon Concepts](../../../concepts/components/tape-daemon.md).

## Hardware replacement

Replace tape servers, drives, or library hardware while preserving CTA metadata and configuration.

### Drain and isolate

TODO: Document how to stop new work and confirm that active tape sessions are complete.

### Replace and reconfigure

TODO: Document identity, device-path, library, and configuration changes.

### Validate and return to service

TODO: Document checks and criteria for resuming normal operation.

## Tape daemon diagnostics and recovery

See [Tape Daemon Troubleshooting](../../troubleshooting/tape-daemon.md) for drive down reasons and failure recovery.
Session summaries, counters, and hardware statistics are documented in [Tape Session Diagnostics](../monitoring/tape-session-diagnostics.md).
