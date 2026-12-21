# Virtual Tape Library

`cta-vtl` implements the virtual drive, in-memory tape and media changer used to run CTA without tape hardware.
The drive and media changer factories select the virtual implementations for `virtual://` devices.

- [Filesystem-backed virtual tape library](../../../docs/content/dev/guides/tools-and-environment/filesystem-backed-virtual-tape-library.md) describes the library layout, configuration and cartridge lifecycle.
- [Filesystem-backed virtual drives](../../../docs/content/dev/guides/tools-and-environment/cta-dev.md#filesystem-backed-virtual-drives) explains how to deploy a virtual library with `cta-dev`.
- [Virtual drives for stress tests](../../../docs/content/dev/guides/testing/system-tests.md#virtual-drives-for-stress-tests) covers local stress tests and custom libraries.

## Why the factories use adapters

Each drive/mediachanger factory currently lives in the same library as the interface it returns.
For example, `cta-mediachanger-client` defines `MediaChangerProxy` and depends on `cta-vtl` to create a virtual changer.
If `VirtualMediaChanger` implemented `MediaChangerProxy` directly, `cta-vtl` would also depend on `cta-mediachanger-client`, creating a cycle.
The same applies to `DriveInterface` and the drive factory in `ctatapeddrive`.

[VirtualMediaChangerAdapter](../cta-mediachanger-client/src/VirtualMediaChangerAdapter.hpp) and [VirtualDriveAdapter](../../../taped/drive/VirtualDriveAdapter.hpp) implement those interfaces alongside their factories and delegate to `cta-vtl`.
This keeps both virtual devices together and the dependencies one-way.

We would not need the adapters if the creation and implementation were not part of the same library/target. In that case we could have a clean dependency tree and these classes could extend `MediaChangerProxy` and `DriveInterface` directly. Could be a future improvement, but requires some more refactoring...
