# Media Changer Client

The `cta-mediachanger-client` library provides the media-changer interface used by `cta-taped`, `cta-readtp` and `cta-tape-label`.
The factory selects a remote or dummy/manual proxy, or the virtual media changer adapter for `virtual://` drives.
The library also handles slot parsing and the protocol and transport for remote mount and dismount requests.

The related components are:

| Path | Responsibility |
| --- | --- |
| `lib/cpp/cta-mediachanger-client/` | Tape-facing media-changer client library. |
| [`lib/cpp/cta-vtl/`](../cta-vtl/README.md) | Virtual tape library with a drive, in-memory tape and media changer. |
| `app/cta-rmcd/` | Remote Media Changer Daemon. |
| `tools/cta-smc/` | SCSI Media Changer command-line client for rmcd. |
| `lib/cpp/cta-rmc/` | Common library functions shared by rmcd and smc. |

## History

The Remote Media Changer dates back to SHIFT at CERN, circa 1990.
It supports SCSI communication with IBM and Spectra Logic tape libraries.
The Oracle/StorageTek ACS interface was deprecated in 2021 after Oracle withdrew from the tape market.

The RMC code was converted from C to C++, reformatted with clang and reorganised in August 2025.
For earlier history, see the [previous source repository](https://gitlab.cern.ch/cta/CTA-old/-/tree/master/mediachanger/castorrmc).

See [Media Changer Daemon internals](../../../docs/content/dev/internals/components/media-changer-daemon.md) and [Operations configuration](../../../docs/content/ops/deploy-and-configure/configuration/media-changer-daemon.md).
