# GNU tar tape format support in `cta-taped`: summary

## What the feature does
`cta-taped` can now **read** tapes written with GNU tar, as a new label format **`GNUTar` (code 4)**. It is read-only; CTA can't write tapes in this format.

**Tape layout it expects:**
- One tar archive per tape file, each ending with a file mark.
- No volume label: fSeq 1 starts at the very beginning of the tape.
- An optional `tar -V` volume header is accepted.
- Any blocking factor up to 8 MiB records (up to `tar -b 16384`). `-b 8192`, which writes 4 MiB records, works.

**Reading:**
- The reader takes the first regular file in each archive.
- It skips GNU long-name, PAX, volume, directory and link entries, and handles sizes over 8 GiB in GNU tar's default format.
- It rejects bad checksums, non-tar data and sparse files.
- It parses the tar format with its own code; no GNU tar code is included or linked.

**Positioning:**
- **By block ID** (the drive's logical block number, as printed by `mt tell`) when the catalogue holds one. The reader doesn't move the tape when recalls follow each other in tape order.
- **By fSeq** (counting file marks) when the block ID is 0, except for fSeq 1. Going back to fSeq 1 rewinds.

**Safety check:** the size in the tar header must equal the catalogue file size. A wrong block ID or fSeq fails that recall cleanly; the rest of the mount carries on.

**Integration with the rest of `cta-taped`:**
- The cleaner session (the recovery routine after a failed mount) accepts GNUTar tapes. It uses the `tar -V` label as the tape name if there is one, otherwise the VID from the catalogue.
- RAO (recall reordering) is turned off for GNUTar.

## Verification
- **Unit tests:** 15 GNU tar tests using the in-memory fake drive.
- **Regression check:** 386 tape-related `cta-taped` unit tests pass.
- **Real tapes:** 3 files recalled with `cta-test-gnutar-reader` on an LTO-7 drive with LTO-6 media; checksums matched. Block-ID mode also worked on a real tape.

## New test tool: `cta-test-gnutar-reader`
It's in the **`cta-test-external-tape-formats`** RPM, next to the Enstore and OSM readers; on Debian it goes in `cta-tests`. It reads one archive from a real or mhVTL drive through the production read path.

```
cta-test-gnutar-reader <drive name> <nst device> [VID|-] [fSeq|-] [output directory|-] [block ID]
cta-test-gnutar-reader -h
```

It:
- writes the file to `<dir>/<name stored in the tar header>`, never overwriting an existing file and never writing outside the folder
- prints the name, size, adler32 checksum and throughput
- prints the block IDs where this archive and the next one start
- prints the time each step takes
- reads the drive's model from the system, as `cta-taped` does; `CTA_TEST_DRIVE_PRODUCT` overrides it
- doesn't require the mhVTL test drive

## Files

### New: `taped/file/`
| File | Purpose |
|---|---|
| `GnuTarFileHeaderStructure.hpp/.cpp` | Decodes the 512-byte tar header and checks its checksum |
| `GnuTarReadSession.hpp/.cpp` | Per-mount session: checks the first record is tar, rewinds |
| `GnuTarFileReader.hpp/.cpp` | Production reader: positioning, header parsing, data, size check, block-ID tracking |
| `GnuTarFileTest.cpp` | Unit tests (built into `cta-unit-tests`) |
| `GnuTarReaderTest.cpp` | The `cta-test-gnutar-reader` tool |

### Modified
| File | Change |
|---|---|
| `common/dataStructures/LabelFormat.hpp` | Adds `GNUTar = 0x04` and accepts it as valid |
| `lib/protobuf/include/protobuf/admin/LabelFormatSerDeser.hpp` | Converts `GNUTar` to and from the admin protobuf message |
| `lib/protobuf/external/xrootd-ssi-protobuf-interface/eos_cta/protobuf/cta_admin.proto` | Adds `GNUTar = 4` (submodule) |
| `taped/file/CMakeLists.txt` | Builds the new sources, the unit tests, and the tool, and installs the tool |
| `taped/file/FileReaderFactory.cpp` | Creates the GNU tar reader for GNUTar tapes |
| `taped/file/ReadSessionFactory.cpp` | Creates the GNU tar session for GNUTar tapes |
| `taped/file/HeaderChecker.cpp` | Volume label check for GNUTar: uses the `tar -V` label if there is one |
| `taped/drive/DriveCleaner.cpp` | No label on the tape → falls back to the catalogue VID |
| `taped/session/TapeSession.cpp` | Turns RAO off for GNUTar (`configureRAO`) |
| `packaging/rpm/cta.spec.in` | Adds the tool to `cta-test-external-tape-formats` |
| `packaging/deb/cta-tests.lintian-overrides` | "No man page" entry for the tool |

## Before committing or opening a merge request
1. **The protobuf submodule:** the `GNUTar = 4` change in `cta_admin.proto` has to be committed and merged upstream first (`eos/xrootd-ssi-protobuf-interface`), then the submodule bumped in CTA. Until then, a clean clone or CI build fails.
2. **When importing tapes into the catalogue:** each tape file needs:
   - label format 4
   - the correct fSeq
   - the exact file size (the reader checks it)
   - ideally the archive's starting block ID from `mt tell`, in `BLOCK_ID`
3. **Not tested yet:** going back to an earlier file by counting file marks (when no block ID is stored and the target isn't fSeq 1). The fake test drive can't simulate it, so try it once on mhVTL or a real tape.
