/*
 * SPDX-FileCopyrightText: 2022 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "ReadSessionFactory.hpp"

#include "common/dataStructures/LabelFormat.hpp"
#include "taped/file/cta/CtaReadSession.hpp"
#include "taped/file/enstore/EnstoreLargeReadSession.hpp"
#include "taped/file/enstore/EnstoreReadSession.hpp"
#include "taped/file/gnutar/GnuTarReadSession.hpp"
#include "taped/file/osm/OsmReadSession.hpp"

#include <memory>
#include <sstream>

namespace cta::tape::tapeFile {

std::unique_ptr<ReadSession>
ReadSessionFactory::create(drive::DriveInterface& drive, const daemon::VolumeInfo& volInfo, const bool useLbp) {
  using LabelFormat = cta::common::dataStructures::Label::Format;
  const LabelFormat labelFormat = volInfo.labelFormat;
  switch (labelFormat) {
    case LabelFormat::CTA:
      return std::make_unique<CtaReadSession>(drive, volInfo, useLbp);
    case LabelFormat::OSM:
      return std::make_unique<OsmReadSession>(drive, volInfo, useLbp);
    case LabelFormat::Enstore:
      return std::make_unique<EnstoreReadSession>(drive, volInfo, useLbp);
    case LabelFormat::EnstoreLarge:
      return std::make_unique<EnstoreLargeReadSession>(drive, volInfo, useLbp);
    case LabelFormat::GNUTar:
      return std::make_unique<GnuTarReadSession>(drive, volInfo, useLbp);
    default: {
      std::ostringstream ossLabelFormat;
      ossLabelFormat << std::showbase << std::internal << std::setfill('0') << std::hex << std::setw(4)
                     << static_cast<unsigned int>(labelFormat);
      throw TapeFormatError("In ReadSessionFactory::create(): unknown label format: " + ossLabelFormat.str());
    }
  }
}

}  // namespace cta::tape::tapeFile
