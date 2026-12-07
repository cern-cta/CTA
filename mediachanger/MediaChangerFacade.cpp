/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "mediachanger/MediaChangerFacade.hpp"

#include "common/exception/Exception.hpp"

namespace cta::mediachanger {

MediaChangerFacade::MediaChangerFacade(const RmcProxy& rmcProxy, log::Logger& log)
    : m_rmcProxy(rmcProxy),
      m_dmcProxy(log) {}

void MediaChangerFacade::mountTapeReadOnly(const std::string& vid, const LibrarySlot& slot) {
  try {
    getProxy(slot).mountTapeReadOnly(vid, slot);
  } catch (exception::Exception& ne) {
    exception::Exception ex;
    ex.getMessage() << "Failed to mount tape for read-only access: vid=" << vid << " slot=" << slot.str() << ": "
                    << ne.getMessage().str();
    throw ex;
  }
}

void MediaChangerFacade::mountTapeReadWrite(const std::string& vid, const LibrarySlot& slot) {
  try {
    getProxy(slot).mountTapeReadWrite(vid, slot);
  } catch (exception::Exception& ne) {
    exception::Exception ex;
    ex.getMessage() << "Failed to mount tape for read/write access: vid=" << vid << " slot=" << slot.str() << ": "
                    << ne.getMessage().str();
    throw ex;
  }
}

void MediaChangerFacade::dismountTape(const std::string& vid, const LibrarySlot& slot) {
  try {
    getProxy(slot).dismountTape(vid, slot);
  } catch (exception::Exception& ne) {
    exception::Exception ex;
    ex.getMessage() << "Failed to dismount tape: vid=" << vid << " slot=" << slot.str() << ": "
                    << ne.getMessage().str();
    throw ex;
  }
}

MediaChangerProxy& MediaChangerFacade::getProxy(const LibrarySlot& slot) {
  if (slot.isDummy()) {
    return m_dmcProxy;
  }
  return m_rmcProxy;
}

}  // namespace cta::mediachanger
