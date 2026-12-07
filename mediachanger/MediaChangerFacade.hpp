/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "mediachanger/DmcProxy.hpp"
#include "mediachanger/MediaChangerProxy.hpp"
#include "mediachanger/RmcProxy.hpp"

namespace cta::mediachanger {

/// Routes hardware/operator media-changing requests according to the library slot.
class MediaChangerFacade : public MediaChangerProxy {
public:
  MediaChangerFacade(const RmcProxy& rmcProxy, log::Logger& log);

  void mountTapeReadOnly(const std::string& vid, const LibrarySlot& slot) override;
  void mountTapeReadWrite(const std::string& vid, const LibrarySlot& slot) override;
  void dismountTape(const std::string& vid, const LibrarySlot& slot) override;

private:
  MediaChangerProxy& getProxy(const LibrarySlot& slot);

  RmcProxy m_rmcProxy;
  DmcProxy m_dmcProxy;
};

}  // namespace cta::mediachanger
