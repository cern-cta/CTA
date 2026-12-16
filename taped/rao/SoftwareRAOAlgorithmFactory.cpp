/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "SoftwareRAOAlgorithmFactory.hpp"

#include "ConfigurableRAOAlgorithmFactory.hpp"
#include "NonConfigurableRAOAlgorithmFactory.hpp"
#include "common/exception/Exception.hpp"

namespace cta::tape::rao {

std::unique_ptr<RAOAlgorithm> createSoftwareRAOAlgorithm(const RAOParams& params,
                                                         drive::DriveInterface* drive,
                                                         cta::catalogue::Catalogue* catalogue) {
  const auto type = params.getAlgorithmType();
  switch (type) {
    case RAOParams::linear:
    case RAOParams::random:
      return NonConfigurableRAOAlgorithmFactory(type).createRAOAlgorithm();
    case RAOParams::sltf: {
      ConfigurableRAOAlgorithmFactory::Builder builder(params);
      builder.setDriveInterface(drive);
      builder.setCatalogue(catalogue);
      return builder.build()->createRAOAlgorithm();
    }
  }
  throw cta::exception::Exception("Unknown software RAO algorithm");
}

}  // namespace cta::tape::rao
