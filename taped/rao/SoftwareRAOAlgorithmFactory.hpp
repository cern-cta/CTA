/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "RAOAlgorithm.hpp"
#include "RAOParams.hpp"
#include "taped/drive/DriveInterface.hpp"

namespace cta::catalogue {
class Catalogue;
}

namespace cta::tape::rao {

/// Construct the selected software algorithm; SLTF obtains tape geometry from the drive and catalogue.
std::unique_ptr<RAOAlgorithm>
createSoftwareRAOAlgorithm(const RAOParams& params, drive::DriveInterface* drive, cta::catalogue::Catalogue* catalogue);

}  // namespace cta::tape::rao
