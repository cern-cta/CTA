/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "RAOAlgorithm.hpp"
#include "RAOParams.hpp"
#include "common/log/LogContext.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/DriveInterface.hpp"

#include <memory>
#include <optional>
#include <vector>

namespace cta::tape::rao {

/// Select hardware ordering and, when explicitly configured, software fallback for a retrieval session.
class RAOManager {
public:
  RAOManager() = default;

  /// The drive and catalogue must outlive the manager. Absent software settings disable software RAO.
  RAOManager(bool hardware,
             const std::optional<RAOParams>& softwareRaoParams,
             drive::DriveInterface* drive,
             cta::catalogue::Catalogue* catalogue)
      : m_hardwareEnabled(hardware),
        m_softwareRaoParams(softwareRaoParams),
        m_drive(drive),
        m_catalogue(catalogue) {}

  bool useRAO() const { return m_hardwareEnabled || m_softwareRaoParams.has_value(); }

  /// Probe hardware only when selected, after the tape thread permits drive access.
  /// Unsupported or failed probes leave software selection unchanged.
  void initializeHardware(cta::log::LogContext& lc);

  /// Hardware batch limit, absent when hardware RAO is unavailable.
  std::optional<uint64_t> getMaxFilesSupported() const { return m_maxFilesSupported; }

  /// Return job indices in retrieval order, preserving input order if no selected algorithm succeeds.
  std::vector<uint64_t> queryRAO(const std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs, cta::log::LogContext& lc);

private:
  bool m_hardwareEnabled = false;
  std::optional<RAOParams> m_softwareRaoParams;
  drive::DriveInterface* m_drive = nullptr;
  cta::catalogue::Catalogue* m_catalogue = nullptr;
  std::optional<uint64_t> m_maxFilesSupported;

  /// Execute and report a selected algorithm; failures are handled by the caller's fallback policy.
  std::vector<uint64_t> performRAO(RAOAlgorithm& algorithm,
                                   const std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs,
                                   cta::log::LogContext& lc);
};

}  // namespace cta::tape::rao
