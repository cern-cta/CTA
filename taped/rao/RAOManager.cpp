/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "RAOManager.hpp"

#include "EnterpriseRAOAlgorithmFactory.hpp"
#include "SoftwareRAOAlgorithmFactory.hpp"
#include "common/exception/Exception.hpp"
#include "common/utils/Timer.hpp"
#include "taped/drive/DriveGeneric.hpp"

#include <numeric>

namespace cta::tape::rao {

void RAOManager::initializeHardware(cta::log::LogContext& lc) {
  if (!m_hardwareEnabled) {
    return;
  }
  try {
    const auto limits = m_drive->getLimitUDS();
    if (limits.maxSupported == 0) {
      throw cta::exception::Exception("Drive reported a zero hardware RAO batch limit");
    }
    m_maxFilesSupported = limits.maxSupported;
    cta::log::ScopedParamContainer params(lc);
    params.add("maxSupportedUDS", *m_maxFilesSupported);
    lc.log(cta::log::INFO, "Hardware RAO is available");
    return;
  } catch (const drive::DriveDoesNotSupportRAOException&) {
    lc.log(cta::log::INFO, "The drive does not support hardware RAO");
  } catch (const std::exception& ex) {
    cta::log::ScopedParamContainer params(lc);
    params.add(cta::semconv::log::exceptionMessage, ex.what());
    lc.log(cta::log::WARNING, "Hardware RAO capability query failed");
  }
  m_hardwareEnabled = false;
  m_maxFilesSupported.reset();
}

std::vector<uint64_t> RAOManager::queryRAO(const std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs,
                                           cta::log::LogContext& lc) {
  if (m_maxFilesSupported) {
    try {
      auto algorithm = EnterpriseRAOAlgorithmFactory(m_drive, *m_maxFilesSupported).createRAOAlgorithm();
      return performRAO(*algorithm, jobs, lc);
    } catch (const std::exception& ex) {
      cta::log::ScopedParamContainer params(lc);
      params.add(cta::semconv::log::exceptionMessage, ex.what());
      lc.log(cta::log::WARNING, "Hardware RAO failed; disabling it for this session");
      m_hardwareEnabled = false;
      m_maxFilesSupported.reset();
    }
  }

  // Software fallback is independent of hardware support and is never enabled implicitly.
  if (m_softwareRaoParams) {
    try {
      auto algorithm = createSoftwareRAOAlgorithm(*m_softwareRaoParams, m_drive, m_catalogue);
      return performRAO(*algorithm, jobs, lc);
    } catch (const std::exception& ex) {
      cta::log::ScopedParamContainer params(lc);
      params.add(cta::semconv::log::exceptionMessage, ex.what());
      lc.log(cta::log::WARNING, "Software RAO failed; preserving scheduler order");
    }
  }

  std::vector<uint64_t> order(jobs.size());
  std::iota(order.begin(), order.end(), 0);
  return order;
}

std::vector<uint64_t> RAOManager::performRAO(RAOAlgorithm& algorithm,
                                             const std::vector<std::unique_ptr<cta::RetrieveJob>>& jobs,
                                             cta::log::LogContext& lc) {
  cta::utils::Timer timer;
  auto order = algorithm.performRAO(jobs);
  cta::log::ScopedParamContainer params(lc);
  params.add("executedRAOAlgorithm", algorithm.getName());
  auto timings = algorithm.getRAOTimings();
  timings.insertAndReset("totalTime", timer);
  timings.addToLog(params);
  lc.log(cta::log::INFO, "RAO completed");
  return order;
}

}  // namespace cta::tape::rao
