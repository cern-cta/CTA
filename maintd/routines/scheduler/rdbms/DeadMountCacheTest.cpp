/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "DeadMountCache.hpp"

#include "common/log/DummyLogger.hpp"
#include "common/log/LogContext.hpp"

#include <cstdint>
#include <gtest/gtest.h>
#include <vector>

namespace cta::maintd {
namespace {

// Test double: counts fetches and returns canned, tagged data so the cache's per-round memo can be
// observed without any database. Uses the protected default constructor (no RelationalDB needed).
class CountingDeadMountCache : public DeadMountCache {
public:
  int fetchCount = 0;
  std::vector<uint64_t> fetchLimits;

protected:
  cta::common::dataStructures::DeadMountCandidateIDs fetchDeadMounts(uint64_t inactiveTimeLimit,
                                                                     log::LogContext& /*lc*/) override {
    ++fetchCount;
    fetchLimits.push_back(inactiveTimeLimit);
    cta::common::dataStructures::DeadMountCandidateIDs ids;
    ids.archiveActive.push_back(inactiveTimeLimit);  // tag the result so a caller can tell it apart
    return ids;
  }
};

}  // namespace

// Within one round, dead-mount discovery is fetched at most once per inactivity limit and reused;
// a new round clears the memo so the same limit is fetched again (bounding staleness to one round);
// round 0 (a direct, non-drain call) never caches.
TEST(DeadMountCache, SharesOnePerRoundPerLimitAndRefetchesEachRound) {
  cta::log::DummyLogger dl("dummy", "DeadMountCacheTest");
  cta::log::LogContext lc(dl);

  CountingDeadMountCache cache;

  // Round 0 is the no-drain context: it never caches, so each call fetches afresh.
  cache.getDeadMounts(100, 0, lc);
  cache.getDeadMounts(100, 0, lc);
  EXPECT_EQ(2, cache.fetchCount);

  // Same round, same limit: fetched once, reused thereafter, and the tagged data comes back.
  const auto first = cache.getDeadMounts(100, 1, lc);
  cache.getDeadMounts(100, 1, lc);
  EXPECT_EQ(3, cache.fetchCount);
  ASSERT_EQ(1u, first.archiveActive.size());
  EXPECT_EQ(100u, first.archiveActive[0]);

  // Same round, a different limit: a separate fetch.
  cache.getDeadMounts(200, 1, lc);
  EXPECT_EQ(4, cache.fetchCount);

  // A new round clears the memo, so the same limit is fetched again.
  cache.getDeadMounts(100, 2, lc);
  EXPECT_EQ(5, cache.fetchCount);
  cache.getDeadMounts(100, 2, lc);
  EXPECT_EQ(5, cache.fetchCount);
}

}  // namespace cta::maintd
