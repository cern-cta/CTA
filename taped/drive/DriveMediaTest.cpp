/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "DriveGeneric.hpp"
#include "taped/system/Wrapper.hpp"

#include <chrono>
#include <cstring>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <memory>
#include <thread>

namespace cta::tape::drive {
namespace {

using testing::_;
using testing::An;
using testing::Return;
using namespace std::chrono_literals;

// Script the actual ioctl boundary, including the driver's cached status, without replacing DriveGeneric logic.
class DriveMediaTest : public testing::Test {
protected:
  testing::StrictMock<System::mockWrapper> m_wrapper;
  std::unique_ptr<DriveLTO> m_drive;
  unsigned m_opens = 0;
  unsigned m_closes = 0;

  void SetUp() override {
    EXPECT_CALL(m_wrapper, open(_, _)).WillRepeatedly([&](const char*, int flags) {
      EXPECT_EQ(O_RDWR | O_NONBLOCK, flags);
      ++m_opens;
      return 7;
    });
    EXPECT_CALL(m_wrapper, close(7)).WillRepeatedly([&](int) {
      ++m_closes;
      return 0;
    });
    SCSI::DeviceInfo device {};
    device.nst_dev = "/dev/nst-test";
    m_drive = std::make_unique<DriveLTO>(device, m_wrapper);
  }

  void expectNotReady(std::chrono::milliseconds timeout, const std::string& reason, bool retryWhenAbsent) {
    try {
      m_drive->waitUntilTapeLoaded(timeout, retryWhenAbsent);
      FAIL() << "Expected MediaNotReady";
    } catch (const MediaNotReady& ex) {
      EXPECT_THAT(ex.getMessageValue(), testing::HasSubstr(reason));
    }
  }

  void expectDeviceFailure() {
    try {
      m_drive->waitUntilTapeLoaded(1s, /*retryWhenAbsent=*/true);
      FAIL() << "Expected a device or command error";
    } catch (const MediaNotReady&) {
      FAIL() << "Device errors must not be classified as recoverable media readiness failures";
    } catch (const exception::Exception&) {}
  }

  static int sense(sg_io_hdr_t* command, uint8_t key, uint8_t asc, uint8_t ascq) {
    command->status = SCSI::Status::CHECK_CONDITION;
    command->driver_status = SCSI::DriverStatus::SENSE;
    std::memset(command->sbp, 0, command->mx_sb_len);
    command->sb_len_wr = 18;
    command->sbp[0] = 0x70;
    command->sbp[2] = key;
    command->sbp[12] = asc;
    command->sbp[13] = ascq;
    command->sbp[7] = 10;
    return 0;
  }

  void expectStatus(bool online) {
    EXPECT_CALL(m_wrapper, ioctl(7, MTIOCGET, An<mtget*>())).WillOnce([=](int, unsigned long, mtget* status) {
      *status = {};
      status->mt_gstat = online ? GMT_ONLINE(0xffffffff) : GMT_DR_OPEN(0xffffffff);
      return 0;
    });
  }
};

TEST_F(DriveMediaTest, RefreshReportsMediaStateWithoutRequiringReadiness) {
  for (const auto& [statusBits, expected] : {
         std::pair<long, MediaState> {GMT_ONLINE(0xffffffff),  MediaState::Ready   },
         {GMT_DR_OPEN(0xffffffff), MediaState::Absent  },
         {0,                       MediaState::NotReady}
  }) {
    EXPECT_CALL(m_wrapper, ioctl(7, MTIOCGET, An<mtget*>())).WillOnce([&](int, unsigned long, mtget* status) {
      EXPECT_EQ(m_closes + 1, m_opens);
      *status = {};
      status->mt_gstat = statusBits;
      return 0;
    });
    EXPECT_EQ(expected, m_drive->refreshDevice());
  }
  EXPECT_EQ(4, m_opens);
  EXPECT_EQ(3, m_closes);
}

TEST_F(DriveMediaTest, RefreshAfterLoadTimeoutReplacesStaleAbsenceWithNotReady) {
  expectStatus(false);
  EXPECT_FALSE(m_drive->hasTapeInPlace());
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
    return sense(command, 2, 0x04, 1);
  });
  expectNotReady(0ms, "Drive readiness timed out", /*retryWhenAbsent=*/false);

  EXPECT_CALL(m_wrapper, ioctl(7, MTIOCGET, An<mtget*>())).WillOnce([&](int, unsigned long, mtget* status) {
    EXPECT_EQ(2, m_opens);
    EXPECT_EQ(1, m_closes);
    *status = {};
    return 0;
  });
  EXPECT_EQ(MediaState::NotReady, m_drive->refreshDevice());
}

TEST_F(DriveMediaTest, RefreshPropagatesStatusFailure) {
  EXPECT_CALL(m_wrapper, ioctl(7, MTIOCGET, An<mtget*>())).WillOnce([](int, unsigned long, mtget*) {
    errno = EIO;
    return -1;
  });
  EXPECT_THROW(m_drive->refreshDevice(), exception::Errnum);
}

TEST_F(DriveMediaTest, ReadyProbeRefreshesDriverBeforeMediaAccess) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
    EXPECT_EQ(SCSI::Commands::TEST_UNIT_READY, command->cmdp[0]);
    EXPECT_EQ(60000, command->timeout);
    return 0;
  });
  expectStatus(true);
  EXPECT_NO_THROW(m_drive->waitUntilTapeLoaded(1s, /*retryWhenAbsent=*/true));
  EXPECT_EQ(2, m_opens);
  EXPECT_EQ(1, m_closes);
}

TEST_F(DriveMediaTest, ExplicitNonRetryableConditionsStopWithoutReopening) {
  for (const auto& [asc, ascq] : {
         std::pair {0x3a, 0x04},
         {0x04, 0x02},
         {0x04, 0x03},
         {0x53, 0x00}
  }) {
    SCOPED_TRACE((asc << 8) | ascq);
    for (const bool retryWhenAbsent : {true, false}) {
      EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
        .WillOnce([=](int, unsigned long, sg_io_hdr_t* command) { return sense(command, 2, asc, ascq); });
      expectNotReady(1s, "TEST UNIT READY", retryWhenAbsent);
    }
  }
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, AbsenceFailsWithoutRetryWhenDisabled) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
    return sense(command, 2, 0x3a, 0);
  });
  expectNotReady(5s, "TEST UNIT READY", /*retryWhenAbsent=*/false);
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, PollsThroughCartridgeDeliveryAndLoading) {
  // A short polling budget must not shorten individual SCSI commands, including retries.
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return sense(command, 2, 0x3a, 0);
    })
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return sense(command, 2, 0x04, 1);
    })
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return sense(command, 6, 0x28, 0);
    })
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return 0;
    });
  expectStatus(true);
  EXPECT_NO_THROW(m_drive->waitUntilTapeLoaded(5s, /*retryWhenAbsent=*/true));
  EXPECT_EQ(2, m_opens);
  EXPECT_EQ(1, m_closes);
}

TEST_F(DriveMediaTest, TimesOutIfCartridgeNeverArrives) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
    .WillRepeatedly([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return sense(command, 2, 0x3a, 0);
    });
  expectNotReady(100ms, "Drive readiness timed out: TEST UNIT READY", /*retryWhenAbsent=*/true);
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, UnitAttentionIsRetriedBeforeObservingReadiness) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) { return sense(command, 6, 0x28, 0); })
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) { return sense(command, 2, 0x3a, 0); });
  EXPECT_THROW(m_drive->waitUntilTapeLoaded(1s, /*retryWhenAbsent=*/false), MediaNotReady);
}

TEST_F(DriveMediaTest, UnrecognizedNotReadyCanRecoverBeforeTimeout) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
    .WillOnce([](int, unsigned long, sg_io_hdr_t* command) { return sense(command, 2, 0x80, 0); })
    .WillOnce(Return(0));
  expectStatus(true);
  EXPECT_NO_THROW(m_drive->waitUntilTapeLoaded(5s, /*retryWhenAbsent=*/false));
}

TEST_F(DriveMediaTest, UnrecognizedNotReadyTimesOutWithoutFailingDrive) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>()))
    .WillRepeatedly([](int, unsigned long, sg_io_hdr_t* command) { return sense(command, 2, 0x04, 0); });
  expectNotReady(100ms, "Drive readiness timed out: TEST UNIT READY", /*retryWhenAbsent=*/true);
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, OtherSenseKeysAreDeviceFailures) {
  for (const auto& [key, asc] : {
         std::pair {1, 0x00},
         {3, 0x53},
         {4, 0x53}
  }) {
    SCOPED_TRACE(key);
    EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([=](int, unsigned long, sg_io_hdr_t* command) {
      return sense(command, key, asc, 0);
    });
    expectDeviceFailure();
  }
}

TEST_F(DriveMediaTest, MalformedSenseRemainsADeviceFailure) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
    sense(command, 2, 0x3a, 0);
    command->sb_len_wr = 0;
    return 0;
  });
  expectDeviceFailure();
}

TEST_F(DriveMediaTest, RefreshedOfflineStatusIsADeviceFailure) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce(Return(0));
  expectStatus(false);
  expectDeviceFailure();
}

TEST_F(DriveMediaTest, NonpositiveTimeoutMakesOneFullTimeoutProbeWithoutRetry) {
  for (const auto timeout : {0ms, -1ms}) {
    EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
      EXPECT_EQ(60000, command->timeout);
      return sense(command, 6, 0x29, 0);
    });
    expectNotReady(timeout, "Drive readiness timed out", /*retryWhenAbsent=*/true);
  }
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, SuccessfulProbeAfterTimeoutRefreshesDriver) {
  constexpr auto timeout = 20ms;
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([=](int, unsigned long, sg_io_hdr_t* command) {
    EXPECT_EQ(60000, command->timeout);
    std::this_thread::sleep_for(timeout + 10ms);
    return 0;
  });
  expectStatus(true);
  EXPECT_NO_THROW(m_drive->waitUntilTapeLoaded(timeout, /*retryWhenAbsent=*/true));
  EXPECT_EQ(2, m_opens);
  EXPECT_EQ(1, m_closes);
}

TEST_F(DriveMediaTest, UnreadyProbeAfterTimeoutDoesNotRetryOrRefreshDriver) {
  constexpr auto timeout = 20ms;
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([=](int, unsigned long, sg_io_hdr_t* command) {
    EXPECT_EQ(60000, command->timeout);
    std::this_thread::sleep_for(timeout + 10ms);
    return sense(command, 2, 0x04, 1);
  });
  expectNotReady(timeout, "Drive readiness timed out", /*retryWhenAbsent=*/true);
  EXPECT_EQ(1, m_opens);
  EXPECT_EQ(0, m_closes);
}

TEST_F(DriveMediaTest, ZeroTimeoutStillAcceptsReadyMedia) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce([](int, unsigned long, sg_io_hdr_t* command) {
    EXPECT_EQ(60000, command->timeout);
    return 0;
  });
  expectStatus(true);
  EXPECT_NO_THROW(m_drive->waitUntilTapeLoaded(0ms, /*retryWhenAbsent=*/true));
  EXPECT_EQ(2, m_opens);
  EXPECT_EQ(1, m_closes);
}

TEST_F(DriveMediaTest, ReadinessRefreshCloseFailureDoesNotDoubleClose) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce(Return(0));
  EXPECT_CALL(m_wrapper, close(7)).Times(1).WillOnce([](int) {
    errno = EIO;
    return -1;
  });
  EXPECT_THROW(m_drive->waitUntilTapeLoaded(1s, /*retryWhenAbsent=*/true), exception::Errnum);
  m_drive.reset();
}

TEST_F(DriveMediaTest, ReadinessRefreshOpenFailureDoesNotDoubleClose) {
  EXPECT_CALL(m_wrapper, ioctl(7, SG_IO, An<sg_io_hdr_t*>())).WillOnce(Return(0));
  EXPECT_CALL(m_wrapper, open(_, _)).WillOnce([](const char*, int) {
    errno = EIO;
    return -1;
  });
  EXPECT_THROW(m_drive->waitUntilTapeLoaded(1s, /*retryWhenAbsent=*/true), exception::Errnum);
  EXPECT_EQ(1, m_closes);
  m_drive.reset();
  EXPECT_EQ(1, m_closes);
}

}  // namespace
}  // namespace cta::tape::drive
