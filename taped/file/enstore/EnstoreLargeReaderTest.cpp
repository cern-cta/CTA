/*
 * SPDX-FileCopyrightText: 2024 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/dataStructures/LabelFormat.hpp"
#include "scheduler/RetrieveJob.hpp"
#include "taped/drive/DriveFactory.hpp"
#include "taped/drive/DriveInterface.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/FileReader.hpp"
#include "taped/file/FileReaderFactory.hpp"
#include "taped/file/HeaderChecker.hpp"
#include "taped/file/ReadSession.hpp"
#include "taped/file/ReadSessionFactory.hpp"
#include "taped/scsi/Device.hpp"
#include "taped/session/VolumeInfo.hpp"
#include "taped/system/Wrapper.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <gtest/gtest.h>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace {
std::string g_device_name;
std::string g_device_path;
}  // namespace

class EnstoreLargeRetrieveJob : public cta::RetrieveJob {
public:
  EnstoreLargeRetrieveJob()
      : cta::RetrieveJob(nullptr,
                         cta::common::dataStructures::RetrieveRequest(),
                         cta::common::dataStructures::ArchiveFile(),
                         1,
                         cta::PositioningMethod::ByFSeq) {}
};

class EnstoreLargeReaderTest : public ::testing::Test {
protected:
  EnstoreLargeReaderTest() : m_sWrapper(), m_dev() {}

  void SetUp() override {
    m_nstDev = g_device_path;
    m_devName = g_device_name;
  }

  void createDrive() {
    m_dev.product = "ULT3580-TD8";
    m_dev.nst_dev = m_nstDev;
    m_drive = cta::tape::drive::createDrive(m_dev, m_sWrapper);

    try {
      cta::tape::drive::deviceInfo devInfo;
      devInfo = m_drive->getDeviceInfo();
      auto removeWhiteSpaces = [](std::string* str) -> std::string {
        str->erase(std::remove_if(str->begin(), str->end(), [](uint8_t x) { return std::isspace(x); }), str->end());
        return *str;
      };
      ASSERT_EQ("IBM", removeWhiteSpaces(&devInfo.vendor));
      ASSERT_EQ("ULT3580-TD8", removeWhiteSpaces(&devInfo.product));
      ASSERT_EQ("0107", devInfo.productRevisionLevel);
      ASSERT_EQ("MHVTL_A1", removeWhiteSpaces(&devInfo.serialNumber));
    } catch (cta::exception::Exception& ex) {
      FAIL() << "The drive couldn't be created. " << ex.getMessageValue();
    }

    try {
      m_drive->waitUntilTapeLoaded(std::chrono::seconds(5), /*retryWhenAbsent=*/true);
    } catch (cta::exception::Exception& ex) {
      FAIL() << "The drive is not ready to use. " << ex.getMessageValue();
    }

    m_drive->rewind();
  }

  std::optional<std::string> readTapeVid(const cta::common::dataStructures::Label::Format labelFormat) {
    m_drive->rewind();
    m_drive->waitUntilTapeLoaded(std::chrono::seconds(5), /*retryWhenAbsent=*/true);
    return cta::tape::tapeFile::HeaderChecker::checkVolumeLabel(*m_drive, labelFormat);
  }

  cta::tape::System::realWrapper m_sWrapper;
  cta::tape::SCSI::DeviceInfo m_dev;
  std::unique_ptr<cta::tape::drive::DriveInterface> m_drive;
  std::string m_nstDev;
  std::string m_devName;
};

TEST_F(EnstoreLargeReaderTest, ReadEnstoreLargeTape) {
  createDrive();

  using LabelFormat = cta::common::dataStructures::Label::Format;
  const auto labelFormat = LabelFormat::EnstoreLarge;
  const auto volumeLabel = readTapeVid(labelFormat);
  ASSERT_TRUE(volumeLabel.has_value());
  const auto& vid = *volumeLabel;

  cta::tape::daemon::VolumeInfo m_volInfo;
  m_volInfo.vid = vid;
  m_volInfo.nbFiles = 1;
  m_volInfo.labelFormat = labelFormat;
  m_volInfo.mountType = cta::common::dataStructures::MountType::Retrieve;

  auto readSession = cta::tape::tapeFile::ReadSessionFactory::create(*m_drive, m_volInfo, false);
  EnstoreLargeRetrieveJob fileToRecall;
  fileToRecall.selectedCopyNb = 0;
  fileToRecall.archiveFile.tapeFiles.push_back(cta::common::dataStructures::TapeFile());
  fileToRecall.selectedTapeFile().fSeq = 1;
  fileToRecall.selectedTapeFile().blockId = 1;
  fileToRecall.retrieveRequest.archiveFileID = 1;
  fileToRecall.positioningMethod = cta::PositioningMethod::ByFSeq;

  auto reader = cta::tape::tapeFile::FileReaderFactory::create(*readSession, fileToRecall);
  const size_t blockSize = reader->getBlockSize();
  std::vector<char> data(blockSize);
  size_t blocksRead = 0;

  try {
    while (true) {
      reader->readNextDataBlock(data.data(), blockSize);
      ++blocksRead;
    }
  } catch (const cta::tape::tapeFile::EndOfFile&) {}

  ASSERT_GT(blocksRead, 0u);
}

int main(int argc, char** argv) {
  g_device_name = argv[1];
  g_device_path = argv[2];
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
