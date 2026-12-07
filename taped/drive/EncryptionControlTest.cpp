/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "EncryptionControl.hpp"

#include "catalogue/TapePool.hpp"
#include "catalogue/testing/dummy/DummyCatalogue.hpp"
#include "common/dataStructures/SecurityIdentity.hpp"
#include "common/exception/UserError.hpp"
#include "simulation/FakeDrive.hpp"
#include "tests/support/TempFile.hpp"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

namespace cta::tape::daemon {
namespace {

using testing::_;
using testing::Return;

class KeyDrive : public drive::FakeDrive {
public:
  KeyDrive() : FakeDrive(5000, OnFlush) {}

  MOCK_METHOD(void, setEncryptionKey, (const std::string&), (override));
  MOCK_METHOD(bool, clearEncryptionKey, (), (override));
};

class Pools : public catalogue::DummyTapePoolCatalogue {
public:
  MOCK_METHOD(std::optional<catalogue::TapePool>, getTapePool, (const std::string&), (const, override));
};

class Tapes : public catalogue::DummyTapeCatalogue {
public:
  using State = common::dataStructures::Tape::State;
  MOCK_METHOD(void,
              modifyTapeState,
              (const common::dataStructures::SecurityIdentity&,
               const std::string&,
               const State&,
               const std::optional<State>&,
               const std::optional<std::string>&),
              (override));
  MOCK_METHOD(void,
              modifyTapeEncryptionKeyName,
              (const common::dataStructures::SecurityIdentity&, const std::string&, const std::string&),
              (override));
};

class KeyCatalogue : public catalogue::DummyCatalogue {
public:
  KeyCatalogue() {
    m_tapePool = std::make_unique<testing::StrictMock<Pools>>();
    m_tape = std::make_unique<testing::StrictMock<Tapes>>();
  }

  Pools& pools() { return static_cast<Pools&>(*m_tapePool); }

  Tapes& tapes() { return static_cast<Tapes&>(*m_tape); }
};

class EncryptionControlTest : public testing::Test {
protected:
  unitTests::TempFile m_file {R"({"atlas_v1":"old","other":"current","atlas_v10":"unused"})", ".json"};
  EncryptionControl m_control {true, m_file.path()};
  testing::StrictMock<KeyDrive> m_drive;
  KeyCatalogue m_catalogue;
  catalogue::TapePool m_pool;
  VolumeInfo m_volume {};

  void SetUp() override {
    m_volume.vid = "ABC123";
    m_volume.tapePool = "atlas";
    m_pool.encryption = true;
    m_pool.encryptionKeyName = "other";
  }
};

TEST_F(EncryptionControlTest, NewTapeUsesExplicitPoolKeyAndRecordsName) {
  testing::InSequence order;
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).WillOnce(Return(m_pool));
  EXPECT_CALL(m_catalogue.tapes(), modifyTapeEncryptionKeyName(_, "ABC123", "other"));
  EXPECT_CALL(m_drive, setEncryptionKey("current"));
  const auto status = m_control.tryEnable(m_drive, m_volume, m_catalogue, true);
  EXPECT_TRUE(status.on);
  EXPECT_EQ(status.keyName, "other");
  EXPECT_EQ(status.keyFile, m_file.path());
}

TEST_F(EncryptionControlTest, RefusedKeyAssignmentDisablesNonemptyTapeBeforeDriveSetup) {
  using common::dataStructures::Tape;
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).WillOnce(Return(m_pool));
  EXPECT_CALL(m_catalogue.tapes(), modifyTapeEncryptionKeyName(_, "ABC123", "other"))
    .WillOnce(testing::Throw(catalogue::UserSpecifiedANonEmptyTapeForEncryptionKey("nonempty tape")));
  EXPECT_CALL(m_catalogue.tapes(), modifyTapeState(_, "ABC123", Tape::DISABLED, testing::Optional(Tape::ACTIVE), _));
  EXPECT_THROW(m_control.tryEnable(m_drive, m_volume, m_catalogue, true),
               catalogue::UserSpecifiedANonEmptyTapeForEncryptionKey);
}

TEST_F(EncryptionControlTest, ReadsAndAppendsUseRecordedTapeKeyWithoutConsultingPool) {
  m_volume.encryptionKeyName = "atlas_v1";
  EXPECT_CALL(m_drive, setEncryptionKey("old")).Times(2);
  EXPECT_TRUE(m_control.tryEnable(m_drive, m_volume, m_catalogue).on);
  EXPECT_TRUE(m_control.tryEnable(m_drive, m_volume, m_catalogue, true).on);
}

TEST_F(EncryptionControlTest, ReloadsKeysForEachMount) {
  m_volume.encryptionKeyName = "other";
  EXPECT_CALL(m_drive, setEncryptionKey("current"));
  m_control.tryEnable(m_drive, m_volume, m_catalogue);
  m_file.stringFill(R"({"other":"01234567890123456789012345678901"})");
  EXPECT_CALL(m_drive, setEncryptionKey("01234567890123456789012345678901"));
  m_control.tryEnable(m_drive, m_volume, m_catalogue);
}

TEST_F(EncryptionControlTest, UnencryptedMountsClearDriveWithoutReadingFile) {
  m_file.stringFill("invalid");
  m_pool.encryption = false;
  m_pool.encryptionKeyName.reset();
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).Times(2).WillRepeatedly(Return(m_pool));
  EXPECT_CALL(m_drive, clearEncryptionKey()).Times(4);
  EXPECT_FALSE(m_control.tryEnable(m_drive, m_volume, m_catalogue).on);
  EXPECT_FALSE(m_control.tryEnable(m_drive, m_volume, m_catalogue, true).on);
  EXPECT_FALSE(EncryptionControl(false, "").tryEnable(m_drive, m_volume, m_catalogue).on);
  EXPECT_FALSE(EncryptionControl(false, "").tryEnable(m_drive, m_volume, m_catalogue, true).on);
}

TEST_F(EncryptionControlTest, DisabledEncryptionRejectsEncryptedReadsAndAppends) {
  EncryptionControl control(false, "");
  m_volume.encryptionKeyName = "atlas_v1";
  EXPECT_THROW(control.tryEnable(m_drive, m_volume, m_catalogue), exception::UserError);
  EXPECT_THROW(control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
}

TEST_F(EncryptionControlTest, DisabledEncryptionRejectsWritesRequiringPoolEncryption) {
  EncryptionControl control(false, "");
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).Times(3).WillRepeatedly([this](const std::string&) {
    return m_pool;
  });
  EXPECT_THROW(control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
  m_pool.encryption = false;
  EXPECT_THROW(control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
  m_pool.encryption = true;
  m_pool.encryptionKeyName.reset();
  EXPECT_THROW(control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
}

TEST_F(EncryptionControlTest, MissingPoolOrKeyFailsBeforeRecordingOrInstallingKey) {
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).WillOnce(Return(std::nullopt));
  EXPECT_THROW(m_control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
  m_pool.encryptionKeyName.reset();
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).WillOnce(Return(m_pool));
  EXPECT_THROW(m_control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
  m_pool.encryptionKeyName = "atlas";
  EXPECT_CALL(m_catalogue.pools(), getTapePool("atlas")).WillOnce(Return(m_pool));
  EXPECT_THROW(m_control.tryEnable(m_drive, m_volume, m_catalogue, true), exception::UserError);
}

TEST_F(EncryptionControlTest, InvalidKeyFileFailsWithoutExposingContents) {
  m_volume.encryptionKeyName = "other";
  for (const auto* input : {"",
                            "null",
                            "[]",
                            "{}",
                            R"({"other":"secret")",
                            R"({"other":"secret"} trailing)",
                            R"({"other":null})",
                            R"({"other":42})",
                            R"({"other":""})",
                            R"({"other":"secret\u0000"})",
                            R"({"other\u0000suffix":"secret"})",
                            R"({"other":"secret012345678901234567890123456"})"}) {
    m_file.stringFill(input);
    try {
      m_control.tryEnable(m_drive, m_volume, m_catalogue);
      FAIL() << "Invalid key file accepted";
    } catch (const exception::UserError& error) {
      EXPECT_THAT(error.what(), testing::HasSubstr(m_file.path()));
      EXPECT_THAT(error.what(), testing::Not(testing::HasSubstr("secret")));
    }
  }
}

TEST(EncryptionKeyStoreTest, RejectsDuplicateNamesWithoutExposingValues) {
  unitTests::TempFile file;
  EncryptionKeyStore store(file.path());
  for (const auto* input : {R"({"key":"secret1","key":"secret2"})",
                            R"({"key":"secret1","\u006bey":"secret2"})",
                            R"({"key":"valid","other":"secret1","other":"secret1"})"}) {
    file.stringFill(input);
    try {
      store.getKey("key");
      FAIL() << "Duplicate encryption key name accepted";
    } catch (const exception::UserError& error) {
      EXPECT_THAT(error.what(), testing::HasSubstr(file.path()));
      EXPECT_THAT(error.what(), testing::HasSubstr("duplicate encryption key name"));
      EXPECT_THAT(error.what(), testing::Not(testing::HasSubstr("secret")));
    }
  }
}

TEST(EncryptionKeyStoreTest, RejectsRawNulAndEscapedNulInOtherEntries) {
  unitTests::TempFile file(R"({"key":"valid"})", ".json");
  EncryptionKeyStore store(file.path());
  file.stringAppend(std::string(1, '\0') + "trailing");
  EXPECT_THROW(store.getKey("key"), exception::UserError);
  file.stringFill(R"({"key":"valid","other\u0000suffix":"unused"})");
  EXPECT_THROW(store.getKey("key"), exception::UserError);
  file.stringFill(R"({"key":"valid","other":"bad\u0000"})");
  EXPECT_THROW(store.getKey("key"), exception::UserError);
}

TEST(EncryptionKeyStoreTest, DecodesEscapesAndPreservesLiteralBackslashes) {
  unitTests::TempFile file(R"({"key":"abc\u0021\\u0000"})", ".json");
  EXPECT_EQ(EncryptionKeyStore(file.path()).getKey("key"), R"(abc!\u0000)");
}

TEST(EncryptionKeyStoreTest, MissingFileAndRelativePathAreRejected) {
  EXPECT_THROW(EncryptionKeyStore("relative.json"), exception::UserError);
  unitTests::TempFile file;
  EXPECT_THROW(EncryptionKeyStore(file.path() + "/missing").getKey("key"), exception::UserError);
}

}  // namespace
}  // namespace cta::tape::daemon
