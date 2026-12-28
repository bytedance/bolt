/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * --------------------------------------------------------------------------
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 *
 * This file has been modified by ByteDance Ltd. and/or its affiliates on
 * 2025-11-11.
 *
 * Original file was released under the Apache License 2.0,
 * with the full license text available at:
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * This modified file is released under the same license.
 * --------------------------------------------------------------------------
 */

#include "bolt/exec/HashJoinBridge.h"
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/exec/HashTable.h"
#include "bolt/exec/Spill.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
using namespace bytedance::bolt;
using namespace bytedance::bolt::exec;
using bytedance::bolt::exec::test::TempDirectoryPath;

struct TestParam {
  int32_t numProbers{1};
  int32_t numBuilders{1};
  bool jitRowEqVectors{false};
};

class HashJoinBridgeTest : public testing::Test,
                           public testing::WithParamInterface<TestParam> {
 public:
  static std::vector<TestParam> getTestParams() {
    return std::vector<TestParam>(
        {TestParam{1, 4, true},
         TestParam{4, 1, true},
         TestParam{4, 4, true},
         TestParam{1, 1, true},
         TestParam{1, 4, false},
         TestParam{4, 1, false},
         TestParam{4, 4, false},
         TestParam{1, 1, false}});
  }

 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    filesystems::registerLocalFileSystem();
  }

  HashJoinBridgeTest()
      : rowType_(ROW({"k1", "k2"}, {BIGINT(), BIGINT()})),
        numBuilders_(GetParam().numBuilders),
        numProbers_(GetParam().numProbers),
        jitRowEqVectors_(GetParam().jitRowEqVectors) {}

  void SetUp() override {
    rng_.seed(1245);
    tempDir_ = exec::test::TempDirectoryPath::create();
  }

  void TearDown() override {}

  uint32_t randInt(uint32_t n) {
    std::lock_guard<std::mutex> l(mutex_);
    return folly::Random().rand64(rng_) % (n + 1);
  }

  bool oneIn(uint32_t n) {
    std::lock_guard<std::mutex> l(mutex_);
    return folly::Random().oneIn(n, rng_);
  }

  std::shared_ptr<HashJoinBridge> createJoinBridge() const {
    return std::make_shared<HashJoinBridge>();
  }

  std::shared_ptr<HashJoinBridge> createJoinBridge(bool isMorselDriven) const {
    return std::make_shared<HashJoinBridge>(isMorselDriven);
  }

  std::unique_ptr<BaseHashTable> createFakeHashTable(
      BaseHashTable::HashMode hashMode = BaseHashTable::HashMode::kArray) {
    std::vector<std::unique_ptr<VectorHasher>> keyHashers;
    for (auto channel = 0; channel < rowType_->size(); ++channel) {
      keyHashers.emplace_back(
          std::make_unique<VectorHasher>(rowType_->childAt(channel), channel));
    }
    return HashTable<true>::createForJoin(
        std::move(keyHashers),
        {},
        true,
        false,
        hashMode,
        1'000,
        pool_.get(),
        jitRowEqVectors_);
  }

  std::shared_ptr<BaseHashTable> createHashTableWithOneRow() {
    auto table = createFakeHashTable(BaseHashTable::HashMode::kHash);
    auto row = BaseVector::create<RowVector>(rowType_, 1, pool_.get());
    row->childAt(0)->asFlatVector<int64_t>()->set(0, 17);
    row->childAt(1)->asFlatVector<int64_t>()->set(0, 42);
    table->rows()->store(row);
    table->prepareJoinTable({});
    return table;
  }

  std::vector<ContinueFuture> createEmptyFutures(int32_t count) {
    std::vector<ContinueFuture> futures;
    futures.reserve(count);
    for (int32_t i = 0; i < count; ++i) {
      futures.push_back(ContinueFuture::makeEmpty());
    }
    return futures;
  }

  SpillFiles makeFakeSpillFiles(int32_t numFiles) {
    static uint32_t fakeFileId{0};
    SpillFiles files;
    files.reserve(numFiles);
    const std::string filePathPrefix = tempDir_->path + "/Spill";
    for (int32_t i = 0; i < numFiles; ++i) {
      const auto fileId = fakeFileId;
      files.push_back(
          {fileId,
           rowType_,
           tempDir_->path + "/Spill_" + std::to_string(fileId),
           1024,
           128,
           SpillState::makeSortingKeys(std::vector<CompareFlags>(1)),
           common::CompressionKind_NONE,
           std::nullopt,
           std::nullopt});
    }
    return files;
  }

  SpillPartitionSet makeFakeSpillPartitionSet(uint8_t partitionBitOffset) {
    SpillPartitionSet partitionSet;
    const int32_t numPartitions =
        std::max<int32_t>(1, randInt(maxNumPartitions_));
    for (int32_t partition = 0; partition < numPartitions; ++partition) {
      const SpillPartitionId id(partitionBitOffset, partition);
      partitionSet.emplace(
          id,
          std::make_unique<SpillPartition>(
              id, makeFakeSpillFiles(numSpillFilesPerPartition_)));
    }
    return partitionSet;
  }

  int32_t getSpillLevel(uint8_t partitionBitOffset) {
    return (partitionBitOffset - startPartitionBitOffset_) / numPartitionBits_;
  }

  const RowTypePtr rowType_;
  const int32_t numBuilders_;
  const int32_t numProbers_;
  const uint8_t startPartitionBitOffset_{0};
  const uint32_t numPartitionBits_{2};
  const uint32_t maxNumPartitions_{8};
  const uint32_t numSpillFilesPerPartition_{20};
  const bool jitRowEqVectors_{false};

  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
  memory::MemoryAllocator* allocator_{memory::memoryManager()->allocator()};
  std::shared_ptr<TempDirectoryPath> tempDir_;

  std::mutex mutex_;
  folly::Random::DefaultGenerator rng_;
};

TEST_P(HashJoinBridgeTest, withoutSpill) {
  // Test both when morsel-driven is disabled and enabled.
  for (const bool isMorselDriven : {false, true}) {
    for (const bool hasNullKeys : {false, true}) {
      SCOPED_TRACE(fmt::format("hasNullKeys: {}", hasNullKeys));
      auto futures = createEmptyFutures(numProbers_);

      auto joinBridge = createJoinBridge(isMorselDriven);
      // Can't call any other APIs except addBuilder() before start a join
      // bridge first.
      ASSERT_ANY_THROW(
          joinBridge->setHashTable(createFakeHashTable(), {}, false));
      ASSERT_ANY_THROW(joinBridge->setAntiJoinHasNullKeys());
      ASSERT_ANY_THROW(joinBridge->probeFinished());
      ASSERT_ANY_THROW(joinBridge->tableOrFuture(&futures[0]));
      ASSERT_ANY_THROW(joinBridge->spillInputOrFuture(&futures[0]));

      // Can't start a bridge without any builders if morsel-driven is disabled.
      // When morsel-driven is enabled, joinBridge should not throw any error
      // when there is no builder.
      if (!isMorselDriven) {
        ASSERT_ANY_THROW(joinBridge->start());
      }

      joinBridge = createJoinBridge(isMorselDriven);

      for (int32_t i = 0; i < numBuilders_; ++i) {
        joinBridge->addBuilder();
      }
      joinBridge->start();

      for (int32_t i = 0; i < numProbers_; ++i) {
        auto tableOr = joinBridge->tableOrFuture(&futures[i]);
        ASSERT_FALSE(tableOr.has_value());
        ASSERT_TRUE(futures[i].valid());
      }

      BaseHashTable* rawTable = nullptr;
      if (hasNullKeys) {
        joinBridge->setAntiJoinHasNullKeys();
        ASSERT_ANY_THROW(joinBridge->setAntiJoinHasNullKeys());
      } else {
        auto table = createFakeHashTable();
        rawTable = table.get();
        joinBridge->setHashTable(std::move(table), {}, false);
        ASSERT_ANY_THROW(
            joinBridge->setHashTable(createFakeHashTable(), {}, false));
      }

      for (int32_t i = 0; i < numProbers_; ++i) {
        futures[i].wait();
      }

      // Check build results.
      futures = createEmptyFutures(numProbers_ * 2);
      for (int32_t i = 0; i < numProbers_ * 2; ++i) {
        auto tableOr = joinBridge->tableOrFuture(&futures[i]);
        ASSERT_TRUE(tableOr.has_value());
        ASSERT_FALSE(futures[i].valid());
        if (hasNullKeys) {
          ASSERT_TRUE(tableOr.value().hasNullKeys);
          ASSERT_TRUE(tableOr.value().table == nullptr);
          ASSERT_FALSE(tableOr.value().restoredPartitionId.has_value());
          ASSERT_TRUE(tableOr.value().spillPartitionIds.empty());
        } else {
          ASSERT_FALSE(tableOr.value().hasNullKeys);
          ASSERT_FALSE(tableOr.value().table == nullptr);
          ASSERT_EQ(tableOr.value().table.get(), rawTable);
          ASSERT_FALSE(tableOr.value().restoredPartitionId.has_value());
          ASSERT_TRUE(tableOr.value().spillPartitionIds.empty());
        }
      }

      // Verify builder will see no spill input.
      auto inputOr = joinBridge->spillInputOrFuture(&futures[0]);
      ASSERT_TRUE(inputOr.has_value());
      ASSERT_FALSE(futures[0].valid());
      ASSERT_TRUE(inputOr.value().spillPartition == nullptr);

      // Probe side completion.
      ASSERT_FALSE(joinBridge->probeFinished());
      ASSERT_ANY_THROW(joinBridge->probeFinished());
    }
  }
}

TEST_P(HashJoinBridgeTest, spillPublishedTableDuringProbe) {
  auto joinBridge = createJoinBridge();
  for (int32_t i = 0; i < numBuilders_; ++i) {
    joinBridge->addBuilder();
  }
  joinBridge->start();

  auto table = createHashTableWithOneRow();
  const SpillPartitionId partitionId(startPartitionBitOffset_, 1);
  const std::map<uint8_t, uint8_t> offsetToJoinBits{
      {startPartitionBitOffset_, numPartitionBits_}};
  int32_t spillCalls{0};
  ASSERT_TRUE(joinBridge->setHashTable(
      table,
      {},
      false,
      &offsetToJoinBits,
      [&](const std::shared_ptr<BaseHashTable>& currentTable) {
        ++spillCalls;
        EXPECT_EQ(currentTable, table);
        EXPECT_EQ(currentTable->numDistinct(), 1);
        SpillPartitionSet partitions;
        partitions.emplace(
            partitionId,
            std::make_unique<SpillPartition>(
                partitionId, makeFakeSpillFiles(numSpillFilesPerPartition_)));
        return HashJoinTableSpillResult{
            std::move(partitions),
            HashBitRange(
                startPartitionBitOffset_,
                startPartitionBitOffset_ + numPartitionBits_),
            {}};
      }));

  auto buildFutures = createEmptyFutures(numBuilders_);
  for (auto& future : buildFutures) {
    ASSERT_FALSE(joinBridge->spillInputOrFuture(&future).has_value());
    ASSERT_TRUE(future.valid());
    EXPECT_FALSE(future.isReady());
  }

  auto probeFutures = createEmptyFutures(numProbers_);
  for (auto& future : probeFutures) {
    auto result = joinBridge->tableOrFuture(&future);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->table, table);
    EXPECT_EQ(result->table->numDistinct(), 1);
    EXPECT_FALSE(result->restoredPartitionId.has_value());
    EXPECT_TRUE(result->spillPartitionIds.empty());
  }

  auto spilled = joinBridge->spillHashTable(table);
  EXPECT_EQ(spillCalls, 1);
  joinBridge->appendSpilledHashTablePartitions(
      std::move(spilled.partitions), spilled.hashBits);
  auto spilledResult = joinBridge->tableOrFuture(&probeFutures[0]);
  ASSERT_TRUE(spilledResult.has_value());
  EXPECT_EQ(spilledResult->spillPartitionIds, SpillPartitionIdSet{partitionId});
  ASSERT_NE(spilledResult->offsetToJoinBits, nullptr);
  EXPECT_EQ(*spilledResult->offsetToJoinBits, offsetToJoinBits);

  ASSERT_TRUE(joinBridge->probeFinished());
  int32_t numFiles{0};
  for (auto& future : buildFutures) {
    ASSERT_TRUE(future.isReady());
    future = ContinueFuture::makeEmpty();
    auto input = joinBridge->spillInputOrFuture(&future);
    ASSERT_TRUE(input.has_value());
    ASSERT_NE(input->spillPartition, nullptr);
    EXPECT_EQ(input->spillPartition->id(), partitionId);
    numFiles += input->spillPartition->numFiles();
  }
  EXPECT_EQ(numFiles, numSpillFilesPerPartition_);

  auto restoredTable = createHashTableWithOneRow();
  EXPECT_FALSE(joinBridge->setHashTable(restoredTable, {}, false));
  auto result = joinBridge->tableOrFuture(&probeFutures[0]);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->table, restoredTable);
  EXPECT_EQ(result->restoredPartitionId, partitionId);
  EXPECT_TRUE(result->spillPartitionIds.empty());
  EXPECT_FALSE(joinBridge->probeFinished());
}

TEST_P(HashJoinBridgeTest, publishedSpillDoesNotHoldBridgeLock) {
  auto bridge = createJoinBridge();
  bridge->addBuilder();
  bridge->start();
  auto table = createHashTableWithOneRow();
  ASSERT_TRUE(bridge->setHashTable(
      table, {}, false, nullptr, [&](const std::shared_ptr<BaseHashTable>&) {
        bridge->cancel();
        return HashJoinTableSpillResult{};
      }));
  BOLT_ASSERT_THROW(bridge->spillHashTable(table), "cancelled");
}

TEST_P(HashJoinBridgeTest, firstProbeRequestDuringBridgeReclaim) {
  for (bool cancel : {false, true}) {
    SCOPED_TRACE(cancel);
    auto bridge = createJoinBridge();
    bridge->addBuilder();
    bridge->start();
    auto table = createHashTableWithOneRow();
    auto future = ContinueFuture::makeEmpty();
    const SpillPartitionId id(startPartitionBitOffset_, 0);
    const std::map<uint8_t, uint8_t> layout{
        {startPartitionBitOffset_, numPartitionBits_}};
    ASSERT_TRUE(
        bridge->setHashTable(table, {}, false, &layout, [&](const auto&) {
          // Re-enter during I/O to exercise a lookup before the partitions
          // are published. The probe must never receive the old table.
          EXPECT_FALSE(bridge->tableOrFuture(&future).has_value());
          EXPECT_TRUE(future.valid());
          if (future.valid()) {
            EXPECT_FALSE(future.isReady());
          }
          if (cancel) {
            bridge->cancel();
            if (future.valid()) {
              EXPECT_TRUE(future.isReady());
            }
          }
          SpillPartitionSet partitions;
          partitions.emplace(
              id, std::make_unique<SpillPartition>(id, makeFakeSpillFiles(1)));
          return HashJoinTableSpillResult{
              std::move(partitions),
              HashBitRange(
                  startPartitionBitOffset_,
                  startPartitionBitOffset_ + numPartitionBits_),
              {}};
        }));
    if (cancel) {
      BOLT_ASSERT_THROW(bridge->reclaim(), "cancelled");
      BOLT_ASSERT_THROW(bridge->tableOrFuture(&future), "aborted");
    } else {
      bridge->reclaim();
      ASSERT_TRUE(future.valid());
      ASSERT_TRUE(future.isReady());
      auto result = bridge->tableOrFuture(&future);
      ASSERT_TRUE(result.has_value());
      EXPECT_EQ(result->table->numDistinct(), 0);
      EXPECT_EQ(result->spillPartitionIds, SpillPartitionIdSet{id});
    }
  }
}

TEST_P(HashJoinBridgeTest, finishWithoutReclaim) {
  auto joinBridge = createJoinBridge();
  for (int32_t i = 0; i < numBuilders_; ++i) {
    joinBridge->addBuilder();
  }
  joinBridge->start();

  auto table = createHashTableWithOneRow();
  ASSERT_TRUE(joinBridge->setHashTable(
      table, {}, false, nullptr, [](const std::shared_ptr<BaseHashTable>&) {
        ADD_FAILURE() << "Unexpected table spill";
        return HashJoinTableSpillResult{};
      }));

  auto buildFutures = createEmptyFutures(numBuilders_);
  for (auto& future : buildFutures) {
    ASSERT_FALSE(joinBridge->spillInputOrFuture(&future).has_value());
    ASSERT_TRUE(future.valid());
    EXPECT_FALSE(future.isReady());
  }

  auto probeFuture = ContinueFuture::makeEmpty();
  auto result = joinBridge->tableOrFuture(&probeFuture);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(result->table, table);
  EXPECT_TRUE(result->spillPartitionIds.empty());

  ASSERT_FALSE(joinBridge->probeFinished());
  EXPECT_FALSE(joinBridge->canSpillHashTable());
  for (auto& future : buildFutures) {
    ASSERT_TRUE(future.isReady());
    future = ContinueFuture::makeEmpty();
    auto input = joinBridge->spillInputOrFuture(&future);
    ASSERT_TRUE(input.has_value());
    EXPECT_EQ(input->spillPartition, nullptr);
    EXPECT_FALSE(future.valid());
  }
}

TEST_P(HashJoinBridgeTest, probeBarrierRejectsWaiterAfterCancel) {
  auto bridge = createJoinBridge();
  bridge->addBuilder();
  for (int i = 0; i < 3; ++i) {
    bridge->addProber();
  }
  bridge->start();
  ASSERT_TRUE(bridge->setHashTable(
      createFakeHashTable(),
      makeFakeSpillPartitionSet(startPartitionBitOffset_),
      false));
  bool noInput = false;
  bool hasNullKeys = false;
  auto existing = ContinueFuture::makeEmpty();
  ASSERT_TRUE(bridge->tableOrFuture(&existing).has_value());
  ASSERT_FALSE(bridge->probeArrived(0, &existing, noInput, hasNullKeys));
  bridge->cancel();
  ASSERT_TRUE(existing.isReady());

  auto late = ContinueFuture::makeEmpty();
  BOLT_ASSERT_THROW(
      bridge->probeArrived(1, &late, noInput, hasNullKeys), "aborted");
  EXPECT_FALSE(late.valid() && !late.isReady());
}

TEST_P(HashJoinBridgeTest, failedBridgeSpillPreservesTableForWaitingProbe) {
  auto bridge = createJoinBridge();
  bridge->addBuilder();
  bridge->start();
  auto table = createHashTableWithOneRow();
  auto future = ContinueFuture::makeEmpty();
  const std::map<uint8_t, uint8_t> layout{
      {startPartitionBitOffset_, numPartitionBits_}};
  ASSERT_TRUE(bridge->setHashTable(
      table, {}, false, &layout, [&](const auto&) -> HashJoinTableSpillResult {
        EXPECT_FALSE(bridge->tableOrFuture(&future).has_value());
        BOLT_FAIL("Injected table spill failure");
      }));

  BOLT_ASSERT_THROW(bridge->reclaim(), "Injected table spill failure");
  ASSERT_TRUE(future.valid());
  ASSERT_TRUE(future.isReady());
  const auto result = bridge->tableOrFuture(&future);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->table, table);
  EXPECT_EQ(result->table->numDistinct(), 1);
  EXPECT_TRUE(result->spillPartitionIds.empty());
}

TEST_P(HashJoinBridgeTest, lastProbeClosesDuringRestore) {
  auto bridge = createJoinBridge();
  for (int32_t i = 0; i < numBuilders_; ++i) {
    bridge->addBuilder();
  }
  bridge->addProber();
  bridge->addProber();
  bridge->start();
  ASSERT_TRUE(bridge->setHashTable(
      createHashTableWithOneRow(),
      makeFakeSpillPartitionSet(startPartitionBitOffset_),
      false));

  bool noInput = false;
  bool hasNullKeys = false;
  auto probeWait = ContinueFuture::makeEmpty();
  ASSERT_FALSE(bridge->probeArrived(0, &probeWait, noInput, hasNullKeys));
  auto buildWait = ContinueFuture::makeEmpty();
  ASSERT_FALSE(bridge->spillInputOrFuture(&buildWait).has_value());
  bridge->probeClosed(1, true);
  ASSERT_TRUE(probeWait.isReady());
  ASSERT_TRUE(buildWait.isReady());
  EXPECT_TRUE(bridge->probeFinishedEarly());

  // One builder already has a shard. The remaining builders must still join
  // this build barrier, but must not publish or start another restore round.
  auto future = ContinueFuture::makeEmpty();
  ASSERT_NE(
      bridge->spillInputOrFuture(&future).value().spillPartition, nullptr);
  bridge->probeClosed(0, false);
  for (int32_t i = 1; i < numBuilders_; ++i) {
    ASSERT_NE(
        bridge->spillInputOrFuture(&future).value().spillPartition, nullptr);
  }
  auto restored = createHashTableWithOneRow();
  std::weak_ptr<BaseHashTable> weakTable = restored;
  EXPECT_FALSE(bridge->setHashTable(std::move(restored), {}, false));
  EXPECT_TRUE(weakTable.expired());
  EXPECT_EQ(
      bridge->spillInputOrFuture(&future).value().spillPartition, nullptr);
}

TEST_P(HashJoinBridgeTest, lastProbeClosesBeforeAnyBuilderTakesRestoreInput) {
  auto bridge = createJoinBridge();
  for (int32_t i = 0; i < numBuilders_; ++i) {
    bridge->addBuilder();
  }
  bridge->addProber();
  bridge->addProber();
  bridge->start();
  const SpillPartitionId id(startPartitionBitOffset_, 0);
  SpillPartitionSet partitions;
  partitions.emplace(
      id,
      std::make_unique<SpillPartition>(id, makeFakeSpillFiles(numBuilders_)));
  ASSERT_TRUE(bridge->setHashTable(
      createHashTableWithOneRow(), std::move(partitions), false));

  bool noInput = false;
  bool hasNullKeys = false;
  auto probeWait = ContinueFuture::makeEmpty();
  ASSERT_TRUE(bridge->tableOrFuture(&probeWait).has_value());
  ASSERT_FALSE(bridge->probeArrived(0, &probeWait, noInput, hasNullKeys));
  // Closing the other probe selects the next partition and releases the
  // barrier. The last probe closes before any builder can read that partition.
  bridge->probeClosed(1, true);
  ASSERT_TRUE(probeWait.isReady());
  bridge->probeClosed(0, false);

  for (int32_t i = 0; i < numBuilders_; ++i) {
    auto future = ContinueFuture::makeEmpty();
    auto input = bridge->spillInputOrFuture(&future);
    ASSERT_TRUE(input.has_value());
    EXPECT_EQ(input->spillPartition, nullptr);
    EXPECT_FALSE(future.valid());
  }
}

TEST_P(HashJoinBridgeTest, withSpill) {
  struct {
    int32_t spillLevel;
    bool endWithNull;

    std::string debugString() const {
      return fmt::format(
          "spillLevel:{}, endWithNull:{}", spillLevel, endWithNull);
    }
  } testSettings[] = {
      {0, true}, {0, false}, {1, true}, {1, false}, {3, true}, {3, false}};

  // Test both when morsel-driven is disabled and enabled.
  for (const bool isMorselDriven : {false, true}) {
    for (const auto& testData : testSettings) {
      SCOPED_TRACE(testData.debugString());

      auto buildFutures = createEmptyFutures(numBuilders_);
      auto probeFutures = createEmptyFutures(numProbers_);

      auto joinBridge = createJoinBridge(isMorselDriven);

      for (int32_t i = 0; i < numBuilders_; ++i) {
        joinBridge->addBuilder();
      }
      joinBridge->start();

      std::optional<SpillPartitionId> restoringPartitionId;
      int32_t numSpilledPartitions = 0;
      int32_t numRestoredPartitions = 0;
      while (true) {
        // Wait for build table from probe side.
        for (int32_t i = 0; i < numProbers_; ++i) {
          ASSERT_FALSE(joinBridge->tableOrFuture(&probeFutures[i]).has_value());
        }
        // Finish build table.
        SpillPartitionSet spillPartitionSet;
        SpillPartitionIdSet spillPartitionIdSet;
        int32_t spillLevel = -1;
        if (restoringPartitionId.has_value()) {
          ++numRestoredPartitions;
          spillLevel =
              getSpillLevel(restoringPartitionId.value().partitionBitOffset());
          if (spillLevel < testData.spillLevel) {
            spillPartitionSet = makeFakeSpillPartitionSet(
                restoringPartitionId.value().partitionBitOffset() +
                numPartitionBits_);
          }
        } else {
          spillPartitionSet =
              makeFakeSpillPartitionSet(startPartitionBitOffset_);
        }
        bool hasMoreSpill;
        if (spillLevel >= testData.spillLevel && testData.endWithNull) {
          joinBridge->setAntiJoinHasNullKeys();
          hasMoreSpill = false;
        } else {
          numSpilledPartitions += spillPartitionSet.size();
          spillPartitionIdSet = toSpillPartitionIdSet(spillPartitionSet);
          hasMoreSpill = joinBridge->setHashTable(
              createFakeHashTable(), std::move(spillPartitionSet), false);
        }

        // Get built table from probe side.
        for (int32_t i = 0; i < numProbers_; ++i) {
          probeFutures[i].wait();
          auto tableOr = joinBridge->tableOrFuture(&probeFutures[i]);
          ASSERT_TRUE(tableOr.has_value());
          if (!hasMoreSpill && testData.endWithNull) {
            ASSERT_TRUE(tableOr.value().hasNullKeys);
            ASSERT_TRUE(tableOr.value().table == nullptr);
          } else {
            ASSERT_FALSE(tableOr.value().hasNullKeys);
            ASSERT_TRUE(tableOr.value().table != nullptr);
            ASSERT_EQ(tableOr.value().spillPartitionIds, spillPartitionIdSet);
          }
        }

        // Wait for probe to complete from build side.
        if (!hasMoreSpill) {
          for (int32_t i = 0; i < numBuilders_; ++i) {
            auto inputOr = joinBridge->spillInputOrFuture(&buildFutures[i]);
            ASSERT_TRUE(inputOr.has_value());
            ASSERT_TRUE(inputOr.value().spillPartition == nullptr);
          }
        } else {
          for (int32_t i = 0; i < numBuilders_; ++i) {
            ASSERT_FALSE(
                joinBridge->spillInputOrFuture(&buildFutures[i]).has_value());
          }
        }

        // Probe table.
        ASSERT_EQ(hasMoreSpill, joinBridge->probeFinished());
        if (!hasMoreSpill) {
          break;
        }

        // Resume build side for the next round.
        int32_t numSpilledFiles = 0;
        for (int32_t i = 0; i < numBuilders_; ++i) {
          auto inputOr = joinBridge->spillInputOrFuture(&buildFutures[i]);
          ASSERT_TRUE(inputOr.has_value());
          ASSERT_TRUE(inputOr.value().spillPartition != nullptr);
          restoringPartitionId = inputOr.value().spillPartition->id();
          numSpilledFiles += inputOr.value().spillPartition->numFiles();
        }
        ASSERT_EQ(numSpilledFiles, numSpillFilesPerPartition_);
        ASSERT_ANY_THROW(joinBridge->spillInputOrFuture(&buildFutures[0]));
      }
      if (testData.endWithNull) {
        ASSERT_GE(numSpilledPartitions, numRestoredPartitions);
      } else {
        ASSERT_EQ(numSpilledPartitions, numRestoredPartitions);
      }
    }
  }
}

TEST_P(HashJoinBridgeTest, multiThreading) {
  // Test both when morsel-driven is disabled and enabled.
  for (const bool isMorselDriven : {false, true}) {
    for (int32_t iter = 0; iter < 10; ++iter) {
      std::vector<std::thread> builderThreads;
      builderThreads.reserve(numBuilders_);

      std::vector<std::thread> proberThreads;
      proberThreads.reserve(numProbers_);

      struct BarrierState {
        int32_t numRequested{0};
        std::vector<ContinuePromise> promises;
      };
      std::mutex barrierLock;
      std::unique_ptr<BarrierState> proberBarrier(new BarrierState());
      std::unique_ptr<BarrierState> builderBarrier(new BarrierState());

      auto joinBridge = createJoinBridge(isMorselDriven);
      for (size_t i = 0; i < numBuilders_; ++i) {
        joinBridge->addBuilder();
      }
      joinBridge->start();

      // Start one thread on behalf of a build operator execution.
      for (size_t i = 0; i < numBuilders_; ++i) {
        builderThreads.emplace_back([&]() {
          std::optional<SpillPartitionId> restoringPartitionId;
          while (true) {
            // Wait for peers to reach hash table build barrier.
            std::vector<ContinuePromise> promises;
            ContinueFuture future(ContinueFuture::makeEmpty());
            {
              std::lock_guard<std::mutex> l(barrierLock);
              if (++builderBarrier->numRequested < numBuilders_) {
                builderBarrier->promises.emplace_back(
                    "HashJoinBridgeTest::multiThreading");
                future = builderBarrier->promises.back().getSemiFuture();
              } else {
                promises = std::move(builderBarrier->promises);
              }
            }
            if (future.valid()) {
              future.wait();
            } else {
              builderBarrier.reset(new BarrierState());
              if (oneIn(10)) {
                joinBridge->setAntiJoinHasNullKeys();
              } else {
                auto partitionBitOffset = restoringPartitionId.has_value()
                    ? restoringPartitionId->partitionBitOffset() +
                        numPartitionBits_
                    : startPartitionBitOffset_;
                if (partitionBitOffset < 64 && oneIn(2)) {
                  auto spillPartitionSet =
                      makeFakeSpillPartitionSet(partitionBitOffset);
                  joinBridge->setHashTable(
                      createFakeHashTable(),
                      std::move(spillPartitionSet),
                      false);
                } else {
                  joinBridge->setHashTable(createFakeHashTable(), {}, false);
                }
              }
              for (auto& promise : promises) {
                promise.setValue();
              }
            }

            auto inputOr = joinBridge->spillInputOrFuture(&future);
            if (!inputOr.has_value()) {
              future.wait();
              inputOr = joinBridge->spillInputOrFuture(&future);
              ASSERT_TRUE(inputOr.has_value());
            }
            if (inputOr->spillPartition == nullptr) {
              break;
            }
            restoringPartitionId = inputOr->spillPartition->id();
          }
        });
      }

      // Start one thread on behalf of a probe operator execution.
      for (size_t i = 0; i < numProbers_; ++i) {
        proberThreads.emplace_back([&]() {
          SpillPartitionIdSet spillPartitionIdSet;
          while (true) {
            // Wait for build tables.
            ContinueFuture tableFuture(ContinueFuture::makeEmpty());

            auto tableOr = joinBridge->tableOrFuture(&tableFuture);
            if (!tableOr.has_value()) {
              tableFuture.wait();
              tableOr = joinBridge->tableOrFuture(&tableFuture);
              ASSERT_TRUE(tableOr.has_value());
            }
            if (tableOr.value().hasNullKeys) {
              break;
            }
            ASSERT_TRUE(tableOr.value().table != nullptr);
            for (const auto& id : tableOr.value().spillPartitionIds) {
              ASSERT_FALSE(spillPartitionIdSet.contains(id));
              spillPartitionIdSet.insert(id);
            }
            if (tableOr.value().restoredPartitionId.has_value()) {
              ASSERT_TRUE(spillPartitionIdSet.contains(
                  tableOr.value().restoredPartitionId.value()));
              spillPartitionIdSet.erase(
                  tableOr.value().restoredPartitionId.value());
            }

            if (spillPartitionIdSet.empty()) {
              break;
            }

            // Wait for probe to finish.
            ContinueFuture probeFuture(ContinueFuture::makeEmpty());
            ASSERT_FALSE(probeFuture.valid());
            std::vector<ContinuePromise> promises;
            {
              std::lock_guard<std::mutex> l(barrierLock);
              if (++proberBarrier->numRequested < numProbers_) {
                proberBarrier->promises.emplace_back(
                    "HashJoinBridgeTest::multiThreading");
                probeFuture = proberBarrier->promises.back().getSemiFuture();
              } else {
                promises = std::move(proberBarrier->promises);
              }
            }
            if (probeFuture.valid()) {
              probeFuture.wait();
            } else {
              proberBarrier.reset(new BarrierState());
              ASSERT_TRUE(joinBridge->probeFinished());
              for (auto& promise : promises) {
                promise.setValue();
              }
            }
          }
        });
      }

      for (auto& th : builderThreads) {
        th.join();
      }
      for (auto& th : proberThreads) {
        th.join();
      }
    }
  }
}

TEST_P(HashJoinBridgeTest, isHashBuildMemoryPool) {
  auto root = memory::memoryManager()->addRootPool("isHashBuildMemoryPool");
  struct {
    std::string poolName;
    bool expectedHashBuildPool;

    std::string debugString() const {
      return fmt::format(
          "poolName: {}, expectedHashBuildPool: {}",
          poolName,
          expectedHashBuildPool);
    }
  } testSettings[] = {
      {"HashBuild", true},
      {"HashBuildd", false},
      {"hHashBuild", true},
      {"hHashProbe", false},
      {"HashProbe", false},
      {"HashProbeh", false}};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    const auto pool = root->addLeafChild(testData.poolName);
    ASSERT_EQ(isHashBuildMemoryPool(*pool), testData.expectedHashBuildPool);
  }
}

BOLT_INSTANTIATE_TEST_SUITE_P(
    HashJoinBridgeTest,
    HashJoinBridgeTest,
    testing::ValuesIn(HashJoinBridgeTest::getTestParams()));
