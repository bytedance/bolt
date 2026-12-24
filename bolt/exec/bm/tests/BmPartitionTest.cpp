/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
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
 */

#include "bolt/exec/bm/tests/BmRowContainerTestBase.h"

namespace bytedance::bolt::exec::bm {
namespace {

using bytedance::bolt::memory::bm::MemoryTag;

TEST_F(BmRowContainerDiskIoTest, PartitionCanFlushMultipleSegments) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto input = makeRowVector({makeFlatVector<int64_t>({1, 2})});
  SelectivityVector rows(input->size());
  DecodedVector decoded;
  decoded.decode(*input->childAt(0), rows);

  auto firstContext = container.appendRow(7);
  container.store(firstContext, decoded, 0, 0);
  auto firstSegment = container.spillActivePartitionSegment(7);

  auto secondContext = container.appendRow(7);
  container.store(secondContext, decoded, 1, 0);
  auto secondSegment = container.spillActivePartitionSegment(7);

  EXPECT_NE(firstSegment, secondSegment);
  EXPECT_EQ(
      SegmentState::kFinalizedFlushed, container.segmentState(firstSegment));
  EXPECT_EQ(
      SegmentState::kFinalizedFlushed, container.segmentState(secondSegment));
  EXPECT_EQ(2, container.segmentsForPartition(7).size());
}

TEST_F(BmRowContainerDiskIoTest, PartitionUsesFixedVectorLimit) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto input = makeRowVector({makeFlatVector<int64_t>({42})});
  SelectivityVector rows(input->size());
  DecodedVector decoded;
  decoded.decode(*input->childAt(0), rows);

  for (PartitionId partition : {0, 255, 256, 4095}) {
    auto context = container.appendRow(partition);
    container.store(context, decoded, 0, 0);
    auto segment = container.spillActivePartitionSegment(partition);

    ASSERT_EQ(1, container.segmentsForPartition(partition).size());
    EXPECT_EQ(segment, container.segmentsForPartition(partition)[0]);
    auto reader = container.beginBulkReadSegments({&segment, 1});
    auto restored = reader.loadRows();
    ASSERT_EQ(1, restored.size());
    auto result = BaseVector::create(BIGINT(), 1, pool());
    container.extractColumnResident(restored.data(), 1, 0, result);
    EXPECT_EQ(42, result->asFlatVector<int64_t>()->valueAt(0));
    container.releaseSegment(segment);
  }
  EXPECT_THROW({ (void)container.appendRow(4096); }, BoltRuntimeError);
  EXPECT_THROW(container.appendBatch(input, 4096), BoltRuntimeError);
  EXPECT_THROW(container.segmentsForPartition(4096), BoltRuntimeError);
  EXPECT_THROW(container.activeSegmentId(4096), BoltRuntimeError);
  EXPECT_THROW(container.activeSegmentNextRowNumber(4096), BoltRuntimeError);
  EXPECT_THROW(container.spillActivePartitionSegment(4096), BoltRuntimeError);
}

TEST_F(BmRowContainerDiskIoTest, AllPartitionsSpillAndRestoreIndependently) {
  for (const PartitionId numPartitions : {512, 4096}) {
    SCOPED_TRACE(fmt::format("numPartitions={}", numPartitions));
    memory::bm::BufferManagerConfig config;
    config.poolName = fmt::format("{}-{}", root_->name(), numPartitions);
    config.spillStoreConfig.fileAllocatorConfig =
        memory::bm::test::ValidConfigWithDirectory(
            memory::bm::test::UniqueTempDir(config.poolName));
    // Keep all spilled segments alive without exhausting the test file limit.
    config.spillStoreConfig.fileAllocatorConfig.file_size_limit_bytes = 32
        << 20;
    auto bufferManager =
        memory::bm::BufferManager::Create(*root_, std::move(config));
    constexpr uint32_t kBlockSize = 1 << 10;
    constexpr vector_size_t kRowsPerPartition = 2;
    BmRowContainer container(
        {BIGINT()},
        {false},
        0,
        bufferManager,
        MemoryTag::kTesting,
        kBlockSize,
        kBlockSize);
    auto input = makeFlatVector<int64_t>(
        numPartitions * kRowsPerPartition, [](auto row) { return row; });
    SelectivityVector rows(input->size());
    DecodedVector decoded;
    decoded.decode(*input, rows);
    std::vector<SegmentId> segments(numPartitions);

    // Populate every active directory slot before flushing any partition.
    for (PartitionId partition = 0; partition < numPartitions; ++partition) {
      SCOPED_TRACE(fmt::format("partition={}", partition));
      for (vector_size_t row = 0; row < kRowsPerPartition; ++row) {
        auto context = container.appendRow(partition);
        container.store(
            context, decoded, partition * kRowsPerPartition + row, 0);
      }
      segments[partition] = container.activeSegmentId(partition);
      EXPECT_NE(kNoSegment, segments[partition]);
    }
    EXPECT_EQ(numPartitions * kRowsPerPartition, container.numRows());

    for (PartitionId partition = 0; partition < numPartitions; ++partition) {
      SCOPED_TRACE(fmt::format("partition={}", partition));
      EXPECT_EQ(
          segments[partition],
          container.spillActivePartitionSegment(partition));
      EXPECT_EQ(kNoSegment, container.activeSegmentId(partition));
    }
    // Verify all spilled directories coexist before releasing any segment.
    for (PartitionId partition = 0; partition < numPartitions; ++partition) {
      SCOPED_TRACE(fmt::format("partition={}", partition));
      ASSERT_EQ(1, container.segmentsForPartition(partition).size());
      EXPECT_EQ(
          segments[partition], container.segmentsForPartition(partition)[0]);
    }
    EXPECT_EQ(numPartitions, bufferManager->stats().spillWriteCount);
    EXPECT_GT(bufferManager->stats().spillPhysicalWriteBytes, 0);

    auto result = BaseVector::create(BIGINT(), kRowsPerPartition, pool());
    for (PartitionId remaining = numPartitions; remaining > 0; --remaining) {
      const auto partition = remaining - 1;
      SCOPED_TRACE(fmt::format("partition={}", partition));
      {
        auto reader =
            container.beginBulkReadSegments({&segments[partition], 1});
        auto restored = reader.loadRows();
        ASSERT_EQ(kRowsPerPartition, restored.size());
        container.extractColumnResident(
            restored.data(), restored.size(), 0, result);
        for (vector_size_t row = 0; row < kRowsPerPartition; ++row) {
          EXPECT_EQ(
              partition * kRowsPerPartition + row,
              result->asFlatVector<int64_t>()->valueAt(row));
        }
      }
      container.releaseSegment(segments[partition]);
      EXPECT_TRUE(container.segmentsForPartition(partition).empty());
      if (partition > 0) {
        ASSERT_EQ(1, container.segmentsForPartition(partition - 1).size());
        EXPECT_EQ(
            segments[partition - 1],
            container.segmentsForPartition(partition - 1)[0]);
      }
    }
    EXPECT_EQ(numPartitions, bufferManager->stats().spillReadCount);
    EXPECT_GT(bufferManager->stats().spillPhysicalReadBytes, 0);
    EXPECT_EQ(0, container.numRows());
    EXPECT_EQ(0, bufferManager->stats().liveBlocks);
  }
}

} // namespace
} // namespace bytedance::bolt::exec::bm
