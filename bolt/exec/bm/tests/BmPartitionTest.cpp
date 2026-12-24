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

TEST_F(
    BmRowContainerDiskIoTest,
    PartitionReadsSpilledAndActiveSegmentsTogether) {
  constexpr PartitionId kPartition = 7;
  constexpr vector_size_t kRowsPerSegment = 2;
  constexpr vector_size_t kRows = 6;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      1024,
      1024);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("mixed-partition-heap-value-{}", row);
          }),
  });
  SelectivityVector selected(kRows);
  std::vector<DecodedVector> decoded(input->childrenSize());
  for (auto column = 0; column < input->childrenSize(); ++column) {
    decoded[column].decode(*input->childAt(column), selected);
  }
  std::vector<SegmentId> spilledSegments;
  std::vector<char*> activeRows;
  for (vector_size_t row = 0; row < kRows; ++row) {
    auto context = container.appendRow(kPartition);
    for (auto column = 0; column < input->childrenSize(); ++column) {
      container.store(context, decoded[column], row, column);
    }
    if (row >= kRows - kRowsPerSegment) {
      activeRows.push_back(context.row());
    } else if ((row + 1) % kRowsPerSegment == 0) {
      spilledSegments.push_back(
          container.spillActivePartitionSegment(kPartition));
    }
  }
  ASSERT_EQ(2, spilledSegments.size());
  EXPECT_EQ(spilledSegments, container.segmentsForPartition(kPartition));
  const auto active = container.activeSegmentId(kPartition);
  ASSERT_NE(kNoSegment, active);
  const auto beforeRead = bufferManager_->stats();
  ASSERT_GT(beforeRead.pinnedResidentBytes, 0);

  auto verifyRows = [&](const std::vector<char*>& rows,
                        vector_size_t firstRow) {
    auto numbers = BaseVector::create(BIGINT(), rows.size(), pool());
    auto strings = BaseVector::create(VARCHAR(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), 0, numbers);
    container.extractColumnResident(rows.data(), rows.size(), 1, strings);
    for (vector_size_t row = 0; row < rows.size(); ++row) {
      EXPECT_EQ(firstRow + row, numbers->asFlatVector<int64_t>()->valueAt(row));
      EXPECT_EQ(
          fmt::format("mixed-partition-heap-value-{}", firstRow + row),
          strings->asFlatVector<StringView>()->valueAt(row).str());
    }
  };
  auto segments = container.segmentsForPartition(kPartition);
  segments.push_back(active);
  ASSERT_TRUE(container.canBulkRead({segments.data(), segments.size()}));
  {
    auto session =
        container.beginBulkReadSegments({segments.data(), segments.size()});
    const auto rows = session.loadRows();
    ASSERT_EQ(kRows, rows.size());
    verifyRows(rows, 0);
    for (vector_size_t row = 0; row < kRowsPerSegment; ++row) {
      EXPECT_EQ(activeRows[row], rows[kRows - kRowsPerSegment + row]);
    }

    const auto afterLoad = bufferManager_->stats();
    ASSERT_GT(afterLoad.pinnedResidentBytes, beforeRead.pinnedResidentBytes);
    const auto released = session.releaseLoadedChunks();
    EXPECT_EQ(
        afterLoad.pinnedResidentBytes - beforeRead.pinnedResidentBytes,
        released);
    EXPECT_EQ(
        beforeRead.pinnedResidentBytes,
        bufferManager_->stats().pinnedResidentBytes);
    verifyRows(activeRows, kRows - kRowsPerSegment);
    EXPECT_EQ(
        beforeRead.spillWriteCount, bufferManager_->stats().spillWriteCount);

    const auto reloaded = session.loadRows();
    ASSERT_EQ(kRows, reloaded.size());
    verifyRows(reloaded, 0);
    for (vector_size_t row = 0; row < kRowsPerSegment; ++row) {
      EXPECT_EQ(activeRows[row], reloaded[kRows - kRowsPerSegment + row]);
    }
  }
  EXPECT_EQ(active, container.activeSegmentId(kPartition));
  EXPECT_EQ(SegmentState::kActiveResident, container.segmentState(active));
  EXPECT_EQ(spilledSegments, container.segmentsForPartition(kPartition));
  const auto afterRead = bufferManager_->stats();
  EXPECT_GT(afterRead.spillReadCount, beforeRead.spillReadCount);
  EXPECT_GT(
      afterRead.spillPhysicalReadBytes, beforeRead.spillPhysicalReadBytes);
  EXPECT_EQ(0, bufferManager_->Reclaim(afterRead.pinnedResidentBytes));
  EXPECT_EQ(
      afterRead.pinnedResidentBytes,
      bufferManager_->stats().pinnedResidentBytes);

  container.releaseSegments({spilledSegments.data(), spilledSegments.size()});
  EXPECT_TRUE(container.segmentsForPartition(kPartition).empty());
  EXPECT_EQ(active, container.activeSegmentId(kPartition));
  EXPECT_EQ(
      beforeRead.pinnedResidentBytes,
      bufferManager_->stats().pinnedResidentBytes);
  EXPECT_EQ(kRowsPerSegment, container.numRows());
  verifyRows(activeRows, kRows - kRowsPerSegment);
  EXPECT_EQ(
      beforeRead.spillWriteCount, bufferManager_->stats().spillWriteCount);
  EXPECT_EQ(
      beforeRead.spillPhysicalWriteBytes,
      bufferManager_->stats().spillPhysicalWriteBytes);

  container.releaseSegment(active);
  EXPECT_EQ(kNoSegment, container.activeSegmentId(kPartition));
  EXPECT_EQ(0, container.numRows());
  EXPECT_EQ(0, bufferManager_->stats().liveBlocks);
}

TEST_F(BmRowContainerDiskIoTest, PartitionUsesFixedVectorLimit) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto input = makeRowVector({makeFlatVector<int64_t>({42})});
  SelectivityVector rows(input->size());
  DecodedVector decoded;
  decoded.decode(*input->childAt(0), rows);

  auto context = container.appendRow(255);
  container.store(context, decoded, 0, 0);
  auto segment = container.spillActivePartitionSegment(255);

  EXPECT_EQ(1, container.segmentsForPartition(255).size());
  EXPECT_EQ(segment, container.segmentsForPartition(255)[0]);
  EXPECT_THROW({ (void)container.appendRow(256); }, BoltRuntimeError);
}

} // namespace
} // namespace bytedance::bolt::exec::bm
