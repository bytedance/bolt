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

#include "bolt/exec/bm/BmWindowPartition.h"

#include "bolt/exec/RowContainer.h"
#include "bolt/exec/WindowFunction.h"
#include "bolt/exec/bm/tests/BmRowContainerTestBase.h"

#include "bolt/common/base/BitUtil.h"

#include <fmt/format.h>
#include <folly/ScopeGuard.h>

#include <limits>
#include <numeric>

namespace bytedance::bolt::exec::bm {
namespace {

using bytedance::bolt::core::SortOrder;
using bytedance::bolt::memory::bm::MemoryTag;

struct StoredRows {
  std::vector<char*> rowPointers;
};

StoredRows storeRows(BmRowContainer& container, const RowVectorPtr& input) {
  SelectivityVector rows(input->size());
  std::vector<DecodedVector> decoded(input->childrenSize());
  for (auto i = 0; i < input->childrenSize(); ++i) {
    decoded[i].decode(*input->childAt(i), rows);
  }

  StoredRows stored;
  stored.rowPointers.reserve(input->size());
  for (auto row = 0; row < input->size(); ++row) {
    auto context = container.appendRow();
    for (auto column = 0; column < input->childrenSize(); ++column) {
      container.store(context, decoded[column], row, column);
    }
    stored.rowPointers.push_back(context.row());
  }
  return stored;
}

bytedance::bolt::exec::window::BmWindowPartitionDescriptor makeDescriptor(
    vector_size_t numRows,
    SegmentId segment,
    bool spilled,
    std::vector<char*> residentRows = {}) {
  bytedance::bolt::exec::window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = numRows;
  descriptor.ranges.push_back({segment, 0, static_cast<RowNumber>(numRows)});
  descriptor.residentRows = std::move(residentRows);
  descriptor.hasSpilledRows = spilled;
  return descriptor;
}

TEST_F(BmRowContainerTest, BmWindowPartitionExtractsFromResidentPointers) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30, 40}),
      makeNullableFlatVector<std::string>(
          {"alpha", "bravo", std::nullopt, "delta"}),
  });
  auto stored = storeRows(container, input);
  auto descriptor = makeDescriptor(
      input->size(),
      container.activeSegmentId(),
      false,
      std::move(stored.rowPointers));
  auto accessStats =
      std::make_shared<bytedance::bolt::exec::window::BmWindowAccessStats>();

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}},
      accessStats);

  auto values = BaseVector::create(BIGINT(), 0, pool());
  partition.extractColumn(0, 1, 2, 0, values);
  ASSERT_EQ(2, values->size());
  EXPECT_TRUE(values->isNullAt(0));
  EXPECT_EQ(30, values->asFlatVector<int64_t>()->valueAt(1));

  std::vector<vector_size_t> rowNumbers{3, WindowFunction::kNullRow, 0};
  auto names = BaseVector::create(VARCHAR(), 0, pool());
#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.extractColumn(1, {rowNumbers.data(), rowNumbers.size()}, 0, names);
  ASSERT_EQ(3, names->size());
  EXPECT_EQ("delta", names->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_TRUE(names->isNullAt(1));
  EXPECT_EQ("alpha", names->asFlatVector<StringView>()->valueAt(2).str());
#ifndef NDEBUG
  auto stats = bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(1, stats.rowNumberResidentExtractCalls);
  EXPECT_EQ(rowNumbers.size(), stats.rowNumberResidentExtractRows);
#endif

  auto nulls = AlignedBuffer::allocate<bool>(input->size(), pool());
  partition.extractNulls(0, 0, input->size(), nulls);
  auto* rawNulls = nulls->as<uint64_t>();
  EXPECT_FALSE(bits::isBitSet(rawNulls, 0));
  EXPECT_TRUE(bits::isBitSet(rawNulls, 1));
  EXPECT_FALSE(bits::isBitSet(rawNulls, 2));
  EXPECT_FALSE(bits::isBitSet(rawNulls, 3));
  EXPECT_EQ(1, accessStats->fastPathPartitions);
  EXPECT_EQ(0, accessStats->windowReadPartitions);
}

TEST_F(BmRowContainerTest, BmWindowPartitionReadsAcrossChunkBoundaries) {
  constexpr vector_size_t kStart = 3;
  constexpr vector_size_t kCount = 9'000;
  const std::vector<TypePtr> types{BIGINT(), BIGINT()};
  BmRowContainer container(
      types, {true, false}, 0, bufferManager_, MemoryTag::kTesting, 128 << 10);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(
          kStart + kCount,
          [](auto i) { return i; },
          [](auto i) { return i % 7 == 0; }),
      makeFlatVector<int64_t>(kStart + kCount, [](auto i) { return -i; }),
  });
  container.appendBatch(input);
  window::BmWindowPartition partition(
      &container,
      pool(),
      types,
      makeDescriptor(
          input->size(), container.finalizeActiveSegmentResident(), false),
      {0, 1},
      {});

  // Start inside the first chunk so the next chunk starts mid-bitmap word.
  auto nulls = AlignedBuffer::allocate<bool>(kCount, pool());
  partition.extractNulls(0, kStart, kCount, nulls);
  for (vector_size_t i = 0; i < kCount; ++i) {
    EXPECT_EQ(
        input->childAt(0)->isNullAt(kStart + i),
        bits::isBitSet(nulls->as<uint64_t>(), i));
  }

  VectorPtr values = makeFlatVector<int64_t>({-1});
  partition.extractColumn(0, kStart, kCount, 1, values);
  EXPECT_EQ(-1, values->asFlatVector<int64_t>()->valueAt(0));
  test::assertEqualVectors(
      input->childAt(0)->slice(kStart, kCount), values->slice(1, kCount));

  const column_index_t columns[] = {1, 0};
  VectorPtr results[] = {
      BaseVector::create(BIGINT(), 0, pool()),
      BaseVector::create(BIGINT(), 0, pool())};
  partition.extractColumns({columns, 2}, kStart, kCount, {results, 2});
  for (auto i = 0; i < 2; ++i) {
    test::assertEqualVectors(
        input->childAt(columns[i])->slice(kStart, kCount), results[i]);
  }
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(BmRowContainerTest, BmWindowPartitionReadsSparseRowsInRequestOrder) {
  constexpr uint32_t kBlockSize = 32 << 10;
  constexpr vector_size_t kRows = 4096;
  const std::vector<TypePtr> types{BIGINT(), VARCHAR(), ARRAY(BIGINT())};
  BmRowContainer container(
      types,
      {true, true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockSize,
      kBlockSize);
  const auto isNull = [](auto i) { return i == 3; };
  auto input = makeRowVector({
      makeFlatVector<int64_t>(
          2 * kRows, [](auto i) { return i; }, isNull),
      makeFlatVector<std::string>(
          2 * kRows,
          [](auto i) { return fmt::format("string-payload-{}", i); },
          isNull),
      makeArrayVector<int64_t>(
          2 * kRows,
          [](auto i) { return i % 4; },
          [](auto i) { return i; },
          isNull,
          [](auto i) { return i % 5 == 0; },
          types[2]),
  });
  window::BmWindowPartitionDescriptor descriptor;
  for (auto start : {0, kRows}) {
    container.appendBatch(
        std::static_pointer_cast<RowVector>(input->slice(start, kRows)));
    descriptor.ranges.push_back(
        {container.finalizeActiveSegmentResident(), 0, kRows});
    descriptor.numRows += kRows;
  }
  auto stats = std::make_shared<window::BmWindowAccessStats>();
  window::BmWindowPartition partition(
      &container,
      pool(),
      types,
      std::move(descriptor),
      {0, 1, 2},
      {{0, SortOrder{true, true}}},
      stats);

  // The prefix and values from earlier chunks must survive scratch reuse.
  const std::vector<vector_size_t> selected{
      2, 2, kRows - 1, WindowFunction::kNullRow, kRows + 1, 3, 1};
  const std::vector<vector_size_t> ordered{
      1, 2, 2, 3, kRows - 1, kRows + 1, WindowFunction::kNullRow};
  for (auto column = 0; column < types.size(); ++column) {
    SCOPED_TRACE(types[column]->toString());
    const auto& source = input->childAt(column);
    auto result = BaseVector::create(types[column], 1, pool());
    result->copy(source.get(), 0, 5, 1);
    const auto check = [&](const auto& rows) {
      auto expected =
          BaseVector::create(types[column], rows.size() + 1, pool());
      expected->copy(source.get(), 0, 5, 1);
      for (auto i = 0; i < rows.size(); ++i) {
        if (rows[i] < 0) {
          expected->setNull(1 + i, true);
        } else {
          expected->copy(source.get(), 1 + i, rows[i], 1);
        }
      }
      const auto before = bufferManager_->stats().pinCount;
      partition.extractColumn(column, {rows.data(), rows.size()}, 1, result);
      test::assertEqualVectors(expected, result);
      return bufferManager_->stats().pinCount - before;
    };
    const auto pins = check(selected);
    EXPECT_GT(pins, 0);
    EXPECT_EQ(pins, check(ordered));
  }
  EXPECT_EQ(1, stats->windowReadPartitions);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(BmRowContainerTest, BmWindowPartitionCanUseResidentRowsFromDescriptor) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30, 40}),
      makeNullableFlatVector<std::string>(
          {"alpha", "bravo", std::nullopt, "delta"}),
  });
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  auto descriptor = makeDescriptor(
      input->size(), container.activeSegmentId(), false, std::move(rows));

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

  EXPECT_TRUE(partition.hasResidentRows());
  EXPECT_EQ(input->size(), partition.numRows());

  auto names = BaseVector::create(VARCHAR(), 0, pool());
  partition.extractColumn(1, 0, input->size(), 0, names);
  ASSERT_EQ(4, names->size());
  EXPECT_EQ("alpha", names->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_EQ("bravo", names->asFlatVector<StringView>()->valueAt(1).str());
  EXPECT_TRUE(names->isNullAt(2));
  EXPECT_EQ("delta", names->asFlatVector<StringView>()->valueAt(3).str());
}

TEST_F(BmRowContainerTest, BmRowContainerComparesDifferentResidentColumns) {
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, 20, std::nullopt}),
      makeNullableFlatVector<int64_t>({15, 20, 30}),
  });
  auto stored = storeRows(container, input);

  EXPECT_LT(
      container.compare(
          stored.rowPointers[0],
          stored.rowPointers[0],
          0,
          1,
          CompareFlags{.nullsFirst = true, .ascending = true}),
      0);
  EXPECT_EQ(
      container.compare(
          stored.rowPointers[1],
          stored.rowPointers[1],
          0,
          1,
          CompareFlags{.nullsFirst = true, .ascending = true}),
      0);
  EXPECT_LT(
      container.compare(
          stored.rowPointers[2],
          stored.rowPointers[2],
          0,
          1,
          CompareFlags{.nullsFirst = true, .ascending = true}),
      0);
  EXPECT_GT(
      container.compare(
          stored.rowPointers[2],
          stored.rowPointers[2],
          0,
          1,
          CompareFlags{.nullsFirst = false, .ascending = true}),
      0);
}

TEST_F(BmRowContainerTest, BmWindowPartitionExtractNullsUsesBatches) {
  constexpr vector_size_t size = 9'000;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(
          size,
          [](auto row) { return row; },
          [](auto row) { return row % 7 == 0; }),
      makeFlatVector<std::string>(
          size, [](auto row) { return std::string(32, 'a' + row % 26); }),
  });
  auto stored = storeRows(container, input);
  auto descriptor = makeDescriptor(
      input->size(),
      container.activeSegmentId(),
      false,
      std::move(stored.rowPointers));

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  auto nulls = AlignedBuffer::allocate<bool>(input->size(), pool());
  partition.extractNulls(0, 0, input->size(), nulls);

  auto* rawNulls = nulls->as<uint64_t>();
  for (auto row = 0; row < input->size(); ++row) {
    EXPECT_EQ(row % 7 == 0, bits::isBitSet(rawNulls, row));
  }

#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(size, stats.extractNullRows);
  EXPECT_GE(stats.extractNullCalls, 3);
  EXPECT_LE(stats.maxExtractNullBatchRows, 4'096);
#endif
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionReloadsFromSegmentRangeAfterSpill) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30, 40}),
      makeNullableFlatVector<std::string>(
          {"alpha", "bravo", std::nullopt, "delta"}),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

  auto names = BaseVector::create(VARCHAR(), 0, pool());
  partition.extractColumn(1, 0, input->size(), 0, names);
  ASSERT_EQ(4, names->size());
  EXPECT_EQ("alpha", names->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_EQ("bravo", names->asFlatVector<StringView>()->valueAt(1).str());
  EXPECT_TRUE(names->isNullAt(2));
  EXPECT_EQ("delta", names->asFlatVector<StringView>()->valueAt(3).str());

  auto values = BaseVector::create(BIGINT(), 0, pool());
  std::vector<vector_size_t> rowNumbers{2, WindowFunction::kNullRow, 1};
  partition.extractColumn(0, {rowNumbers.data(), rowNumbers.size()}, 0, values);
  ASSERT_EQ(3, values->size());
  EXPECT_EQ(30, values->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_TRUE(values->isNullAt(1));
  EXPECT_TRUE(values->isNullAt(2));

  auto nulls = AlignedBuffer::allocate<bool>(input->size(), pool());
  partition.extractNulls(0, 0, input->size(), nulls);
  auto* rawNulls = nulls->as<uint64_t>();
  EXPECT_FALSE(bits::isBitSet(rawNulls, 0));
  EXPECT_TRUE(bits::isBitSet(rawNulls, 1));
  EXPECT_FALSE(bits::isBitSet(rawNulls, 2));
  EXPECT_FALSE(bits::isBitSet(rawNulls, 3));
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionUsesBulkReadWhenPartitionFits) {
  constexpr vector_size_t size = 1024;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          size,
          [](auto row) { return fmt::format("partition-bulk-value-{}", row); }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();

  bytedance::bolt::exec::window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = size;
  descriptor.ranges.push_back({segment, 0, static_cast<RowNumber>(size)});
  descriptor.hasSpilledRows = true;
  auto accessStats =
      std::make_shared<bytedance::bolt::exec::window::BmWindowAccessStats>();

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}},
      accessStats);

#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  auto values = BaseVector::create(BIGINT(), 0, pool());
  partition.extractColumn(0, size - 3, 3, 0, values);
  ASSERT_EQ(3, values->size());
  EXPECT_EQ(size - 3, values->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(size - 2, values->asFlatVector<int64_t>()->valueAt(1));
  EXPECT_EQ(size - 1, values->asFlatVector<int64_t>()->valueAt(2));

#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, stats.loadRowsCalls);
#endif
  EXPECT_EQ(1, accessStats->fastPathPartitions);
  EXPECT_EQ(0, accessStats->windowReadPartitions);
  EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
}

TEST_F(BmRowContainerDiskIoTest, BmWindowPartitionKeepsBulkReadOnReclaim) {
  constexpr vector_size_t size = 1024;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          size,
          [](auto row) { return fmt::format("partition-bulk-value-{}", row); }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();

  bytedance::bolt::exec::window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = size;
  descriptor.ranges.push_back({segment, 0, static_cast<RowNumber>(size)});
  descriptor.hasSpilledRows = true;

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  auto values = BaseVector::create(BIGINT(), 0, pool());
  partition.extractColumn(0, size - 3, 3, 0, values);
  ASSERT_EQ(3, values->size());
  EXPECT_EQ(size - 3, values->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(size - 2, values->asFlatVector<int64_t>()->valueAt(1));
  EXPECT_EQ(size - 1, values->asFlatVector<int64_t>()->valueAt(2));
#ifndef NDEBUG
  EXPECT_EQ(
      0,
      bytedance::bolt::exec::window::bmWindowPartitionTestStats()
          .loadRowsCalls);
#endif
  EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);

  const auto pinnedBeforeReclaim = bufferManager_->stats().pinnedResidentBytes;
  EXPECT_EQ(partition.reclaimReadChunks(), 0);
  EXPECT_EQ(pinnedBeforeReclaim, bufferManager_->stats().pinnedResidentBytes);

  auto names = BaseVector::create(VARCHAR(), 0, pool());
  partition.extractColumn(1, size - 2, 2, 0, names);
  ASSERT_EQ(2, names->size());
  EXPECT_EQ(
      fmt::format("partition-bulk-value-{}", size - 2),
      names->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_EQ(
      fmt::format("partition-bulk-value-{}", size - 1),
      names->asFlatVector<StringView>()->valueAt(1).str());

#ifndef NDEBUG
  const auto statsAfterReclaim =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, statsAfterReclaim.reclaimReadChunksCalls);
  EXPECT_EQ(0, statsAfterReclaim.loadRowsCalls);
#endif
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionReleasesReadOnlyChunksAfterExtraction) {
  constexpr vector_size_t size = 50'000;
  constexpr uint32_t blockSize = 32 << 10;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      blockSize,
      blockSize);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          size, [](auto row) { return std::string(256, 'a' + row % 26); }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);
  auto accessStats =
      std::make_shared<bytedance::bolt::exec::window::BmWindowAccessStats>();

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}},
      accessStats);

  constexpr uint64_t kReadSlack = 10 << 20;
  const auto freeBeforePressure = root_->freeBytes();
  ASSERT_GT(freeBeforePressure, kReadSlack);
  const auto pressureBytes = freeBeforePressure - kReadSlack;
  auto pressurePool = root_->addLeafChild("window-read-pressure");
  auto* pressure = pressurePool->allocate(pressureBytes);
  auto pressureGuard =
      folly::makeGuard([&]() { pressurePool->free(pressure, pressureBytes); });
  ASSERT_FALSE(container.canBulkRead({&segment, 1}));

#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  auto names = BaseVector::create(VARCHAR(), 0, pool());
  partition.extractColumn(1, 0, 1, 0, names);
#ifndef NDEBUG
  auto stats = bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_GT(stats.loadRowsCalls, 0);
  EXPECT_EQ(0, stats.reclaimReadChunksCalls);
#endif
  EXPECT_EQ(0, accessStats->fastPathPartitions);
  EXPECT_EQ(1, accessStats->windowReadPartitions);

  const auto reclaimed = partition.reclaimReadChunks();
  // Scoped extraction has already unpinned the chunk. Explicit Window reclaim
  // still evicts its resident blocks, so no later BM reclaim is necessary.
  EXPECT_GT(reclaimed, 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_EQ(0, bufferManager_->stats().unpinnedResidentBytes);
  EXPECT_EQ(0, bufferManager_->Reclaim(bufferManager_->reclaimableBytes()));
  EXPECT_EQ(
      std::string(256, 'a'),
      names->asFlatVector<StringView>()->valueAt(0).str());

  auto values = BaseVector::create(BIGINT(), 0, pool());
  partition.extractColumn(0, size - 2, 2, 0, values);
  ASSERT_EQ(2, values->size());
  EXPECT_EQ(size - 2, values->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(size - 1, values->asFlatVector<int64_t>()->valueAt(1));
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionExtractsColumnsWithChunkScopedWindowReads) {
  constexpr vector_size_t rowsPerSegment = 8'192;
  constexpr vector_size_t totalRows = 2 * rowsPerSegment;
  constexpr uint32_t blockSize = 32 << 10;
  BmRowContainer container(
      {BIGINT(), VARCHAR(), BIGINT(), VARCHAR()},
      {true, true, true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      blockSize,
      blockSize);

  std::vector<SegmentId> segments;
  for (vector_size_t segmentIndex = 0; segmentIndex < 2; ++segmentIndex) {
    const auto firstRow = segmentIndex * rowsPerSegment;
    auto input = makeRowVector({
        makeFlatVector<int64_t>(
            rowsPerSegment, [firstRow](auto row) { return firstRow + row; }),
        makeFlatVector<std::string>(
            rowsPerSegment,
            [firstRow](auto row) {
              return fmt::format(
                  "name-{}-{}", firstRow + row, std::string(256, 'x'));
            },
            [firstRow](auto row) { return (firstRow + row) % 11 == 0; }),
        makeFlatVector<int64_t>(
            rowsPerSegment,
            [firstRow](auto row) { return 3 * (firstRow + row); }),
        makeFlatVector<std::string>(
            rowsPerSegment,
            [firstRow](auto row) {
              return fmt::format(
                  "payload-{}-{}", firstRow + row, std::string(256, 'y'));
            }),
    });
    storeRows(container, input);
    segments.push_back(container.spillActiveSegment());
  }

  bytedance::bolt::exec::window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = totalRows;
  for (const auto segment : segments) {
    descriptor.ranges.push_back({segment, 0, rowsPerSegment});
  }
  descriptor.hasSpilledRows = true;

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), VARCHAR(), BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1, 2, 3},
      {{0, SortOrder{true, true}}});

  // Select WindowRead under admission pressure, then release the pressure so
  // the remainder verifies chunk extraction with the original memory budget.
  {
    constexpr uint64_t kReadSlack = 10 << 20;
    const auto freeBeforePressure = root_->freeBytes();
    ASSERT_GT(freeBeforePressure, kReadSlack);
    const auto pressureBytes = freeBeforePressure - kReadSlack;
    auto pressurePool = root_->addLeafChild("chunk-window-read-pressure");
    auto* pressure = pressurePool->allocate(pressureBytes);
    auto pressureGuard = folly::makeGuard(
        [&]() { pressurePool->free(pressure, pressureBytes); });
    ASSERT_FALSE(container.canBulkRead({segments.data(), segments.size()}));
    auto probe = BaseVector::create(BIGINT(), 0, pool());
    partition.extractColumn(0, 0, 1, 0, probe);
  }
  bufferManager_->Reclaim(bufferManager_->reclaimableBytes());

  constexpr vector_size_t resultOffset = 3;
  constexpr vector_size_t partitionOffset = rowsPerSegment - 500;
  constexpr vector_size_t numRows = 2'000;
  std::vector<VectorPtr> results{
      makeFlatVector<int64_t>(resultOffset, [](auto /*row*/) { return -1; }),
      makeFlatVector<std::string>(
          resultOffset, [](auto /*row*/) { return "prefix"; }),
      makeFlatVector<int64_t>(resultOffset, [](auto /*row*/) { return -3; }),
      makeFlatVector<std::string>(
          resultOffset, [](auto /*row*/) { return "prefix"; }),
  };

#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.extractInputColumns(
      partitionOffset, numRows, resultOffset, {results.data(), results.size()});

  for (vector_size_t row = 0; row < resultOffset; ++row) {
    EXPECT_EQ(-1, results[0]->asFlatVector<int64_t>()->valueAt(row));
    EXPECT_EQ("prefix", results[1]->asFlatVector<StringView>()->valueAt(row));
    EXPECT_EQ(-3, results[2]->asFlatVector<int64_t>()->valueAt(row));
    EXPECT_EQ("prefix", results[3]->asFlatVector<StringView>()->valueAt(row));
  }
  for (vector_size_t row = 0; row < numRows; ++row) {
    const auto sourceRow = partitionOffset + row;
    const auto outputRow = resultOffset + row;
    EXPECT_EQ(
        sourceRow, results[0]->asFlatVector<int64_t>()->valueAt(outputRow));
    if (sourceRow % 11 == 0) {
      EXPECT_TRUE(results[1]->isNullAt(outputRow));
    } else {
      EXPECT_EQ(
          fmt::format("name-{}-{}", sourceRow, std::string(256, 'x')),
          results[1]->asFlatVector<StringView>()->valueAt(outputRow));
    }
    EXPECT_EQ(
        3 * sourceRow, results[2]->asFlatVector<int64_t>()->valueAt(outputRow));
    EXPECT_EQ(
        fmt::format("payload-{}-{}", sourceRow, std::string(256, 'y')),
        results[3]->asFlatVector<StringView>()->valueAt(outputRow));
  }

#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(numRows, stats.loadedRows);
  EXPECT_GT(stats.loadRowsCalls, 1);
  EXPECT_LT(stats.maxLoadedRows, numRows);
#endif
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionPrecomputedEmptyPeerMetadataDoesNotLoadRows) {
  constexpr vector_size_t size = 9'000;
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto /*row*/) { return 1; }),
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);
  descriptor.peerBoundaryMode =
      bytedance::bolt::exec::window::BmPeerBoundaryMode::kPrecomputed;
  auto accessStats =
      std::make_shared<bytedance::bolt::exec::window::BmWindowAccessStats>();

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), BIGINT()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}},
      accessStats);

  std::vector<vector_size_t> peerStarts(3);
  std::vector<vector_size_t> peerEnds(3);
#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.computePeerBuffers(
      10, 13, 0, 0, peerStarts.data(), peerEnds.data());

  EXPECT_EQ((std::vector<vector_size_t>{0, 0, 0}), peerStarts);
  EXPECT_EQ(
      (std::vector<vector_size_t>{size - 1, size - 1, size - 1}), peerEnds);
#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, stats.loadRowsCalls);
  EXPECT_EQ(0, stats.loadedRows);
#endif
  EXPECT_EQ(0, accessStats->fastPathPartitions);
  EXPECT_EQ(0, accessStats->windowReadPartitions);
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionNotNeededPeerModeUsesDummyPeers) {
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({1, 1, 2, 2, 3, 4, 4}),
      makeFlatVector<int64_t>({0, 1, 2, 3, 4, 5, 6}),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);
  descriptor.peerBoundaryMode =
      bytedance::bolt::exec::window::BmPeerBoundaryMode::kNotNeeded;

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), BIGINT()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

  std::vector<vector_size_t> peerStarts(input->size());
  std::vector<vector_size_t> peerEnds(input->size());
#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.computePeerBuffers(
      0, input->size(), 0, 0, peerStarts.data(), peerEnds.data());

  EXPECT_EQ((std::vector<vector_size_t>{0, 1, 2, 3, 4, 5, 6}), peerStarts);
  EXPECT_EQ((std::vector<vector_size_t>{0, 1, 2, 3, 4, 5, 6}), peerEnds);
#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, stats.loadRowsCalls);
  EXPECT_EQ(0, stats.loadedRows);
#endif
}

TEST_F(BmRowContainerDiskIoTest, BmWindowPartitionUsesPeerMetadataAfterSpill) {
  constexpr vector_size_t size = 7;
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 1, 2, 2, 3, 4, 4}),
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();

  bytedance::bolt::exec::window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = size;
  descriptor.ranges.push_back({segment, 0, static_cast<RowNumber>(size)});
  descriptor.hasSpilledRows = true;
  descriptor.peerBoundaryMode =
      bytedance::bolt::exec::window::BmPeerBoundaryMode::kPrecomputed;
  descriptor.peerStartBits.assign(bits::nwords(size), 0);
  bits::setBit(descriptor.peerStartBits.data(), 2);
  bits::setBit(descriptor.peerStartBits.data(), 4);
  bits::setBit(descriptor.peerStartBits.data(), 5);

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), BIGINT()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

  std::vector<vector_size_t> peerStarts(size);
  std::vector<vector_size_t> peerEnds(size);
#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.computePeerBuffers(
      0, size, 0, 0, peerStarts.data(), peerEnds.data());

  EXPECT_EQ((std::vector<vector_size_t>{0, 0, 2, 2, 4, 5, 5}), peerStarts);
  EXPECT_EQ((std::vector<vector_size_t>{1, 1, 3, 3, 4, 6, 6}), peerEnds);

#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, stats.loadRowsCalls);
  EXPECT_EQ(0, stats.loadedRows);
#endif
}

TEST_F(BmRowContainerTest, windowReadRangeBoundsMatchRowContainer) {
  constexpr vector_size_t kSize = 3'079;
  constexpr uint32_t kBlockSize = 32 << 10;
  // Logical columns are [bound, order key], physical columns are reversed.
  const std::vector<column_index_t> mapping{1, 0};
  const auto check = [&](const RowVectorPtr& input, SortOrder order) {
    const auto& types = input->type()->asRow().children();
    SCOPED_TRACE(fmt::format(
        "{} asc={} nullsFirst={}",
        types[0]->toString(),
        order.isAscending(),
        order.isNullsFirst()));
    const std::vector<std::pair<column_index_t, SortOrder>> sortKeys{
        {0, order}};
    RowContainer data(types, pool());
    data.store(input);
    std::vector<char*> rows(kSize);
    RowContainerIterator iterator;
    ASSERT_EQ(kSize, data.listRows(&iterator, kSize, rows.data()));
    WindowPartitionImpl<RowFormat::kRowContainer> reference(
        &data, {rows.data(), rows.size()}, mapping, sortKeys);
    std::vector<vector_size_t> starts(kSize), ends(kSize);
    reference.computePeerBuffers(0, kSize, 0, 0, starts.data(), ends.data());

    BmRowContainer container(
        types,
        {true, true},
        1,
        bufferManager_,
        MemoryTag::kTesting,
        kBlockSize,
        kBlockSize);
    container.appendBatch(input);
    auto segment = container.finalizeActiveSegmentResident();
    const auto ids =
        container.beginReadOnlyWindowReadSegments({&segment, 1}).listRowIds();
    vector_size_t split = 1;
    while (split < kSize &&
           (ids[split].rowBlockId == ids[split - 1].rowBlockId ||
            starts[split] == split)) {
      ++split;
    }
    ASSERT_LT(split, kSize) << "Expected a peer group spanning two chunks";
    auto stats = std::make_shared<window::BmWindowAccessStats>();
    window::BmWindowPartition partition(
        &container,
        pool(),
        types,
        makeDescriptor(kSize, segment, false),
        mapping,
        sortKeys,
        stats);

    constexpr vector_size_t kBatch = 53;
    for (auto start : {0, split - 1, kSize - kBatch}) {
      for (bool isStart : {false, true}) {
        const auto* peers = (isStart ? starts : ends).data() + start;
        for (bool preceding : {false, true}) {
          SCOPED_TRACE(fmt::format(
              "row={} start={} preceding={}", start, isStart, preceding));
          std::vector<vector_size_t> expected(kBatch), actual(kBatch);
          reference.computeKRangeFrameBounds(
              isStart, preceding, 0, start, kBatch, peers, expected.data());
          partition.computeKRangeFrameBounds(
              isStart, preceding, 0, start, kBatch, peers, actual.data());
          ASSERT_EQ(expected, actual);
        }
      }
    }
    EXPECT_EQ(1, stats->windowReadPartitions);
    EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  };

  for (bool ascending : {false, true}) {
    for (bool nullsFirst : {false, true}) {
      const auto isNull = [=](auto i) {
        return nullsFirst ? i < 7 : i >= kSize - 7;
      };
      const auto key = [=](auto i) {
        return (ascending ? i : kSize - 1 - i) / 7;
      };
      // Alternate far, peer, out-of-partition and NULL targets. Inverted
      // bounds also exercise empty frames.
      const auto bound = [=](auto i) {
        return i % 3 == 0 ? -1 : (i % 3 == 1 ? key(i) : kSize);
      };
      const auto nullBound = [=](auto i) { return isNull(i) || i % 11 == 0; };
      const SortOrder order{ascending, nullsFirst};
      check(
          makeRowVector(
              {makeFlatVector<int64_t>(kSize, key, isNull),
               makeFlatVector<int64_t>(kSize, bound, nullBound)}),
          order);
      const auto withNaN = [](int i) {
        return i >= kSize / 7 - 2 ? std::numeric_limits<double>::quiet_NaN()
                                  : static_cast<double>(i);
      };
      check(
          makeRowVector({
              makeFlatVector<double>(
                  kSize, [=](auto i) { return withNaN(key(i)); }, isNull),
              makeFlatVector<double>(
                  kSize, [=](auto i) { return withNaN(bound(i)); }, nullBound),
          }),
          order);
    }
  }
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionRangeFrameUsesBatchesAfterSpill) {
  constexpr vector_size_t size = 9'000;
  constexpr vector_size_t frameEnd = 8'191;
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<int64_t>(
          size, [frameEnd](auto /*row*/) { return frameEnd; }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), BIGINT()},
      std::move(descriptor),
      {0, 1},
      {{0, SortOrder{true, true}}});

  vector_size_t peerStarts[] = {0};
  vector_size_t frameBounds[] = {0};
#ifndef NDEBUG
  bytedance::bolt::exec::window::resetBmWindowPartitionTestStats();
#endif
  partition.computeKRangeFrameBounds(
      false, false, 1, 0, 1, peerStarts, frameBounds);

  EXPECT_EQ(frameEnd, frameBounds[0]);
#ifndef NDEBUG
  const auto stats =
      bytedance::bolt::exec::window::bmWindowPartitionTestStats();
  EXPECT_LE(stats.maxLoadedRows, 4'096);
  EXPECT_EQ(0, stats.reclaimReadChunksCalls);
#endif
}

TEST_F(
    BmRowContainerDiskIoTest,
    BmWindowPartitionRangeFrameHandlesDescAfterSpill) {
  constexpr vector_size_t size = 9;
  BmRowContainer container(
      {BIGINT(), BIGINT(), BIGINT()},
      {true, true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(size, [](auto row) { return 8 - row; }),
      makeNullableFlatVector<int64_t>({10, 9, 8, 7, std::nullopt, 5, 4, 3, 2}),
      makeFlatVector<int64_t>(size, [](auto row) { return 7 - row; }),
  });
  storeRows(container, input);
  auto segment = container.spillActiveSegment();
  auto descriptor = makeDescriptor(input->size(), segment, true);

  bytedance::bolt::exec::window::BmWindowPartition partition(
      &container,
      pool(),
      {BIGINT(), BIGINT(), BIGINT()},
      std::move(descriptor),
      {0, 1, 2},
      {{0, SortOrder{false, true}}});

  std::vector<vector_size_t> peerStarts(size);
  std::vector<vector_size_t> peerEnds(size);
  std::iota(peerStarts.begin(), peerStarts.end(), 0);
  std::iota(peerEnds.begin(), peerEnds.end(), 0);

  std::vector<vector_size_t> frameStarts(size);
  partition.computeKRangeFrameBounds(
      true, true, 1, 0, size, peerStarts.data(), frameStarts.data());
  EXPECT_EQ(
      (std::vector<vector_size_t>{-1, -1, -1, 1, 4, 3, 4, 5, 6}), frameStarts);

  std::vector<vector_size_t> frameEnds(size);
  partition.computeKRangeFrameBounds(
      false, false, 2, 0, size, peerEnds.data(), frameEnds.data());
  EXPECT_EQ(
      (std::vector<vector_size_t>{1, 2, 3, 4, 5, 6, 7, 10, 10}), frameEnds);
}

} // namespace
} // namespace bytedance::bolt::exec::bm
