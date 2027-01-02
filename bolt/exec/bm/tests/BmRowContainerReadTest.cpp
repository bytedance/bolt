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

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/memory/MemoryArbitrator.h"

#include <fmt/format.h>
#include <folly/ScopeGuard.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <vector>

namespace bytedance::bolt::exec::bm {

class ReadOnlyWindowReadSessionTestHelper {
 public:
  static size_t trackedChunks(const ReadOnlyWindowReadSession& session) {
    EXPECT_EQ(session.loadedChunks_.size(), session.loadedChunkKeys_.size());
    for (const auto& [segment, chunk] : session.loadedChunks_) {
      EXPECT_EQ(
          1,
          session.loadedChunkKeys_.count(
              (static_cast<uint64_t>(segment) << 32) | chunk));
    }
    return session.loadedChunks_.size();
  }

  static const ChunkData& leasedChunk(
      const ReadOnlyWindowReadSession& session) {
    return *session.activeLeases_.begin()->second.chunk;
  }
};

namespace {

using bytedance::bolt::memory::bm::MemoryTag;

std::vector<char*> flattenMutableSpans(const std::vector<BmRowSpan>& spans) {
  std::vector<char*> out;
  size_t total = 0;
  for (const auto& s : spans) {
    total += s.count;
  }
  out.reserve(total);
  for (const auto& s : spans) {
    for (uint32_t i = 0; i < s.count; ++i) {
      out.push_back(s.rowAt(i));
    }
  }
  return out;
}

uint64_t reclaimReadOnlyRows(
    memory::MemoryPool* root,
    memory::bm::BufferManager* bufferManager) {
  const auto before = bufferManager->stats().reclaimedBytes;
  memory::MemoryReclaimer::Stats stats;
  memory::ScopedMemoryArbitrationContext context(root);
  root->reclaim(bufferManager->reclaimableBytes(), 0, stats);
  return bufferManager->stats().reclaimedBytes - before;
}

TEST_F(BmRowContainerDiskIoTest, ComplexMapSurvivesRepeatedSpillReload) {
  auto maps = makeMapVector<int64_t, int64_t>({
      {{2, 20}, {1, 10}},
      {{1, 10}, {2, 20}},
  });
  const std::string largeValue(1 << 20, 'q');
  auto largeArrays = makeArrayVector<std::string>({
      {largeValue},
      {largeValue},
  });
  auto input = makeRowVector({maps, largeArrays});
  BmRowContainer container(
      {maps->type(), largeArrays->type()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64);
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();

  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto rowIds = session.listRowIds();
  ASSERT_EQ(2, rowIds.size());
  for (int iteration = 0; iteration < 3; ++iteration) {
    auto rows = session.loadRowsScoped({rowIds.data(), rowIds.size()});
    ASSERT_EQ(2, rows.size());
    EXPECT_EQ(0, container.compare(rows.data()[0], rows.data()[1], 0));
    EXPECT_EQ(
        container.hash(rows.data()[0], 0), container.hash(rows.data()[1], 0));

    auto result = BaseVector::create(maps->type(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
    auto* resultMap = result->as<MapVector>();
    ASSERT_NE(nullptr, resultMap);
    EXPECT_EQ(1, resultMap->mapKeys()->asFlatVector<int64_t>()->valueAt(0));
    EXPECT_EQ(1, resultMap->mapKeys()->asFlatVector<int64_t>()->valueAt(2));

    auto largeResult =
        BaseVector::create(largeArrays->type(), rows.size(), pool());
    container.extractColumnResident(
        rows.data(), rows.size(), 1, largeResult, true);
    test::assertEqualVectors(largeArrays, largeResult);
    rows.reset();
    EXPECT_GT(session.evictLoadedChunks(), 0);
  }
}

TEST_F(BmRowContainerDiskIoTest, OpenZlSpillRoundTripsFixedAndVariableRows) {
  resetBufferManagerCompression(
      memory::bm::compress::CompressionKind::kOpenZlFrame);
  constexpr vector_size_t kRows = 2048;
  std::vector<std::optional<int64_t>> integers;
  std::vector<std::optional<std::string>> strings;
  integers.reserve(kRows);
  strings.reserve(kRows);
  for (vector_size_t row = 0; row < kRows; ++row) {
    if (row % 17 == 0) {
      integers.push_back(std::nullopt);
    } else {
      integers.push_back(static_cast<int64_t>(row) * 101 - 7);
    }
    if (row % 19 == 0) {
      strings.push_back(std::nullopt);
    } else {
      strings.push_back(fmt::format(
          "openzl-row-{}-{}",
          row,
          std::string(row % 2 == 0 ? 8 : 512, 'a' + row % 23)));
    }
  }
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>(integers),
      makeFlatVector<int32_t>(kRows, [](auto row) { return row * 3; }),
      makeFlatVector<double>(
          kRows, [](auto row) { return static_cast<double>(row) / 7.0; }),
      makeNullableFlatVector<std::string>(strings),
  });
  BmRowContainer container(
      {BIGINT(), INTEGER(), DOUBLE(), VARCHAR()},
      {true, false, false, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64 << 10,
      64 << 10);
  storeAll(container, input);

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  auto rows = session.loadRows();
  ASSERT_EQ(kRows, rows.size());

  auto integerResult = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, integerResult);
  auto integerFlat = integerResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, integerFlat);
  EXPECT_TRUE(integerFlat->isNullAt(0));
  EXPECT_EQ(101 * 18 - 7, integerFlat->valueAt(18));
  EXPECT_EQ(101 * 2047 - 7, integerFlat->valueAt(2047));

  auto stringResult = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 3, stringResult);
  auto stringFlat = stringResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, stringFlat);
  EXPECT_TRUE(stringFlat->isNullAt(0));
  EXPECT_EQ(strings[17]->size(), stringFlat->valueAt(17).size());
  EXPECT_EQ(*strings[1024], stringFlat->valueAt(1024).str());
  EXPECT_EQ(*strings[2047], stringFlat->valueAt(2047).str());

  const auto stats = bufferManager_->stats();
  EXPECT_GT(stats.spillCompressedBlocks, 0);
}

TEST_F(
    BmRowContainerDiskIoTest,
    BulkReadSessionLoadsStablePointersWhenResident) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeInput();
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  ASSERT_EQ(SegmentState::kFinalizedFlushed, container.segmentState(segment));

  const auto batchPinsBeforeBegin = bufferManager_->stats().batchPinCount;
  ASSERT_TRUE(container.canBulkRead({&segment, 1}));
  auto session = container.beginBulkReadSegments({&segment, 1});
  auto rows = session.loadRows();
  EXPECT_EQ(batchPinsBeforeBegin + 1, bufferManager_->stats().batchPinCount);
  ASSERT_EQ(input->size(), rows.size());
  EXPECT_EQ(0, container.compare(rows[1], rows[3], 0));
  EXPECT_LT(container.compare(rows[1], rows[3], 1), 0);

  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, result);

  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("delta", flat->valueAt(0).str());
  EXPECT_EQ("alpha", flat->valueAt(1).str());
  EXPECT_EQ("charlie", flat->valueAt(2).str());
  EXPECT_EQ("bravo", flat->valueAt(3).str());
}

TEST_F(BmRowContainerTest, BulkReadActiveSegmentRetainsPinsWithoutSpill) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      1024,
      1024);
  const std::vector<std::string> strings{
      std::string(256, 'a'), std::string(64, 'b')};
  auto input = makeRowVector({
      makeFlatVector<int64_t>({10, 20}),
      makeFlatVector<std::string>(strings),
  });
  auto originalRows = storeAll(container, input);
  const auto segment = container.activeSegmentId();
  const auto pinnedBytes = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(pinnedBytes, 0);
  ASSERT_EQ(SegmentState::kActiveResident, container.segmentState(segment));

  ASSERT_TRUE(container.canBulkRead({&segment, 1}));
  {
    auto session = container.beginBulkReadSegments({&segment, 1});
    const auto rows = session.loadRows();
    EXPECT_EQ(originalRows, rows);
  }
  EXPECT_EQ(segment, container.activeSegmentId());
  EXPECT_EQ(SegmentState::kActiveResident, container.segmentState(segment));
  EXPECT_EQ(pinnedBytes, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_EQ(0, bufferManager_->Reclaim(pinnedBytes));

  auto numbers = BaseVector::create(BIGINT(), input->size(), pool());
  auto text = BaseVector::create(VARCHAR(), input->size(), pool());
  container.extractColumnResident(
      originalRows.data(), originalRows.size(), 0, numbers);
  container.extractColumnResident(
      originalRows.data(), originalRows.size(), 1, text);
  EXPECT_EQ(10, numbers->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(20, numbers->asFlatVector<int64_t>()->valueAt(1));
  EXPECT_EQ(strings[0], text->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_EQ(strings[1], text->asFlatVector<StringView>()->valueAt(1).str());

  const auto stats = bufferManager_->stats();
  EXPECT_EQ(pinnedBytes, stats.pinnedResidentBytes);
  EXPECT_EQ(0, stats.spillWriteCount);
  EXPECT_EQ(0, stats.spillReadCount);
  EXPECT_EQ(0, stats.spillPhysicalWriteBytes);
  EXPECT_EQ(0, stats.spillPhysicalReadBytes);
}

TEST_F(
    BmRowContainerDiskIoTest,
    BulkReadSessionReleasesAndReloadsSpilledChunks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      1024,
      1024);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({10, 20}),
      makeFlatVector<std::string>(
          {std::string(256, 'a'), std::string(64, 'b')}),
  });
  storeAll(container, input);

  const auto activeSegment = container.activeSegmentId();
  {
    auto activeSession = container.beginBulkReadSegments({&activeSegment, 1});
    activeSession.load();
    EXPECT_EQ(0, activeSession.releaseLoadedChunks());
  }

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  auto rows = session.loadRows();
  ASSERT_EQ(input->size(), rows.size());
  EXPECT_EQ(0, session.releaseLoadedChunks(0));
  EXPECT_GT(session.releaseLoadedChunks(), 0);
  EXPECT_EQ(0, session.releaseLoadedChunks());

  rows = session.loadRows();
  ASSERT_EQ(input->size(), rows.size());
  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(std::string(256, 'a'), flat->valueAt(0).str());
  EXPECT_EQ(std::string(64, 'b'), flat->valueAt(1).str());
}

TEST_F(BmRowContainerTest, ExtractColumnResidentWritesAtResultOffset) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30}),
      makeNullableFlatVector<std::string>({"alpha", std::nullopt, "charlie"}),
  });
  auto rows = storeAll(container, input);

  auto numbers = makeNullableFlatVector<int64_t>({-1, -2, -3, -4, -5});
  container.extractColumnResident(rows.data(), rows.size(), 0, 2, numbers);
  ASSERT_EQ(5, numbers->size());
  EXPECT_EQ(-1, numbers->valueAt(0));
  EXPECT_EQ(-2, numbers->valueAt(1));
  EXPECT_EQ(10, numbers->valueAt(2));
  EXPECT_TRUE(numbers->isNullAt(3));
  EXPECT_EQ(30, numbers->valueAt(4));

  auto strings = makeNullableFlatVector<std::string>(
      {"prefix", std::nullopt, "old-0", "old-1", "old-2"});
  container.extractColumnResident(rows.data(), rows.size(), 1, 2, strings);
  ASSERT_EQ(5, strings->size());
  EXPECT_EQ("prefix", strings->valueAt(0).str());
  EXPECT_TRUE(strings->isNullAt(1));
  EXPECT_EQ("alpha", strings->valueAt(2).str());
  EXPECT_TRUE(strings->isNullAt(3));
  EXPECT_EQ("charlie", strings->valueAt(4).str());
}

TEST_F(BmRowContainerTest, ExtractStringHonorsExactSize) {
  const std::string value = "1234567890123";
  BmRowContainer container(
      {VARCHAR(), VARCHAR()},
      {false, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<std::string>({value, value, value}),
      makeNullableFlatVector<std::string>({value, std::nullopt, value}),
  });
  auto rows = storeAll(container, input);
  const std::vector<vector_size_t> selected{0, 1, -1, 2};

  for (int column = 0; column < 2; ++column) {
    for (bool byRowNumbers : {false, true}) {
      auto exact = BaseVector::create(VARCHAR(), 0, pool());
      auto normal = BaseVector::create(VARCHAR(), 0, pool());
      for (auto [result, exactSize] :
           {std::make_pair(exact, true), std::make_pair(normal, false)}) {
        if (byRowNumbers) {
          container.extractColumnResident(
              rows.data(),
              {selected.data(), selected.size()},
              column,
              0,
              result,
              exactSize);
        } else {
          container.extractColumnResident(
              rows.data(), rows.size(), column, 0, result, exactSize);
        }
      }
      auto* exactFlat = exact->asFlatVector<StringView>();
      auto* normalFlat = normal->asFlatVector<StringView>();
      test::assertEqualVectors(exact, normal);
      ASSERT_FALSE(exactFlat->stringBuffers().empty());
      ASSERT_FALSE(normalFlat->stringBuffers().empty());
      EXPECT_LT(
          exactFlat->stringBuffers().front()->capacity(),
          normalFlat->stringBuffers().front()->capacity());
      EXPECT_EQ(value, exactFlat->valueAt(0).str());
    }
  }
}

TEST_F(BmRowContainerDiskIoTest, BulkReadSessionLoadSkipsConsumedChunks) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 64 << 10);
  constexpr vector_size_t kRows = 9000;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  container.popFrontRows(8192);

  auto session = container.beginBulkReadSegments({&segment, 1});
  EXPECT_NO_THROW(session.load());

  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  std::vector<SegmentRowRange> ranges{{segment, 8192, 3}};
  auto rows = window.loadRowsScoped({ranges.data(), ranges.size()});
  ASSERT_EQ(3, rows.size());

  auto result = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  auto flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(8192, flat->valueAt(0));
  EXPECT_EQ(8193, flat->valueAt(1));
  EXPECT_EQ(8194, flat->valueAt(2));
}

TEST_F(BmRowContainerDiskIoTest, BulkReadSessionLoadsSegmentRowRanges) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeInput();
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  session.load();

  std::vector<SegmentRowRange> ranges{
      {segment, 1, 2},
      {segment, 3, 1},
  };
  auto inputRows = session.loadRows({ranges.data(), ranges.size()});
  ASSERT_EQ(3, inputRows.size());

  auto result = BaseVector::create(VARCHAR(), inputRows.size(), pool());
  container.extractColumnResident(
      inputRows.data(), inputRows.size(), 1, result);

  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("alpha", flat->valueAt(0).str());
  EXPECT_EQ("charlie", flat->valueAt(1).str());
  EXPECT_EQ("bravo", flat->valueAt(2).str());
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowReadSessionListsAndLoadsRows) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeInput();
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  const auto batchPinsBeforeBegin = bufferManager_->stats().batchPinCount;
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = session.listRowIds();
  EXPECT_EQ(batchPinsBeforeBegin, bufferManager_->stats().batchPinCount);
  ASSERT_EQ(input->size(), rowIds.size());

  std::vector<RowId> reordered{rowIds[2], rowIds[0], rowIds[3], rowIds[1]};
  auto inputRows = session.loadRowsScoped({reordered.data(), reordered.size()});
  ASSERT_EQ(reordered.size(), inputRows.size());

  auto result = BaseVector::create(VARCHAR(), reordered.size(), pool());
  container.extractColumnResident(
      inputRows.data(), inputRows.size(), 1, result);

  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("charlie", flat->valueAt(0).str());
  EXPECT_EQ("delta", flat->valueAt(1).str());
  EXPECT_EQ("bravo", flat->valueAt(2).str());
  EXPECT_EQ("alpha", flat->valueAt(3).str());

  auto alpha = session.loadRowsScoped({&rowIds[1], 1});
  auto single = BaseVector::create(VARCHAR(), 1, pool());
  const char* alphaRow = alpha.data()[0];
  container.extractColumnResident(&alphaRow, 1, 1, single);
  EXPECT_EQ("alpha", single->asFlatVector<StringView>()->valueAt(0).str());
}

TEST_F(
    BmRowContainerDiskIoTest,
    ReadOnlyWindowReadSessionLoadsSegmentRowRanges) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeInput();
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  std::vector<SegmentRowRange> ranges{
      {segment, 1, 2},
      {segment, 3, 1},
  };
  auto inputRows = session.loadRowsScoped({ranges.data(), ranges.size()});
  ASSERT_EQ(3, inputRows.size());

  auto result = BaseVector::create(VARCHAR(), inputRows.size(), pool());
  container.extractColumnResident(
      inputRows.data(), inputRows.size(), 1, result);

  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("alpha", flat->valueAt(0).str());
  EXPECT_EQ("charlie", flat->valueAt(1).str());
  EXPECT_EQ("bravo", flat->valueAt(2).str());
}

TEST_F(
    BmRowContainerDiskIoTest,
    ReadOnlyWindowReadSessionLoadsChunkBoundedRows) {
  constexpr vector_size_t kRows = 9'000;
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 32 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      }));

  const auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto rowIds = session.listRowIds();
  const auto chunkBoundary =
      std::find_if(rowIds.begin() + 1, rowIds.end(), [&](const auto& row) {
        return row.rowBlockId != rowIds.front().rowBlockId;
      });
  ASSERT_NE(rowIds.end(), chunkBoundary);
  const auto boundary = static_cast<RowNumber>(chunkBoundary - rowIds.begin());
  ASSERT_GE(boundary, 2);

  const SegmentRowRange range{segment, boundary - 2, 4};
  {
    auto rows = session.loadChunkBoundedRowsScoped(range);
    ASSERT_EQ(2, rows.size());
    auto result = BaseVector::create(BIGINT(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), 0, result);
    EXPECT_EQ(boundary - 2, result->asFlatVector<int64_t>()->valueAt(0));
    EXPECT_EQ(boundary - 1, result->asFlatVector<int64_t>()->valueAt(1));
  }
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(BmRowContainerDiskIoTest, ConsumedChunkReleaseAvoidsDirtyWriteback) {
  constexpr vector_size_t kRows = 512;
  for (const bool releaseConsumedChunk : {false, true}) {
    BmRowContainer container(
        {BIGINT(), VARCHAR()},
        {false, false},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        64 << 10,
        32 << 10);
    storeAll(
        container,
        makeRowVector({
            makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
            makeFlatVector<std::string>(
                kRows,
                [](auto row) { return std::string(256, 'a' + row % 26); }),
        }));
    const auto segment = container.spillActiveSegment();
    auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
    auto output = BaseVector::create(VARCHAR(), kRows, pool());
    {
      const SegmentRowRange range{segment, 0, kRows};
      auto rows = session.loadChunkBoundedRowsScoped(range);
      ASSERT_EQ(kRows, rows.size());
      container.extractColumnResident(rows.data(), rows.size(), 1, output);
    }
    ASSERT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
    const auto writesBefore = bufferManager_->stats().spillWriteCount;
    if (releaseConsumedChunk) {
      session.releaseConsumedChunk({segment, 0, kRows});
      EXPECT_EQ(0, bufferManager_->stats().unpinnedResidentBytes);
    } else {
      EXPECT_GT(bufferManager_->stats().unpinnedResidentBytes, 0);
    }
    bufferManager_->Reclaim(kUnlimitedBytes);
    const auto extraWrites =
        bufferManager_->stats().spillWriteCount - writesBefore;
    RecordProperty(
        releaseConsumedChunk ? "released_extra_write_blocks"
                             : "retained_extra_write_blocks",
        static_cast<int>(extraWrites));
    if (releaseConsumedChunk) {
      EXPECT_EQ(0, extraWrites);
    } else {
      EXPECT_GT(extraWrites, 0);
    }
    // The copied output remains valid after either reclaim or destruction of
    // the original chunk, including all of its non-inline string payloads.
    for (vector_size_t row = 0; row < kRows; ++row) {
      EXPECT_EQ(
          std::string(256, 'a' + row % 26),
          output->asFlatVector<StringView>()->valueAt(row).str());
    }
  }
}

TEST_F(
    BmRowContainerDiskIoTest,
    ConsumedChunkReleaseKeepsPartialAndLeasedChunks) {
  constexpr vector_size_t kRows = 512;
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 64 << 10);
  storeAll(
      container, makeRowVector({makeFlatVector<int64_t>(kRows, [](auto row) {
        return row;
      })}));
  {
    const auto activeSegment = container.activeSegmentId();
    auto activeSession =
        container.beginReadOnlyWindowReadSegments({&activeSegment, 1});
    activeSession.releaseConsumedChunk({activeSegment, 0, kRows});
    // Active storage remains writable and readable even at its current end.
    auto activeRows =
        activeSession.loadChunkBoundedRowsScoped({activeSegment, 0, kRows});
    ASSERT_EQ(kRows, activeRows.size());
    auto output = BaseVector::create(BIGINT(), kRows, pool());
    container.extractColumnResident(activeRows.data(), kRows, 0, output);
    EXPECT_EQ(kRows - 1, output->asFlatVector<int64_t>()->valueAt(kRows - 1));
  }
  const auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rows = session.loadChunkBoundedRowsScoped({segment, 0, kRows});
  ASSERT_EQ(kRows, rows.size());
  session.releaseConsumedChunk({segment, 0, kRows});
  EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
  rows.reset();
  session.releaseConsumedChunk({segment, 0, kRows / 2});
  EXPECT_GT(bufferManager_->stats().unpinnedResidentBytes, 0);
  {
    // The rest of a shared physical chunk must remain readable, even when
    // the earlier rows belong to a completed partition.
    auto remaining =
        session.loadChunkBoundedRowsScoped({segment, kRows / 2, kRows / 2});
    auto output = BaseVector::create(BIGINT(), remaining.size(), pool());
    container.extractColumnResident(
        remaining.data(), remaining.size(), 0, output);
    for (vector_size_t i = 0; i < remaining.size(); ++i) {
      EXPECT_EQ(kRows / 2 + i, output->asFlatVector<int64_t>()->valueAt(i));
    }
  }
  session.releaseConsumedChunk({segment, kRows / 2, kRows / 2});
  EXPECT_EQ(0, bufferManager_->stats().unpinnedResidentBytes);
}

TEST_F(BmRowContainerTest, PopFrontRowsKeepsLaterSegmentRangesReadable) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 64 << 10);
  constexpr vector_size_t kRows = 9000;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
  });
  storeAll(container, input);

  auto segment = container.activeSegmentId();
  container.popFrontRows(8192);

  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  std::vector<SegmentRowRange> ranges{{segment, 8192, 3}};
  auto inputRows = session.loadRowsScoped({ranges.data(), ranges.size()});
  ASSERT_EQ(3, inputRows.size());

  auto result = BaseVector::create(BIGINT(), inputRows.size(), pool());
  container.extractColumnResident(
      inputRows.data(), inputRows.size(), 0, result);

  auto flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(8192, flat->valueAt(0));
  EXPECT_EQ(8193, flat->valueAt(1));
  EXPECT_EQ(8194, flat->valueAt(2));
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowEvictCanReloadRows) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) { return fmt::format("reload-string-value-{}", row); }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  const auto writesBeforeEvict = bufferManager_->stats().spillWriteCount;
  loaded.reset();
  EXPECT_GT(window.evictLoadedChunks(), 0);
  // StringView rebase mutates the row block, so eviction must write it back.
  EXPECT_GT(bufferManager_->stats().spillWriteCount, writesBeforeEvict);

  auto reloaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, reloaded.size());

  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(reloaded.data(), reloaded.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("reload-string-value-0", flat->valueAt(0).str());
  EXPECT_EQ("reload-string-value-1024", flat->valueAt(1024).str());
  EXPECT_EQ("reload-string-value-4095", flat->valueAt(4095).str());
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowEvictDoesNotRewriteCleanBlocks) {
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<int64_t>(kRows, [](auto row) { return row * 2; }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();

  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  const auto writesBeforeFirstEvict = bufferManager_->stats().spillWriteCount;
  loaded.reset();
  EXPECT_GT(window.evictLoadedChunks(), 0);
  const auto writesAfterFirstEvict = bufferManager_->stats().spillWriteCount;
  EXPECT_EQ(writesBeforeFirstEvict, writesAfterFirstEvict);

  loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  loaded.reset();
  EXPECT_GT(window.evictLoadedChunks(), 0);
  EXPECT_EQ(writesAfterFirstEvict, bufferManager_->stats().spillWriteCount);
}

TEST_F(
    BmRowContainerDiskIoTest,
    ReadOnlyWindowFixedWidthRowsSurviveRepeatedReclaim) {
  BmRowContainer container(
      {BIGINT(), BIGINT()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<int64_t>(kRows, [](auto row) { return row * 2; }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();

  for (int iteration = 0; iteration < 3; ++iteration) {
    auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
    ASSERT_EQ(kRows, loaded.size());
    auto result = BaseVector::create(BIGINT(), kRows, pool());
    container.extractColumnResident(loaded.data(), loaded.size(), 1, result);
    auto* flat = result->asFlatVector<int64_t>();
    ASSERT_NE(nullptr, flat);
    EXPECT_EQ(0, flat->valueAt(0));
    EXPECT_EQ(2048, flat->valueAt(1024));
    EXPECT_EQ(8190, flat->valueAt(4095));
    loaded.reset();
    EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
    EXPECT_GT(reclaimReadOnlyRows(root_.get(), bufferManager_.get()), 0);
  }
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowReleaseUnpinsWithoutReclaiming) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) { return fmt::format("release-string-value-{}", row); }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  const auto statsBeforeRelease = bufferManager_->stats();
  EXPECT_GT(statsBeforeRelease.spillReadCount, 0);

  loaded.reset();
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  const auto statsAfterRelease = bufferManager_->stats();
  EXPECT_EQ(
      statsBeforeRelease.spillWriteCount, statsAfterRelease.spillWriteCount);
  EXPECT_EQ(
      statsBeforeRelease.spillWriteBytes, statsAfterRelease.spillWriteBytes);
  EXPECT_GT(statsAfterRelease.unpinnedResidentBytes, 0);
  EXPECT_GT(statsAfterRelease.evictionQueueSize, 0);

  loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  const auto statsAfterReload = bufferManager_->stats();
  EXPECT_EQ(statsAfterRelease.spillReadCount, statsAfterReload.spillReadCount);

  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(loaded.data(), loaded.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("release-string-value-0", flat->valueAt(0).str());
  EXPECT_EQ("release-string-value-1024", flat->valueAt(1024).str());
  EXPECT_EQ("release-string-value-4095", flat->valueAt(4095).str());
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsSharePinsAndReleaseAllHeapBlocks) {
  constexpr vector_size_t kRows = 4096;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32 << 10,
      16 << 10);
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("scoped-{}-{}", row, std::string(256, 'x'));
          }),
  });
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  auto bmPool = bufferManager_->defaultAllocationPool();

  auto outer = window.loadRowsScoped({ids.data(), 1});
  const auto outerStats = bufferManager_->stats();
  // One row pins the entire chunk, including several separate heap blocks.
  ASSERT_GT(outerStats.pinnedResidentBytes, (32 + 16) << 10);
  const auto reserves = bmPool->stats().numReserves;
  {
    const RowId repeated[] = {ids.front(), ids.front()};
    auto inner = window.loadRowsScoped({repeated, 2});
    EXPECT_EQ(outer.data()[0], inner.data()[0]);
    EXPECT_EQ(inner.data()[0], inner.data()[1]);
    EXPECT_EQ(outerStats.pinCount, bufferManager_->stats().pinCount);
    EXPECT_EQ(reserves, bmPool->stats().numReserves);
    EXPECT_EQ(0, window.evictLoadedChunks());
  }
  EXPECT_EQ(
      outerStats.pinnedResidentBytes,
      bufferManager_->stats().pinnedResidentBytes);
  {
    auto distinct = window.loadRowsScoped({&ids.back(), 1});
    EXPECT_GT(
        bufferManager_->stats().pinnedResidentBytes,
        outerStats.pinnedResidentBytes);
  }
  EXPECT_EQ(
      outerStats.pinnedResidentBytes,
      bufferManager_->stats().pinnedResidentBytes);
  ASSERT_GT(bufferManager_->reclaimableBytes(), 0);
  {
    const auto reclaimedBefore = bufferManager_->stats().reclaimedBytes;
    memory::MemoryReclaimer::Stats stats;
    memory::ScopedMemoryArbitrationContext context(root_.get());
    root_->reclaim(bufferManager_->reclaimableBytes(), 0, stats);
    // Root reservation accounting is coarser than these small chunks.
    EXPECT_GT(bufferManager_->stats().reclaimedBytes, reclaimedBefore);
  }
  // Reclaiming the expired inner scope must not invalidate the outer string.
  auto result = BaseVector::create(VARCHAR(), 0, pool());
  container.extractColumnResident(outer.data(), outer.size(), 1, result);
  const auto expected = fmt::format("scoped-0-{}", std::string(256, 'x'));
  EXPECT_EQ(expected, result->asFlatVector<StringView>()->valueAt(0).str());
  const auto beforeRelease = bufferManager_->stats();
  outer.reset();
  outer.reset();
  EXPECT_TRUE(outer.empty());
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_EQ(
      beforeRelease.spillWriteCount, bufferManager_->stats().spillWriteCount);
  {
    memory::MemoryReclaimer::Stats stats;
    memory::ScopedMemoryArbitrationContext context(root_.get());
    EXPECT_GT(root_->reclaim(bufferManager_->reclaimableBytes(), 0, stats), 0);
  }
  EXPECT_EQ(expected, result->asFlatVector<StringView>()->valueAt(0).str());
  auto reloaded = window.loadRowsScoped({ids.data(), 1});
  container.extractColumnResident(reloaded.data(), reloaded.size(), 1, result);
  EXPECT_EQ(expected, result->asFlatVector<StringView>()->valueAt(0).str());
  EXPECT_GT(
      bufferManager_->stats().spillReadCount, beforeRelease.spillReadCount);
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsBoundedEvictionPrunesHistory) {
  constexpr vector_size_t kRows = 16384;
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 32 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  SegmentRowRange remaining{segment, 0, kRows};
  size_t chunks = 0;
  while (remaining.count > 0) {
    auto loaded = window.loadChunkBoundedRowsScoped(remaining);
    ASSERT_GT(loaded.size(), 0);
    ASSERT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
    const auto count = static_cast<RowNumber>(loaded.size());
    loaded.reset();
    EXPECT_GT(window.evictLoadedChunks(1), 0);
    // Do not retain a growing prefix of already reclaimed chunks.
    EXPECT_EQ(0, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
    remaining.begin += count;
    remaining.count -= count;
    ++chunks;
  }
  EXPECT_GT(chunks, 1);
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsEvictionPrunesExternalReclaim) {
  constexpr vector_size_t kRows = 4096;
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 256 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  auto loaded = window.loadRowsScoped({ids.data(), ids.size()});
  ASSERT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  loaded.reset();
  EXPECT_GT(reclaimReadOnlyRows(root_.get(), bufferManager_.get()), 0);
  EXPECT_EQ(0, window.evictLoadedChunks(1));
  EXPECT_EQ(0, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));

  // Both registry structures must allow the same chunk to be registered again.
  loaded = window.loadRowsScoped({ids.data(), ids.size()});
  EXPECT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  auto result = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(loaded.data(), loaded.size(), 0, result);
  EXPECT_EQ(kRows - 1, result->asFlatVector<int64_t>()->valueAt(kRows - 1));
  loaded.reset();
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_EQ(0, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
}

TEST_F(
    BmRowContainerDiskIoTest,
    ScopedRowsEvictionRetainsUnreclaimedHeapBlocks) {
  constexpr vector_size_t kRows = 64;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32 << 10,
      16 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
          makeFlatVector<std::string>(
              kRows,
              [](auto row) {
                return fmt::format(
                    "retained-{}-{}", row, std::string(2048, 'x'));
              }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  auto loaded = window.loadRowsScoped({ids.data(), ids.size()});
  ASSERT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  const auto& chunk = ReadOnlyWindowReadSessionTestHelper::leasedChunk(window);
  ASSERT_GT(chunk.heapBlocks.size(), 1);
  auto rowBlock = chunk.rowBlock.block;
  auto heapBlock = chunk.heapBlocks.front().block;
  loaded.reset();

  // Reclaim the row block while a separate BM handle protects one heap block.
  auto heapPin = bufferManager_->Pin(heapBlock);
  const std::array rowBlocks{rowBlock};
  bufferManager_->SpillBlocks(rowBlocks);
  ASSERT_TRUE(bufferManager_->IsSpilled(rowBlock));
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_FALSE(bufferManager_->IsSpilled(heapBlock));
  EXPECT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));

  heapPin = memory::bm::BufferHandle{};
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_EQ(0, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  loaded = window.loadRowsScoped({ids.data(), 1});
  auto result = BaseVector::create(VARCHAR(), 1, pool());
  container.extractColumnResident(loaded.data(), loaded.size(), 1, result);
  EXPECT_EQ(
      "retained-0-" + std::string(2048, 'x'),
      result->asFlatVector<StringView>()->valueAt(0).str());
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsExplicitEvictionProtectsOuterBatch) {
  constexpr vector_size_t kRows = 4096;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32 << 10,
      16 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
          makeFlatVector<std::string>(
              kRows,
              [](auto row) {
                return fmt::format("evict-{}-{}", row, std::string(256, 'x'));
              }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  { auto candidate = window.loadRowsScoped({ids.data(), 1}); }
  auto outer = window.loadRowsScoped({&ids.back(), 1});
  const auto pinned = bufferManager_->stats().pinnedResidentBytes;
  EXPECT_EQ(0, window.evictLoadedChunks(0));
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_EQ(1, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  {
    auto candidate = window.loadRowsScoped({&ids[kRows / 2], 1});
    ASSERT_GT(bufferManager_->stats().pinnedResidentBytes, pinned);
    EXPECT_EQ(0, window.evictLoadedChunks(1));
  }
  // The first candidate is already on disk and must not consume the byte
  // target before the next expired candidate can be reclaimed.
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
  auto result = BaseVector::create(VARCHAR(), 0, pool());
  container.extractColumnResident(outer.data(), outer.size(), 1, result);
  const auto expected = fmt::format("evict-4095-{}", std::string(256, 'x'));
  EXPECT_EQ(expected, result->asFlatVector<StringView>()->valueAt(0).str());
  outer.reset();
  EXPECT_GT(window.evictLoadedChunks(), 0);
  EXPECT_EQ(0, window.evictLoadedChunks());
  auto reloaded = window.loadRowsScoped({&ids.back(), 1});
  container.extractColumnResident(reloaded.data(), reloaded.size(), 1, result);
  EXPECT_EQ(expected, result->asFlatVector<StringView>()->valueAt(0).str());
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsEvictionSkipsConsumedChunks) {
  constexpr vector_size_t kRows = 9000;
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 32 << 10);
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  { auto loaded = window.loadRowsScoped({ids.data(), 1}); }
  container.popFrontRows(8192);
  EXPECT_THROW(window.loadRowsScoped({ids.data(), 1}), BoltException);
  { auto loaded = window.loadRowsScoped({&ids.back(), 1}); }
  EXPECT_GT(window.evictLoadedChunks(1), 0);
  EXPECT_EQ(0, ReadOnlyWindowReadSessionTestHelper::trackedChunks(window));
  EXPECT_EQ(0, window.evictLoadedChunks());
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsMoveAndUnwind) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  storeAll(container, makeInput());
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  {
    auto first = window.loadRowsScoped({ids.data(), ids.size()});
    const auto pinned = bufferManager_->stats().pinnedResidentBytes;
    auto second = std::move(first);
    EXPECT_TRUE(first.empty());
    auto third = window.loadRowsScoped({ids.data(), 1});
    third = std::move(second);
    EXPECT_TRUE(second.empty());
    auto* self = &third;
    third = std::move(*self);
    EXPECT_EQ(ids.size(), third.size());
    EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
    EXPECT_THROW(
        ([&]() {
          auto nested = window.loadRowsScoped({ids.data(), 1});
          BOLT_FAIL("unwind scoped rows");
        }()),
        BoltException);
    EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
    const SegmentRowRange invalid{
        segment, static_cast<RowNumber>(ids.size()), 1};
    EXPECT_THROW(window.loadRowsScoped({&invalid, 1}), BoltException);
  }
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  auto movedWindow = std::move(window);
  auto loaded = movedWindow.loadRowsScoped({ids.data(), 1});
  EXPECT_EQ(1, loaded.size());
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsPreserveBulkReaderPins) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  storeAll(container, makeInput());
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  // The session has seen this chunk before the bulk reader acquires it.
  {
    auto owned = window.loadRowsScoped({ids.data(), 1});
    EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
  }
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  auto bulk = container.beginBulkReadSegments({&segment, 1});
  auto raw = bulk.loadRows();
  {
    auto scoped = window.loadRowsScoped({ids.data(), 1});
    EXPECT_EQ(raw.front(), scoped.data()[0]);
  }
  const auto pinned = bufferManager_->stats().pinnedResidentBytes;
  EXPECT_GT(pinned, 0);
  EXPECT_EQ(0, window.evictLoadedChunks());
  EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
  auto result = BaseVector::create(VARCHAR(), raw.size(), pool());
  container.extractColumnResident(raw.data(), raw.size(), 1, result);
  EXPECT_EQ("alpha", result->asFlatVector<StringView>()->valueAt(1).str());
}

TEST_F(BmRowContainerDiskIoTest, FinalizeResidentReleasesTailChunkFirst) {
  constexpr uint32_t kRowBlock = 4 << 20;
  constexpr uint32_t kHeapBlock = 8 << 20;
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlock,
      kHeapBlock,
      nullptr,
      kHeapBlock);
  for (char c : {'a', 'b'}) {
    container.appendBatch(
        makeRowVector({makeFlatVector<std::string>({std::string(128, c)})}));
  }
  const auto segment = container.finalizeActiveSegmentResident();
  ASSERT_EQ(2, container.heapTargetSealedChunks());
  EXPECT_EQ(0, bufferManager_->stats().spillWriteBytes);
  ASSERT_EQ(kRowBlock, bufferManager_->Reclaim(kRowBlock));

  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  ASSERT_EQ(2, ids.size());
  for (size_t i = 0; i < ids.size(); ++i) {
    auto rows = window.loadRowsScoped({&ids[i], 1});
    EXPECT_EQ(i * kRowBlock, bufferManager_->stats().spillReadBytes);
    auto result = BaseVector::create(VARCHAR(), 1, pool());
    container.extractColumnResident(rows.data(), 1, 0, result);
    EXPECT_EQ(
        std::string(128, 'a' + i),
        result->asFlatVector<StringView>()->valueAt(0).str());
  }
}

TEST_F(BmRowContainerDiskIoTest, ScopedRowsRollBackLeasesWhenReservationFails) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32 << 10,
      16 << 10);
  constexpr vector_size_t kRows = 4096;
  storeAll(
      container,
      makeRowVector({
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
          makeFlatVector<std::string>(
              kRows, [](auto row) { return std::string(256, 'a' + row % 26); }),
      }));
  const auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();
  {
    auto pressurePool = root_->addLeafChild("scoped-load-pressure");
    const auto pressureBytes = root_->freeBytes() - (64 << 10);
    auto* pressure = pressurePool->allocate(pressureBytes);
    auto guard = folly::makeGuard(
        [&]() { pressurePool->free(pressure, pressureBytes); });
    EXPECT_THROW(
        window.loadRowsScoped({ids.data(), ids.size()}), BoltException);
    EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  }
  // No stale count from the failed batch may prevent the successful batch
  // from releasing the same chunks.
  {
    auto loaded = window.loadRowsScoped({ids.data(), ids.size()});
    EXPECT_EQ(ids.size(), loaded.size());
    EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
  }
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(BmRowContainerDiskIoTest, ScopedReadKeepsResidentHeapOnPartialSpill) {
  constexpr uint64_t kBlock = 4 << 20;
  const std::vector<std::string> values{
      std::string(3 << 20, 'a'),
      std::string(3 << 20, 'b'),
      std::string(3 << 20, 'c')};
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kBlock,
      kBlock);
  container.appendBatch(makeRowVector({makeFlatVector<std::string>(values)}));
  const auto segment = container.finalizeActiveSegmentResident();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = window.listRowIds();

  // Evict the row block and two of its three heap blocks, leaving one heap
  // block resident and unpinned.
  ASSERT_EQ(4 * kBlock, bufferManager_->reclaimableBytes());
  ASSERT_EQ(3 * kBlock, bufferManager_->Reclaim(3 * kBlock));
  bufferManager_->ReleaseUnusedReservation();
  const auto before = bufferManager_->stats();

  // Exactly three blocks fit. An explicit 12 MiB reservation would round up
  // to 16 MiB (8 MiB growth quantum) and fail.
  auto pressure = root_->addLeafChild("scoped-read-pressure");
  const auto bytes = root_->freeBytes() - 3 * kBlock;
  auto* allocation = pressure->allocate(bytes);
  auto release = folly::makeGuard([&] { pressure->free(allocation, bytes); });

  auto rows = window.loadRowsScoped({ids.data(), ids.size()});
  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  ASSERT_EQ(values.size(), rows.size());
  for (size_t i = 0; i < values.size(); ++i) {
    EXPECT_EQ(values[i], result->asFlatVector<StringView>()->valueAt(i).str());
  }
  EXPECT_EQ(
      3 * kBlock,
      bufferManager_->stats().spillReadBytes - before.spillReadBytes);
  EXPECT_EQ(before.spillWriteBytes, bufferManager_->stats().spillWriteBytes);
}

TEST_F(BmRowContainerDiskIoTest, CanBulkReadReservesForUnpinnedResidentBlocks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("can-bulk-read-string-value-{}", row);
          }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  loaded.reset();
  ASSERT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  ASSERT_GT(bufferManager_->stats().unpinnedResidentBytes, 0);

  auto bmPool = bufferManager_->defaultAllocationPool();

  auto otherPool = bufferManager_->addOperatorPool("bulk-read-idle-operator");
  ASSERT_TRUE(otherPool->maybeReserve(1 << 20));
  const auto otherReservation = otherPool->reservedBytes();
  ASSERT_GT(otherReservation, 0);

  const auto reservesBefore = bmPool->stats().numReserves;
  // With ample free root capacity, the probe succeeds on the fast path without
  // issuing a maybeReserve()/release() round trip.
  EXPECT_TRUE(container.canBulkRead({&segment, 1}));
  EXPECT_EQ(reservesBefore, bmPool->stats().numReserves);
  EXPECT_EQ(otherReservation, otherPool->reservedBytes());

  // Under tight root free capacity (< 8 MiB quantum), unpinned resident blocks
  // must still be counted as unloaded and trigger the reserve probe rather than
  // succeeding unconditionally.
  const auto freeBeforePressure = root_->freeBytes();
  ASSERT_GT(freeBeforePressure, 4ULL << 20);
  const auto pressureBytes = freeBeforePressure - (4ULL << 20);
  auto pressurePool = root_->addLeafChild("bulk-read-unpinned-pressure");
  auto* pressure = pressurePool->allocate(pressureBytes);
  auto pressureGuard =
      folly::makeGuard([&]() { pressurePool->free(pressure, pressureBytes); });
  ASSERT_LT(root_->freeBytes(), 8ULL << 20);

  EXPECT_FALSE(container.canBulkRead({&segment, 1}));
  EXPECT_EQ(reservesBefore + 1, bmPool->stats().numReserves);
  EXPECT_EQ(otherReservation, otherPool->reservedBytes());
}

TEST_F(BmRowContainerDiskIoTest, CanBulkReadRequiresProcessingHeadroom) {
  constexpr vector_size_t size = 50'000;
  constexpr uint32_t blockSize = 32 << 10;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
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
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();

  const auto unloadedBytes = bufferManager_->stats().spilledBytes;
  ASSERT_GT(unloadedBytes, 0);
  const auto readSlack = unloadedBytes + unloadedBytes / 2;
  const auto freeBeforePressure = root_->freeBytes();
  ASSERT_GT(freeBeforePressure, readSlack);
  const auto pressureBytes = freeBeforePressure - readSlack;
  auto pressurePool = root_->addLeafChild("bulk-read-headroom-pressure");
  auto* pressure = pressurePool->allocate(pressureBytes);
  auto pressureGuard =
      folly::makeGuard([&]() { pressurePool->free(pressure, pressureBytes); });

  EXPECT_TRUE(container.canBulkRead({&segment, 1}, 1));
  EXPECT_FALSE(container.canBulkRead({&segment, 1}));

  auto session = container.beginBulkReadSegments({&segment, 1});
  EXPECT_NO_THROW(session.load());
  EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowReloadsAfterMemoryPoolReclaim) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) { return fmt::format("reclaim-string-value-{}", row); }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  loaded.reset();
  ASSERT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  ASSERT_GT(bufferManager_->reclaimableBytes(), 0);

  const auto statsBeforeReclaim = bufferManager_->stats();
  memory::MemoryReclaimer::Stats reclaimStats;
  memory::ScopedMemoryArbitrationContext arbitrationContext(root_.get());
  const auto reclaimed =
      root_->reclaim(bufferManager_->reclaimableBytes(), 0, reclaimStats);
  EXPECT_GT(reclaimed, 0);
  const auto statsAfterReclaim = bufferManager_->stats();
  EXPECT_GT(statsAfterReclaim.reclaimCount, statsBeforeReclaim.reclaimCount);
  EXPECT_GT(
      statsAfterReclaim.reclaimedBytes, statsBeforeReclaim.reclaimedBytes);

  loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  const auto statsAfterReload = bufferManager_->stats();
  EXPECT_GT(statsAfterReload.spillReadCount, statsAfterReclaim.spillReadCount);

  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(loaded.data(), loaded.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("reclaim-string-value-0", flat->valueAt(0).str());
  EXPECT_EQ("reclaim-string-value-1024", flat->valueAt(1024).str());
  EXPECT_EQ("reclaim-string-value-4095", flat->valueAt(4095).str());
}

TEST_F(BmRowContainerDiskIoTest, ReadOnlyWindowEvictCanLimitTargetBytes) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64 << 10,
      64 << 10);
  constexpr vector_size_t kRows = 4096;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("limited-evict-string-value-{}", row);
          }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());

  loaded.reset();
  const auto reclaimed = window.evictLoadedChunks(1);
  EXPECT_GT(reclaimed, 0);
  EXPECT_LT(reclaimed, bufferManager_->stats().spillWriteBytes);

  const auto remaining = window.evictLoadedChunks();
  EXPECT_GT(remaining, 0);
}

TEST_F(BmRowContainerDiskIoTest, WindowReadRebasesStringsAcrossChunks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256 << 10);
  constexpr vector_size_t kRows = 30000;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("window-read-string-value-{}", row);
          }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = session.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto inputRows = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, inputRows.size());
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(
      inputRows.data(), inputRows.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("window-read-string-value-0", flat->valueAt(0).str());
  EXPECT_EQ("window-read-string-value-1024", flat->valueAt(1024).str());
  EXPECT_EQ("window-read-string-value-2048", flat->valueAt(2048).str());
  EXPECT_EQ("window-read-string-value-29999", flat->valueAt(29999).str());
}

TEST_F(BmRowContainerDiskIoTest, WindowReadRebasesMultipleStringColumns) {
  BmRowContainer container(
      {BIGINT(), VARCHAR(), VARCHAR()},
      {false, false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      256);
  constexpr vector_size_t kRows = 32;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) { return fmt::format("left-string-value-{:04}", row); }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return fmt::format("right-string-value-{:04}", row);
          }),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = session.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());

  auto inputRows = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, inputRows.size());

  auto left = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(inputRows.data(), inputRows.size(), 1, left);
  auto leftFlat = left->asFlatVector<StringView>();
  ASSERT_NE(nullptr, leftFlat);

  auto right = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(inputRows.data(), inputRows.size(), 2, right);
  auto rightFlat = right->asFlatVector<StringView>();
  ASSERT_NE(nullptr, rightFlat);

  EXPECT_EQ("left-string-value-0000", leftFlat->valueAt(0).str());
  EXPECT_EQ("right-string-value-0000", rightFlat->valueAt(0).str());
  EXPECT_EQ("left-string-value-0017", leftFlat->valueAt(17).str());
  EXPECT_EQ("right-string-value-0017", rightFlat->valueAt(17).str());
  EXPECT_EQ("left-string-value-0031", leftFlat->valueAt(31).str());
  EXPECT_EQ("right-string-value-0031", rightFlat->valueAt(31).str());
}

TEST_F(
    BmRowContainerDiskIoTest,
    BulkReadCanContinueReleasingAfterPartialRelease) {
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64 << 10,
      64 << 10);
  constexpr vector_size_t kRows = 32768;
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  ASSERT_EQ(kRows, session.loadRows().size());
  const auto pinnedBefore = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(pinnedBefore, 64 << 10);
  const auto firstReleased = session.releaseLoadedChunks(1);
  ASSERT_GT(firstReleased, 0);
  ASSERT_LT(firstReleased, pinnedBefore);
  const auto pinnedAfterFirst = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(pinnedAfterFirst, 0);
  const auto remainingReleased = session.releaseLoadedChunks();
  EXPECT_GT(remainingReleased, 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  const auto reloaded = session.loadRows();
  ASSERT_EQ(kRows, reloaded.size());
  auto result = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(reloaded.data(), kRows, 0, result);
  test::assertEqualVectors(input->childAt(0), result);
}

TEST_F(BmRowContainerDiskIoTest, UnloadedBulkSessionPreservesOtherSessionPins) {
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64 << 10,
      64 << 10);
  storeAll(container, makeRowVector({makeFlatVector<int64_t>({42})}));
  const auto segment = container.spillActiveSegment();
  auto loaded = container.beginBulkReadSegments({&segment, 1});
  ASSERT_EQ(1, loaded.loadRows().size());
  const auto before = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(before, 0);
  auto neverLoaded = container.beginBulkReadSegments({&segment, 1});
  EXPECT_EQ(0, neverLoaded.releaseLoadedChunks());
  EXPECT_EQ(before, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(BmRowContainerDiskIoTest, BulkReadReloadsRangesAfterPartialRelease) {
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64 << 10,
      64 << 10);
  constexpr vector_size_t kRows = 32768;
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  session.load();
  const auto pinnedBefore = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(session.releaseLoadedChunks(1), 0);
  ASSERT_LT(bufferManager_->stats().pinnedResidentBytes, pinnedBefore);
  const SegmentRowRange range{segment, 0, kRows};
  const auto rows = session.loadRows({&range, 1});
  ASSERT_EQ(kRows, rows.size());
  EXPECT_EQ(pinnedBefore, bufferManager_->stats().pinnedResidentBytes);
  auto result = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(rows.data(), kRows, 0, result);
  test::assertEqualVectors(input->childAt(0), result);
}

TEST_F(
    BmRowContainerDiskIoTest,
    FullyReleasedBulkSessionPreservesOtherSessionPins) {
  for (const bool exactTarget : {false, true}) {
    SCOPED_TRACE(exactTarget);
    BmRowContainer container(
        {BIGINT()},
        {false},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        64 << 10,
        64 << 10);
    storeAll(container, makeRowVector({makeFlatVector<int64_t>({42})}));
    const auto segment = container.spillActiveSegment();
    auto first = container.beginBulkReadSegments({&segment, 1});
    first.load();
    const auto pinned = bufferManager_->stats().pinnedResidentBytes;
    ASSERT_GT(pinned, 0);
    EXPECT_EQ(0, first.releaseLoadedChunks(0));
    EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
    EXPECT_EQ(
        pinned,
        first.releaseLoadedChunks(exactTarget ? pinned : kUnlimitedBytes));
    EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
    auto second = container.beginBulkReadSegments({&segment, 1});
    second.load();
    ASSERT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
    EXPECT_EQ(0, first.releaseLoadedChunks());
    EXPECT_EQ(pinned, bufferManager_->stats().pinnedResidentBytes);
  }
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadPersistsRowChangesAfterReclaim) {
  constexpr uint32_t kRowBlockSize = 64 << 10;
  constexpr vector_size_t kRows = 16384;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row * 10; })});
  storeAll(container, input);

  const auto segment = container.spillActiveSegment();
  const auto totalSpilledBytes = bufferManager_->stats().spilledBytes;
  ASSERT_GE(totalSpilledBytes, 2 * kRowBlockSize);

  auto session = container.beginBulkReadSegments({&segment, 1});
  const SegmentRowRange firstChunk{segment, 0, kRowBlockSize / sizeof(int64_t)};
  auto rows =
      flattenMutableSpans(session.loadMutableRowSpans({&firstChunk, 1}));
  ASSERT_EQ(firstChunk.count, rows.size());
  const auto pinnedAfterRange = bufferManager_->stats().pinnedResidentBytes;
  EXPECT_GT(pinnedAfterRange, 0);
  EXPECT_LT(pinnedAfterRange, totalSpilledBytes);

  constexpr int64_t kUpdated = 999999;
  std::memcpy(
      container.layout().valueAddress(rows[1], 0), &kUpdated, sizeof(kUpdated));
  const auto spillWritesBeforeReclaim = bufferManager_->stats().spillWriteCount;
  EXPECT_EQ(pinnedAfterRange, session.releaseLoadedChunks());
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);

  const auto reclaimable = bufferManager_->reclaimableBytes();
  ASSERT_GT(reclaimable, 0);
  EXPECT_GT(bufferManager_->Reclaim(reclaimable), 0);
  EXPECT_GT(bufferManager_->stats().spillWriteCount, spillWritesBeforeReclaim);

  auto reloaded = session.loadRows({&firstChunk, 1});
  ASSERT_EQ(firstChunk.count, reloaded.size());
  auto result = BaseVector::create(BIGINT(), reloaded.size(), pool());
  container.extractColumnResident(reloaded.data(), reloaded.size(), 0, result);
  auto* flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(0, flat->valueAt(0));
  EXPECT_EQ(kUpdated, flat->valueAt(1));
  EXPECT_EQ(20, flat->valueAt(2));
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadAllowsSubsequentFullLoadAndPartialRelease) {
  constexpr uint32_t kRowBlockSize = 64 << 10;
  constexpr vector_size_t kRows = 16384;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  storeAll(container, input);

  const auto segment = container.spillActiveSegment();
  const auto totalSpilledBytes = bufferManager_->stats().spilledBytes;
  ASSERT_GE(totalSpilledBytes, 2 * kRowBlockSize);

  auto session = container.beginBulkReadSegments({&segment, 1});
  const SegmentRowRange firstChunk{segment, 0, kRowBlockSize / sizeof(int64_t)};
  ASSERT_EQ(
      firstChunk.count,
      flattenMutableSpans(session.loadMutableRowSpans({&firstChunk, 1}))
          .size());
  const auto pinnedAfterRange = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_LT(pinnedAfterRange, totalSpilledBytes);

  session.load();
  const auto pinnedAfterFull = bufferManager_->stats().pinnedResidentBytes;
  EXPECT_EQ(totalSpilledBytes, pinnedAfterFull);
  const auto allRows = session.loadRows();
  ASSERT_EQ(kRows, allRows.size());
  auto result = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(allRows.data(), kRows, 0, result);
  test::assertEqualVectors(input->childAt(0), result);

  const auto firstReleased = session.releaseLoadedChunks(1);
  EXPECT_GT(firstReleased, 0);
  EXPECT_LT(firstReleased, pinnedAfterFull);
  EXPECT_GT(session.releaseLoadedChunks(), 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadRejectsInvalidAndConsumedRanges) {
  constexpr uint32_t kRowBlockSize = 32 << 10;
  constexpr vector_size_t kRows = 9000;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  storeAll(
      container, makeRowVector({makeFlatVector<int64_t>(kRows, [](auto row) {
        return row;
      })}));

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});

  EXPECT_TRUE(session.loadMutableRowSpans({}).empty());
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);

  const SegmentRowRange emptyRange{segment, 0, 0};
  EXPECT_TRUE(session.loadMutableRowSpans({&emptyRange, 1}).empty());
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);

  const SegmentRowRange emptyWrongSegment{segment + 1, 0, 0};
  EXPECT_THROW(
      session.loadMutableRowSpans({&emptyWrongSegment, 1}), BoltException);

  const SegmentRowRange wrongSegment{segment + 1, 0, 1};
  EXPECT_THROW(session.loadMutableRowSpans({&wrongSegment, 1}), BoltException);

  const SegmentRowRange outOfBounds{segment, kRows, 1};
  EXPECT_THROW(session.loadMutableRowSpans({&outOfBounds, 1}), BoltException);

  const SegmentRowRange overflowRange{
      segment, std::numeric_limits<RowNumber>::max(), 1};
  EXPECT_THROW(session.loadMutableRowSpans({&overflowRange, 1}), BoltException);

  const auto firstChunkRows =
      static_cast<RowNumber>(kRowBlockSize / sizeof(int64_t));
  container.popFrontRows(firstChunkRows);
  const SegmentRowRange consumedRange{segment, 0, 1};
  EXPECT_THROW(session.loadMutableRowSpans({&consumedRange, 1}), BoltException);

  const std::array<SegmentRowRange, 2> mixedRanges{
      SegmentRowRange{segment, firstChunkRows, 1}, consumedRange};
  EXPECT_THROW(session.loadMutableRowSpans(mixedRanges), BoltException);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadSpansChunksRebasesStringsAndDedupesRanges) {
  constexpr uint32_t kRowBlockSize = 1024;
  constexpr uint32_t kHeapBlockSize = 1024;
  constexpr vector_size_t kRows = 128;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize,
      kHeapBlockSize);
  auto ids = makeFlatVector<int64_t>(kRows, [](auto row) { return row * 3; });
  auto strings = makeFlatVector<std::string>(kRows, [](auto row) {
    return fmt::format("mutable-bulk-row-{:04}-{}", row, std::string(48, 'm'));
  });
  storeAll(container, makeRowVector({ids, strings}));

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  const std::array<SegmentRowRange, 3> ranges{
      SegmentRowRange{segment, 0, 80},
      SegmentRowRange{segment, 40, 88},
      SegmentRowRange{segment, 0, 80}};
  auto rows = flattenMutableSpans(session.loadMutableRowSpans(ranges));
  ASSERT_EQ(248, rows.size());

  // Mutate a row in the first slice and verify the overlapping duplicate sees
  // the same address and survives release + reclaim + reload.
  constexpr int64_t kUpdatedFirst = 777777;
  constexpr int64_t kUpdatedLate = 888888;
  EXPECT_EQ(rows[40], rows[80]);
  EXPECT_EQ(rows[0], rows[168]);
  std::memcpy(
      container.layout().valueAddress(rows[40], 0),
      &kUpdatedFirst,
      sizeof(kUpdatedFirst));
  std::memcpy(
      container.layout().valueAddress(rows[160], 0),
      &kUpdatedLate,
      sizeof(kUpdatedLate));

  const auto spillWritesBefore = bufferManager_->stats().spillWriteCount;
  EXPECT_GT(session.releaseLoadedChunks(), 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  ASSERT_GT(bufferManager_->reclaimableBytes(), 0);
  EXPECT_GT(bufferManager_->Reclaim(bufferManager_->reclaimableBytes()), 0);
  EXPECT_GT(bufferManager_->stats().spillWriteCount, spillWritesBefore);

  const SegmentRowRange all{segment, 0, kRows};
  auto reloaded = session.loadRows({&all, 1});
  ASSERT_EQ(kRows, reloaded.size());
  auto actualIds = BaseVector::create(BIGINT(), kRows, pool());
  auto actualStrings = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(reloaded.data(), kRows, 0, actualIds);
  container.extractColumnResident(reloaded.data(), kRows, 1, actualStrings);
  auto* idFlat = actualIds->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, idFlat);
  EXPECT_EQ(kUpdatedFirst, idFlat->valueAt(40));
  EXPECT_EQ(kUpdatedLate, idFlat->valueAt(120));
  EXPECT_EQ(0, idFlat->valueAt(0));
  EXPECT_EQ(127 * 3, idFlat->valueAt(127));
  test::assertEqualVectors(strings, actualStrings);

  const std::array<SegmentRowRange, 2> adjacentRanges{
      SegmentRowRange{segment, 0, 10}, SegmentRowRange{segment, 10, 10}};
  const auto mergedSpans = session.loadMutableRowSpans(adjacentRanges);
  ASSERT_EQ(1u, mergedSpans.size());
  EXPECT_EQ(20u, mergedSpans[0].count);
  EXPECT_EQ(container.layout().rowSize(), mergedSpans[0].stride);

  const auto rowsPerChunk =
      static_cast<RowNumber>(kRowBlockSize / container.layout().rowSize());
  const std::array<SegmentRowRange, 2> crossChunkRanges{
      SegmentRowRange{segment, rowsPerChunk - 5, 5},
      SegmentRowRange{segment, rowsPerChunk, 5}};
  const auto crossSpans = session.loadMutableRowSpans(crossChunkRanges);
  ASSERT_EQ(2u, crossSpans.size());
  EXPECT_EQ(5u, crossSpans[0].count);
  EXPECT_EQ(5u, crossSpans[1].count);
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadKeepsResidentHeapOnPartialSpill) {
  constexpr uint64_t kBlock = 4 << 20;
  const std::vector<std::string> values{
      std::string(3 << 20, 'a'),
      std::string(3 << 20, 'b'),
      std::string(3 << 20, 'c')};
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kBlock,
      kBlock);
  container.appendBatch(makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<std::string>(values),
  }));
  const auto segment = container.finalizeActiveSegmentResident();
  auto session = container.beginBulkReadSegments({&segment, 1});

  // Evict the row block and two of its three heap blocks, leaving one heap
  // block resident and unpinned.
  ASSERT_EQ(4 * kBlock, bufferManager_->reclaimableBytes());
  ASSERT_EQ(3 * kBlock, bufferManager_->Reclaim(3 * kBlock));
  bufferManager_->ReleaseUnusedReservation();
  const auto before = bufferManager_->stats();

  constexpr int64_t kUpdated = 424242;
  const SegmentRowRange range{segment, 0, 3};
  {
    auto pressure = root_->addLeafChild("mutable-bulk-partial-spill-pressure");
    const auto bytes = root_->freeBytes() - 3 * kBlock;
    auto* allocation = pressure->allocate(bytes);
    auto release = folly::makeGuard([&] { pressure->free(allocation, bytes); });

    auto rows = flattenMutableSpans(session.loadMutableRowSpans({&range, 1}));
    ASSERT_EQ(values.size(), rows.size());
    auto actualStrings = BaseVector::create(VARCHAR(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), 1, actualStrings);
    for (size_t i = 0; i < values.size(); ++i) {
      EXPECT_EQ(
          values[i],
          actualStrings->asFlatVector<StringView>()->valueAt(i).str());
    }
    EXPECT_EQ(
        3 * kBlock,
        bufferManager_->stats().spillReadBytes - before.spillReadBytes);
    EXPECT_EQ(before.spillWriteBytes, bufferManager_->stats().spillWriteBytes);
    std::memcpy(
        container.layout().valueAddress(rows[1], 0),
        &kUpdated,
        sizeof(kUpdated));
  }

  const auto spillWritesBefore = bufferManager_->stats().spillWriteCount;
  EXPECT_GT(session.releaseLoadedChunks(), 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_GT(bufferManager_->Reclaim(bufferManager_->reclaimableBytes()), 0);
  EXPECT_GT(bufferManager_->stats().spillWriteCount, spillWritesBefore);

  auto reloaded = session.loadRows({&range, 1});
  auto actualIds = BaseVector::create(BIGINT(), 3, pool());
  container.extractColumnResident(reloaded.data(), 3, 0, actualIds);
  EXPECT_EQ(1, actualIds->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(kUpdated, actualIds->asFlatVector<int64_t>()->valueAt(1));
  EXPECT_EQ(3, actualIds->asFlatVector<int64_t>()->valueAt(2));
}

TEST_F(
    BmRowContainerDiskIoTest,
    MutableBulkRangeLoadMarksAlreadyPinnedChunkDirty) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 64 << 10);
  storeAll(container, makeRowVector({makeFlatVector<int64_t>({10, 20, 30})}));

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  // First pin the segment cleanly via load().
  session.load();
  const auto spillWritesBefore = bufferManager_->stats().spillWriteCount;

  const SegmentRowRange range{segment, 0, 3};
  auto rows = flattenMutableSpans(session.loadMutableRowSpans({&range, 1}));
  ASSERT_EQ(3, rows.size());
  constexpr int64_t kUpdated = 3030;
  std::memcpy(
      container.layout().valueAddress(rows[2], 0), &kUpdated, sizeof(kUpdated));

  EXPECT_GT(session.releaseLoadedChunks(), 0);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  EXPECT_GT(bufferManager_->Reclaim(bufferManager_->reclaimableBytes()), 0);
  EXPECT_GT(bufferManager_->stats().spillWriteCount, spillWritesBefore);

  auto reloaded = session.loadRows({&range, 1});
  auto result = BaseVector::create(BIGINT(), 3, pool());
  container.extractColumnResident(reloaded.data(), 3, 0, result);
  auto* flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(10, flat->valueAt(0));
  EXPECT_EQ(20, flat->valueAt(1));
  EXPECT_EQ(kUpdated, flat->valueAt(2));
}

TEST_F(BmRowContainerTest, MutableBulkRangeLoadPreservesActiveSegmentPins) {
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting, 1024);
  auto input = makeRowVector({makeFlatVector<int64_t>({10, 20, 30})});
  storeAll(container, input);

  const auto segment = container.activeSegmentId();
  const auto pinnedBefore = bufferManager_->stats().pinnedResidentBytes;
  ASSERT_GT(pinnedBefore, 0);

  auto session = container.beginBulkReadSegments({&segment, 1});
  const SegmentRowRange range{segment, 0, 3};
  auto rows = flattenMutableSpans(session.loadMutableRowSpans({&range, 1}));
  ASSERT_EQ(3, rows.size());
  constexpr int64_t kUpdated = 200;
  std::memcpy(
      container.layout().valueAddress(rows[1], 0), &kUpdated, sizeof(kUpdated));

  EXPECT_EQ(0, session.releaseLoadedChunks());
  EXPECT_EQ(pinnedBefore, bufferManager_->stats().pinnedResidentBytes);

  auto result = BaseVector::create(BIGINT(), 3, pool());
  container.extractColumnResident(rows.data(), 3, 0, result);
  auto* flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(10, flat->valueAt(0));
  EXPECT_EQ(kUpdated, flat->valueAt(1));
  EXPECT_EQ(30, flat->valueAt(2));
}

TEST_F(
    BmRowContainerDiskIoTest,
    BulkReadLoadRowSpansReturnsContiguousSpansAndRejectsConsumedChunks) {
  constexpr uint32_t kRowBlockSize = 1024;
  constexpr vector_size_t kRows = 256;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  storeAll(
      container, makeRowVector({makeFlatVector<int64_t>(kRows, [](auto row) {
        return row * 5;
      })}));

  const auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  const auto spans = session.loadRowSpans();
  ASSERT_GT(spans.size(), 1u);
  const auto flatSpans = flattenMutableSpans(spans);
  const auto expectedRows = session.loadRows();
  EXPECT_EQ(expectedRows, flatSpans);

  const auto firstChunkRows = spans.front().count;
  ASSERT_GT(firstChunkRows, 0u);
  EXPECT_GT(session.releaseLoadedChunks(), 0);
  container.popFrontRows(firstChunkRows);
  EXPECT_THROW(session.loadRowSpans(), BoltException);
  EXPECT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
}

TEST_F(
    BmRowContainerDiskIoTest,
    BulkReadLoadRowSpansNewSessionReloadsAfterActiveSegmentSpill) {
  constexpr uint32_t kRowBlockSize = 1024;
  constexpr vector_size_t kRows = 64;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row * 7; })});
  storeAll(container, input);

  const auto segment = container.activeSegmentId();
  auto session = container.beginBulkReadSegments({&segment, 1});
  const auto initialSpans = session.loadRowSpans();
  ASSERT_FALSE(initialSpans.empty());

  const auto spilledSegment = container.spillActiveSegment();
  ASSERT_EQ(segment, spilledSegment);
  EXPECT_EQ(SegmentState::kFinalizedFlushed, container.segmentState(segment));

  auto reloadedSession = container.beginBulkReadSegments({&segment, 1});
  const auto reloadedSpans = reloadedSession.loadRowSpans();
  for (const auto& span : reloadedSpans) {
    ASSERT_NE(nullptr, span.base);
  }
  const auto reloadedRows = flattenMutableSpans(reloadedSpans);
  ASSERT_EQ(kRows, reloadedRows.size());
  auto result = BaseVector::create(BIGINT(), kRows, pool());
  container.extractColumnResident(reloadedRows.data(), kRows, 0, result);
  test::assertEqualVectors(input->childAt(0), result);
}

DEBUG_ONLY_TEST_F(BmRowContainerDiskIoTest, BulkReadLoadDetectsExternalUnpin) {
  constexpr uint32_t kRowBlockSize = 1024;
  constexpr vector_size_t kRows = 64;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockSize);
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row * 7; })});
  storeAll(container, input);

  const auto segment = container.activeSegmentId();
  auto session = container.beginBulkReadSegments({&segment, 1});
  const auto initialSpans = session.loadRowSpans();
  ASSERT_FALSE(initialSpans.empty());

  ASSERT_EQ(segment, container.spillActiveSegment());
  BOLT_ASSERT_RUNTIME_THROW(
      session.loadRowSpans(), "unpinned externally while loaded");
}

} // namespace
} // namespace bytedance::bolt::exec::bm
