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

#include "bolt/exec/bm/BmRowContainer.h"

#include "bolt/common/base/Exceptions.h"
#include "bolt/exec/bm/BmReadSessionInternal.h"

#include <algorithm>
#include <cstddef>
#include <limits>
#include <unordered_set>
#include <utility>

namespace bytedance::bolt::exec::bm {

BulkReadSession::BulkReadSession(
    BmRowContainer* container,
    std::vector<SegmentId> segments)
    : container_(container),
      segmentOrder_(std::move(segments)),
      segments_(segmentOrder_.begin(), segmentOrder_.end()) {}

void BulkReadSession::load() {
  BOLT_CHECK_NOT_NULL(container_);
  if (loadState_ == LoadState::kFullyLoaded) {
    BOLT_DCHECK_EQ(
        container_->unloadedBytes({segmentOrder_.data(), segmentOrder_.size()}),
        0,
        "BulkReadSession bound segments were unpinned externally while loaded");
    return;
  }
  container_->ensureSegmentsLoaded(
      {segmentOrder_.data(), segmentOrder_.size()});
  loadState_ = LoadState::kFullyLoaded;
}

std::vector<char*> BulkReadSession::loadRows() {
  BOLT_CHECK_NOT_NULL(container_);
  load();
  return container_->loadAllRows({segmentOrder_.data(), segmentOrder_.size()});
}

std::vector<BmRowSpan> BulkReadSession::loadRowSpans() {
  BOLT_CHECK_NOT_NULL(container_);
  size_t totalChunks = 0;
  for (const auto segmentId : segmentOrder_) {
    const auto& segment = container_->segments_.segmentData(segmentId);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      BOLT_CHECK(
          !chunk.consumed,
          "Cannot materialize row span for consumed chunk {} in segment {}",
          chunk.meta.id,
          segmentId);
      if (chunk.meta.rowCount != 0) {
        ++totalChunks;
      }
    }
  }
  load();
  const uint32_t stride = container_->segments_.rowStride();
  std::vector<BmRowSpan> spans;
  spans.reserve(totalChunks);
  for (const auto segmentId : segmentOrder_) {
    const auto& segment = container_->segments_.segmentData(segmentId);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      if (chunk.meta.rowCount == 0) {
        continue;
      }
      BOLT_DCHECK_NOT_NULL(chunk.rowBlock.ptr);
      spans.push_back(BmRowSpan{
          .base = chunk.rowBlock.ptr,
          .count = chunk.meta.rowCount,
          .stride = stride});
    }
  }
  return spans;
}

std::vector<const char*> BulkReadSession::loadRows(
    folly::Range<const SegmentRowRange*> ranges) {
  BOLT_CHECK_NOT_NULL(container_);
  load();

  std::vector<const char*> rows;
  uint64_t numRows = 0;
  for (const auto& range : ranges) {
    numRows += range.count;
  }
  rows.reserve(numRows);

  for (const auto& range : ranges) {
    BOLT_CHECK(
        segments_.count(range.segment) != 0,
        "Range segment {} is not covered by this bulk read session",
        range.segment);
    if (range.count == 0) {
      continue;
    }

    auto& segment = container_->segments_.segmentData(range.segment);
    BOLT_CHECK_LE(
        static_cast<uint64_t>(range.begin) + range.count,
        segment.nextRowNumber,
        "Row range [{}, {}) exceeds segment {} row count {}",
        range.begin,
        range.begin + range.count,
        range.segment,
        segment.nextRowNumber);
    for (RowNumber offset = 0; offset < range.count; ++offset) {
      const auto rowNumber = range.begin + offset;
      const auto& chunk = container_->segments_.chunkForRow(segment, rowNumber);
      BOLT_CHECK(
          !chunk.consumed,
          "Cannot materialize row pointer for consumed chunk {} in segment {}",
          chunk.meta.id,
          range.segment);
      rows.push_back(container_->segments_.rowPointer(
          container_->segments_.rowIdForRowNumber(segment, rowNumber)));
    }
  }
  return rows;
}

std::vector<BmRowSpan> BulkReadSession::loadMutableRowSpans(
    folly::Range<const SegmentRowRange*> ranges) {
  BOLT_CHECK_NOT_NULL(container_);

  uint64_t numRows = 0;
  for (const auto& range : ranges) {
    BOLT_CHECK(
        segments_.count(range.segment) != 0,
        "Range segment {} is not covered by this bulk read session",
        range.segment);
    if (range.count == 0) {
      continue;
    }
    const auto& segment = container_->segments_.segmentData(range.segment);
    const uint64_t rangeEnd = static_cast<uint64_t>(range.begin) + range.count;
    BOLT_CHECK_LE(
        rangeEnd,
        segment.nextRowNumber,
        "Row range [{}, {}) exceeds segment {} row count {}",
        range.begin,
        rangeEnd,
        range.segment,
        segment.nextRowNumber);
    numRows += range.count;
  }
  if (numRows == 0) {
    return {};
  }

  std::vector<ChunkData*> chunks;
  std::unordered_set<uint64_t> seenChunks;
  for (const auto& range : ranges) {
    if (range.count == 0) {
      continue;
    }
    auto& segment = container_->segments_.segmentData(range.segment);
    const uint64_t rangeEnd = static_cast<uint64_t>(range.begin) + range.count;
    for (uint64_t rowNumber = range.begin; rowNumber < rangeEnd;) {
      auto& chunk = container_->segments_.chunkForRow(
          segment, static_cast<RowNumber>(rowNumber));
      BOLT_CHECK(
          !chunk.consumed,
          "Cannot load consumed chunk {} in segment {}",
          chunk.meta.id,
          range.segment);
      const auto key =
          (static_cast<uint64_t>(range.segment) << 32) | chunk.meta.id;
      if (seenChunks.insert(key).second) {
        chunks.push_back(&chunk);
      }
      const uint64_t chunkEnd =
          static_cast<uint64_t>(chunk.meta.firstRowNumber) +
          chunk.meta.rowCount;
      rowNumber = std::min(rangeEnd, chunkEnd);
    }
  }

  if (chunks.size() == 1 &&
      detail::isPartiallySpilled(
          *chunks.front(), *container_->bufferManager_)) {
    // Reserving first can evict the rest of this chunk. Let BatchPin pin the
    // resident blocks before allocating space for the missing ones.
    container_->blockLoader_.loadChunk(*chunks.front());
  } else {
    container_->ensureChunksLoaded({chunks.data(), chunks.size()});
  }
  // Join hash-table build and probe mutate hidden next-row/probed fields in
  // these rows. Mark every touched row block dirty so eviction cannot discard
  // the updates before reload. Variable-width heap blocks remain immutable.
  for (const auto* chunk : chunks) {
    container_->bufferManager_->MarkDirty(chunk->rowBlock.block);
  }
  if (loadState_ == LoadState::kNotLoaded && !chunks.empty()) {
    loadState_ = LoadState::kPartiallyLoaded;
  }

  const uint32_t stride = container_->segments_.rowStride();
  std::vector<BmRowSpan> spans;
  spans.reserve(chunks.size());
  const ChunkData* lastChunk = nullptr;
  for (const auto& range : ranges) {
    if (range.count == 0) {
      continue;
    }
    auto& segment = container_->segments_.segmentData(range.segment);
    const uint64_t rangeEnd = static_cast<uint64_t>(range.begin) + range.count;
    for (uint64_t rowNumber = range.begin; rowNumber < rangeEnd;) {
      auto& chunk = container_->segments_.chunkForRow(
          segment, static_cast<RowNumber>(rowNumber));
      const uint32_t offsetInChunk =
          static_cast<uint32_t>(rowNumber - chunk.meta.firstRowNumber);
      const uint32_t take = static_cast<uint32_t>(std::min<uint64_t>(
          rangeEnd - rowNumber, chunk.meta.rowCount - offsetInChunk));
      BOLT_DCHECK_NOT_NULL(chunk.rowBlock.ptr);
      char* const base =
          chunk.rowBlock.ptr + static_cast<size_t>(offsetInChunk) * stride;
      if (&chunk == lastChunk &&
          spans.back().count <= std::numeric_limits<uint32_t>::max() - take &&
          spans.back().base +
                  static_cast<size_t>(spans.back().count) * stride ==
              base) {
        spans.back().count += take;
      } else {
        spans.push_back(
            BmRowSpan{.base = base, .count = take, .stride = stride});
        lastChunk = &chunk;
      }
      rowNumber += take;
    }
  }
  return spans;
}

uint64_t BulkReadSession::releaseLoadedChunks(uint64_t targetBytes) {
  BOLT_CHECK_NOT_NULL(container_);
  if (loadState_ == LoadState::kNotLoaded || targetBytes == 0) {
    return 0;
  }

  uint64_t released = 0;
  bool hasRemainingPins = false;
  for (const auto segmentId : segmentOrder_) {
    auto& segment = container_->segments_.segmentData(segmentId);
    if (segment.meta.state == SegmentState::kActiveResident) {
      continue;
    }
    for (const auto& chunkPtr : segment.chunks) {
      auto& chunk = *chunkPtr;
      if (chunk.consumed) {
        continue;
      }
      if (released < targetBytes) {
        released += detail::releaseChunkPins(chunk);
      }
      // Check actual handles even when the target exactly covers the last
      // chunk.
      hasRemainingPins =
          hasRemainingPins || detail::chunkHasPinnedBlocks(chunk);
    }
  }
  loadState_ =
      hasRemainingPins ? LoadState::kPartiallyLoaded : LoadState::kNotLoaded;
  return released;
}

} // namespace bytedance::bolt::exec::bm
