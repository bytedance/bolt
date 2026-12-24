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
