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

#include "bolt/exec/bm/BmSegmentCollection.h"

#include "bolt/common/base/Exceptions.h"

#include <algorithm>
#include <limits>

namespace bytedance::bolt::exec::bm {
uint32_t BmSegmentCollection::earlySealMinRows(const ChunkData& chunk) const {
  if (!earlyHeapSealEnabled() || chunk.heapBlocks.empty()) {
    return std::numeric_limits<uint32_t>::max();
  }
  const uint64_t currentPhysicalBytes =
      static_cast<uint64_t>(rowBlockSize_) + chunk.heapAllocatedBytes;
  const uint64_t nextPhysicalBytes = currentPhysicalBytes + heapBlockSize_;
  const auto threshold =
      (static_cast<unsigned __int128>(rowsPerChunk_) * currentPhysicalBytes) /
      static_cast<unsigned __int128>(nextPhysicalBytes);
  return static_cast<uint32_t>(std::min<unsigned __int128>(
      threshold, std::numeric_limits<uint32_t>::max()));
}

std::optional<vector_size_t> BmSegmentCollection::heapBoundaryFitRows(
    const ChunkData& chunk,
    vector_size_t maxRows) const {
  if (!earlyHeapSealEnabled() || chunk.meta.rowCount == 0 ||
      chunk.heapBlocks.empty() || maxRows <= 0 ||
      chunk.meta.rowCount <= earlySealMinRows(chunk)) {
    return std::nullopt;
  }

  uint64_t chunkHeapUsed = 0;
  for (const auto& block : chunk.heapBlocks) {
    chunkHeapUsed += block.used;
  }
  if (chunkHeapUsed == 0) {
    return std::nullopt;
  }

  const auto& lastHeap = chunk.heapBlocks.back();
  const uint64_t heapRemaining =
      lastHeap.size > lastHeap.used ? lastHeap.size - lastHeap.used : 0;
  const uint64_t avgHeapPerRow =
      (chunkHeapUsed + chunk.meta.rowCount - 1) / chunk.meta.rowCount;
  // Add 12.5% headroom (at least 1 byte) over the observed chunk mean so
  // variable-length rows in the final slice rarely spill into one extra
  // mostly-empty heap block.
  const uint64_t safeHeapPerRow =
      avgHeapPerRow + std::max<uint64_t>(1, avgHeapPerRow >> 3);
  const uint64_t fitRows = heapRemaining / safeHeapPerRow;
  if (fitRows >= static_cast<uint64_t>(maxRows)) {
    return std::nullopt;
  }
  return static_cast<vector_size_t>(fitRows);
}

void BmSegmentCollection::maybeSealBeforeRowHeapWrite(
    SegmentData& segment,
    uint64_t rowHeapBytes) {
  auto& cursor = segment.writeCursor;
  if (!earlyHeapSealEnabled() || cursor.chunk == nullptr ||
      cursor.nextRow == cursor.rowBlockEnd) {
    return;
  }
  const auto& chunk = *cursor.chunk;
  if (chunk.meta.rowCount == 0 || chunk.heapBlocks.empty()) {
    return;
  }
  const auto& lastHeap = chunk.heapBlocks.back();
  const uint64_t heapRemaining =
      lastHeap.size > lastHeap.used ? lastHeap.size - lastHeap.used : 0;
  if (rowHeapBytes <= heapRemaining) {
    return;
  }
  if (chunk.meta.rowCount > earlySealMinRows(chunk)) {
    cursor = {};
  }
}

void BmSegmentCollection::reserveRowsInBatch(
    SegmentData& segment,
    vector_size_t sourceBegin,
    vector_size_t count,
    std::vector<BatchAppendRange>& ranges,
    std::vector<char*>* rows) {
  BOLT_DCHECK(segment.meta.state == SegmentState::kActiveResident);
  auto remaining = count;
  auto currentSource = sourceBegin;
  while (remaining > 0) {
    const auto range =
        reserveRowsInCurrentChunk(segment, currentSource, remaining, rows);
    ranges.push_back(range);
    remaining -= range.rowCount;
    currentSource += range.rowCount;
  }
}

BatchAppendRange BmSegmentCollection::reserveRowsInCurrentChunk(
    SegmentData& segment,
    vector_size_t sourceBegin,
    vector_size_t count,
    std::vector<char*>* rows) {
  BOLT_DCHECK(segment.meta.state == SegmentState::kActiveResident);
  BOLT_DCHECK_GT(count, 0);
  auto& cursor = segment.writeCursor;
  if (FOLLY_UNLIKELY(
          cursor.chunk == nullptr || cursor.nextRow == cursor.rowBlockEnd)) {
    ensureWritableChunk(segment);
  }

  BOLT_DCHECK_NOT_NULL(cursor.chunk);
  auto* chunkPtr = cursor.chunk;
  auto availableRows = static_cast<vector_size_t>(
      (cursor.rowBlockEnd - cursor.nextRow) / rowStride_);
  BOLT_DCHECK_GT(availableRows, 0);
  auto rowsToAppend = std::min(count, availableRows);
  bool sealAfterRange = false;
  if (const auto fitRows = heapBoundaryFitRows(*chunkPtr, rowsToAppend);
      fitRows.has_value()) {
    if (*fitRows == 0) {
      cursor = {};
      ensureWritableChunk(segment);
      chunkPtr = cursor.chunk;
      availableRows = static_cast<vector_size_t>(
          (cursor.rowBlockEnd - cursor.nextRow) / rowStride_);
      BOLT_DCHECK_GT(availableRows, 0);
      rowsToAppend = std::min(count, availableRows);
    } else {
      rowsToAppend = *fitRows;
      sealAfterRange = true;
    }
  }

  auto& chunk = *chunkPtr;
  auto& rowBlock = chunk.rowBlock;
  auto* const rowBegin = cursor.nextRow;
  layout().initializeNullsRange(rowBegin, rowsToAppend, rowStride_);

  if (rows != nullptr) {
    auto* row = rowBegin;
    for (vector_size_t i = 0; i < rowsToAppend; ++i) {
      rows->push_back(row);
      row += rowStride_;
    }
  }

  const auto bytes = static_cast<uint32_t>(rowsToAppend * rowStride_);
  cursor.nextRow += bytes;
  rowBlock.used += bytes;
  BOLT_DCHECK_LE(rowBlock.used, rowBlock.size);
  chunk.meta.rowCount += rowsToAppend;
  segment.nextRowNumber += rowsToAppend;
  segment.meta.numRows += rowsToAppend;
  nextGlobalRow_ += rowsToAppend;
  if (sealAfterRange) {
    cursor = {};
  }
  return BatchAppendRange{&chunk, rowBegin, sourceBegin, rowsToAppend};
}

void BmSegmentCollection::sealChunkAtBatchBoundary(SegmentData& segment) {
  auto& cursor = segment.writeCursor;
  if (cursor.chunk != nullptr &&
      (cursor.chunk->sealRequested || cursor.nextRow == cursor.rowBlockEnd)) {
    if (cursor.nextRow != cursor.rowBlockEnd) {
      ++heapTargetSealedChunks_;
    }
    // Let popFrontRows release this chunk as soon as its rows are consumed.
    cursor = {};
  }
}

} // namespace bytedance::bolt::exec::bm
