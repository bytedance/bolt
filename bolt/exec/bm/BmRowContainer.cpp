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

#include <folly/Likely.h>

#include <cstring>
#include <limits>

namespace bytedance::bolt::exec::bm {
namespace {

std::shared_ptr<memory::MemoryPool> defaultAllocationPool(
    const std::shared_ptr<memory::bm::BufferManager>& bufferManager) {
  BOLT_CHECK_NOT_NULL(bufferManager);
  return bufferManager->defaultAllocationPool();
}

} // namespace

BmRowContainer::BmRowContainer(
    std::vector<TypePtr> types,
    std::vector<bool> nullable,
    uint32_t numKeyColumns,
    std::shared_ptr<memory::bm::BufferManager> bufferManager,
    memory::bm::MemoryTag tag,
    uint32_t rowBlockSize,
    uint32_t heapBlockSize,
    std::shared_ptr<memory::MemoryPool> allocationPool,
    uint64_t chunkHeapTargetBytes,
    bool hasNextRowPointer,
    bool hasProbedFlag,
    bool hasCachedHash)
    : types_(std::move(types)),
      numKeyColumns_(numKeyColumns),
      layout_(
          types_,
          nullable,
          numKeyColumns,
          rowBlockSize,
          {.nextRowPointer = hasNextRowPointer,
           .probedFlag = hasProbedFlag,
           .cachedHash = hasCachedHash}),
      bufferManager_(std::move(bufferManager)),
      allocationPool_(
          allocationPool != nullptr ? std::move(allocationPool)
                                    : defaultAllocationPool(bufferManager_)),
      segments_(
          bufferManager_,
          tag,
          &layout_,
          rowBlockSize,
          heapBlockSize,
          allocationPool_,
          chunkHeapTargetBytes),
      blockLoader_(bufferManager_, &layout_, &segments_),
      rowCopier_(&layout_, &segments_),
      chunkHeapTargetBytes_(chunkHeapTargetBytes) {
  BOLT_CHECK_NOT_NULL(bufferManager_);
  BOLT_CHECK_NOT_NULL(allocationPool_);
}

RowWriteContext BmRowContainer::appendRow(PartitionId partition) {
  auto& segment = segments_.activeSegment(partition);
  auto* row = segments_.newRowInSegment(segment);
  BOLT_DCHECK_NOT_NULL(segment.writeCursor.chunk);
  auto& chunk = *segment.writeCursor.chunk;
  RowWriteContext context(&segment, &chunk, row);
  // Seed the writable heap tail from the chunk's current last heap block so the
  // speculative complex-value store path can append into existing capacity
  // instead of treating every row as if no heap block existed. The block is
  // already recorded for this chunk, so mark it recorded to avoid a redundant
  // recordHeapForChunk() call on the first write.
  if (!chunk.heapBlocks.empty()) {
    auto& heap = chunk.heapBlocks.back();
    context.currentHeap_ = &heap;
    context.recordedHeapBlock_ = heap.id;
  }
  return context;
}

void BmRowContainer::appendResidentRows(
    folly::Range<const char* const*> rows,
    PartitionId partition) {
  if (rows.empty()) {
    return;
  }
  auto& segment = segments_.activeSegment(partition);
  const bool hasNext = layout_.hasNextRowPointer();
  const auto nextOffset = hasNext ? layout_.nextRowPointerOffset() : 0;
  const bool hasProbed = layout_.hasProbedFlag();
  const auto probedByte = hasProbed ? layout_.probedFlagByteOffset() : 0;
  const auto probedClearMask =
      hasProbed ? static_cast<char>(~layout_.probedFlagMask()) : char{0};
  const bool checkHeapTarget =
      chunkHeapTargetBytes_ != 0 && !layout_.variableColumns().empty();
  const bool checkEarlyHeapSeal =
      checkHeapTarget && segments_.earlyHeapSealEnabled();
  const auto& variableColumns = layout_.variableColumns();
  const ChunkData* cachedChunk = nullptr;
  size_t cachedHeapBlocks = 0;
  uint32_t cachedMinRows = std::numeric_limits<uint32_t>::max();
  for (const auto* source : rows) {
    BOLT_CHECK_NOT_NULL(source);
    if (checkEarlyHeapSeal) {
      const auto* chunk = segment.writeCursor.chunk;
      if (chunk != nullptr && !chunk->heapBlocks.empty()) {
        if (FOLLY_UNLIKELY(
                chunk != cachedChunk ||
                chunk->heapBlocks.size() != cachedHeapBlocks)) {
          cachedChunk = chunk;
          cachedHeapBlocks = chunk->heapBlocks.size();
          cachedMinRows = segments_.earlySealMinRows(*chunk);
        }
        if (FOLLY_UNLIKELY(chunk->meta.rowCount > cachedMinRows)) {
          uint64_t rowHeapBytes = 0;
          for (const auto& column : variableColumns) {
            if (layout_.isNull(source, column)) {
              continue;
            }
            StringView value;
            std::memcpy(&value, source + column.offset, sizeof(value));
            if (!value.isInline()) {
              rowHeapBytes += value.size();
            }
          }
          const auto& lastHeap = chunk->heapBlocks.back();
          const uint64_t heapRemaining =
              lastHeap.size > lastHeap.used ? lastHeap.size - lastHeap.used : 0;
          if (FOLLY_UNLIKELY(rowHeapBytes > heapRemaining)) {
            segments_.maybeSealBeforeRowHeapWrite(segment, rowHeapBytes);
          }
        }
      }
    }
    auto* target = rowCopier_.copyRowToSegment(segment, source);
    if (hasNext) {
      char* next = nullptr;
      std::memcpy(target + nextOffset, &next, sizeof(next));
    }
    if (hasProbed) {
      target[probedByte] &= probedClearMask;
    }
    if (FOLLY_UNLIKELY(
            checkHeapTarget && segment.writeCursor.chunk->sealRequested)) {
      segments_.sealChunkAtBatchBoundary(segment);
    }
  }
  segments_.sealChunkAtBatchBoundary(segment);
}

} // namespace bytedance::bolt::exec::bm
