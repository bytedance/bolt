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

#include "bolt/common/base/BitUtil.h"
#include "bolt/common/base/Exceptions.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/exec/Driver.h"
#include "bolt/exec/Task.h"

#include <limits>

namespace bytedance::bolt::exec::bm {
namespace {

bool isPinnedLoaded(const BlockRef& block) {
  return block.handle.valid();
}

uint64_t unloadedBytesForChunk(const ChunkData& chunk) {
  if (chunk.consumed) {
    return 0;
  }
  uint64_t bytes = isPinnedLoaded(chunk.rowBlock) ? 0 : chunk.rowBlock.size;
  for (const auto& block : chunk.heapBlocks) {
    if (!isPinnedLoaded(block)) {
      bytes += block.size;
    }
  }
  return bytes;
}

uint64_t spilledBytesForChunk(
    const ChunkData& chunk,
    const memory::bm::BufferManager& bufferManager) {
  if (chunk.consumed) {
    return 0;
  }
  uint64_t bytes = (!isPinnedLoaded(chunk.rowBlock) &&
                    bufferManager.IsSpilled(chunk.rowBlock.block))
      ? chunk.rowBlock.size
      : 0;
  for (const auto& block : chunk.heapBlocks) {
    if (!isPinnedLoaded(block) && bufferManager.IsSpilled(block.block)) {
      bytes += block.size;
    }
  }
  return bytes;
}

bool probeAdmissionHeadroom(
    memory::MemoryPool& allocationPool,
    uint64_t requestedBytes) {
  if (requestedBytes == 0) {
    return true;
  }
  // Fast path: when the task root already has enough free capacity (rounded up
  // to the 8 MiB top-tier reservation quantum), avoid acquiring the
  // executor-wide ExecutionMemoryPool lock in
  // maybeScopedDisableMemoryExpansion() and the maybeReserve()/release() round
  // trip. Unlimited roots (capacity == kMaxMemory) report freeBytes() == 0 and
  // fall back to the guarded slow path.
  constexpr uint64_t kProbeGrowthQuantum = 8ULL << 20;
  if (requestedBytes <=
          std::numeric_limits<uint64_t>::max() - kProbeGrowthQuantum &&
      !allocationPool.aborted() &&
      allocationPool.freeBytes() >=
          bits::roundUp(requestedBytes, kProbeGrowthQuantum)) {
    return true;
  }
  // Disable new task quota borrowing for this admission probe only.
  const auto* context = exec::driverThreadContext();
  const auto* driverCtx = context != nullptr ? context->driverCtx() : nullptr;
  const auto guard = driverCtx != nullptr
      ? driverCtx->task->maybeScopedDisableMemoryExpansion()
      : std::nullopt;
  const auto reserved = allocationPool.maybeReserve(requestedBytes);
  allocationPool.release();
  return reserved;
}

} // namespace

uint64_t BmRowContainer::unloadedBytes(
    folly::Range<const SegmentId*> segments) const {
  uint64_t bytes = 0;
  for (auto segmentId : segments) {
    const auto& segment = segments_.segmentData(segmentId);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      bytes += unloadedBytesForChunk(chunk);
    }
  }
  return bytes;
}

bool BmRowContainer::canBulkRead(
    folly::Range<const SegmentId*> segments,
    size_t admissionMultiplier) const {
  validateSegments(segments);
  BOLT_CHECK_GT(admissionMultiplier, 0);
  const auto bytes = unloadedBytes(segments);
  if (bytes == 0) {
    return true;
  }
  const auto maxBulkReadBytes =
      std::numeric_limits<size_t>::max() / admissionMultiplier;
  if (bytes > maxBulkReadBytes) {
    return false;
  }
  return probeAdmissionHeadroom(*allocationPool_, bytes * admissionMultiplier);
}

bool BmRowContainer::canKeepActiveSegmentResident(PartitionId partition) const {
  const auto [liveChunks, totalBytes] =
      segments_.activeSegmentLiveChunksAndBytes(partition);
  if (liveChunks <= 1) {
    return true;
  }
  return probeAdmissionHeadroom(*allocationPool_, totalBytes);
}

void BmRowContainer::ensureSegmentsLoaded(
    folly::Range<const SegmentId*> segments) {
  validateSegments(segments);

  const auto bytes = unloadedBytes(segments);
  const bool reserved = bytes == 0 || allocationPool_->maybeReserve(bytes);
  if (!reserved) {
    BOLT_MEM_POOL_CAP_EXCEEDED(
        fmt::format("Cannot load {} bytes into BM RowContainer", bytes));
  }

  try {
    blockLoader_.loadSegments(segments);
    allocationPool_->release();
  } catch (const std::exception&) {
    allocationPool_->release();
    throw;
  }
}

void BmRowContainer::ensureChunksLoaded(
    folly::Range<ChunkData* const*> chunks) {
  uint64_t bytes = 0;
  for (auto* chunk : chunks) {
    BOLT_CHECK_NOT_NULL(chunk);
    bytes += spilledBytesForChunk(*chunk, *bufferManager_);
  }

  const bool reserved = bytes == 0 || allocationPool_->maybeReserve(bytes);
  if (!reserved) {
    BOLT_MEM_POOL_CAP_EXCEEDED(
        fmt::format("Cannot load {} bytes into BM RowContainer", bytes));
  }

  try {
    blockLoader_.loadChunks(chunks);
    allocationPool_->release();
  } catch (const std::exception&) {
    allocationPool_->release();
    throw;
  }
}

void BmRowContainer::ensureChunkLoaded(ChunkData& chunk) {
  ChunkData* chunkPtr = &chunk;
  ensureChunksLoaded({&chunkPtr, 1});
}

std::vector<char*> BmRowContainer::loadAllRows(
    folly::Range<const SegmentId*> segments) {
  ensureSegmentsLoaded(segments);

  std::vector<char*> rows;
  for (auto segment : segments) {
    segments_.appendRowPointersForSegment(segments_.segmentData(segment), rows);
  }
  return rows;
}

std::vector<RowId> BmRowContainer::listRowIdsForSegments(
    folly::Range<const SegmentId*> segments) const {
  validateSegments(segments);
  std::vector<RowId> rowIds;
  for (auto segment : segments) {
    segments_.appendRowIdsForSegment(segments_.segmentData(segment), rowIds);
  }
  return rowIds;
}

BulkReadSession BmRowContainer::beginBulkReadSegments(
    folly::Range<const SegmentId*> segments) {
  std::vector<SegmentId> segmentIds(segments.begin(), segments.end());
  validateSegments({segmentIds.data(), segmentIds.size()});
  return BulkReadSession(this, std::move(segmentIds));
}

ReadOnlyWindowReadSession BmRowContainer::beginReadOnlyWindowReadSegments(
    folly::Range<const SegmentId*> segments) {
  std::vector<SegmentId> segmentIds(segments.begin(), segments.end());
  validateSegments({segmentIds.data(), segmentIds.size()});
  return ReadOnlyWindowReadSession(this, std::move(segmentIds));
}

} // namespace bytedance::bolt::exec::bm
