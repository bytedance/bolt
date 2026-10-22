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

#include "bolt/common/base/CheckedArithmetic.h"

#include <unordered_set>

namespace bytedance::bolt::exec::bm {

void BmSegmentCollection::releaseChunkBlocks(ChunkData& chunk) {
  if (chunk.consumed) {
    return;
  }
  chunk.rowBlock.handle = memory::bm::BufferHandle{};
  chunk.rowBlock.ptr = nullptr;
  chunk.rowBlock.block.reset();
  for (auto& block : chunk.heapBlocks) {
    block.handle = memory::bm::BufferHandle{};
    block.ptr = nullptr;
    block.block.reset();
  }
  chunk.heapBlocks.clear();
  chunk.heapBases.clear();
  chunk.heapAllocatedBytes = 0;
  chunk.consumed = true;
}

void BmSegmentCollection::popFrontRows(uint64_t rowCount) {
  if (rowCount == 0) {
    return;
  }
  BOLT_CHECK_LE(
      rowCount,
      nextGlobalRow_ - frontRowsPopped_,
      "Cannot pop {} rows from BM RowContainer with only {} rows remaining",
      rowCount,
      nextGlobalRow_ - frontRowsPopped_);
  frontRowsPopped_ += rowCount;

  for (const auto& segmentPtr : segments_) {
    if (segmentPtr == nullptr) {
      continue;
    }
    auto& segment = *segmentPtr;
    for (const auto& chunkPtr : segment.chunks) {
      auto& chunk = *chunkPtr;
      if (chunk.consumed) {
        continue;
      }
      // popFrontRows() is a FIFO operation for a single physical BM partition,
      // as used by streaming Window. Logical Window partitions are contiguous
      // ranges in that one append stream, so segment-local row numbers map to
      // consecutive global ordinals. This calculation is not valid for
      // interleaved physical BM partitions; those callers release by segment.
      const auto chunkBegin =
          segment.meta.firstGlobalRow + chunk.meta.firstRowNumber;
      const auto chunkEnd = chunkBegin + chunk.meta.rowCount;
      if (chunkEnd > frontRowsPopped_) {
        return;
      }
      if (segment.meta.state == SegmentState::kActiveResident &&
          segment.writeCursor.chunk == &chunk) {
        return;
      }
      releaseChunkBlocks(chunk);
    }
  }
}

uint64_t BmSegmentCollection::segmentBytes(const SegmentData& segment) const {
  uint64_t bytes = 0;
  for (const auto& chunkPtr : segment.chunks) {
    const auto& chunk = *chunkPtr;
    if (chunk.consumed) {
      continue;
    }
    bytes += chunk.rowBlock.size;
    for (const auto& block : chunk.heapBlocks) {
      bytes += block.size;
    }
  }
  return bytes;
}

std::pair<uint64_t, uint64_t>
BmSegmentCollection::activeSegmentLiveChunksAndBytes(
    PartitionId partition) const {
  const auto active = activeSegmentId(partition);
  if (active == kNoSegment) {
    return {0, 0};
  }
  const auto& segment = segmentData(active);
  uint64_t liveChunks = 0;
  uint64_t totalBytes = 0;
  // Active segments release consumed chunks strictly FIFO from the front via
  // popFrontRows(), so live chunks form a contiguous suffix at the back.
  for (auto it = segment.chunks.rbegin(); it != segment.chunks.rend(); ++it) {
    const auto& chunk = **it;
    if (chunk.consumed) {
      break;
    }
    ++liveChunks;
    totalBytes += chunk.rowBlock.size + chunk.heapAllocatedBytes;
  }
  return {liveChunks, totalBytes};
}

uint64_t BmSegmentCollection::logicalUsedBytes(
    folly::Range<const SegmentId*> segments) const {
  uint64_t bytes = 0;
  for (const auto segmentId : segments) {
    const auto& segment = segmentData(segmentId);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      if (chunk.consumed) {
        continue;
      }
      bytes = checkedPlus<uint64_t>(
          bytes, chunk.rowBlock.used, "BM segment row logical used bytes");
      for (const auto& block : chunk.heapBlocks) {
        bytes = checkedPlus<uint64_t>(
            bytes, block.used, "BM segment heap logical used bytes");
      }
    }
  }
  return bytes;
}

uint64_t BmSegmentCollection::activePinnedBlockCapacityBytes(
    folly::Range<const PartitionId*> partitions) const {
  uint64_t bytes = 0;
  std::unordered_set<const memory::bm::BlockHandle*> counted;
  const auto countBlock = [&](const BlockRef& block) {
    if (!block.handle.valid() || block.block == nullptr ||
        !counted.insert(block.block.get()).second) {
      return;
    }
    bytes = checkedPlus<uint64_t>(
        bytes, block.size, "BM active pinned block capacity bytes");
  };
  for (const auto partition : partitions) {
    const auto id = activeSegmentId(partition);
    if (id == kNoSegment) {
      continue;
    }
    const auto& segment = segmentData(id);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      if (chunk.consumed) {
        continue;
      }
      countBlock(chunk.rowBlock);
      for (const auto& heapBlock : chunk.heapBlocks) {
        countBlock(heapBlock);
      }
    }
  }
  return bytes;
}

std::vector<ChunkInfo> BmSegmentCollection::chunkInfos(
    folly::Range<const SegmentId*> segments) const {
  std::vector<ChunkInfo> result;
  for (const auto segmentId : segments) {
    const auto& segment = segmentData(segmentId);
    for (const auto& chunkPtr : segment.chunks) {
      const auto& chunk = *chunkPtr;
      if (chunk.consumed) {
        continue;
      }
      uint64_t heapUsedBytes = 0;
      uint64_t capacityBytes = chunk.rowBlock.size;
      for (const auto& block : chunk.heapBlocks) {
        heapUsedBytes = checkedPlus<uint64_t>(
            heapUsedBytes, block.used, "BM chunk heap used bytes");
        capacityBytes = checkedPlus<uint64_t>(
            capacityBytes, block.size, "BM chunk capacity bytes");
      }
      result.push_back(ChunkInfo{
          .rows =
              SegmentRowRange{
                  segmentId, chunk.meta.firstRowNumber, chunk.meta.rowCount},
          .heapUsedBytes = heapUsedBytes,
          .capacityBytes = capacityBytes});
    }
  }
  return result;
}

} // namespace bytedance::bolt::exec::bm
