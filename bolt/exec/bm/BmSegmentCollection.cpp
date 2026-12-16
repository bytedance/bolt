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
#include <cstring>
#include <span>
#include <utility>

namespace bytedance::bolt::exec::bm {
namespace {

std::shared_ptr<memory::MemoryPool> defaultAllocationPool(
    const std::shared_ptr<memory::bm::BufferManager>& bufferManager) {
  BOLT_CHECK_NOT_NULL(bufferManager);
  return bufferManager->defaultAllocationPool();
}

void zeroUnusedHeapTail(BlockRef& block) {
  BOLT_DCHECK_LE(block.used, block.size);
  if (block.ptr != nullptr && block.used < block.size) {
    std::memset(block.ptr + block.used, 0, block.size - block.used);
  }
}

void zeroUnusedHeapTail(ChunkData& chunk) {
  for (auto& block : chunk.heapBlocks) {
    zeroUnusedHeapTail(block);
  }
}

void checkPartition(PartitionId partition) {
  BOLT_CHECK_LT(
      partition,
      kMaxPartitions,
      "BmRowContainer partition {} exceeds max partition count {}",
      partition,
      kMaxPartitions);
}

} // namespace

void ChunkRowDirectory::rebuild(
    const std::vector<std::unique_ptr<ChunkData>>& chunks) {
  entries_.clear();
  if (chunks.empty()) {
    return;
  }
  BOLT_CHECK_EQ(chunks.front()->meta.firstRowNumber, 0);
  entries_.reserve(
      (static_cast<size_t>(chunks.back()->meta.firstRowNumber) >> 6) + 1);
  for (const auto& chunk : chunks) {
    appendChunkStart(chunk->meta);
  }
}

void ChunkRowDirectory::appendChunkStart(const DataChunkMeta& chunk) {
  // Each directory entry covers 64 row numbers: divide by 64 to find the
  // entry, and take the remainder for the bit position within that entry.
  // For example, row 67 belongs to entry 1 (rows 64..127), at bit 3.
  const auto group = static_cast<size_t>(chunk.firstRowNumber >> 6);
  const auto offset = static_cast<uint32_t>(chunk.firstRowNumber & 63);
  BOLT_CHECK_LE(
      chunk.id, static_cast<ChunkId>(std::numeric_limits<ChunkId>::max() - 1));
  const auto precedingChunk = chunk.id == 0 ? 0 : chunk.id - 1;
  while (entries_.size() <= group) {
    entries_.push_back({.chunkStartMask = 0, .baseChunk = precedingChunk});
  }
  auto& entry = entries_[group];
  if (offset == 0) {
    entry.baseChunk = chunk.id;
  } else {
    entry.chunkStartMask |= uint64_t{1} << offset;
  }
}

BmSegmentCollection::BmSegmentCollection(
    std::shared_ptr<memory::bm::BufferManager> bufferManager,
    memory::bm::MemoryTag tag,
    const BmRowLayout* layout,
    uint32_t rowBlockSize,
    uint32_t heapBlockSize,
    std::shared_ptr<memory::MemoryPool> allocationPool,
    uint64_t chunkHeapTargetBytes)
    : bufferManager_(std::move(bufferManager)),
      allocationPool_(
          allocationPool != nullptr ? std::move(allocationPool)
                                    : defaultAllocationPool(bufferManager_)),
      tag_(tag),
      layout_(layout),
      rowBlockSize_(rowBlockSize),
      heapBlockSize_(heapBlockSize),
      chunkHeapTargetBytes_(chunkHeapTargetBytes),
      activeSegments_(kMaxPartitions, kNoSegment),
      partitionSegments_(kMaxPartitions) {
  BOLT_CHECK_NOT_NULL(bufferManager_);
  BOLT_CHECK_NOT_NULL(allocationPool_);
  BOLT_CHECK_NOT_NULL(layout_);
  rowStride_ = layout_->rowSize();
  BOLT_CHECK_GT(rowStride_, 0);
  rowsPerChunk_ = rowBlockSize_ / rowStride_;
  BOLT_CHECK_GT(rowsPerChunk_, 0);
}

SegmentId BmSegmentCollection::spillActiveSegment() {
  return spillActivePartitionSegment(kDefaultPartition);
}

SegmentId BmSegmentCollection::spillActivePartitionSegment(
    PartitionId partition) {
  return finalizeAndFlush(partition);
}

void BmSegmentCollection::releaseSegment(SegmentId segment) {
  if (segment >= segments_.size() || segments_[segment] == nullptr) {
    return;
  }
  auto& data = *segments_[segment];
  if (data.meta.partitionId.has_value()) {
    const auto partition = *data.meta.partitionId;
    checkPartition(partition);
    if (activeSegments_[partition] == segment) {
      activeSegments_[partition] = kNoSegment;
    }
    auto& segments = partitionSegments_[partition];
    segments.erase(
        std::remove(segments.begin(), segments.end(), segment), segments.end());
  }
  segments_[segment].reset();
}

void BmSegmentCollection::releaseSegments(
    folly::Range<const SegmentId*> segments) {
  for (auto segment : segments) {
    releaseSegment(segment);
  }
}

SegmentState BmSegmentCollection::segmentState(SegmentId segment) const {
  return segmentData(segment).meta.state;
}

const std::vector<SegmentId>& BmSegmentCollection::segmentsForPartition(
    PartitionId partition) const {
  checkPartition(partition);
  return partitionSegments_[partition];
}

std::vector<SegmentId> BmSegmentCollection::allSegmentIds() const {
  std::vector<SegmentId> ids;
  ids.reserve(segments_.size());
  for (SegmentId id = 1; id < segments_.size(); ++id) {
    if (segments_[id] != nullptr) {
      ids.push_back(id);
    }
  }
  return ids;
}

int64_t BmSegmentCollection::numRows() const {
  int64_t rows = 0;
  for (const auto& segment : segments_) {
    if (segment != nullptr) {
      rows += segment->meta.numRows;
    }
  }
  return rows;
}

SegmentId BmSegmentCollection::activeSegmentId(PartitionId partition) const {
  checkPartition(partition);
  return activeSegments_[partition];
}

RowNumber BmSegmentCollection::activeSegmentNextRowNumber(
    PartitionId partition) const {
  checkPartition(partition);
  const auto id = activeSegments_[partition];
  if (id == kNoSegment) {
    return 0;
  }
  return segmentData(id).nextRowNumber;
}

SegmentData& BmSegmentCollection::activeSegment(PartitionId partition) {
  checkPartition(partition);
  auto id = activeSegments_[partition];
  if (id != kNoSegment) {
    return segmentData(id);
  }

  auto& segment = createSegment(partition);
  activeSegments_[partition] = segment.meta.id;
  return segment;
}

SegmentData& BmSegmentCollection::createSegment(
    std::optional<PartitionId> partition) {
  auto segment = std::make_unique<SegmentData>();
  segment->meta.id = nextSegmentId_++;
  segment->meta.state = SegmentState::kActiveResident;
  segment->meta.partitionId = std::move(partition);
  segment->meta.firstGlobalRow = nextGlobalRow_;
  const auto id = segment->meta.id;
  if (segments_.size() <= id) {
    segments_.resize(id + 1);
  }
  segments_[id] = std::move(segment);
  return *segments_[id];
}

SegmentId BmSegmentCollection::finalizeAndFlush(PartitionId partition) {
  checkPartition(partition);
  auto active = activeSegments_[partition];
  BOLT_CHECK_NE(active, kNoSegment);
  auto& segment = segmentData(active);
  const auto id = finalizeAndFlushSegment(segment);
  partitionSegments_[partition].push_back(id);
  activeSegments_[partition] = kNoSegment;
  return id;
}

SegmentId BmSegmentCollection::finalizeActiveResident(PartitionId partition) {
  checkPartition(partition);
  auto active = activeSegments_[partition];
  BOLT_CHECK_NE(active, kNoSegment);
  auto& segment = segmentData(active);
  const auto id = finalizeResidentSegment(segment);
  partitionSegments_[partition].push_back(id);
  activeSegments_[partition] = kNoSegment;
  return id;
}

SegmentId BmSegmentCollection::finalizeResidentSegment(
    SegmentData& segment,
    std::vector<std::shared_ptr<memory::bm::BlockHandle>>* blocks) {
  BOLT_DCHECK(segment.meta.state == SegmentState::kActiveResident);
  segment.meta.state = SegmentState::kFinalizedResident;
  segment.writeCursor = {};

  // Queue tail chunks first for FIFO eviction; keep original order when
  // collecting blocks for an explicit spill.
  const auto count = segment.chunks.size();
  for (size_t i = 0; i < count; ++i) {
    auto& chunk = *segment.chunks[blocks ? i : count - 1 - i];
    if (chunk.consumed) {
      continue;
    }
    if (blocks != nullptr) {
      blocks->reserve(blocks->size() + 1 + chunk.heapBlocks.size());
      blocks->push_back(chunk.rowBlock.block);
    }
    zeroUnusedHeapTail(chunk);
    bufferManager_->SetBlockDescriptor(
        chunk.rowBlock.block,
        layout().makeBlockDescriptor(chunk.meta.rowCount));
    chunk.rowBlock.handle = memory::bm::BufferHandle{};
    chunk.rowBlock.ptr = nullptr;
    for (auto& block : chunk.heapBlocks) {
      block.handle = memory::bm::BufferHandle{};
      block.ptr = nullptr;
      if (blocks != nullptr) {
        blocks->push_back(block.block);
      }
    }
  }
  return segment.meta.id;
}

SegmentId BmSegmentCollection::finalizeAndFlushSegment(SegmentData& segment) {
  std::vector<std::shared_ptr<memory::bm::BlockHandle>> blocks;
  finalizeResidentSegment(segment, &blocks);
  if (!blocks.empty()) {
    bufferManager_->SpillBlocks(
        std::span<const std::shared_ptr<memory::bm::BlockHandle>>(
            blocks.data(), blocks.size()));
  }
  segment.meta.state = SegmentState::kFinalizedFlushed;
  return segment.meta.id;
}

SegmentData& BmSegmentCollection::segmentData(SegmentId segment) {
  BOLT_CHECK(
      segment < segments_.size() && segments_[segment] != nullptr,
      "Unknown segment {}",
      segment);
  return *segments_[segment];
}

const SegmentData& BmSegmentCollection::segmentData(SegmentId segment) const {
  BOLT_CHECK(
      segment < segments_.size() && segments_[segment] != nullptr,
      "Unknown segment {}",
      segment);
  return *segments_[segment];
}

} // namespace bytedance::bolt::exec::bm
