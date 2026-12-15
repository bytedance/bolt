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

#include <algorithm>
#include <utility>

namespace bytedance::bolt::exec::bm {

namespace {

uint64_t chunkKey(SegmentId segment, ChunkId chunk) {
  return (static_cast<uint64_t>(segment) << 32) | chunk;
}

bool chunkHasPinnedBlocks(const ChunkData& chunkData) {
  if (chunkData.rowBlock.handle.valid()) {
    return true;
  }
  for (const auto& block : chunkData.heapBlocks) {
    if (block.handle.valid()) {
      return true;
    }
  }
  return false;
}

bool chunkIsSpilled(
    const ChunkData& chunk,
    const memory::bm::BufferManager& bufferManager) {
  if (!bufferManager.IsSpilled(chunk.rowBlock.block)) {
    return false;
  }
  for (const auto& block : chunk.heapBlocks) {
    if (!bufferManager.IsSpilled(block.block)) {
      return false;
    }
  }
  return true;
}

bool isPartiallySpilled(
    const ChunkData& chunk,
    const memory::bm::BufferManager& bufferManager) {
  const bool rowSpilled = bufferManager.IsSpilled(chunk.rowBlock.block);
  return std::any_of(
      chunk.heapBlocks.begin(), chunk.heapBlocks.end(), [&](const auto& heap) {
        return bufferManager.IsSpilled(heap.block) != rowSpilled;
      });
}

uint64_t releaseLoadedBlock(BlockRef& block) {
  if (!block.handle.valid()) {
    return 0;
  }

  const auto bytes = block.size;
  block.handle = memory::bm::BufferHandle{};
  block.ptr = nullptr;
  return bytes;
}

uint64_t releaseLoadedChunk(ChunkData& chunkData) {
  uint64_t bytes = releaseLoadedBlock(chunkData.rowBlock);
  for (auto& block : chunkData.heapBlocks) {
    bytes += releaseLoadedBlock(block);
  }
  return bytes;
}

} // namespace

ScopedLoadedRows::~ScopedLoadedRows() {
  reset();
}

ScopedLoadedRows::ScopedLoadedRows(ScopedLoadedRows&& other) noexcept
    : session_(std::exchange(other.session_, nullptr)),
      rows_(std::move(other.rows_)),
      chunkKeys_(std::move(other.chunkKeys_)) {
  other.rows_.clear();
  other.chunkKeys_.clear();
}

ScopedLoadedRows& ScopedLoadedRows::operator=(
    ScopedLoadedRows&& other) noexcept {
  if (this != &other) {
    reset();
    session_ = std::exchange(other.session_, nullptr);
    rows_ = std::move(other.rows_);
    chunkKeys_ = std::move(other.chunkKeys_);
    other.rows_.clear();
    other.chunkKeys_.clear();
  }
  return *this;
}

ScopedLoadedRows ScopedLoadedRows::borrowed(std::vector<const char*> rows) {
  ScopedLoadedRows result;
  result.rows_ = std::move(rows);
  return result;
}

void ScopedLoadedRows::reset() noexcept {
  if (session_ != nullptr) {
    session_->releaseRowLeases(chunkKeys_);
    session_ = nullptr;
  }
  rows_.clear();
  chunkKeys_.clear();
}

ReadOnlyWindowReadSession::~ReadOnlyWindowReadSession() {
  CHECK(activeLeases_.empty())
      << "Scoped batches must outlive neither session nor container";
}

ReadOnlyWindowReadSession::ReadOnlyWindowReadSession(
    ReadOnlyWindowReadSession&& other) noexcept {
  *this = std::move(other);
}

ReadOnlyWindowReadSession& ReadOnlyWindowReadSession::operator=(
    ReadOnlyWindowReadSession&& other) noexcept {
  if (this != &other) {
    CHECK(activeLeases_.empty());
    CHECK(other.activeLeases_.empty());
    container_ = std::exchange(other.container_, nullptr);
    segmentOrder_ = std::move(other.segmentOrder_);
    segments_ = std::move(other.segments_);
    loadedChunks_ = std::move(other.loadedChunks_);
    loadedChunkKeys_ = std::move(other.loadedChunkKeys_);
  }
  return *this;
}

ReadOnlyWindowReadSession::ReadOnlyWindowReadSession(
    BmRowContainer* container,
    std::vector<SegmentId> segments)
    : container_(container),
      segmentOrder_(std::move(segments)),
      segments_(segmentOrder_.begin(), segmentOrder_.end()) {}

std::vector<RowId> ReadOnlyWindowReadSession::listRowIds() const {
  BOLT_CHECK_NOT_NULL(container_);
  return container_->listRowIdsForSegments(
      {segmentOrder_.data(), segmentOrder_.size()});
}

std::vector<ChunkData*> ReadOnlyWindowReadSession::chunksForRows(
    folly::Range<const RowId*> rows) const {
  BOLT_CHECK_NOT_NULL(container_);

  std::vector<ChunkData*> chunks;
  chunks.reserve(rows.size());
  std::unordered_set<uint64_t> seenChunks;
  for (const auto& row : rows) {
    BOLT_CHECK(
        segments_.count(row.segmentId) != 0,
        "Row segment {} is not covered by this read session",
        row.segmentId);
    auto& segment = container_->segments_.segmentData(row.segmentId);
    auto& chunk = container_->segments_.chunkForRow(segment, row.rowNumber);
    BOLT_CHECK(
        !chunk.consumed,
        "Cannot load consumed chunk {} in segment {}",
        chunk.meta.id,
        row.segmentId);
    const auto key = chunkKey(row.segmentId, chunk.meta.id);
    if (seenChunks.insert(key).second) {
      chunks.push_back(&chunk);
    }
  }
  return chunks;
}

ScopedLoadedRows ReadOnlyWindowReadSession::loadRowsScoped(
    folly::Range<const RowId*> rows) {
  auto chunks = chunksForRows(rows);
  ScopedLoadedRows result;
  result.rows_.resize(rows.size());
  result.chunkKeys_.reserve(chunks.size());
  result.session_ = chunks.empty() ? nullptr : this;
  for (auto* chunk : chunks) {
    const auto key = chunkKey(chunk->meta.segmentId, chunk->meta.id);
    const auto& segment =
        container_->segments_.segmentData(chunk->meta.segmentId);
    auto [it, inserted] = activeLeases_.try_emplace(
        key,
        ActiveLease{
            chunk,
            0,
            segment.meta.state != SegmentState::kActiveResident &&
                !chunkHasPinnedBlocks(*chunk)});
    ++it->second.count;
    // Capacity is reserved before acquiring leases, so recording a lease
    // cannot throw. The result unwinds all acquired leases if loading fails.
    result.chunkKeys_.push_back(key);
    if (it->second.releasePins && loadedChunkKeys_.insert(key).second) {
      try {
        loadedChunks_.emplace_back(chunk->meta.segmentId, chunk->meta.id);
      } catch (...) {
        // Keep the registry consistent if vector growth fails. The result
        // also unwinds all leases acquired by this batch.
        loadedChunkKeys_.erase(key);
        throw;
      }
    }
  }

  if (chunks.size() == 1 &&
      isPartiallySpilled(*chunks.front(), *container_->bufferManager_)) {
    // Reserving first can evict the rest of this chunk. Let BatchPin pin
    // the resident blocks before allocating space for the missing ones.
    container_->blockLoader_.loadChunk(*chunks.front());
  } else {
    container_->ensureChunksLoaded({chunks.data(), chunks.size()});
  }
  for (size_t i = 0; i < rows.size(); ++i) {
    result.rows_[i] = container_->segments_.rowPointer(rows[i]);
  }
  return result;
}

ScopedLoadedRows ReadOnlyWindowReadSession::loadRowsScoped(
    folly::Range<const SegmentRowRange*> ranges) {
  auto rows = expandRanges(ranges);
  return loadRowsScoped({rows.data(), rows.size()});
}

ScopedLoadedRows ReadOnlyWindowReadSession::loadChunkBoundedRowsScoped(
    const SegmentRowRange& range) {
  BOLT_CHECK_NOT_NULL(container_);
  BOLT_CHECK_GT(range.count, 0);
  BOLT_CHECK(
      segments_.count(range.segment) != 0,
      "Range segment {} is not covered by this read session",
      range.segment);
  const auto& segment = container_->segments_.segmentData(range.segment);
  BOLT_CHECK_LE(
      static_cast<uint64_t>(range.begin) + range.count,
      segment.nextRowNumber,
      "Row range [{}, {}) exceeds segment {} row count {}",
      range.begin,
      range.begin + range.count,
      range.segment,
      segment.nextRowNumber);

  const auto& chunk = container_->segments_.chunkForRow(segment, range.begin);
  const auto rowsUntilChunkEnd =
      chunk.meta.firstRowNumber + chunk.meta.rowCount - range.begin;
  // Stop at the current chunk boundary so its lease can be released before
  // loading rows from the next chunk.
  const SegmentRowRange chunkRange{
      range.segment, range.begin, std::min(range.count, rowsUntilChunkEnd)};
  return loadRowsScoped({&chunkRange, 1});
}

void ReadOnlyWindowReadSession::forEachSelectedChunk(
    folly::Range<const SegmentRowRange*> ranges,
    folly::FunctionRef<void(const ScopedLoadedRows&, size_t)> visit) {
  const auto ids = expandRanges(ranges);
  for (size_t begin = 0; begin < ids.size();) {
    size_t end = begin + 1;
    while (end < ids.size() && ids[end].segmentId == ids[begin].segmentId &&
           ids[end].rowBlockId == ids[begin].rowBlockId) {
      ++end;
    }
    auto rows = loadRowsScoped({ids.data() + begin, end - begin});
    visit(rows, begin);
    begin = end;
  }
}

void ReadOnlyWindowReadSession::releaseConsumedChunk(
    const SegmentRowRange& range) {
  BOLT_CHECK_NOT_NULL(container_);
  BOLT_CHECK_GT(range.count, 0);
  BOLT_CHECK(segments_.count(range.segment) != 0);
  auto& segment = container_->segments_.segmentData(range.segment);
  const auto end = static_cast<uint64_t>(range.begin) + range.count;
  BOLT_CHECK_LE(end, segment.nextRowNumber);
  if (segment.meta.state == SegmentState::kActiveResident) {
    return;
  }
  auto& chunk = container_->segments_.chunkForRow(segment, end - 1);
  const auto key = chunkKey(range.segment, chunk.meta.id);
  if (end != chunk.meta.firstRowNumber + chunk.meta.rowCount ||
      activeLeases_.count(key) != 0 || chunkHasPinnedBlocks(chunk)) {
    return;
  }
  container_->releaseChunk(range.segment, chunk.meta.id);
}

void ReadOnlyWindowReadSession::releaseRowLeases(
    const std::vector<uint64_t>& chunkKeys) noexcept {
  for (auto key : chunkKeys) {
    auto it = activeLeases_.find(key);
    CHECK(it != activeLeases_.end());
    CHECK_GT(it->second.count, 0);
    if (--it->second.count == 0) {
      if (it->second.releasePins) {
        releaseLoadedChunk(*it->second.chunk);
      }
      activeLeases_.erase(it);
    }
  }
}

std::vector<RowId> ReadOnlyWindowReadSession::expandRanges(
    folly::Range<const SegmentRowRange*> ranges) const {
  BOLT_CHECK_NOT_NULL(container_);

  size_t numRows = 0;
  for (const auto& range : ranges) {
    numRows += range.count;
  }
  std::vector<RowId> rows;
  rows.reserve(numRows);
  for (const auto& range : ranges) {
    BOLT_CHECK(
        segments_.count(range.segment) != 0,
        "Range segment {} is not covered by this read session",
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
      rows.push_back(container_->segments_.rowIdForRowNumber(
          segment, range.begin + offset));
    }
  }
  return rows;
}

uint64_t ReadOnlyWindowReadSession::evictLoadedChunks(uint64_t targetBytes) {
  BOLT_CHECK_NOT_NULL(container_);
  if (loadedChunks_.empty() || targetBytes == 0) {
    return 0;
  }

  std::vector<std::pair<SegmentId, ChunkId>> evictable;
  evictable.reserve(loadedChunks_.size());
  for (const auto& chunk : loadedChunks_) {
    if (activeLeases_.count(chunkKey(chunk.first, chunk.second)) != 0) {
      continue;
    }
    const auto& segment = container_->segments_.segmentData(chunk.first);
    BOLT_CHECK_LT(chunk.second, segment.chunks.size());
    const auto& data = *segment.chunks[chunk.second];
    if (!data.consumed && !chunkHasPinnedBlocks(data)) {
      evictable.push_back(chunk);
    }
  }
  const auto reclaimed = container_->evictReadOnlyLoadedChunks(
      {evictable.data(), evictable.size()}, targetBytes);

  // Prune completed chunks for both bounded and full eviction. Keep any chunk
  // with users or blocks still resident/in flight, including unprocessed ones.
  size_t retained = 0;
  for (const auto& [segment, chunk] : loadedChunks_) {
    auto& segmentData = container_->segments_.segmentData(segment);
    BOLT_CHECK_LT(chunk, segmentData.chunks.size());
    const auto& chunkData = *segmentData.chunks[chunk];
    const auto key = chunkKey(segment, chunk);
    if (!chunkData.consumed &&
        (activeLeases_.count(key) != 0 || chunkHasPinnedBlocks(chunkData) ||
         !chunkIsSpilled(chunkData, *container_->bufferManager_))) {
      loadedChunks_[retained++] = {segment, chunk};
    } else {
      loadedChunkKeys_.erase(key);
    }
  }
  loadedChunks_.resize(retained);
  return reclaimed;
}

} // namespace bytedance::bolt::exec::bm
