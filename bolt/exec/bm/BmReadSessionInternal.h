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

#pragma once

#include "bolt/common/memory/bm/BufferManager.h"
#include "bolt/exec/bm/BmSegmentTypes.h"

#include <algorithm>

namespace bytedance::bolt::exec::bm::detail {

inline bool chunkHasPinnedBlocks(const ChunkData& chunk) {
  if (chunk.rowBlock.handle.valid()) {
    return true;
  }
  for (const auto& block : chunk.heapBlocks) {
    if (block.handle.valid()) {
      return true;
    }
  }
  return false;
}

inline bool isPartiallySpilled(
    const ChunkData& chunk,
    const memory::bm::BufferManager& bufferManager) {
  const bool rowSpilled = bufferManager.IsSpilled(chunk.rowBlock.block);
  return std::any_of(
      chunk.heapBlocks.begin(), chunk.heapBlocks.end(), [&](const auto& heap) {
        return bufferManager.IsSpilled(heap.block) != rowSpilled;
      });
}

inline uint64_t releaseChunkPins(ChunkData& chunk) {
  const auto releaseBlockPin = [](BlockRef& block) -> uint64_t {
    if (!block.handle.valid()) {
      return uint64_t{0};
    }
    const auto bytes = block.size;
    block.handle = memory::bm::BufferHandle{};
    block.ptr = nullptr;
    return bytes;
  };

  uint64_t bytes = releaseBlockPin(chunk.rowBlock);
  for (auto& block : chunk.heapBlocks) {
    bytes += releaseBlockPin(block);
  }
  return bytes;
}

} // namespace bytedance::bolt::exec::bm::detail
