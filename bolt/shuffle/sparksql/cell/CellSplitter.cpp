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

#include "bolt/shuffle/sparksql/cell/CellSplitter.h"

#include <algorithm>
#include <functional>
#include <type_traits>

#include <folly/ScopeGuard.h>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

#include "bolt/common/base/MemoryCopy.h"
#include "bolt/common/memory/Memory.h"
#include "bolt/shuffle/sparksql/cell/CellEncoding.h"
#include "bolt/shuffle/sparksql/cell/CellShuffleCheck.h"

namespace bytedance::bolt::shuffle::sparksql::cell {

namespace {

/// Bytes allocated past the last cache line. The dictionary probe loads up
/// to 16 bytes at each entry's start, so a last entry near the end of its
/// line reads up to 15 bytes past it: into the neighbouring line, or for
/// the very last line into this padding rather than past the allocation.
constexpr size_t kCacheTailPadding = 16;

#if defined(__SSE2__)
/// The 16-byte probe needle of a value of 8 to 12 characters, inline in its
/// StringView: [size][chars][zeros]. The view's 16 bytes are (size u32)
/// (12 zero-padded characters); shifting out the size's three high bytes,
/// all zero, leaves its low byte's slot free for the size.
FOLLY_ALWAYS_INLINE __m128i
dictNeedle16(const StringView& view, uint32_t size) {
  const __m128i bytes =
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(&view));
  return _mm_or_si128(
      _mm_srli_si128(bytes, 3), _mm_cvtsi32_si128(static_cast<int>(size)));
}

/// Whether the entry at `entry` holds the value whose needle is `needle`:
/// the bytes `mask` selects, the length byte and the characters, equal.
FOLLY_ALWAYS_INLINE bool
dictEntryEquals16(const char* entry, __m128i needle, uint32_t mask) {
  const __m128i window =
      _mm_loadu_si128(reinterpret_cast<const __m128i*>(entry));
  const auto equal =
      static_cast<uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(window, needle)));
  return (equal & mask) == mask;
}
#endif

} // namespace

CellSplitter::CellSplitter(
    const CellLayout& layout,
    uint32_t numPartitions,
    ChunkAllocator& allocator,
    CellOutput& output,
    memory::MemoryPool& pool,
    bool enableNonTemporalStores)
    : layout_(layout),
      allocator_(allocator),
      output_(output),
      numPartitions_(numPartitions),
      numStreams_(layout.numStreams()),
      enableNonTemporalStores_(enableNonTemporalStores),
      cells_(&pool, &allocator, numPartitions_, numStreams_),
      nulls_(&pool, numPartitions_, layout.numColumns()),
      windowRowCounts_(numPartitions_, 0),
      encodingTags_((layout.numColumns() + 7) / 8, 0),
      arena_(&pool),
      partitionBytes_(numPartitions_),
      variableBytes_(numPartitions_, 0),
      dictEnabled_(layout.numColumns(), 0),
      dictStates_(layout.numColumns()),
      dictStats_(layout.numColumns()) {
  if (numStreams_ == 0) {
    return;
  }
  const size_t cacheBytes =
      static_cast<size_t>(numPartitions_) * numStreams_ * kCacheLineBytes;
  const size_t cursorBytes = static_cast<size_t>(numPartitions_) * numStreams_;
  cacheBase_ =
      arena_.allocateFixed(cacheBytes + kCacheTailPadding, kCacheLineBytes);
  cursors_ = reinterpret_cast<uint8_t*>(arena_.allocateFixed(cursorBytes, 64));
  ::memset(cursors_, 0, cursorBytes);
}

void CellSplitter::setStreamCheck(CellShuffleCheck* check) {
  streamCheck_ = check;
  if (streamCheck_ != nullptr) {
    for (uint32_t col = 0; col < layout_.numColumns(); ++col) {
      if (streamCheck_->checksColumn(col)) {
        streamCheck_->setColumnCache(
            col, cacheLine(layout_.firstStream(col), 0));
      }
    }
  }
}

template <typename T>
FOLLY_ALWAYS_INLINE void CellSplitter::flushEncoded(
    uint32_t stream,
    uint32_t pid,
    const char* line,
    uint8_t* cur) {
  const auto* values = reinterpret_cast<const T*>(line);
  const bool full = cur[pid] == kCacheLineBytes;
  // Common case: encode straight into the tail cell (reserve allocates
  // nothing, so nothing can spill between reserve and commit).
  if (auto* dst = reinterpret_cast<uint8_t*>(
          cells_.tryReserve(pid, stream, kMaxBlockBytes))) {
    const uint32_t bytes = full
        ? encodeBlockFull<T>(values, dst)
        : encodeBlock<T>(values, cur[pid] / sizeof(T), dst);
    cells_.commit(pid, stream, bytes);
    bumpPartitionBytes(pid, bytes);
    cur[pid] = 0;
    return;
  }
  uint8_t block[kMaxBlockBytes];
  const uint32_t bytes = full
      ? encodeBlockFull<T>(values, block)
      : encodeBlock<T>(values, cur[pid] / sizeof(T), block);
  cells_.append(pid, stream, block, bytes);
  bumpPartitionBytes(pid, bytes);
  cur[pid] = 0;
}

void CellSplitter::flushRaw(
    uint32_t stream,
    uint32_t pid,
    const char* line,
    uint8_t* cur) {
  cells_.append(pid, stream, line, cur[pid]);
  bumpPartitionBytes(pid, cur[pid]);
  cur[pid] = 0;
}

template <bool kStreaming>
FOLLY_ALWAYS_INLINE void CellSplitter::flushRawFull(
    uint32_t stream,
    uint32_t pid,
    const char* line,
    uint8_t* cur) {
  BOLT_DCHECK_EQ(cur[pid], kCacheLineBytes);
  if constexpr (kStreaming) {
    cells_.appendStreamingAligned(pid, stream, line);
  } else {
    cells_.append(pid, stream, line, kCacheLineBytes);
  }
  bumpPartitionBytes(pid, kCacheLineBytes);
  cur[pid] = 0;
}

template <bool kStreaming>
FOLLY_ALWAYS_INLINE void CellSplitter::appendStringData(
    uint32_t stream,
    uint32_t pid,
    const char* data,
    uint32_t bytes,
    uint8_t* cur) {
  char* line = cacheLine(stream, pid);
  if (cur[pid] != 0 && bytes != 0) {
    const uint32_t take = std::min<uint32_t>(bytes, kCacheLineBytes - cur[pid]);
    memory::copyUnder64(line + cur[pid], data, take);
    cur[pid] += take;
    data += take;
    bytes -= take;
    if (cur[pid] != kCacheLineBytes) {
      return;
    }

    if constexpr (kStreaming) {
      cells_.appendStreamingAligned(pid, stream, line);
    } else {
      cells_.append(pid, stream, line, kCacheLineBytes);
    }
    bumpPartitionBytes(pid, kCacheLineBytes);
    cur[pid] = 0;
  }

  if (bytes >= kCacheLineBytes) {
    // Long values bypass staging in complete lines; the final fragment stays
    // hot. Bound allocations so a very large value can spill between pieces.
    constexpr uint32_t kDirectAppendPiece = 256 << 10;
    while (bytes >= kCacheLineBytes) {
      const uint32_t take = std::min<uint32_t>(
          bytes & ~(kCacheLineBytes - 1), kDirectAppendPiece);
      if constexpr (kStreaming) {
        cells_.appendStreamingAligned(pid, stream, data, take);
      } else {
        cells_.append(pid, stream, data, take);
      }
      bumpPartitionBytes(pid, take);
      data += take;
      bytes -= take;
    }
  }
  if (bytes != 0) {
    memory::copyUnder64(line, data, bytes);
    cur[pid] = static_cast<uint8_t>(bytes);
  }
}

template <typename T, bool kHasNulls, InputMapping kMapping>
void CellSplitter::splitFixed(uint32_t col, const SplitBatch& batch) {
  auto* check = streamCheck_ != nullptr && streamCheck_->checksColumn(col)
      ? streamCheck_
      : nullptr;
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col];
  const T* __restrict vals = decoded.data<T>();
  const uint32_t stream = layout_.firstStream(col);
  uint8_t* __restrict cur = cursors(stream);
  char* __restrict base = cacheBase_ +
      ((static_cast<size_t>(stream) * numPartitions_) << kLineShift);
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  // nulls() merges wrapping nulls into a bitmap indexed by top-level row
  // (materialized once per batch): one bit test replaces the isNullAt
  // call - which the compiler declines to inline here - for identity and
  // dictionary inputs alike.
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;
  const vector_size_t* __restrict indices = nullptr;
  if constexpr (kMapping == InputMapping::kDictionary) {
    indices = decoded.indices();
  } else if constexpr (kMapping == InputMapping::kConstant) {
    vals += decoded.index(0);
  }

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    const auto index = kMapping == InputMapping::kDictionary ? indices[row]
        : kMapping == InputMapping::kConstant                ? 0
                                                             : row;
    const T value = vals[index];
    // Aligned for T: lines are 64-byte aligned and the cursor steps by
    // sizeof(T), so the line holds a T array, as flush*() reads it. The
    // cursor goes through a register rather than being re-read after the
    // store.
    const uint32_t at = cur[pid];
    *reinterpret_cast<T*>(
        base + (static_cast<size_t>(pid) << kLineShift) + at) = value;
    const uint32_t next = at + sizeof(T);
    cur[pid] = static_cast<uint8_t>(next);
    if (FOLLY_UNLIKELY(next == kCacheLineBytes)) {
      if (check != nullptr) {
        check->beforeFullFlush<T>(
            col,
            pid,
            base + (static_cast<size_t>(pid) << kLineShift),
            cur[pid]);
      }
      flushEncoded<T>(
          stream, pid, base + (static_cast<size_t>(pid) << kLineShift), cur);
    }
  }
}

template <typename T, bool kHasNulls, InputMapping kMapping, bool kStreaming>
void CellSplitter::splitRawFixed(uint32_t col, const SplitBatch& batch) {
  auto* check = streamCheck_ != nullptr && streamCheck_->checksColumn(col)
      ? streamCheck_
      : nullptr;
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col];
  const T* __restrict vals = decoded.data<T>();
  const uint32_t stream = layout_.firstStream(col);
  uint8_t* __restrict cur = cursors(stream);
  char* __restrict base = cacheBase_ +
      ((static_cast<size_t>(stream) * numPartitions_) << kLineShift);
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  // nulls() merges wrapping nulls into a bitmap indexed by top-level row
  // (materialized once per batch): one bit test replaces the isNullAt
  // call - which the compiler declines to inline here - for identity and
  // dictionary inputs alike.
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;
  const vector_size_t* __restrict indices = nullptr;
  if constexpr (kMapping == InputMapping::kDictionary) {
    indices = decoded.indices();
  } else if constexpr (kMapping == InputMapping::kConstant) {
    vals += decoded.index(0);
  }

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    const auto index = kMapping == InputMapping::kDictionary ? indices[row]
        : kMapping == InputMapping::kConstant                ? 0
                                                             : row;
    const T value = vals[index];
    // Aligned for T: lines are 64-byte aligned and the cursor steps by
    // sizeof(T), so the line holds a T array, as flush*() reads it. The
    // cursor goes through a register rather than being re-read after the
    // store.
    const uint32_t at = cur[pid];
    *reinterpret_cast<T*>(
        base + (static_cast<size_t>(pid) << kLineShift) + at) = value;
    const uint32_t next = at + sizeof(T);
    cur[pid] = static_cast<uint8_t>(next);
    if (FOLLY_UNLIKELY(next == kCacheLineBytes)) {
      if constexpr (sizeof(T) != 16) { // HUGEINT is outside the check scope.
        if (check != nullptr) {
          check->beforeFullFlush<T>(
              col,
              pid,
              base + (static_cast<size_t>(pid) << kLineShift),
              cur[pid]);
        }
      }
      flushRawFull<kStreaming>(
          stream, pid, base + (static_cast<size_t>(pid) << kLineShift), cur);
    }
  }
}

template <bool kHasNulls, InputMapping kMapping, bool kStreaming>
void CellSplitter::splitString(uint32_t col, const SplitBatch& batch) {
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col];
  const StringView* __restrict views = decoded.data<StringView>();
  const uint32_t lengthStream = layout_.firstStream(col);
  const uint32_t dataStream = lengthStream + 1;
  uint8_t* __restrict lengthCur = cursors(lengthStream);
  uint8_t* __restrict dataCur = cursors(dataStream);
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;
  const vector_size_t* __restrict indices = nullptr;
  if constexpr (kMapping == InputMapping::kDictionary) {
    indices = decoded.indices();
  } else if constexpr (kMapping == InputMapping::kConstant) {
    views += decoded.index(0);
  }

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    const auto index = kMapping == InputMapping::kDictionary ? indices[row]
        : kMapping == InputMapping::kConstant                ? 0
                                                             : row;
    const StringView view = views[index];

    // Length stream: an int64 value in an 8-byte cache slot.
    {
      char* slot = cacheLine(lengthStream, pid) + lengthCur[pid];
      const int64_t length = view.size();
      memory::storeUnaligned<int64_t>(slot, length);
      lengthCur[pid] += sizeof(int64_t);
      if (FOLLY_UNLIKELY(lengthCur[pid] == kCacheLineBytes)) {
        flushEncoded<int64_t>(
            lengthStream, pid, cacheLine(lengthStream, pid), lengthCur);
      }
    }

    const uint32_t size = view.size();
    variableBytes_[pid] += size;
    appendStringData<kStreaming>(dataStream, pid, view.data(), size, dataCur);
  }
}

template <typename T>
void CellSplitter::dispatchEncoded(
    uint32_t col,
    const SplitBatch& batch,
    bool hasNulls) {
  dispatchInputMapping(batch.decoded[col], [&]<InputMapping kMapping>() {
    hasNulls ? splitFixed<T, true, kMapping>(col, batch)
             : splitFixed<T, false, kMapping>(col, batch);
  });
}

template <typename T>
void CellSplitter::dispatchRaw(
    uint32_t col,
    const SplitBatch& batch,
    bool hasNulls) {
  const auto split = [&]<bool kStreaming>() {
    dispatchInputMapping(batch.decoded[col], [&]<InputMapping kMapping>() {
      hasNulls ? splitRawFixed<T, true, kMapping, kStreaming>(col, batch)
               : splitRawFixed<T, false, kMapping, kStreaming>(col, batch);
    });
  };
  if (enableNonTemporalStores_) {
    split.template operator()<true>();
  } else {
    split.template operator()<false>();
  }
}

template <bool kHasNulls>
void CellSplitter::splitBoolean(uint32_t col, const SplitBatch& batch) {
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col];
  const uint32_t stream = layout_.firstStream(col);
  uint8_t* __restrict cur = cursors(stream);
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    cacheLine(stream, pid)[cur[pid]] = decoded.valueAt<bool>(row) ? 1 : 0;
    if (FOLLY_UNLIKELY(++cur[pid] == kCacheLineBytes)) {
      flushRaw(stream, pid, cacheLine(stream, pid), cur);
    }
  }
}

template <bool kHasNulls, InputMapping kMapping>
void CellSplitter::splitTimestamp(uint32_t col, const SplitBatch& batch) {
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col];
  const Timestamp* __restrict vals = decoded.data<Timestamp>();
  const uint32_t secondsStream = layout_.firstStream(col);
  const uint32_t nanosStream = secondsStream + 1;
  uint8_t* __restrict secondsCur = cursors(secondsStream);
  uint8_t* __restrict nanosCur = cursors(nanosStream);
  char* __restrict secondsBase = cacheBase_ +
      ((static_cast<size_t>(secondsStream) * numPartitions_) << kLineShift);
  char* __restrict nanosBase = cacheBase_ +
      ((static_cast<size_t>(nanosStream) * numPartitions_) << kLineShift);
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;
  const vector_size_t* __restrict indices = nullptr;
  if constexpr (kMapping == InputMapping::kDictionary) {
    indices = decoded.indices();
  } else if constexpr (kMapping == InputMapping::kConstant) {
    vals += decoded.index(0);
  }

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    const auto index = kMapping == InputMapping::kDictionary ? indices[row]
        : kMapping == InputMapping::kConstant                ? 0
                                                             : row;
    const Timestamp& value = vals[index];
    const int64_t seconds = value.getSeconds();
    const int64_t nanos = static_cast<int64_t>(value.getNanos());
    // Both streams hold one 8-byte value per row, so the two cursors are
    // always equal and both lines fill on the same row. The 64-byte-aligned
    // lines and 8-byte cursor steps align both stores for int64_t.
    const size_t line = static_cast<size_t>(pid) << 6;
    const size_t at = line + secondsCur[pid];
    *reinterpret_cast<int64_t*>(secondsBase + at) = seconds;
    *reinterpret_cast<int64_t*>(nanosBase + at) = nanos;
    secondsCur[pid] += sizeof(int64_t);
    nanosCur[pid] += sizeof(int64_t);
    if (FOLLY_UNLIKELY(secondsCur[pid] == kCacheLineBytes)) {
      flushEncoded<int64_t>(secondsStream, pid, secondsBase + line, secondsCur);
      flushEncoded<int64_t>(nanosStream, pid, nanosBase + line, nanosCur);
    }
  }
}

void CellSplitter::split(const SplitBatch& batch) {
  const auto& rowType = layout_.rowType();
  const uint32_t* positions = windowRowCounts(batch);
  const uint32_t numColumns = batch.columns.has_value()
      ? static_cast<uint32_t>(batch.columns->size())
      : layout_.numColumns();
  for (uint32_t i = 0; i < numColumns; ++i) {
    const uint32_t col = batch.columns.has_value() ? (*batch.columns)[i] : i;
    const auto klass = batch.nullClass[col];
    const bool recordNulls = nulls_.updateNullClass(col, klass, positions);
    if (klass == NullClass::kAllNull) {
      // The whole batch is null in this column (constant null, or a flat
      // vector whose scan came back all-null): values contribute nothing
      // (dense pack). While the column has been null throughout, its state
      // says so and the batch costs nothing more; otherwise the nulls are a
      // counted run per partition, allocating no bitmap.
      if (recordNulls) {
        for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
          const uint32_t count = batch.partition2RowCount[pid];
          if (count > 0) {
            nulls_.setNulls(pid, col, positions[pid], count);
          }
        }
      }
      continue;
    }
    const bool hasNulls = klass == NullClass::kSomeNulls;
    switch (rowType->childAt(col)->kind()) {
      case TypeKind::SMALLINT:
        dispatchEncoded<int16_t>(col, batch, hasNulls);
        break;
      case TypeKind::INTEGER:
        dispatchEncoded<int32_t>(col, batch, hasNulls);
        break;
      case TypeKind::BIGINT:
        dispatchEncoded<int64_t>(col, batch, hasNulls);
        break;
      case TypeKind::BOOLEAN:
        hasNulls ? splitBoolean<true>(col, batch)
                 : splitBoolean<false>(col, batch);
        break;
      case TypeKind::TIMESTAMP:
        dispatchInputMapping(batch.decoded[col], [&]<InputMapping kMapping>() {
          hasNulls ? splitTimestamp<true, kMapping>(col, batch)
                   : splitTimestamp<false, kMapping>(col, batch);
        });
        break;
      case TypeKind::HUGEINT:
        dispatchRaw<int128_t>(col, batch, hasNulls);
        break;
      case TypeKind::TINYINT:
        dispatchRaw<int8_t>(col, batch, hasNulls);
        break;
      case TypeKind::REAL:
        dispatchRaw<float>(col, batch, hasNulls);
        break;
      case TypeKind::DOUBLE:
        dispatchRaw<double>(col, batch, hasNulls);
        break;
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY: {
        // Select the store policy once per column and batch, outside both
        // the ordinary string and dictionary row loops.
        const auto splitStrings = [&]<bool kStreaming>() {
          dispatchInputMapping(
              batch.decoded[col], [&]<InputMapping kMapping>() {
                if (isDictEnabled(col)) {
                  hasNulls ? dispatchStringDict<true, kMapping, kStreaming>(
                                 col, batch)
                           : dispatchStringDict<false, kMapping, kStreaming>(
                                 col, batch);
                } else {
                  hasNulls
                      ? splitString<true, kMapping, kStreaming>(col, batch)
                      : splitString<false, kMapping, kStreaming>(col, batch);
                }
              });
        };
        if (enableNonTemporalStores_) {
          splitStrings.template operator()<true>();
        } else {
          splitStrings.template operator()<false>();
        }
        break;
      }
      default:
        BOLT_UNREACHABLE();
    }
  }

  if (batch.windowRowCounts != nullptr) {
    return; // the caller owns this group's counts, not windowRowCounts_
  }
  // Commit row counts only after every column has been appended. A Run spill
  // during the split reads cell bytes without closing this partial batch.
  for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
    const uint32_t added = batch.partition2RowCount[pid];
    if (added == 0) {
      continue;
    }
    windowRowCounts_[pid] += added;
    if (windowRowCounts_[pid] > maxWindowRows_) {
      maxWindowRows_ = windowRowCounts_[pid];
    }
  }
}

CellWindowInput CellSplitter::windowInput(
    ColumnPositionCounts positions,
    const CellStreamTail* tail) const {
  BOLT_CHECK(positions.empty() || positions.size() == layout_.numColumns());
  CellWindowInput in;
  in.cells = &cells_;
  in.tail = tail;
  in.nulls = &nulls_;
  in.layout = &layout_;
  in.rowCounts = windowRowCounts_;
  in.variableBytes = variableBytes_;
  in.encodingTags = encodingTags_;
  in.numPartitions = numPartitions_;
  in.columnPositions = positions.empty() ? nullptr : positions.data();
  return in;
}

void CellSplitter::spillAll() {
  if (writingOutput_ || cells_.totalBytes() == 0) {
    return;
  }
  drainCells(nullptr);
}

void CellSplitter::releaseCells(const uint8_t* partitionMask) {
  cells_.release(partitionMask);
  if (partitionMask == nullptr) {
    for (auto& entry : partitionBytes_) {
      entry.resident = 0;
    }
  } else {
    for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
      if (partitionMask[pid] != 0) {
        partitionBytes_[pid].resident = 0;
      }
    }
  }
}

void CellSplitter::drainCells(
    const uint8_t* partitionMask,
    const CellStreamTail* tail) {
  writingOutput_ = true;
  SCOPE_EXIT {
    writingOutput_ = false;
  };
  // Runs write only data cells (and staged cache tail when sealing); they do
  // not summarize column nulls.
  auto in = windowInput({}, tail);
  in.runPartitions = partitionMask;
  output_.spillCells(in);
  releaseCells(partitionMask);
}

uint64_t CellSplitter::spill(uint64_t targetBytes) {
  const uint64_t total = cells_.totalBytes();
  if (writingOutput_ || total == 0) {
    return 0;
  }
  if (targetBytes >= total) {
    spillAll();
    return total;
  }
  // (bytes, pid) of every partition holding resident cells.
  std::vector<std::pair<uint64_t, uint32_t>> spillOrder;
#ifndef NDEBUG
  uint64_t residentSum = 0;
#endif
  for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
    const uint64_t bytes = partitionBytes_[pid].resident;
    if (bytes > 0) {
#ifndef NDEBUG
      residentSum += bytes;
#endif
      spillOrder.emplace_back(bytes, pid);
    }
  }
  BOLT_DCHECK_EQ(residentSum, total, "resident byte count mismatch");
  // Largest first: the fewest partitions, and the fewest run segments, for
  // the bytes freed.
  std::sort(spillOrder.begin(), spillOrder.end(), std::greater<>());
  std::vector<uint8_t> runPartitions(numPartitions_, 0);
  uint64_t taken = 0;
  for (const auto& [bytes, pid] : spillOrder) {
    runPartitions[pid] = 1;
    taken += bytes;
    if (taken >= targetBytes) {
      break;
    }
  }
  drainCells(runPartitions.data());
  return taken;
}

uint64_t CellSplitter::compactCells(uint64_t targetBytes) {
  if (writingOutput_) {
    return 0;
  }
  return cells_.compact(targetBytes);
}

void CellSplitter::sealWindow(ColumnPositionCounts positions) {
  BOLT_CHECK(!writingOutput_, "cannot seal a window during output");
  if (!hasWindowRows()) {
    return;
  }
  seal(nullptr, positions);
}

uint32_t CellSplitter::sealPartitionsOver(
    uint64_t maxBytes,
    ColumnPositionCounts positions) {
  BOLT_CHECK(!writingOutput_, "cannot seal a window during output");
  std::vector<uint8_t> sealPartitions(numPartitions_, 0);
  uint32_t sealed = 0;
  for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
    if (partitionBytes_[pid].payload > maxBytes && windowRowCounts_[pid] > 0) {
      sealPartitions[pid] = 1;
      ++sealed;
    }
  }
  if (sealed > 0) {
    seal(sealPartitions.data(), positions);
  }
  return sealed;
}

void CellSplitter::seal(
    const uint8_t* partitionMask,
    ColumnPositionCounts positions) {
  CellStreamTail tail(numPartitions_, numStreams_, memory::spillMemoryPool());
  flushCaches(partitionMask, tail);
  const CellStreamTail* tailPtr = tail.empty() ? nullptr : &tail;
  const bool sealsResident = output_.sealsResidentCells();
  if (!sealsResident) {
    if (cells_.totalBytes() > 0 || tailPtr != nullptr) {
      drainCells(partitionMask, tailPtr);
    }
    // Overflow tail residues are now in the spilled run; release them before
    // building the null body.
    tail.reset();
    tailPtr = nullptr;
  }
  {
    writingOutput_ = true;
    SCOPE_EXIT {
      writingOutput_ = false;
    };
    auto in = windowInput(positions, sealsResident ? tailPtr : nullptr);
    in.sealPartitions = partitionMask;
    output_.sealPayloads(in);
  }
  if (sealsResident) {
    releaseCells(partitionMask);
  }
  if (partitionMask == nullptr) {
    resetWindow();
  } else {
    resetPartitions(partitionMask);
  }
  ++sealCount_;
}

void CellSplitter::finish(
    ShuffleWriterMetrics& metrics,
    ColumnPositionCounts positions) {
  BOLT_CHECK(!writingOutput_, "cannot finish during output");
  CellStreamTail tail(numPartitions_, numStreams_, memory::spillMemoryPool());
  if (hasWindowRows()) {
    flushCaches(nullptr, tail);
  }
  if (streamCheck_ != nullptr) {
    streamCheck_->finishStream();
  }

  // Capture utilization including overflow tail bytes, before release.
  const int64_t chunkBytes = allocator_.allocatedBytes();
  const int64_t dataBytes =
      static_cast<int64_t>(cells_.totalBytes() + tail.totalBytes());
  const auto* pool = arena_.pool();
  LOG(INFO) << "CellShuffleWriter memory: chunks=" << (chunkBytes >> 20)
            << "MB, data=" << (dataBytes >> 20) << "MB ("
            << (chunkBytes > 0 ? 100.0 * dataBytes / chunkBytes : 0.0)
            << "% utilization), caches=" << (arena_.allocatedBytes() >> 20)
            << "MB, nulls=" << (nulls_.footprintBytes() >> 20)
            << "MB, pool used=" << (pool->usedBytes() >> 20)
            << "MB, pool peak=" << (pool->peakBytes() >> 20) << "MB";

  {
    writingOutput_ = true;
    SCOPE_EXIT {
      writingOutput_ = false;
    };
    // Preserve direct output of the resident window, even if earlier Runs
    // exist. Finalization does not force an extra spill or sealed window.
    output_.finalize(
        windowInput(positions, tail.empty() ? nullptr : &tail), metrics);
  }
  for (uint32_t col = 0; col < layout_.numColumns(); ++col) {
    if (!isDictEnabled(col)) {
      continue;
    }
    const auto& stats = dictStats_[col];
    metrics.dictionaryMatchedRows += static_cast<int64_t>(stats.matchedRows);
    metrics.dictionaryFallbackRows += static_cast<int64_t>(stats.fallbackRows);
    const uint64_t rows = stats.matchedRows + stats.fallbackRows;
    LOG(INFO) << "CellShuffleWriter dictionary column " << col << ": matched "
              << stats.matchedRows << " of " << rows << " rows ("
              << (rows > 0 ? 100.0 * stats.matchedRows / rows : 0.0) << "%)";
  }
  releaseCells(nullptr);
  resetWindow();
}

void CellSplitter::flushCaches(
    const uint8_t* partitionMask,
    CellStreamTail& tail) {
  const auto skip = [partitionMask](uint32_t pid) {
    return partitionMask != nullptr && partitionMask[pid] == 0;
  };
  const auto appendOrTail =
      [&](uint32_t pid, uint32_t stream, const void* data, uint32_t bytes) {
        if (cells_.tryAppend(pid, stream, data, bytes)) {
          bumpPartitionBytes(pid, bytes);
        } else {
          tail.append(pid, stream, data, bytes);
        }
      };

  // Dictionary columns first: a partition still in dictionary mode has raw
  // index bytes in its length cache (flushed raw, so the generic loop below
  // sees an empty cursor and cannot re-encode them) and owes the closing
  // 0xFF framing to its data stream. A partition with no indexed row wrote
  // nothing and gets no framing (an empty-stream column).
  for (uint32_t col = 0; col < layout_.numColumns(); ++col) {
    if (!isDictEnabled(col)) {
      continue;
    }
    const uint32_t lengthStream = layout_.firstStream(col);
    const uint32_t dataStream = lengthStream + 1;
    uint8_t* lengthCur = cursors(lengthStream);
    uint8_t* dataCur = cursors(dataStream);
    auto* states = dictStates_[col].data();
    auto& stats = dictStats_[col];
    for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
      if (skip(pid)) {
        continue;
      }
      DictState& st = states[pid];
      if (st.mode != DictState::Mode::kDict) {
        continue; // demoted: framing closed at demote time
      }
      if (st.matched == 0) {
        BOLT_DCHECK_EQ(lengthCur[pid], 0);
        BOLT_DCHECK_EQ(dataCur[pid], 0);
        continue; // no value this window
      }
      if (lengthCur[pid] > 0) {
        appendOrTail(
            pid, lengthStream, cacheLine(lengthStream, pid), lengthCur[pid]);
        lengthCur[pid] = 0;
      }
      const uint32_t serialized = dataCur[pid];
      uint8_t buf[kDictSerializedBudget + 1 + 1 + 4];
      ::memcpy(buf, cacheLine(dataStream, pid), serialized);
      buf[serialized] = kDictLastMarker;
      memory::storeUnaligned<uint32_t>(buf + serialized + 1, st.matched);
      appendOrTail(pid, dataStream, buf, serialized + 5);
      stats.matchedRows += st.matched;
      st.matched = 0;
      st.entryCount = 0;
      st.uniformLen = DictState::kUniformUnset;
      // Zeroes the data cursor so the generic loop below cannot mistake the
      // dictionary bytes for staged fallback chars.
      dataCur[pid] = 0;
    }
  }

  for (uint32_t stream = 0; stream < numStreams_; ++stream) {
    const auto& info = layout_.stream(stream);
    uint8_t* cur = cursors(stream);
    const auto flush = [&]<typename T>() {
      for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
        const uint8_t len = cur[pid];
        if (len == 0 || skip(pid)) {
          continue;
        }
        const char* line = cacheLine(stream, pid);
        if (streamCheck_ != nullptr &&
            streamCheck_->checksColumn(info.column)) {
          streamCheck_->beforeStreamFlush(info.column, pid, line, len);
        }
        if constexpr (std::is_void_v<T>) {
          appendOrTail(pid, stream, line, len);
        } else {
          const auto* values = reinterpret_cast<const T*>(line);
          const bool full = len == kCacheLineBytes;
          if (auto* dst = reinterpret_cast<uint8_t*>(
                  cells_.tryReserve(pid, stream, kMaxBlockBytes))) {
            const uint32_t bytes = full
                ? encodeBlockFull<T>(values, dst)
                : encodeBlock<T>(values, len / sizeof(T), dst);
            cells_.commit(pid, stream, bytes);
            bumpPartitionBytes(pid, bytes);
          } else {
            uint8_t block[kMaxBlockBytes];
            const uint32_t bytes = full
                ? encodeBlockFull<T>(values, block)
                : encodeBlock<T>(values, len / sizeof(T), block);
            appendOrTail(pid, stream, block, bytes);
          }
        }
        cur[pid] = 0;
      }
    };
    if (info.kind != StreamKind::kEncoded) {
      flush.template operator()<void>();
      continue;
    }
    switch (layout_.rowType()->childAt(info.column)->kind()) {
      case TypeKind::SMALLINT:
        flush.template operator()<int16_t>();
        break;
      case TypeKind::INTEGER:
        flush.template operator()<int32_t>();
        break;
      case TypeKind::BIGINT:
      case TypeKind::TIMESTAMP:
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        flush.template operator()<int64_t>();
        break;
      default:
        BOLT_UNREACHABLE();
    }
  }
}

void CellSplitter::resetWindow() {
  nulls_.reset();
  std::fill(windowRowCounts_.begin(), windowRowCounts_.end(), 0);
  maxWindowRows_ = 0;
  std::fill(partitionBytes_.begin(), partitionBytes_.end(), PartitionBytes{});
  std::fill(variableBytes_.begin(), variableBytes_.end(), 0);
  maxPartitionBytes_ = 0;
  // A payload is self-contained: every partition re-enters dictionary mode
  // with an empty open segment for the next window.
  for (uint32_t col = 0; col < layout_.numColumns(); ++col) {
    if (!isDictEnabled(col)) {
      continue;
    }
    for (auto& st : dictStates_[col]) {
      st.matched = 0;
      st.mode = DictState::Mode::kDict;
      st.entryCount = 0;
      st.uniformLen = DictState::kUniformUnset;
    }
  }
}

void CellSplitter::resetPartitions(const uint8_t* partitionMask) {
  for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
    if (partitionMask[pid] == 0) {
      continue;
    }
    nulls_.releasePartition(pid);
    windowRowCounts_[pid] = 0;
    partitionBytes_[pid] = {};
    variableBytes_[pid] = 0;
    // A payload is self-contained: the partition re-enters dictionary mode
    // with an empty open segment for its next payload.
    for (uint32_t col = 0; col < layout_.numColumns(); ++col) {
      if (!isDictEnabled(col)) {
        continue;
      }
      auto& st = dictStates_[col][pid];
      st.matched = 0;
      st.mode = DictState::Mode::kDict;
      st.entryCount = 0;
      st.uniformLen = DictState::kUniformUnset;
    }
  }
  maxWindowRows_ = windowRowCounts_.empty()
      ? 0
      : *std::max_element(windowRowCounts_.begin(), windowRowCounts_.end());
  maxPartitionBytes_ = 0;
  for (const auto& entry : partitionBytes_) {
    if (entry.payload > maxPartitionBytes_) {
      maxPartitionBytes_ = entry.payload;
    }
  }
}

void CellSplitter::enableDictionary(uint32_t col) {
  BOLT_CHECK(
      layout_.isStringColumn(col),
      "dictionary form is defined for string columns only");
  dictEnabled_[col] = 1;
  dictStates_[col].assign(numPartitions_, DictState{});
  encodingTags_[col / 8] |= static_cast<uint8_t>(1u << (col % 8));
}

void CellSplitter::closeDictSegment(
    uint32_t dataStream,
    uint32_t pid,
    DictState& st,
    uint8_t* dataCur,
    bool last) {
  // The whole framing lands in one append: DataCells::append copies only
  // after every needed cell is held, so a spill fired inside the grow sees
  // none of these bytes and the dictionary never crosses a Run boundary.
  const uint32_t serialized = dataCur[pid];
  uint8_t buf[kDictSerializedBudget + 1 + 1 + 4];
  ::memcpy(buf, cacheLine(dataStream, pid), serialized);
  buf[serialized] = last ? kDictLastMarker : kDictMoreMarker;
  memory::storeUnaligned<uint32_t>(buf + serialized + 1, st.matched);
  const uint32_t bytes = serialized + 5;
  cells_.append(pid, dataStream, buf, bytes);
  bumpPartitionBytes(pid, bytes);
  auto& stats = dictStats_[layout_.stream(dataStream).column];
  stats.matchedRows += st.matched;
  st.matched = 0;
  st.entryCount = 0;
  st.uniformLen = DictState::kUniformUnset;
  dataCur[pid] = 0;
}

template <bool kStreaming>
FOLLY_ALWAYS_INLINE bool CellSplitter::appendDictValue(
    uint32_t lengthStream,
    uint32_t dataStream,
    uint32_t pid,
    DictState& st,
    const StringView& view,
    uint8_t* lengthCur,
    uint8_t* dataCur) {
  // The probe's needle reads the characters from StringView byte 4 on,
  // where the 4-byte prefix and the inline bytes that follow it lie.
  static_assert(StringView::kPrefixSize == 4, "prefix layout assumed");
  const uint32_t size = view.size();
  // An entry costs 1 + size serialized bytes and one dictionary is capped
  // at 63, which readers enforce: a value that can never fit alone can never be
  // an entry, and the format only allows a fallback tail after that.
  if (FOLLY_LIKELY(1 + size <= kDictSerializedBudget)) {
    const uint32_t count = st.entryCount;
    // A window anchored at the last entry may read into the next line or
    // kCacheTailPadding; the needle's length byte makes those bytes
    // unmatchable.
    const char* entries = cacheLine(dataStream, pid);
    const uint32_t uniform = st.uniformLen;
    uint32_t i;
    if (FOLLY_LIKELY(uniform == size)) {
      // Every entry has exactly the value's length (the usual dictionary
      // vocabulary shape): boundaries are arithmetic, stride 1 + size, so
      // the probe's window loads carry no boundary chain and all issue in
      // parallel. Values up to 7 chars are always inline in the
      // StringView, whose bytes 4..11 hold the zero-padded characters:
      // the whole value in one register, no data() branch; length byte
      // and content compare as one masked word, needle = [size][chars].
      //
      // The walk is branchless with a fixed trip count: an early-exit
      // loop mispredicts once per row on the data-dependent hit position;
      // entries are unique by construction, so at most one step matches
      // and a plain conditional-move accumulation is exact.
      const uint32_t stride = 1 + size;
      uint32_t hit = count;
      if (FOLLY_LIKELY(size <= 7)) {
        const auto value = memory::loadUnaligned<uint64_t>(
            reinterpret_cast<const char*>(&view) + 4);
        const uint64_t needle = (value << 8) | size;
        const uint64_t needleMask =
            (((uint64_t{1} << (size * 8)) - 1) << 8) | 0xFF;
        uint32_t off = 0;
        for (uint32_t k = 0; k < count; ++k) {
          const auto window = memory::loadUnaligned<uint64_t>(entries + off);
          if ((window & needleMask) == needle) {
            hit = k;
          }
          off += stride;
        }
      }
#if defined(__SSE2__)
      else if (size <= StringView::kInlineSize) {
        // 8 to 12 chars, still inline: the same walk over 16-byte windows,
        // needle = [size][chars], compared as the first 1 + size bytes.
        const __m128i needle = dictNeedle16(view, size);
        const uint32_t mask = (1u << (1 + size)) - 1;
        uint32_t off = 0;
        for (uint32_t k = 0; k < count; ++k) {
          if (dictEntryEquals16(entries + off, needle, mask)) {
            hit = k;
          }
          off += stride;
        }
      }
#endif
      else {
        const char* data = view.data();
        for (uint32_t k = 0; k < count; ++k) {
          if (::memcmp(entries + k * stride + 1, data, size) == 0) {
            hit = k;
            break;
          }
        }
      }
      i = hit;
    } else if (uniform != DictState::kUniformMixed) {
      // A uniform dictionary of a different length (or an empty one): no
      // entry can match this value, no walk at all.
      i = count;
    } else {
      // Mixed lengths: the serial boundary walk, one 8-byte window load
      // per entry yielding the length byte and up to seven content bytes.
      uint32_t off = 0;
      i = 0;
      if (FOLLY_LIKELY(size <= 7)) {
        const auto value = memory::loadUnaligned<uint64_t>(
            reinterpret_cast<const char*>(&view) + 4);
        const uint64_t needle = (value << 8) | size;
        const uint64_t needleMask =
            (((uint64_t{1} << (size * 8)) - 1) << 8) | 0xFF;
        uint32_t hit = count;
        for (uint32_t k = 0; k < count; ++k) {
          const auto window = memory::loadUnaligned<uint64_t>(entries + off);
          if ((window & needleMask) == needle) {
            hit = k; // at most once; compiles to a flag-carrying select
          }
          off += 1 + static_cast<uint32_t>(window & 0xFF);
        }
        i = hit;
      }
#if defined(__SSE2__)
      else if (size <= StringView::kInlineSize) {
        const __m128i needle = dictNeedle16(view, size);
        const uint32_t mask = (1u << (1 + size)) - 1;
        uint32_t hit = count;
        for (uint32_t k = 0; k < count; ++k) {
          if (dictEntryEquals16(entries + off, needle, mask)) {
            hit = k;
          }
          off += 1 + static_cast<uint8_t>(entries[off]);
        }
        i = hit;
      }
#endif
      else {
        for (; i < count; ++i) {
          const uint32_t len = static_cast<uint8_t>(entries[off]);
          if (len == size &&
              ::memcmp(entries + off + 1, view.data(), size) == 0) {
            break;
          }
          off += 1 + len;
        }
      }
    }
    if (FOLLY_UNLIKELY(i == count)) {
      // New value. Room left: it becomes an entry. No room: the segment
      // closes, and its hit rate decides between a successor segment
      // seeded with this value and the permanent fallback tail.
      if (count == DictState::kMaxEntries ||
          dataCur[pid] + 1 + size > kDictSerializedBudget) {
        if (st.matched >= kDictSegmentContinueFactor * count) {
          closeDictSegment(dataStream, pid, st, dataCur, /*last=*/false);
        } else {
          closeDictSegment(dataStream, pid, st, dataCur, /*last=*/true);
          st.mode = DictState::Mode::kFallback;
          // Pending index bytes flush raw before the first staged
          // fallback length reuses the cache line.
          if (lengthCur[pid] > 0) {
            flushRaw(
                lengthStream, pid, cacheLine(lengthStream, pid), lengthCur);
          }
          return false;
        }
      }
      char* line = cacheLine(dataStream, pid);
      line[dataCur[pid]] = static_cast<char>(size);
      ::memcpy(line + dataCur[pid] + 1, view.data(), size);
      dataCur[pid] += static_cast<uint8_t>(1 + size);
      if (st.entryCount == 0) {
        st.uniformLen = static_cast<uint8_t>(size);
      } else if (st.uniformLen != size) {
        st.uniformLen = DictState::kUniformMixed;
      }
      i = st.entryCount++;
    }
    ++st.matched;
    cacheLine(lengthStream, pid)[lengthCur[pid]] = static_cast<char>(i);
    if (FOLLY_UNLIKELY(++lengthCur[pid] == kCacheLineBytes)) {
      if constexpr (kStreaming) {
        cells_.appendStreamingAligned(
            pid, lengthStream, cacheLine(lengthStream, pid));
      } else {
        cells_.append(
            pid, lengthStream, cacheLine(lengthStream, pid), kCacheLineBytes);
      }
      bumpPartitionBytes(pid, kCacheLineBytes);
      lengthCur[pid] = 0;
    }
    return true;
  }
  // A value too long for any entry: the format only allows a fallback
  // tail, so this partition demotes now (an empty sequence is still owed
  // when no segment was ever written).
  closeDictSegment(dataStream, pid, st, dataCur, /*last=*/true);
  st.mode = DictState::Mode::kFallback;
  if (lengthCur[pid] > 0) {
    flushRaw(lengthStream, pid, cacheLine(lengthStream, pid), lengthCur);
  }
  return false;
}

FOLLY_NOINLINE void CellSplitter::appendStringFallback(
    uint32_t col,
    uint32_t pid,
    const StringView& view) {
  const uint32_t lengthStream = layout_.firstStream(col);
  const uint32_t dataStream = lengthStream + 1;
  uint8_t* lengthCur = cursors(lengthStream);
  uint8_t* dataCur = cursors(dataStream);
  // The fallback tail of a demoted partition: byte-identical to the raw
  // string path of splitString.
  ++dictStats_[col].fallbackRows;
  {
    char* slot = cacheLine(lengthStream, pid) + lengthCur[pid];
    const int64_t length = view.size();
    memory::storeUnaligned<int64_t>(slot, length);
    lengthCur[pid] += sizeof(int64_t);
    if (FOLLY_UNLIKELY(lengthCur[pid] == kCacheLineBytes)) {
      flushEncoded<int64_t>(
          lengthStream, pid, cacheLine(lengthStream, pid), lengthCur);
    }
  }
  appendStringData<false>(dataStream, pid, view.data(), view.size(), dataCur);
}

template <bool kHasNulls, InputMapping kMapping, bool kStreaming>
void CellSplitter::dispatchStringDict(uint32_t col, const SplitBatch& batch) {
  // Only partitions present in this batch matter: an unused partition may
  // still have its initial dictionary state after every active one demoted.
  const auto* states = dictStates_[col].data();
  bool hasDictionary = false;
  for (uint32_t pid = 0; pid < numPartitions_; ++pid) {
    if (batch.partition2RowCount[pid] != 0 &&
        states[pid].mode == DictState::Mode::kDict) {
      hasDictionary = true;
      break;
    }
  }
  if (!hasDictionary) {
    const auto* nulls = kHasNulls ? batch.decoded[col].nulls() : nullptr;
    dictStats_[col].fallbackRows += nulls == nullptr
        ? batch.numRows()
        : bits::countNonNulls(nulls, 0, batch.numRows());
    // Fallback data follows variable-sized dictionary frames. Keep ordinary
    // stores even when the whole batch can reuse the regular string loop.
    splitString<kHasNulls, kMapping, false>(col, batch);
    return;
  }
  if constexpr (kMapping == InputMapping::kDictionary) {
    // Small input vocabularies are reused frequently. Avoid a second index
    // load and a prefetch per row when their views occupy at most 4 KiB.
    constexpr vector_size_t kSmallInputViews = 4096 / sizeof(StringView);
    const auto* base = batch.decoded[col].base();
    if (!base->isConstantEncoding() && base->size() > kSmallInputViews) {
      splitStringDict<kHasNulls, kMapping, kStreaming, true>(col, batch);
      return;
    }
  }
  splitStringDict<kHasNulls, kMapping, kStreaming, false>(col, batch);
}

template <
    bool kHasNulls,
    InputMapping kMapping,
    bool kStreaming,
    bool kPrefetchInput>
void CellSplitter::splitStringDict(uint32_t col, const SplitBatch& batch) {
  const auto nullColumn = col;
  auto& decoded = batch.decoded[col]; // nulls() may materialize lazily
  const StringView* __restrict views = decoded.data<StringView>();
  const uint32_t lengthStream = layout_.firstStream(col);
  const uint32_t dataStream = lengthStream + 1;
  uint8_t* __restrict lengthCur = cursors(lengthStream);
  uint8_t* __restrict dataCur = cursors(dataStream);
  DictState* __restrict states = dictStates_[col].data();
  const uint32_t* __restrict row2pid = batch.row2Partition.data();
  const uint32_t* rowIndexInPid = batch.rowIndexInPid.data();
  const uint32_t* __restrict positions = windowRowCounts(batch);
  // nulls() merges wrapping nulls into a bitmap indexed by top-level row
  // (materialized once per batch): one bit test replaces the isNullAt
  // call for identity and dictionary inputs alike.
  const uint64_t* __restrict rawNulls = kHasNulls ? decoded.nulls() : nullptr;
  const vector_size_t* __restrict indices = nullptr;
  if constexpr (kMapping == InputMapping::kDictionary) {
    indices = decoded.indices();
  } else if constexpr (kMapping == InputMapping::kConstant) {
    views += decoded.index(0);
  }
  char* __restrict dictLineBase = cacheBase_ +
      ((static_cast<size_t>(dataStream) * numPartitions_) << kLineShift);

  const uint32_t numRows = batch.numRows(); // stores may alias the batch
  for (uint32_t row = 0; row < numRows; ++row) {
    const uint32_t pid = row2pid[row];
    if (FOLLY_LIKELY(row + 8 < numRows)) {
      // With tens of thousands of partitions the dictionary lines
      // (64B x P) blow past the caches and the probe's first load eats
      // memory latency; the pid stream is known well ahead.
      __builtin_prefetch(
          dictLineBase + (static_cast<size_t>(row2pid[row + 8]) << kLineShift));
    }
    if constexpr (kPrefetchInput) {
      // Resolve the input indirection ahead of the size/character loads.
      // Null rows may carry invalid indices, even for a prefetch.
      constexpr uint32_t kInputPrefetchDistance = 8;
      const uint32_t ahead = row + kInputPrefetchDistance;
      if (ahead < numRows &&
          (!kHasNulls || rawNulls == nullptr ||
           !bits::isBitNull(rawNulls, ahead))) {
        __builtin_prefetch(views + indices[ahead]);
      }
    }
    if constexpr (kHasNulls) {
      if (rawNulls != nullptr && bits::isBitNull(rawNulls, row)) {
        nulls_.setNull(pid, nullColumn, positions[pid] + rowIndexInPid[row]);
        continue;
      }
    }
    const auto index = kMapping == InputMapping::kDictionary ? indices[row]
        : kMapping == InputMapping::kConstant                ? 0
                                                             : row;
    const StringView& view = views[index];
    variableBytes_[pid] += view.size();
    DictState& st = states[pid];
    if (FOLLY_LIKELY(st.mode == DictState::Mode::kDict) &&
        appendDictValue<kStreaming>(
            lengthStream, dataStream, pid, st, view, lengthCur, dataCur)) {
      continue;
    }

    appendStringFallback(col, pid, view);
  }
}

} // namespace bytedance::bolt::shuffle::sparksql::cell
