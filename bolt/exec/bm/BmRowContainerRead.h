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

#include "bolt/exec/bm/BmRowContainerPublicTypes.h"
#include "bolt/exec/bm/BmScopedLoadedRows.h"
#include "bolt/vector/TypeAliases.h"

#include <folly/Function.h>
#include <folly/Range.h>

#include <cstdint>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace bytedance::bolt::exec::bm {

class BmRowContainer;
struct ChunkData;

// Bulk segment reader. load(), loadRows(), and loadRowSpans() keep all bound
// segments loaded until explicitly released; loadMutableRowSpans(ranges) loads
// only the chunks touched by ranges. Pins are shared through the container:
// while a loaded session is live, callers must not externally unpin its bound
// segments (via spill, finalize, release, or another session); call
// releaseLoadedChunks() first or create a new session after spilling. Use
// ReadOnlyWindowReadSession when the working set should be released
// automatically between read-only windows.
class BulkReadSession {
 public:
  BulkReadSession() = default;

  // Loads all live chunks in the bound segments without materializing a row
  // pointer vector. Consumed chunks are ignored because their rows are no
  // longer readable by callers.
  void load();

  // Does not mark row blocks dirty. Callers that mutate rows before calling
  // releaseLoadedChunks() must use loadMutableRowSpans(ranges) instead so
  // updates are not discarded by reclaim.
  std::vector<char*> loadRows();
  std::vector<BmRowSpan> loadRowSpans();
  std::vector<const char*> loadRows(
      folly::Range<const SegmentRowRange*> ranges);

  // Loads only the chunks touched by ranges, marks every touched fixed-width
  // row block dirty (variable-width heap blocks remain immutable), and returns
  // contiguous chunk-backed row spans without allocating an O(numRows) pointer
  // array. Callers release pins with releaseLoadedChunks().
  std::vector<BmRowSpan> loadMutableRowSpans(
      folly::Range<const SegmentRowRange*> ranges);

  // Pins are shared through the container; callers must coordinate overlapping
  // sessions (and must not have active ReadOnlyWindowReadSession leases on the
  // same segments) before releasing chunks whose row pointers are still in use.
  // Releases whole non-active chunks up to targetBytes (possibly exceeding it).
  // Further calls can release remaining chunks; load(), loadRows(),
  // loadRowSpans(), and loadMutableRowSpans() reload released chunks.
  // Previously returned row pointers must not be used after releasing their
  // pins.
  uint64_t releaseLoadedChunks(uint64_t targetBytes = kUnlimitedBytes);

 private:
  BulkReadSession(BmRowContainer* container, std::vector<SegmentId> segments);

  BmRowContainer* container_{nullptr};
  std::vector<SegmentId> segmentOrder_;
  std::unordered_set<SegmentId> segments_;
  enum class LoadState {
    kNotLoaded,
    kPartiallyLoaded,
    kFullyLoaded,
  };
  LoadState loadState_{LoadState::kNotLoaded};

  friend class BmRowContainer;
};

// RowId-driven read-only reader. Each scoped batch keeps its required chunks
// pinned until destruction or reset. Overlapping batches from this session
// share chunk leases; the final lease releases the row and heap block pins so
// BufferManager can reclaim them under memory pressure. Pins already held by
// a resident or bulk reader remain owned by that reader.
// Lease counts are session-local. Callers must not overlap reads from multiple
// ReadOnlyWindowReadSessions bound to the same BmRowContainer.
class ReadOnlyWindowReadSession {
 public:
  ReadOnlyWindowReadSession() = default;
  ~ReadOnlyWindowReadSession();
  // A session can only move when it has no outstanding scoped batches.
  ReadOnlyWindowReadSession(ReadOnlyWindowReadSession&& other) noexcept;
  ReadOnlyWindowReadSession& operator=(
      ReadOnlyWindowReadSession&& other) noexcept;
  ReadOnlyWindowReadSession(const ReadOnlyWindowReadSession&) = delete;
  ReadOnlyWindowReadSession& operator=(const ReadOnlyWindowReadSession&) =
      delete;

  std::vector<RowId> listRowIds() const;

  ScopedLoadedRows loadRowsScoped(folly::Range<const RowId*> rows);
  ScopedLoadedRows loadRowsScoped(folly::Range<const SegmentRowRange*> ranges);

  // Loads selected rows one chunk at a time, releasing each chunk's lease
  // before loading the next. Rows within a chunk need not be contiguous.
  void forEachSelectedChunk(
      folly::Range<const SegmentRowRange*> ranges,
      folly::FunctionRef<void(const ScopedLoadedRows&, size_t)> visit);

  /// Loads the leading rows of 'range' that belong to one physical chunk.
  /// The returned ScopedLoadedRows owns the chunk lease. Its row pointers
  /// remain valid until the ScopedLoadedRows object is destroyed.
  ScopedLoadedRows loadChunkBoundedRowsScoped(const SegmentRowRange& range);

  // The caller guarantees that every row through range's end has been
  // consumed and will never be read again. Releases only a complete finalized
  // chunk without outstanding leases; a chunk containing later rows is kept.
  void releaseConsumedChunk(const SegmentRowRange& range);

  // Reclaims chunks read by this session after their scoped batches end.
  // Active batches and pins held by another owner remain protected.
  uint64_t evictLoadedChunks(uint64_t targetBytes = kUnlimitedBytes);

 private:
  ReadOnlyWindowReadSession(
      BmRowContainer* container,
      std::vector<SegmentId> segments);

  std::vector<ChunkData*> chunksForRows(folly::Range<const RowId*> rows) const;
  std::vector<RowId> expandRanges(
      folly::Range<const SegmentRowRange*> ranges) const;
  void releaseRowLeases(const std::vector<uint64_t>& chunkKeys) noexcept;

  struct ActiveLease {
    ChunkData* chunk;
    uint64_t count{0};
    // Do not release pins borrowed from the resident or bulk reader owner.
    bool releasePins;
  };

  BmRowContainer* container_{nullptr};
  // Segment read order requested by the caller.
  std::vector<SegmentId> segmentOrder_;
  // Fast validation set for RowIds submitted to this session.
  std::unordered_set<SegmentId> segments_;
  // Tracks chunk identities for explicit eviction, without keeping pins.
  std::vector<std::pair<SegmentId, ChunkId>> loadedChunks_;
  std::unordered_set<uint64_t> loadedChunkKeys_;
  std::unordered_map<uint64_t, ActiveLease> activeLeases_;

  friend class BmRowContainer;
  friend class ScopedLoadedRows;
  friend class ReadOnlyWindowReadSessionTestHelper;
};

// Read session for scanning multiple physically ordered segments.
//
// MergeReadSession owns cursor state, not block handles. It asks BmRowContainer
// to pin each current chunk and, by default, releases a chunk only after the
// next() call that returned its last row has completed and the following next()
// call begins. That keeps the previous batch's returned pointers valid while
// still avoiding future re-spill of already consumed chunks.
class MergeReadSession {
 public:
  MergeReadSession() = default;
  ~MergeReadSession();
  MergeReadSession(MergeReadSession&& other) noexcept;
  MergeReadSession& operator=(MergeReadSession&& other) noexcept;
  MergeReadSession(const MergeReadSession&) = delete;
  MergeReadSession& operator=(const MergeReadSession&) = delete;

  // Appends up to maxRows merged row pointers to rows. Returns false at EOF.
  // Returned pointers are valid until BmRowContainer spills or releases their
  // chunks. If releaseAfterRead is true, chunks exhausted by the previous
  // next() call are released at the beginning of the following next() call.
  bool next(std::vector<char*>& rows, vector_size_t maxRows);

 private:
  MergeReadSession(
      BmRowContainer* container,
      std::vector<SegmentId> segments,
      bool releaseAfterRead);

  struct Cursor {
    SegmentId segment{0};
    size_t chunkIndex{0};
    uint32_t rowIndexInChunk{0};
    char* currentRow{nullptr};
  };

  bool loadCursor(Cursor& cursor);
  void advanceCursor(Cursor& cursor);
  int32_t compareCursors(const Cursor& left, const Cursor& right) const;
  size_t bestCursor() const;
  void releasePendingChunks();

  BmRowContainer* container_{nullptr};
  std::vector<Cursor> cursors_;
  std::unordered_set<SegmentId> segments_;
  bool releaseAfterRead_{false};
  std::vector<std::pair<SegmentId, ChunkId>> pendingRelease_;

  friend class BmRowContainer;
};

} // namespace bytedance::bolt::exec::bm
