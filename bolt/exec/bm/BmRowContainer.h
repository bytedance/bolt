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

#include "bolt/common/base/CompareFlags.h"
#include "bolt/common/memory/bm/BufferManager.h"
#include "bolt/common/memory/bm/MemoryTag.h"
#include "bolt/exec/bm/BmBatchAppend.h"
#include "bolt/exec/bm/BmRowBlockLoader.h"
#include "bolt/exec/bm/BmRowContainerPublicTypes.h"
#include "bolt/exec/bm/BmRowContainerRead.h"
#include "bolt/exec/bm/BmRowCopier.h"
#include "bolt/exec/bm/BmRowLayout.h"
#include "bolt/exec/bm/BmRowWriteContext.h"
#include "bolt/exec/bm/BmSegmentCollection.h"
#include "bolt/type/Type.h"
#include "bolt/vector/ComplexVector.h"
#include "bolt/vector/DecodedVector.h"
#include "bolt/vector/FlatVector.h"

#include <folly/Range.h>

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace bytedance::bolt::exec::bm {

class BmRowContainer {
 public:
  BmRowContainer(
      std::vector<TypePtr> types,
      std::vector<bool> nullable,
      uint32_t numKeyColumns,
      std::shared_ptr<memory::bm::BufferManager> bufferManager,
      memory::bm::MemoryTag tag,
      uint32_t rowBlockSize = static_cast<uint32_t>(
          memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge)),
      uint32_t heapBlockSize = static_cast<uint32_t>(
          memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge)),
      std::shared_ptr<memory::MemoryPool> allocationPool = nullptr,
      uint64_t chunkHeapTargetBytes = 0,
      bool hasNextRowPointer = false,
      bool hasProbedFlag = false,
      bool hasCachedHash = false);

  uint64_t heapTargetSealedChunks() const {
    return segments_.heapTargetSealedChunks();
  }

  // Allocates one row in the active segment for partition. The caller must fill
  // columns with store() before treating the row as complete.
  // TODO: Make row publication transactional before exposing append failures.
  RowWriteContext appendRow(PartitionId partition = kDefaultPartition);

  // Appends all rows from input through a batch-only writer. This path reserves
  // contiguous row ranges and stores columns by range; appendRow() + store()
  // keeps its separate row-wise path. String payloads are copied into storage
  // owned by this container.
  void appendBatch(
      const RowVectorPtr& input,
      PartitionId partition = kDefaultPartition,
      std::vector<char*>* rows = nullptr,
      folly::Range<const uint64_t*> fullHashes = {});

  /// Used during hash join restore/repartition to append loaded BM rows to
  /// child partitions without materializing a RowVector and reserializing
  /// complex values. Multiple batches can be appended before finalizing a
  /// child partition.
  /// Deep-copies resident rows with this exact layout. The caller retains
  /// source pins and excludes target reclamation until the batch completes.
  /// Serialized complex values are copied verbatim. Cached hashes survive;
  /// table links and probed flags are reset. On failure, discard the target
  /// round: its private segment may contain partially copied rows.
  void appendResidentRows(
      folly::Range<const char* const*> rows,
      PartitionId partition = kDefaultPartition);

  FOLLY_ALWAYS_INLINE void store(
      RowWriteContext& context,
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      int32_t column) {
    storeValue(decoded, sourceIndex, context, column);
  }

  int32_t compare(
      const char* left,
      const char* right,
      int32_t column,
      CompareFlags flags = {});

  int32_t compare(
      const char* left,
      const char* right,
      int32_t leftColumn,
      int32_t rightColumn,
      CompareFlags flags = {});

  int32_t compareRows(
      const char* left,
      const char* right,
      const std::vector<CompareFlags>& flags = {});

  // Returns true if all selected columns are equal. Common scalar types avoid
  // the general ordering comparator; unsupported types fall back to compare().
  bool equalKeys(
      const char* left,
      const char* right,
      folly::Range<const column_index_t*> columns) const;

  uint64_t hash(const char* row, int32_t column) const;

  FOLLY_ALWAYS_INLINE bool isNull(const char* row, int32_t column) const {
    return layout_.isNull(row, column);
  }

  FOLLY_ALWAYS_INLINE int32_t numColumns() const {
    return static_cast<int32_t>(types_.size());
  }

  FOLLY_ALWAYS_INLINE int32_t numKeyColumns() const {
    return static_cast<int32_t>(numKeyColumns_);
  }

  FOLLY_ALWAYS_INLINE const BmRowLayout& layout() const {
    return layout_;
  }

  void extractColumnResident(
      const char* const* rows,
      int32_t numRows,
      int32_t column,
      const VectorPtr& result,
      bool exactSize = false) {
    extractColumnResident(rows, numRows, column, 0, result, exactSize);
  }

  void extractColumnResident(
      const char* const* rows,
      int32_t numRows,
      int32_t column,
      vector_size_t resultOffset,
      const VectorPtr& result,
      bool exactSize = false);

  void extractColumnResident(
      const char* const* rows,
      folly::Range<const vector_size_t*> rowNumbers,
      int32_t column,
      vector_size_t resultOffset,
      const VectorPtr& result,
      bool exactSize = false);

  void extractNullsResident(
      const char* const* rows,
      int32_t numRows,
      int32_t column,
      const BufferPtr& result);

  SegmentId spillActiveSegment();
  SegmentId spillActivePartitionSegment(PartitionId partition);
  // Closes the active segment for writes and unpins its blocks so
  // BufferManager can evict them on demand without spilling them upfront.
  SegmentId finalizeActiveSegmentResident(
      PartitionId partition = kDefaultPartition);

  // Materializes resident rows in the supplied order into a new
  // finalized/flushed segment. The returned SegmentId can be scanned through
  // MergeReadSession.
  //
  // This implementation copies all rows into a second segment before flushing.
  // It gives merge readers sequential scan locality, but it can temporarily
  // double memory for the reordered rows. Use it only while the caller can
  // tolerate that peak; large memory-pressure paths should eventually switch to
  // segmented materialization that flushes smaller ordered pieces
  // incrementally.
  SegmentId finalizeReorderedSegment(folly::Range<char* const*> sortedRows);

  // Conservative estimate for whether all blocks in segments can be bulk
  // loaded now. Requires admissionMultiplier times the unloaded bytes to leave
  // headroom for caller processing. Only blocks with active BufferHandle are
  // treated as loaded; unpinned resident blocks are counted as reloadable
  // because MemoryPool::maybeReserve() may reclaim them while probing capacity.
  // This is only an admission snapshot; the subsequent load still reserves
  // its own memory. When called on a Driver thread, the probe disables new
  // task memory expansion without revoking existing capacity.
  bool canBulkRead(
      folly::Range<const SegmentId*> segments,
      size_t admissionMultiplier = 2) const;

  // Keep a multi-chunk segment pinned only if there is room for another
  // copy of its live bytes. A single chunk is also the minimum read unit.
  bool canKeepActiveSegmentResident(
      PartitionId partition = kDefaultPartition) const;

  BulkReadSession beginBulkReadSegments(
      folly::Range<const SegmentId*> segments);

  ReadOnlyWindowReadSession beginReadOnlyWindowReadSegments(
      folly::Range<const SegmentId*> segments);

  // Creates a session for scanning/comparing physically ordered segments. If
  // releaseAfterRead is true, each cursor drops chunk blocks after passing
  // them.
  MergeReadSession beginMergeReadSegments(
      folly::Range<const SegmentId*> segments,
      bool releaseAfterRead = true);

  void releaseSegment(SegmentId segment);
  void releaseSegments(folly::Range<const SegmentId*> segments);
  void releaseChunk(SegmentId segment, ChunkId chunk);
  // Releases complete chunks from the consumed prefix of a single physical BM
  // partition's append stream. This is the layout used by streaming Window:
  // logical Window partitions are contiguous ranges in the same BM partition.
  // Interleaved writes to multiple BM partitions do not have a contiguous
  // global order in chunk metadata and must be released by segment instead.
  void popFrontRows(uint64_t rowCount);

  SegmentState segmentState(SegmentId segment) const;
  const std::vector<SegmentId>& segmentsForPartition(
      PartitionId partition) const;
  SegmentId activeSegmentId(PartitionId partition = kDefaultPartition) const;
  RowNumber activeSegmentNextRowNumber(
      PartitionId partition = kDefaultPartition) const;
  uint64_t activePinnedBlockCapacityBytes(
      folly::Range<const PartitionId*> partitions) const;
  uint64_t logicalUsedBytes(folly::Range<const SegmentId*> segments) const;
  std::vector<ChunkInfo> chunkInfos(
      folly::Range<const SegmentId*> segments) const;
  uint32_t rowSize() const;

  // Returns the estimated stored row width of the chunk containing rowNumber
  // when its identity or row count differs from lastChunk.
  std::optional<uint64_t> estimateChunkRowSize(
      SegmentId segment,
      RowNumber rowNumber,
      std::optional<std::pair<BlockId, uint32_t>>& lastChunk) const;

  /// Copies the fixed-width row into 'rowCopy' and deep-copies non-inline
  /// payloads for the selected variable-width columns into 'variableCopy',
  /// rebasing their StringViews to caller-owned storage. This lets callers
  /// retain selected columns after the source BM segment is spilled or
  /// released. Variable-width columns not listed in 'columns' remain shallow
  /// references to the source row's heap storage.
  void copyRowWithDeepColumns(
      const char* row,
      folly::Range<const int32_t*> columns,
      std::vector<char>& rowCopy,
      std::vector<char>& variableCopy) const;
  int64_t numRows() const;

 private:
  friend class BmRowLayout;

  int32_t compareNonNull(
      const char* left,
      const char* right,
      int32_t leftColumn,
      int32_t rightColumn,
      CompareFlags flags) const;
  void storeValue(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      int32_t column);
  static ColumnStorePlan::StoreValueFn storeFnFor(TypeKind kind, bool nullable);
  template <TypeKind Kind>
  static ColumnStorePlan::StoreValueFn storeNoNullsFn();
  template <TypeKind Kind>
  static ColumnStorePlan::StoreValueFn storeWithNullsFn();
  template <TypeKind Kind>
  void storeNoNullsTyped(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& column);
  template <TypeKind Kind>
  void storeWithNullsTyped(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& column);
  template <TypeKind Kind>
  void storeNonNullValueTyped(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& column);
  // Stores a non-null complex (ARRAY/MAP/ROW) value's serialized bytes into the
  // heap and writes the referencing StringView. Not templated on TypeKind: the
  // serializer dispatches internally.
  void storeComplexValue(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& column);
  // Stores a non-null VARCHAR/VARBINARY value: inline StringViews land in the
  // row cell, longer payloads are copied into a heap block.
  void storeStringValue(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& column);
  template <TypeKind Kind>
  void storeFixedColumnBatchRangesNoNullsTyped(
      const DecodedVector& decoded,
      folly::Range<const BatchAppendRange*> ranges,
      const ColumnStorePlan& column);
  template <TypeKind Kind>
  void storeFixedColumnBatchRangesWithNullsTyped(
      const DecodedVector& decoded,
      folly::Range<const BatchAppendRange*> ranges,
      const ColumnStorePlan& column);
  template <bool mayHaveNulls>
  void storeStringColumnBatchRanges(
      const DecodedVector& decoded,
      folly::Range<const BatchAppendRange*> ranges,
      const ColumnStorePlan& column);
  void storeComplexColumnBatchRanges(
      const DecodedVector& decoded,
      folly::Range<const BatchAppendRange*> ranges,
      const ColumnStorePlan& column);
  void storeCachedHashesBatchRanges(
      folly::Range<const BatchAppendRange*> ranges,
      folly::Range<const uint64_t*> fullHashes);
  template <TypeKind Kind>
  void extractColumnTyped(
      const char* const* rows,
      int32_t numRows,
      const ColumnLayout& column,
      vector_size_t resultOffset,
      const VectorPtr& result,
      bool exactSize) const;
  template <TypeKind Kind>
  void extractColumnByRowNumbersTyped(
      const char* const* rows,
      folly::Range<const vector_size_t*> rowNumbers,
      const ColumnLayout& column,
      vector_size_t resultOffset,
      const VectorPtr& result,
      bool exactSize) const;
  void ensureSegmentsLoaded(folly::Range<const SegmentId*> segments);
  void ensureChunksLoaded(folly::Range<ChunkData* const*> chunks);
  void ensureChunkLoaded(ChunkData& chunk);
  std::vector<char*> loadAllRows(folly::Range<const SegmentId*> segments);
  std::vector<RowId> listRowIdsForSegments(
      folly::Range<const SegmentId*> segments) const;
  uint64_t evictReadOnlyLoadedChunks(
      folly::Range<const std::pair<SegmentId, ChunkId>*> chunks,
      uint64_t targetBytes);

  uint64_t unloadedBytes(folly::Range<const SegmentId*> segments) const;

  friend class BulkReadSession;
  friend class ReadOnlyWindowReadSession;
  friend class MergeReadSession;

  FOLLY_ALWAYS_INLINE void validateSegments(
      folly::Range<const SegmentId*> segments) const {
    for (auto segment : segments) {
      (void)segments_.segmentData(segment);
    }
  }

  std::vector<TypePtr> types_;
  uint32_t numKeyColumns_{0};
  BmRowLayout layout_;
  std::shared_ptr<memory::bm::BufferManager> bufferManager_;
  std::shared_ptr<memory::MemoryPool> allocationPool_;
  BmSegmentCollection segments_;
  BmRowBlockLoader blockLoader_;
  BmRowCopier rowCopier_;
  uint64_t chunkHeapTargetBytes_{0};
};

} // namespace bytedance::bolt::exec::bm
