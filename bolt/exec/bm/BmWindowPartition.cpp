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

#include "bolt/exec/bm/BmWindowPartition.h"

#include "bolt/common/base/BitUtil.h"
#include "bolt/exec/bm/BmRangeFrameBounds.h"

#ifndef NDEBUG
#include <folly/Synchronized.h>
#endif

#include <boost/sort/pdqsort/pdqsort.hpp>
#include <algorithm>
#include <unordered_set>

namespace bytedance::bolt::exec::window {

namespace {

constexpr vector_size_t kExtractNullsBatchRows = 4096;
constexpr vector_size_t kWindowReadExtractBatchRows = 1024;
constexpr vector_size_t kDirectRowNumberRunRows = 8;
constexpr vector_size_t kCachedNullsMinRows = 1024;

#ifndef NDEBUG
folly::Synchronized<BmWindowPartitionTestStats>& testStats() {
  static folly::Synchronized<BmWindowPartitionTestStats> stats;
  return stats;
}

void recordExtractNullBatch(vector_size_t numRows) {
  testStats().withWLock([&](auto& stats) {
    ++stats.extractNullCalls;
    stats.extractNullRows += numRows;
    stats.maxExtractNullBatchRows =
        std::max<uint64_t>(stats.maxExtractNullBatchRows, numRows);
  });
}

void recordLoadedRows(vector_size_t numRows) {
  testStats().withWLock([&](auto& stats) {
    ++stats.loadRowsCalls;
    stats.loadedRows += numRows;
    stats.maxLoadedRows = std::max<uint64_t>(stats.maxLoadedRows, numRows);
  });
}

void recordReclaimReadChunks() {
  testStats().withWLock([&](auto& stats) { ++stats.reclaimReadChunksCalls; });
}

void recordRowNumberResidentExtract(vector_size_t numRows) {
  testStats().withWLock([&](auto& stats) {
    ++stats.rowNumberResidentExtractCalls;
    stats.rowNumberResidentExtractRows += numRows;
  });
}

#endif

std::vector<exec::bm::SegmentId> collectSegmentIds(
    const std::vector<exec::bm::SegmentRowRange>& ranges) {
  std::vector<exec::bm::SegmentId> segments;
  segments.reserve(ranges.size());
  if (ranges.size() > 8) {
    std::unordered_set<exec::bm::SegmentId> seen;
    seen.reserve(ranges.size());
    for (const auto& range : ranges) {
      if (range.count == 0) {
        continue;
      }
      if (seen.insert(range.segment).second) {
        segments.push_back(range.segment);
      }
    }
    return segments;
  }

  for (const auto& range : ranges) {
    if (range.count == 0) {
      continue;
    }
    if (std::find(segments.begin(), segments.end(), range.segment) ==
        segments.end()) {
      segments.push_back(range.segment);
    }
  }
  return segments;
}

exec::bm::SegmentRowRange singleRowRange(
    const std::vector<exec::bm::SegmentRowRange>& rowRanges,
    vector_size_t rowOffset) {
  for (const auto& range : rowRanges) {
    if (rowOffset < static_cast<vector_size_t>(range.count)) {
      return {
          range.segment,
          static_cast<exec::bm::RowNumber>(range.begin + rowOffset),
          1};
    }
    rowOffset -= static_cast<vector_size_t>(range.count);
  }
  BOLT_UNREACHABLE();
}

template <typename Fn>
void forEachWindowReadChunk(
    folly::Range<const exec::bm::SegmentRowRange*> ranges,
    exec::bm::ReadOnlyWindowReadSession& session,
    Fn&& fn) {
  vector_size_t offset = 0;
  for (auto range : ranges) {
    while (range.count > 0) {
      auto rows = session.loadChunkBoundedRowsScoped(range);
      const auto count = static_cast<vector_size_t>(rows.size());
#ifndef NDEBUG
      recordLoadedRows(count);
#endif
      fn(rows.data(), count, offset);
      offset += count;
      range.begin += static_cast<exec::bm::RowNumber>(count);
      range.count -= static_cast<exec::bm::RowNumber>(count);
    }
  }
}

} // namespace

#ifndef NDEBUG
void resetBmWindowPartitionTestStats() {
  testStats().withWLock(
      [](auto& stats) { stats = BmWindowPartitionTestStats{}; });
}

BmWindowPartitionTestStats bmWindowPartitionTestStats() {
  return testStats().copy();
}
#else
void resetBmWindowPartitionTestStats() {}

BmWindowPartitionTestStats bmWindowPartitionTestStats() {
  return {};
}
#endif

std::shared_ptr<const BmWindowPartitionSchema> makeBmWindowPartitionSchema(
    std::vector<TypePtr> logicalTypes,
    const std::vector<column_index_t>& inputMapping) {
  auto schema = std::make_shared<BmWindowPartitionSchema>();
  schema->logicalTypes = std::move(logicalTypes);
  schema->physicalTypes.resize(schema->logicalTypes.size());
  for (auto logical = 0; logical < inputMapping.size(); ++logical) {
    BOLT_CHECK_LT(inputMapping[logical], schema->physicalTypes.size());
    schema->physicalTypes[inputMapping[logical]] =
        schema->logicalTypes[logical];
  }
  return schema;
}

BmWindowPartition::BmWindowPartition(
    exec::bm::BmRowContainer* data,
    memory::MemoryPool* pool,
    std::vector<TypePtr> logicalTypes,
    BmWindowPartitionDescriptor descriptor,
    const std::vector<column_index_t>& inputMapping,
    const std::vector<std::pair<column_index_t, core::SortOrder>>& sortKeyInfo,
    std::shared_ptr<BmWindowAccessStats> accessStats)
    : BmWindowPartition(
          data,
          pool,
          makeBmWindowPartitionSchema(std::move(logicalTypes), inputMapping),
          std::move(descriptor),
          inputMapping,
          sortKeyInfo,
          std::move(accessStats)) {}

BmWindowPartition::BmWindowPartition(
    exec::bm::BmRowContainer* data,
    memory::MemoryPool* pool,
    std::shared_ptr<const BmWindowPartitionSchema> schema,
    BmWindowPartitionDescriptor descriptor,
    const std::vector<column_index_t>& inputMapping,
    const std::vector<std::pair<column_index_t, core::SortOrder>>& sortKeyInfo,
    std::shared_ptr<BmWindowAccessStats> accessStats)
    : WindowPartition(inputMapping, sortKeyInfo),
      data_(data),
      pool_(pool),
      schema_(std::move(schema)),
      residentRows_(std::move(descriptor.residentRows)),
      rowRanges_(std::move(descriptor.ranges)),
      segmentIds_(
          residentRows_.empty() ? collectSegmentIds(rowRanges_)
                                : std::vector<exec::bm::SegmentId>{}),
      peerStartBits_(std::move(descriptor.peerStartBits)),
      aggregateResults_(std::move(descriptor.aggregateResults)),
      canReleaseConsumedChunks_(descriptor.canReleaseConsumedChunks),
      numRows_(descriptor.numRows),
      peerBoundaryMode_(descriptor.peerBoundaryMode),
      accessStats_(std::move(accessStats)) {
  BOLT_CHECK_NOT_NULL(data_);
  BOLT_CHECK_NOT_NULL(pool_);
  BOLT_CHECK_NOT_NULL(schema_);
  BOLT_CHECK_EQ(schema_->logicalTypes.size(), inputMapping_.size());
  if (!residentRows_.empty()) {
    BOLT_CHECK_EQ(
        residentRows_.size(),
        numRows_,
        "Resident row cache size {} must match partition row count {}",
        residentRows_.size(),
        numRows_);
  }
  rowAccessMode_ = residentRows_.empty() ? RowAccessMode::kUndecided
                                         : RowAccessMode::kResidentRows;
  uint64_t rangeRows = 0;
  for (const auto& range : rowRanges_) {
    rangeRows += range.count;
  }
  BOLT_CHECK_EQ(
      rangeRows,
      numRows_,
      "Range row count {} must match partition row count {}",
      rangeRows,
      numRows_);
}

bool BmWindowPartition::canBulkReadPartition() const {
  if (rowRanges_.empty() || segmentIds_.empty()) {
    return false;
  }
  for (const auto segmentId : segmentIds_) {
    // kFinalizedResident segments were unpinned to stream chunk-by-chunk
    // without re-pinning all chunks or triggering eviction during a probe.
    if (data_->segmentState(segmentId) ==
        exec::bm::SegmentState::kFinalizedResident) {
      return false;
    }
  }
  return data_->canBulkRead({segmentIds_.data(), segmentIds_.size()});
}

BmWindowPartition::RowAccessMode BmWindowPartition::ensureAccessMode() const {
  if (rowAccessMode_ != RowAccessMode::kUndecided) {
    recordAccessMode();
    return rowAccessMode_;
  }

  if (!canBulkReadPartition()) {
    readSession_.emplace(data_->beginReadOnlyWindowReadSegments(
        {segmentIds_.data(), segmentIds_.size()}));
    rowAccessMode_ = RowAccessMode::kWindowRead;
    recordAccessMode();
    return rowAccessMode_;
  }

  bulkSession_.emplace(
      data_->beginBulkReadSegments({segmentIds_.data(), segmentIds_.size()}));
  bulkSession_->load();
  rowAccessMode_ = RowAccessMode::kBulkRead;
  recordAccessMode();
  return rowAccessMode_;
}

void BmWindowPartition::recordAccessMode() const {
  if (accessModeRecorded_ || accessStats_ == nullptr) {
    return;
  }
  BOLT_CHECK_NE(
      static_cast<uint8_t>(rowAccessMode_),
      static_cast<uint8_t>(RowAccessMode::kUndecided));
  if (rowAccessMode_ == RowAccessMode::kWindowRead) {
    ++accessStats_->windowReadPartitions;
    accessStats_->windowReadRows += numRows_;
  } else {
    ++accessStats_->fastPathPartitions;
    accessStats_->fastPathRows += numRows_;
  }
  accessModeRecorded_ = true;
}

vector_size_t BmWindowPartition::numRows() const {
  return numRows_;
}

std::optional<uint64_t> BmWindowPartition::estimateInputRowSize(
    vector_size_t partitionOffset) const {
  for (const auto& range : rowRanges_) {
    if (partitionOffset < range.count) {
      return data_->estimateChunkRowSize(
          range.segment, range.begin + partitionOffset, calibratedOutputChunk_);
    }
    partitionOffset -= range.count;
  }
  return std::nullopt;
}

exec::bm::ScopedLoadedRows BmWindowPartition::loadRows(
    vector_size_t partitionOffset,
    vector_size_t numRows) const {
  BOLT_CHECK_LE(partitionOffset + numRows, this->numRows());
  if (numRows == 0) {
    return {};
  }

  switch (ensureAccessMode()) {
    case RowAccessMode::kResidentRows:
      return exec::bm::ScopedLoadedRows::borrowed(
          loadResidentRows(partitionOffset, numRows));
    case RowAccessMode::kBulkRead: {
      BOLT_CHECK(rowRanges_.empty() == false);
      BOLT_CHECK(bulkSession_.has_value());
      auto ranges = getSegmentRanges(partitionOffset, numRows);
      return exec::bm::ScopedLoadedRows::borrowed(
          bulkSession_->loadRows({ranges.data(), ranges.size()}));
    }
    case RowAccessMode::kWindowRead:
      BOLT_CHECK(readSession_.has_value());
#ifndef NDEBUG
      recordLoadedRows(numRows);
#endif
      BOLT_CHECK(!rowRanges_.empty());
      {
        auto ranges = getSegmentRanges(partitionOffset, numRows);
        return readSession_->loadRowsScoped({ranges.data(), ranges.size()});
      }
    case RowAccessMode::kUndecided:
      BOLT_UNREACHABLE();
  }
  BOLT_UNREACHABLE();
}

std::vector<const char*> BmWindowPartition::loadResidentRows(
    vector_size_t partitionOffset,
    vector_size_t numRows) const {
  std::vector<const char*> rows;
  rows.reserve(numRows);
  for (auto i = 0; i < numRows; ++i) {
    rows.push_back(residentRows_[partitionOffset + i]);
  }
  return rows;
}

const char* const* BmWindowPartition::residentRowsData(
    vector_size_t partitionOffset) const {
  BOLT_CHECK_LE(partitionOffset, numRows());
  return reinterpret_cast<const char* const*>(
      residentRows_.data() + partitionOffset);
}

std::vector<exec::bm::SegmentRowRange> BmWindowPartition::getSegmentRanges(
    vector_size_t partitionOffset,
    vector_size_t numRows) const {
  BOLT_CHECK_LE(partitionOffset + numRows, this->numRows());
  std::vector<exec::bm::SegmentRowRange> ranges;
  if (numRows == 0) {
    return ranges;
  }

  const auto requestedBegin = partitionOffset;
  const auto requestedEnd = partitionOffset + numRows;
  vector_size_t partitionBegin = 0;
  for (const auto& range : rowRanges_) {
    const auto partitionEnd =
        partitionBegin + static_cast<vector_size_t>(range.count);
    if (partitionEnd <= requestedBegin) {
      partitionBegin = partitionEnd;
      continue;
    }
    if (partitionBegin >= requestedEnd) {
      break;
    }

    const auto overlapBegin = std::max(partitionBegin, requestedBegin);
    const auto overlapEnd = std::min(partitionEnd, requestedEnd);
    const auto localOffset = overlapBegin - partitionBegin;
    exec::bm::SegmentRowRange selected;
    selected.segment = range.segment;
    selected.begin =
        static_cast<exec::bm::RowNumber>(range.begin + localOffset);
    selected.count =
        static_cast<exec::bm::RowNumber>(overlapEnd - overlapBegin);
    ranges.push_back(selected);
    partitionBegin = partitionEnd;
  }
  uint64_t selectedRows = 0;
  for (const auto& range : ranges) {
    selectedRows += range.count;
  }
  BOLT_CHECK_EQ(selectedRows, numRows);
  return ranges;
}

uint64_t BmWindowPartition::reclaimReadChunks(uint64_t targetBytes) const {
  uint64_t reclaimedBytes = 0;
  if (rowAccessMode_ == RowAccessMode::kWindowRead &&
      readSession_.has_value()) {
#ifndef NDEBUG
    recordReclaimReadChunks();
#endif
    reclaimedBytes = readSession_->evictLoadedChunks(targetBytes);
  }
  return reclaimedBytes;
}

VectorPtr BmWindowPartition::extractColumnFromRows(
    const std::vector<const char*>& rows,
    int32_t physicalColumn) const {
  auto result = BaseVector::create(
      schema_->physicalTypes[physicalColumn], rows.size(), pool_);
  if (!rows.empty()) {
    data_->extractColumnResident(
        rows.data(), rows.size(), physicalColumn, result);
  }
  return result;
}

vector_size_t BmWindowPartition::peerStartAtOrBeforeFromMetadata(
    vector_size_t row) const {
  BOLT_CHECK_LT(row, numRows());
  if (row == 0 || peerStartBits_.empty()) {
    return 0;
  }

  const auto end = std::min<vector_size_t>(
      row + 1, static_cast<vector_size_t>(peerStartBits_.size() * 64));
  if (end <= 1) {
    return 0;
  }
  const auto found =
      bits::findLastBit(peerStartBits_.data(), 1, static_cast<int32_t>(end));
  return found < 0 ? 0 : static_cast<vector_size_t>(found);
}

vector_size_t BmWindowPartition::nextPeerStartFromMetadata(
    vector_size_t row) const {
  BOLT_CHECK_LT(row, numRows());
  if (peerStartBits_.empty() || row + 1 >= numRows()) {
    return numRows();
  }

  const auto begin = row + 1;
  const auto end = std::min<vector_size_t>(
      numRows(), static_cast<vector_size_t>(peerStartBits_.size() * 64));
  if (begin >= end) {
    return numRows();
  }
  const auto found = bits::findFirstBit(
      peerStartBits_.data(),
      static_cast<int32_t>(begin),
      static_cast<int32_t>(end));
  return found < 0 ? numRows() : static_cast<vector_size_t>(found);
}

void BmWindowPartition::extractRowsToVector(
    const std::vector<const char*>& rows,
    int32_t physicalColumn,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) const {
  extractRowsToVector(
      rows.data(),
      rows.size(),
      physicalColumn,
      resultOffset,
      result,
      exactSize);
}

void BmWindowPartition::extractRowsToVector(
    const char* const* rows,
    vector_size_t numRows,
    int32_t physicalColumn,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) const {
  if (numRows == 0) {
    result->resize(resultOffset);
    return;
  }

  data_->extractColumnResident(
      rows, numRows, physicalColumn, resultOffset, result, exactSize);
}

void BmWindowPartition::extractColumn(
    int32_t columnIndex,
    vector_size_t partitionOffset,
    vector_size_t numRows,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) const {
  if (ensureAccessMode() == RowAccessMode::kResidentRows) {
    extractRowsToVector(
        residentRowsData(partitionOffset),
        numRows,
        inputMapping_[columnIndex],
        resultOffset,
        result,
        exactSize);
    return;
  }
  if (ensureAccessMode() == RowAccessMode::kWindowRead) {
    BOLT_CHECK_LE(partitionOffset + numRows, this->numRows());
    if (numRows == 0) {
      result->resize(resultOffset);
      return;
    }
    BOLT_CHECK(readSession_.has_value());
    auto ranges = getSegmentRanges(partitionOffset, numRows);
    forEachWindowReadChunk(
        {ranges.data(), ranges.size()},
        *readSession_,
        [&](const char* const* rows,
            vector_size_t count,
            vector_size_t offset) {
          extractRowsToVector(
              rows,
              count,
              inputMapping_[columnIndex],
              resultOffset + offset,
              result,
              exactSize);
        });
    return;
  }

  auto rows = loadRows(partitionOffset, numRows);
  extractRowsToVector(
      rows.data(),
      rows.size(),
      inputMapping_[columnIndex],
      resultOffset,
      result,
      exactSize);
}

void BmWindowPartition::extractColumn(
    int32_t columnIndex,
    folly::Range<const vector_size_t*> rowNumbers,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) const {
  const auto mode = ensureAccessMode();
  if (mode == RowAccessMode::kResidentRows) {
#ifndef NDEBUG
    recordRowNumberResidentExtract(rowNumbers.size());
#endif
    data_->extractColumnResident(
        residentRowsData(0),
        rowNumbers,
        inputMapping_[columnIndex],
        resultOffset,
        result,
        exactSize);
    return;
  }

  const auto resultSize = resultOffset + rowNumbers.size();
  if (result->size() != resultSize) {
    result->resize(resultSize);
  }

  BOLT_CHECK(!rowRanges_.empty());
  std::vector<const char*> selectedRows;
  std::vector<vector_size_t> selectedPositions;
  std::vector<exec::bm::SegmentRowRange> selectedRanges;
  selectedPositions.reserve(rowNumbers.size());

  VectorPtr repeatedValue;
  auto copyRepeatedRow = [&](vector_size_t position,
                             vector_size_t rowNumber,
                             vector_size_t runRows) {
    if (!repeatedValue) {
      repeatedValue =
          BaseVector::create(schema_->logicalTypes[columnIndex], 1, pool_);
    } else {
      BaseVector::prepareForReuse(repeatedValue, 1);
    }
    extractColumn(columnIndex, rowNumber, 1, 0, repeatedValue, false);
    for (auto offset = 0; offset < runRows; ++offset) {
      result->copy(repeatedValue.get(), resultOffset + position + offset, 0, 1);
    }
  };

  for (auto i = 0; i < rowNumbers.size();) {
    const auto rowNumber = rowNumbers[i];
    if (rowNumber < 0) {
      result->setNull(resultOffset + i, true);
      ++i;
      continue;
    }
    BOLT_CHECK_LT(rowNumber, this->numRows());

    vector_size_t repeatRows = 1;
    while (i + repeatRows < rowNumbers.size() &&
           rowNumbers[i + repeatRows] == rowNumber) {
      ++repeatRows;
    }
    if (repeatRows >= kDirectRowNumberRunRows) {
      copyRepeatedRow(i, rowNumber, repeatRows);
      i += repeatRows;
      continue;
    }

    vector_size_t runRows = 1;
    while (i + runRows < rowNumbers.size()) {
      const auto nextRowNumber = rowNumbers[i + runRows];
      if (nextRowNumber < 0 || nextRowNumber != rowNumber + runRows) {
        break;
      }
      BOLT_CHECK_LT(nextRowNumber, this->numRows());
      ++runRows;
    }

    if (runRows >= kDirectRowNumberRunRows) {
      extractColumn(
          columnIndex, rowNumber, runRows, resultOffset + i, result, false);
      if (result->size() < resultSize) {
        result->resize(resultSize, false);
      }
    } else {
      for (auto offset = 0; offset < runRows; ++offset) {
        selectedPositions.push_back(i + offset);
      }
    }
    i += runRows;
  }

  if (!selectedPositions.empty()) {
    const auto bySourceRow = [&](vector_size_t a, vector_size_t b) {
      return rowNumbers[a] < rowNumbers[b];
    };
    if (mode == RowAccessMode::kWindowRead &&
        !std::is_sorted(
            selectedPositions.begin(), selectedPositions.end(), bySourceRow)) {
      boost::sort::pdqsort(
          selectedPositions.begin(), selectedPositions.end(), bySourceRow);
    }
    selectedRanges.reserve(selectedPositions.size());
    for (const auto pos : selectedPositions) {
      selectedRanges.push_back(singleRowRange(rowRanges_, rowNumbers[pos]));
    }
  }

  if (mode == RowAccessMode::kWindowRead && !selectedRanges.empty()) {
    BOLT_CHECK(readSession_.has_value());
    VectorPtr temp;
    std::vector<BaseVector::CopyRange> copyRanges;
    readSession_->forEachSelectedChunk(
        {selectedRanges.data(), selectedRanges.size()},
        [&](const exec::bm::ScopedLoadedRows& loaded, size_t begin) {
          const auto count = static_cast<vector_size_t>(loaded.size());
#ifndef NDEBUG
          recordLoadedRows(count);
#endif
          if (!temp) {
            temp = BaseVector::create(
                schema_->logicalTypes[columnIndex], count, result->pool());
          } else {
            BaseVector::prepareForReuse(temp, count);
          }
          data_->extractColumnResident(
              loaded.data(),
              count,
              inputMapping_[columnIndex],
              temp,
              exactSize);
          copyRanges.resize(count);
          for (vector_size_t i = 0; i < count; ++i) {
            copyRanges[i] = {i, resultOffset + selectedPositions[begin + i], 1};
          }
          result->copyRanges(temp.get(), copyRanges);
        });
    if (result->size() != resultSize) {
      result->resize(resultSize, false);
    }
    return;
  }

  if (mode == RowAccessMode::kBulkRead && !selectedRanges.empty()) {
    BOLT_CHECK(bulkSession_.has_value());
    selectedRows =
        bulkSession_->loadRows({selectedRanges.data(), selectedRanges.size()});
  }

  if (!selectedRows.empty()) {
    auto temp = BaseVector::create(
        schema_->logicalTypes[columnIndex],
        selectedRows.size(),
        result->pool());
    data_->extractColumnResident(
        selectedRows.data(),
        selectedRows.size(),
        inputMapping_[columnIndex],
        temp,
        exactSize);
    for (auto i = 0; i < selectedPositions.size(); ++i) {
      result->copy(temp.get(), resultOffset + selectedPositions[i], i, 1);
    }
  }
  if (result->size() != resultSize) {
    result->resize(resultSize, false);
  }
}

bool BmWindowPartition::copyCachedNulls(
    int32_t physicalColumn,
    vector_size_t partitionOffset,
    vector_size_t numRows,
    const BufferPtr& nullsBuffer) const {
  if (physicalColumn >= nullsCache_.size()) {
    return false;
  }
  const auto& cache = nullsCache_[physicalColumn];
  if (!cache.valid || cache.partitionOffset != partitionOffset ||
      cache.numRows != numRows) {
    return false;
  }

  bits::copyBits(
      cache.nulls->as<uint64_t>(),
      0,
      nullsBuffer->asMutable<uint64_t>(),
      0,
      numRows);
  return true;
}

void BmWindowPartition::cacheNulls(
    int32_t physicalColumn,
    vector_size_t partitionOffset,
    vector_size_t numRows,
    const BufferPtr& nullsBuffer) const {
  if (numRows < kCachedNullsMinRows ||
      physicalColumn >= schema_->physicalTypes.size()) {
    return;
  }
  if (nullsCache_.empty()) {
    nullsCache_.resize(schema_->physicalTypes.size());
  }

  auto& cache = nullsCache_[physicalColumn];
  cache.valid = true;
  cache.partitionOffset = partitionOffset;
  cache.numRows = numRows;
  cache.nulls = AlignedBuffer::allocate<bool>(numRows, pool_);
  bits::copyBits(
      nullsBuffer->as<uint64_t>(),
      0,
      cache.nulls->asMutable<uint64_t>(),
      0,
      numRows);
}

void BmWindowPartition::extractNulls(
    int32_t columnIndex,
    vector_size_t partitionOffset,
    vector_size_t numRows,
    const BufferPtr& nullsBuffer) const {
  BOLT_DCHECK(nullsBuffer->size() >= bits::nbytes(numRows));
  const auto physicalColumn = inputMapping_[columnIndex];
  if (copyCachedNulls(physicalColumn, partitionOffset, numRows, nullsBuffer)) {
    return;
  }

  auto* rawNulls = nullsBuffer->asMutable<uint64_t>();
  bits::fillBits(rawNulls, 0, numRows, false);
  if (numRows == 0) {
    return;
  }

  if (ensureAccessMode() == RowAccessMode::kResidentRows) {
    BufferPtr batchNulls;
    vector_size_t offset = 0;
    while (offset < numRows) {
      const auto batchRows =
          std::min<vector_size_t>(kExtractNullsBatchRows, numRows - offset);
#ifndef NDEBUG
      recordExtractNullBatch(batchRows);
#endif

      if (offset == 0 && batchRows == numRows) {
        data_->extractNullsResident(
            residentRowsData(partitionOffset),
            batchRows,
            physicalColumn,
            nullsBuffer);
      } else {
        if (!batchNulls) {
          batchNulls =
              AlignedBuffer::allocate<bool>(kExtractNullsBatchRows, pool_);
        }
        data_->extractNullsResident(
            residentRowsData(partitionOffset + offset),
            batchRows,
            physicalColumn,
            batchNulls);
        bits::copyBits(
            batchNulls->as<uint64_t>(), 0, rawNulls, offset, batchRows);
      }

      offset += batchRows;
    }
    cacheNulls(physicalColumn, partitionOffset, numRows, nullsBuffer);
    return;
  }

  BufferPtr batchNulls;
  vector_size_t offset = 0;
  while (offset < numRows) {
    const auto maxBatchRows =
        std::min<vector_size_t>(kExtractNullsBatchRows, numRows - offset);
    exec::bm::ScopedLoadedRows rows;
    if (ensureAccessMode() == RowAccessMode::kWindowRead) {
      BOLT_CHECK(readSession_.has_value());
      const auto ranges =
          getSegmentRanges(partitionOffset + offset, maxBatchRows);
      rows = readSession_->loadChunkBoundedRowsScoped(ranges.front());
#ifndef NDEBUG
      recordLoadedRows(rows.size());
#endif
    } else {
      rows = loadRows(partitionOffset + offset, maxBatchRows);
    }
    const auto batchRows = static_cast<vector_size_t>(rows.size());
#ifndef NDEBUG
    recordExtractNullBatch(batchRows);
#endif

    if (offset == 0 && batchRows == numRows) {
      data_->extractNullsResident(
          rows.data(), rows.size(), physicalColumn, nullsBuffer);
    } else {
      if (!batchNulls) {
        batchNulls =
            AlignedBuffer::allocate<bool>(kExtractNullsBatchRows, pool_);
      }
      data_->extractNullsResident(
          rows.data(), rows.size(), physicalColumn, batchNulls);
      bits::copyBits(
          batchNulls->as<uint64_t>(), 0, rawNulls, offset, batchRows);
    }

    offset += batchRows;
  }
  cacheNulls(physicalColumn, partitionOffset, numRows, nullsBuffer);
}

void BmWindowPartition::extractInputColumns(
    vector_size_t partitionOffset,
    vector_size_t numRows,
    vector_size_t resultOffset,
    folly::Range<const VectorPtr*> results,
    bool exactSize) const {
  BOLT_CHECK_LE(results.size(), inputMapping_.size());
  if (results.empty()) {
    return;
  }
  if (numRows == 0) {
    for (const auto& result : results) {
      result->resize(resultOffset);
    }
    return;
  }

  const auto extractAllColumns = [&](const char* const* rows,
                                     vector_size_t rowsCount,
                                     vector_size_t outputOffset) {
    for (auto column = 0; column < results.size(); ++column) {
      extractRowsToVector(
          rows,
          rowsCount,
          inputMapping_[column],
          outputOffset,
          results[column],
          exactSize);
    }
  };

  const auto mode = ensureAccessMode();
  if (mode == RowAccessMode::kResidentRows) {
    extractAllColumns(residentRowsData(partitionOffset), numRows, resultOffset);
    return;
  }
  if (mode == RowAccessMode::kBulkRead) {
    auto rows = loadRows(partitionOffset, numRows);
    extractAllColumns(rows.data(), rows.size(), resultOffset);
    return;
  }

  BOLT_CHECK(mode == RowAccessMode::kWindowRead);
  BOLT_CHECK(readSession_.has_value());
  const bool releaseConsumedChunks = canReleaseConsumedChunks_ &&
      results.size() == inputMapping_.size() &&
      partitionOffset == consumedInputRows_;
  auto ranges = getSegmentRanges(partitionOffset, numRows);
  vector_size_t rowsExtracted = 0;
  for (auto range : ranges) {
    while (range.count > 0) {
      auto rows = readSession_->loadChunkBoundedRowsScoped(range);
#ifndef NDEBUG
      recordLoadedRows(rows.size());
#endif
      for (vector_size_t batchOffset = 0; batchOffset < rows.size();
           batchOffset += kWindowReadExtractBatchRows) {
        const auto numBatchRows = std::min<vector_size_t>(
            kWindowReadExtractBatchRows, rows.size() - batchOffset);
        extractAllColumns(
            rows.data() + batchOffset,
            numBatchRows,
            resultOffset + rowsExtracted + batchOffset);
      }
      const auto loadedRows = static_cast<exec::bm::RowNumber>(rows.size());
      if (releaseConsumedChunks) {
        // All future window results come from cached aggregates. Original
        // columns now own their contents, so a fully consumed chunk can be
        // destroyed before loading the next chunk instead of being written
        // back by memory reclamation. End this batch's lease first.
        rows.reset();
        readSession_->releaseConsumedChunk(
            {range.segment, range.begin, loadedRows});
        consumedInputRows_ += loadedRows;
      }
      rowsExtracted += loadedRows;
      range.begin += loadedRows;
      range.count -= loadedRows;
    }
  }
  BOLT_CHECK_EQ(rowsExtracted, numRows);
}

void BmWindowPartition::extractColumns(
    folly::Range<const column_index_t*> columnIndices,
    vector_size_t partitionOffset,
    vector_size_t numRows,
    folly::Range<const VectorPtr*> results,
    bool exactSize) const {
  BOLT_CHECK_EQ(columnIndices.size(), results.size());
  if (ensureAccessMode() == RowAccessMode::kResidentRows) {
    const auto* rows = residentRowsData(partitionOffset);
    for (auto i = 0; i < columnIndices.size(); ++i) {
      extractRowsToVector(
          rows,
          numRows,
          inputMapping_[columnIndices[i]],
          0,
          results[i],
          exactSize);
    }
    return;
  }
  if (ensureAccessMode() == RowAccessMode::kWindowRead) {
    BOLT_CHECK_LE(partitionOffset + numRows, this->numRows());
    if (numRows == 0) {
      for (const auto& result : results) {
        result->resize(0);
      }
      return;
    }
    if (columnIndices.empty()) {
      return;
    }
    BOLT_CHECK(readSession_.has_value());
    auto ranges = getSegmentRanges(partitionOffset, numRows);
    forEachWindowReadChunk(
        {ranges.data(), ranges.size()},
        *readSession_,
        [&](const char* const* rows,
            vector_size_t count,
            vector_size_t offset) {
          for (auto i = 0; i < columnIndices.size(); ++i) {
            extractRowsToVector(
                rows,
                count,
                inputMapping_[columnIndices[i]],
                offset,
                results[i],
                exactSize);
          }
        });
    return;
  }

  auto rows = loadRows(partitionOffset, numRows);
  for (auto i = 0; i < columnIndices.size(); ++i) {
    extractRowsToVector(
        rows.data(),
        rows.size(),
        inputMapping_[columnIndices[i]],
        0,
        results[i],
        exactSize);
  }
}

std::pair<vector_size_t, vector_size_t> BmWindowPartition::computePeerBuffers(
    vector_size_t start,
    vector_size_t end,
    vector_size_t prevPeerStart,
    vector_size_t prevPeerEnd,
    vector_size_t* rawPeerStarts,
    vector_size_t* rawPeerEnds) const {
  BOLT_CHECK_LE(start, end);
  BOLT_CHECK_LE(end, numRows());
  if (start == end) {
    return {prevPeerStart, prevPeerEnd};
  }

  if (sortKeyInfo_.empty()) {
    const auto lastPartitionRow = numRows() - 1;
    for (auto i = start, j = 0; i < end; ++i, ++j) {
      rawPeerStarts[j] = 0;
      rawPeerEnds[j] = lastPartitionRow;
    }
    return {0, numRows()};
  }

  if (peerBoundaryMode_ == BmPeerBoundaryMode::kNotNeeded) {
    for (auto i = start, j = 0; i < end; ++i, ++j) {
      rawPeerStarts[j] = i;
      rawPeerEnds[j] = i;
    }
    return {end - 1, end};
  }

  BOLT_CHECK(
      peerBoundaryMode_ == BmPeerBoundaryMode::kPrecomputed,
      "Unexpected BM peer boundary mode");
  auto peerStart = prevPeerStart;
  auto peerEnd = prevPeerEnd;
  for (auto i = start, j = 0; i < end; ++i, ++j) {
    if (i == 0 || i < peerStart || i >= peerEnd) {
      peerStart = peerStartAtOrBeforeFromMetadata(i);
      peerEnd = nextPeerStartFromMetadata(peerStart);
    }
    rawPeerStarts[j] = peerStart;
    rawPeerEnds[j] = peerEnd - 1;
  }
  return {peerStart, peerEnd};
}

void BmWindowPartition::computeKRangeFrameBounds(
    bool isStartBound,
    bool isPreceding,
    column_index_t frameColumn,
    vector_size_t startRow,
    vector_size_t numRows,
    const vector_size_t* rawPeerStarts,
    vector_size_t* rawFrameBounds) const {
  BmRangeFrameBounds::compute(
      *this,
      isStartBound,
      isPreceding,
      frameColumn,
      startRow,
      numRows,
      rawPeerStarts,
      rawFrameBounds);
}

} // namespace bytedance::bolt::exec::window
