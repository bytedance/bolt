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

#include "bolt/exec/bm/BmRangeFrameBounds.h"

#include "bolt/exec/bm/BmWindowPartition.h"

#include <algorithm>
#include <optional>

namespace bytedance::bolt::exec::window {
namespace {

constexpr vector_size_t kWindowReadBatchRows = 1024;
constexpr vector_size_t kRangeSearchInitialBatchRows = 128;

} // namespace

template <typename BoundTest>
vector_size_t BmRangeFrameBounds::searchFrameValue(
    const BmWindowPartition& partition,
    const SearchParams<BoundTest>& params,
    vector_size_t start,
    column_index_t orderByPhysicalColumn,
    column_index_t framePhysicalColumn,
    const char* frameRow) {
  const auto order = partition.sortKeyInfo()[0].second;
  const CompareFlags flags{
      .nullsFirst = order.isNullsFirst(),
      .ascending = order.isAscending(),
      .equalsOnly = false};

  auto checkRow =
      [&](const char* orderRow,
          vector_size_t logicalRow) -> std::optional<vector_size_t> {
    const auto compareResult = partition.data_->compare(
        orderRow, frameRow, orderByPhysicalColumn, framePhysicalColumn, flags);

    if (compareResult == 0 && params.firstMatch) {
      return logicalRow;
    }

    if (params.boundTest(compareResult)) {
      return params.firstMatch ? logicalRow : logicalRow - params.step;
    }

    return std::nullopt;
  };

  if (params.step == 1) {
    auto scan = start;
    while (scan < partition.numRows()) {
      const auto batchLimit =
          scan == start ? kRangeSearchInitialBatchRows : kWindowReadBatchRows;
      const auto batchRows =
          std::min<vector_size_t>(batchLimit, partition.numRows() - scan);
      exec::bm::ScopedLoadedRows loadedRows;
      const char* const* rows;
      if (partition.ensureAccessMode() ==
          BmWindowPartition::RowAccessMode::kResidentRows) {
        rows = partition.residentRowsData(scan);
      } else {
        loadedRows = partition.loadRows(scan, batchRows);
        rows = loadedRows.data();
      }
      for (auto i = 0; i < batchRows; ++i) {
        if (auto bound = checkRow(rows[i], scan + i)) {
          return *bound;
        }
      }
      scan += batchRows;
    }
  } else {
    auto scanEnd = start + 1;
    while (scanEnd > 0) {
      const auto batchLimit = scanEnd == start + 1
          ? kRangeSearchInitialBatchRows
          : kWindowReadBatchRows;
      const auto scanBegin = scanEnd > batchLimit ? scanEnd - batchLimit : 0;
      const auto batchRows = scanEnd - scanBegin;
      exec::bm::ScopedLoadedRows loadedRows;
      const char* const* rows;
      if (partition.ensureAccessMode() ==
          BmWindowPartition::RowAccessMode::kResidentRows) {
        rows = partition.residentRowsData(scanBegin);
      } else {
        loadedRows = partition.loadRows(scanBegin, batchRows);
        rows = loadedRows.data();
      }
      for (int32_t i = batchRows - 1; i >= 0; --i) {
        const auto logicalRow = scanBegin + i;
        if (auto bound = checkRow(rows[i], logicalRow)) {
          return *bound;
        }
      }
      scanEnd = scanBegin;
    }
  }

  return params.step == 1 ? partition.numRows() + 1 : -1;
}

void BmRangeFrameBounds::updateWindowReadBounds(
    const BmWindowPartition& partition,
    bool isStartBound,
    bool isPreceding,
    column_index_t frameColumn,
    vector_size_t startRow,
    vector_size_t numRows,
    const vector_size_t* rawPeerBounds,
    vector_size_t* rawFrameBounds) {
  const auto orderByPhysicalColumn = partition.sortKeyInfo()[0].first;
  const auto& mapping = partition.inputMapping_;
  const auto orderIt =
      std::find(mapping.begin(), mapping.end(), orderByPhysicalColumn);
  BOLT_DCHECK(orderIt != mapping.end());
  const auto orderColumn =
      static_cast<column_index_t>(orderIt - mapping.begin());

  const auto& types = partition.schema_->logicalTypes;
  const auto order = partition.sortKeyInfo()[0].second;
  const CompareFlags flags{
      .nullsFirst = order.isNullsFirst(),
      .ascending = order.isAscending(),
      .equalsOnly = false};

  // Copy only the sort key and precomputed frame target by chunk. Holding row
  // pointers for the whole batch would keep unrelated payload columns pinned
  // until every bound has been resolved.
  const column_index_t columns[]{orderColumn, frameColumn};
  VectorPtr extracted[]{
      BaseVector::create(types[orderColumn], numRows, partition.pool_),
      BaseVector::create(types[frameColumn], numRows, partition.pool_)};
  partition.extractColumns({columns, 2}, startRow, numRows, {extracted, 2});
  auto& orderKeys = extracted[0];
  const auto& targetKeys = extracted[1];

  // Under `flags`, partition rows are sorted in non-decreasing order:
  // - Start bound: first row with order >= target (lower_bound: cmp >= 0).
  // - End bound:   last row with order <= target, i.e. one before the first
  //                row with order > target (upper_bound - 1: cmp > 0).
  // Thus `isPastBound(j)` is monotonically [false..., true...] left-to-right
  // within every block:
  // - PRECEDING scans blocks right-to-left until the block's left edge reaches
  //   `false` (`!isPastBound(left)`).
  // - FOLLOWING scans blocks left-to-right until the block's right edge reaches
  //   `true` (`isPastBound(right - 1)`).
  const auto resolveInBlock = [&](const BaseVector& orderBlock,
                                  vector_size_t blockStartRow,
                                  vector_size_t row) {
    const auto currentRow = startRow + row;
    vector_size_t left =
        isPreceding ? 0 : std::max(currentRow - blockStartRow, 0);
    vector_size_t right = isPreceding
        ? std::min(currentRow - blockStartRow + 1, orderBlock.size())
        : orderBlock.size();

    const auto isPastBound = [&](vector_size_t j) {
      const auto cmp =
          orderBlock.compare(targetKeys.get(), j, row, flags).value();
      return isStartBound ? (cmp >= 0) : (cmp > 0);
    };

    const bool crossedInBlock =
        isPreceding ? !isPastBound(left) : isPastBound(right - 1);
    if (!crossedInBlock) {
      return false;
    }

    while (left < right) {
      const auto mid = left + (right - left) / 2;
      if (isPastBound(mid)) {
        right = mid;
      } else {
        left = mid + 1;
      }
    }
    const auto firstPastRow = blockStartRow + left;
    rawFrameBounds[row] = isStartBound ? firstPastRow : firstPastRow - 1;
    return true;
  };

  const vector_size_t outOfPartitionBound =
      isPreceding ? -1 : partition.numRows() + 1;
  std::vector<vector_size_t> pendingRows;
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (targetKeys->isNullAt(row)) {
      rawFrameBounds[row] = rawPeerBounds[row];
    } else if (!resolveInBlock(*orderKeys, startRow, row)) {
      rawFrameBounds[row] = outOfPartitionBound;
      pendingRows.push_back(row);
    }
  }

  vector_size_t searchEdge = isPreceding ? startRow : startRow + numRows;
  while (!pendingRows.empty() &&
         (isPreceding ? searchEdge > 0 : searchEdge < partition.numRows())) {
    const vector_size_t blockRows = std::min(
        kWindowReadBatchRows,
        isPreceding ? searchEdge : partition.numRows() - searchEdge);
    const vector_size_t blockStartRow =
        isPreceding ? searchEdge - blockRows : searchEdge;
    BaseVector::prepareForReuse(orderKeys, blockRows);
    partition.extractColumn(
        orderColumn, blockStartRow, blockRows, 0, orderKeys);
    std::erase_if(pendingRows, [&](vector_size_t row) {
      return resolveInBlock(*orderKeys, blockStartRow, row);
    });
    searchEdge = isPreceding ? blockStartRow : blockStartRow + blockRows;
  }
}

template <typename BoundTest>
void BmRangeFrameBounds::updateKRangeFrameBounds(
    const BmWindowPartition& partition,
    const SearchParams<BoundTest>& params,
    column_index_t frameColumn,
    vector_size_t startRow,
    vector_size_t numRows,
    const vector_size_t* rawPeerBounds,
    vector_size_t* rawFrameBounds) {
  const auto orderByPhysicalColumn = partition.sortKeyInfo()[0].first;
  const auto framePhysicalColumn = partition.inputMapping_[frameColumn];
  exec::bm::ScopedLoadedRows loadedFrameRows;
  const char* const* frameRows;
  if (partition.ensureAccessMode() ==
      BmWindowPartition::RowAccessMode::kResidentRows) {
    frameRows = partition.residentRowsData(startRow);
  } else {
    loadedFrameRows = partition.loadRows(startRow, numRows);
    frameRows = loadedFrameRows.data();
  }

  for (auto i = 0; i < numRows; ++i) {
    const auto currentRow = startRow + i;
    if (partition.data_->isNull(frameRows[i], framePhysicalColumn)) {
      rawFrameBounds[i] = rawPeerBounds[i];
    } else {
      rawFrameBounds[i] = searchFrameValue(
          partition,
          params,
          currentRow,
          orderByPhysicalColumn,
          framePhysicalColumn,
          frameRows[i]);
    }
  }
}

void BmRangeFrameBounds::compute(
    const BmWindowPartition& partition,
    bool isStartBound,
    bool isPreceding,
    column_index_t frameColumn,
    vector_size_t startRow,
    vector_size_t numRows,
    const vector_size_t* rawPeerBounds,
    vector_size_t* rawFrameBounds) {
  if (partition.ensureAccessMode() ==
      BmWindowPartition::RowAccessMode::kWindowRead) {
    updateWindowReadBounds(
        partition,
        isStartBound,
        isPreceding,
        frameColumn,
        startRow,
        numRows,
        rawPeerBounds,
        rawFrameBounds);
    return;
  }

  using BoundTest = bool (*)(int);
  if (isPreceding) {
    updateKRangeFrameBounds(
        partition,
        SearchParams<BoundTest>{
            !isStartBound,
            -1,
            [](int compareResult) -> bool { return compareResult < 0; }},
        frameColumn,
        startRow,
        numRows,
        rawPeerBounds,
        rawFrameBounds);
  } else {
    updateKRangeFrameBounds(
        partition,
        SearchParams<BoundTest>{
            isStartBound,
            1,
            [](int compareResult) -> bool { return compareResult > 0; }},
        frameColumn,
        startRow,
        numRows,
        rawPeerBounds,
        rawFrameBounds);
  }
}

} // namespace bytedance::bolt::exec::window
