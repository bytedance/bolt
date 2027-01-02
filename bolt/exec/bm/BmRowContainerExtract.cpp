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
#include "bolt/common/base/SimdUtil.h"
#include "bolt/exec/ContainerRowSerde.h"
#include "bolt/type/HugeInt.h"

#include <folly/Portability.h>
#include <folly/ScopeGuard.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace bytedance::bolt::exec::bm {
namespace {

constexpr vector_size_t kRowPrefetchDistance = 16;
constexpr vector_size_t kPayloadPrefetchDistance = 8;
constexpr vector_size_t kStringPrefetchDistance = 24;

class SingleRangeByteInputStream final : public ByteInputStream {
 public:
  SingleRangeByteInputStream() : ByteInputStream({ByteRange{nullptr, 0, 0}}) {}

  FOLLY_ALWAYS_INLINE void reset(const char* data, int32_t size) {
    ranges_[0] =
        ByteRange{reinterpret_cast<uint8_t*>(const_cast<char*>(data)), size, 0};
    current_ = ranges_.data();
  }
};

template <TypeKind Kind, typename T>
FOLLY_ALWAYS_INLINE FlatVector<T>* asFlatVectorChecked(
    const VectorPtr& result) {
  BOLT_CHECK_NOT_NULL(result);
  BOLT_CHECK(
      result->isFlatEncoding() && result->typeKind() == Kind,
      "Expected FlatVector<{}>, got encoding {} type {}",
      mapTypeKindToName(Kind),
      result->encoding(),
      result->type()->toString());
  return result->asUnchecked<FlatVector<T>>();
}

template <typename T>
FOLLY_ALWAYS_INLINE auto mutableFlatValuesPtr(
    FlatVector<T>* flatResult,
    vector_size_t resultSize) {
  if constexpr (std::is_same_v<T, bool>) {
    return flatResult->template mutableRawValues<uint64_t>();
  } else {
    if constexpr (std::is_same_v<T, StringView>) {
      if (FOLLY_UNLIKELY(flatResult->values() == nullptr)) {
        return flatResult->mutableValues(resultSize)->template asMutable<T>();
      }
    }
    return flatResult->mutableRawValues();
  }
}

template <TypeKind Kind, typename ValuesPtr>
FOLLY_ALWAYS_INLINE void writeExtractedValue(
    ValuesPtr values,
    vector_size_t resultRow,
    const char* row,
    uint32_t offset) {
  using T = typename TypeTraits<Kind>::NativeType;
  if constexpr (std::is_same_v<T, bool>) {
    bits::setBit(
        values, resultRow, *reinterpret_cast<const bool*>(row + offset));
  } else if constexpr (Kind == TypeKind::HUGEINT) {
    values[resultRow] = HugeInt::deserialize(row + offset);
  } else {
    values[resultRow] = *reinterpret_cast<const T*>(row + offset);
  }
}

FOLLY_ALWAYS_INLINE bool isMissingRow(const char* row) {
  return row == nullptr;
}

FOLLY_ALWAYS_INLINE bool isMissingRow(
    const char* const* rows,
    vector_size_t rowNumber) {
  return rowNumber < 0 || rows[rowNumber] == nullptr;
}

FOLLY_ALWAYS_INLINE void prefetchRowCell(
    const char* row,
    const ColumnLayout& column) {
  if (FOLLY_UNLIKELY(row == nullptr)) {
    return;
  }
  const auto* cellPtr = row + column.offset;
  __builtin_prefetch(cellPtr);
  if (column.nullable) {
    const auto* nullPtr = row + column.nullByte;
    if ((reinterpret_cast<uintptr_t>(nullPtr) >> 6) !=
        (reinterpret_cast<uintptr_t>(cellPtr) >> 6)) {
      __builtin_prefetch(nullPtr);
    }
  }
}

FOLLY_ALWAYS_INLINE StringView loadStringView(const char* ptr) {
  StringView value;
  std::memcpy(&value, ptr, sizeof(value));
  return value;
}

FOLLY_ALWAYS_INLINE void prefetchPayload(
    const char* row,
    const ColumnLayout& column) {
  if (FOLLY_UNLIKELY(row == nullptr)) {
    return;
  }
  if (column.nullable && (row[column.nullByte] & column.nullMask)) {
    return;
  }
  const auto value = loadStringView(row + column.offset);
  if (!value.isInline()) {
    __builtin_prefetch(value.data());
  }
}

void deserializeComplexValue(
    SingleRangeByteInputStream& stream,
    const char* row,
    const ColumnLayout& column,
    vector_size_t resultIndex,
    BaseVector* result,
    bool exactSize) {
  const auto value = loadStringView(row + column.offset);
  stream.reset(value.data(), static_cast<int32_t>(value.size()));
  ContainerRowSerde::deserialize(stream, resultIndex, result, exactSize);
  BOLT_CHECK(stream.atEnd(), "Complex value contains trailing bytes");
}

FlatVector<StringView>* asFlatStringVectorChecked(
    const VectorPtr& result,
    TypeKind kind) {
  if (kind == TypeKind::VARCHAR) {
    return asFlatVectorChecked<TypeKind::VARCHAR, StringView>(result);
  }
  BOLT_CHECK_EQ(kind, TypeKind::VARBINARY);
  return asFlatVectorChecked<TypeKind::VARBINARY, StringView>(result);
}

template <bool ByRowNumbers>
void extractStringColumnResidentBatch(
    const char* const* rows,
    folly::Range<const vector_size_t*> rowNumbers,
    int32_t numRows,
    const ColumnLayout& column,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) {
  auto* flatResult = asFlatStringVectorChecked(result, column.type->kind());
  const auto resultSize = resultOffset + numRows;
  if (result->size() != resultSize) {
    result->resize(resultSize);
  }
  if (numRows == 0) {
    return;
  }
  result->resetDataDependentFlags(nullptr);
  if (FOLLY_UNLIKELY(flatResult->stringStats().has_value())) {
    SelectivityVector writeRows(resultSize, false);
    writeRows.setValidRange(resultOffset, resultSize, true);
    writeRows.updateBounds();
    flatResult->ensureWritable(writeRows);
  }
  BOLT_DCHECK(!flatResult->stringStats().has_value());
  auto* values = mutableFlatValuesPtr(flatResult, resultSize);

  auto rowAt = [&](vector_size_t i) -> const char* {
    if constexpr (ByRowNumbers) {
      const auto rowNumber = rowNumbers[i];
      return FOLLY_UNLIKELY(isMissingRow(rows, rowNumber)) ? nullptr
                                                           : rows[rowNumber];
    } else {
      return rows[i];
    }
  };

  auto prefetchAt = [&](vector_size_t i) {
    if (i < numRows - kStringPrefetchDistance) {
      prefetchRowCell(rowAt(i + kStringPrefetchDistance), column);
    }
  };

  size_t totalBytes = 0;
  // Pass 1: prefetch rows ahead, resolve nulls, stage StringViews in the
  // output vector, and sum non-inline payload bytes for a single allocation.
  if (FOLLY_LIKELY(!column.nullable)) {
    if (FOLLY_UNLIKELY(result->rawNulls() != nullptr)) {
      result->clearNulls(resultOffset, resultSize);
    }
    for (vector_size_t i = 0; i < numRows; ++i) {
      prefetchAt(i);
      const auto* row = rowAt(i);
      const auto resultRow = resultOffset + i;
      if (FOLLY_UNLIKELY(isMissingRow(row))) {
        result->setNull(resultRow, true);
        values[resultRow] = StringView();
        continue;
      }
      const auto value = loadStringView(row + column.offset);
      values[resultRow] = value;
      if (!value.isInline()) {
        totalBytes += value.size();
      }
    }
  } else {
    auto* nulls = result->rawNulls() ? result->mutableRawNulls() : nullptr;
    vector_size_t i = 0;
    if (nulls == nullptr) {
      for (; i < numRows; ++i) {
        prefetchAt(i);
        const auto* row = rowAt(i);
        if (isMissingRow(row) || (row[column.nullByte] & column.nullMask)) {
          nulls = result->mutableRawNulls();
          break;
        }
        const auto value = loadStringView(row + column.offset);
        values[resultOffset + i] = value;
        if (!value.isInline()) {
          totalBytes += value.size();
        }
      }
    }
    for (; i < numRows; ++i) {
      prefetchAt(i);
      const auto* row = rowAt(i);
      const auto resultRow = resultOffset + i;
      if (FOLLY_UNLIKELY(isMissingRow(row)) ||
          (row[column.nullByte] & column.nullMask)) {
        bits::setNull(nulls, resultRow, true);
        values[resultRow] = StringView();
        continue;
      }
      bits::setNull(nulls, resultRow, false);
      const auto value = loadStringView(row + column.offset);
      values[resultRow] = value;
      if (!value.isInline()) {
        totalBytes += value.size();
      }
    }
  }

  if (totalBytes == 0) {
    return;
  }

  // Pass 2: allocate one output string buffer, prefetch payloads ahead
  // without row-pointer dependency, and copy via simd::memcpy.
  auto clearStagedOnThrow = folly::makeGuard([&]() noexcept {
    std::fill_n(values + resultOffset, numRows, StringView());
  });
  auto* rawBuffer =
      flatResult->getRawStringBufferWithSpace(totalBytes, exactSize);
  clearStagedOnThrow.dismiss();
  size_t bufferOffset = 0;
  for (vector_size_t i = 0; i < numRows; ++i) {
    if (i < numRows - kStringPrefetchDistance) {
      const auto& pfVal = values[resultOffset + i + kStringPrefetchDistance];
      if (!pfVal.isInline()) {
        __builtin_prefetch(pfVal.data());
        if (pfVal.size() > 64) {
          __builtin_prefetch(pfVal.data() + 64);
        }
      }
    }
    const auto resultRow = resultOffset + i;
    const auto value = values[resultRow];
    if (!value.isInline()) {
      auto* dst = rawBuffer + bufferOffset;
      simd::memcpy(dst, value.data(), value.size());
      values[resultRow] = StringView(dst, value.size());
      bufferOffset += value.size();
    }
  }
  BOLT_DCHECK_EQ(bufferOffset, totalBytes);
}

} // namespace

void BmRowContainer::extractColumnResident(
    const char* const* rows,
    int32_t numRows,
    int32_t column,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) {
  BOLT_DCHECK_LT(column, layout_.columns().size());
  const auto& columnLayout = layout_.column(column);
  if (columnLayout.variableWidth && !layout_.storePlan(column).stringKind) {
    const auto resultSize = resultOffset + numRows;
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
    if (numRows == 0) {
      return;
    }
    SingleRangeByteInputStream stream;
    for (vector_size_t i = 0; i < numRows; ++i) {
      if (i < numRows - kRowPrefetchDistance) {
        prefetchRowCell(rows[i + kRowPrefetchDistance], columnLayout);
      }
      if (i < numRows - kPayloadPrefetchDistance) {
        prefetchPayload(rows[i + kPayloadPrefetchDistance], columnLayout);
      }
      const auto resultRow = resultOffset + i;
      if (FOLLY_UNLIKELY(isMissingRow(rows[i])) ||
          layout_.isNull(rows[i], column)) {
        result->setNull(resultRow, true);
      } else {
        deserializeComplexValue(
            stream, rows[i], columnLayout, resultRow, result.get(), exactSize);
      }
    }
    return;
  }
  if (layout_.storePlan(column).stringKind) {
    extractStringColumnResidentBatch<false>(
        rows, {}, numRows, columnLayout, resultOffset, result, exactSize);
    return;
  }
  BOLT_DYNAMIC_TYPE_DISPATCH_ALL(
      extractColumnTyped,
      types_[column]->kind(),
      rows,
      numRows,
      layout_.column(column),
      resultOffset,
      result,
      exactSize);
}

void BmRowContainer::extractColumnResident(
    const char* const* rows,
    folly::Range<const vector_size_t*> rowNumbers,
    int32_t column,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool exactSize) {
  BOLT_DCHECK_LT(column, layout_.columns().size());
  const auto& columnLayout = layout_.column(column);
  if (columnLayout.variableWidth && !layout_.storePlan(column).stringKind) {
    const auto numRows = static_cast<vector_size_t>(rowNumbers.size());
    const auto resultSize = resultOffset + numRows;
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
    if (numRows == 0) {
      return;
    }
    SingleRangeByteInputStream stream;
    for (vector_size_t i = 0; i < numRows; ++i) {
      if (i < numRows - kRowPrefetchDistance) {
        const auto pfRow = rowNumbers[i + kRowPrefetchDistance];
        if (FOLLY_LIKELY(!isMissingRow(rows, pfRow))) {
          prefetchRowCell(rows[pfRow], columnLayout);
        }
      }
      if (i < numRows - kPayloadPrefetchDistance) {
        const auto pfRow = rowNumbers[i + kPayloadPrefetchDistance];
        if (FOLLY_LIKELY(!isMissingRow(rows, pfRow))) {
          prefetchPayload(rows[pfRow], columnLayout);
        }
      }
      const auto resultRow = resultOffset + i;
      const auto rowNumber = rowNumbers[i];
      if (FOLLY_UNLIKELY(isMissingRow(rows, rowNumber)) ||
          layout_.isNull(rows[rowNumber], column)) {
        result->setNull(resultRow, true);
      } else {
        deserializeComplexValue(
            stream,
            rows[rowNumber],
            columnLayout,
            resultRow,
            result.get(),
            exactSize);
      }
    }
    return;
  }
  if (layout_.storePlan(column).stringKind) {
    extractStringColumnResidentBatch<true>(
        rows,
        rowNumbers,
        static_cast<int32_t>(rowNumbers.size()),
        columnLayout,
        resultOffset,
        result,
        exactSize);
    return;
  }
  BOLT_DYNAMIC_TYPE_DISPATCH_ALL(
      extractColumnByRowNumbersTyped,
      types_[column]->kind(),
      rows,
      rowNumbers,
      layout_.column(column),
      resultOffset,
      result,
      exactSize);
}

void BmRowContainer::extractNullsResident(
    const char* const* rows,
    int32_t numRows,
    int32_t column,
    const BufferPtr& result) {
  BOLT_DCHECK_LT(column, layout_.columns().size());
  BOLT_DCHECK(result->size() >= bits::nbytes(numRows));
  auto* rawNulls = result->asMutable<uint64_t>();
  bits::fillBits(rawNulls, 0, numRows, false);
  const auto& columnLayout = layout_.column(column);
  if (!columnLayout.nullable) {
    return;
  }

  for (vector_size_t i = 0; i < numRows; ++i) {
    bits::setBit(
        rawNulls, i, rows[i][columnLayout.nullByte] & columnLayout.nullMask);
  }
}

template <TypeKind Kind>
void BmRowContainer::extractColumnByRowNumbersTyped(
    const char* const* rows,
    folly::Range<const vector_size_t*> rowNumbers,
    const ColumnLayout& column,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool /*exactSize*/) const {
  if constexpr (
      Kind == TypeKind::UNKNOWN || !TypeTraits<Kind>::isPrimitiveType ||
      !TypeTraits<Kind>::isFixedWidth) {
    BOLT_NYI("Unsupported extract type {}", column.type->toString());
    return;
  } else {
    using T = typename TypeTraits<Kind>::NativeType;
    auto* flatResult = asFlatVectorChecked<Kind, T>(result);
    const auto numRows = static_cast<vector_size_t>(rowNumbers.size());
    const auto resultSize = resultOffset + numRows;
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
    result->resetDataDependentFlags(nullptr);
    auto* values = mutableFlatValuesPtr(flatResult, resultSize);

    if (FOLLY_LIKELY(!column.nullable)) {
      if (FOLLY_UNLIKELY(result->rawNulls() != nullptr)) {
        result->clearNulls(resultOffset, resultSize);
      }
      for (vector_size_t i = 0; i < numRows; ++i) {
        const auto resultRow = resultOffset + i;
        const auto rowNumber = rowNumbers[i];
        if (FOLLY_UNLIKELY(isMissingRow(rows, rowNumber))) {
          result->setNull(resultRow, true);
          continue;
        }
        const auto* row = rows[rowNumber];
        writeExtractedValue<Kind>(values, resultRow, row, column.offset);
      }
      return;
    }

    auto* nulls = result->rawNulls() ? result->mutableRawNulls() : nullptr;
    vector_size_t i = 0;
    // Allocate nulls only when a selected row actually needs them. Once a
    // bitmap exists, use the regular loop to overwrite this output range.
    if (nulls == nullptr) {
      for (; i < numRows; ++i) {
        const auto rowNumber = rowNumbers[i];
        if (isMissingRow(rows, rowNumber) ||
            (rows[rowNumber][column.nullByte] & column.nullMask)) {
          nulls = result->mutableRawNulls();
          break;
        }
        writeExtractedValue<Kind>(
            values, resultOffset + i, rows[rowNumber], column.offset);
      }
    }
    for (; i < numRows; ++i) {
      const auto resultRow = resultOffset + i;
      const auto rowNumber = rowNumbers[i];
      if (FOLLY_UNLIKELY(isMissingRow(rows, rowNumber))) {
        bits::setNull(nulls, resultRow, true);
        continue;
      }

      const auto* row = rows[rowNumber];
      if (FOLLY_UNLIKELY(row[column.nullByte] & column.nullMask)) {
        bits::setNull(nulls, resultRow, true);
        continue;
      }
      bits::setNull(nulls, resultRow, false);
      writeExtractedValue<Kind>(values, resultRow, row, column.offset);
    }
  }
}

template <TypeKind Kind>
void BmRowContainer::extractColumnTyped(
    const char* const* rows,
    int32_t numRows,
    const ColumnLayout& column,
    vector_size_t resultOffset,
    const VectorPtr& result,
    bool /*exactSize*/) const {
  if constexpr (
      Kind == TypeKind::UNKNOWN || !TypeTraits<Kind>::isPrimitiveType ||
      !TypeTraits<Kind>::isFixedWidth) {
    BOLT_NYI("Unsupported extract type {}", column.type->toString());
    return;
  } else {
    using T = typename TypeTraits<Kind>::NativeType;
    auto* flatResult = asFlatVectorChecked<Kind, T>(result);
    const auto resultSize = resultOffset + numRows;
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
    result->resetDataDependentFlags(nullptr);
    auto* values = mutableFlatValuesPtr(flatResult, resultSize);

    if (FOLLY_LIKELY(!column.nullable)) {
      if (FOLLY_UNLIKELY(result->rawNulls() != nullptr)) {
        result->clearNulls(resultOffset, resultSize);
      }
      for (vector_size_t i = 0; i < numRows; ++i) {
        const auto* row = rows[i];
        const auto resultRow = resultOffset + i;
        if (FOLLY_UNLIKELY(isMissingRow(row))) {
          result->setNull(resultRow, true);
          continue;
        }
        writeExtractedValue<Kind>(values, resultRow, row, column.offset);
      }
      return;
    }

    auto* nulls = result->rawNulls() ? result->mutableRawNulls() : nullptr;
    vector_size_t i = 0;
    // A nullable column can still produce an entirely non-null batch. Defer
    // bitmap allocation until the first null, preserving any existing bitmap.
    if (nulls == nullptr) {
      for (; i < numRows; ++i) {
        const auto* row = rows[i];
        if (isMissingRow(row) || (row[column.nullByte] & column.nullMask)) {
          nulls = result->mutableRawNulls();
          break;
        }
        writeExtractedValue<Kind>(values, resultOffset + i, row, column.offset);
      }
    }
    for (; i < numRows; ++i) {
      const auto* row = rows[i];
      const auto resultRow = resultOffset + i;
      if (FOLLY_UNLIKELY(isMissingRow(row)) ||
          (row[column.nullByte] & column.nullMask)) {
        bits::setNull(nulls, resultRow, true);
        continue;
      }
      bits::setNull(nulls, resultRow, false);
      writeExtractedValue<Kind>(values, resultRow, row, column.offset);
    }
  }
}

} // namespace bytedance::bolt::exec::bm
