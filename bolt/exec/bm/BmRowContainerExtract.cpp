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
#include "bolt/exec/ContainerRowSerde.h"
#include "bolt/type/HugeInt.h"

#include <folly/Portability.h>

namespace bytedance::bolt::exec::bm {
namespace {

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

template <TypeKind Kind, typename T, typename ValuesPtr>
FOLLY_ALWAYS_INLINE void writeExtractedValue(
    FlatVector<T>* result,
    ValuesPtr values,
    vector_size_t resultRow,
    const char* row,
    uint32_t offset,
    bool exactSize) {
  if constexpr (Kind == TypeKind::VARCHAR || Kind == TypeKind::VARBINARY) {
    const auto value = *reinterpret_cast<const StringView*>(row + offset);
    if (value.isInline()) {
      BOLT_DCHECK(!result->stringStats().has_value());
      values[resultRow] = value;
    } else {
      result->setStringViewValue(resultRow, value, exactSize);
    }
  } else if constexpr (std::is_same_v<T, bool>) {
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

void deserializeComplexValue(
    const char* row,
    const ColumnLayout& column,
    vector_size_t resultIndex,
    BaseVector* result,
    bool exactSize) {
  const auto value = *reinterpret_cast<const StringView*>(row + column.offset);
  ByteInputStream stream({ByteRange{
      reinterpret_cast<uint8_t*>(const_cast<char*>(value.data())),
      static_cast<int32_t>(value.size()),
      0}});
  ContainerRowSerde::deserialize(stream, resultIndex, result, exactSize);
  BOLT_CHECK(stream.atEnd(), "Complex value contains trailing bytes");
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
    for (vector_size_t i = 0; i < numRows; ++i) {
      const auto resultRow = resultOffset + i;
      if (FOLLY_UNLIKELY(isMissingRow(rows[i])) ||
          layout_.isNull(rows[i], column)) {
        result->setNull(resultRow, true);
      } else {
        deserializeComplexValue(
            rows[i], columnLayout, resultRow, result.get(), exactSize);
      }
    }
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
    const auto resultSize = resultOffset + rowNumbers.size();
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
    for (vector_size_t i = 0; i < rowNumbers.size(); ++i) {
      const auto resultRow = resultOffset + i;
      const auto rowNumber = rowNumbers[i];
      if (FOLLY_UNLIKELY(isMissingRow(rows, rowNumber)) ||
          layout_.isNull(rows[rowNumber], column)) {
        result->setNull(resultRow, true);
      } else {
        deserializeComplexValue(
            rows[rowNumber], columnLayout, resultRow, result.get(), exactSize);
      }
    }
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
    bool exactSize) const {
  if constexpr (
      Kind == TypeKind::UNKNOWN || !TypeTraits<Kind>::isPrimitiveType ||
      (!TypeTraits<Kind>::isFixedWidth && Kind != TypeKind::VARCHAR &&
       Kind != TypeKind::VARBINARY)) {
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
        writeExtractedValue<Kind>(
            flatResult, values, resultRow, row, column.offset, exactSize);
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
            flatResult,
            values,
            resultOffset + i,
            rows[rowNumber],
            column.offset,
            exactSize);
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
      writeExtractedValue<Kind>(
          flatResult, values, resultRow, row, column.offset, exactSize);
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
    bool exactSize) const {
  if constexpr (
      Kind == TypeKind::UNKNOWN || !TypeTraits<Kind>::isPrimitiveType ||
      (!TypeTraits<Kind>::isFixedWidth && Kind != TypeKind::VARCHAR &&
       Kind != TypeKind::VARBINARY)) {
    BOLT_NYI("Unsupported extract type {}", column.type->toString());
    return;
  } else {
    using T = typename TypeTraits<Kind>::NativeType;
    auto* flatResult = asFlatVectorChecked<Kind, T>(result);
    const auto resultSize = resultOffset + numRows;
    if (result->size() != resultSize) {
      result->resize(resultSize);
    }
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
        writeExtractedValue<Kind>(
            flatResult, values, resultRow, row, column.offset, exactSize);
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
        writeExtractedValue<Kind>(
            flatResult,
            values,
            resultOffset + i,
            row,
            column.offset,
            exactSize);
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
      writeExtractedValue<Kind>(
          flatResult, values, resultRow, row, column.offset, exactSize);
    }
  }
}

} // namespace bytedance::bolt::exec::bm
