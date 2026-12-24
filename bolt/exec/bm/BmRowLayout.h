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

#include "bolt/common/base/Exceptions.h"
#include "bolt/common/memory/bm/BlockDescriptor.h"
#include "bolt/type/StringView.h"
#include "bolt/type/Type.h"
#include "bolt/vector/TypeAliases.h"

#include <folly/Portability.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

namespace bytedance::bolt {
class DecodedVector;

namespace exec::bm {
class BmRowContainer;
class RowWriteContext;
} // namespace exec::bm
} // namespace bytedance::bolt

namespace bytedance::bolt::exec::bm {

struct ColumnLayout {
  // Logical type of the column.
  TypePtr type;
  // Offset of the fixed-width cell inside one row.
  uint32_t offset{0};
  // Fixed-width cell size. VARCHAR stores StringView here; payload bytes live
  // in heap blocks.
  uint32_t width{0};
  // Byte offset of the null bit inside one row.
  uint32_t nullByte{0};
  // Bit mask inside nullByte. Zero means non-nullable.
  uint8_t nullMask{0};
  // True when the physical cell is a StringView whose bytes may live in heap
  // blocks. Complex logical types use this representation as well.
  bool variableWidth{false};
  // True when the column participates in the key prefix.
  bool isKey{false};
  // Whether this column owns a null bit.
  bool nullable{false};
};

struct VariableColumnLayout {
  // Offset of StringView inside one row.
  uint32_t offset{0};
  // Null metadata duplicated here so StringView rebasing can skip null values
  // without looking up the full ColumnLayout.
  bool nullable{false};
  uint32_t nullByte{0};
  uint8_t nullMask{0};
};

struct ColumnStorePlan {
  using StoreValueFn = void (BmRowContainer::*)(
      const DecodedVector& decoded,
      vector_size_t sourceIndex,
      RowWriteContext& context,
      const ColumnStorePlan& plan);

  TypePtr type;
  TypeKind kind{TypeKind::UNKNOWN};
  uint32_t offset{0};
  uint32_t width{0};
  bool nullable{false};
  uint32_t nullByte{0};
  uint8_t nullMask{0};
  bool stringKind{false};
  bool complexKind{false};
  bool isKey{false};
  StoreValueFn storeFn{nullptr};
};

struct BmJoinMetadataOptions {
  bool nextRowPointer{false};
  bool probedFlag{false};
  bool cachedHash{false};
};

// Computes the fixed row layout used by BmRowContainer. This class owns no row
// memory; it only describes offsets, widths, and null-bit placement.
class BmRowLayout {
 public:
  BmRowLayout() = default;

  BmRowLayout(
      const std::vector<TypePtr>& types,
      const std::vector<bool>& nullable,
      uint32_t numKeyColumns,
      uint32_t rowBlockSize,
      BmJoinMetadataOptions joinMetadata = {});

  FOLLY_ALWAYS_INLINE const ColumnLayout& column(int32_t column) const {
    return columns_[column];
  }

  FOLLY_ALWAYS_INLINE const std::vector<ColumnLayout>& columns() const {
    return columns_;
  }

  FOLLY_ALWAYS_INLINE const std::vector<VariableColumnLayout>& variableColumns()
      const {
    return variableColumns_;
  }

  FOLLY_ALWAYS_INLINE const ColumnStorePlan& storePlan(int32_t column) const {
    return storePlans_[column];
  }

  FOLLY_ALWAYS_INLINE uint32_t rowSize() const {
    return fixedRowSize_;
  }

  FOLLY_ALWAYS_INLINE bool hasNextRowPointer() const {
    return joinMetadata_.nextRowPointerOffset !=
        JoinMetadataLayout::kAbsentOffset;
  }

  FOLLY_ALWAYS_INLINE bool hasProbedFlag() const {
    return joinMetadata_.probedFlagBitOffset !=
        JoinMetadataLayout::kAbsentOffset;
  }

  FOLLY_ALWAYS_INLINE bool hasCachedHash() const {
    return joinMetadata_.cachedHashOffset != JoinMetadataLayout::kAbsentOffset;
  }

  FOLLY_ALWAYS_INLINE uint32_t nextRowPointerOffset() const {
    BOLT_DCHECK(hasNextRowPointer());
    return joinMetadata_.nextRowPointerOffset;
  }

  FOLLY_ALWAYS_INLINE uint32_t probedFlagByteOffset() const {
    BOLT_DCHECK(hasProbedFlag());
    return joinMetadata_.probedFlagBitOffset / 8;
  }

  FOLLY_ALWAYS_INLINE uint8_t probedFlagMask() const {
    BOLT_DCHECK(hasProbedFlag());
    return static_cast<uint8_t>(1u << (joinMetadata_.probedFlagBitOffset & 7));
  }

  FOLLY_ALWAYS_INLINE uint32_t cachedHashOffset() const {
    BOLT_DCHECK(hasCachedHash());
    return joinMetadata_.cachedHashOffset;
  }

  std::shared_ptr<const memory::bm::BlockDescriptor> makeBlockDescriptor(
      uint32_t elementCount) const;

  // BM owns variable-width payloads at chunk/block granularity, so nullable
  // null cells leave their fixed payload bytes undefined. Readers must check
  // null bits before reading payload cells.
  FOLLY_ALWAYS_INLINE void initializeNulls(char* row) const {
    if (FOLLY_LIKELY(nullBytes_ == 1)) {
      *row = 0;
    } else if (nullBytes_ != 0) {
      std::memset(row, 0, nullBytes_);
    } else if (!hasTailMetadata()) {
      return;
    }
    initializeMetadata(row);
  }

  FOLLY_ALWAYS_INLINE void initializeNullsRange(
      char* rowBegin,
      vector_size_t count,
      uint32_t rowStride) const {
    const auto nullBytes = nullBytes_;
    const bool hasTail = hasTailMetadata();
    if (nullBytes == 0 && !hasTail) {
      return;
    }
    const auto tailOffset = joinMetadata_.tailInitOffset;
    const auto tailBytes = hasTail ? fixedRowSize_ - tailOffset : 0;
    auto* row = rowBegin;
    if (FOLLY_LIKELY(nullBytes == 1 && !hasTail)) {
      for (vector_size_t i = 0; i < count; ++i) {
        *row = 0;
        row += rowStride;
      }
      return;
    }
    if (nullBytes == 1 && hasTail) {
      for (vector_size_t i = 0; i < count; ++i) {
        *row = 0;
        std::memset(row + tailOffset, 0, tailBytes);
        row += rowStride;
      }
      return;
    }
    if (nullBytes == 0) {
      for (vector_size_t i = 0; i < count; ++i) {
        std::memset(row + tailOffset, 0, tailBytes);
        row += rowStride;
      }
      return;
    }
    if (!hasTail) {
      for (vector_size_t i = 0; i < count; ++i) {
        std::memset(row, 0, nullBytes);
        row += rowStride;
      }
      return;
    }
    for (vector_size_t i = 0; i < count; ++i) {
      std::memset(row, 0, nullBytes);
      std::memset(row + tailOffset, 0, tailBytes);
      row += rowStride;
    }
  }

  FOLLY_ALWAYS_INLINE bool isNull(const char* row, int32_t column) const {
    const auto& layout = columns_[column];
    return layout.nullMask != 0 && (row[layout.nullByte] & layout.nullMask);
  }

  FOLLY_ALWAYS_INLINE bool isNull(
      const char* row,
      const VariableColumnLayout& column) const {
    return column.nullable && (row[column.nullByte] & column.nullMask);
  }

  FOLLY_ALWAYS_INLINE void setNull(char* row, int32_t column, bool null) const {
    const auto& layout = columns_[column];
    if (FOLLY_UNLIKELY(layout.nullMask == 0)) {
      BOLT_DCHECK(!null, "Column {} is not nullable", column);
      return;
    }
    auto& byte = row[layout.nullByte];
    const auto mask = static_cast<char>(layout.nullMask);
    if (FOLLY_UNLIKELY(null)) {
      byte |= mask;
    } else {
      byte &= ~mask;
    }
  }

  FOLLY_ALWAYS_INLINE char* valueAddress(char* row, int32_t column) const {
    return row + columns_[column].offset;
  }

  FOLLY_ALWAYS_INLINE const char* valueAddress(const char* row, int32_t column)
      const {
    return row + columns_[column].offset;
  }

 private:
  struct JoinMetadataLayout {
    static constexpr uint32_t kAbsentOffset =
        std::numeric_limits<uint32_t>::max();

    uint32_t tailInitOffset{kAbsentOffset};
    uint32_t nextRowPointerOffset{kAbsentOffset};
    uint32_t probedFlagBitOffset{kAbsentOffset};
    uint32_t cachedHashOffset{kAbsentOffset};

    FOLLY_ALWAYS_INLINE uint32_t metadataOffset() const {
      return nextRowPointerOffset != kAbsentOffset ? nextRowPointerOffset
                                                   : cachedHashOffset;
    }
  };

  FOLLY_ALWAYS_INLINE bool hasTailMetadata() const {
    return joinMetadata_.tailInitOffset != JoinMetadataLayout::kAbsentOffset;
  }

  FOLLY_ALWAYS_INLINE void initializeMetadata(char* row) const {
    if (hasTailMetadata()) {
      std::memset(
          row + joinMetadata_.tailInitOffset,
          0,
          fixedRowSize_ - joinMetadata_.tailInitOffset);
    }
  }

  std::vector<ColumnLayout> columns_;
  std::vector<VariableColumnLayout> variableColumns_;
  std::vector<ColumnStorePlan> storePlans_;
  uint32_t nullBytes_{0};
  uint32_t fixedRowSize_{0};
  JoinMetadataLayout joinMetadata_;
};

} // namespace bytedance::bolt::exec::bm
