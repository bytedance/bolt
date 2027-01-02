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

#include "bolt/exec/bm/tests/BmRowContainerTestBase.h"

#include "bolt/exec/ContainerRowSerde.h"
#include "bolt/exec/bm/BmContainerRowSerde.h"
#include "bolt/exec/bm/BmRowLayout.h"

#include <cmath>
#include <limits>
#include <optional>
#include <vector>

namespace bytedance::bolt::exec::bm {
namespace {

using bytedance::bolt::memory::bm::MemoryTag;

TEST_F(BmRowContainerTest, StoresComplexKeyAndPayloadColumns) {
  auto keyMaps = makeMapVector<int64_t, int64_t>({
      {{2, 20}, {1, 10}},
      {{1, 10}, {2, 20}},
  });
  auto payloadMaps = makeMapVector<int64_t, int64_t>({
      {{2, 20}, {1, 10}},
      {{1, 10}, {2, 20}},
  });
  auto arrays = makeNullableArrayVector<double>(
      std::vector<std::vector<std::optional<double>>>{
          {1.0, std::nullopt, std::nan("")}, {}});
  auto input = makeRowVector({keyMaps, payloadMaps, arrays});
  BmRowContainer container(
      {keyMaps->type(), payloadMaps->type(), arrays->type()},
      {false, false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting);

  auto rows = storeAll(container, input);
  ASSERT_EQ(2, rows.size());

  auto keyResult = BaseVector::create(keyMaps->type(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, keyResult, true);
  auto payloadResult =
      BaseVector::create(payloadMaps->type(), rows.size(), pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 1, payloadResult, true);
  auto arrayResult = BaseVector::create(arrays->type(), rows.size(), pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 2, arrayResult, true);

  auto* keyResultMap = keyResult->as<MapVector>();
  auto* payloadResultMap = payloadResult->as<MapVector>();
  ASSERT_NE(nullptr, keyResultMap);
  ASSERT_NE(nullptr, payloadResultMap);
  EXPECT_EQ(1, keyResultMap->mapKeys()->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(
      2, payloadResultMap->mapKeys()->asFlatVector<int64_t>()->valueAt(0));
  EXPECT_EQ(
      1, payloadResultMap->mapKeys()->asFlatVector<int64_t>()->valueAt(2));
  test::assertEqualVectors(arrays, arrayResult);

  EXPECT_EQ(0, container.compare(rows[0], rows[1], 0));
  const std::array<column_index_t, 1> complexKey{0};
  EXPECT_TRUE(container.equalKeys(
      rows[0], rows[1], {complexKey.data(), complexKey.size()}));
  EXPECT_EQ(container.hash(rows[0], 0), container.hash(rows[1], 0));

  std::vector<char> rowCopy;
  std::vector<char> variableCopy;
  const std::vector<int32_t> deepColumns{0, 1, 2};
  container.copyRowWithDeepColumns(
      rows[0],
      folly::Range<const int32_t*>(deepColumns.data(), deepColumns.size()),
      rowCopy,
      variableCopy);
  const char* copiedRow = rowCopy.data();
  auto copiedArray = BaseVector::create(arrays->type(), 1, pool());
  container.extractColumnResident(&copiedRow, 1, 2, copiedArray, true);
  const char* originalRow = rows[0];
  auto expectedArray = BaseVector::create(arrays->type(), 1, pool());
  container.extractColumnResident(&originalRow, 1, 2, expectedArray, true);
  test::assertEqualVectors(expectedArray, copiedArray);
}

TEST_F(BmRowContainerTest, ComplexArrayAndRowCompareHashNestedValues) {
  auto arrays = makeNullableArrayVector<double>(
      std::vector<std::vector<std::optional<double>>>{
          {1.0, std::nullopt, std::nan("")},
          {1.0, std::nullopt, std::nan("")}});
  auto nestedRows = makeRowVector({
      makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt}),
      arrays,
  });
  auto input = makeRowVector({arrays, nestedRows});
  BmRowContainer container(
      {arrays->type(), nestedRows->type()},
      {false, false},
      2,
      bufferManager_,
      MemoryTag::kTesting);

  auto rows = storeAll(container, input);
  ASSERT_EQ(2, rows.size());
  for (int32_t column = 0; column < 2; ++column) {
    EXPECT_EQ(0, container.compare(rows[0], rows[1], column));
    EXPECT_EQ(container.hash(rows[0], column), container.hash(rows[1], column));
  }

  auto result = BaseVector::create(nestedRows->type(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, result, true);
  test::assertEqualVectors(nestedRows, result);
}

TEST_F(BmRowContainerTest, InlineComplexValuesRemainValidDuringCompareAndHash) {
  auto nestedRows = makeRowVector({makeFlatVector<int8_t>({1, 2, 1})});
  const ContainerRowSerdeOptions options{.isKey = true};
  for (vector_size_t row = 0; row < nestedRows->size(); ++row) {
    ASSERT_LE(
        BmContainerRowSerde::serializedSize(*nestedRows, row, options),
        StringView::kInlineSize);
  }
  auto input = makeRowVector({nestedRows});
  BmRowContainer container(
      {nestedRows->type()}, {false}, 1, bufferManager_, MemoryTag::kTesting);

  auto rows = storeAll(container, input);
  ASSERT_EQ(3, rows.size());
  BmRowLayout layout(
      {nestedRows->type()},
      {false},
      1,
      static_cast<uint32_t>(
          memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge)));
  for (const auto* row : rows) {
    EXPECT_TRUE(reinterpret_cast<const StringView*>(layout.valueAddress(row, 0))
                    ->isInline());
  }

  EXPECT_LT(container.compare(rows[0], rows[1], 0), 0);
  EXPECT_EQ(0, container.compare(rows[0], rows[2], 0));
  EXPECT_NE(container.hash(rows[0], 0), container.hash(rows[1], 0));
  EXPECT_EQ(container.hash(rows[0], 0), container.hash(rows[2], 0));
}

TEST_F(BmRowContainerTest, ComplexCompareHonorsFlags) {
  auto arrays = makeNullableArrayVector<int8_t>({
      {std::nullopt},
      {1},
      {1, 2},
      {1, 3},
  });
  BmRowContainer container(
      {arrays->type()}, {false}, 1, bufferManager_, MemoryTag::kTesting);
  auto rows = storeAll(container, makeRowVector({arrays}));

  CompareFlags nullsLast;
  nullsLast.nullsFirst = false;
  EXPECT_GT(container.compare(rows[0], rows[1], 0, nullsLast), 0);

  CompareFlags descending;
  descending.ascending = false;
  EXPECT_GT(container.compare(rows[2], rows[3], 0, descending), 0);
}

TEST_F(BmRowContainerTest, ResidentStoreCompareAndExtract) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeInput();
  auto rows = storeAll(container, input);

  EXPECT_GT(container.compare(rows[0], rows[1], 0), 0);
  EXPECT_LT(container.compare(rows[1], rows[2], 0), 0);
  EXPECT_GT(container.compare(rows[0], rows[1], 1), 0);

  auto result = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);

  auto flat = result->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ(10, flat->valueAt(0));
  EXPECT_EQ(3, flat->valueAt(1));
  EXPECT_EQ(7, flat->valueAt(2));
  EXPECT_EQ(3, flat->valueAt(3));
}

TEST_F(BmRowContainerTest, ScalarFloatingPointNaNAwareCompareAndHash) {
  const auto realNaN = std::copysign(
      std::numeric_limits<float>::quiet_NaN(), static_cast<float>(1));
  const auto otherRealNaN = std::copysign(
      std::numeric_limits<float>::quiet_NaN(), static_cast<float>(-1));
  const auto doubleNaN =
      std::copysign(std::numeric_limits<double>::quiet_NaN(), 1.0);
  const auto otherDoubleNaN =
      std::copysign(std::numeric_limits<double>::quiet_NaN(), -1.0);
  ASSERT_FALSE(std::signbit(realNaN));
  ASSERT_TRUE(std::signbit(otherRealNaN));
  ASSERT_FALSE(std::signbit(doubleNaN));
  ASSERT_TRUE(std::signbit(otherDoubleNaN));

  auto input = makeRowVector({
      makeFlatVector<float>({
          1.0f,
          std::numeric_limits<float>::infinity(),
          realNaN,
          otherRealNaN,
      }),
      makeFlatVector<double>({
          1.0,
          std::numeric_limits<double>::infinity(),
          doubleNaN,
          otherDoubleNaN,
      }),
  });
  BmRowContainer container(
      {REAL(), DOUBLE()},
      {false, false},
      2,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, input);

  CompareFlags descending;
  descending.ascending = false;
  for (int32_t column = 0; column < 2; ++column) {
    EXPECT_LT(container.compare(rows[0], rows[1], column), 0);
    EXPECT_LT(container.compare(rows[1], rows[2], column), 0);
    EXPECT_GT(container.compare(rows[2], rows[1], column), 0);
    EXPECT_EQ(0, container.compare(rows[2], rows[3], column));
    EXPECT_EQ(0, container.compare(rows[3], rows[2], column));

    EXPECT_GT(container.compare(rows[1], rows[2], column, descending), 0);
    EXPECT_LT(container.compare(rows[2], rows[1], column, descending), 0);
    EXPECT_EQ(0, container.compare(rows[2], rows[3], column, descending));

    EXPECT_EQ(container.hash(rows[2], column), container.hash(rows[3], column));
  }
}

TEST_F(BmRowContainerTest, AppendRowsAndStringCompare) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<std::string>(
          {"prefix_same_a", "prefix_same_b", "prefix_same_a"}),
  });
  auto rows = storeAll(container, input);

  EXPECT_LT(container.compare(rows[0], rows[1], 1), 0);
  EXPECT_EQ(0, container.compare(rows[0], rows[2], 1));

  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("prefix_same_a", flat->valueAt(0).str());
  EXPECT_EQ("prefix_same_b", flat->valueAt(1).str());
  EXPECT_EQ("prefix_same_a", flat->valueAt(2).str());
}

TEST_F(BmRowContainerTest, EqualKeysMatchesGeneralComparison) {
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({1, 1, 1, 1, 1, 2}),
      makeNullableFlatVector<std::string>(
          {"same", "same", "different", std::nullopt, std::nullopt, "same"}),
      makeNullableFlatVector<int32_t>({7, 7, 7, 7, 8, 7}),
  });
  BmRowContainer container(
      {BIGINT(), VARCHAR(), INTEGER()},
      {true, true, true},
      3,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, input);
  const std::array<column_index_t, 3> allKeys{0, 1, 2};
  const std::array<column_index_t, 1> firstKey{0};

  const auto generalEqual = [&](vector_size_t left, vector_size_t right) {
    for (const auto column : allKeys) {
      if (container.compare(rows[left], rows[right], column) != 0) {
        return false;
      }
    }
    return true;
  };
  for (vector_size_t left = 0; left < rows.size(); ++left) {
    for (vector_size_t right = 0; right < rows.size(); ++right) {
      EXPECT_EQ(
          generalEqual(left, right),
          container.equalKeys(
              rows[left], rows[right], {allKeys.data(), allKeys.size()}));
    }
  }

  EXPECT_TRUE(container.equalKeys(
      rows[0], rows[2], {firstKey.data(), firstKey.size()}));
  EXPECT_FALSE(container.equalKeys(
      rows[0], rows[5], {firstKey.data(), firstKey.size()}));
}

TEST_F(BmRowContainerTest, EqualKeysMatchesComplexComparison) {
  auto arrays = makeNullableArrayVector<int64_t>({
      {1, std::nullopt},
      {1, std::nullopt},
      {1, 2},
      {2, std::nullopt},
      {1, std::nullopt},
  });
  auto maps = makeMapVector<int64_t, int64_t>({
      {{2, 20}, {1, std::nullopt}},
      {{1, std::nullopt}, {2, 20}},
      {{1, 10}, {2, 20}},
      {{1, std::nullopt}, {2, 21}},
      {{2, 20}, {1, std::nullopt}},
  });
  auto nestedRows = makeRowVector({
      makeNullableFlatVector<int64_t>(
          {std::nullopt, std::nullopt, std::nullopt, std::nullopt, 7}),
      arrays,
  });
  BmRowContainer container(
      {arrays->type(), maps->type(), nestedRows->type()},
      {false, false, false},
      3,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, makeRowVector({arrays, maps, nestedRows}));
  ASSERT_EQ(5, rows.size());

  // Top-level keys are non-null, so nested nulls exercise complex comparison.
  // Rows 0 and 1 are equivalent; rows 2 and 3 change a null or a value.
  for (column_index_t column = 0; column < 3; ++column) {
    SCOPED_TRACE(column);
    const std::array<column_index_t, 1> key{column};
    const auto equal = [&](vector_size_t left, vector_size_t right) {
      return container.equalKeys(
          rows[left], rows[right], {key.data(), key.size()});
    };
    EXPECT_TRUE(equal(0, 1));
    EXPECT_FALSE(equal(0, 2));
    EXPECT_FALSE(equal(0, 3));
    for (vector_size_t left = 0; left < rows.size(); ++left) {
      for (vector_size_t right = 0; right < rows.size(); ++right) {
        EXPECT_EQ(
            container.compare(rows[left], rows[right], column) == 0,
            equal(left, right))
            << "left=" << left << " right=" << right;
      }
    }
  }

  // Row 4 differs from row 0 only in the ROW key's nullable scalar field.
  const std::array<column_index_t, 1> rowKey{2};
  EXPECT_FALSE(
      container.equalKeys(rows[0], rows[4], {rowKey.data(), rowKey.size()}));
}

TEST_F(BmRowContainerTest, EqualKeysUsesOnlySelectedColumns) {
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 1, 1, 2}),
      makeFlatVector<std::string>({"same", "different", "same", "same"}),
      makeFlatVector<int32_t>({7, 7, 8, 7}),
  });
  BmRowContainer container(
      {BIGINT(), VARCHAR(), INTEGER()},
      {false, false, false},
      3,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, input);
  ASSERT_EQ(4, rows.size());

  // Distinct rows with different values still match an empty selection.
  EXPECT_TRUE(container.equalKeys(rows[0], rows[3], {}));

  const std::array<column_index_t, 2> nonContiguous{0, 2};
  const std::array<column_index_t, 2> reordered{2, 0};
  for (const auto& columns : {nonContiguous, reordered}) {
    SCOPED_TRACE(columns[0]);
    const folly::Range<const column_index_t*> selected{
        columns.data(), columns.size()};
    // Ignore column 1, but observe differences in either selected column.
    EXPECT_TRUE(container.equalKeys(rows[0], rows[1], selected));
    EXPECT_FALSE(container.equalKeys(rows[0], rows[2], selected));
    EXPECT_FALSE(container.equalKeys(rows[0], rows[3], selected));
    for (vector_size_t left = 0; left < rows.size(); ++left) {
      for (vector_size_t right = 0; right < rows.size(); ++right) {
        const bool expected =
            container.compare(rows[left], rows[right], columns[0]) == 0 &&
            container.compare(rows[left], rows[right], columns[1]) == 0;
        EXPECT_EQ(
            expected, container.equalKeys(rows[left], rows[right], selected))
            << "left=" << left << " right=" << right;
      }
    }
  }
}

TEST_F(BmRowContainerTest, EqualKeysMatchesGeneralComparisonSpecialValues) {
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  const auto floatNan = std::numeric_limits<float>::quiet_NaN();
  const auto huge = static_cast<int128_t>(1) << 100;
  const std::vector<std::string> binaryValues{
      std::string("ab\0cd", 5),
      std::string("ab\0cd", 5),
      std::string("ab\0ce", 5),
      std::string("ab\0cd\0", 6),
      std::string("\0prefix", 7),
      std::string("\0prefix", 7),
      std::string("\0prefiy", 7),
      std::string("", 0),
  };
  const std::vector<std::string> longStrings{
      "same_prefix_abcdefghijklmnop_a",
      "same_prefix_abcdefghijklmnop_a",
      "same_prefix_abcdefghijklmnop_b",
      "same_prefix_abcdefghijklmnoq_a",
      "same_prefix_abcdefghijklmnop_a_extra",
      "same_prefix_abcdefghijklmnop_a_extra",
      "same_prefix_abcdefghijklmnop_a_extrb",
      "same_prefix_abcdefghijklmnop_a",
  };
  auto input = makeRowVector({
      makeFlatVector<float>(
          {floatNan,
           floatNan,
           1.0f,
           -1.0f,
           +0.0f,
           -0.0f,
           std::numeric_limits<float>::infinity(),
           -std::numeric_limits<float>::infinity()}),
      makeFlatVector<double>(
          {nan,
           nan,
           1.0,
           -1.0,
           +0.0,
           -0.0,
           std::numeric_limits<double>::infinity(),
           -std::numeric_limits<double>::infinity()}),
      makeFlatVector<int128_t>(
          {huge, huge, -huge, -huge + 1, 0, 0, 1, -1}, HUGEINT()),
      makeFlatVector<Timestamp>(
          {Timestamp(1, 2),
           Timestamp(1, 2),
           Timestamp(1, 3),
           Timestamp(2, 2),
           Timestamp(0, 0),
           Timestamp(0, 0),
           Timestamp(-1, 999),
           Timestamp(-1, 998)}),
      makeFlatVector<std::string>(binaryValues, VARBINARY()),
      makeFlatVector<std::string>(longStrings),
  });
  BmRowContainer container(
      {REAL(), DOUBLE(), HUGEINT(), TIMESTAMP(), VARBINARY(), VARCHAR()},
      {false, false, false, false, false, false},
      6,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, input);
  const std::array<column_index_t, 6> allKeys{0, 1, 2, 3, 4, 5};

  for (const auto column : allKeys) {
    const std::array<column_index_t, 1> oneKey{column};
    for (vector_size_t left = 0; left < rows.size(); ++left) {
      for (vector_size_t right = 0; right < rows.size(); ++right) {
        EXPECT_EQ(
            container.compare(rows[left], rows[right], column) == 0,
            container.equalKeys(
                rows[left], rows[right], {oneKey.data(), oneKey.size()}))
            << "column=" << column << " left=" << left << " right=" << right;
      }
    }
  }

  for (vector_size_t left = 0; left < rows.size(); ++left) {
    for (vector_size_t right = 0; right < rows.size(); ++right) {
      bool expected = true;
      for (const auto column : allKeys) {
        expected &= container.compare(rows[left], rows[right], column) == 0;
      }
      EXPECT_EQ(
          expected,
          container.equalKeys(
              rows[left], rows[right], {allKeys.data(), allKeys.size()}));
    }
  }

  // Assert the floating-point key semantics directly. The differential loops
  // above use compare() as the oracle, so a shared bug in compare() and
  // equalKeys() would still pass them. Keep these expectations independent.
  const std::array<column_index_t, 1> realKey{0};
  const std::array<column_index_t, 1> doubleKey{1};
  for (const auto& key : {realKey, doubleKey}) {
    const auto equal = [&](vector_size_t left, vector_size_t right) {
      return container.equalKeys(
          rows[left], rows[right], {key.data(), key.size()});
    };
    // NaN orders after every non-NaN value, so it is a distinct key.
    EXPECT_FALSE(equal(0, 2)) << "NaN vs 1.0 column=" << key[0];
    EXPECT_FALSE(equal(2, 0)) << "1.0 vs NaN column=" << key[0];
    EXPECT_FALSE(equal(0, 3)) << "NaN vs -1.0 column=" << key[0];
    // All NaNs are the same key.
    EXPECT_TRUE(equal(0, 1)) << "NaN vs NaN column=" << key[0];
    // Signed zeros are the same key.
    EXPECT_TRUE(equal(4, 5)) << "+0.0 vs -0.0 column=" << key[0];
    // The two infinities are distinct keys.
    EXPECT_FALSE(equal(6, 7)) << "+inf vs -inf column=" << key[0];
  }
}

TEST_F(BmRowContainerTest, RowWriteContextKeepsCurrentChunkPointers) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto context = container.appendRow();

  ASSERT_NE(nullptr, context.segment());
  ASSERT_NE(nullptr, context.chunk());
  EXPECT_EQ(context.segment()->meta.id, context.chunk()->meta.segmentId);
  EXPECT_EQ(context.row(), context.chunk()->rowBlock.ptr);
}

TEST_F(BmRowContainerTest, RowLayoutMatchesOldRowContainerPacking) {
  BmRowLayout layout({BIGINT(), INTEGER()}, {true, false}, 0, 4 << 20);

  EXPECT_EQ(1, layout.column(0).offset);
  EXPECT_EQ(9, layout.column(1).offset);
  EXPECT_EQ(13, layout.rowSize());
}

TEST_F(BmRowContainerTest, ConstructorForwardsOptionalJoinMetadata) {
  const std::vector<TypePtr> types{BIGINT(), VARCHAR()};
  const std::vector<bool> nullable{true, true};
  BmRowContainer defaults(
      types, nullable, 1, bufferManager_, MemoryTag::kTesting, 128, 64);
  EXPECT_FALSE(defaults.layout().hasNextRowPointer());
  EXPECT_FALSE(defaults.layout().hasProbedFlag());
  EXPECT_FALSE(defaults.layout().hasCachedHash());

  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({7, std::nullopt, -11}),
      makeNullableFlatVector<std::string>(
          {std::string(80, 'x'), "inline", std::nullopt}),
  });
  for (uint32_t flags = 0; flags < 8; ++flags) {
    SCOPED_TRACE(flags);
    const bool next = (flags & 1) != 0;
    const bool probed = (flags & 2) != 0;
    const bool cached = (flags & 4) != 0;
    BmRowContainer container(
        types,
        nullable,
        1,
        bufferManager_,
        MemoryTag::kTesting,
        128,
        64,
        nullptr,
        0,
        next,
        probed,
        cached);
    EXPECT_EQ(next, container.layout().hasNextRowPointer());
    EXPECT_EQ(probed, container.layout().hasProbedFlag());
    EXPECT_EQ(cached, container.layout().hasCachedHash());

    auto rows = storeAll(container, input);
    ASSERT_EQ(input->size(), rows.size());
    for (column_index_t column = 0; column < types.size(); ++column) {
      auto result = BaseVector::create(types[column], rows.size(), pool());
      container.extractColumnResident(rows.data(), rows.size(), column, result);
      test::assertEqualVectors(input->childAt(column), result);
    }
  }
}

TEST_F(BmRowContainerTest, RowLayoutConditionallyAddsJoinMetadata) {
  BmRowLayout baseLayout({BIGINT(), INTEGER()}, {true, false}, 0, 4 << 20);
  BmRowLayout duplicateLayout(
      {BIGINT(), INTEGER()},
      {true, false},
      0,
      4 << 20,
      {.nextRowPointer = true});
  BmRowLayout probedLayout(
      {BIGINT(), INTEGER()}, {true, false}, 0, 4 << 20, {.probedFlag = true});
  BmRowLayout fullLayout(
      {BIGINT(), INTEGER()},
      {true, false},
      0,
      4 << 20,
      {.nextRowPointer = true, .probedFlag = true});
  const auto alignedBaseSize = static_cast<uint32_t>(
      ((baseLayout.rowSize() + alignof(char*) - 1) / alignof(char*)) *
      alignof(char*));

  EXPECT_FALSE(baseLayout.hasNextRowPointer());
  EXPECT_FALSE(baseLayout.hasProbedFlag());
  EXPECT_EQ(13, baseLayout.rowSize());

  EXPECT_TRUE(duplicateLayout.hasNextRowPointer());
  EXPECT_FALSE(duplicateLayout.hasProbedFlag());
  EXPECT_EQ(alignedBaseSize, duplicateLayout.nextRowPointerOffset());
  EXPECT_EQ(alignedBaseSize + sizeof(char*), duplicateLayout.rowSize());

  EXPECT_FALSE(probedLayout.hasNextRowPointer());
  EXPECT_TRUE(probedLayout.hasProbedFlag());
  EXPECT_EQ(baseLayout.rowSize(), probedLayout.rowSize());
  EXPECT_EQ(baseLayout.column(0).nullByte, probedLayout.column(0).nullByte);
  EXPECT_EQ(baseLayout.column(0).nullMask, probedLayout.column(0).nullMask);
  EXPECT_EQ(0, probedLayout.probedFlagByteOffset());
  EXPECT_EQ(0x2, probedLayout.probedFlagMask());

  EXPECT_TRUE(fullLayout.hasNextRowPointer());
  EXPECT_TRUE(fullLayout.hasProbedFlag());
  EXPECT_EQ(
      duplicateLayout.nextRowPointerOffset(),
      fullLayout.nextRowPointerOffset());
  EXPECT_EQ(duplicateLayout.rowSize(), fullLayout.rowSize());
  EXPECT_EQ(
      probedLayout.probedFlagByteOffset(), fullLayout.probedFlagByteOffset());
  EXPECT_EQ(probedLayout.probedFlagMask(), fullLayout.probedFlagMask());
}

TEST_F(BmRowContainerTest, RowLayoutProbedFlagCanGrowNullBitmapBeforeColumns) {
  BmRowLayout baseLayout(
      {
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
      },
      {true, true, true, true, true, true, true, true},
      0,
      4 << 20);
  BmRowLayout probedLayout(
      {
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
          TINYINT(),
      },
      {true, true, true, true, true, true, true, true},
      0,
      4 << 20,
      {.probedFlag = true});

  EXPECT_EQ(9, baseLayout.rowSize());
  EXPECT_EQ(10, probedLayout.rowSize());
  EXPECT_EQ(1, baseLayout.column(0).offset);
  EXPECT_EQ(2, probedLayout.column(0).offset);
  EXPECT_EQ(baseLayout.column(0).nullByte, probedLayout.column(0).nullByte);
  EXPECT_EQ(baseLayout.column(0).nullMask, probedLayout.column(0).nullMask);
  EXPECT_EQ(baseLayout.column(7).nullByte, probedLayout.column(7).nullByte);
  EXPECT_EQ(baseLayout.column(7).nullMask, probedLayout.column(7).nullMask);
  EXPECT_EQ(1, probedLayout.probedFlagByteOffset());
  EXPECT_EQ(0x1, probedLayout.probedFlagMask());
}

TEST_F(
    BmRowContainerTest,
    RowLayoutProbedFlagCreatesSharedBitmapWithoutNullableColumns) {
  BmRowLayout baseLayout({BIGINT(), INTEGER()}, {false, false}, 0, 4 << 20);
  BmRowLayout probedLayout(
      {BIGINT(), INTEGER()}, {false, false}, 0, 4 << 20, {.probedFlag = true});

  EXPECT_EQ(12, baseLayout.rowSize());
  EXPECT_EQ(13, probedLayout.rowSize());
  EXPECT_EQ(0, baseLayout.column(0).offset);
  EXPECT_EQ(1, probedLayout.column(0).offset);
  EXPECT_EQ(8, baseLayout.column(1).offset);
  EXPECT_EQ(9, probedLayout.column(1).offset);
  EXPECT_EQ(0, probedLayout.probedFlagByteOffset());
  EXPECT_EQ(0x1, probedLayout.probedFlagMask());

  std::vector<char> row(probedLayout.rowSize(), static_cast<char>(0x7f));
  probedLayout.initializeNulls(row.data());
  EXPECT_EQ(0, row[0]);
  for (size_t i = 1; i < row.size(); ++i) {
    EXPECT_EQ(static_cast<char>(0x7f), row[i]);
  }
}

TEST_F(
    BmRowContainerTest,
    RowLayoutMetadataCombinationsPreserveValuesAndGuards) {
  for (uint32_t nullableCount : {0, 1, 7, 8, 9, 16}) {
    std::vector<TypePtr> types(nullableCount + 1, TINYINT());
    std::vector<bool> nullable(nullableCount + 1, true);
    types.back() = INTEGER();
    nullable.back() = false;
    for (uint32_t flags = 0; flags < 8; ++flags) {
      SCOPED_TRACE(
          ::testing::Message()
          << "nullable=" << nullableCount << " flags=" << flags);
      const bool next = (flags & 1) != 0;
      const bool probed = (flags & 2) != 0;
      const bool cached = (flags & 4) != 0;
      BmRowLayout layout(types, nullable, 0, 4096, {next, probed, cached});
      EXPECT_EQ(next, layout.hasNextRowPointer());
      EXPECT_EQ(probed, layout.hasProbedFlag());
      EXPECT_EQ(cached, layout.hasCachedHash());
      const uint32_t nullBytes = (nullableCount + probed + 7) / 8;
      const auto payloadEnd =
          layout.column(nullableCount).offset + sizeof(int32_t);
      if (next) {
        EXPECT_EQ(0, layout.nextRowPointerOffset() % alignof(char*));
        EXPECT_GE(layout.nextRowPointerOffset(), payloadEnd);
      }
      if (cached) {
        EXPECT_EQ(0, layout.cachedHashOffset() % alignof(uint64_t));
        EXPECT_GE(layout.cachedHashOffset(), payloadEnd);
        if (next) {
          EXPECT_GE(
              layout.cachedHashOffset(),
              layout.nextRowPointerOffset() + sizeof(char*));
        }
      }
      if (probed) {
        EXPECT_EQ(nullableCount / 8, layout.probedFlagByteOffset());
        EXPECT_EQ(1u << (nullableCount % 8), layout.probedFlagMask());
      }
      constexpr uint32_t guard = 13;
      constexpr char marker = 0x5a;
      for (bool batch : {false, true}) {
        const uint32_t count = batch ? 3 : 1;
        const auto stride = layout.rowSize() + 5;
        std::vector<char> bytes(guard * 2 + count * stride, marker);
        auto* first = bytes.data() + guard;
        if (batch) {
          layout.initializeNullsRange(first, count, stride);
        } else {
          layout.initializeNulls(first);
        }
        for (uint32_t row = 0; row < count; ++row) {
          for (uint32_t byte = 0; byte < stride; ++byte) {
            const bool clear = byte < nullBytes ||
                ((next || cached) && byte >= payloadEnd &&
                 byte < layout.rowSize());
            EXPECT_EQ(clear ? 0 : marker, first[row * stride + byte]);
          }
        }
        for (uint32_t i = 0; i < guard; ++i) {
          EXPECT_EQ(marker, bytes[i]);
          EXPECT_EQ(marker, bytes[bytes.size() - 1 - i]);
        }
      }
      auto descriptor = layout.makeBlockDescriptor(3);
      EXPECT_NO_THROW(memory::bm::ValidateBlockDescriptor(
          *descriptor, layout.rowSize() * 3));
      const auto& schema =
          std::get<memory::bm::FixedRowBlockSchema>(descriptor->schema);
      const auto fields = memory::bm::NormalizeFixedRowFields(schema);
      uint32_t end = 0;
      for (const auto& field : fields) {
        EXPECT_EQ(end, field.offset);
        end += field.width;
      }
      EXPECT_EQ(layout.rowSize(), end);
      if (next || cached) {
        EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, fields.back().kind);
        EXPECT_LE(
            fields.back().offset,
            next ? layout.nextRowPointerOffset() : layout.cachedHashOffset());
      }
    }
  }
}

TEST_F(BmRowContainerTest, RowLayoutBuildsTypedFixedRowBlockDescriptor) {
  BmRowLayout layout(
      {BOOLEAN(),
       TINYINT(),
       SMALLINT(),
       INTEGER(),
       BIGINT(),
       REAL(),
       DOUBLE(),
       VARCHAR(),
       HUGEINT()},
      {true, false, false, false, false, false, false, false, false},
      0,
      4 << 20);

  auto descriptor = layout.makeBlockDescriptor(17);

  ASSERT_NE(nullptr, descriptor);
  EXPECT_EQ(memory::bm::BlockSchemaKind::kFixedRow, descriptor->schemaKind);
  EXPECT_EQ(17, descriptor->elementCount);
  const auto& schema =
      std::get<memory::bm::FixedRowBlockSchema>(descriptor->schema);
  EXPECT_EQ(layout.rowSize(), schema.rowStride);
  ASSERT_EQ(10, schema.fields.size());
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, schema.fields[0].kind);
  EXPECT_EQ(0, schema.fields[0].offset);
  EXPECT_EQ(1, schema.fields[0].width);
  EXPECT_EQ(
      memory::bm::BlockFieldKind::kUnsignedInteger, schema.fields[1].kind);
  for (size_t i = 2; i <= 5; ++i) {
    EXPECT_EQ(memory::bm::BlockFieldKind::kSignedInteger, schema.fields[i].kind)
        << "field=" << i;
  }
  EXPECT_EQ(memory::bm::BlockFieldKind::kFloatingPoint, schema.fields[6].kind);
  EXPECT_EQ(memory::bm::BlockFieldKind::kFloatingPoint, schema.fields[7].kind);
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, schema.fields[8].kind);
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, schema.fields[9].kind);
}

TEST_F(BmRowContainerTest, RowLayoutBuildsJoinMetadataBlockDescriptor) {
  BmRowLayout layout(
      {BIGINT(), INTEGER()},
      {true, false},
      0,
      4 << 20,
      {.nextRowPointer = true, .probedFlag = true});

  auto descriptor = layout.makeBlockDescriptor(3);

  ASSERT_NE(nullptr, descriptor);
  const auto& schema =
      std::get<memory::bm::FixedRowBlockSchema>(descriptor->schema);
  EXPECT_EQ(layout.rowSize(), schema.rowStride);
  ASSERT_EQ(4, schema.fields.size());
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, schema.fields[0].kind);
  EXPECT_EQ(0, schema.fields[0].offset);
  EXPECT_EQ(1, schema.fields[0].width);
  EXPECT_EQ(memory::bm::BlockFieldKind::kSignedInteger, schema.fields[1].kind);
  EXPECT_EQ(memory::bm::BlockFieldKind::kSignedInteger, schema.fields[2].kind);
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, schema.fields[3].kind);
  EXPECT_EQ(layout.nextRowPointerOffset(), schema.fields[3].offset);
  EXPECT_EQ(sizeof(char*), schema.fields[3].width);

  const auto normalized = memory::bm::NormalizeFixedRowFields(schema);
  ASSERT_EQ(4, normalized.size());
  EXPECT_EQ(memory::bm::BlockFieldKind::kOpaque, normalized[3].kind);
  EXPECT_EQ(13, normalized[3].offset);
  EXPECT_EQ(layout.rowSize() - 13, normalized[3].width);
}

TEST_F(BmRowContainerTest, RowLayoutInitializesNullBitmapAndJoinTailOnly) {
  {
    BmRowLayout layout({BIGINT(), INTEGER()}, {false, false}, 0, 4 << 20);
    std::vector<char> row(layout.rowSize(), static_cast<char>(0x7f));

    layout.initializeNulls(row.data());

    for (auto byte : row) {
      EXPECT_EQ(static_cast<char>(0x7f), byte);
    }
  }

  {
    BmRowLayout layout({BIGINT(), VARCHAR()}, {true, false}, 0, 4 << 20);
    std::vector<char> row(layout.rowSize(), static_cast<char>(0x7f));

    layout.initializeNulls(row.data());

    EXPECT_EQ(0, row[0]);
    for (uint32_t i = layout.column(0).offset;
         i < layout.column(0).offset + layout.column(0).width;
         ++i) {
      EXPECT_EQ(static_cast<char>(0x7f), row[i]);
    }
    for (uint32_t i = layout.column(1).offset;
         i < layout.column(1).offset + layout.column(1).width;
         ++i) {
      EXPECT_EQ(static_cast<char>(0x7f), row[i]);
    }
  }

  {
    BmRowLayout baseLayout({BIGINT(), INTEGER()}, {true, false}, 0, 4 << 20);
    BmRowLayout layout(
        {BIGINT(), INTEGER()},
        {true, false},
        0,
        4 << 20,
        {.nextRowPointer = true, .probedFlag = true});
    std::vector<char> row(layout.rowSize(), static_cast<char>(0x7f));

    layout.initializeNulls(row.data());

    EXPECT_EQ(0, row[0]);
    for (uint32_t i = layout.column(0).offset;
         i < layout.column(0).offset + layout.column(0).width;
         ++i) {
      EXPECT_EQ(static_cast<char>(0x7f), row[i]);
    }
    for (uint32_t i = layout.column(1).offset;
         i < layout.column(1).offset + layout.column(1).width;
         ++i) {
      EXPECT_EQ(static_cast<char>(0x7f), row[i]);
    }
    for (uint32_t i = baseLayout.rowSize(); i < layout.rowSize(); ++i) {
      EXPECT_EQ(0, row[i]);
    }
  }
}

TEST_F(BmRowContainerTest, NullableExtractPreservesNulls) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 7}),
      makeNullableFlatVector<std::string>({"delta", std::nullopt, "alpha"}),
  });
  auto rows = storeAll(container, input);

  auto bigintResult = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, bigintResult);
  auto bigintFlat = bigintResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  EXPECT_FALSE(bigintFlat->isNullAt(0));
  EXPECT_TRUE(bigintFlat->isNullAt(1));
  EXPECT_FALSE(bigintFlat->isNullAt(2));
  EXPECT_EQ(10, bigintFlat->valueAt(0));
  EXPECT_EQ(7, bigintFlat->valueAt(2));

  auto varcharResult = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_EQ("delta", varcharFlat->valueAt(0).str());
  EXPECT_TRUE(varcharFlat->isNullAt(1));
  EXPECT_EQ("alpha", varcharFlat->valueAt(2).str());
}

TEST_F(BmRowContainerTest, NullableExtractAllocatesNullsOnDemand) {
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30, std::nullopt, 50}),
      makeNullableFlatVector<double>(
          {1.5, std::nullopt, 3.5, std::nullopt, 5.5}),
      makeNullableFlatVector<std::string>(
          {"short", std::nullopt, std::string(80, 'x'), std::nullopt, "tail"}),
  });
  BmRowContainer container(
      {BIGINT(), DOUBLE(), VARCHAR()},
      {true, true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto rows = storeAll(container, input);

  for (bool indexed : {false, true}) {
    for (auto column = 0; column < input->childrenSize(); ++column) {
      SCOPED_TRACE(fmt::format("indexed={}, column={}", indexed, column));
      const auto& source = input->childAt(column);
      auto result = BaseVector::create(source->type(), 0, pool());
      auto extract = [&](const std::vector<vector_size_t>& selected,
                         vector_size_t offset = 0) {
        auto expected = BaseVector::create(
            source->type(), offset + selected.size(), pool());
        if (offset != 0) {
          expected->copy(result.get(), 0, 0, offset);
        }
        for (auto i = 0; i < selected.size(); ++i) {
          if (selected[i] < 0) {
            expected->setNull(offset + i, true);
          } else {
            expected->copy(source.get(), offset + i, selected[i], 1);
          }
        }
        if (indexed) {
          container.extractColumnResident(
              rows.data(),
              {selected.data(), selected.size()},
              column,
              offset,
              result);
        } else {
          std::vector<const char*> selectedRows;
          for (auto row : selected) {
            selectedRows.push_back(rows[row]);
          }
          container.extractColumnResident(
              selectedRows.data(), selectedRows.size(), column, offset, result);
        }
        test::assertEqualVectors(expected, result);
      };

      extract({0, 2, 4});
      EXPECT_EQ(nullptr, result->rawNulls());
      BaseVector::prepareForReuse(result, 1);
      extract({4});
      EXPECT_EQ(nullptr, result->rawNulls());

      // The first null can occur anywhere in a newly extracted range.
      for (const auto& selected :
           {std::vector<vector_size_t>{1, 0, 2}, {0, 1, 2}, {0, 2, 1}}) {
        result = BaseVector::create(source->type(), 0, pool());
        extract(selected);
        ASSERT_NE(nullptr, result->rawNulls());
      }

      result = BaseVector::create(source->type(), 0, pool());
      extract({1, 3, 1});
      auto previous = BaseVector::create(source->type(), 3, pool());
      previous->setNulls(result->nulls());
      extract({0, 2, 4});
      EXPECT_TRUE(previous->isNullAt(0));
      EXPECT_TRUE(previous->isNullAt(1));
      EXPECT_TRUE(previous->isNullAt(2));

      // Appending non-null rows must preserve a null in the existing prefix.
      extract({0, 1});
      extract({2, 4}, 2);
      EXPECT_TRUE(result->isNullAt(1));
      // Creating the bitmap during append must preserve the non-null prefix.
      result = BaseVector::create(source->type(), 0, pool());
      extract({0, 2});
      EXPECT_EQ(nullptr, result->rawNulls());
      extract({1, 4}, 2);
      EXPECT_FALSE(result->isNullAt(0));
      EXPECT_FALSE(result->isNullAt(1));
      EXPECT_TRUE(result->isNullAt(2));

      if (indexed) {
        result = BaseVector::create(source->type(), 0, pool());
        extract({0, -1, 2});
        EXPECT_TRUE(result->isNullAt(1));
        extract({-1, 4});
        EXPECT_TRUE(result->isNullAt(0));
      }
    }
  }
}

TEST_F(BmRowContainerTest, NullableStoreClearsNullBitForNonNullValue) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({std::nullopt, 42}),
      makeNullableFlatVector<std::string>({std::nullopt, "value"}),
  });
  SelectivityVector rows(input->size());
  DecodedVector bigint;
  DecodedVector varchar;
  bigint.decode(*input->childAt(0), rows);
  varchar.decode(*input->childAt(1), rows);

  auto context = container.appendRow();
  container.store(context, bigint, 0, 0);
  container.store(context, varchar, 0, 1);
  EXPECT_TRUE(context.row()[0] & 0x1);
  EXPECT_TRUE(context.row()[0] & 0x2);

  container.store(context, bigint, 1, 0);
  container.store(context, varchar, 1, 1);

  auto* storedRow = context.row();
  auto bigintResult = BaseVector::create(BIGINT(), 1, pool());
  container.extractColumnResident(&storedRow, 1, 0, bigintResult);
  auto bigintFlat = bigintResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  EXPECT_FALSE(bigintFlat->isNullAt(0));
  EXPECT_EQ(42, bigintFlat->valueAt(0));

  auto varcharResult = BaseVector::create(VARCHAR(), 1, pool());
  container.extractColumnResident(&storedRow, 1, 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_FALSE(varcharFlat->isNullAt(0));
  EXPECT_EQ("value", varcharFlat->valueAt(0).str());
}

TEST_F(BmRowContainerDiskIoTest, NullableStringNullSurvivesSpillRead) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeNullableFlatVector<std::string>({"delta", std::nullopt, "alpha"}),
  });
  storeAll(container, input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  auto rows = session.loadRows();

  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, result);
  auto flat = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flat);
  EXPECT_EQ("delta", flat->valueAt(0).str());
  EXPECT_TRUE(flat->isNullAt(1));
  EXPECT_EQ("alpha", flat->valueAt(2).str());

  std::vector<vector_size_t> selected{2, 1, 0};
  container.extractColumnResident(
      rows.data(), {selected.data(), selected.size()}, 1, 0, result);
  EXPECT_EQ("alpha", flat->valueAt(0).str());
  EXPECT_TRUE(flat->isNullAt(1));
  EXPECT_EQ("delta", flat->valueAt(2).str());
}

TEST_F(BmRowContainerTest, ResidentExtractTreatsNullptrAndMissingRowsAsNulls) {
  const std::string longValue(
      "resident-extract-non-inline-string-xxxxxxxxxxxxxxxxxxxxxxxx");
  const std::string longNullableValue(
      "resident-extract-nullable-string-yyyyyyyyyyyyyyyyyyyyyyyy");
  const std::vector<std::optional<std::vector<std::optional<int64_t>>>>
      arrayValues{
          std::vector<std::optional<int64_t>>{1, 2},
          std::vector<std::optional<int64_t>>{3},
      };
  auto arrays = makeNullableArrayVector<int64_t>(arrayValues);
  const std::vector<std::optional<std::string>> nullableStringValues{
      std::nullopt,
      longNullableValue,
  };
  auto nullableStrings =
      makeNullableFlatVector<std::string>(nullableStringValues);
  const std::vector<std::optional<std::vector<std::optional<int64_t>>>>
      nullableArrayValues{
          std::nullopt,
          std::vector<std::optional<int64_t>>{4, std::nullopt},
      };
  auto nullableArrays = makeNullableArrayVector<int64_t>(nullableArrayValues);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({10, 20}),
      makeFlatVector<std::string>({"alpha", longValue}),
      makeNullableFlatVector<int32_t>({std::nullopt, 7}),
      arrays,
      nullableStrings,
      nullableArrays,
  });
  BmRowContainer container(
      {
          BIGINT(),
          VARCHAR(),
          INTEGER(),
          arrays->type(),
          nullableStrings->type(),
          nullableArrays->type(),
      },
      {false, false, true, false, true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto storedRows = storeAll(container, input);
  ASSERT_EQ(2, storedRows.size());

  const std::vector<const char*> directRows{
      storedRows[0],
      nullptr,
      storedRows[1],
  };

  auto directBigints = BaseVector::create(BIGINT(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 0, directBigints, true);
  test::assertEqualVectors(
      makeNullableFlatVector<int64_t>({10, std::nullopt, 20}), directBigints);

  auto directStrings = BaseVector::create(VARCHAR(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 1, directStrings, true);
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"alpha", std::nullopt, longValue}),
      directStrings);

  auto directNullableIntegers =
      BaseVector::create(INTEGER(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 2, directNullableIntegers, true);
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt, 7}),
      directNullableIntegers);

  auto directArrays =
      BaseVector::create(arrays->type(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 3, directArrays, true);
  test::assertEqualVectors(
      makeNullableArrayVector<int64_t>(
          std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
              std::vector<std::optional<int64_t>>{1, 2},
              std::nullopt,
              std::vector<std::optional<int64_t>>{3},
          }),
      directArrays);

  auto directNullableStrings =
      BaseVector::create(nullableStrings->type(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 4, directNullableStrings, true);
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>(
          {std::nullopt, std::nullopt, longNullableValue}),
      directNullableStrings);

  auto directNullableArrays =
      BaseVector::create(nullableArrays->type(), directRows.size(), pool());
  container.extractColumnResident(
      directRows.data(), directRows.size(), 5, directNullableArrays, true);
  test::assertEqualVectors(
      makeNullableArrayVector<int64_t>(
          std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
              std::nullopt,
              std::nullopt,
              std::vector<std::optional<int64_t>>{4, std::nullopt},
          }),
      directNullableArrays);

  const std::vector<const char*> rowsForNumbers{
      storedRows[0],
      nullptr,
      storedRows[1],
  };
  const std::vector<vector_size_t> rowNumbers{2, 1, -1, 0};
  const auto rowNumberRange =
      folly::Range<const vector_size_t*>(rowNumbers.data(), rowNumbers.size());
  const vector_size_t resultOffset = 2;

  // Seed prefix values and null bits so non-zero resultOffset coverage proves
  // extraction only mutates the requested suffix.
  auto rowNumberBigints =
      makeNullableFlatVector<int64_t>({101, std::nullopt, 901, 902, 903, 904});
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      0,
      resultOffset,
      rowNumberBigints,
      true);
  test::assertEqualVectors(
      makeNullableFlatVector<int64_t>(
          {101, std::nullopt, 20, std::nullopt, std::nullopt, 10}),
      rowNumberBigints);

  auto rowNumberStrings = makeNullableFlatVector<std::string>(
      {"prefix-string",
       std::nullopt,
       "stale-0",
       "stale-1",
       "stale-2",
       "stale-3"});
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      1,
      resultOffset,
      rowNumberStrings,
      true);
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>(
          {"prefix-string",
           std::nullopt,
           longValue,
           std::nullopt,
           std::nullopt,
           "alpha"}),
      rowNumberStrings);

  auto rowNumberNullableIntegers =
      makeNullableFlatVector<int32_t>({501, std::nullopt, 601, 602, 603, 604});
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      2,
      resultOffset,
      rowNumberNullableIntegers,
      true);
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>(
          {501, std::nullopt, 7, std::nullopt, std::nullopt, std::nullopt}),
      rowNumberNullableIntegers);

  auto rowNumberArrays = makeNullableArrayVector<int64_t>(
      std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
          std::vector<std::optional<int64_t>>{9},
          std::nullopt,
          std::vector<std::optional<int64_t>>{90},
          std::vector<std::optional<int64_t>>{91},
          std::vector<std::optional<int64_t>>{92},
          std::vector<std::optional<int64_t>>{93},
      });
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      3,
      resultOffset,
      rowNumberArrays,
      true);
  test::assertEqualVectors(
      makeNullableArrayVector<int64_t>(
          std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
              std::vector<std::optional<int64_t>>{9},
              std::nullopt,
              std::vector<std::optional<int64_t>>{3},
              std::nullopt,
              std::nullopt,
              std::vector<std::optional<int64_t>>{1, 2},
          }),
      rowNumberArrays);

  auto rowNumberNullableStrings = makeNullableFlatVector<std::string>(
      {"prefix-nullable", std::nullopt, "old-0", "old-1", "old-2", "old-3"});
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      4,
      resultOffset,
      rowNumberNullableStrings,
      true);
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>(
          {"prefix-nullable",
           std::nullopt,
           longNullableValue,
           std::nullopt,
           std::nullopt,
           std::nullopt}),
      rowNumberNullableStrings);

  auto* rowNumberNullableStringFlat =
      rowNumberNullableStrings->asFlatVector<StringView>();
  ASSERT_NE(nullptr, rowNumberNullableStringFlat);
  EXPECT_EQ("prefix-nullable", rowNumberNullableStringFlat->valueAt(0).str());
  EXPECT_TRUE(rowNumberNullableStringFlat->isNullAt(1));
  EXPECT_EQ(
      longNullableValue,
      rowNumberNullableStringFlat->valueAt(resultOffset).str());
  EXPECT_TRUE(rowNumberNullableStringFlat->isNullAt(resultOffset + 1));
  EXPECT_TRUE(rowNumberNullableStringFlat->isNullAt(resultOffset + 2));
  EXPECT_TRUE(rowNumberNullableStringFlat->isNullAt(resultOffset + 3));

  auto rowNumberNullableArrays = makeNullableArrayVector<int64_t>(
      std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
          std::vector<std::optional<int64_t>>{8},
          std::nullopt,
          std::vector<std::optional<int64_t>>{80},
          std::vector<std::optional<int64_t>>{81},
          std::vector<std::optional<int64_t>>{82},
          std::vector<std::optional<int64_t>>{83},
      });
  container.extractColumnResident(
      rowsForNumbers.data(),
      rowNumberRange,
      5,
      resultOffset,
      rowNumberNullableArrays,
      true);
  test::assertEqualVectors(
      makeNullableArrayVector<int64_t>(
          std::vector<std::optional<std::vector<std::optional<int64_t>>>>{
              std::vector<std::optional<int64_t>>{8},
              std::nullopt,
              std::vector<std::optional<int64_t>>{4, std::nullopt},
              std::nullopt,
              std::nullopt,
              std::nullopt,
          }),
      rowNumberNullableArrays);
}

TEST_F(BmRowContainerTest, RejectsTooManyKeyColumns) {
  EXPECT_THROW(
      BmRowContainer(
          {ARRAY(BIGINT())}, {false}, 2, bufferManager_, MemoryTag::kTesting),
      BoltRuntimeError);
}

TEST_F(BmRowContainerTest, InlineStringExtractPreservesSharedValues) {
  for (const auto& type : std::vector<TypePtr>{VARCHAR(), VARBINARY()}) {
    auto source = makeNullableFlatVector<std::string>(
        {std::nullopt, std::string("a\0b", 3), std::string(80, 'x'), "tail"},
        type);
    BmRowContainer container(
        {type}, {true}, 0, bufferManager_, MemoryTag::kTesting);
    const auto rows = storeAll(container, makeRowVector({source}));
    for (const bool indexed : {false, true}) {
      auto result = makeNullableFlatVector<std::string>(
          {std::nullopt, "old", std::string(64, '!'), "z"}, type);
      auto expectedPrevious = makeNullableFlatVector<std::string>(
          {std::nullopt, "old", std::string(64, '!'), "z"}, type);
      auto previous = std::make_shared<FlatVector<StringView>>(
          pool(),
          type,
          result->nulls(),
          result->size(),
          result->values(),
          std::vector<BufferPtr>(result->stringBuffers()));
      std::vector<vector_size_t> selected{3, 0, 2, 1};
      if (indexed) {
        container.extractColumnResident(
            rows.data(), {selected.data(), selected.size()}, 0, 0, result);
      } else {
        std::vector<const char*> selectedRows;
        for (const auto row : selected)
          selectedRows.push_back(rows[row]);
        container.extractColumnResident(
            selectedRows.data(), selectedRows.size(), 0, result);
      }
      auto expected = makeNullableFlatVector<std::string>(
          {"tail", std::nullopt, std::string(80, 'x'), std::string("a\0b", 3)},
          type);
      test::assertEqualVectors(expected, result);
      test::assertEqualVectors(expectedPrevious, previous);
      EXPECT_NE(result->values().get(), previous->values().get());
      EXPECT_NE(result->nulls().get(), previous->nulls().get());
    }
  }
}

TEST_F(BmRowContainerTest, ExtractBooleanWithAndWithoutNulls) {
  constexpr vector_size_t kNumRows = 135;
  constexpr vector_size_t kResultOffset = 5;
  std::vector<bool> nonNullValues;
  std::vector<std::optional<bool>> nullableValues;
  nonNullValues.reserve(kNumRows);
  nullableValues.reserve(kNumRows);
  for (vector_size_t i = 0; i < kNumRows; ++i) {
    nonNullValues.push_back((i % 3) != 0);
    if (i % 5 == 0) {
      nullableValues.push_back(std::nullopt);
    } else {
      nullableValues.push_back((i % 2) == 0);
    }
  }
  auto input = makeRowVector({
      makeFlatVector<bool>(nonNullValues),
      makeNullableFlatVector<bool>(nullableValues),
  });
  BmRowContainer container(
      {BOOLEAN(), BOOLEAN()},
      {false, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  const auto rows = storeAll(container, input);

  std::vector<vector_size_t> selected;
  selected.reserve(kNumRows);
  for (vector_size_t i = 0; i < kNumRows; ++i) {
    selected.push_back(i % 7 == 0 ? -1 : (kNumRows - 1 - i));
  }

  for (column_index_t col = 0; col < 2; ++col) {
    auto seqResult =
        BaseVector::create(BOOLEAN(), kResultOffset + kNumRows, pool());
    for (vector_size_t i = 0; i < kResultOffset; ++i) {
      seqResult->setNull(i, true);
    }
    container.extractColumnResident(
        rows.data(), rows.size(), col, kResultOffset, seqResult);
    auto expectedSeq =
        BaseVector::create(BOOLEAN(), kResultOffset + kNumRows, pool());
    for (vector_size_t i = 0; i < kResultOffset; ++i) {
      expectedSeq->setNull(i, true);
    }
    expectedSeq->copy(input->childAt(col).get(), kResultOffset, 0, kNumRows);
    test::assertEqualVectors(expectedSeq, seqResult);

    auto idxResult =
        BaseVector::create(BOOLEAN(), kResultOffset + kNumRows, pool());
    for (vector_size_t i = 0; i < kResultOffset; ++i) {
      idxResult->setNull(i, true);
    }
    container.extractColumnResident(
        rows.data(),
        {selected.data(), selected.size()},
        col,
        kResultOffset,
        idxResult);
    auto expectedIdx =
        BaseVector::create(BOOLEAN(), kResultOffset + kNumRows, pool());
    for (vector_size_t i = 0; i < kResultOffset; ++i) {
      expectedIdx->setNull(i, true);
    }
    for (vector_size_t i = 0; i < selected.size(); ++i) {
      if (selected[i] < 0) {
        expectedIdx->setNull(kResultOffset + i, true);
      } else {
        expectedIdx->copy(
            input->childAt(col).get(), kResultOffset + i, selected[i], 1);
      }
    }
    test::assertEqualVectors(expectedIdx, idxResult);
  }
}

TEST_F(BmRowContainerTest, ExtractStringViewWithNullsAfterPrepareForReuse) {
  auto input = makeRowVector({
      makeNullableFlatVector<std::string>(
          {"short",
           std::nullopt,
           "a_non_inline_string_value_0123456789",
           std::nullopt,
           "ok"}),
  });
  BmRowContainer container(
      {VARCHAR()}, {true}, 0, bufferManager_, MemoryTag::kTesting);
  const auto rows = storeAll(container, input);
  const std::vector<vector_size_t> selected{2, -1, 0, 1, 4};

  auto checkReuseExtract = [&](bool indexed) {
    VectorPtr result = makeFlatVector<std::string>({"a", "b", "c", "d", "e"});
    // Hold a reference to values_ so prepareForReuse() drops result->values().
    auto pinnedValues = result->values();
    BaseVector::prepareForReuse(result, rows.size());
    ASSERT_EQ(result->values(), nullptr);

    if (indexed) {
      container.extractColumnResident(
          rows.data(), {selected.data(), selected.size()}, 0, 0, result);
    } else {
      container.extractColumnResident(rows.data(), rows.size(), 0, 0, result);
    }

    auto* flatResult = result->asFlatVector<StringView>();
    ASSERT_NE(flatResult, nullptr);
    const auto* rawValues = flatResult->rawValues();
    vector_size_t nullCount = 0;
    for (vector_size_t i = 0; i < result->size(); ++i) {
      if (result->isNullAt(i)) {
        ++nullCount;
        EXPECT_EQ(rawValues[i].size(), 0);
      }
    }
    EXPECT_GT(nullCount, 0);

    auto copied = BaseVector::create(VARCHAR(), result->size(), pool());
    copied->copy(result.get(), 0, 0, result->size());
    test::assertEqualVectors(result, copied);
    for (vector_size_t i = 0; i < result->size(); ++i) {
      (void)result->hashValueAt(i);
    }
    (void)pinnedValues;
  };

  checkReuseExtract(false);
  checkReuseExtract(true);
}

TEST_F(BmRowContainerTest, ExtractPrefetchHandlesLargeBatchesNullsAndOffsets) {
  constexpr vector_size_t kRows = 64;
  constexpr vector_size_t kOffset = 5;
  std::vector<TypePtr> types(8, BIGINT());
  types.push_back(VARCHAR());
  types.push_back(ARRAY(BIGINT()));
  std::vector<bool> nullable(8, false);
  nullable.push_back(true);
  nullable.push_back(true);
  BmRowContainer container(
      types, nullable, 0, bufferManager_, MemoryTag::kTesting);

  std::vector<VectorPtr> children;
  for (int i = 0; i < 8; ++i) {
    children.push_back(makeFlatVector<int64_t>(
        kRows, [i](auto row) { return static_cast<int64_t>(row + i); }));
  }
  std::vector<std::optional<std::string>> strData;
  strData.reserve(kRows);
  std::vector<std::optional<std::vector<std::optional<int64_t>>>> arrData;
  arrData.reserve(kRows);
  for (vector_size_t row = 0; row < kRows; ++row) {
    if (row % 7 == 0) {
      strData.push_back(std::nullopt);
    } else if (row % 2 == 0) {
      strData.push_back(std::string("short"));
    } else {
      strData.push_back(std::string(80, static_cast<char>('a' + (row % 26))));
    }
    if (row % 5 == 0) {
      arrData.push_back(std::nullopt);
    } else {
      arrData.push_back(
          std::vector<std::optional<int64_t>>{row, row + 1, row + 2});
    }
  }
  auto strs = makeNullableFlatVector<std::string>(strData);
  auto arrs = makeNullableArrayVector<int64_t>(arrData);
  children.push_back(strs);
  children.push_back(arrs);
  auto stored = storeAll(container, makeRowVector(children));

  std::vector<const char*> directRows(stored.begin(), stored.end());
  directRows[0] = nullptr;
  directRows[25] = nullptr;
  directRows[48] = nullptr;
  std::vector<vector_size_t> rowNumbers(kRows);
  for (vector_size_t i = 0; i < kRows; ++i) {
    rowNumbers[i] = i;
  }
  rowNumbers[1] = -1;
  rowNumbers[30] = -1;
  rowNumbers[60] = -1;

  auto checkExtract = [&](int col, bool byRowNumbers) {
    const auto& src = children[col];
    auto result = BaseVector::create(src->type(), kOffset, pool());
    for (vector_size_t i = 0; i < kOffset; ++i) {
      result->copy(src.get(), i, i + 1, 1);
    }
    if (byRowNumbers) {
      container.extractColumnResident(
          stored.data(),
          {rowNumbers.data(), rowNumbers.size()},
          col,
          kOffset,
          result);
    } else {
      container.extractColumnResident(
          directRows.data(), kRows, col, kOffset, result);
    }
    ASSERT_EQ(kOffset + kRows, result->size());
    for (vector_size_t i = 0; i < kOffset; ++i) {
      EXPECT_TRUE(result->equalValueAt(src.get(), i, i + 1));
    }
    for (vector_size_t i = 0; i < kRows; ++i) {
      const bool missing =
          byRowNumbers ? rowNumbers[i] < 0 : directRows[i] == nullptr;
      if (missing || src->isNullAt(i)) {
        EXPECT_TRUE(result->isNullAt(kOffset + i));
      } else {
        EXPECT_TRUE(result->equalValueAt(src.get(), kOffset + i, i));
      }
    }
  };
  checkExtract(8, false);
  checkExtract(8, true);
  checkExtract(9, false);
  checkExtract(9, true);
}

TEST_F(BmRowContainerTest, ExtractRejectsNonFlatOrWrongType) {
  auto input = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  BmRowContainer container(
      {BIGINT()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  const auto rows = storeAll(container, input);
  const std::vector<vector_size_t> selected{0, 1, 2};

  auto constantResult =
      BaseVector::createConstant(BIGINT(), int64_t{0}, 3, pool());
  EXPECT_THROW(
      container.extractColumnResident(rows.data(), 3, 0, 0, constantResult),
      BoltRuntimeError);
  EXPECT_THROW(
      container.extractColumnResident(
          rows.data(),
          {selected.data(), selected.size()},
          0,
          0,
          constantResult),
      BoltRuntimeError);

  auto wrongTypeResult = BaseVector::create(INTEGER(), 3, pool());
  EXPECT_THROW(
      container.extractColumnResident(rows.data(), 3, 0, 0, wrongTypeResult),
      BoltRuntimeError);
  EXPECT_THROW(
      container.extractColumnResident(
          rows.data(),
          {selected.data(), selected.size()},
          0,
          0,
          wrongTypeResult),
      BoltRuntimeError);
}

TEST_F(BmRowContainerTest, ExtractResetsCachedMetadataAndRollsBackOnOom) {
  const std::string utf8Long(
      "你好世界_long_utf8_payload_0123456789_abcdefghijkl");
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({1, std::nullopt, 3, 4}),
      makeNullableFlatVector<std::string>(
          {"ascii", std::nullopt, utf8Long, "inline"}),
  });
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  const auto rows = storeAll(container, input);
  const std::vector<vector_size_t> rowNumbers{0, 1, 2, 3};

  // 1. Reused VARCHAR vector after clearNulls(0, size) (nullCount_ == 0) and
  // setAllIsAscii(true).
  for (bool byRowNumbers : {false, true}) {
    auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
    result->setNull(0, true);
    result->clearNulls(0, result->size());
    ASSERT_EQ(result->getNullCount(), std::optional<vector_size_t>(0));
    auto* flat = result->asFlatVector<StringView>();
    flat->setAllIsAscii(true);

    if (byRowNumbers) {
      container.extractColumnResident(
          rows.data(),
          {rowNumbers.data(), rowNumbers.size()},
          1,
          0,
          result,
          true);
    } else {
      container.extractColumnResident(
          rows.data(), rows.size(), 1, 0, result, true);
    }
    EXPECT_FALSE(result->getNullCount().has_value());
    EXPECT_FALSE(result->isNullAt(0));
    EXPECT_TRUE(result->isNullAt(1));
    EXPECT_FALSE(result->isNullAt(2));
    EXPECT_EQ(flat->valueAt(2).str(), utf8Long);
    SelectivityVector allRows(result->size());
    EXPECT_EQ(flat->isAscii(allRows), std::nullopt);
    EXPECT_NO_THROW(result->validate());
  }

  // 2. Reused BIGINT vector after clearNulls(0, size) (nullCount_ == 0).
  for (bool byRowNumbers : {false, true}) {
    auto result = BaseVector::create(BIGINT(), rows.size(), pool());
    result->setNull(0, true);
    result->clearNulls(0, result->size());
    ASSERT_EQ(result->getNullCount(), std::optional<vector_size_t>(0));

    if (byRowNumbers) {
      container.extractColumnResident(
          rows.data(),
          {rowNumbers.data(), rowNumbers.size()},
          0,
          0,
          result,
          true);
    } else {
      container.extractColumnResident(
          rows.data(), rows.size(), 0, 0, result, true);
    }
    EXPECT_FALSE(result->getNullCount().has_value());
    EXPECT_FALSE(result->isNullAt(0));
    EXPECT_TRUE(result->isNullAt(1));
    EXPECT_EQ(result->asFlatVector<int64_t>()->valueAt(2), 3);
    EXPECT_NO_THROW(result->validate());
  }

  // 3. resultOffset > 0 append into a FlatVector<StringView> with stringStats.
  auto prefixSrc = makeFlatVector<std::string>({"pre0", "pre1"});
  for (bool byRowNumbers : {false, true}) {
    auto result = BaseVector::create(VARCHAR(), 2, pool());
    result->copy(prefixSrc.get(), 0, 0, 2);
    auto* flat = result->asFlatVector<StringView>();
    flat->setStringViewStats(StringViewStats{.totalBytes = 8, .maxLength = 4});
    ASSERT_TRUE(flat->stringStats().has_value());

    if (byRowNumbers) {
      container.extractColumnResident(
          rows.data(),
          {rowNumbers.data(), rowNumbers.size()},
          1,
          2,
          result,
          true);
    } else {
      container.extractColumnResident(
          rows.data(), rows.size(), 1, 2, result, true);
    }
    ASSERT_EQ(result->size(), 6);
    EXPECT_EQ(flat->valueAt(0).str(), "pre0");
    EXPECT_EQ(flat->valueAt(1).str(), "pre1");
    EXPECT_TRUE(result->isNullAt(3));
    EXPECT_EQ(flat->valueAt(4).str(), utf8Long);
    EXPECT_NO_THROW(result->validate());
  }

  // 4. Pass 2 getRawStringBufferWithSpace OOM leaves no dangling StringViews.
  const std::string huge(512 << 10, 'x');
  auto hugeInput =
      makeRowVector({makeFlatVector<std::string>({huge, huge, huge, huge})});
  BmRowContainer hugeContainer(
      {VARCHAR()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  const auto hugeRows = storeAll(hugeContainer, hugeInput);
  auto tinyRoot = memory::memoryManager()->addRootPool(
      fmt::format("{}-oom-root", root_->name()),
      1 << 20,
      memory::MemoryReclaimer::create());
  auto tinyPool = tinyRoot->addLeafChild("oom-leaf");
  auto oomResult = BaseVector::create(VARCHAR(), 4, tinyPool.get());
  EXPECT_THROW(
      hugeContainer.extractColumnResident(
          hugeRows.data(), hugeRows.size(), 0, 0, oomResult, true),
      BoltRuntimeError);
  EXPECT_NO_THROW(oomResult->validate());
  auto* oomFlat = oomResult->asFlatVector<StringView>();
  for (vector_size_t i = 0; i < oomResult->size(); ++i) {
    EXPECT_EQ(oomFlat->valueAt(i).size(), 0);
  }
}

} // namespace
} // namespace bytedance::bolt::exec::bm
