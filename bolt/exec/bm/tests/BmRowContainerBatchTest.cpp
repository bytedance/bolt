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
#include "bolt/exec/VectorHasher.h"
#include "bolt/exec/bm/BmContainerRowSerde.h"
#include "bolt/exec/bm/BmRowLayout.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstring>
#include <iterator>
#include <limits>
#include <optional>
#include <string>
#include <vector>

namespace bytedance::bolt::exec::bm {
namespace {

using bytedance::bolt::memory::bm::MemoryTag;

class BmBatchAppendTypeTest : public BmRowContainerTest,
                              public testing::WithParamInterface<TypePtr> {
 public:
  static void SetUpTestSuite() {
    BmRowContainerTest::SetUpTestSuite();
  }

 protected:
  // Cross two 64-bit words and exercise a partial trailing word in Boolean
  // values and null bitmaps.
  static constexpr vector_size_t kRows = 130;

  VectorPtr makeValues(const TypePtr& type) {
    switch (type->kind()) {
      case TypeKind::BOOLEAN:
        return makeFlatVector<bool>(kRows, [](auto row) {
          return row % 3 == 0 || row == 63 || row == 64;
        });
      case TypeKind::TINYINT:
        return makeFlatVector<int8_t>(
            kRows, [](auto row) { return row - 65; }, nullptr, type);
      case TypeKind::SMALLINT:
        return makeFlatVector<int16_t>(
            kRows, [](auto row) { return (row - 65) * 503; }, nullptr, type);
      case TypeKind::INTEGER:
        return makeFlatVector<int32_t>(
            kRows, [](auto row) { return (row - 65) * 7919; }, nullptr, type);
      case TypeKind::BIGINT:
        return makeFlatVector<int64_t>(
            kRows,
            [](auto row) { return static_cast<int64_t>(row - 65) * 104729; },
            nullptr,
            type);
      case TypeKind::HUGEINT:
        return makeFlatVector<int128_t>(
            kRows,
            [](auto row) {
              return static_cast<int128_t>(row - 65) * (int128_t{1} << 80);
            },
            nullptr,
            type);
      case TypeKind::REAL:
        return makeFlatVector<float>(kRows, [](auto row) {
          return row == 63 ? std::numeric_limits<float>::quiet_NaN()
              : row == 64  ? -0.0f
              : row == 127 ? std::numeric_limits<float>::infinity()
              : row == 128 ? -std::numeric_limits<float>::infinity()
                           : (row - 65) * 1.25f;
        });
      case TypeKind::DOUBLE:
        return makeFlatVector<double>(kRows, [](auto row) {
          return row == 63 ? std::numeric_limits<double>::quiet_NaN()
              : row == 64  ? -0.0
              : row == 127 ? std::numeric_limits<double>::infinity()
              : row == 128 ? -std::numeric_limits<double>::infinity()
                           : (row - 65) * 1.25;
        });
      case TypeKind::TIMESTAMP:
        return makeFlatVector<Timestamp>(
            kRows, [](auto row) { return Timestamp(row - 65, row * 7919); });
      case TypeKind::VARCHAR:
      case TypeKind::VARBINARY:
        return makeFlatVector<std::string>(
            kRows,
            [](auto row) {
              return row % 7 == 0
                  ? std::string{}
                  : std::string("a\0z", 3) + std::string(row % 40, 'x');
            },
            nullptr,
            type);
      case TypeKind::ARRAY:
        return makeArrayVector<bool>(
            kRows,
            [](auto row) { return row % 4; },
            [](auto index) { return index % 3 == 0; },
            nullptr,
            [](auto index) { return index % 5 == 0; });
      case TypeKind::MAP:
        return makeMapVector<int64_t, bool>(
            kRows,
            [](auto row) { return row % 4; },
            [](auto index) { return index; },
            [](auto index) { return index % 3 == 0; },
            nullptr,
            [](auto index) { return index % 5 == 0; });
      case TypeKind::ROW:
        return makeRowVector(
            {"flag", "items", "text"},
            {makeValues(BOOLEAN()),
             makeValues(ARRAY(BOOLEAN())),
             makeValues(VARCHAR())});
      default:
        BOLT_FAIL("Unsupported batch test type {}", type->toString());
    }
  }

  VectorPtr makeMixedNullValues() {
    auto input = makeValues(GetParam());
    for (vector_size_t row = 0; row < kRows; row += 3) {
      input->setNull(row, true);
    }
    return input;
  }

  VectorPtr makeAllNullValues() {
    auto input = makeValues(GetParam());
    for (vector_size_t row = 0; row < kRows; ++row) {
      input->setNull(row, true);
    }
    return input;
  }

  void assertBatchRoundTrip(const VectorPtr& input, bool nullable) {
    SCOPED_TRACE(nullable ? "nullable column" : "non-nullable column");
    ASSERT_TRUE(input->type()->equivalent(*GetParam()));
    // Small row and heap blocks force the batch to span BM chunks.
    BmRowContainer container(
        {input->type()},
        {nullable},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        64,
        64);
    std::vector<char*> rows;
    container.appendBatch(makeRowVector({input}), kDefaultPartition, &rows);
    ASSERT_EQ(input->size(), rows.size());
    auto result = BaseVector::create(input->type(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
    test::assertEqualVectors(input, result);
  }
};

TEST_P(BmBatchAppendTypeTest, FlatInputWithoutNulls) {
  auto input = makeValues(GetParam());
  assertBatchRoundTrip(input, /*nullable=*/false);
  assertBatchRoundTrip(input, /*nullable=*/true);
}

TEST_P(BmBatchAppendTypeTest, FlatInputWithMixedNulls) {
  assertBatchRoundTrip(makeMixedNullValues(), /*nullable=*/true);
}

TEST_P(BmBatchAppendTypeTest, FlatInputWithAllNulls) {
  assertBatchRoundTrip(makeAllNullValues(), /*nullable=*/true);
}

TEST_P(BmBatchAppendTypeTest, NullBitmapBoundaries) {
  auto input = makeValues(GetParam());
  // Null both sides of byte and 64-bit word boundaries. Neighboring rows
  // remain non-null, so a shifted or missing null bit changes the result.
  for (vector_size_t row : {7, 8, 63, 64, 127, 128}) {
    input->setNull(row, true);
  }
  assertBatchRoundTrip(input, /*nullable=*/true);
}

TEST_P(BmBatchAppendTypeTest, DictionaryInput) {
  const auto reverse = [&](const VectorPtr& input) {
    return wrapInDictionary(makeIndicesInReverse(kRows), input);
  };
  auto nonNullInput = reverse(makeValues(GetParam()));
  assertBatchRoundTrip(nonNullInput, /*nullable=*/false);
  assertBatchRoundTrip(nonNullInput, /*nullable=*/true);
  assertBatchRoundTrip(reverse(makeMixedNullValues()), /*nullable=*/true);
  assertBatchRoundTrip(reverse(makeAllNullValues()), /*nullable=*/true);
}

TEST_P(BmBatchAppendTypeTest, ConstantAndDictionaryOverConstantInput) {
  // The source contains no top-level nulls. For BOOLEAN, indices 0 and 1
  // select true and false, respectively.
  auto values = makeValues(GetParam());
  for (vector_size_t sourceRow : {0, 1}) {
    SCOPED_TRACE(sourceRow);
    auto constant = BaseVector::wrapInConstant(kRows, sourceRow, values);
    auto dictionary = wrapInDictionary(makeIndicesInReverse(kRows), constant);
    assertBatchRoundTrip(constant, /*nullable=*/false);
    assertBatchRoundTrip(constant, /*nullable=*/true);
    assertBatchRoundTrip(dictionary, /*nullable=*/false);
    assertBatchRoundTrip(dictionary, /*nullable=*/true);
  }

  // Construct a null constant explicitly, independently of source row values.
  auto nullConstant = BaseVector::createNullConstant(GetParam(), kRows, pool());
  assertBatchRoundTrip(nullConstant, /*nullable=*/true);
  assertBatchRoundTrip(
      wrapInDictionary(makeIndicesInReverse(kRows), nullConstant),
      /*nullable=*/true);
}

INSTANTIATE_TEST_SUITE_P(
    AllSupportedTypes,
    BmBatchAppendTypeTest,
    testing::Values(
        BOOLEAN(),
        TINYINT(),
        SMALLINT(),
        INTEGER(),
        BIGINT(),
        HUGEINT(),
        REAL(),
        DOUBLE(),
        TIMESTAMP(),
        VARCHAR(),
        VARBINARY(),
        DATE(),
        INTERVAL_DAY_TIME(),
        INTERVAL_YEAR_MONTH(),
        DECIMAL(10, 2),
        DECIMAL(30, 4),
        ARRAY(BOOLEAN()),
        MAP(BIGINT(), BOOLEAN()),
        ROW({"flag", "items", "text"},
            {BOOLEAN(), ARRAY(BOOLEAN()), VARCHAR()})),
    [](const testing::TestParamInfo<TypePtr>& info) {
      auto name = info.param->toString();
      for (auto& character : name) {
        if (!std::isalnum(static_cast<unsigned char>(character))) {
          character = '_';
        }
      }
      return name;
    });

TEST_F(BmRowContainerTest, AppendBatchStoresComplexEncodings) {
  auto arrays = makeNullableArrayVector<std::string>({
      {{{"one", std::nullopt, std::string(40, 'x')}}},
      {{std::vector<std::optional<std::string>>{}}},
      {{{"three"}}},
  });
  auto indices = makeIndices({2, 0, 1});
  auto dictionary = BaseVector::wrapInDictionary(
      nullptr, indices, indices->size() / sizeof(vector_size_t), arrays);
  auto constant = BaseVector::wrapInConstant(3, 0, arrays);
  auto input = makeRowVector({dictionary, constant});
  BmRowContainer container(
      {arrays->type(), arrays->type()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64);

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(3, rows.size());

  auto dictionaryResult = BaseVector::create(arrays->type(), 3, pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 0, dictionaryResult, true);
  auto constantResult = BaseVector::create(arrays->type(), 3, pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 1, constantResult, true);

  auto expectedDictionary = makeNullableArrayVector<std::string>({
      {{{"three"}}},
      {{{"one", std::nullopt, std::string(40, 'x')}}},
      {{std::vector<std::optional<std::string>>{}}},
  });
  auto expectedConstant = makeNullableArrayVector<std::string>({
      {{{"one", std::nullopt, std::string(40, 'x')}}},
      {{{"one", std::nullopt, std::string(40, 'x')}}},
      {{{"one", std::nullopt, std::string(40, 'x')}}},
  });
  test::assertEqualVectors(expectedDictionary, dictionaryResult);
  test::assertEqualVectors(expectedConstant, constantResult);
}

TEST_F(BmRowContainerTest, AppendBatchAcceptsDistinctEqualArrayTypes) {
  const auto firstType = ARRAY(VARCHAR());
  const auto secondType = ARRAY(VARCHAR());
  ASSERT_NE(firstType.get(), secondType.get());
  ASSERT_TRUE(*firstType == *secondType);
  const std::vector<std::vector<std::optional<std::string>>> firstData{
      {"first", std::string(80, 'a')}, {}};
  const std::vector<std::vector<std::optional<std::string>>> secondData{
      {"second", std::nullopt}, {std::string(90, 'b')}};
  auto first = makeNullableArrayVector<std::string>(firstData, firstType);
  auto second = makeNullableArrayVector<std::string>(secondData, secondType);
  ASSERT_NE(first->type().get(), second->type().get());
  BmRowContainer container(
      {firstType}, {false}, 0, bufferManager_, MemoryTag::kTesting, 128, 64);
  std::vector<char*> rows;
  container.appendBatch(makeRowVector({first}), kDefaultPartition, &rows);
  container.appendBatch(makeRowVector({second}), kDefaultPartition, &rows);
  ASSERT_EQ(4, rows.size());
  auto actual = BaseVector::create(firstType, rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, actual);
  auto expectedData = firstData;
  expectedData.insert(expectedData.end(), secondData.begin(), secondData.end());
  auto expected = makeNullableArrayVector<std::string>(expectedData, firstType);
  test::assertEqualVectors(expected, actual);
}

TEST_F(BmRowContainerTest, AppendBatchAcceptsDistinctEqualRowTypes) {
  auto first = makeRowVector({"value"}, {makeFlatVector<int64_t>({1, 2})});
  auto second = makeRowVector({"value"}, {makeFlatVector<int64_t>({3, 4})});
  ASSERT_NE(first->type().get(), second->type().get());
  ASSERT_TRUE(*first->type() == *second->type());
  BmRowContainer container(
      {first->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  std::vector<char*> rows;
  container.appendBatch(makeRowVector({first}), kDefaultPartition, &rows);
  container.appendBatch(makeRowVector({second}), kDefaultPartition, &rows);
  ASSERT_EQ(4, rows.size());

  auto actual = BaseVector::create(first->type(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, actual);
  auto expected =
      makeRowVector({"value"}, {makeFlatVector<int64_t>({1, 2, 3, 4})});
  test::assertEqualVectors(expected, actual);
}

TEST_F(BmRowContainerTest, AppendBatchRejectsDifferentRowFieldNames) {
  const auto expectedType = ROW({"expected"}, {BIGINT()});
  auto nested = makeRowVector({"different"}, {makeFlatVector<int64_t>({1})});
  ASSERT_TRUE(expectedType->equivalent(*nested->type()));
  ASSERT_FALSE(*expectedType == *nested->type());
  BmRowContainer container(
      {expectedType}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  EXPECT_THROW(
      container.appendBatch(makeRowVector({nested})), BoltRuntimeError);
}

TEST_F(BmRowContainerTest, AppendBatchAcceptsDistinctEqualNestedRowTypes) {
  const auto makeNestedVectors = [&]() -> std::vector<VectorPtr> {
    auto arrayRow =
        makeRowVector({"expected"}, {makeFlatVector<int64_t>({1, 2})});
    auto arrayVec = makeArrayVector({0}, arrayRow);

    auto mapKeys = makeFlatVector<int64_t>({10});
    auto mapValues =
        makeRowVector({"expected"}, {makeFlatVector<int64_t>({20})});
    auto mapVec = makeMapVector({0}, mapKeys, mapValues);

    auto innerRow =
        makeRowVector({"expected"}, {makeFlatVector<int64_t>({30})});
    auto outerRow = makeRowVector({"outer"}, {innerRow});
    return {arrayVec, mapVec, outerRow};
  };

  auto first = makeRowVector(makeNestedVectors());
  auto second = makeRowVector(makeNestedVectors());
  for (vector_size_t col = 0; col < first->childrenSize(); ++col) {
    ASSERT_NE(
        first->childAt(col)->type().get(), second->childAt(col)->type().get());
  }

  std::vector<TypePtr> types;
  for (const auto& child : first->children()) {
    types.push_back(child->type());
  }
  BmRowContainer container(
      types,
      std::vector<bool>(types.size(), false),
      0,
      bufferManager_,
      MemoryTag::kTesting);
  std::vector<char*> rows;
  container.appendBatch(first, kDefaultPartition, &rows);
  container.appendBatch(second, kDefaultPartition, &rows);
  ASSERT_EQ(2, rows.size());

  for (vector_size_t col = 0; col < types.size(); ++col) {
    auto actual = BaseVector::create(types[col], rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), col, actual);
    EXPECT_EQ(rows.size(), actual->size());
    test::assertEqualVectors(first->childAt(col), actual->slice(0, 1));
    test::assertEqualVectors(second->childAt(col), actual->slice(1, 1));
  }
}

TEST_F(BmRowContainerTest, AppendBatchRejectsDifferentNestedRowFieldNames) {
  const auto checkRejected = [&](const TypePtr& expectedType,
                                 const VectorPtr& actualVector) {
    SCOPED_TRACE(fmt::format(
        "{} vs {}",
        expectedType->toString(),
        actualVector->type()->toString()));
    ASSERT_TRUE(*expectedType == *actualVector->type());
    BmRowContainer container(
        {expectedType}, {false}, 0, bufferManager_, MemoryTag::kTesting);
    EXPECT_THROW(
        container.appendBatch(makeRowVector({actualVector})), BoltRuntimeError);
  };

  auto badArray = makeArrayVector(
      {0}, makeRowVector({"different"}, {makeFlatVector<int64_t>({1})}));
  checkRejected(ARRAY(ROW({"expected"}, {BIGINT()})), badArray);

  auto badMap = makeMapVector(
      {0},
      makeFlatVector<int64_t>({1}),
      makeRowVector({"different"}, {makeFlatVector<int64_t>({2})}));
  checkRejected(MAP(BIGINT(), ROW({"expected"}, {BIGINT()})), badMap);

  auto badNestedRow = makeRowVector(
      {"outer"},
      {makeRowVector({"different"}, {makeFlatVector<int64_t>({3})})});
  checkRejected(ROW({"outer"}, {ROW({"expected"}, {BIGINT()})}), badNestedRow);
}

TEST_F(BmRowContainerTest, AppendBatchStoresFixedAndVariableRows) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({11, 22, 33}),
      makeFlatVector<std::string>({"alpha", "bravo", "charlie"}),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(3, rows.size());
  EXPECT_EQ(3, container.numRows());

  auto bigintResult = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, bigintResult);
  auto bigintFlat = bigintResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  EXPECT_EQ(11, bigintFlat->valueAt(0));
  EXPECT_EQ(22, bigintFlat->valueAt(1));
  EXPECT_EQ(33, bigintFlat->valueAt(2));

  auto varcharResult = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_EQ("alpha", varcharFlat->valueAt(0).str());
  EXPECT_EQ("bravo", varcharFlat->valueAt(1).str());
  EXPECT_EQ("charlie", varcharFlat->valueAt(2).str());
}

TEST_F(BmRowContainerTest, AppendBatchPreservesBooleanBitPatterns) {
  // Cross byte and word boundaries in the bit-packed source. The nullable
  // column exercises decoded.valueAt<bool>() as a reference for the fast path.
  auto values = makeFlatVector<bool>(
      130, [](auto row) { return row % 3 == 0 || row == 63 || row == 64; });
  auto input = makeRowVector({values, values});
  BmRowContainer container(
      {BOOLEAN(), BOOLEAN()},
      {false, true},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      64);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(input->size(), rows.size());

  for (int32_t column = 0; column < 2; ++column) {
    SCOPED_TRACE(column);
    auto result = BaseVector::create(BOOLEAN(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), column, result);
    test::assertEqualVectors(values, result);
  }
}

TEST_F(BmRowContainerTest, AppendBatchPreservesNulls) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({10, std::nullopt, 30}),
      makeNullableFlatVector<std::string>({"alpha", std::nullopt, "charlie"}),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(3, rows.size());
  auto bigintResult = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, bigintResult);
  auto bigintFlat = bigintResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  EXPECT_FALSE(bigintFlat->isNullAt(0));
  EXPECT_TRUE(bigintFlat->isNullAt(1));
  EXPECT_FALSE(bigintFlat->isNullAt(2));
  EXPECT_EQ(10, bigintFlat->valueAt(0));
  EXPECT_EQ(30, bigintFlat->valueAt(2));

  auto varcharResult = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_EQ("alpha", varcharFlat->valueAt(0).str());
  EXPECT_TRUE(varcharFlat->isNullAt(1));
  EXPECT_EQ("charlie", varcharFlat->valueAt(2).str());
}

TEST_F(BmRowContainerTest, AppendBatchStoresDecimalRows) {
  auto shortDecimalType = DECIMAL(10, 2);
  auto longDecimalType = DECIMAL(30, 4);
  BmRowContainer container(
      {shortDecimalType, longDecimalType},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({100, -250, 375}, shortDecimalType),
      makeFlatVector<int128_t>({1000, -2500, 3750}, longDecimalType),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(3, rows.size());

  auto shortResult = BaseVector::create(shortDecimalType, rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, shortResult);
  auto shortFlat = shortResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, shortFlat);
  EXPECT_EQ(100, shortFlat->valueAt(0));
  EXPECT_EQ(-250, shortFlat->valueAt(1));
  EXPECT_EQ(375, shortFlat->valueAt(2));

  auto longResult = BaseVector::create(longDecimalType, rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, longResult);
  auto longFlat = longResult->asFlatVector<int128_t>();
  ASSERT_NE(nullptr, longFlat);
  EXPECT_EQ(1000, longFlat->valueAt(0));
  EXPECT_EQ(-2500, longFlat->valueAt(1));
  EXPECT_EQ(3750, longFlat->valueAt(2));
}

TEST_F(BmRowContainerTest, AppendBatchCanCrossChunks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6}),
      makeFlatVector<std::string>(
          {"a", "bb", "ccc", "dddd", "eeeee", "ffffff"}),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(6, rows.size());
  auto bigintResult = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, bigintResult);
  auto bigintFlat = bigintResult->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  for (auto i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(i + 1, bigintFlat->valueAt(i));
  }

  auto varcharResult = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_EQ("a", varcharFlat->valueAt(0).str());
  EXPECT_EQ("bb", varcharFlat->valueAt(1).str());
  EXPECT_EQ("ccc", varcharFlat->valueAt(2).str());
  EXPECT_EQ("dddd", varcharFlat->valueAt(3).str());
  EXPECT_EQ("eeeee", varcharFlat->valueAt(4).str());
  EXPECT_EQ("ffffff", varcharFlat->valueAt(5).str());
}

TEST_F(BmRowContainerTest, AppendBatchStoresNonInlineStringsAcrossChunks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      32);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6}),
      makeFlatVector<std::string>({
          std::string(40, 'a'),
          std::string(41, 'b'),
          std::string(42, 'c'),
          std::string(43, 'd'),
          std::string(44, 'e'),
          std::string(45, 'f'),
      }),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(6, rows.size());
  auto varcharResult = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, varcharResult);
  auto varcharFlat = varcharResult->asFlatVector<StringView>();
  ASSERT_NE(nullptr, varcharFlat);
  EXPECT_EQ(std::string(40, 'a'), varcharFlat->valueAt(0).str());
  EXPECT_EQ(std::string(41, 'b'), varcharFlat->valueAt(1).str());
  EXPECT_EQ(std::string(42, 'c'), varcharFlat->valueAt(2).str());
  EXPECT_EQ(std::string(43, 'd'), varcharFlat->valueAt(3).str());
  EXPECT_EQ(std::string(44, 'e'), varcharFlat->valueAt(4).str());
  EXPECT_EQ(std::string(45, 'f'), varcharFlat->valueAt(5).str());
}

TEST_F(BmRowContainerDiskIoTest, AppendBatchOwnsStringsAfterInputRelease) {
  const std::array<TypePtr, 2> types{VARCHAR(), VARBINARY()};
  for (const auto& type : types) {
    std::vector<std::string> source{
        "inline", std::string(40, 'a'), std::string(80, '\0')};
    auto expected = makeFlatVector<std::string>(source, type);
    auto values = BaseVector::create(type, source.size(), pool());
    for (vector_size_t row = 0; row < source.size(); ++row) {
      values->asFlatVector<StringView>()->setNoCopy(
          row, StringView(source[row]));
    }
    auto input = makeRowVector({values});
    BmRowContainer container(
        {type},
        {false},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        128,
        64,
        nullptr,
        0,
        false,
        false,
        true);
    const std::array<uint64_t, 3> hashes{101, 202, 303};
    std::vector<char*> rows;
    container.appendBatch(input, kDefaultPartition, &rows, hashes);

    // Overwrite the borrowed source bytes before releasing all input vectors.
    // An accidentally retained input StringView would observe the new bytes.
    for (auto& value : source) {
      std::fill(value.begin(), value.end(), 'z');
    }
    input.reset();
    values.reset();

    const auto check = [&](const auto& storedRows) {
      ASSERT_EQ(expected->size(), storedRows.size());
      auto actual = BaseVector::create(type, storedRows.size(), pool());
      container.extractColumnResident(
          storedRows.data(), storedRows.size(), 0, actual);
      test::assertEqualVectors(expected, actual);
      for (size_t row = 0; row < storedRows.size(); ++row) {
        uint64_t actualHash = 0;
        std::memcpy(
            &actualHash,
            storedRows[row] + container.layout().cachedHashOffset(),
            sizeof(actualHash));
        EXPECT_EQ(hashes[row], actualHash);
      }
    };
    check(rows);

    auto segment = container.spillActiveSegment();
    auto session = container.beginBulkReadSegments({&segment, 1});
    check(session.loadRows());
  }
}

TEST_F(BmRowContainerTest, AppendBatchStoresMultipleNonInlineStringColumns) {
  BmRowContainer container(
      {BIGINT(), VARCHAR(), VARCHAR()},
      {false, false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      256,
      64);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3, 4}),
      makeFlatVector<std::string>({
          std::string(40, 'a'),
          std::string(41, 'b'),
          std::string(42, 'c'),
          std::string(43, 'd'),
      }),
      makeFlatVector<std::string>({
          std::string(44, 'e'),
          std::string(45, 'f'),
          std::string(46, 'g'),
          std::string(47, 'h'),
      }),
  });

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);

  ASSERT_EQ(4, rows.size());
  auto left = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, left);
  auto leftFlat = left->asFlatVector<StringView>();
  ASSERT_NE(nullptr, leftFlat);
  EXPECT_EQ(std::string(40, 'a'), leftFlat->valueAt(0).str());
  EXPECT_EQ(std::string(41, 'b'), leftFlat->valueAt(1).str());
  EXPECT_EQ(std::string(42, 'c'), leftFlat->valueAt(2).str());
  EXPECT_EQ(std::string(43, 'd'), leftFlat->valueAt(3).str());

  auto right = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 2, right);
  auto rightFlat = right->asFlatVector<StringView>();
  ASSERT_NE(nullptr, rightFlat);
  EXPECT_EQ(std::string(44, 'e'), rightFlat->valueAt(0).str());
  EXPECT_EQ(std::string(45, 'f'), rightFlat->valueAt(1).str());
  EXPECT_EQ(std::string(46, 'g'), rightFlat->valueAt(2).str());
  EXPECT_EQ(std::string(47, 'h'), rightFlat->valueAt(3).str());
}

// rowBlockId identifies physical row-block ownership. Group only adjacent equal
// ids; the id itself is not a chunk index.
std::vector<size_t> chunkRowCounts(const std::vector<RowId>& rowIds) {
  std::vector<size_t> chunkRows;
  BlockId previousRowBlock{kNoBlock};
  for (const auto& rowId : rowIds) {
    if (rowId.rowBlockId != previousRowBlock) {
      chunkRows.push_back(1);
      previousRowBlock = rowId.rowBlockId;
    } else {
      ++chunkRows.back();
    }
  }
  return chunkRows;
}

TEST_F(
    BmRowContainerDiskIoTest,
    BatchHeapTargetSealsShortChunksAndReloadStrings) {
  constexpr vector_size_t kRows = 65;
  constexpr uint32_t kHeapBlockSize = 512;
  auto ids =
      makeFlatVector<int64_t>(kRows, [](auto row) { return 1000 + row; });
  ids->setNull(32, true);
  auto stringsA = makeFlatVector<std::string>(kRows, [](auto row) {
    return std::string(40, static_cast<char>('a' + row));
  });
  auto stringsB = makeFlatVector<std::string>(kRows, [](auto row) {
    return std::string(20, static_cast<char>('k' + row));
  });
  auto input = makeRowVector({ids, stringsA, stringsB});

  const auto exercise = [&](uint64_t chunkHeapTargetBytes) {
    BmRowContainer container(
        {BIGINT(), VARCHAR(), VARCHAR()},
        {true, false, false},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        16384,
        kHeapBlockSize,
        nullptr,
        chunkHeapTargetBytes);
    const auto beforeAppend = bufferManager_->stats().allocatedBlocks;
    container.appendBatch(input);
    const auto allocatedBlocks =
        bufferManager_->stats().allocatedBlocks - beforeAppend;
    const auto segment = container.spillActiveSegment();
    auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
    const auto rowIds = session.listRowIds();
    ASSERT_EQ(kRows, rowIds.size());
    const auto chunkRows = chunkRowCounts(rowIds);
    if (chunkHeapTargetBytes != 0) {
      EXPECT_GT(chunkRows.size(), 1);
      // The target is soft: the final complete piece can cross it.
      EXPECT_LE(
          (allocatedBlocks - chunkRows.size()) * kHeapBlockSize,
          chunkRows.size() * (chunkHeapTargetBytes + 2 * kHeapBlockSize));
    } else {
      EXPECT_EQ(std::vector<size_t>({kRows}), chunkRows);
    }

    // Load once, release all pins, reclaim the resident blocks, then require
    // the reordered read below to reload from disk.
    auto firstLoad = session.loadRowsScoped({rowIds.data(), rowIds.size()});
    ASSERT_EQ(kRows, firstLoad.size());
    firstLoad.reset();
    ASSERT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
    ASSERT_GT(bufferManager_->reclaimableBytes(), 0);
    const auto beforeReclaim = bufferManager_->stats();
    memory::MemoryReclaimer::Stats reclaimStats;
    memory::ScopedMemoryArbitrationContext arbitrationContext(root_.get());
    ASSERT_GT(
        root_->reclaim(bufferManager_->reclaimableBytes(), 0, reclaimStats), 0);
    const auto afterReclaim = bufferManager_->stats();
    EXPECT_GT(afterReclaim.reclaimedBytes, beforeReclaim.reclaimedBytes);

    constexpr vector_size_t kReadOrder[]{64, 32, 31, 63, 0, 32, 1, 62, 64, 5};
    std::vector<RowId> reordered;
    reordered.reserve(std::size(kReadOrder));
    for (auto source : kReadOrder) {
      reordered.push_back(rowIds[source]);
    }
    auto loaded = session.loadRowsScoped({reordered.data(), reordered.size()});
    EXPECT_GT(
        bufferManager_->stats().spillReadCount, afterReclaim.spillReadCount);

    auto idResult = BaseVector::create(BIGINT(), loaded.size(), pool());
    container.extractColumnResident(
        loaded.data(), loaded.size(), 0, idResult, true);
    auto aResult = BaseVector::create(VARCHAR(), loaded.size(), pool());
    container.extractColumnResident(
        loaded.data(), loaded.size(), 1, aResult, true);
    auto bResult = BaseVector::create(VARCHAR(), loaded.size(), pool());
    container.extractColumnResident(
        loaded.data(), loaded.size(), 2, bResult, true);

    auto idFlat = idResult->asFlatVector<int64_t>();
    auto aFlat = aResult->asFlatVector<StringView>();
    auto bFlat = bResult->asFlatVector<StringView>();
    ASSERT_NE(nullptr, idFlat);
    ASSERT_NE(nullptr, aFlat);
    ASSERT_NE(nullptr, bFlat);
    for (size_t i = 0; i < std::size(kReadOrder); ++i) {
      const auto source = kReadOrder[i];
      EXPECT_EQ(source == 32, idFlat->isNullAt(i));
      if (source != 32) {
        EXPECT_EQ(1000 + source, idFlat->valueAt(i));
      }
      EXPECT_EQ(
          std::string(40, static_cast<char>('a' + source)),
          aFlat->valueAt(i).str());
      EXPECT_EQ(
          std::string(20, static_cast<char>('k' + source)),
          bFlat->valueAt(i).str());
    }
  };

  exercise(1024);
  exercise(0);
}

TEST_F(BmRowContainerDiskIoTest, BatchHeapTargetSealsComplexValuesAndReload) {
  constexpr vector_size_t kRows = 65;
  constexpr uint32_t kHeapBlockSize = 512;
  std::vector<std::vector<int64_t>> arrayData;
  std::vector<std::vector<std::pair<int64_t, std::optional<std::string>>>>
      mapData;
  arrayData.reserve(kRows);
  mapData.reserve(kRows);
  for (vector_size_t row = 0; row < kRows; ++row) {
    std::vector<int64_t> elements;
    for (vector_size_t i = 0; i < 2 + row % 3; ++i) {
      elements.push_back(row * 10 + i);
    }
    arrayData.push_back(std::move(elements));
    mapData.push_back({{row, std::string(18 + row % 5, 'm')}});
  }
  auto arrays = makeArrayVector<int64_t>(arrayData);
  auto maps = makeMapVector<int64_t, std::string>(mapData);
  auto nestedRows = makeRowVector(
      {"number", "text"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return 10000 + row; }),
       makeFlatVector<std::string>(kRows, [](auto row) {
         const auto length = row == 31 ? 96 : 24 + row % 7;
         return std::string(length, static_cast<char>('a' + row % 26));
       })});
  auto input = makeRowVector({arrays, maps, nestedRows});

  // Keep every complex value below the fixed heap block size, so every heap
  // block is exactly kHeapBlockSize and the allocated block count bounds the
  // per-chunk heap.
  const ContainerRowSerdeOptions options{.isKey = false};
  std::array<VectorPtr, 3> complexColumns{arrays, maps, nestedRows};
  for (const auto& column : complexColumns) {
    for (auto row = 0; row < kRows; ++row) {
      ASSERT_LT(
          BmContainerRowSerde::serializedSize(*column, row, options),
          kHeapBlockSize);
    }
  }

  // About two heap blocks per column. The batch needs more, so it spans
  // several chunks; without a target all rows would share one row block.
  constexpr uint64_t kChunkHeapTarget = 6 * kHeapBlockSize;
  BmRowContainer container(
      {arrays->type(), maps->type(), nestedRows->type()},
      {false, false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      16384,
      kHeapBlockSize,
      nullptr,
      kChunkHeapTarget);
  const auto beforeAppend = bufferManager_->stats().allocatedBlocks;
  container.appendBatch(input);
  const auto allocatedBlocks =
      bufferManager_->stats().allocatedBlocks - beforeAppend;

  const auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto rowIds = session.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());
  const auto chunkRows = chunkRowCounts(rowIds);
  ASSERT_GT(chunkRows.size(), 1);
  EXPECT_LE(
      (allocatedBlocks - chunkRows.size()) * kHeapBlockSize,
      chunkRows.size() * (kChunkHeapTarget + 3 * kHeapBlockSize));

  auto loaded = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, loaded.size());
  loaded.reset();
  ASSERT_EQ(0, bufferManager_->stats().pinnedResidentBytes);
  ASSERT_GT(bufferManager_->reclaimableBytes(), 0);
  memory::MemoryReclaimer::Stats reclaimStats;
  memory::ScopedMemoryArbitrationContext arbitrationContext(root_.get());
  ASSERT_GT(
      root_->reclaim(bufferManager_->reclaimableBytes(), 0, reclaimStats), 0);
  const auto afterReclaim = bufferManager_->stats();

  loaded = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  EXPECT_GT(
      bufferManager_->stats().spillReadCount, afterReclaim.spillReadCount);
  for (column_index_t column = 0; column < complexColumns.size(); ++column) {
    auto result =
        BaseVector::create(complexColumns[column]->type(), kRows, pool());
    container.extractColumnResident(
        loaded.data(), loaded.size(), column, result, true);
    test::assertEqualVectors(complexColumns[column], result);
  }
}

TEST_F(BmRowContainerTest, BatchEstimateSelectsWholeBatchOnlyBelowTarget) {
  constexpr vector_size_t kRows = 64;
  constexpr uint32_t kBlockBytes = 16384;
  const std::vector<TypePtr> types{VARCHAR(), VARCHAR(), BIGINT()};
  const std::vector<bool> nullable{false, false, false};
  auto input = makeRowVector({
      makeFlatVector<std::string>(
          kRows, [](auto) { return std::string(32, 'a'); }),
      makeFlatVector<std::string>(
          kRows, [](auto) { return std::string(32, 'b'); }),
      wrapInDictionary(
          makeIndicesInReverse(kRows),
          makeFlatVector<int64_t>(kRows, [](auto row) { return row; })),
  });
  const auto estimate = input->usedSize();
  ASSERT_GT(estimate, 0);
  ASSERT_LT(estimate, kBlockBytes);
  const BmRowLayout layout(types, nullable, 0, kBlockBytes);
  const auto check = [&](uint64_t target, bool expectWholeBatch) {
    BmRowContainer container(
        types,
        nullable,
        0,
        bufferManager_,
        MemoryTag::kTesting,
        kBlockBytes,
        kBlockBytes,
        nullptr,
        target);
    std::vector<char*> rows;
    container.appendBatch(input, kDefaultPartition, &rows);
    ASSERT_EQ(kRows, rows.size());
    const auto offset = layout.column(0).offset;
    const auto* previous =
        reinterpret_cast<const StringView*>(rows[31] + offset);
    const auto* next = reinterpret_cast<const StringView*>(rows[32] + offset);
    // Whole-batch writes all of column 0 before column 1; pieces interleave
    // the columns. Both layouts must read back identical values.
    EXPECT_EQ(
        expectWholeBatch, previous->data() + previous->size() == next->data());
    for (column_index_t column = 0; column < types.size(); ++column) {
      auto output = BaseVector::create(types[column], kRows, pool());
      container.extractColumnResident(rows.data(), rows.size(), column, output);
      test::assertEqualVectors(input->childAt(column), output);
    }
  };
  check(estimate + 1, true);
  check(estimate, false);
}

TEST_F(BmRowContainerTest, BatchEstimateUsesPiecesForStringDictionary) {
  constexpr vector_size_t kRows = 64;
  constexpr uint32_t kBlockBytes = 16384;
  const std::vector<TypePtr> types{VARCHAR(), VARCHAR()};
  const std::vector<bool> nullable{false, false};
  auto values =
      makeFlatVector<std::string>({std::string(32, 'a'), std::string(32, 'b')});
  std::vector<vector_size_t> indices(kRows);
  for (auto i = 0; i < kRows; ++i) {
    indices[i] = i % 2;
  }
  auto input = makeRowVector({
      BaseVector::wrapInConstant(kRows, 0, values),
      wrapInDictionary(makeIndices(indices), values),
  });
  BmRowContainer container(
      types,
      nullable,
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockBytes,
      kBlockBytes,
      nullptr,
      1 << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(kRows, rows.size());
  const BmRowLayout layout(types, nullable, 0, kBlockBytes);
  const auto offset = layout.column(0).offset;
  const auto* previous = reinterpret_cast<const StringView*>(rows[31] + offset);
  const auto* next = reinterpret_cast<const StringView*>(rows[32] + offset);
  EXPECT_NE(previous->data() + previous->size(), next->data());
  for (column_index_t column = 0; column < 2; ++column) {
    auto output = BaseVector::create(VARCHAR(), kRows, pool());
    container.extractColumnResident(rows.data(), rows.size(), column, output);
    test::assertEqualVectors(input->childAt(column), output);
  }
}

TEST_F(BmRowContainerTest, BatchEstimateHandlesUnloadedLazyInput) {
  constexpr vector_size_t kRows = 64;
  constexpr uint32_t kBlockBytes = 16384;
  auto lazy = makeLazyFlatVector<std::string>(
      kRows, [](auto) { return std::string(32, 'l'); });
  auto other = makeFlatVector<std::string>(
      kRows, [](auto) { return std::string(32, 'r'); });
  auto input = makeRowVector({lazy, other});
  ASSERT_FALSE(lazy->isLoaded());
  BmRowContainer container(
      {VARCHAR(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockBytes,
      kBlockBytes,
      nullptr,
      1 << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_TRUE(lazy->isLoaded());
  ASSERT_EQ(kRows, rows.size());
  const BmRowLayout layout(
      {VARCHAR(), VARCHAR()}, {false, false}, 0, kBlockBytes);
  const auto offset = layout.column(0).offset;
  const auto* previous = reinterpret_cast<const StringView*>(rows[31] + offset);
  const auto* next = reinterpret_cast<const StringView*>(rows[32] + offset);
  // An incomplete estimate chooses pieces even though the target is large.
  EXPECT_NE(previous->data() + previous->size(), next->data());
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(lazy->loadedVectorShared(), result);
}

TEST_F(BmRowContainerTest, BatchEstimateHandlesDictionaryOverLazyInput) {
  constexpr vector_size_t kRows = 160;
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "dictionary-lazy-wide-strings",
      1ULL << 30,
      memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  auto lazy = makeLazyFlatVector<std::string>(
      kRows, [](auto) { return std::string(1 << 20, 'l'); });
  auto dictionary = wrapInDictionary(makeIndicesInReverse(kRows), lazy);
  auto input = makeRowVector({dictionary});
  ASSERT_FALSE(lazy->isLoaded());
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_TRUE(lazy->isLoaded());
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  EXPECT_EQ(
      (std::vector<size_t>{128, 32}), chunkRowCounts(session.listRowIds()));
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(dictionary, result);
}

TEST_F(BmRowContainerTest, BatchStoreSkewedDictionaryStrings) {
  constexpr vector_size_t kRows = 256;
  auto base = makeFlatVector<std::string>(1024, [](auto row) {
    return row == 0 ? std::string(64 << 10, 'd') : std::string("x");
  });
  auto dictionary =
      wrapInDictionary(makeIndices(std::vector<vector_size_t>(kRows, 0)), base);
  auto input = makeRowVector({dictionary});
  ASSERT_LT(input->usedSize(), 2ULL << 20);
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      16 << 10,
      1 << 20,
      nullptr,
      2ULL << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(kRows, rows.size());
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  EXPECT_EQ(std::vector<size_t>(8, 32), chunkRowCounts(session.listRowIds()));
  EXPECT_EQ(8, container.heapTargetSealedChunks());
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(dictionary, result);
}

TEST_F(BmRowContainerTest, PopReleasesHeapSealedTailBeforeNextAppend) {
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      128,
      nullptr,
      128);
  auto input = makeRowVector({makeFlatVector<std::string>(
      {std::string(64, 'a'), std::string(64, 'b')})});
  container.appendBatch(input);

  container.popFrontRows(1);
  EXPECT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
  container.popFrontRows(1);
  EXPECT_EQ(bufferManager_->stats().pinnedResidentBytes, 0);

  container.appendBatch(input);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const SegmentRowRange range{segment, 2, 2};
  auto rows = session.loadRowsScoped({&range, 1});
  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(input->childAt(0), result);
}

TEST_F(BmRowContainerTest, PopReleasesFullRowBlockBeforeNextAppend) {
  constexpr uint32_t kRowBlockBytes = 128;
  BmRowContainer container(
      {BIGINT()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      kRowBlockBytes);
  const vector_size_t numRows = kRowBlockBytes / container.rowSize();
  auto input = makeRowVector(
      {makeFlatVector<int64_t>(numRows, [](auto row) { return row; })});
  container.appendBatch(input);
  EXPECT_EQ(0, container.heapTargetSealedChunks());
  ASSERT_GT(bufferManager_->stats().pinnedResidentBytes, 0);
  container.popFrontRows(numRows);
  EXPECT_EQ(bufferManager_->stats().pinnedResidentBytes, 0);

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  auto result = BaseVector::create(BIGINT(), numRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(input->childAt(0), result);
}

TEST_F(BmRowContainerDiskIoTest, SkewedDictionarySealsAtHeapTarget) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "dictionary-skewed-wide-strings",
      1ULL << 30,
      memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  constexpr vector_size_t kRows = 256;
  constexpr uint32_t kStringBytes = 1 << 20;
  auto base = makeFlatVector<std::string>(1024, [](auto row) {
    return row < 2 ? std::string(kStringBytes, 'a' + row) : std::string("x");
  });
  std::vector<vector_size_t> indices(kRows, 0);
  indices.back() = 1;
  auto dictionary = wrapInDictionary(makeIndices(indices), base);
  auto input = makeRowVector({dictionary});
  ASSERT_LT(input->usedSize(), 128ULL << 20);

  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  container.appendBatch(input);
  const auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto rowIds = session.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());
  ASSERT_NE(rowIds.front().rowBlockId, rowIds.back().rowBlockId);

  auto firstLoad = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  firstLoad.reset();
  memory::MemoryReclaimer::Stats reclaimStats;
  memory::ScopedMemoryArbitrationContext arbitrationContext(root_.get());
  ASSERT_GT(
      root_->reclaim(bufferManager_->reclaimableBytes(), 0, reclaimStats), 0);
  const auto beforeRead = bufferManager_->stats().spillReadCount;
  for (auto row : {0, kRows - 1}) {
    auto loaded = session.loadRowsScoped({&rowIds[row], 1});
    auto result = BaseVector::create(VARCHAR(), 1, pool());
    container.extractColumnResident(loaded.data(), 1, 0, result);
    EXPECT_EQ(
        result->asFlatVector<StringView>()->valueAt(0),
        base->valueAt(indices[row]));
  }
  EXPECT_GT(bufferManager_->stats().spillReadCount, beforeRead);
}

TEST_F(BmRowContainerTest, BatchEstimateUsesFlattenedStringStats) {
  constexpr vector_size_t kRows = 256;
  auto base = makeFlatVector<std::string>({std::string(64 << 10, 'd')});
  VectorPtr values =
      wrapInDictionary(makeIndices(std::vector<vector_size_t>(kRows, 0)), base);
  BaseVector::flattenVector(values);
  ASSERT_TRUE(values->asFlatVector<StringView>()->stringStats().has_value());
  auto input = makeRowVector({values});
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      16 << 10,
      1 << 20,
      nullptr,
      2ULL << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  EXPECT_GT(chunkRowCounts(session.listRowIds()).size(), 1);
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(values, result);
}

TEST_F(BmRowContainerTest, BatchStoreSharedStringBuffers) {
  constexpr vector_size_t kRows = 256;
  auto base = makeFlatVector<std::string>({std::string(64 << 10, 's')});
  auto shared = BaseVector::create(VARCHAR(), kRows, pool());
  auto* flat = shared->asFlatVector<StringView>();
  flat->acquireSharedStringBuffers(base.get());
  const auto value = base->asFlatVector<StringView>()->valueAt(0);
  for (vector_size_t row = 0; row < kRows; ++row) {
    flat->setNoCopy(row, value);
  }
  ASSERT_FALSE(flat->stringStats().has_value());
  auto input = makeRowVector({shared});
  ASSERT_LT(input->usedSize(), 2ULL << 20);
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      16 << 10,
      1 << 20,
      nullptr,
      2ULL << 20);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(kRows, rows.size());
  // Without string stats, the estimate counts the shared buffer only once.
  // The whole-batch copy therefore puts 16 MiB in one chunk at a 2 MiB target.
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  EXPECT_EQ(std::vector<size_t>{kRows}, chunkRowCounts(session.listRowIds()));
  auto result = BaseVector::create(VARCHAR(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(shared, result);
}

TEST_F(BmRowContainerTest, BatchHeapTargetSealsAtTheTarget) {
  constexpr uint32_t kHeapBlockSize = 1024;
  auto input = makeRowVector({
      makeFlatVector<std::string>(
          65, [](auto) { return std::string(64, 'a'); }),
      makeFlatVector<std::string>(
          65, [](auto) { return std::string(64, 'b'); }),
  });
  const auto next = std::static_pointer_cast<RowVector>(input->slice(0, 1));
  // The two columns share the heap tail: 130 values use nine 1 KiB blocks.
  constexpr uint64_t kBatchHeapBytes = 9 * kHeapBlockSize;
  constexpr uint32_t kRowBlockSize = 16384;
  const auto exercise = [&](uint64_t target,
                            uint32_t rowBlockSize,
                            const std::vector<size_t>& expectedChunkRows,
                            uint64_t expectedHeapSeals) {
    SCOPED_TRACE(
        fmt::format("target={} rowBlockSize={}", target, rowBlockSize));
    BmRowContainer container(
        {VARCHAR(), VARCHAR()},
        {false, false},
        0,
        bufferManager_,
        MemoryTag::kTesting,
        rowBlockSize,
        kHeapBlockSize,
        nullptr,
        target);
    std::vector<char*> rows;
    container.appendBatch(input, kDefaultPartition, &rows);
    container.appendBatch(next, kDefaultPartition, nullptr);
    EXPECT_EQ(expectedHeapSeals, container.heapTargetSealedChunks());
    const auto segment = container.activeSegmentId();
    auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
    EXPECT_EQ(expectedChunkRows, chunkRowCounts(session.listRowIds()));
    for (column_index_t column = 0; column < 2; ++column) {
      auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
      container.extractColumnResident(rows.data(), rows.size(), column, result);
      test::assertEqualVectors(input->childAt(column), result);
    }
  };
  exercise(kBatchHeapBytes - 1, kRowBlockSize, {65, 1}, 1);
  exercise(kBatchHeapBytes, kRowBlockSize, {65, 1}, 1);
  exercise(kBatchHeapBytes + 1, kRowBlockSize, {66}, 0);
  // A naturally full row block does not count as an early heap seal.
  const BmRowLayout layout(
      {VARCHAR(), VARCHAR()}, {false, false}, 0, kRowBlockSize);
  exercise(kBatchHeapBytes, 65 * layout.rowSize(), {65, 1}, 0);
}

TEST_F(BmRowContainerTest, BatchHeapEstimateStartsFreshAfterSealing) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "fresh-chunk-estimate", 1ULL << 30, memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  BmRowContainer container(
      {VARCHAR(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  auto large = makeFlatVector<std::string>({std::string(1 << 20, 'x')});
  auto small = makeFlatVector<std::string>({std::string(64, 'y')});
  container.appendBatch(makeRowVector({
      BaseVector::wrapInConstant(128, 0, large),
      BaseVector::wrapInConstant(128, 0, small),
  }));

  auto input = makeRowVector({
      makeFlatVector<std::string>(
          65, [](auto) { return std::string(64, 'a'); }),
      makeFlatVector<std::string>(
          65, [](auto) { return std::string(64, 'b'); }),
  });
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(193, ids.size());
  EXPECT_NE(ids[127].rowBlockId, ids[128].rowBlockId);
  // The small follow-up batch should fit in the new chunk.
  EXPECT_EQ(ids[128].rowBlockId, ids[192].rowBlockId);
  // A whole-batch write keeps column 0 contiguous across the 32-row boundary.
  const BmRowLayout layout({VARCHAR(), VARCHAR()}, {false, false}, 0, 4 << 20);
  const auto offset = layout.column(0).offset;
  const auto* previous = reinterpret_cast<const StringView*>(rows[31] + offset);
  const auto* next = reinterpret_cast<const StringView*>(rows[32] + offset);
  EXPECT_EQ(previous->data() + previous->size(), next->data());
  for (column_index_t column = 0; column < 2; ++column) {
    auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
    container.extractColumnResident(rows.data(), rows.size(), column, result);
    test::assertEqualVectors(input->childAt(column), result);
  }
}

TEST_F(BmRowContainerTest, BatchHeapEstimateHandlesSuddenWideFlatInput) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "large-batch-estimate", 1ULL << 30, memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  auto narrow = makeRowVector({makeFlatVector<std::string>(
      128, [](auto) { return std::string(64, 'n'); })});
  auto wide = makeRowVector({makeFlatVector<std::string>(
      65, [](auto row) { return std::string(2 << 20, 'a' + row % 26); })});
  std::vector<char*> rows;
  container.appendBatch(narrow, kDefaultPartition, &rows);
  container.appendBatch(wide, kDefaultPartition, &rows);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(193, ids.size());
  EXPECT_NE(ids.front().rowBlockId, ids.back().rowBlockId);
  auto result = BaseVector::create(VARCHAR(), 65, pool());
  container.extractColumnResident(rows.data() + 128, 65, 0, result);
  test::assertEqualVectors(wide->childAt(0), result);
}

TEST_F(BmRowContainerTest, BatchHeapEstimateHandlesWidthChangeWithinBatch) {
  constexpr vector_size_t kNarrowRows = 32;
  constexpr vector_size_t kWideRows = 64;
  constexpr uint64_t kTargetBytes = 8ULL << 20;
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "batch-width-change", 1ULL << 30, memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  auto values =
      makeFlatVector<std::string>(kNarrowRows + kWideRows, [](auto row) {
        return row < kNarrowRows ? std::string(64, 'n')
                                 : std::string(1 << 20, 'w');
      });
  auto input = makeRowVector({values});
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      kTargetBytes);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(kNarrowRows + kWideRows, ids.size());
  const auto chunks = chunkRowCounts(ids);
  EXPECT_GT(chunks.size(), 1);
  // The soft target permits the last piece to overshoot. The wide run must
  // still not accumulate into one chunk after the width change.
  size_t wideInChunk = 0;
  for (vector_size_t i = kNarrowRows; i < ids.size(); ++i) {
    if (i == kNarrowRows || ids[i].rowBlockId != ids[i - 1].rowBlockId) {
      wideInChunk = 0;
    }
    EXPECT_LE(++wideInChunk, 40);
  }
  auto result = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(values, result);
}

TEST_F(BmRowContainerTest, BatchHeapTargetSealsAfterFixed32RowPiece) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "fixed-piece-wide-strings",
      1ULL << 30,
      memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);

  // The maximum object_data width observed in the 20261024 case: three
  // values fit in a 4 MiB heap block. Prime with 31 rows so the 128 MiB
  // threshold is crossed within, rather than at the start of, a piece.
  auto value = makeFlatVector<std::string>({std::string(1'121'206, 'x')});
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  container.appendBatch(
      makeRowVector({BaseVector::wrapInConstant(31, 0, value)}));
  container.appendBatch(
      makeRowVector({BaseVector::wrapInConstant(128, 0, value)}));

  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(159, ids.size());
  EXPECT_EQ((std::vector<size_t>{95, 64}), chunkRowCounts(ids));
  std::vector<RowId> selected{ids[0], ids[94], ids[95], ids[158]};
  auto loaded = session.loadRowsScoped({selected.data(), selected.size()});
  auto result = BaseVector::create(VARCHAR(), selected.size(), pool());
  container.extractColumnResident(
      loaded.data(), selected.size(), 0, result, true);
  test::assertEqualVectors(
      BaseVector::wrapInConstant(selected.size(), 0, value), result);
}

TEST_F(BmRowContainerTest, BatchHeapEstimateAccountsForRepeatedString) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "large-batch-estimate", 1ULL << 30, memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  auto value = makeFlatVector<std::string>({std::string(1 << 20, 'x')});
  auto input = makeRowVector({BaseVector::wrapInConstant(512, 0, value)});
  ASSERT_LT(input->usedSize(), 128ULL << 20);
  RecordProperty("used_bytes", std::to_string(input->usedSize()));
  RecordProperty(
      "estimated_flat_bytes", std::to_string(input->estimateFlatSize()));
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  const auto before = bufferManager_->stats();
  container.appendBatch(input);
  const auto stored = bufferManager_->stats();
  const auto residentGrowth = stored.pinnedResidentBytes +
      stored.unpinnedResidentBytes - before.pinnedResidentBytes -
      before.unpinnedResidentBytes;
  // Multiple chunks are expected; a complete piece can cross the target.
  EXPECT_GE(residentGrowth, 528ULL << 20);
  EXPECT_LE(residentGrowth, 552ULL << 20);
  RecordProperty("resident_bytes", std::to_string(residentGrowth));
  auto tail =
      makeRowVector({makeFlatVector<std::string>({std::string(64, 't')})});
  container.appendBatch(tail);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(513, ids.size());
  const auto chunkRows = chunkRowCounts(ids);
  EXPECT_GE(chunkRows.size(), 4);
  for (const auto count : chunkRows) {
    EXPECT_LE(count, 132);
  }
}

TEST_F(BmRowContainerTest, BatchHeapEstimateAccountsForRepeatedArray) {
  bufferManager_.reset();
  root_ = memory::memoryManager()->addRootPool(
      "large-array-estimate", 1ULL << 30, memory::MemoryReclaimer::create());
  resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  auto value = makeArrayVector<int64_t>({std::vector<int64_t>(65536, 42)});
  auto repeated = BaseVector::wrapInConstant(512, 0, value);
  auto input = makeRowVector({repeated});
  ASSERT_LT(input->usedSize(), 128ULL << 20);
  BmRowContainer container(
      {value->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4 << 20,
      4 << 20,
      nullptr,
      128ULL << 20);
  container.appendBatch(input);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(512, ids.size());
  // Each serialized array has 512 KiB of values plus its null bitmap; seven
  // fit in a 4 MiB heap block. The 32-row boundaries seal at rows 224 and 448.
  EXPECT_EQ(ids[0].rowBlockId, ids[223].rowBlockId);
  EXPECT_NE(ids[223].rowBlockId, ids[224].rowBlockId);
  EXPECT_EQ(ids[224].rowBlockId, ids[447].rowBlockId);
  EXPECT_NE(ids[447].rowBlockId, ids[448].rowBlockId);
  EXPECT_EQ(ids[448].rowBlockId, ids[511].rowBlockId);
  std::vector<RowId> selected{
      ids[0], ids[223], ids[224], ids[447], ids[448], ids[511]};
  auto loaded = session.loadRowsScoped({selected.data(), selected.size()});
  auto result = BaseVector::create(value->type(), selected.size(), pool());
  container.extractColumnResident(loaded.data(), selected.size(), 0, result);
  test::assertEqualVectors(
      BaseVector::wrapInConstant(selected.size(), 0, value), result);
}

TEST_F(BmRowContainerTest, BatchHeapEstimateExpandsNestedRepeatedConstants) {
  constexpr vector_size_t kRows = 128;
  auto value = makeFlatVector<std::string>({std::string(4096, 'x')});
  auto elements = BaseVector::wrapInConstant(8, 0, value);
  auto array = makeArrayVector(std::vector<vector_size_t>{0}, elements);
  auto repeated = BaseVector::wrapInConstant(kRows, 0, array);
  auto input = makeRowVector({repeated});
  BmRowContainer container(
      {array->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      16 << 10,
      64 << 10,
      nullptr,
      256 << 10);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto ids = session.listRowIds();
  ASSERT_EQ(kRows, ids.size());
  EXPECT_GT(chunkRowCounts(ids).size(), 1);
  auto result = BaseVector::create(array->type(), kRows, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result);
  test::assertEqualVectors(repeated, result);
}

TEST_F(BmRowContainerTest, BatchHeapTargetAllowsOversizedSingleValue) {
  const std::string oversized(400, 'z');
  auto input = makeRowVector({makeFlatVector<std::string>({oversized})});
  BmRowContainer container(
      {VARCHAR()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      64,
      nullptr,
      128);

  container.appendBatch(input);
  const auto segment = container.activeSegmentId();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  const auto rowIds = session.listRowIds();
  ASSERT_EQ(1, rowIds.size());
  auto loaded = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  auto result = BaseVector::create(VARCHAR(), 1, pool());
  container.extractColumnResident(loaded.data(), 1, 0, result, true);
  auto* flatResult = result->asFlatVector<StringView>();
  ASSERT_NE(nullptr, flatResult);
  EXPECT_EQ(oversized, flatResult->valueAt(0).str());
}

TEST_F(
    BmRowContainerDiskIoTest,
    AppendBatchReloadsMultipleStringColumnsAcrossChunks) {
  BmRowContainer container(
      {BIGINT(), VARCHAR(), VARCHAR()},
      {false, false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64,
      nullptr,
      256);
  constexpr vector_size_t kRows = 12;
  auto input = makeRowVector({
      makeFlatVector<int64_t>(kRows, [](auto row) { return row + 100; }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return std::string(40 + row, static_cast<char>('a' + row));
          }),
      makeFlatVector<std::string>(
          kRows,
          [](auto row) {
            return std::string(48 + row, static_cast<char>('m' + row));
          }),
  });

  container.appendBatch(input);
  auto segment = container.spillActiveSegment();
  auto session = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = session.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());
  auto rows = session.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(kRows, rows.size());

  auto bigint = BaseVector::create(BIGINT(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, bigint);
  auto bigintFlat = bigint->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, bigintFlat);
  auto left = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 1, left);
  auto leftFlat = left->asFlatVector<StringView>();
  ASSERT_NE(nullptr, leftFlat);
  auto right = BaseVector::create(VARCHAR(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 2, right);
  auto rightFlat = right->asFlatVector<StringView>();
  ASSERT_NE(nullptr, rightFlat);

  for (auto row = 0; row < kRows; ++row) {
    EXPECT_EQ(row + 100, bigintFlat->valueAt(row));
    EXPECT_EQ(
        std::string(40 + row, static_cast<char>('a' + row)),
        leftFlat->valueAt(row).str());
    EXPECT_EQ(
        std::string(48 + row, static_cast<char>('m' + row)),
        rightFlat->valueAt(row).str());
  }
}

// ---------------------------------------------------------------------------
// Speculative complex-value write round-trip tests. Complex-type columns only
// (ARRAY / MAP / ROW). These exercise both the single-row store() path (via
// storeAll) and appendBatch() where noted.
// ---------------------------------------------------------------------------

// Heap tail large enough for every value: correct round-trip through both the
// single-row store() and batch appendBatch() paths.
TEST_F(BmRowContainerTest, SpeculativeHeapTailLargeEnough) {
  auto maps = makeMapVector<int64_t, std::string>({
      {{2, "two"}, {1, std::string(40, 'a')}},
      {{4, "four"}, {3, std::string(50, 'b')}},
      {{5, "five"}},
  });
  auto input = makeRowVector({maps});

  BmRowContainer single(
      {maps->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto singleRows = storeAll(single, input);
  ASSERT_EQ(3, singleRows.size());
  auto singleResult = BaseVector::create(maps->type(), 3, pool());
  single.extractColumnResident(
      singleRows.data(), singleRows.size(), 0, singleResult, true);
  test::assertEqualVectors(maps, singleResult);

  BmRowContainer batch(
      {maps->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  std::vector<char*> batchRows;
  batch.appendBatch(input, kDefaultPartition, &batchRows);
  ASSERT_EQ(3, batchRows.size());
  auto batchResult = BaseVector::create(maps->type(), 3, pool());
  batch.extractColumnResident(
      batchRows.data(), batchRows.size(), 0, batchResult, true);
  test::assertEqualVectors(maps, batchResult);
}

// A tiny heap block leaves each value's tail too small, forcing the overflow
// fallback that allocates a fresh block; values must still round-trip.
TEST_F(BmRowContainerTest, SpeculativeHeapTailTooSmall) {
  auto arrays = makeArrayVector<int64_t>({
      {1, 2, 3, 4, 5},
      {6, 7, 8, 9, 10},
      {11, 12, 13, 14, 15},
  });
  auto input = makeRowVector({arrays});

  // heapBlockSize of 64 bytes forces overflow between rows (~48 bytes each).
  BmRowContainer container(
      {arrays->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      64);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(3, rows.size());
  auto result = BaseVector::create(arrays->type(), 3, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(arrays, result);
}

// A value larger than the heap block size triggers an oversized block
// allocation; it must still round-trip.
TEST_F(BmRowContainerTest, SpeculativeValueLargerThanBlock) {
  auto arrays = makeArrayVector<std::string>({
      {std::string(200, 'x')},
      {std::string(300, 'y')},
  });
  auto input = makeRowVector({arrays});

  // heapBlockSize smaller than a single value forces oversized allocation.
  BmRowContainer container(
      {arrays->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      64);
  auto rows = storeAll(container, input);
  ASSERT_EQ(2, rows.size());
  auto result = BaseVector::create(arrays->type(), 2, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(arrays, result);
}

// Inline-sized values must not grow heap usage (resident behavior unchanged)
// and must round-trip: every stored StringView stays inline.
TEST_F(BmRowContainerTest, SpeculativeInlineValuesDoNotGrowHeap) {
  auto emptyArrays = makeArrayVector<int64_t>({{}, {}, {}});
  auto input = makeRowVector({emptyArrays});
  const ContainerRowSerdeOptions options{.isKey = false};
  for (vector_size_t row = 0; row < emptyArrays->size(); ++row) {
    ASSERT_LE(
        BmContainerRowSerde::serializedSize(*emptyArrays, row, options),
        StringView::kInlineSize);
  }

  BmRowContainer container(
      {emptyArrays->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto rows = storeAll(container, input);
  ASSERT_EQ(3, rows.size());

  // Every stored value must be an inline StringView (no heap payload). Rebuild
  // the layout with the same parameters to locate the column's StringView.
  BmRowLayout layout(
      {emptyArrays->type()},
      {false},
      0,
      static_cast<uint32_t>(
          memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge)));
  for (const auto* row : rows) {
    EXPECT_TRUE(reinterpret_cast<const StringView*>(layout.valueAddress(row, 0))
                    ->isInline());
  }

  auto result = BaseVector::create(emptyArrays->type(), 3, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(emptyArrays, result);
}

// A heap tail smaller than an inline-sized value forces the stack-buffer
// inline fallback: it must round-trip without growing the heap.
TEST_F(BmRowContainerTest, SpeculativeHeapTailSmallerThanInline) {
  // First row is a large array (forces a heap block, leaves a small tail);
  // second row is an empty array (inline, must fall back to a stack buffer if
  // the tail is too small).
  auto arrays = makeArrayVector<int64_t>({
      {1, 2, 3, 4, 5, 6, 7},
      {},
  });
  auto input = makeRowVector({arrays});

  BmRowContainer container(
      {arrays->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      64);
  auto rows = storeAll(container, input);
  ASSERT_EQ(2, rows.size());

  // The inline fallback keeps the second value in an inline StringView. Rebuild
  // the layout with the same parameters to locate it.
  BmRowLayout layout({arrays->type()}, {false}, 0, 4096);
  EXPECT_TRUE(
      reinterpret_cast<const StringView*>(layout.valueAddress(rows[1], 0))
          ->isInline());

  auto result = BaseVector::create(arrays->type(), 2, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(arrays, result);
}

// Null complex rows skip the writer entirely and round-trip as null, through
// both the single-row and batch paths.
TEST_F(BmRowContainerTest, SpeculativeNullableComplexValues) {
  auto arrays = makeNullableArrayVector<int64_t>(
      {{{1, 2, 3}}, std::nullopt, {{4, std::nullopt, 6}}, std::nullopt});
  auto input = makeRowVector({arrays});

  BmRowContainer single(
      {arrays->type()}, {true}, 0, bufferManager_, MemoryTag::kTesting);
  auto singleRows = storeAll(single, input);
  auto singleResult = BaseVector::create(arrays->type(), 4, pool());
  single.extractColumnResident(
      singleRows.data(), singleRows.size(), 0, singleResult, true);
  test::assertEqualVectors(arrays, singleResult);

  BmRowContainer batch(
      {arrays->type()}, {true}, 0, bufferManager_, MemoryTag::kTesting);
  std::vector<char*> batchRows;
  batch.appendBatch(input, kDefaultPartition, &batchRows);
  auto batchResult = BaseVector::create(arrays->type(), 4, pool());
  batch.extractColumnResident(
      batchRows.data(), batchRows.size(), 0, batchResult, true);
  test::assertEqualVectors(arrays, batchResult);
}

// Nested ARRAY<MAP> round-trips through both the single-row and batch paths.
TEST_F(BmRowContainerTest, SpeculativeNestedComplexRoundTrip) {
  using MapEntry = std::pair<int64_t, std::optional<std::string>>;
  const std::vector<MapEntry> firstMap{{2, "two"}, {1, "one"}};
  const std::vector<MapEntry> secondMap{{3, "three"}};
  const std::vector<std::vector<std::vector<MapEntry>>> arrayOfMapsData{
      {firstMap, secondMap}, {secondMap}};
  VectorPtr arrayOfMaps =
      makeArrayOfMapVector<int64_t, std::string>(arrayOfMapsData);
  auto input = makeRowVector({arrayOfMaps});

  BmRowContainer single(
      {arrayOfMaps->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  auto singleRows = storeAll(single, input);
  auto singleResult = BaseVector::create(arrayOfMaps->type(), 2, pool());
  single.extractColumnResident(
      singleRows.data(), singleRows.size(), 0, singleResult, true);
  test::assertEqualVectors(arrayOfMaps, singleResult);

  BmRowContainer batch(
      {arrayOfMaps->type()}, {false}, 0, bufferManager_, MemoryTag::kTesting);
  std::vector<char*> batchRows;
  batch.appendBatch(input, kDefaultPartition, &batchRows);
  auto batchResult = BaseVector::create(arrayOfMaps->type(), 2, pool());
  batch.extractColumnResident(
      batchRows.data(), batchRows.size(), 0, batchResult, true);
  test::assertEqualVectors(arrayOfMaps, batchResult);
}

// Dictionary and constant encoded inputs round-trip correctly.
TEST_F(BmRowContainerTest, SpeculativeWrappedEncodingsRoundTrip) {
  auto arrays = makeNullableArrayVector<std::string>({
      {{{std::nullopt, "short", std::string(40, 'x')}}},
      {{{"last"}}},
  });
  auto dictionary = wrapInDictionary(makeIndices({1, 0}), arrays);
  auto constant = BaseVector::wrapInConstant(2, 0, arrays);
  auto input = makeRowVector({dictionary, constant});

  BmRowContainer container(
      {arrays->type(), arrays->type()},
      {false, false},
      0,
      bufferManager_,
      MemoryTag::kTesting);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(2, rows.size());

  auto dictionaryResult = BaseVector::create(arrays->type(), 2, pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 0, dictionaryResult, true);
  auto expectedDictionary = makeNullableArrayVector<std::string>({
      {{{"last"}}},
      {{{std::nullopt, "short", std::string(40, 'x')}}},
  });
  test::assertEqualVectors(expectedDictionary, dictionaryResult);

  auto constantResult = BaseVector::create(arrays->type(), 2, pool());
  container.extractColumnResident(
      rows.data(), rows.size(), 1, constantResult, true);
  auto expectedConstant = makeNullableArrayVector<std::string>({
      {{{std::nullopt, "short", std::string(40, 'x')}}},
      {{{std::nullopt, "short", std::string(40, 'x')}}},
  });
  test::assertEqualVectors(expectedConstant, constantResult);
}

// Key MAPs with different physical entry order but equal contents compare
// equal and hash identically after store, i.e. canonical ordering is kept.
TEST_F(BmRowContainerTest, SpeculativeMapCanonicalHashCompare) {
  auto keyMaps = makeMapVector<int64_t, int64_t>({
      {{3, 30}, {1, 10}, {2, 20}},
      {{1, 10}, {2, 20}, {3, 30}},
  });
  auto input = makeRowVector({keyMaps});
  BmRowContainer container(
      {keyMaps->type()}, {false}, 1, bufferManager_, MemoryTag::kTesting);
  auto rows = storeAll(container, input);
  ASSERT_EQ(2, rows.size());

  // Logically-equal maps with different physical order compare equal and hash
  // identically.
  EXPECT_EQ(0, container.compare(rows[0], rows[1], 0));
  EXPECT_EQ(container.hash(rows[0], 0), container.hash(rows[1], 0));
}

// A batch whose values span several heap blocks round-trips for every row,
// including the ones straddling a block boundary.
TEST_F(BmRowContainerTest, SpeculativeBatchCrossesHeapBlocks) {
  std::vector<std::vector<int64_t>> data;
  for (int i = 0; i < 20; ++i) {
    data.push_back({i, i + 1, i + 2, i + 3});
  }
  auto arrays = makeArrayVector<int64_t>(data);
  auto input = makeRowVector({arrays});

  // Small heap block forces multiple block crossings within one batch.
  BmRowContainer container(
      {arrays->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      8192,
      64);
  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows);
  ASSERT_EQ(20, rows.size());
  auto result = BaseVector::create(arrays->type(), 20, pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(arrays, result);
}

// Uncommitted overflow tail bytes live beyond heap.used, so a spill+bulk-read
// round-trip reproduces the values with no leaked garbage. A tiny heap block
// forces the overflow that leaves such tail bytes behind.
TEST_F(BmRowContainerDiskIoTest, SpeculativeSpillExcludesUncommittedTail) {
  auto arrays = makeArrayVector<int64_t>({
      {1, 2, 3, 4, 5},
      {6, 7, 8, 9, 10},
      {11, 12, 13, 14, 15},
  });
  auto input = makeRowVector({arrays});

  BmRowContainer container(
      {arrays->type()},
      {false},
      0,
      bufferManager_,
      MemoryTag::kTesting,
      4096,
      64);
  container.appendBatch(input);

  auto segment = container.spillActiveSegment();
  auto session = container.beginBulkReadSegments({&segment, 1});
  auto rows = session.loadRows();
  ASSERT_EQ(3, rows.size());
  auto result = BaseVector::create(arrays->type(), rows.size(), pool());
  container.extractColumnResident(rows.data(), rows.size(), 0, result, true);
  test::assertEqualVectors(arrays, result);
}

TEST_F(BmRowContainerTest, CachedHashStoresExactValues) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64,
      nullptr,
      0,
      false,
      false,
      true);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<std::string>({"alpha", "bravo", "charlie"}),
  });
  const std::array<uint64_t, 3> hashes{
      0x1111222233334444ULL, 0x5555666677778888ULL, 0x9999aaaabbbbccccULL};

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows, hashes);

  ASSERT_EQ(3, rows.size());
  const auto offset = container.layout().cachedHashOffset();
  for (auto i = 0; i < rows.size(); ++i) {
    uint64_t actual = 0;
    std::memcpy(&actual, rows[i] + offset, sizeof(actual));
    EXPECT_EQ(hashes[i], actual);
  }
}

TEST_F(BmRowContainerTest, NullableBatchEncodingsPreserveSharedNullsAndHashes) {
  constexpr vector_size_t kRows = 19;
  for (int32_t encoding = 0; encoding < 3; ++encoding) {
    SCOPED_TRACE(encoding);
    const std::vector<TypePtr> types{
        BIGINT(), BOOLEAN(), HUGEINT(), VARCHAR(), VARCHAR()};
    BmRowContainer container(
        types,
        std::vector<bool>(types.size(), true),
        1,
        bufferManager_,
        MemoryTag::kTesting,
        256,
        128,
        nullptr,
        0,
        true,
        true,
        true);
    std::vector<char*> rows;
    // Switch from no nulls to mixed nulls and back without changing layout.
    for (int32_t batch = 0; batch < 3; ++batch) {
      SCOPED_TRACE(batch);
      auto isNull = [batch](vector_size_t row) {
        return batch == 1 && row % 3 == 0;
      };
      std::vector<VectorPtr> columns{
          makeFlatVector<int64_t>(
              kRows, [](auto row) { return 100 + row; }, isNull),
          makeFlatVector<bool>(kRows, [](auto row) { return row % 3 == 0; }),
          makeFlatVector<int128_t>(
              kRows, [](auto row) { return (int128_t{1} << 80) + row; }),
          makeFlatVector<std::string>(
              kRows,
              [](auto row) {
                return row % 2 == 0 ? std::string(40 + row, 'a') : "inline";
              }),
          makeFlatVector<std::string>(
              kRows,
              [](auto row) { return std::string(60 + row, 'b'); },
              isNull)};
      for (auto& column : columns) {
        if (encoding == 1) {
          column = BaseVector::wrapInDictionary(
              nullptr,
              makeIndices(kRows, [](auto row) { return kRows - row - 1; }),
              kRows,
              column);
        } else if (encoding == 2) {
          column =
              BaseVector::wrapInConstant(kRows, batch == 1 ? 0 : 1, column);
        }
      }
      auto input = makeRowVector(columns);
      std::vector<uint64_t> hashes(kRows);
      for (vector_size_t row = 0; row < kRows; ++row) {
        hashes[row] = 0xfedc000000000000ULL + batch * kRows + row;
      }
      const auto begin = rows.size();
      container.appendBatch(input, kDefaultPartition, &rows, hashes);
      ASSERT_EQ(begin + kRows, rows.size());
      for (auto column = 0; column < types.size(); ++column) {
        auto result = BaseVector::create(types[column], kRows, pool());
        container.extractColumnResident(
            rows.data() + begin, kRows, column, result, true);
        test::assertEqualVectors(columns[column], result);
      }
      for (vector_size_t row = 0; row < kRows; ++row) {
        uint64_t actual = 0;
        std::memcpy(
            &actual,
            rows[begin + row] + container.layout().cachedHashOffset(),
            sizeof(actual));
        EXPECT_EQ(hashes[row], actual);
      }
    }
  }
}

TEST_F(BmRowContainerTest, CachedHashGuardRejectsMismatchAndNonCachedInput) {
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
  });
  BmRowContainer cached(
      {BIGINT()},
      {false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64,
      nullptr,
      0,
      false,
      false,
      true);
  const std::array<uint64_t, 2> tooFew{11, 22};
  EXPECT_THROW(
      cached.appendBatch(input, kDefaultPartition, nullptr, tooFew),
      BoltRuntimeError);
  const std::array<uint64_t, 4> tooMany{11, 22, 33, 44};
  EXPECT_THROW(
      cached.appendBatch(input, kDefaultPartition, nullptr, tooMany),
      BoltRuntimeError);
  auto empty = std::static_pointer_cast<RowVector>(input->slice(0, 0));
  EXPECT_NO_THROW(cached.appendBatch(empty, kDefaultPartition, nullptr, {}));
  EXPECT_THROW(
      cached.appendBatch(empty, kDefaultPartition, nullptr, tooFew),
      BoltRuntimeError);

  BmRowContainer nonCached(
      {BIGINT()}, {false}, 1, bufferManager_, MemoryTag::kTesting, 128, 64);
  const std::array<uint64_t, 3> hashes{11, 22, 33};
  EXPECT_THROW(
      nonCached.appendBatch(input, kDefaultPartition, nullptr, hashes),
      BoltRuntimeError);
  EXPECT_THROW(
      nonCached.appendBatch(empty, kDefaultPartition, nullptr, tooFew),
      BoltRuntimeError);
}

TEST_F(BmRowContainerDiskIoTest, CachedHashReadbackSurvivesStringRebase) {
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      128,
      64,
      nullptr,
      0,
      false,
      false,
      true);
  auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3, 4}),
      makeFlatVector<std::string>(
          {std::string(40, 'a'),
           std::string(41, 'b'),
           std::string(42, 'c'),
           std::string(43, 'd')}),
  });
  const std::array<uint64_t, 4> hashes{101, 202, 303, 404};
  container.appendBatch(input, kDefaultPartition, nullptr, hashes);
  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  auto rows = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  ASSERT_EQ(hashes.size(), rows.size());
  rows.reset();
  EXPECT_GT(window.evictLoadedChunks(), 0);

  rows = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  const auto offset = container.layout().cachedHashOffset();
  for (auto i = 0; i < rows.size(); ++i) {
    uint64_t actual = 0;
    std::memcpy(&actual, rows.data()[i] + offset, sizeof(actual));
    EXPECT_EQ(hashes[i], actual);
  }
}

TEST_F(
    BmRowContainerDiskIoTest,
    CachedHashWithHeapTargetSealsAndPreservesHashes) {
  constexpr vector_size_t kRows = 96;
  constexpr uint32_t kHeapBlockSize = 512;
  constexpr uint64_t kChunkHeapTarget = 1024;
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      16384,
      kHeapBlockSize,
      nullptr,
      kChunkHeapTarget,
      false,
      false,
      true);
  // Nullable columns with null-free input exercise the null-free fixed/string
  // fast paths together with piecewise heap-target sealing and cached hashes.
  auto ids = makeFlatVector<int64_t>(kRows, [](auto row) { return 500 + row; });
  auto strings = makeFlatVector<std::string>(kRows, [](auto row) {
    return std::string(40 + (row % 7), static_cast<char>('a' + (row % 26)));
  });
  auto input = makeRowVector({ids, strings});
  std::vector<uint64_t> hashes(kRows);
  for (vector_size_t row = 0; row < kRows; ++row) {
    hashes[row] = 0xabcdef0000000000ULL + row * 131;
  }

  std::vector<char*> rows;
  container.appendBatch(input, kDefaultPartition, &rows, hashes);
  ASSERT_EQ(kRows, rows.size());
  EXPECT_GT(container.heapTargetSealedChunks(), 0);

  const auto checkRows = [&](const auto& storedRows) {
    ASSERT_EQ(kRows, storedRows.size());
    for (column_index_t col = 0; col < 2; ++col) {
      auto actual =
          BaseVector::create(input->childAt(col)->type(), kRows, pool());
      container.extractColumnResident(storedRows.data(), kRows, col, actual);
      test::assertEqualVectors(input->childAt(col), actual);
    }
    const auto offset = container.layout().cachedHashOffset();
    for (vector_size_t row = 0; row < kRows; ++row) {
      uint64_t actualHash = 0;
      std::memcpy(
          &actualHash, storedRows.data()[row] + offset, sizeof(actualHash));
      EXPECT_EQ(hashes[row], actualHash);
    }
  };
  checkRows(rows);

  auto segment = container.spillActiveSegment();
  auto window = container.beginReadOnlyWindowReadSegments({&segment, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());
  EXPECT_GT(chunkRowCounts(rowIds).size(), 1);
  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  checkRows(loaded);
}

TEST_F(
    BmRowContainerDiskIoTest,
    ResidentBatchDeepCopyPreservesValuesAndResetsJoinState) {
  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({7, std::nullopt, 7}),
      makeNullableFlatVector<std::string>(
          {"inline", std::nullopt, std::string(4096, 'x')}),
      makeFlatVector<std::string>(
          {"", std::string(80, '\0'), "binary"}, VARBINARY()),
      makeNullableArrayVector<int64_t>(
          {{{1, 2}}, std::nullopt, {{3, std::nullopt}}}),
      makeMapVector<int64_t, int64_t>({{{1, 2}}, {}, {{3, 4}, {5, 6}}}),
      makeRowVector(
          {makeFlatVector<int64_t>({11, 22, 33}),
           makeFlatVector<std::string>({"a", "b", std::string(100, 'r')})}),
      makeFlatVector<bool>({true, false, true}),
      makeFlatVector<int8_t>({-1, 0, 1}),
      makeFlatVector<int16_t>({-2, 0, 2}),
      makeFlatVector<int32_t>({-3, 0, 3}),
      makeFlatVector<float>({-1.5, 0, 1.5}),
      makeFlatVector<double>({-2.5, 0, 2.5}),
      makeFlatVector<int128_t>({-4, 0, 4}),
      makeFlatVector<Timestamp>(
          {Timestamp(1, 2), Timestamp(3, 4), Timestamp(5, 6)}),
      makeFlatVector<int64_t>({-100, 0, 100}, DECIMAL(10, 2)),
      makeFlatVector<int128_t>({-1000, 0, 1000}, DECIMAL(30, 4)),
  });
  for (const bool cache : {false, true}) {
    BmRowContainer container(
        input->type()->asRow().children(),
        std::vector<bool>(input->childrenSize(), true),
        input->childrenSize(),
        bufferManager_,
        MemoryTag::kTesting,
        512,
        64,
        nullptr,
        0,
        true,
        true,
        cache);
    std::vector<char*> source;
    const std::array<uint64_t, 3> hashes{101, 202, 303};
    container.appendBatch(
        input,
        0,
        &source,
        cache ? folly::Range<const uint64_t*>(hashes)
              : folly::Range<const uint64_t*>());
    const auto& layout = container.layout();
    for (auto* row : source) {
      std::memcpy(
          row + layout.nextRowPointerOffset(), &source[0], sizeof(char*));
      row[layout.probedFlagByteOffset()] |= layout.probedFlagMask();
    }
    std::vector<const char*> pointers(source.begin(), source.end());
    SelectivityVector selected(input->size());
    raw_vector<uint64_t> expectedHashes(input->size(), 0);
    std::vector<uint64_t> storedHashes(input->size(), 0);
    for (column_index_t column = 0; column < container.numKeyColumns();
         ++column) {
      auto hasher =
          VectorHasher::create(input->childAt(column)->type(), column);
      hasher->decode(*input->childAt(column), selected);
      hasher->hash(selected, column > 0, expectedHashes);
      for (size_t row = 0; row < pointers.size(); ++row) {
        const auto hash = container.hash(pointers[row], column);
        storedHashes[row] =
            column == 0 ? hash : bits::hashMix(storedHashes[row], hash);
        EXPECT_EQ(expectedHashes[row], storedHashes[row]);
      }
    }
    container.appendResidentRows({pointers.data(), pointers.size()}, 1);
    // Release the source before reading the copy, proving independent ownership
    // of oversized strings and already serialized complex payloads.
    const auto parent = container.spillActivePartitionSegment(0);
    container.releaseSegment(parent);
    const auto child = container.spillActivePartitionSegment(1);
    auto reader = container.beginBulkReadSegments({&child, 1});
    auto copied = reader.loadRows();
    ASSERT_EQ(3, copied.size());
    for (int32_t column = 0; column < input->childrenSize(); ++column) {
      auto result =
          BaseVector::create(input->childAt(column)->type(), 3, pool());
      container.extractColumnResident(
          copied.data(), copied.size(), column, result);
      test::assertEqualVectors(input->childAt(column), result);
    }
    for (size_t i = 0; i < copied.size(); ++i) {
      char* next;
      std::memcpy(
          &next, copied[i] + layout.nextRowPointerOffset(), sizeof(next));
      EXPECT_EQ(nullptr, next);
      EXPECT_EQ(
          0,
          copied[i][layout.probedFlagByteOffset()] & layout.probedFlagMask());
      if (cache) {
        uint64_t hash;
        std::memcpy(&hash, copied[i] + layout.cachedHashOffset(), sizeof(hash));
        EXPECT_EQ(hashes[i], hash);
      }
    }
  }
}

TEST_F(
    BmRowContainerTest,
    ResidentBatchCopyPreservesSharedNullByteAndHandlesEdgeCases) {
  // With 2 nullable columns, probedFlag shares byte 0 with column null bits.
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {true, true},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      256,
      64,
      nullptr,
      0,
      true,
      true,
      true);
  const auto& layout = container.layout();
  ASSERT_EQ(0, layout.probedFlagByteOffset());

  // Empty input is a no-op.
  EXPECT_NO_THROW(container.appendResidentRows({}, 0));
  EXPECT_EQ(0, container.numRows());

  // Null row pointer throws.
  const std::array<const char*, 1> nullRows{nullptr};
  EXPECT_THROW(container.appendResidentRows(nullRows, 0), BoltRuntimeError);

  auto input = makeRowVector({
      makeNullableFlatVector<int64_t>({1, std::nullopt, 3, std::nullopt}),
      makeNullableFlatVector<std::string>(
          {std::nullopt, std::string(40, 'x'), "ok", std::nullopt}),
  });
  const std::array<uint64_t, 4> hashes{11, 22, 33, 44};
  std::vector<char*> source;
  container.appendBatch(input, 0, &source, hashes);
  for (auto* row : source) {
    std::memcpy(row + layout.nextRowPointerOffset(), &source[0], sizeof(char*));
    row[layout.probedFlagByteOffset()] |= layout.probedFlagMask();
  }

  std::vector<const char*> pointers(source.begin(), source.end());
  container.appendResidentRows(pointers, 1);

  auto childSeg = container.finalizeActiveSegmentResident(1);
  auto reader = container.beginBulkReadSegments({&childSeg, 1});
  auto copied = reader.loadRows();
  ASSERT_EQ(4, copied.size());
  for (column_index_t col = 0; col < 2; ++col) {
    auto actual = BaseVector::create(input->childAt(col)->type(), 4, pool());
    container.extractColumnResident(copied.data(), 4, col, actual);
    test::assertEqualVectors(input->childAt(col), actual);
  }
  for (size_t i = 0; i < copied.size(); ++i) {
    char* next = nullptr;
    std::memcpy(&next, copied[i] + layout.nextRowPointerOffset(), sizeof(next));
    EXPECT_EQ(nullptr, next);
    EXPECT_EQ(
        0, copied[i][layout.probedFlagByteOffset()] & layout.probedFlagMask());
    uint64_t hash = 0;
    std::memcpy(&hash, copied[i] + layout.cachedHashOffset(), sizeof(hash));
    EXPECT_EQ(hashes[i], hash);
  }
}

TEST_F(BmRowContainerDiskIoTest, ResidentBatchCopySealsChunksAtHeapTarget) {
  constexpr vector_size_t kRows = 64;
  constexpr uint32_t kHeapBlockSize = 512;
  constexpr uint64_t kChunkHeapTarget = 1024;
  BmRowContainer sourceContainer(
      {BIGINT(), VARCHAR()},
      {true, true},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      16384,
      kHeapBlockSize,
      nullptr,
      0,
      true,
      true,
      true);
  BmRowContainer destContainer(
      {BIGINT(), VARCHAR()},
      {true, true},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      16384,
      kHeapBlockSize,
      nullptr,
      kChunkHeapTarget,
      true,
      true,
      true);

  auto ids = makeFlatVector<int64_t>(kRows, [](auto row) { return 700 + row; });
  auto strings = makeFlatVector<std::string>(kRows, [](auto row) {
    return std::string(64, static_cast<char>('a' + (row % 26)));
  });
  auto input = makeRowVector({ids, strings});
  std::vector<uint64_t> hashes(kRows);
  for (vector_size_t row = 0; row < kRows; ++row) {
    hashes[row] = 0x1234000000000000ULL + row * 97;
  }

  std::vector<char*> sourceRows;
  sourceContainer.appendBatch(input, 0, &sourceRows, hashes);
  const auto& layout = sourceContainer.layout();
  for (auto* row : sourceRows) {
    std::memcpy(
        row + layout.nextRowPointerOffset(), &sourceRows[0], sizeof(char*));
    row[layout.probedFlagByteOffset()] |= layout.probedFlagMask();
  }
  std::vector<const char*> pointers(sourceRows.begin(), sourceRows.end());
  destContainer.appendResidentRows(pointers, 1);
  EXPECT_GT(destContainer.heapTargetSealedChunks(), 0);

  auto childSeg = destContainer.spillActivePartitionSegment(1);
  auto window = destContainer.beginReadOnlyWindowReadSegments({&childSeg, 1});
  auto rowIds = window.listRowIds();
  ASSERT_EQ(kRows, rowIds.size());
  EXPECT_GT(chunkRowCounts(rowIds).size(), 1);
  auto loaded = window.loadRowsScoped({rowIds.data(), rowIds.size()});
  for (column_index_t col = 0; col < 2; ++col) {
    auto actual =
        BaseVector::create(input->childAt(col)->type(), kRows, pool());
    destContainer.extractColumnResident(loaded.data(), kRows, col, actual);
    test::assertEqualVectors(input->childAt(col), actual);
  }
  for (vector_size_t i = 0; i < kRows; ++i) {
    char* next = nullptr;
    std::memcpy(
        &next, loaded.data()[i] + layout.nextRowPointerOffset(), sizeof(next));
    EXPECT_EQ(nullptr, next);
    EXPECT_EQ(
        0,
        loaded.data()[i][layout.probedFlagByteOffset()] &
            layout.probedFlagMask());
    uint64_t hash = 0;
    std::memcpy(
        &hash, loaded.data()[i] + layout.cachedHashOffset(), sizeof(hash));
    EXPECT_EQ(hashes[i], hash);
  }
}

TEST_F(
    BmRowContainerTest,
    AppendBatchSealsChunkAtHeapBoundaryToAvoidTrailingHeapBlock) {
  constexpr uint32_t kBlockSize = 1U << 20;
  constexpr uint64_t kChunkHeapTarget = 16ULL << 20;
  constexpr vector_size_t kTotalRows = 50000;
  constexpr vector_size_t kBatchRows = 512;
  constexpr uint32_t kExpectedRowsPerChunk = kBlockSize / 24;
  static_assert(kExpectedRowsPerChunk == 43690);

  auto makeBatches = [&](size_t strLen) {
    std::vector<RowVectorPtr> batches;
    for (vector_size_t offset = 0; offset < kTotalRows; offset += kBatchRows) {
      const auto n = std::min(kBatchRows, kTotalRows - offset);
      auto ids = makeFlatVector<int64_t>(
          n, [offset](auto row) { return static_cast<int64_t>(offset + row); });
      auto vals = makeFlatVector<std::string>(n, [offset, strLen](auto row) {
        return std::string(
            strLen, static_cast<char>('a' + ((offset + row) % 26)));
      });
      batches.push_back(makeRowVector({ids, vals}));
    }
    return batches;
  };

  auto checkRoundTrip = [&](BmRowContainer& container,
                            SegmentId seg,
                            size_t strLen) {
    auto bulk = container.beginBulkReadSegments({&seg, 1});
    auto allRows = bulk.loadRows();
    ASSERT_EQ(kTotalRows, allRows.size());
    auto expectedIds = makeFlatVector<int64_t>(
        kTotalRows, [](auto row) { return static_cast<int64_t>(row); });
    auto expectedVals =
        makeFlatVector<std::string>(kTotalRows, [strLen](auto row) {
          return std::string(strLen, static_cast<char>('a' + (row % 26)));
        });
    auto actualIds = BaseVector::create(BIGINT(), kTotalRows, pool());
    auto actualVals = BaseVector::create(VARCHAR(), kTotalRows, pool());
    container.extractColumnResident(allRows.data(), kTotalRows, 0, actualIds);
    container.extractColumnResident(allRows.data(), kTotalRows, 1, actualVals);
    test::assertEqualVectors(expectedIds, actualIds);
    test::assertEqualVectors(expectedVals, actualVals);

    auto window = container.beginReadOnlyWindowReadSegments({&seg, 1});
    auto rowIds = window.listRowIds();
    ASSERT_EQ(kTotalRows, rowIds.size());
    const auto infos = container.chunkInfos({&seg, 1});
    ASSERT_EQ(2, infos.size());
    const std::vector<RowId> probeIds = {
        rowIds[0],
        rowIds[infos[0].rows.count - 1],
        rowIds[infos[0].rows.count],
        rowIds[kTotalRows - 1]};
    const std::vector<vector_size_t> probeIndices = {
        0,
        static_cast<vector_size_t>(infos[0].rows.count - 1),
        static_cast<vector_size_t>(infos[0].rows.count),
        kTotalRows - 1};
    auto loaded = window.loadRowsScoped({probeIds.data(), probeIds.size()});
    auto probedIds = BaseVector::create(BIGINT(), probeIds.size(), pool());
    auto probedVals = BaseVector::create(VARCHAR(), probeIds.size(), pool());
    container.extractColumnResident(
        loaded.data(), probeIds.size(), 0, probedIds);
    container.extractColumnResident(
        loaded.data(), probeIds.size(), 1, probedVals);
    auto* idVec = probedIds->as<FlatVector<int64_t>>();
    auto* valVec = probedVals->as<FlatVector<StringView>>();
    for (size_t i = 0; i < probeIndices.size(); ++i) {
      EXPECT_EQ(probeIndices[i], idVec->valueAt(i));
      EXPECT_EQ(
          std::string(strLen, static_cast<char>('a' + (probeIndices[i] % 26))),
          valVec->valueAt(i).str());
    }
  };

  // Positive case: 52B strings -> full chunk heap ~2.17 MiB (crosses 2 MiB at
  // u = 92.3% > 75%), so chunk 0 seals early before opening a 3rd heap block.
  const auto batches52 = makeBatches(52);
  {
    BmRowContainer container(
        {BIGINT(), VARCHAR()},
        {false, false},
        1,
        bufferManager_,
        MemoryTag::kTesting,
        kBlockSize,
        kBlockSize,
        nullptr,
        kChunkHeapTarget);
    for (const auto& batch : batches52) {
      container.appendBatch(batch, 0);
    }
    const auto seg = container.finalizeActiveSegmentResident(0);
    const auto infos = container.chunkInfos({&seg, 1});
    ASSERT_EQ(2, infos.size());
    EXPECT_EQ(3ULL << 20, infos[0].capacityBytes);
    EXPECT_LT(infos[0].rows.count, kExpectedRowsPerChunk);
    EXPECT_GT(infos[0].rows.count, 38000u);
    EXPECT_EQ(0u, container.heapTargetSealedChunks());
    checkRoundTrip(container, seg, 52);
  }

  // Negative control: chunkHeapTargetBytes == 0 disables early heap sealing, so
  // chunk 0 fills all 43,690 rows and allocates a 3rd 1 MiB heap block (4 MiB).
  {
    BmRowContainer container(
        {BIGINT(), VARCHAR()},
        {false, false},
        1,
        bufferManager_,
        MemoryTag::kTesting,
        kBlockSize,
        kBlockSize,
        nullptr,
        0);
    for (const auto& batch : batches52) {
      container.appendBatch(batch, 0);
    }
    const auto seg = container.finalizeActiveSegmentResident(0);
    const auto infos = container.chunkInfos({&seg, 1});
    ASSERT_EQ(2, infos.size());
    EXPECT_EQ(4ULL << 20, infos[0].capacityBytes);
    EXPECT_EQ(kExpectedRowsPerChunk, infos[0].rows.count);
  }

  // Non-triggering workload: 40B strings -> full chunk heap ~1.67 MiB (at
  // 1 MiB heap u = 60% < 66.7%), so 43,690 rows stay in one 3 MiB chunk.
  {
    BmRowContainer container(
        {BIGINT(), VARCHAR()},
        {false, false},
        1,
        bufferManager_,
        MemoryTag::kTesting,
        kBlockSize,
        kBlockSize,
        nullptr,
        kChunkHeapTarget);
    for (vector_size_t offset = 0; offset < kExpectedRowsPerChunk;
         offset += kBatchRows) {
      const auto n =
          std::min<vector_size_t>(kBatchRows, kExpectedRowsPerChunk - offset);
      auto ids = makeFlatVector<int64_t>(
          n, [offset](auto row) { return static_cast<int64_t>(offset + row); });
      auto vals = makeFlatVector<std::string>(n, [offset](auto row) {
        return std::string(40, static_cast<char>('a' + ((offset + row) % 26)));
      });
      container.appendBatch(makeRowVector({ids, vals}), 0);
    }
    const auto seg = container.finalizeActiveSegmentResident(0);
    const auto infos = container.chunkInfos({&seg, 1});
    ASSERT_EQ(1, infos.size());
    EXPECT_EQ(kExpectedRowsPerChunk, infos[0].rows.count);
    EXPECT_EQ(3ULL << 20, infos[0].capacityBytes);
  }
}

TEST_F(
    BmRowContainerTest,
    AppendResidentRowsSealsChunkAtHeapBoundaryToAvoidTrailingHeapBlock) {
  constexpr uint32_t kBlockSize = 1U << 20;
  constexpr uint64_t kChunkHeapTarget = 16ULL << 20;
  constexpr vector_size_t kTotalRows = 50000;
  constexpr vector_size_t kBatchRows = 512;
  constexpr uint32_t kExpectedRowsPerChunk = kBlockSize / 24;

  BmRowContainer sourceContainer(
      {BIGINT(), VARCHAR()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockSize,
      kBlockSize,
      nullptr,
      0);
  BmRowContainer destContainer(
      {BIGINT(), VARCHAR()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockSize,
      kBlockSize,
      nullptr,
      kChunkHeapTarget);

  std::vector<char*> sourceRows;
  sourceRows.reserve(kTotalRows);
  for (vector_size_t offset = 0; offset < kTotalRows; offset += kBatchRows) {
    const auto n = std::min(kBatchRows, kTotalRows - offset);
    auto ids = makeFlatVector<int64_t>(
        n, [offset](auto row) { return static_cast<int64_t>(offset + row); });
    auto vals = makeFlatVector<std::string>(n, [offset](auto row) {
      return std::string(52, static_cast<char>('a' + ((offset + row) % 26)));
    });
    sourceContainer.appendBatch(makeRowVector({ids, vals}), 0, &sourceRows);
  }
  std::vector<const char*> pointers(sourceRows.begin(), sourceRows.end());
  destContainer.appendResidentRows(pointers, 1);

  const auto seg = destContainer.finalizeActiveSegmentResident(1);
  const auto infos = destContainer.chunkInfos({&seg, 1});
  ASSERT_EQ(2, infos.size());
  EXPECT_EQ(3ULL << 20, infos[0].capacityBytes);
  EXPECT_LT(infos[0].rows.count, kExpectedRowsPerChunk);
  EXPECT_GT(infos[0].rows.count, 38000u);
  EXPECT_EQ(0u, destContainer.heapTargetSealedChunks());

  auto bulk = destContainer.beginBulkReadSegments({&seg, 1});
  auto copiedRows = bulk.loadRows();
  ASSERT_EQ(kTotalRows, copiedRows.size());
  auto expectedIds = makeFlatVector<int64_t>(
      kTotalRows, [](auto row) { return static_cast<int64_t>(row); });
  auto expectedVals = makeFlatVector<std::string>(kTotalRows, [](auto row) {
    return std::string(52, static_cast<char>('a' + (row % 26)));
  });
  auto actualIds = BaseVector::create(BIGINT(), kTotalRows, pool());
  auto actualVals = BaseVector::create(VARCHAR(), kTotalRows, pool());
  destContainer.extractColumnResident(
      copiedRows.data(), kTotalRows, 0, actualIds);
  destContainer.extractColumnResident(
      copiedRows.data(), kTotalRows, 1, actualVals);
  test::assertEqualVectors(expectedIds, actualIds);
  test::assertEqualVectors(expectedVals, actualVals);
}

TEST_F(
    BmRowContainerDiskIoTest,
    AppendBatchEarlySealZeroFitRowsAndSpillReloadPopFront) {
  constexpr uint32_t kBlockSize = 1U << 20;
  constexpr uint64_t kChunkHeapTarget = 16ULL << 20;
  constexpr vector_size_t kFirstRows = 40328;
  constexpr vector_size_t kSecondRows = 512;
  constexpr vector_size_t kTotalRows = kFirstRows + kSecondRows;

  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      1,
      bufferManager_,
      MemoryTag::kTesting,
      kBlockSize,
      kBlockSize,
      nullptr,
      kChunkHeapTarget);

  auto makeBatch = [&](vector_size_t offset, vector_size_t count) {
    return makeRowVector({
        makeFlatVector<int64_t>(
            count,
            [offset](auto r) { return static_cast<int64_t>(offset + r); }),
        makeFlatVector<std::string>(
            count,
            [offset](auto r) {
              return std::string(
                  52, static_cast<char>('a' + ((offset + r) % 26)));
            }),
    });
  };

  // Single batch fills 2 heap blocks to 20,164 * 2 = 40,328 rows (48 B left
  // in block 1 < safeHeapPerRow 58 B).
  container.appendBatch(makeBatch(0, kFirstRows), 0);
  // Next batch sees fitRows == 0 and seals chunk 0 before writing chunk 1.
  container.appendBatch(makeBatch(kFirstRows, kSecondRows), 0);

  const auto seg = container.spillActiveSegment();
  const auto infos = container.chunkInfos({&seg, 1});
  ASSERT_EQ(2, infos.size());
  EXPECT_EQ(static_cast<RowNumber>(kFirstRows), infos[0].rows.count);
  EXPECT_EQ(3ULL << 20, infos[0].capacityBytes);
  EXPECT_EQ(static_cast<RowNumber>(kSecondRows), infos[1].rows.count);
  EXPECT_EQ(0u, container.heapTargetSealedChunks());

  // Verify spill + reload + StringView rebasing through BulkReadSession.
  auto bulk = container.beginBulkReadSegments({&seg, 1});
  auto allRows = bulk.loadRows();
  ASSERT_EQ(kTotalRows, allRows.size());
  auto expected = makeBatch(0, kTotalRows);
  auto actualIds = BaseVector::create(BIGINT(), kTotalRows, pool());
  auto actualVals = BaseVector::create(VARCHAR(), kTotalRows, pool());
  container.extractColumnResident(allRows.data(), kTotalRows, 0, actualIds);
  container.extractColumnResident(allRows.data(), kTotalRows, 1, actualVals);
  test::assertEqualVectors(expected->childAt(0), actualIds);
  test::assertEqualVectors(expected->childAt(1), actualVals);
  EXPECT_GT(bulk.releaseLoadedChunks(), 0);

  // Pop early-sealed chunk 0 and verify chunk 1 via ChunkRowDirectory lookup.
  container.popFrontRows(kFirstRows);
  auto window = container.beginReadOnlyWindowReadSegments({&seg, 1});
  const SegmentRowRange tailRange{seg, kFirstRows, kSecondRows};
  auto tailRows = window.loadRowsScoped({&tailRange, 1});
  ASSERT_EQ(kSecondRows, tailRows.size());
  auto tailIds = BaseVector::create(BIGINT(), kSecondRows, pool());
  auto tailVals = BaseVector::create(VARCHAR(), kSecondRows, pool());
  container.extractColumnResident(tailRows.data(), kSecondRows, 0, tailIds);
  container.extractColumnResident(tailRows.data(), kSecondRows, 1, tailVals);
  auto expectedTail = makeBatch(kFirstRows, kSecondRows);
  test::assertEqualVectors(expectedTail->childAt(0), tailIds);
  test::assertEqualVectors(expectedTail->childAt(1), tailVals);
}

} // namespace
} // namespace bytedance::bolt::exec::bm
