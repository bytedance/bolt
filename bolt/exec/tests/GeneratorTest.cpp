/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates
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

#include <gtest/gtest.h>

#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "bolt/common/memory/Memory.h"
#include "bolt/core/Expressions.h"
#include "bolt/core/PlanNode.h"
#include "bolt/core/QueryConfig.h"
#include "bolt/exec/tests/utils/Cursor.h"
#include "bolt/type/Type.h"
#include "bolt/vector/BaseVector.h"
#include "bolt/vector/ComplexVector.h"
#include "bolt/vector/DecodedVector.h"
#include "bolt/vector/FlatVector.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::core;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::exec::test;

namespace {

class GeneratorTest : public testing::Test {
 public:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

 protected:
  void SetUp() override {
    rootPool_ = memory::memoryManager()->addRootPool("generator_test");
    pool_ = rootPool_->addLeafChild("leaf");
  }

  void forEachBatch(
      const PlanNodePtr& plan,
      int batchRows,
      const std::function<void(const RowVectorPtr&)>& fn) {
    CursorParameters params;
    params.planNode = plan;
    params.serialExecution = true;
    params.copyResult = false;
    params.queryConfigs[QueryConfig::kPreferredOutputBatchRows] =
        std::to_string(batchRows);
    params.queryConfigs[QueryConfig::kMaxOutputBatchRows] =
        std::to_string(batchRows);
    auto cursor = TaskCursor::create(params);
    cursor->start();
    cursor->setNoMoreSplits();
    while (cursor->moveNext()) {
      if (cursor->current()) {
        fn(cursor->current());
      }
    }
  }

  std::shared_ptr<memory::MemoryPool> rootPool_;
  std::shared_ptr<memory::MemoryPool> pool_;
};

} // namespace

TEST_F(GeneratorTest, explodeArrayOfStructBatchSize) {
  const auto structType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  const auto arrayType = ARRAY(structType);
  const auto inputType = ROW({"id", "arr"}, {BIGINT(), arrayType});
  const int numRows = 8;
  const int arrayLen = 4;
  const vector_size_t numElements = numRows * arrayLen;

  auto a = BaseVector::create<FlatVector<int64_t>>(
      BIGINT(), numElements, pool_.get());
  auto b = BaseVector::create<FlatVector<StringView>>(
      VARCHAR(), numElements, pool_.get());
  for (vector_size_t i = 0; i < numElements; ++i) {
    a->set(i, i);
    std::string value = "v" + std::to_string(i);
    b->set(i, StringView(value));
  }
  auto elements = std::make_shared<RowVector>(
      pool_.get(),
      structType,
      nullptr,
      numElements,
      std::vector<VectorPtr>{a, b});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(numRows, pool_.get());
  auto lengths = AlignedBuffer::allocate<vector_size_t>(numRows, pool_.get());
  auto* rawOffsets = offsets->asMutable<vector_size_t>();
  auto* rawLengths = lengths->asMutable<vector_size_t>();
  for (int i = 0; i < numRows; ++i) {
    rawOffsets[i] = i * arrayLen;
    rawLengths[i] = arrayLen;
  }
  auto arr = std::make_shared<ArrayVector>(
      pool_.get(), arrayType, nullptr, numRows, offsets, lengths, elements);
  auto id =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), numRows, pool_.get());
  for (int i = 0; i < numRows; ++i) {
    id->set(i, i);
  }
  auto input = std::make_shared<RowVector>(
      pool_.get(),
      inputType,
      nullptr,
      numRows,
      std::vector<VectorPtr>{id, arr});

  auto values =
      std::make_shared<ValuesNode>("values", std::vector<RowVectorPtr>{input});
  std::vector<FieldAccessTypedExprPtr> replicate{
      std::make_shared<FieldAccessTypedExpr>(BIGINT(), "id")};
  auto arrExpr = std::make_shared<FieldAccessTypedExpr>(arrayType, "arr");
  CallTypedExprPtr call =
      std::make_shared<CallTypedExpr>(structType, "explode", arrExpr);
  std::vector<std::string> names{"exploded"};
  std::optional<std::string> ordinality = std::nullopt;
  auto gen = std::make_shared<GeneratorNode>(
      "generator", replicate, call, names, ordinality, values, false);

  vector_size_t totalRows = 0;
  forEachBatch(gen, 8, [&](const RowVectorPtr& batch) {
    for (const auto& child : batch->children()) {
      EXPECT_EQ(child->size(), batch->size());
    }
    auto* ids = batch->childAt(0)->as<SimpleVector<int64_t>>();
    auto* exploded = batch->childAt(1)->as<RowVector>();
    auto* aCol = exploded->childAt(0)->as<SimpleVector<int64_t>>();
    auto* bCol = exploded->childAt(1)->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      const auto global = totalRows + i;
      EXPECT_EQ(ids->valueAt(i), global / arrayLen);
      EXPECT_EQ(aCol->valueAt(i), global);
      EXPECT_EQ(bCol->valueAt(i).str(), "v" + std::to_string(global));
    }
    totalRows += batch->size();
  });
  EXPECT_EQ(totalRows, numElements);
}

TEST_F(GeneratorTest, outerExplodeNullAndEmpty) {
  const auto structType = ROW({"a", "b"}, {BIGINT(), VARCHAR()});
  const auto arrayType = ARRAY(structType);
  const auto inputType = ROW({"id", "arr"}, {BIGINT(), arrayType});

  auto a = BaseVector::create<FlatVector<int64_t>>(BIGINT(), 3, pool_.get());
  auto b =
      BaseVector::create<FlatVector<StringView>>(VARCHAR(), 3, pool_.get());
  a->set(0, 10);
  b->set(0, StringView("e0"));
  a->set(1, 20);
  b->set(1, StringView("e1"));
  a->set(2, 30);
  b->set(2, StringView("e2"));
  auto elements = std::make_shared<RowVector>(
      pool_.get(), structType, nullptr, 3, std::vector<VectorPtr>{a, b});
  auto offsets = AlignedBuffer::allocate<vector_size_t>(4, pool_.get(), 0);
  auto lengths = AlignedBuffer::allocate<vector_size_t>(4, pool_.get(), 0);
  auto* rawOffsets = offsets->asMutable<vector_size_t>();
  auto* rawLengths = lengths->asMutable<vector_size_t>();
  // [e0, e1], null, [], [e2]
  rawOffsets[0] = 0;
  rawLengths[0] = 2;
  rawOffsets[1] = 0;
  rawLengths[1] = 0;
  rawOffsets[2] = 2;
  rawLengths[2] = 0;
  rawOffsets[3] = 2;
  rawLengths[3] = 1;
  auto nulls = AlignedBuffer::allocate<bool>(4, pool_.get(), bits::kNotNull);
  bits::setNull(nulls->asMutable<uint64_t>(), 1, true);
  auto arr = std::make_shared<ArrayVector>(
      pool_.get(), arrayType, nulls, 4, offsets, lengths, elements);
  auto id = BaseVector::create<FlatVector<int64_t>>(BIGINT(), 4, pool_.get());
  for (int i = 0; i < 4; ++i) {
    id->set(i, i);
  }
  auto input = std::make_shared<RowVector>(
      pool_.get(), inputType, nullptr, 4, std::vector<VectorPtr>{id, arr});

  auto values =
      std::make_shared<ValuesNode>("values", std::vector<RowVectorPtr>{input});
  std::vector<FieldAccessTypedExprPtr> replicate{
      std::make_shared<FieldAccessTypedExpr>(BIGINT(), "id")};
  auto arrExpr = std::make_shared<FieldAccessTypedExpr>(arrayType, "arr");
  CallTypedExprPtr call =
      std::make_shared<CallTypedExpr>(structType, "explode", arrExpr);
  std::vector<std::string> names{"exploded"};
  std::optional<std::string> ordinality = std::nullopt;
  auto gen = std::make_shared<GeneratorNode>(
      "generator", replicate, call, names, ordinality, values, true);

  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> valuesOut;
  forEachBatch(gen, 1024, [&](const RowVectorPtr& batch) {
    auto* idCol = batch->childAt(0)->as<SimpleVector<int64_t>>();
    DecodedVector exploded(*batch->childAt(1));
    auto* bCol = exploded.base()
                     ->as<RowVector>()
                     ->childAt(1)
                     ->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      ids.push_back(idCol->valueAt(i));
      if (exploded.isNullAt(i)) {
        valuesOut.push_back(std::nullopt);
      } else {
        valuesOut.push_back(bCol->valueAt(exploded.index(i)).str());
      }
    }
  });
  EXPECT_EQ(ids, (std::vector<int64_t>{0, 0, 1, 2, 3}));
  EXPECT_EQ(
      valuesOut,
      (std::vector<std::optional<std::string>>{
          std::string("e0"),
          std::string("e1"),
          std::nullopt,
          std::nullopt,
          std::string("e2")}));
}

TEST_F(GeneratorTest, explodeDictionaryWrappedArray) {
  const auto arrayType = ARRAY(BIGINT());
  const auto inputType = ROW({"id", "arr"}, {BIGINT(), arrayType});

  auto elements =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), 8, pool_.get());
  for (vector_size_t i = 0; i < 8; ++i) {
    elements->set(i, 10 * (i / 2 + 1) + i % 2);
  }
  auto offsets = AlignedBuffer::allocate<vector_size_t>(4, pool_.get());
  auto lengths = AlignedBuffer::allocate<vector_size_t>(4, pool_.get());
  auto* rawOffsets = offsets->asMutable<vector_size_t>();
  auto* rawLengths = lengths->asMutable<vector_size_t>();
  for (int i = 0; i < 4; ++i) {
    rawOffsets[i] = i * 2;
    rawLengths[i] = 2;
  }
  auto baseArr = std::make_shared<ArrayVector>(
      pool_.get(), arrayType, nullptr, 4, offsets, lengths, elements);
  auto indices = AlignedBuffer::allocate<vector_size_t>(4, pool_.get());
  auto* rawIndices = indices->asMutable<vector_size_t>();
  rawIndices[0] = 3;
  rawIndices[1] = 2;
  rawIndices[2] = 1;
  rawIndices[3] = 0;
  auto arr =
      BaseVector::wrapInDictionary(nullptr, indices, 4, std::move(baseArr));
  auto id = BaseVector::create<FlatVector<int64_t>>(BIGINT(), 4, pool_.get());
  for (int i = 0; i < 4; ++i) {
    id->set(i, i);
  }
  auto input = std::make_shared<RowVector>(
      pool_.get(), inputType, nullptr, 4, std::vector<VectorPtr>{id, arr});

  auto values =
      std::make_shared<ValuesNode>("values", std::vector<RowVectorPtr>{input});
  std::vector<FieldAccessTypedExprPtr> replicate{
      std::make_shared<FieldAccessTypedExpr>(BIGINT(), "id")};
  auto arrExpr = std::make_shared<FieldAccessTypedExpr>(arrayType, "arr");
  CallTypedExprPtr call =
      std::make_shared<CallTypedExpr>(BIGINT(), "explode", arrExpr);
  std::vector<std::string> names{"exploded"};
  std::optional<std::string> ordinality = std::nullopt;
  auto gen = std::make_shared<GeneratorNode>(
      "generator", replicate, call, names, ordinality, values, false);

  std::vector<int64_t> ids;
  std::vector<int64_t> explodedValues;
  forEachBatch(gen, 1024, [&](const RowVectorPtr& batch) {
    auto* idCol = batch->childAt(0)->as<SimpleVector<int64_t>>();
    auto* explodedCol = batch->childAt(1)->as<SimpleVector<int64_t>>();
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      ids.push_back(idCol->valueAt(i));
      explodedValues.push_back(explodedCol->valueAt(i));
    }
  });
  EXPECT_EQ(ids, (std::vector<int64_t>{0, 0, 1, 1, 2, 2, 3, 3}));
  EXPECT_EQ(
      explodedValues, (std::vector<int64_t>{40, 41, 30, 31, 20, 21, 10, 11}));
}

// Every input row references the same nested array. The exploded column must
// share that array instead of copying it once per output row.
TEST_F(GeneratorTest, explodeRepeatedNestedArray) {
  const auto innerType = ARRAY(BIGINT());
  const auto arrayType = ARRAY(innerType);
  const auto inputType = ROW({"id", "arr"}, {BIGINT(), arrayType});
  const vector_size_t numRows = 1'024;
  const vector_size_t innerSize = 10'000;

  auto innerElements =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), innerSize, pool_.get());
  for (vector_size_t i = 0; i < innerSize; ++i) {
    innerElements->set(i, i);
  }
  auto makeSingleArray = [&](const TypePtr& type, const VectorPtr& elements) {
    auto offsets = AlignedBuffer::allocate<vector_size_t>(1, pool_.get(), 0);
    auto lengths = AlignedBuffer::allocate<vector_size_t>(
        1, pool_.get(), elements->size());
    return std::make_shared<ArrayVector>(
        pool_.get(), type, nullptr, 1, offsets, lengths, elements);
  };
  auto innerArray = makeSingleArray(innerType, innerElements);
  auto outerArray = makeSingleArray(arrayType, innerArray);
  auto arr = BaseVector::wrapInConstant(numRows, 0, outerArray);
  auto id =
      BaseVector::create<FlatVector<int64_t>>(BIGINT(), numRows, pool_.get());
  for (vector_size_t i = 0; i < numRows; ++i) {
    id->set(i, i);
  }
  auto input = std::make_shared<RowVector>(
      pool_.get(),
      inputType,
      nullptr,
      numRows,
      std::vector<VectorPtr>{id, arr});

  auto values =
      std::make_shared<ValuesNode>("values", std::vector<RowVectorPtr>{input});
  std::vector<FieldAccessTypedExprPtr> replicate{
      std::make_shared<FieldAccessTypedExpr>(BIGINT(), "id")};
  auto arrExpr = std::make_shared<FieldAccessTypedExpr>(arrayType, "arr");
  CallTypedExprPtr call =
      std::make_shared<CallTypedExpr>(innerType, "explode", arrExpr);
  std::vector<std::string> names{"exploded"};
  std::optional<std::string> ordinality = std::nullopt;
  auto gen = std::make_shared<GeneratorNode>(
      "generator", replicate, call, names, ordinality, values, false);

  vector_size_t totalRows = 0;
  forEachBatch(gen, numRows, [&](const RowVectorPtr& batch) {
    const auto& exploded = batch->childAt(1);
    ASSERT_EQ(exploded->size(), batch->size());
    // The nested elements are shared, not materialized per output row.
    ASSERT_EQ(
        exploded->wrappedVector()->as<ArrayVector>()->elements()->size(),
        innerSize);

    DecodedVector decoded(*exploded);
    auto* base = decoded.base()->as<ArrayVector>();
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      ASSERT_FALSE(decoded.isNullAt(i));
      ASSERT_EQ(base->sizeAt(decoded.index(i)), innerSize);
    }
    totalRows += batch->size();
  });
  EXPECT_EQ(totalRows, numRows);
}
