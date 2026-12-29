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

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <bit>
#include <type_traits>
#include <unordered_map>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/process/ProcessBase.h"
#include "bolt/exec/HashTable.h"
#include "bolt/exec/HashTableSimd.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/HashTableSimdTestUtil.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::exec::test;

namespace bytedance::bolt::exec::test {

class HashTableSimdJoinTest : public HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
  }

  // Build vectors share the adversarial VARCHAR palette but only a
  // subset, so probe-side rows split between hits and misses.
  RowVectorPtr makeVarcharBuildVector(int32_t numRows) {
    auto palette = hashTableSimdVarcharValues();
    return makeRowVector(
        {"u_k", "u_v"},
        {makeFlatVector<std::string>(
             numRows,
             [&](auto row) { return palette[row % (palette.size() - 2)]; }),
         makeFlatVector<int64_t>(
             numRows, [](auto row) { return row * 31 % 991; })});
  }

  // Probe vectors include every palette entry, so the last two
  // (different multi-chunk and a non-existent key) miss.
  RowVectorPtr makeVarcharProbeVector(int32_t numRows) {
    auto palette = hashTableSimdVarcharValues();
    palette.push_back(std::string(16 * 1024, 'A')); // miss.
    palette.push_back("zzzz_no_match"); // miss.
    return makeRowVector(
        {"t_k", "t_v"},
        {makeFlatVector<std::string>(
             numRows,
             [&](auto row) { return palette[row % palette.size()]; },
             [](auto row) { return row % 41 == 0; }),
         makeFlatVector<int64_t>(numRows, [](auto row) { return row + 1; })});
  }

  template <typename T>
  void testComplexNanPayloadAndSignedZeroKeysWithRehash() {
    using Bits =
        std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
    constexpr Bits kNanPayloadA =
        std::is_same_v<T, float> ? 0x7fc00001ULL : 0x7ff8000000000001ULL;
    constexpr Bits kNanPayloadB =
        std::is_same_v<T, float> ? 0x7fc00011ULL : 0x7ff8000000000011ULL;
    const auto nanA = std::bit_cast<T>(kNanPayloadA);
    const auto nanB = std::bit_cast<T>(kNanPayloadB);
    constexpr vector_size_t kFiniteKeys = 4096;

    const auto buildValues = makeFlatVector<T>(kFiniteKeys + 2, [&](auto row) {
      if (row == 0) {
        return nanA;
      }
      if (row == 1) {
        return static_cast<T>(0.0);
      }
      return static_cast<T>(row - 1);
    });
    const auto buildVector = makeRowVector(
        {"u_k", "u_v"},
        {makeRowVector({"v"}, {buildValues}),
         makeFlatVector<int64_t>(
             kFiniteKeys + 2, [](auto row) { return row; })});
    const auto probeVector = makeRowVector(
        {"t_k", "t_v"},
        {makeRowVector(
             {"v"}, {makeFlatVector<T>({nanB, static_cast<T>(-0.0)})}),
         makeFlatVector<int64_t>({10, 20})});
    const auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    const auto plan =
        PlanBuilder(idGenerator)
            .values({probeVector})
            .hashJoin(
                {"t_k"},
                {"u_k"},
                PlanBuilder(idGenerator).values({buildVector}).planNode(),
                "",
                {"t_v", "u_v"},
                core::JoinType::kInner)
            .planNode();

    for (const bool simdEnabled : {false, true}) {
      if (simdEnabled && !process::hasAvx2()) {
        continue;
      }
      SCOPED_TRACE(fmt::format("SIMD enabled: {}", simdEnabled));
      std::shared_ptr<Task> task;
      const auto result =
          AssertQueryBuilder(plan)
              .config(core::QueryConfig::kHashAdaptivityEnabled, "false")
              .config(core::QueryConfig::kSimdHashTableEnabled, simdEnabled)
              .maxDrivers(1)
              .copyResults(pool_.get(), task);
      const auto stats =
          toPlanStats(task->taskStats()).at(plan->id()).customStats;
      ASSERT_GT(stats.at("hashtable.numRehashes").sum, 0);
      ASSERT_EQ(stats.at("hashtable.hashModeHash").sum, 1);

      ASSERT_EQ(result->size(), 2);
      const auto* probePayload =
          result->childAt(0)->asUnchecked<SimpleVector<int64_t>>();
      const auto* buildPayload =
          result->childAt(1)->asUnchecked<SimpleVector<int64_t>>();
      std::unordered_map<int64_t, int64_t> matches;
      for (vector_size_t row = 0; row < result->size(); ++row) {
        matches.emplace(probePayload->valueAt(row), buildPayload->valueAt(row));
      }
      EXPECT_EQ(
          matches, (std::unordered_map<int64_t, int64_t>{{10, 0}, {20, 1}}));
    }
  }
};

TEST_F(
    HashTableSimdJoinTest,
    complexNanPayloadAndSignedZeroKeysWithRehashReal) {
  testComplexNanPayloadAndSignedZeroKeysWithRehash<float>();
}

TEST_F(
    HashTableSimdJoinTest,
    complexNanPayloadAndSignedZeroKeysWithRehashDouble) {
  testComplexNanPayloadAndSignedZeroKeysWithRehash<double>();
}

TEST_F(HashTableSimdJoinTest, inner) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(2'000)};
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 4; ++b) {
    probeVectors.push_back(makeVarcharProbeVector(1'500));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v", "u_v"},
                      core::JoinType::kInner)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, leftOuter) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'200)};
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 3; ++b) {
    probeVectors.push_back(makeVarcharProbeVector(1'700));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v", "u_v"},
                      core::JoinType::kLeft)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, rightOuter) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(2'500)};
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 2; ++b) {
    probeVectors.push_back(makeVarcharProbeVector(1'200));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v", "u_k", "u_v"},
                      core::JoinType::kRight)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, antiJoin) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(900)};
  std::vector<RowVectorPtr> probeVectors{makeVarcharProbeVector(1'500)};
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v"},
                      core::JoinType::kAnti)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, leftSemiFilter) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'100)};
  std::vector<RowVectorPtr> probeVectors{makeVarcharProbeVector(1'300)};
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v"},
                      core::JoinType::kLeftSemiFilter)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, multiKeyMixedTypes) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  // Two-key join (BIGINT + VARCHAR). VARCHAR carries the adversarial
  // diversity. BIGINT covers extremes.
  std::vector<int64_t> bigintPalette = {
      std::numeric_limits<int64_t>::min(),
      -1,
      0,
      1,
      42,
      std::numeric_limits<int64_t>::max(),
  };
  auto varcharPalette = hashTableSimdVarcharValues();

  auto buildVector = makeRowVector(
      {"u_k1", "u_k2", "u_v"},
      {makeFlatVector<int64_t>(
           1'500,
           [&](auto row) { return bigintPalette[row % bigintPalette.size()]; }),
       makeFlatVector<std::string>(
           1'500,
           [&](auto row) {
             return varcharPalette[(row * 3) % varcharPalette.size()];
           }),
       makeFlatVector<int64_t>(
           1'500, [](auto row) { return row * 7 % 1009; })});

  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 3; ++b) {
    probeVectors.push_back(makeRowVector(
        {"t_k1", "t_k2", "t_v"},
        {makeFlatVector<int64_t>(
             1'300,
             [&](auto row) {
               return bigintPalette[(row + b) % bigintPalette.size()];
             },
             [](auto row) { return row % 47 == 0; }),
         makeFlatVector<std::string>(
             1'300,
             [&](auto row) {
               return varcharPalette[(row + b * 5) % varcharPalette.size()];
             },
             [](auto row) { return row % 53 == 0; }),
         makeFlatVector<int64_t>(1'300, [](auto row) { return row; })}));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k1", "t_k2"},
                      {"u_k1", "u_k2"},
                      PlanBuilder(idGen).values({buildVector}).planNode(),
                      "",
                      {"t_k1", "t_k2", "t_v", "u_v"},
                      core::JoinType::kInner)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, hotKeyHighDuplicateBuild) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  // Build side is dominated by one hot key (~2000 duplicates) plus a
  // smaller tail of unique keys; probe-side picks the hot key for ~50%
  // of rows so the SIMD survivor compaction must walk a long bucket
  // chain. Sized to keep Cartesian output manageable.
  auto buildVector = makeRowVector(
      {"u_k", "u_v"},
      {makeFlatVector<std::string>(
           2'000,
           [](auto row) {
             // 80% hot key, 20% tail.
             return row % 5 == 0 ? fmt::format("tail_{}", row) : "HOT_KEY";
           }),
       makeFlatVector<int64_t>(2'000, [](auto row) { return row; })});

  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 2; ++b) {
    probeVectors.push_back(makeRowVector(
        {"t_k", "t_v"},
        {makeFlatVector<std::string>(
             400,
             [b](auto row) {
               int r = (row + b) % 10;
               if (r < 5) {
                 return std::string("HOT_KEY"); // ~50% hot.
               }
               if (r < 8) {
                 return fmt::format("tail_{}", row * 5);
               }
               return fmt::format("miss_{}", row);
             }),
         makeFlatVector<int64_t>(
             400, [](auto row) { return row * 13 % 991; })}));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values({buildVector}).planNode(),
                      "",
                      {"t_k", "t_v", "u_v"},
                      core::JoinType::kInner)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, parallelBuild) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashTable::setHashMode",
      std::function<void(void*)>([](void* mode) {
        *reinterpret_cast<BaseHashTable::HashMode*>(mode) =
            BaseHashTable::HashMode::kHash;
      }));
  // Multi-driver execution: triggers the parallel HashBuild SIMD path
  // through HashTable::parallelJoinBuild().
  std::vector<RowVectorPtr> buildVectors;
  for (int b = 0; b < 8; ++b) {
    buildVectors.push_back(makeRowVector(
        {"u_k", "u_v"},
        {makeFlatVector<std::string>(
             2'000,
             [b](auto row) {
               return fmt::format("PRFX_{}_{}", row, (row * b * 17) % 257);
             }),
         makeFlatVector<int64_t>(
             2'000, [b](auto row) { return row + b * 1000; })}));
  }
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 4; ++b) {
    probeVectors.push_back(makeRowVector(
        {"t_k", "t_v"},
        {makeFlatVector<std::string>(
             1'500,
             [b](auto row) {
               return fmt::format("PRFX_{}_{}", row, (row * b * 17) % 257);
             }),
         makeFlatVector<int64_t>(
             1'500, [](auto row) { return row * 31 % 1013; })}));
  }
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors, true)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors, true).planNode(),
                      "",
                      {"t_k", "t_v", "u_v"},
                      core::JoinType::kInner)
                  .planNode();

  auto runWithDrivers = [&](bool enableSimd) {
    return AssertQueryBuilder(plan)
        .config(
            core::QueryConfig::kSimdHashTableEnabled,
            enableSimd ? "true" : "false")
        .config(
            core::QueryConfig::kMinTableRowsForParallelJoinBuild,
            "1000") // force parallel build path
        .maxDrivers(4)
        .copyResults(pool_.get());
  };
  auto scalarResult = runWithDrivers(false);
  auto simdResult = runWithDrivers(true);
  ASSERT_TRUE(test::assertEqualResults(
      std::vector<RowVectorPtr>{simdResult},
      std::vector<RowVectorPtr>{scalarResult}));
}

TEST_F(HashTableSimdJoinTest, fullOuter) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'300)};
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 3; ++b) {
    probeVectors.push_back(makeVarcharProbeVector(1'100));
  }

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v", "u_k", "u_v"},
                      core::JoinType::kFull)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, fullOuterEmptyBuild) {
  auto buildVector = makeRowVector(
      {"u_k", "u_v"},
      {makeFlatVector<std::string>(0, [](auto) { return std::string{}; }),
       makeFlatVector<int64_t>(0, [](auto) { return 0; })});
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t batch = 0; batch < 3; ++batch) {
    probeVectors.push_back(makeVarcharProbeVector(5'000));
  }
  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", {buildVector});

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values({buildVector}).planNode(),
                      "",
                      {"t_k", "t_v", "u_k", "u_v"},
                      core::JoinType::kFull)
                  .planNode();
  // Both settings share the synthetic-null output path, so compare with an
  // independent result instead of comparing the two executions to each other.
  for (bool simdEnabled : {false, true}) {
    SCOPED_TRACE(fmt::format("SIMD enabled: {}", simdEnabled));
    AssertQueryBuilder(plan, duckDbQueryRunner_)
        .config(core::QueryConfig::kSimdHashTableEnabled, simdEnabled)
        .assertResults(
            "SELECT t_k, t_v, u_k, u_v FROM t FULL OUTER JOIN u ON t_k = u_k");
  }
}

TEST_F(HashTableSimdJoinTest, leftSemiProject) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'000)};
  std::vector<RowVectorPtr> probeVectors{makeVarcharProbeVector(1'500)};

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, rightSemiFilter) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'600)};
  std::vector<RowVectorPtr> probeVectors;
  for (int b = 0; b < 2; ++b) {
    probeVectors.push_back(makeVarcharProbeVector(1'000));
  }

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"u_k", "u_v"},
                      core::JoinType::kRightSemiFilter)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, rightSemiProject) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeVarcharBuildVector(1'400)};
  std::vector<RowVectorPtr> probeVectors{makeVarcharProbeVector(1'100)};

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"u_k", "u_v", "match"},
                      core::JoinType::kRightSemiProject)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, nullAwareAntiJoinWithNulls) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  std::vector<RowVectorPtr> buildVectors{makeRowVector(
      {"u_k", "u_v"},
      {makeNullableFlatVector<std::string>(
           {"", "a", std::nullopt, std::string(13, 'N'), "zz"}),
       makeFlatVector<int64_t>({10, 20, 30, 40, 50})})};
  std::vector<RowVectorPtr> probeVectors{makeRowVector(
      {"t_k", "t_v"},
      {makeNullableFlatVector<std::string>(
           {"", "a", "miss", std::nullopt, std::string(13, 'N')}),
       makeFlatVector<int64_t>({1, 2, 3, 4, 5})})};

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k"},
                      {"u_k"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_v"},
                      core::JoinType::kAnti,
                      true /*nullAware*/)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, encodedProbeAndBuildKeys) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  auto makeEncodedJoinInput = [&](const std::string& keyName,
                                  const std::string& constName,
                                  const std::string& payloadName,
                                  int32_t rows,
                                  int32_t salt,
                                  bool includeMisses) {
    auto palette = hashTableSimdVarcharValues();
    if (includeMisses) {
      palette.push_back(std::string(16 * 1024, 'A'));
      palette.push_back("miss_key");
    }
    auto baseKey = makeFlatVector<std::string>(
        palette.size() * 4,
        [&](auto row) { return palette[(row + salt) % palette.size()]; },
        [salt](auto row) { return (row + salt) % 31 == 0; });
    auto indices = makeIndices(
        rows, [salt](auto row) { return (row * 41 + salt * 13) % 32; });
    auto dictionaryKey =
        BaseVector::wrapInDictionary(nullptr, indices, rows, baseKey);
    auto constantBase = makeFlatVector<std::string>({"", "constant"});
    auto constantEmptyKey = BaseVector::wrapInConstant(rows, 0, constantBase);
    return makeRowVector(
        {keyName, constName, payloadName},
        {dictionaryKey,
         constantEmptyKey,
         makeFlatVector<int64_t>(
             rows, [salt](auto row) { return (row * 17 + salt) % 1009; })});
  };

  std::vector<RowVectorPtr> buildVectors;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t b = 0; b < 3; ++b) {
    buildVectors.push_back(makeEncodedJoinInput(
        "u_k", "u_const", "u_v", 420, b, false /*includeMisses*/));
    probeVectors.push_back(makeEncodedJoinInput(
        "t_k", "t_const", "t_v", 450, b + 7, true /*includeMisses*/));
  }

  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGen)
                  .values(probeVectors)
                  .hashJoin(
                      {"t_k", "t_const"},
                      {"u_k", "u_const"},
                      PlanBuilder(idGen).values(buildVectors).planNode(),
                      "",
                      {"t_k", "t_const", "t_v", "u_v"},
                      core::JoinType::kInner)
                  .planNode();
  assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
}

TEST_F(HashTableSimdJoinTest, varbinaryKeysAndEncodings) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  auto assertJoinMatchesScalarInHashMode = [&](const core::PlanNodePtr& plan) {
    auto run = [&](bool enableSimd, bool useMonoAlloc) {
      std::shared_ptr<Task> task;
      auto result = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kSimdHashTableEnabled,
                            enableSimd ? "true" : "false")
                        .config(
                            core::QueryConfig::kUseMonoAlloc,
                            useMonoAlloc ? "true" : "false")
                        .maxDrivers(1)
                        .copyResults(pool_.get(), task);
      return std::pair{std::move(result), std::move(task)};
    };
    for (bool useMonoAlloc : {false, true}) {
      SCOPED_TRACE(useMonoAlloc);
      auto [scalarResult, scalarTask] = run(false, useMonoAlloc);
      auto [simdResult, simdTask] = run(true, useMonoAlloc);
      const auto stats =
          toPlanStats(simdTask->taskStats()).at(plan->id()).customStats;
      ASSERT_EQ(stats.at("hashtable.hashModeHash").sum, 1);
      ASSERT_TRUE(test::assertEqualResults(
          std::vector<RowVectorPtr>{simdResult},
          std::vector<RowVectorPtr>{scalarResult}));
    }
  };
  auto makeVarbinaryVector = [&](const std::vector<std::string>& palette,
                                 int32_t numRows,
                                 int32_t salt,
                                 bool includeNulls) {
    auto vec = BaseVector::create<FlatVector<StringView>>(
        VARBINARY(), numRows, pool_.get());
    for (int32_t row = 0; row < numRows; ++row) {
      if (includeNulls && (row + salt) % 19 == 0) {
        vec->setNull(row, true);
      } else {
        // Stride 5 is coprime with buildPalette (14) and probePalette (16).
        const auto& val = palette[(row * 5 + salt) % palette.size()];
        vec->set(row, StringView(val.data(), val.size()));
      }
    }
    return vec;
  };

  auto buildPalette = hashTableSimdVarcharValues();
  buildPalette.push_back(std::string("ab\0cd\0ef", 8));
  auto probePalette = buildPalette;
  probePalette.push_back(std::string(16 * 1024, '\x5A'));
  probePalette.push_back(std::string("miss\0bin", 8));

  // Flat VARBINARY keys with nulls, inline (incl. embedded NUL), non-inline
  // (>12B), shared prefixes, and multi-chunk 16 KiB payloads.
  std::vector<RowVectorPtr> buildFlat;
  std::vector<RowVectorPtr> probeFlat;
  for (int32_t b = 0; b < 3; ++b) {
    buildFlat.push_back(makeRowVector(
        {"u_k", "u_ts", "u_v"},
        {makeVarbinaryVector(buildPalette, 400, b, true),
         makeFlatVector<Timestamp>(
             400,
             [b](auto r) {
               return Timestamp(1'700'000'000 + ((r + b) % 3), 0);
             }),
         makeFlatVector<int64_t>(400, [b](auto r) { return r * 11 + b; })}));
    probeFlat.push_back(makeRowVector(
        {"t_k", "t_ts", "t_v"},
        {makeVarbinaryVector(probePalette, 450, b + 5, true),
         makeFlatVector<Timestamp>(
             450,
             [b](auto r) {
               return Timestamp(1'700'000'000 + ((r + b) % 3), 0);
             }),
         makeFlatVector<int64_t>(450, [b](auto r) { return r * 13 + b; })}));
  }
  for (auto joinType : {core::JoinType::kInner, core::JoinType::kLeft}) {
    SCOPED_TRACE(core::joinTypeName(joinType));
    {
      auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
      auto plan = PlanBuilder(idGen)
                      .values(probeFlat)
                      .hashJoin(
                          {"t_k"},
                          {"u_k"},
                          PlanBuilder(idGen).values(buildFlat).planNode(),
                          "",
                          {"t_k", "t_v", "u_v"},
                          joinType)
                      .planNode();
      assertQueryResultsEqualWithSimdHashTable(plan, pool_.get(), "HashJoin");
    }
    {
      // Extra TIMESTAMP key disables value-ID hashing so kHash exercises
      // compareBuildColumns / compareProbeColumns for VARBINARY.
      auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
      auto plan = PlanBuilder(idGen)
                      .values(probeFlat)
                      .hashJoin(
                          {"t_k", "t_ts"},
                          {"u_k", "u_ts"},
                          PlanBuilder(idGen).values(buildFlat).planNode(),
                          "",
                          {"t_k", "t_v", "u_v"},
                          joinType)
                      .planNode();
      assertJoinMatchesScalarInHashMode(plan);
    }
  }

  // Dictionary- and constant-encoded VARBINARY keys with nulls.
  auto makeEncodedBatch = [&](const std::string& kName,
                              const std::string& cName,
                              const std::string& tsName,
                              const std::string& vName,
                              const std::vector<std::string>& palette,
                              int32_t rows,
                              int32_t salt) {
    auto base = makeVarbinaryVector(
        palette, static_cast<int32_t>(palette.size()) * 2, salt, true);
    auto indices = makeIndices(rows, [salt, &palette](auto r) {
      return (r * 29 + salt * 7) % (static_cast<int32_t>(palette.size()) * 2);
    });
    auto dictKey = BaseVector::wrapInDictionary(nullptr, indices, rows, base);
    auto constBase =
        makeVarbinaryVector({std::string("c\0k", 3), "other"}, 2, 0, false);
    auto constKey = BaseVector::wrapInConstant(rows, 0, constBase);
    auto tsKey = makeFlatVector<Timestamp>(rows, [salt](auto r) {
      return Timestamp(1'700'000'000 + ((r + salt) % 3), 0);
    });
    return makeRowVector(
        {kName, cName, tsName, vName},
        {dictKey,
         constKey,
         tsKey,
         makeFlatVector<int64_t>(rows, [salt](auto r) { return r + salt; })});
  };
  std::vector<RowVectorPtr> buildEnc{
      makeEncodedBatch("u_k", "u_c", "u_ts", "u_v", buildPalette, 360, 0),
      makeEncodedBatch("u_k", "u_c", "u_ts", "u_v", buildPalette, 360, 1)};
  std::vector<RowVectorPtr> probeEnc{
      makeEncodedBatch("t_k", "t_c", "t_ts", "t_v", probePalette, 400, 3),
      makeEncodedBatch("t_k", "t_c", "t_ts", "t_v", probePalette, 400, 4)};
  {
    auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
    auto encPlan = PlanBuilder(idGen)
                       .values(probeEnc)
                       .hashJoin(
                           {"t_k", "t_c"},
                           {"u_k", "u_c"},
                           PlanBuilder(idGen).values(buildEnc).planNode(),
                           "",
                           {"t_k", "t_c", "t_v", "u_v"},
                           core::JoinType::kInner)
                       .planNode();
    assertQueryResultsEqualWithSimdHashTable(encPlan, pool_.get(), "HashJoin");
  }
  {
    auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
    auto encHashPlan = PlanBuilder(idGen)
                           .values(probeEnc)
                           .hashJoin(
                               {"t_k", "t_c", "t_ts"},
                               {"u_k", "u_c", "u_ts"},
                               PlanBuilder(idGen).values(buildEnc).planNode(),
                               "",
                               {"t_k", "t_c", "t_v", "u_v"},
                               core::JoinType::kInner)
                           .planNode();
    assertJoinMatchesScalarInHashMode(encHashPlan);
  }
}

TEST_F(HashTableSimdJoinTest, manyKeysOverEight) {
  if (!process::hasAvx2()) {
    GTEST_SKIP() << "SIMD requires AVX2";
  }
  auto makeBatch = [&](const std::string& p, int32_t rows, int32_t salt) {
    auto vb = BaseVector::create<FlatVector<StringView>>(
        VARBINARY(), rows, pool_.get());
    for (int32_t r = 0; r < rows; ++r) {
      if ((r + salt) % 23 == 0) {
        vb->setNull(r, true);
      } else {
        auto s =
            fmt::format("bin_{}_{}", (r + salt) % 17, std::string(14, 'x'));
        vb->set(r, StringView(s.data(), s.size()));
      }
    }
    return makeRowVector(
        {p + "k0",
         p + "k1",
         p + "k2",
         p + "k3",
         p + "k4",
         p + "k5",
         p + "k6",
         p + "k7",
         p + "k8",
         p + "k9",
         p + "v"},
        {// Use TIMESTAMP for k0 so the 10-key join runs in HashMode::kHash
         // rather than kNormalizedKey.
         makeFlatVector<Timestamp>(
             rows,
             [salt](auto r) {
               return Timestamp(1'700'000'000 + ((r + salt) % 17), 0);
             },
             [salt](auto r) { return (r + salt) % 29 == 0; }),
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return (r + salt) % 5; }),
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return (r + salt) % 3; }),
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return (r + salt) % 7; }),
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return (r + salt) % 2; }),
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return (r + salt) % 11; }),
         makeFlatVector<int32_t>(
             rows, [salt](auto r) { return (r + salt) % 13; }),
         makeFlatVector<int32_t>(
             rows, [salt](auto r) { return (r + salt) % 19; }),
         makeFlatVector<std::string>(
             rows,
             [salt](auto r) { return fmt::format("s_{}", (r + salt) % 17); }),
         vb,
         makeFlatVector<int64_t>(
             rows, [salt](auto r) { return r * 3 + salt; })});
  };
  auto idGen = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan =
      PlanBuilder(idGen)
          .values({makeBatch("t_", 600, 0), makeBatch("t_", 600, 2)})
          .hashJoin(
              {"t_k0",
               "t_k1",
               "t_k2",
               "t_k3",
               "t_k4",
               "t_k5",
               "t_k6",
               "t_k7",
               "t_k8",
               "t_k9"},
              {"u_k0",
               "u_k1",
               "u_k2",
               "u_k3",
               "u_k4",
               "u_k5",
               "u_k6",
               "u_k7",
               "u_k8",
               "u_k9"},
              PlanBuilder(idGen)
                  .values({makeBatch("u_", 500, 0), makeBatch("u_", 500, 1)})
                  .planNode(),
              "",
              {"t_k0", "t_k9", "t_v", "u_v"},
              core::JoinType::kInner)
          .planNode();
  for (bool useMonoAlloc : {false, true}) {
    SCOPED_TRACE(useMonoAlloc);
    auto run = [&](bool enableSimd) {
      std::shared_ptr<Task> task;
      auto result = AssertQueryBuilder(plan)
                        .config(
                            core::QueryConfig::kSimdHashTableEnabled,
                            enableSimd ? "true" : "false")
                        .config(
                            core::QueryConfig::kUseMonoAlloc,
                            useMonoAlloc ? "true" : "false")
                        .maxDrivers(1)
                        .copyResults(pool_.get(), task);
      return std::pair{std::move(result), std::move(task)};
    };
    auto [scalarResult, scalarTask] = run(false);
    auto [simdResult, simdTask] = run(true);
    const auto stats =
        toPlanStats(simdTask->taskStats()).at(plan->id()).customStats;
    ASSERT_EQ(stats.at("hashtable.hashModeHash").sum, 1);
    ASSERT_TRUE(test::assertEqualResults(
        std::vector<RowVectorPtr>{simdResult},
        std::vector<RowVectorPtr>{scalarResult}));
  }
}

TEST_F(HashTableSimdJoinTest, fallbackCallbackContract) {
  RowContainer rows(
      {TIMESTAMP()}, {BIGINT()}, /*useListRowIndex=*/false, pool_.get());
  ASSERT_EQ(rows.columns().size(), 2);

  auto storedData = makeRowVector(
      {makeNullableFlatVector<Timestamp>(
           {Timestamp(100, 1),
            Timestamp(200, 2),
            std::nullopt,
            Timestamp(100, 1)}),
       makeFlatVector<int64_t>({10, 20, 30, 40})});
  std::vector<char*> storedPtrs;
  for (vector_size_t r = 0; r < storedData->size(); ++r) {
    char* row = rows.newRow();
    DecodedVector keyDec(*storedData->childAt(0));
    DecodedVector depDec(*storedData->childAt(1));
    rows.store(keyDec, r, row, 0);
    rows.store(depDec, r, row, 1);
    storedPtrs.push_back(row);
  }

  std::vector<std::unique_ptr<VectorHasher>> hashers;
  hashers.push_back(std::make_unique<VectorHasher>(TIMESTAMP(), 0));
  auto probeKey = makeNullableFlatVector<Timestamp>(
      {Timestamp(100, 1), Timestamp(999, 9), std::nullopt, std::nullopt});
  SelectivityVector sel(probeKey->size());
  hashers[0]->decode(*probeKey, sel);
  HashLookup lookup(hashers);

  // Pass full rows->columns() (size 2 > 1 hasher) to verify >= contract.
  std::vector<hash_table_simd::KeyColumn> cols;
  const auto& fullCols = rows.columns();
  hash_table_simd::buildKeyColumns<false>(
      lookup,
      cols,
      folly::Range<const RowColumn*>(fullCols.data(), fullCols.size()),
      /*stringsAreContiguous=*/false,
      /*hasStoredNullKeys=*/true,
      {true});
  ASSERT_EQ(cols.size(), 1);
  EXPECT_EQ(cols[0].columnIndex, 0);
  EXPECT_EQ(cols[0].typeKind, TypeKind::TIMESTAMP);

  // ProbeFallbackCompare contract: exact args + null-as-value semantics.
  struct ProbeRecorder {
    RowContainer* rows;
    std::vector<std::pair<int32_t, vector_size_t>> calls;
  } probeRec{&rows, {}};
  const hash_table_simd::ProbeFallbackCompare probeFallback{
      .context = &probeRec,
      .equals = [](const void* ctx,
                   const char* group,
                   const hash_table_simd::KeyColumn& col,
                   vector_size_t probeRow) -> bool {
        auto* rec =
            const_cast<ProbeRecorder*>(static_cast<const ProbeRecorder*>(ctx));
        rec->calls.emplace_back(col.columnIndex, probeRow);
        return rec->rows->compare(
                   group,
                   col.rowColumn,
                   *col.decoded,
                   probeRow,
                   CompareFlags::equality(
                       CompareFlags::NullHandlingMode::kNullAsValue)) == 0;
      },
  };
  std::vector<vector_size_t> candRows{0, 1, 2, 3};
  std::vector<char*> candGroups{
      storedPtrs[0], storedPtrs[1], storedPtrs[2], storedPtrs[3]};
  std::vector<uint64_t> candSlots{0, 8, 16, 24};
  std::vector<vector_size_t> mismatchRows(4);
  std::vector<uint64_t> mismatchSlots(4);
  std::vector<uint8_t> matchMask(4);
  std::vector<uint8_t> bothNullMask(4);
  int32_t totalMismatches = 0;

  const int32_t probeMatches = hash_table_simd::compareProbeColumns<false>(
      cols,
      candRows.data(),
      candGroups.data(),
      candSlots.data(),
      4,
      mismatchRows.data(),
      mismatchSlots.data(),
      totalMismatches,
      probeFallback,
      /*tableMask=*/63,
      matchMask.data(),
      bothNullMask.data());
  ASSERT_EQ(probeRec.calls.size(), 4);
  for (int32_t i = 0; i < 4; ++i) {
    EXPECT_EQ(probeRec.calls[i].first, 0);
    EXPECT_EQ(probeRec.calls[i].second, i);
  }
  EXPECT_EQ(probeMatches, 2); // row 0 (eq non-null) and row 2 (both null)
  EXPECT_EQ(totalMismatches, 2); // row 1 (neq) and row 3 (one null)
  EXPECT_EQ(candRows[0], 0);
  EXPECT_EQ(candRows[1], 2);
  EXPECT_EQ(mismatchRows[0], 1);
  EXPECT_EQ(mismatchRows[1], 3);

  // BuildFallbackCompare contract: exact args + null-as-value semantics.
  struct BuildRecorder {
    RowContainer* rows;
    std::vector<std::tuple<const char*, const char*, int32_t>> calls;
  } buildRec{&rows, {}};
  const hash_table_simd::BuildFallbackCompare buildFallback{
      .context = &buildRec,
      .equals = [](const void* ctx,
                   const char* existingGroup,
                   const char* newGroup,
                   int32_t columnIndex) -> bool {
        auto* rec =
            const_cast<BuildRecorder*>(static_cast<const BuildRecorder*>(ctx));
        rec->calls.emplace_back(existingGroup, newGroup, columnIndex);
        return rec->rows->compare(
                   existingGroup,
                   newGroup,
                   columnIndex,
                   CompareFlags::equality(
                       CompareFlags::NullHandlingMode::kNullAsValue)) == 0;
      },
  };
  std::vector<char*> newGroups{
      storedPtrs[3], storedPtrs[1], storedPtrs[2], storedPtrs[0]};
  candRows = {0, 1, 2, 3};
  candGroups = {storedPtrs[0], storedPtrs[0], storedPtrs[2], storedPtrs[2]};
  candSlots = {0, 1, 2, 3};
  std::vector<char*> newGroupPtrs(4);

  const int32_t buildMatches = hash_table_simd::compareBuildColumns<false>(
      cols,
      newGroups.data(),
      candRows.data(),
      candGroups.data(),
      candSlots.data(),
      4,
      mismatchRows.data(),
      mismatchSlots.data(),
      totalMismatches,
      buildFallback,
      matchMask.data(),
      bothNullMask.data(),
      newGroupPtrs.data());
  ASSERT_EQ(buildRec.calls.size(), 4);
  EXPECT_EQ(std::get<0>(buildRec.calls[0]), storedPtrs[0]);
  EXPECT_EQ(std::get<1>(buildRec.calls[0]), storedPtrs[3]);
  EXPECT_EQ(std::get<2>(buildRec.calls[0]), 0);
  EXPECT_EQ(buildMatches, 2); // (0 vs 3: eq non-null) and (2 vs 2: both null)
  EXPECT_EQ(totalMismatches, 2); // (0 vs 1: neq) and (2 vs 0: one null)

  // Missing fallback callback throws cleanly.
  candRows = {0};
  candGroups = {storedPtrs[0]};
  candSlots = {0};
  BOLT_ASSERT_THROW(
      hash_table_simd::compareProbeColumns<false>(
          cols,
          candRows.data(),
          candGroups.data(),
          candSlots.data(),
          1,
          mismatchRows.data(),
          mismatchSlots.data(),
          totalMismatches,
          hash_table_simd::ProbeFallbackCompare{nullptr, nullptr},
          63,
          matchMask.data(),
          bothNullMask.data()),
      "");
  BOLT_ASSERT_THROW(
      hash_table_simd::compareBuildColumns<false>(
          cols,
          newGroups.data(),
          candRows.data(),
          candGroups.data(),
          candSlots.data(),
          1,
          mismatchRows.data(),
          mismatchSlots.data(),
          totalMismatches,
          hash_table_simd::BuildFallbackCompare{nullptr, nullptr},
          matchMask.data(),
          bothNullMask.data(),
          newGroupPtrs.data()),
      "");
}

} // namespace bytedance::bolt::exec::test
