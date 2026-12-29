/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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
 *
 * --------------------------------------------------------------------------
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
 * SPDX-License-Identifier: Apache-2.0
 *
 * This file has been modified by ByteDance Ltd. and/or its affiliates on
 * 2025-11-11.
 *
 * Original file was released under the Apache License 2.0,
 * with the full license text available at:
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * This modified file is released under the same license.
 * --------------------------------------------------------------------------
 */

#include <core/PlanNode.h>
#include <re2/re2.h>

#include <fmt/format.h>
#include "Type.h"
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/testutil/TestValue.h"
#include "bolt/dwio/common/tests/utils/BatchMaker.h"
#include "bolt/exec/HashBuild.h"
#include "bolt/exec/HashJoinBridge.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/TableScan.h"
#include "bolt/exec/tests/utils/ArbitratorTestUtil.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/Cursor.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/exec/tests/utils/VectorTestUtil.h"
#include "bolt/serializers/PrestoSerializer.h"
#include "bolt/vector/fuzzer/VectorFuzzer.h"
#include "folly/experimental/EventCount.h"
using namespace bytedance::bolt;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::exec::test;
using namespace bytedance::bolt::common::testutil;

using bytedance::bolt::connector::hive::HiveConnectorSplitBuilder;
using bytedance::bolt::test::BatchMaker;

namespace {
struct TestParam {
  int numDrivers;
  bool hybridJoin;

  TestParam(int _numDrivers, bool _hybridJoin = false)
      : numDrivers(_numDrivers), hybridJoin(_hybridJoin) {}
};

using SplitInput =
    std::unordered_map<core::PlanNodeId, std::vector<exec::Split>>;

std::function<void(Task* task)> makeAddSplit(
    bool& noMoreSplits,
    SplitInput splits) {
  return [&](Task* task) {
    if (noMoreSplits) {
      return;
    }
    for (auto& [nodeId, nodeSplits] : splits) {
      for (auto& split : nodeSplits) {
        task->addSplit(nodeId, std::move(split));
      }
      task->noMoreSplits(nodeId);
    }
    noMoreSplits = true;
  };
}

// Returns aggregated spilled stats by build and probe operators from 'task'.
std::pair<common::SpillStats, common::SpillStats> taskSpilledStats(
    const exec::Task& task) {
  common::SpillStats buildStats;
  common::SpillStats probeStats;
  auto stats = task.taskStats();
  for (auto& pipeline : stats.pipelineStats) {
    for (auto op : pipeline.operatorStats) {
      if (op.operatorType == "HashBuild") {
        buildStats.spilledInputBytes += op.spilledInputBytes;
        buildStats.spilledBytes += op.spilledBytes;
        buildStats.spilledRows += op.spilledRows;
        buildStats.spilledPartitions += op.spilledPartitions;
        buildStats.spilledFiles += op.spilledFiles;
      } else if (op.operatorType == "HashProbe") {
        probeStats.spilledInputBytes += op.spilledInputBytes;
        probeStats.spilledBytes += op.spilledBytes;
        probeStats.spilledRows += op.spilledRows;
        probeStats.spilledPartitions += op.spilledPartitions;
        probeStats.spilledFiles += op.spilledFiles;
      }
    }
  }
  return {buildStats, probeStats};
}

// Returns aggregated spilled runtime stats by build and probe operators from
// 'task'.
void verifyTaskSpilledRuntimeStats(const exec::Task& task, bool expectedSpill) {
  auto stats = task.taskStats();
  for (auto& pipeline : stats.pipelineStats) {
    for (auto op : pipeline.operatorStats) {
      if ((op.operatorType == "HashBuild") ||
          (op.operatorType == "HashProbe")) {
        if (!expectedSpill) {
          ASSERT_EQ(op.runtimeStats["spillRuns"].count, 0);
          ASSERT_EQ(op.runtimeStats["spillFillTime"].count, 0);
          ASSERT_EQ(op.runtimeStats["spillSortTime"].count, 0);
          ASSERT_EQ(op.runtimeStats["spillSerializationTime"].count, 0);
          ASSERT_EQ(op.runtimeStats["spillFlushTime"].count, 0);
          ASSERT_EQ(op.runtimeStats[Operator::kSpillWrites].count, 0);
          ASSERT_EQ(op.runtimeStats["spillWriteTime"].count, 0);
        } else {
          if (op.operatorType == "HashBuild") {
            ASSERT_GT(op.runtimeStats["spillRuns"].count, 0);
            ASSERT_GT(op.runtimeStats["spillFillTime"].sum, 0);
          } else {
            ASSERT_EQ(op.runtimeStats["spillRuns"].count, 0);
            ASSERT_EQ(op.runtimeStats["spillFillTime"].sum, 0);
          }
          ASSERT_EQ(op.runtimeStats["spillSortTime"].sum, 0);
          ASSERT_GT(op.runtimeStats["spillSerializationTime"].sum, 0);
          ASSERT_GE(op.runtimeStats["spillFlushTime"].sum, 0);
          // NOTE: spill flush might take less than one microsecond.
          ASSERT_GE(
              op.runtimeStats["spillSerializationTime"].count,
              op.runtimeStats["spillFlushTime"].count);
          ASSERT_GT(op.runtimeStats[Operator::kSpillWrites].sum, 0);
          ASSERT_GE(op.runtimeStats["spillWriteTime"].sum, 0);
          // NOTE: spill flush might take less than one microsecond.
          ASSERT_GE(
              op.runtimeStats[Operator::kSpillWrites].count,
              op.runtimeStats["spillWriteTime"].count);
        }
      }
    }
  }
}

static uint64_t getOutputPositions(
    const std::shared_ptr<Task>& task,
    const std::string& operatorType) {
  uint64_t count = 0;
  for (const auto& pipelineStat : task->taskStats().pipelineStats) {
    for (const auto& operatorStat : pipelineStat.operatorStats) {
      if (operatorStat.operatorType == operatorType) {
        count += operatorStat.outputPositions;
      }
    }
  }
  return count;
}

// Returns the max hash build spill level by 'task'.
int32_t maxHashBuildSpillLevel(const exec::Task& task) {
  int32_t maxSpillLevel = -1;
  for (auto& pipelineStat : task.taskStats().pipelineStats) {
    for (auto& operatorStat : pipelineStat.operatorStats) {
      if (operatorStat.operatorType == "HashBuild") {
        if (operatorStat.runtimeStats.count("maxSpillLevel") == 0) {
          continue;
        }
        maxSpillLevel = std::max<int32_t>(
            maxSpillLevel, operatorStat.runtimeStats["maxSpillLevel"].max);
      }
    }
  }
  return maxSpillLevel;
}

std::pair<int32_t, int32_t> numTaskSpillFiles(const exec::Task& task) {
  int32_t numBuildFiles = 0;
  int32_t numProbeFiles = 0;
  for (auto& pipelineStat : task.taskStats().pipelineStats) {
    for (auto& operatorStat : pipelineStat.operatorStats) {
      if (operatorStat.runtimeStats.count("spillFileSize") == 0) {
        continue;
      }
      if (operatorStat.operatorType == "HashBuild") {
        numBuildFiles += operatorStat.runtimeStats["spillFileSize"].count;
        continue;
      }
      if (operatorStat.operatorType == "HashProbe") {
        numProbeFiles += operatorStat.runtimeStats["spillFileSize"].count;
      }
    }
  }
  return {numBuildFiles, numProbeFiles};
}

void abortPool(memory::MemoryPool* pool) {
  try {
    BOLT_FAIL("Manual MemoryPool Abortion");
  } catch (const BoltException& error) {
    pool->abort(std::current_exception());
  }
}

using JoinResultsVerifier =
    std::function<void(const std::shared_ptr<Task>&, bool)>;

class HashJoinBuilder {
 public:
  HashJoinBuilder(
      memory::MemoryPool& pool,
      DuckDbQueryRunner& duckDbQueryRunner,
      folly::Executor* executor)
      : pool_(pool),
        duckDbQueryRunner_(duckDbQueryRunner),
        executor_(executor) {
    // Small batches create more edge cases.
    fuzzerOpts_.vectorSize = 10;
    fuzzerOpts_.nullRatio = 0.1;
    fuzzerOpts_.stringVariableLength = true;
    fuzzerOpts_.containerVariableLength = true;
  }

  HashJoinBuilder& numDrivers(int32_t numDrivers) {
    numDrivers_ = numDrivers;
    return *this;
  }

  HashJoinBuilder& planNode(core::PlanNodePtr planNode) {
    BOLT_CHECK_NULL(planNode_);
    planNode_ = planNode;
    return *this;
  }

  HashJoinBuilder& keyTypes(const std::vector<TypePtr>& keyTypes) {
    BOLT_CHECK_NULL(probeType_);
    BOLT_CHECK_NULL(buildType_);
    probeType_ = makeProbeType(keyTypes);
    probeKeys_ = makeKeyNames(keyTypes.size(), "t_");
    buildType_ = makeBuildType(keyTypes);
    buildKeys_ = makeKeyNames(keyTypes.size(), "u_");
    return *this;
  }

  HashJoinBuilder& referenceQuery(const std::string& referenceQuery) {
    referenceQuery_ = referenceQuery;
    return *this;
  }

  HashJoinBuilder& probeType(const RowTypePtr& probeType) {
    BOLT_CHECK_NULL(probeType_);
    probeType_ = probeType;
    return *this;
  }

  HashJoinBuilder& probeKeys(const std::vector<std::string>& probeKeys) {
    probeKeys_ = probeKeys;
    return *this;
  }

  HashJoinBuilder& probeFilter(const std::string& probeFilter) {
    probeFilter_ = probeFilter;
    return *this;
  }

  HashJoinBuilder& probeProjections(
      std::vector<std::string>&& probeProjections) {
    probeProjections_ = std::move(probeProjections);
    return *this;
  }

  HashJoinBuilder& probeVectors(int32_t vectorSize, int32_t numVectors) {
    BOLT_CHECK_NOT_NULL(probeType_);
    BOLT_CHECK(probeVectors_.empty());
    auto vectors = makeVectors(vectorSize, numVectors, probeType_);
    return probeVectors(std::move(vectors));
  }

  HashJoinBuilder& probeVectors(std::vector<RowVectorPtr>&& probeVectors) {
    BOLT_CHECK(!probeVectors.empty());
    if (probeType_ == nullptr) {
      probeType_ = asRowType(probeVectors[0]->type());
    }
    probeVectors_ = std::move(probeVectors);
    // NOTE: there is one value node copy per driver thread and if the value
    // node is not parallelizable, then the associated driver pipeline will be
    // single threaded. 'allProbeVectors_' contains the value vectors fed to
    // all the hash probe drivers, which will be used to populate the duckdb
    // as well.
    allProbeVectors_ = makeCopies(probeVectors_, numDrivers_);
    return *this;
  }

  HashJoinBuilder& buildType(const RowTypePtr& buildType) {
    BOLT_CHECK_NULL(buildType_);
    buildType_ = buildType;
    return *this;
  }

  HashJoinBuilder& buildKeys(const std::vector<std::string>& buildKeys) {
    buildKeys_ = buildKeys;
    return *this;
  }

  HashJoinBuilder& buildFilter(const std::string& buildFilter) {
    buildFilter_ = buildFilter;
    return *this;
  }

  HashJoinBuilder& buildProjections(
      std::vector<std::string>&& buildProjections) {
    buildProjections_ = std::move(buildProjections);
    return *this;
  }

  HashJoinBuilder& buildVectors(int32_t vectorSize, int32_t numVectors) {
    BOLT_CHECK_NOT_NULL(buildType_);
    BOLT_CHECK(buildVectors_.empty());
    auto vectors = makeVectors(vectorSize, numVectors, buildType_);
    return buildVectors(std::move(vectors));
  }

  HashJoinBuilder& buildVectors(std::vector<RowVectorPtr>&& buildVectors) {
    BOLT_CHECK(!buildVectors.empty());
    if (buildType_ == nullptr) {
      buildType_ = asRowType(buildVectors[0]->type());
    }
    buildVectors_ = std::move(buildVectors);
    // NOTE: there is one value node copy per driver thread and if the value
    // node is not parallelizable, then the associated driver pipeline will be
    // single threaded. 'allBuildVectors_' contains the value vectors fed to
    // all the hash build drivers, which will be used to populate the duckdb
    // as well.
    allBuildVectors_ = makeCopies(buildVectors_, numDrivers_);
    return *this;
  }

  HashJoinBuilder& joinType(core::JoinType joinType) {
    joinType_ = joinType;
    return *this;
  }

  HashJoinBuilder& nullAware(bool nullAware) {
    nullAware_ = nullAware;
    return *this;
  }

  HashJoinBuilder& joinFilter(const std::string& joinFilter) {
    joinFilter_ = joinFilter;
    return *this;
  }

  HashJoinBuilder& joinOutputLayout(
      std::vector<std::string>&& joinOutputLayout) {
    joinOutputLayout_ = std::move(joinOutputLayout);
    return *this;
  }

  HashJoinBuilder& outputProjections(
      std::vector<std::string>&& outputProjections) {
    outputProjections_ = std::move(outputProjections);
    return *this;
  }

  HashJoinBuilder& inputSplits(const SplitInput& inputSplits) {
    makeInputSplits_ = [inputSplits] { return inputSplits; };
    return *this;
  }

  HashJoinBuilder& makeInputSplits(
      std::function<SplitInput()>&& makeInputSplits) {
    makeInputSplits_ = makeInputSplits;
    return *this;
  }

  HashJoinBuilder& config(const std::string& key, const std::string& value) {
    configs_[key] = value;
    return *this;
  }

  HashJoinBuilder& spillMemoryThreshold(uint64_t threshold) {
    spillMemoryThreshold_ = threshold;
    return *this;
  }

  HashJoinBuilder& injectSpill(bool injectSpill) {
    injectSpill_ = injectSpill;
    return *this;
  }

  HashJoinBuilder& hybridJoin(bool hybridJoin) {
    hybridJoin_ = hybridJoin;
    return *this;
  }

  HashJoinBuilder& maxSpillLevel(int32_t maxSpillLevel) {
    maxSpillLevel_ = maxSpillLevel;
    return *this;
  }

  HashJoinBuilder& checkSpillStats(bool checkSpillStats) {
    checkSpillStats_ = checkSpillStats;
    return *this;
  }

  HashJoinBuilder& queryPool(std::shared_ptr<memory::MemoryPool>&& queryPool) {
    queryPool_ = queryPool;
    return *this;
  }

  HashJoinBuilder& hashProbeFinishEarlyOnEmptyBuild(bool value) {
    hashProbeFinishEarlyOnEmptyBuild_ = value;
    return *this;
  }

  HashJoinBuilder& spillDirectory(const std::string& spillDirectory) {
    spillDirectory_ = spillDirectory;
    return *this;
  }

  HashJoinBuilder& verifier(JoinResultsVerifier testVerifier) {
    testVerifier_ = std::move(testVerifier);
    return *this;
  }

  void run() {
    if (planNode_ != nullptr) {
      runTest(planNode_);
      return;
    }

    ASSERT_FALSE(referenceQuery_.empty());
    ASSERT_TRUE(probeType_ != nullptr);
    ASSERT_FALSE(probeKeys_.empty());
    ASSERT_TRUE(buildType_ != nullptr);
    ASSERT_FALSE(buildKeys_.empty());
    ASSERT_EQ(probeKeys_.size(), buildKeys_.size());

    if (joinOutputLayout_.empty()) {
      joinOutputLayout_ = concat(probeType_->names(), buildType_->names());
    }

    createDuckDbTable("t", allProbeVectors_);
    createDuckDbTable("u", allBuildVectors_);

    struct TestSettings {
      int probeParallelize;
      int buildParallelize;

      std::string debugString() const {
        return fmt::format(
            "probeParallelize: {}, buildParallelize: {}",
            probeParallelize,
            buildParallelize);
      }
    };

    std::vector<TestSettings> testSettings;
    testSettings.push_back({
        true,
        true,
    });
    if (numDrivers_ != 1) {
      testSettings.push_back({true, false});
      testSettings.push_back({false, true});
    }

    for (const auto& testData : testSettings) {
      SCOPED_TRACE(fmt::format(
          "{} numDrivers: {}", testData.debugString(), numDrivers_));
      auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      std::shared_ptr<const core::HashJoinNode> joinNode;
      auto planNode =
          PlanBuilder(planNodeIdGenerator, &pool_)
              .values(
                  testData.probeParallelize ? probeVectors_ : allProbeVectors_,
                  testData.probeParallelize)
              .optionalFilter(probeFilter_)
              .optionalProject(probeProjections_)
              .hashJoin(
                  probeKeys_,
                  buildKeys_,
                  PlanBuilder(planNodeIdGenerator)
                      .values(
                          testData.buildParallelize ? buildVectors_
                                                    : allBuildVectors_,
                          testData.buildParallelize)
                      .optionalFilter(buildFilter_)
                      .optionalProject(buildProjections_)
                      .planNode(),
                  joinFilter_,
                  joinOutputLayout_,
                  joinType_,
                  nullAware_)
              .capturePlanNode<core::HashJoinNode>(joinNode)
              .optionalProject(outputProjections_)
              .planNode();

      runTest(planNode);
    }
  }

 private:
  // NOTE: if 'vectorSize' is 0, then 'numVectors' is ignored and the function
  // returns a single empty batch.
  std::vector<RowVectorPtr> makeVectors(
      vector_size_t vectorSize,
      vector_size_t numVectors,
      RowTypePtr rowType,
      double nullRatio = 0.1,
      bool shuffle = true) {
    BOLT_CHECK_GE(vectorSize, 0);
    BOLT_CHECK_GT(numVectors, 0);

    std::vector<RowVectorPtr> vectors;
    vectors.reserve(numVectors);
    if (vectorSize != 0) {
      fuzzerOpts_.vectorSize = vectorSize;
      fuzzerOpts_.nullRatio = nullRatio;
      VectorFuzzer fuzzer(fuzzerOpts_, &pool_);
      for (int32_t i = 0; i < numVectors; ++i) {
        vectors.push_back(fuzzer.fuzzInputRow(rowType));
      }
    } else {
      vectors.push_back(RowVector::createEmpty(rowType, &pool_));
    }
    // NOTE: we generate a number of vectors with a fresh new fuzzer init with
    // the same fix seed. The purpose is to ensure we have sufficient match if
    // we use the row type for both build and probe inputs. Here we shuffle
    // the built vectors to introduce some randomness during the join
    // execution.
    if (shuffle) {
      shuffleBatches(vectors);
    }
    return vectors;
  }

  static RowTypePtr makeProbeType(const std::vector<TypePtr>& keyTypes) {
    return makeRowType(keyTypes, "t_");
  }

  static RowTypePtr makeBuildType(const std::vector<TypePtr>& keyTypes) {
    return makeRowType(keyTypes, "u_");
  }

  static RowTypePtr makeRowType(
      const std::vector<TypePtr>& keyTypes,
      const std::string& namePrefix) {
    std::vector<std::string> names = makeKeyNames(keyTypes.size(), namePrefix);
    names.push_back(fmt::format("{}data", namePrefix));

    std::vector<TypePtr> types = keyTypes;
    types.push_back(VARCHAR());

    return ROW(std::move(names), std::move(types));
  }

  static std::vector<std::string> makeKeyNames(
      int32_t cnt,
      const std::string& prefix) {
    std::vector<std::string> names;
    for (int i = 0; i < cnt; ++i) {
      names.push_back(fmt::format("{}k{}", prefix, i));
    }
    return names;
  }

  void createDuckDbTable(
      const std::string& tableName,
      const std::vector<RowVectorPtr>& data) {
    duckDbQueryRunner_.createTable(tableName, data);
  }

  void runTest(const core::PlanNodePtr& planNode) {
    runTest(planNode, false, maxSpillLevel_.value_or(-1));
    if (injectSpill_) {
      if (maxSpillLevel_.has_value()) {
        runTest(planNode, true, maxSpillLevel_.value(), 100);
      } else {
        bool doSkewedPartitionTest =
            configs_.count(
                core::QueryConfig::kHashJoinSkewedPartitionEnabled) == 0;
        runTest(planNode, true, 0, 100);
        runTest(planNode, true, 2, 100);
        if (doSkewedPartitionTest) {
          runTest(planNode, true, 2, 100, true);
        }
      }
    }
  }

  void runTest(
      const core::PlanNodePtr& planNode,
      bool injectSpill,
      int32_t maxSpillLevel = -1,
      uint32_t maxDriverYieldTimeMs = 0,
      bool enableSkewedPartitionTest = false) {
    AssertQueryBuilder builder(planNode, duckDbQueryRunner_);
    builder.maxDrivers(numDrivers_);
    if (makeInputSplits_) {
      for (const auto& splitEntry : makeInputSplits_()) {
        builder.splits(splitEntry.first, splitEntry.second);
      }
    }
    auto queryCtx = core::QueryCtx::create(executor_);
    std::shared_ptr<TempDirectoryPath> spillDirectory;
    if (numDrivers_ > 1) {
      config(core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false");
    }
    int32_t spillPct{0};
    if (injectSpill) {
      spillDirectory = exec::test::TempDirectoryPath::create();
      builder.spillDirectory(spillDirectory->path);
      config(core::QueryConfig::kJitLevel, "-1");
      config(core::QueryConfig::kSpillEnabled, "true");
      config(core::QueryConfig::kMaxSpillLevel, std::to_string(maxSpillLevel));
      config(core::QueryConfig::kJoinSpillEnabled, "true");
      // Disable write buffering to ease test verification. For example, we want
      // many spilled vectors in a spilled file to trigger recursive spilling.
      config(core::QueryConfig::kSpillWriteBufferSize, std::to_string(0));
      config(
          core::QueryConfig::kHashJoinSkewedPartitionEnabled,
          enableSkewedPartitionTest ? "true" : "false");
      spillPct = 100;
    } else if (spillMemoryThreshold_ != 0) {
      spillDirectory = exec::test::TempDirectoryPath::create();
      builder.spillDirectory(spillDirectory->path);
      config(core::QueryConfig::kSpillEnabled, "true");
      config(core::QueryConfig::kMaxSpillLevel, std::to_string(maxSpillLevel));
      config(core::QueryConfig::kJoinSpillEnabled, "true");
      config(
          core::QueryConfig::kJoinSpillMemoryThreshold,
          std::to_string(spillMemoryThreshold_));
    } else if (!spillDirectory_.empty()) {
      builder.spillDirectory(spillDirectory_);
      config(core::QueryConfig::kSpillEnabled, "true");
      config(core::QueryConfig::kJoinSpillEnabled, "true");
    } else {
      config(core::QueryConfig::kSpillEnabled, "false");
    }
    config(
        core::QueryConfig::kHashProbeFinishEarlyOnEmptyBuild,
        hashProbeFinishEarlyOnEmptyBuild_ ? "true" : "false");
    if (maxDriverYieldTimeMs != 0) {
      config(
          core::QueryConfig::kDriverCpuTimeSliceLimitMs,
          std::to_string(maxDriverYieldTimeMs));
    }
    config(core::QueryConfig::kJitLevel, "-1");
    config(
        core::QueryConfig::kHybridJoinEnabled, hybridJoin_ ? "true" : "false");
    // Disable reordering for hybrid join to get deterministic output order in
    // tests.
    config(core::QueryConfig::kHybridJoinReorderEnabled, "false");

    if (!configs_.empty()) {
      auto configCopy = configs_;
      queryCtx->testingOverrideConfigUnsafe(std::move(configCopy));
    }
    if (queryPool_ != nullptr) {
      queryCtx->testingOverrideMemoryPool(queryPool_);
    }
    builder.queryCtx(queryCtx);

    SCOPED_TRACE(
        injectSpill ? fmt::format("With Max Spill Level: {}", maxSpillLevel)
                    : "Without Spill");
    ASSERT_EQ(memory::spillMemoryPool()->stats().currentBytes, 0);
    const uint64_t peakSpillMemoryUsage =
        memory::spillMemoryPool()->stats().peakBytes;
    TestScopedSpillInjection scopedSpillInjection(spillPct);
    auto task = builder.assertResults(referenceQuery_);
    const auto statsPair = taskSpilledStats(*task);
    if (injectSpill) {
      if (checkSpillStats_) {
        ASSERT_GT(statsPair.first.spilledRows, 0);
        ASSERT_GT(statsPair.second.spilledRows, 0);
        ASSERT_GT(statsPair.first.spilledBytes, 0);
        ASSERT_GT(statsPair.second.spilledBytes, 0);
        ASSERT_GT(statsPair.first.spilledInputBytes, 0);
        ASSERT_GT(statsPair.second.spilledInputBytes, 0);
        ASSERT_GT(statsPair.first.spilledPartitions, 0);
        ASSERT_GT(statsPair.second.spilledPartitions, 0);
        ASSERT_GT(statsPair.first.spilledFiles, 0);
        ASSERT_GT(statsPair.second.spilledFiles, 0);
        if (maxSpillLevel != -1 && !enableSkewedPartitionTest) {
          ASSERT_EQ(maxHashBuildSpillLevel(*task), maxSpillLevel);
        }
        verifyTaskSpilledRuntimeStats(*task, true);
      }
      if (statsPair.first.spilledBytes > 0 &&
          memory::spillMemoryPool()->trackUsage()) {
        ASSERT_GT(memory::spillMemoryPool()->stats().peakBytes, 0);
        ASSERT_GE(
            memory::spillMemoryPool()->stats().peakBytes, peakSpillMemoryUsage);
      }
      // NOTE: if 'spillDirectory_' is not empty and spill threshold is not
      // set, the test might trigger spilling by its own.
    } else if (spillDirectory_.empty() && spillMemoryThreshold_ == 0) {
      ASSERT_EQ(statsPair.first.spilledRows, 0);
      ASSERT_EQ(statsPair.first.spilledInputBytes, 0);
      ASSERT_EQ(statsPair.first.spilledBytes, 0);
      ASSERT_EQ(statsPair.first.spilledPartitions, 0);
      ASSERT_EQ(statsPair.first.spilledFiles, 0);
      ASSERT_EQ(statsPair.second.spilledRows, 0);
      ASSERT_EQ(statsPair.second.spilledBytes, 0);
      ASSERT_EQ(statsPair.second.spilledBytes, 0);
      ASSERT_EQ(statsPair.second.spilledPartitions, 0);
      ASSERT_EQ(statsPair.second.spilledFiles, 0);
      verifyTaskSpilledRuntimeStats(*task, false);
    }
    // Customized test verification.
    if (testVerifier_ != nullptr) {
      testVerifier_(task, injectSpill);
    }
    OperatorTestBase::deleteTaskAndCheckSpillDirectory(task);
    ASSERT_EQ(memory::spillMemoryPool()->stats().currentBytes, 0);
  }

  VectorFuzzer::Options fuzzerOpts_;
  memory::MemoryPool& pool_;
  DuckDbQueryRunner& duckDbQueryRunner_;
  folly::Executor* executor_;

  int32_t numDrivers_{1};
  core::JoinType joinType_{core::JoinType::kInner};
  bool nullAware_{false};
  std::string referenceQuery_;

  RowTypePtr probeType_;
  std::vector<std::string> probeKeys_;
  RowTypePtr buildType_;
  std::vector<std::string> buildKeys_;

  std::string probeFilter_;
  std::vector<std::string> probeProjections_;
  std::vector<RowVectorPtr> probeVectors_;
  std::vector<RowVectorPtr> allProbeVectors_;
  std::string buildFilter_;
  std::vector<std::string> buildProjections_;
  std::vector<RowVectorPtr> buildVectors_;
  std::vector<RowVectorPtr> allBuildVectors_;
  std::string joinFilter_;
  std::vector<std::string> joinOutputLayout_;
  std::vector<std::string> outputProjections_;

  uint64_t spillMemoryThreshold_{0};
  bool injectSpill_{true};
  bool hybridJoin_{false};
  // If not set, then the test will run the test with different settings:
  // 0, 2.
  std::optional<int32_t> maxSpillLevel_;
  bool checkSpillStats_{true};

  std::shared_ptr<memory::MemoryPool> queryPool_;
  std::string spillDirectory_;
  bool hashProbeFinishEarlyOnEmptyBuild_{true};

  SplitInput inputSplits_;
  std::function<SplitInput()> makeInputSplits_;
  core::PlanNodePtr planNode_;
  std::unordered_map<std::string, std::string> configs_;

  JoinResultsVerifier testVerifier_{};
};

class HashJoinTest : public HiveConnectorTestBase {
 protected:
  static void SetUpTestCase() {
    FLAGS_bolt_testing_enable_arbitration = true;
    HiveConnectorTestBase::SetUpTestCase();
  }

  HashJoinTest() : HashJoinTest(TestParam(1)) {}

  explicit HashJoinTest(const TestParam& param)
      : numDrivers_(param.numDrivers), hybridJoin_(param.hybridJoin) {}

  void testPendingOutputSpill(const std::vector<std::string>& serdes);

  void SetUp() override {
    HiveConnectorTestBase::SetUp();

    probeType_ =
        ROW({{"t_k1", INTEGER()}, {"t_k2", VARCHAR()}, {"t_v1", VARCHAR()}});
    buildType_ =
        ROW({{"u_k1", INTEGER()}, {"u_k2", VARCHAR()}, {"u_v1", INTEGER()}});
    fuzzerOpts_ = {
        .vectorSize = 1024,
        .nullRatio = 0,
        .stringLength = 1024,
        .stringVariableLength = false,
        .allowLazyVector = false};
  }

  // Make splits with each plan node having a number of source files.
  SplitInput makeSpiltInput(
      const std::vector<core::PlanNodeId>& nodeIds,
      const std::vector<std::vector<std::shared_ptr<TempFilePath>>>& files) {
    BOLT_CHECK_EQ(nodeIds.size(), files.size());
    SplitInput splitInput;
    for (int i = 0; i < nodeIds.size(); ++i) {
      std::vector<exec::Split> splits;
      splits.reserve(files[i].size());
      for (const auto& file : files[i]) {
        splits.push_back(exec::Split(makeHiveConnectorSplit(file->path)));
      }
      splitInput.emplace(nodeIds[i], std::move(splits));
    }
    return splitInput;
  }

  static uint64_t getInputPositions(
      const std::shared_ptr<Task>& task,
      int operatorIndex) {
    auto stats = task->taskStats().pipelineStats.front().operatorStats;
    return stats[operatorIndex].inputPositions;
  }

  static uint64_t getOutputPositions(
      const std::shared_ptr<Task>& task,
      const std::string& operatorType) {
    uint64_t count = 0;
    for (const auto& pipelineStat : task->taskStats().pipelineStats) {
      for (const auto& operatorStat : pipelineStat.operatorStats) {
        if (operatorStat.operatorType == operatorType) {
          count += operatorStat.outputPositions;
        }
      }
    }
    return count;
  }
  void testLazyVectorsWithFilter(
      const core::JoinType joinType,
      const std::string& filter,
      const std::vector<std::string>& outputLayout,
      const std::string& referenceQuery) {
    const vector_size_t vectorSize = 1'000;
    auto probeVectors = makeBatches(1, [&](int32_t /*unused*/) {
      return makeRowVector(
          {makeFlatVector<int32_t>(vectorSize, folly::identity),
           makeFlatVector<int64_t>(
               vectorSize, [](auto row) { return row % 23; }),
           makeFlatVector<int32_t>(
               vectorSize, [](auto row) { return row % 31; })});
    });

    std::vector<RowVectorPtr> buildVectors =
        makeBatches(1, [&](int32_t /*unused*/) {
          return makeRowVector({makeFlatVector<int32_t>(
              vectorSize, [](auto row) { return row * 3; })});
        });

    std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
    writeToFile(probeFile->getPath(), probeVectors);

    std::shared_ptr<TempFilePath> buildFile = TempFilePath::create();
    writeToFile(buildFile->getPath(), buildVectors);

    createDuckDbTable("t", probeVectors);
    createDuckDbTable("u", buildVectors);

    // Lazy vector is part of the filter but never gets loaded.
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    core::PlanNodeId probeScanId;
    core::PlanNodeId buildScanId;
    auto op = PlanBuilder(planNodeIdGenerator)
                  .tableScan(asRowType(probeVectors[0]->type()))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"c0"},
                      {"c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(asRowType(buildVectors[0]->type()))
                          .capturePlanNodeId(buildScanId)
                          .planNode(),
                      filter,
                      outputLayout,
                      joinType)
                  .planNode();
    SplitInput splitInput = {
        {probeScanId,
         {exec::Split(makeHiveConnectorSplit(probeFile->getPath()))}},
        {buildScanId,
         {exec::Split(makeHiveConnectorSplit(buildFile->getPath()))}},
    };
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .inputSplits(splitInput)
        .checkSpillStats(false)
        .referenceQuery(referenceQuery)
        .run();
  }

  static RuntimeMetric getFiltersProduced(
      const std::shared_ptr<Task>& task,
      int operatorIndex) {
    return getOperatorRuntimeStats(
        task, operatorIndex, "dynamicFiltersProduced");
  }

  static RuntimeMetric getFiltersAccepted(
      const std::shared_ptr<Task>& task,
      int operatorIndex) {
    return getOperatorRuntimeStats(
        task, operatorIndex, "dynamicFiltersAccepted");
  }

  static RuntimeMetric getReplacedWithFilterRows(
      const std::shared_ptr<Task>& task,
      int operatorIndex) {
    return getOperatorRuntimeStats(
        task, operatorIndex, "replacedWithDynamicFilterRows");
  }

  static RuntimeMetric getOperatorRuntimeStats(
      const std::shared_ptr<Task>& task,
      int32_t operatorIndex,
      const std::string& statsName) {
    auto stats = task->taskStats().pipelineStats.front().operatorStats;
    return stats[operatorIndex].runtimeStats[statsName];
  }

  // Get the operator index from the plan node id. Only used in the probe-side
  // pipeline. The plan node id starts from "1" and the operator index starts
  // from 0. Plan node IDs map to operators 1:1.
  static int32_t getOperatorIndex(const core::PlanNodeId& planNodeId) {
    return folly::to<int32_t>(planNodeId) - 1;
  }

  static core::JoinType flipJoinType(core::JoinType joinType) {
    switch (joinType) {
      case core::JoinType::kInner:
        return joinType;
      case core::JoinType::kLeft:
        return core::JoinType::kRight;
      case core::JoinType::kRight:
        return core::JoinType::kLeft;
      case core::JoinType::kFull:
        return joinType;
      case core::JoinType::kLeftSemiFilter:
        return core::JoinType::kRightSemiFilter;
      case core::JoinType::kLeftSemiProject:
        return core::JoinType::kRightSemiProject;
      case core::JoinType::kRightSemiFilter:
        return core::JoinType::kLeftSemiFilter;
      case core::JoinType::kRightSemiProject:
        return core::JoinType::kLeftSemiProject;
      default:
        BOLT_FAIL("Cannot flip join type: {}", core::joinTypeName(joinType));
    }
  }

  static core::PlanNodePtr flipJoinSides(const core::PlanNodePtr& plan) {
    auto joinNode = std::dynamic_pointer_cast<const core::HashJoinNode>(plan);
    BOLT_CHECK_NOT_NULL(joinNode);
    return std::make_shared<core::HashJoinNode>(
        joinNode->id(),
        flipJoinType(joinNode->joinType()),
        joinNode->isNullAware(),
        joinNode->rightKeys(),
        joinNode->leftKeys(),
        joinNode->filter(),
        joinNode->sources()[1],
        joinNode->sources()[0],
        joinNode->outputType());
  }

  static void reclaimAndRestoreCapacity(
      const Operator* op,
      uint64_t targetBytes,
      memory::MemoryReclaimer::Stats& reclaimerStats) {
    const auto oldCapacity = op->pool()->capacity();
    memory::ScopedMemoryArbitrationContext arbitrationContext(op->pool());
    op->pool()->reclaim(targetBytes, 0, reclaimerStats);
    dynamic_cast<memory::MemoryPoolImpl*>(op->pool())
        ->testingSetCapacity(oldCapacity);
  }

  const int32_t numDrivers_;
  const bool hybridJoin_{false};

  // The default left and right table types used for test.
  RowTypePtr probeType_;
  RowTypePtr buildType_;
  VectorFuzzer::Options fuzzerOpts_;

  memory::MemoryReclaimer::Stats reclaimerStats_;
  friend class HashJoinBuilder;
};

class MultiThreadedHashJoinTest
    : public HashJoinTest,
      public testing::WithParamInterface<TestParam> {
 public:
  MultiThreadedHashJoinTest() : HashJoinTest(GetParam()) {}

  static std::vector<TestParam> getTestParams() {
    return std::vector<TestParam>(
        {TestParam{1, false},
         TestParam{1, true},
         TestParam{3, false},
         TestParam{3, true}});
  }
};

TEST_P(MultiThreadedHashJoinTest, bigintArray) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t.t_k0 = u.u_k0")
      .run();
}

TEST_F(HashJoinTest, nonInlineStringKeysWithSpill) {
  constexpr int32_t kStringSize = 100'000;
  const auto makeKey = [](int32_t id) {
    std::string key(kStringSize, 'x');
    key.replace(0, StringView::kPrefixSize, StringView::kPrefixSize, 'p');
    key.replace(StringView::kPrefixSize, 10, fmt::format("{:010}", id));
    return key;
  };

  // All join keys have the same length and prefix. Comparisons must therefore
  // inspect the out-of-line part. kStringSize is larger than a
  // HashStringAllocator range, which forces non-contiguous storage.
  std::vector<RowVectorPtr> probeVectors;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t batch = 0; batch < 32; ++batch) {
    std::vector<std::string> key1;
    std::vector<std::string> key2;
    std::vector<int64_t> values;
    for (int32_t row = 0; row < 4; ++row) {
      const auto id = batch * 4 + row;
      key1.push_back(makeKey(2 * id));
      key2.push_back(makeKey(2 * id + 1));
      values.push_back(id);
    }
    probeVectors.push_back(makeRowVector(
        {"t_key1", "t_key2"},
        {makeFlatVector<std::string>(key1),
         makeFlatVector<std::string>(key2)}));
    buildVectors.push_back(makeRowVector(
        {"u_key1", "u_key2", "u_value"},
        {makeFlatVector<std::string>(key1),
         makeFlatVector<std::string>(key2),
         makeFlatVector<int64_t>(values)}));
  }

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeVectors(std::move(probeVectors))
      .probeKeys({"t_key1", "t_key2"})
      .buildVectors(std::move(buildVectors))
      .buildKeys({"u_key1", "u_key2"})
      .joinOutputLayout({"t_key1", "t_key2", "u_value"})
      .referenceQuery(
          "SELECT t_key1, t_key2, u_value FROM t JOIN u "
          "ON t_key1 = u_key1 AND t_key2 = u_key2")
      .maxSpillLevel(0)
      .run();
}

TEST_P(MultiThreadedHashJoinTest, outOfJoinKeyColumnOrder) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeType(probeType_)
      .probeKeys({"t_k2"})
      .probeVectors(5, 10)
      .buildType(buildType_)
      .buildKeys({"u_k2"})
      .buildVectors(64, 15)
      .joinOutputLayout({"t_k1", "t_k2", "u_k1", "u_k2", "u_v1"})
      .referenceQuery(
          "SELECT t_k1, t_k2, u_k1, u_k2, u_v1 FROM t, u WHERE t_k2 = u_k2")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, emptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .keyTypes({BIGINT()})
        .probeVectors(1600, 5)
        .buildVectors(0, 5)
        .referenceQuery(
            "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t_k0 = u_k0")
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          // Check the hash probe has processed probe input rows.
          if (finishOnEmpty) {
            ASSERT_EQ(getInputPositions(task, 1), 0);
          } else {
            ASSERT_GT(getInputPositions(task, 1), 0);
          }
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, emptyProbe) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT()})
      .probeVectors(0, 5)
      .buildVectors(1500, 5)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t_k0 = u_k0")
      .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
        const auto statsPair = taskSpilledStats(*task);
        if (hasSpill) {
          ASSERT_GT(statsPair.first.spilledRows, 0);
          ASSERT_GT(statsPair.first.spilledBytes, 0);
          ASSERT_GT(statsPair.first.spilledPartitions, 0);
          ASSERT_GT(statsPair.first.spilledFiles, 0);
          // There is no spilling at empty probe side.
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_GT(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
        } else {
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
        }
      })
      .run();
}

TEST_P(MultiThreadedHashJoinTest, emptyProbeWithSpillMemoryThreshold) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT()})
      .probeVectors(0, 5)
      .buildVectors(1500, 5)
      .injectSpill(false)
      .spillMemoryThreshold(1)
      .maxSpillLevel(0)
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t_k0 = u_k0")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        const auto statsPair = taskSpilledStats(*task);
        ASSERT_GT(statsPair.first.spilledRows, 0);
        ASSERT_GT(statsPair.first.spilledBytes, 0);
        ASSERT_GT(statsPair.first.spilledPartitions, 0);
        ASSERT_GT(statsPair.first.spilledFiles, 0);
        ASSERT_EQ(statsPair.second.spilledRows, 0);
        ASSERT_EQ(statsPair.second.spilledBytes, 0);
        ASSERT_GT(statsPair.second.spilledPartitions, 0);
        ASSERT_EQ(statsPair.second.spilledFiles, 0);
      })
      .run();
}

TEST_F(HashJoinTest, emptyProbeWithReclaimWatermark) {
  std::atomic<bool> injectOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashBuild::finishHashBuild",
      std::function<void(HashBuild*)>([&](HashBuild* buildOp) {
        if (!injectOnce.exchange(false)) {
          return;
        }
        auto task = buildOp->testingOperatorCtx()->task();
        task->recordMemoryPressureWatermarkBytes(1);
      }));

  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto queryPool = memory::memoryManager()->addRootPool(
      "", 8 << 20, memory::MemoryReclaimer::create());
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .keyTypes({BIGINT()})
      .probeVectors(0, 5)
      .buildVectors(1500, 5)
      .queryPool(std::move(queryPool))
      .spillDirectory(spillDirectory->path)
      .injectSpill(false)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t_k0 = u_k0")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        const auto statsPair = taskSpilledStats(*task);
        ASSERT_GT(statsPair.first.spilledRows, 0);
        ASSERT_GT(statsPair.first.spilledBytes, 0);
        ASSERT_GT(statsPair.first.spilledPartitions, 0);
        ASSERT_GT(statsPair.first.spilledFiles, 0);
        ASSERT_EQ(statsPair.second.spilledRows, 0);
        ASSERT_EQ(statsPair.second.spilledBytes, 0);
        ASSERT_GT(statsPair.second.spilledPartitions, 0);
        ASSERT_EQ(statsPair.second.spilledFiles, 0);
      })
      .run();
}

DEBUG_ONLY_TEST_P(
    MultiThreadedHashJoinTest,
    raceBetweenTaskTerminationAndThesholdTriggeredSpill) {
  std::atomic<Task*> task{nullptr};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::addInput",
      std::function<void(Operator*)>([&](Operator* op) {
        if (op->operatorType() != "HashBuild") {
          return;
        }
        task = op->testingOperatorCtx()->task().get();
      }));
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::SpillOperatorGroup::runSpill",
      std::function<void(Operator*)>([&](Operator* op) {
        ASSERT_TRUE(task.load() != nullptr);
        task.load()->requestAbort();
        // Wait a bit to ensure the other peer hash build drivers have been
        // closed.
        std::this_thread::sleep_for(std::chrono::milliseconds(1'000));
      }));

  VectorFuzzer fuzzer({.vectorSize = 10}, pool());
  const int32_t numBuildVectors = 2;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    auto vector = fuzzer.fuzzRow(buildType_);
    // Build the build vector with the same join key to make sure there is only
    // one hash build operator running.
    vector->childAt(0) = makeFlatVector<int32_t>(
        vector->size(), [](auto /*unused*/) { return 1; });
    buildVectors.push_back(std::move(vector));
  }
  const int32_t numProbeVectors = 2;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, true)
                  .hashJoin(
                      {"t_k1"},
                      {"u_k1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, true)
                          // NOTE: add local partition here to ensure all the
                          // build inputs go to the same hash build operator.
                          .localPartition({"u_k1"})
                          .planNode(),
                      "",
                      {"t_k1", "t_k2"},
                      core::JoinType::kInner)
                  .planNode();

  BOLT_ASSERT_THROW(
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(plan)
          .injectSpill(false)
          .checkSpillStats(false)
          .spillMemoryThreshold(1)
          .maxSpillLevel(0)
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .referenceQuery(
              "SELECT t.t_k1, t.t_k2 from t, u WHERE t.t_k1 = u.u_k1")
          .run(),
      "Aborted for external error");
}

TEST_P(MultiThreadedHashJoinTest, normalizedKey) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kSimdHashTableEnabled, "true")
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT(), VARCHAR()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_k1, t_data, u_k0, u_k1, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1")
      .run();
}

TEST_F(HashJoinTest, normalizedKeyOverflow) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .keyTypes({BIGINT(), VARCHAR(), BIGINT(), BIGINT(), BIGINT(), BIGINT()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_k1, t_k2, t_k3, t_k4, t_k5, t_data, u_k0, u_k1, u_k2, u_k3, u_k4, u_k5, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1 AND t_k2 = u_k2 AND t_k3 = u_k3 AND t_k4 = u_k4 AND t_k5 = u_k5")
      .run();
}

DEBUG_ONLY_TEST_P(MultiThreadedHashJoinTest, parallelJoinBuildCheck) {
  std::atomic<bool> isParallelBuild{false};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashTable::parallelJoinBuild",
      std::function<void(void*)>([&](void*) { isParallelBuild = true; }));
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT(), VARCHAR()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_k1, t_data, u_k0, u_k1, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1")
      .injectSpill(false)
      .run();
  ASSERT_EQ(numDrivers_ == 1, !isParallelBuild);
}

DEBUG_ONLY_TEST_P(
    MultiThreadedHashJoinTest,
    parallelJoinBuildCheckMoreThan255Drivers) {
  std::atomic<bool> isParallelBuild{false};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashTable::parallelJoinBuild",
      std::function<void(void*)>([&](void*) { isParallelBuild = true; }));
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(256)
      .keyTypes({BIGINT(), VARCHAR()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_k1, t_data, u_k0, u_k1, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1")
      .injectSpill(false)
      .run();
  ASSERT_EQ(numDrivers_ == 256, !isParallelBuild);
}

DEBUG_ONLY_TEST_P(
    MultiThreadedHashJoinTest,
    raceBetweenTaskTerminateAndTableBuild) {
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashBuild::finishHashBuild",
      std::function<void(Operator*)>([&](Operator* op) {
        auto task = op->testingOperatorCtx()->task();
        task->requestAbort();
      }));
  BOLT_ASSERT_THROW(
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .keyTypes({BIGINT(), VARCHAR()})
          .probeVectors(1600, 5)
          .buildVectors(1500, 5)
          .referenceQuery(
              "SELECT t_k0, t_k1, t_data, u_k0, u_k1, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1")
          .injectSpill(false)
          .run(),
      "Aborted for external error");
}

TEST_F(HashJoinTest, allTypes) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kSimdHashTableEnabled, "true")
      .keyTypes(
          {BIGINT(),
           VARCHAR(),
           REAL(),
           DOUBLE(),
           INTEGER(),
           SMALLINT(),
           TINYINT()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_k1, t_k2, t_k3, t_k4, t_k5, t_k6, t_data, u_k0, u_k1, u_k2, u_k3, u_k4, u_k5, u_k6, u_data FROM t, u WHERE t_k0 = u_k0 AND t_k1 = u_k1 AND t_k2 = u_k2 AND t_k3 = u_k3 AND t_k4 = u_k4 AND t_k5 = u_k5 AND t_k6 = u_k6")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, filter) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({BIGINT()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .joinFilter("((t_k0 % 100) + (u_k0 % 100)) % 40 < 20")
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t_k0 = u_k0 AND ((t_k0 % 100) + (u_k0 % 100)) % 40 < 20")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoinWithNull) {
  struct {
    double probeNullRatio;
    double buildNullRatio;

    std::string debugString() const {
      return fmt::format(
          "probeNullRatio: {}, buildNullRatio: {}",
          probeNullRatio,
          buildNullRatio);
    }
  } testSettings[] = {
      {0.0, 1.0}, {0.0, 0.1}, {0.1, 1.0}, {0.1, 0.1}, {1.0, 1.0}, {1.0, 0.1}};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());

    std::vector<RowVectorPtr> probeVectors =
        makeBatches(5, 3, probeType_, pool_.get(), testData.probeNullRatio);

    // The first half number of build batches having no nulls to trigger it
    // later during the processing.
    std::vector<RowVectorPtr> buildVectors = mergeBatches(
        makeBatches(5, 6, buildType_, pool_.get(), 0.0),
        makeBatches(5, 6, buildType_, pool_.get(), testData.buildNullRatio));

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeType(probeType_)
        .probeKeys({"t_k2"})
        .probeVectors(std::move(probeVectors))
        .buildType(buildType_)
        .buildKeys({"u_k2"})
        .buildVectors(std::move(buildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinOutputLayout({"t_k1", "t_k2"})
        .referenceQuery(
            "SELECT t_k1, t_k2 FROM t WHERE t.t_k2 NOT IN (SELECT u_k2 FROM u)")
        // NOTE: we might not trigger spilling at build side if we detect the
        // null join key in the build rows early.
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, rightSemiJoinFilterWithLargeOutput) {
  // Build the identical left and right vectors to generate large join
  // outputs.
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(4, [&](uint32_t /*unused*/) {
        return makeRowVector(
            {"t0", "t1"},
            {makeFlatVector<int32_t>(2048, [](auto row) { return row; }),
             makeFlatVector<int32_t>(2048, [](auto row) { return row; })});
      });

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(4, [&](uint32_t /*unused*/) {
        return makeRowVector(
            {"u0", "u1"},
            {makeFlatVector<int32_t>(2048, [](auto row) { return row; }),
             makeFlatVector<int32_t>(2048, [](auto row) { return row; })});
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u0"})
      .buildVectors(std::move(buildVectors))
      .joinType(core::JoinType::kRightSemiFilter)
      .joinOutputLayout({"u1"})
      .referenceQuery("SELECT u.u1 FROM u WHERE u.u0 IN (SELECT t0 FROM t)")
      .run();
}

/// Test hash join where build-side keys come from a small range and allow for
/// array-based lookup instead of a hash table.
TEST_P(MultiThreadedHashJoinTest, arrayBasedLookup) {
  auto oddIndices = makeIndices(500, [](auto i) { return 2 * i + 1; });

  std::vector<RowVectorPtr> probeVectors = {
      // Join key vector is flat.
      makeRowVector({
          makeFlatVector<int32_t>(1'000, [](auto row) { return row; }),
          makeFlatVector<int64_t>(1'000, [](auto row) { return row; }),
      }),
      // Join key vector is constant. There is a match in the build side.
      makeRowVector({
          makeConstant(4, 2'000),
          makeFlatVector<int64_t>(2'000, [](auto row) { return row; }),
      }),
      // Join key vector is constant. There is no match.
      makeRowVector({
          makeConstant(5, 2'000),
          makeFlatVector<int64_t>(2'000, [](auto row) { return row; }),
      }),
      // Join key vector is a dictionary.
      makeRowVector({
          wrapInDictionary(
              oddIndices,
              500,
              makeFlatVector<int32_t>(1'000, [](auto row) { return row * 4; })),
          makeFlatVector<int64_t>(1'000, [](auto row) { return row; }),
      })};

  // 100 key values in [0, 198] range.
  std::vector<RowVectorPtr> buildVectors = {
      makeRowVector(
          {makeFlatVector<int32_t>(100, [](auto row) { return row / 2; })}),
      makeRowVector(
          {makeFlatVector<int32_t>(100, [](auto row) { return row * 2; })}),
      makeRowVector(
          {makeFlatVector<int32_t>(100, [](auto row) { return row; })})};

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"c0"})
      .buildVectors(std::move(buildVectors))
      .joinOutputLayout({"c1"})
      .outputProjections({"c1 + 1"})
      .referenceQuery("SELECT t.c1 + 1 FROM t, u WHERE t.c0 = u.c0")
      .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
        if (hasSpill) {
          return;
        }
        auto joinStats = task->taskStats()
                             .pipelineStats.back()
                             .operatorStats.back()
                             .runtimeStats;
        ASSERT_EQ(151, joinStats["distinctKey0"].sum);
        ASSERT_EQ(200, joinStats["rangeKey0"].sum);
      })
      .run();
}

TEST_P(MultiThreadedHashJoinTest, joinSidesDifferentSchema) {
  // In this join, the tables have different schema. LHS table t has schema
  // {INTEGER, VARCHAR, INTEGER}. RHS table u has schema {INTEGER, REAL,
  // INTEGER}. The filter predicate uses
  // a column from the right table  before the left and the corresponding
  // columns at the same channel number(1) have different types. This has been
  // a source of crashes in the join logic.
  size_t batchSize = 100;

  std::vector<std::string> stringVector = {"aaa", "bbb", "ccc", "ddd", "eee"};
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(batchSize, [](auto row) { return row; }),
            makeFlatVector<StringView>(
                batchSize,
                [&](auto row) {
                  return StringView(stringVector[row % stringVector.size()]);
                }),
            makeFlatVector<int32_t>(batchSize, [](auto row) { return row; }),
        });
      });
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(batchSize, [](auto row) { return row; }),
            makeFlatVector<double>(
                batchSize, [](auto row) { return row * 5.0; }),
            makeFlatVector<int32_t>(batchSize, [](auto row) { return row; }),
        });
      });

  // In this hash join the 2 tables have a common key which is the
  // first channel in both tables.
  const std::string referenceQuery =
      "SELECT t.c0 * t.c2/2 FROM "
      "  t, u "
      "  WHERE t.c0 = u.c0 AND "
      // TODO: enable ltrim test after the race condition in expression
      // execution gets fixed.
      //"  u.c2 > 10 AND ltrim(t.c1) = 'aaa'";
      "  u.c2 > 10";

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t_c0"})
      .probeVectors(std::move(probeVectors))
      .probeProjections({"c0 AS t_c0", "c1 AS t_c1", "c2 AS t_c2"})
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1", "c2 AS u_c2"})
      //.joinFilter("u_c2 > 10 AND ltrim(t_c1) == 'aaa'")
      .joinFilter("u_c2 > 10")
      .joinOutputLayout({"t_c0", "t_c2"})
      .outputProjections({"t_c0 * t_c2/2"})
      .referenceQuery(referenceQuery)
      .run();
}

TEST_P(MultiThreadedHashJoinTest, innerJoinWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    std::vector<RowVectorPtr> probeVectors = makeBatches(5, [&](int32_t batch) {
      return makeRowVector({
          makeFlatVector<int32_t>(
              123,
              [batch](auto row) { return row * 11 / std::max(batch, 1); },
              nullEvery(13)),
          makeFlatVector<int32_t>(1'234, [](auto row) { return row; }),
      });
    });
    std::vector<RowVectorPtr> buildVectors =
        makeBatches(10, [&](int32_t batch) {
          return makeRowVector({makeFlatVector<int32_t>(
              123,
              [batch](auto row) { return row % std::max(batch, 1); },
              nullEvery(7))});
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"c0"})
        .buildVectors(std::move(buildVectors))
        .buildFilter("c0 < 0")
        .joinOutputLayout({"c1"})
        .referenceQuery("SELECT null LIMIT 0")
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
          // Check the hash probe has processed probe input rows.
          if (finishOnEmpty) {
            ASSERT_EQ(getInputPositions(task, 1), 0);
          } else {
            ASSERT_GT(getInputPositions(task, 1), 0);
          }
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, leftSemiJoinFilter) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeType(probeType_)
      .probeVectors(174, 5)
      .probeKeys({"t_k1"})
      .buildType(buildType_)
      .buildVectors(133, 4)
      .buildKeys({"u_k1"})
      .joinType(core::JoinType::kLeftSemiFilter)
      .joinOutputLayout({"t_k2"})
      .referenceQuery("SELECT t_k2 FROM t WHERE t_k1 IN (SELECT u_k1 FROM u)")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, leftSemiJoinFilterWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    std::vector<RowVectorPtr> probeVectors =
        makeBatches(10, [&](int32_t /*unused*/) {
          return makeRowVector({
              makeFlatVector<int32_t>(
                  1'234, [](auto row) { return row % 11; }, nullEvery(13)),
              makeFlatVector<int32_t>(1'234, [](auto row) { return row; }),
          });
        });
    std::vector<RowVectorPtr> buildVectors =
        makeBatches(10, [&](int32_t /*unused*/) {
          return makeRowVector({
              makeFlatVector<int32_t>(
                  123, [](auto row) { return row % 5; }, nullEvery(7)),
          });
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"c0"})
        .buildVectors(std::move(buildVectors))
        .joinType(core::JoinType::kLeftSemiFilter)
        .joinFilter("c0 < 0")
        .joinOutputLayout({"c1"})
        .referenceQuery(
            "SELECT t.c1 FROM t WHERE t.c0 IN (SELECT c0 FROM u WHERE c0 < 0)")
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, leftSemiJoinFilterWithExtraFilter) {
  std::vector<RowVectorPtr> probeVectors = makeBatches(5, [&](int32_t batch) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(
                250, [batch](auto row) { return row % (11 + batch); }),
            makeFlatVector<int32_t>(
                250, [batch](auto row) { return row * batch; }),
        });
  });

  std::vector<RowVectorPtr> buildVectors = makeBatches(5, [&](int32_t batch) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                123, [batch](auto row) { return row % (5 + batch); }),
            makeFlatVector<int32_t>(
                123, [batch](auto row) { return row * batch; }),
        });
  });

  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kLeftSemiFilter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(
            "SELECT t.* FROM t WHERE EXISTS (SELECT u0 FROM u WHERE t0 = u0)")
        .run();
  }

  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kLeftSemiFilter)
        .joinFilter("t1 != u1")
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(
            "SELECT t.* FROM t WHERE EXISTS (SELECT u0, u1 FROM u WHERE t0 = u0 AND t1 <> u1)")
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, rightSemiJoinFilter) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeType(probeType_)
      .probeVectors(133, 3)
      .probeKeys({"t_k1"})
      .buildType(buildType_)
      .buildVectors(174, 4)
      .buildKeys({"u_k1"})
      .joinType(core::JoinType::kRightSemiFilter)
      .joinOutputLayout({"u_k2"})
      .referenceQuery("SELECT u_k2 FROM u WHERE u_k1 IN (SELECT t_k1 FROM t)")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, rightSemiJoinFilterWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    // probeVectors size is greater than buildVector size.
    std::vector<RowVectorPtr> probeVectors =
        makeBatches(5, [&](uint32_t /*unused*/) {
          return makeRowVector(
              {"t0", "t1"},
              {makeFlatVector<int32_t>(
                   431, [](auto row) { return row % 11; }, nullEvery(13)),
               makeFlatVector<int32_t>(431, [](auto row) { return row; })});
        });

    std::vector<RowVectorPtr> buildVectors =
        makeBatches(5, [&](uint32_t /*unused*/) {
          return makeRowVector(
              {"u0", "u1"},
              {
                  makeFlatVector<int32_t>(
                      434, [](auto row) { return row % 5; }, nullEvery(7)),
                  makeFlatVector<int32_t>(434, [](auto row) { return row; }),
              });
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(buildVectors))
        .buildFilter("u0 < 0")
        .joinType(core::JoinType::kRightSemiFilter)
        .joinOutputLayout({"u1"})
        .referenceQuery(
            "SELECT u.u1 FROM u WHERE u.u0 IN (SELECT t0 FROM t) AND u.u0 < 0")
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
          // Check the hash probe has processed probe input rows.
          if (finishOnEmpty) {
            ASSERT_EQ(getInputPositions(task, 1), 0);
          } else {
            ASSERT_GT(getInputPositions(task, 1), 0);
          }
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, rightSemiJoinFilterWithAllMatches) {
  // Make build side larger to test all rows are returned.
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(3, [&](uint32_t /*unused*/) {
        return makeRowVector(
            {"t0", "t1"},
            {
                makeFlatVector<int32_t>(
                    123, [](auto row) { return row % 5; }, nullEvery(7)),
                makeFlatVector<int32_t>(123, [](auto row) { return row; }),
            });
      });

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](uint32_t /*unused*/) {
        return makeRowVector(
            {"u0", "u1"},
            {makeFlatVector<int32_t>(
                 314, [](auto row) { return row % 11; }, nullEvery(13)),
             makeFlatVector<int32_t>(314, [](auto row) { return row; })});
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u0"})
      .buildVectors(std::move(buildVectors))
      .joinType(core::JoinType::kRightSemiFilter)
      .joinOutputLayout({"u1"})
      .referenceQuery("SELECT u.u1 FROM u WHERE u.u0 IN (SELECT t0 FROM t)")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, rightSemiJoinFilterWithExtraFilter) {
  auto probeVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(345, [](auto row) { return row; }),
            makeFlatVector<int32_t>(345, [](auto row) { return row; }),
        });
  });

  auto buildVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(250, [](auto row) { return row; }),
            makeFlatVector<int32_t>(250, [](auto row) { return row; }),
        });
  });

  // Always true filter.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kRightSemiFilter)
        .joinFilter("t1 > -1")
        .joinOutputLayout({"u0", "u1"})
        .referenceQuery(
            "SELECT u.* FROM u WHERE EXISTS (SELECT t0 FROM t WHERE u0 = t0 AND t1 > -1)")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          ASSERT_EQ(
              getOutputPositions(task, "HashProbe"), 200 * 5 * numDrivers_);
        })
        .run();
  }

  // Always false filter.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kRightSemiFilter)
        .joinFilter("t1 > 100000")
        .joinOutputLayout({"u0", "u1"})
        .referenceQuery(
            "SELECT u.* FROM u WHERE EXISTS (SELECT t0 FROM t WHERE u0 = t0 AND t1 > 100000)")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          ASSERT_EQ(getOutputPositions(task, "HashProbe"), 0);
        })
        .run();
  }

  // Selective filter.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kRightSemiFilter)
        .joinFilter("t1 % 5 = 0")
        .joinOutputLayout({"u0", "u1"})
        .referenceQuery(
            "SELECT u.* FROM u WHERE EXISTS (SELECT t0 FROM t WHERE u0 = t0 AND t1 % 5 = 0)")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          ASSERT_EQ(
              getOutputPositions(task, "HashProbe"), 200 / 5 * 5 * numDrivers_);
        })
        .run();
  }
}

void HashJoinTest::testPendingOutputSpill(
    const std::vector<std::string>& serdes) {
  constexpr vector_size_t kRows = 64;
  const auto keys =
      makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  const auto stamps = makeFlatVector<Timestamp>(
      kRows, [](auto row) { return Timestamp(1, 123 + row); });
  const auto probe = makeRowVector({"pk"}, {keys});
  const auto build = makeRowVector({"bk", "stamp"}, {keys, stamps});
  const auto expected = makeRowVector({"pk", "stamp"}, {keys, stamps});
  for (const auto& serde : serdes) {
    SCOPED_TRACE(serde);
    auto ids = std::make_shared<core::PlanNodeIdGenerator>();
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = PlanBuilder(ids)
                          .values({probe, probe})
                          .hashJoin(
                              {"pk"},
                              {"bk"},
                              PlanBuilder(ids).values({build}).planNode(),
                              "",
                              {"pk", "stamp"})
                          .planNode();
    params.serialExecution = true;
    params.spillDirectory = dir->path;
    auto queryPool = memory::memoryManager()->addRootPool(
        "", memory::kMaxMemory, memory::MemoryReclaimer::create());
    params.queryCtx = core::QueryCtx::create(
        nullptr,
        core::QueryConfig(
            {{core::QueryConfig::kSpillEnabled, "true"},
             {core::QueryConfig::kJoinSpillEnabled, "true"},
             {core::QueryConfig::kSpillNumPartitionBits, "3"},
             {core::QueryConfig::kPreferredOutputBatchRows, "1"},
             {core::QueryConfig::kRowBasedSpillMode, "disable"},
             {core::QueryConfig::kSinglePartitionSpillSerdeKind, serde}}),
        {},
        nullptr,
        std::move(queryPool));
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    ASSERT_TRUE(cursor->moveNext());
    ASSERT_EQ(cursor->current()->size(), 1);
    std::vector<RowVectorPtr> results{cursor->current()};
    {
      memory::ScopedMemoryArbitrationContext arbitration;
      memory::MemoryReclaimer::Stats stats;
      EXPECT_GT(task->pool()->reclaim(1, 0, stats), 0);
    }
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    EXPECT_GT(
        toPlanStats(task->taskStats()).at(params.planNode->id()).spilledBytes,
        0);
    // DuckDB stores microseconds, so use native vector equality for
    // nanoseconds.
    assertEqualResults({expected, expected}, results);
  }
}

TEST_F(HashJoinTest, pendingOutputSpillPreservesTimestampPrecision) {
  testPendingOutputSpill({"", "CompactRow", "UnsafeRow"});
}

TEST_F(HashJoinTest, pendingOutputSpillWithOnlyDefaultPrestoSerde) {
  waitForAllTasksToBeDeleted();
  constexpr auto kPresto = VectorSerde::Kind::kPresto;
  ASSERT_EQ(getVectorSerde()->kind(), kPresto);
  ASSERT_TRUE(isRegisteredNamedVectorSerde(kPresto));
  deregisterNamedVectorSerde(kPresto);
  auto restore = folly::makeGuard([] {
    serializer::presto::PrestoVectorSerde::registerNamedVectorSerde();
  });
  testPendingOutputSpill({""});
  waitForAllTasksToBeDeleted();
}

TEST_F(HashJoinTest, semiFilterOverLazyVectors) {
  auto probeVectors = makeBatches(1, [&](auto /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(1'000, [](auto row) { return row; }),
            makeFlatVector<int64_t>(1'000, [](auto row) { return row * 10; }),
        });
  });

  auto buildVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                1'000, [](auto row) { return -100 + (row / 5); }),
            makeFlatVector<int64_t>(
                1'000, [](auto row) { return -1000 + (row / 5) * 10; }),
        });
  });

  std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
  writeToFile(probeFile->path, probeVectors);

  std::shared_ptr<TempFilePath> buildFile = TempFilePath::create();
  writeToFile(buildFile->path, buildVectors);

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  core::PlanNodeId probeScanId;
  core::PlanNodeId buildScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .tableScan(asRowType(probeVectors[0]->type()))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(asRowType(buildVectors[0]->type()))
                          .capturePlanNodeId(buildScanId)
                          .planNode(),
                      "",
                      {"t0", "t1"},
                      core::JoinType::kLeftSemiFilter)
                  .planNode();

  SplitInput splitInput = {
      {probeScanId, {exec::Split(makeHiveConnectorSplit(probeFile->path))}},
      {buildScanId, {exec::Split(makeHiveConnectorSplit(buildFile->path))}},
  };

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery("SELECT t0, t1 FROM t WHERE t0 IN (SELECT u0 FROM u)")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery("SELECT t0, t1 FROM t WHERE t0 IN (SELECT u0 FROM u)")
      .run();

  // With extra filter.
  planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  plan = PlanBuilder(planNodeIdGenerator)
             .tableScan(asRowType(probeVectors[0]->type()))
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"t0"},
                 {"u0"},
                 PlanBuilder(planNodeIdGenerator)
                     .tableScan(asRowType(buildVectors[0]->type()))
                     .capturePlanNodeId(buildScanId)
                     .planNode(),
                 "(t1 + u1) % 3 = 0",
                 {"t0", "t1"},
                 core::JoinType::kLeftSemiFilter)
             .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1 FROM t WHERE t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0)")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1 FROM t WHERE t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0)")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoin) {
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(5, [&](uint32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                1'000, [](auto row) { return row % 11; }, nullEvery(13)),
            makeFlatVector<int32_t>(1'000, [](auto row) { return row; }),
        });
      });

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](uint32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                1'234, [](auto row) { return row % 5; }, nullEvery(7)),
        });
      });

  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildFilter("c0 IS NOT NULL")
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinOutputLayout({"c1"})
        .referenceQuery(
            "SELECT t.c1 FROM t WHERE t.c0 NOT IN (SELECT c0 FROM u WHERE c0 IS NOT NULL)")
        .checkSpillStats(false)
        .run();
  }

  // Empty build side.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildFilter("c0 < 0")
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinOutputLayout({"c1"})
        .referenceQuery(
            "SELECT t.c1 FROM t WHERE t.c0 NOT IN (SELECT c0 FROM u WHERE c0 < 0)")
        .checkSpillStats(false)
        .run();
  }

  // Build side with nulls. Null-aware Anti join always returns nothing.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"c0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinOutputLayout({"c1"})
        .referenceQuery(
            "SELECT t.c1 FROM t WHERE t.c0 NOT IN (SELECT c0 FROM u)")
        .checkSpillStats(false)
        .run();
  }

  // NULL NOT IN (1) is NULL, so only 2 passes, with or without spilling.
  {
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors({makeRowVector(
            {makeNullableFlatVector<int64_t>({std::nullopt, 1, 2})})})
        .buildKeys({"u0"})
        .buildVectors({makeRowVector({"u0"}, {makeFlatVector<int64_t>({1})})})
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinOutputLayout({"c0"})
        .referenceQuery("SELECT c0 FROM t WHERE c0 NOT IN (SELECT u0 FROM u)")
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoinWithFilter) {
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector(
            {"t0", "t1"},
            {
                makeFlatVector<int32_t>(128, [](auto row) { return row % 11; }),
                makeFlatVector<int32_t>(128, [](auto row) { return row; }),
            });
      });

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector(
            {"u0", "u1"},
            {
                makeFlatVector<int32_t>(123, [](auto row) { return row % 5; }),
                makeFlatVector<int32_t>(123, [](auto row) { return row; }),
            });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u0"})
      .buildVectors(std::move(buildVectors))
      .joinType(core::JoinType::kAnti)
      .nullAware(true)
      .joinFilter("t1 != u1")
      .joinOutputLayout({"t0", "t1"})
      .referenceQuery(
          "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE t0 = u0 AND t1 <> u1)")
      .checkSpillStats(false)
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        // Verify spilling is not triggered in case of null-aware anti-join
        // with filter.
        const auto statsPair = taskSpilledStats(*task);
        ASSERT_EQ(statsPair.first.spilledRows, 0);
        ASSERT_EQ(statsPair.first.spilledBytes, 0);
        ASSERT_EQ(statsPair.first.spilledPartitions, 0);
        ASSERT_EQ(statsPair.first.spilledFiles, 0);
        ASSERT_EQ(statsPair.second.spilledRows, 0);
        ASSERT_EQ(statsPair.second.spilledBytes, 0);
        ASSERT_EQ(statsPair.second.spilledPartitions, 0);
        ASSERT_EQ(statsPair.second.spilledFiles, 0);
        verifyTaskSpilledRuntimeStats(*task, false);
        ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
      })
      .run();
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoinWithFilterAndEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    auto probeVectors = makeBatches(4, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"t0", "t1"},
          {
              makeNullableFlatVector<int32_t>({std::nullopt, 1, 2}),
              makeFlatVector<int32_t>({0, 1, 2}),
          });
    });
    auto buildVectors = makeBatches(4, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"u0", "u1"},
          {
              makeNullableFlatVector<int32_t>({3, 2, 3}),
              makeFlatVector<int32_t>({0, 2, 3}),
          });
    });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::vector<RowVectorPtr>(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::vector<RowVectorPtr>(buildVectors))
        .buildFilter("u0 < 0")
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinFilter("u1 > t1")
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(
            "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u0 < 0 AND u.u0 = t.t0)")
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          // Verify spilling is not triggered in case of null-aware anti-join
          // with filter.
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoinWithFilterAndNullKey) {
  auto probeVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 1, 2}),
            makeFlatVector<int32_t>({0, 1, 2}),
        });
  });
  auto buildVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 2, 3}),
            makeFlatVector<int32_t>({0, 2, 3}),
        });
  });

  std::vector<std::string> filters({"u1 > t1", "u1 * t1 > 0"});
  for (const std::string& filter : filters) {
    const auto referenceSql = fmt::format(
        "SELECT t.* FROM t WHERE t0 NOT IN (SELECT u0 FROM u WHERE {})",
        filter);

    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinFilter(filter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(referenceSql)
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          // Verify spilling is not triggered in case of null-aware anti-join
          // with filter.
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
        })
        .run();
  }
}

TEST_P(
    MultiThreadedHashJoinTest,
    hashModeNullAwareAntiJoinWithFilterAndNullKey) {
  // Use float type keys to trigger hash mode table.
  auto probeVectors = makeBatches(50, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<float>({std::nullopt, 1, 2}),
            makeFlatVector<int32_t>({1, 1, 2}),
        });
  });
  auto buildVectors = makeBatches(5, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<float>({std::nullopt, 2, 3}),
            makeFlatVector<int32_t>({0, 2, 3}),
        });
  });

  std::vector<std::string> filters({"u1 < t1", "u1 + t1 = 0"});
  for (const std::string& filter : filters) {
    const auto referenceSql = fmt::format(
        "SELECT t.* FROM t WHERE t0 NOT IN (SELECT u0 FROM u WHERE {})",
        filter);

    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .config(core::QueryConfig::kSimdHashTableEnabled, "true")
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(testBuildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinFilter(filter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(referenceSql)
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, nullAwareAntiJoinWithFilterOnNullableColumn) {
  const std::string referenceSql =
      "SELECT t.* FROM t WHERE t0 NOT IN (SELECT u0 FROM u WHERE t1 <> u1)";
  const std::string joinFilter = "t1 <> u1";
  {
    SCOPED_TRACE("null filter column");
    auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"t0", "t1"},
          {
              makeFlatVector<int32_t>(200, [](auto row) { return row % 11; }),
              makeFlatVector<int32_t>(200, folly::identity, nullEvery(97)),
          });
    });
    auto buildVectors = makeBatches(3, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"u0", "u1"},
          {
              makeFlatVector<int32_t>(234, [](auto row) { return row % 5; }),
              makeFlatVector<int32_t>(234, folly::identity, nullEvery(91)),
          });
    });
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(buildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinFilter(joinFilter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(referenceSql)
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          // Verify spilling is not triggered in case of null-aware anti-join
          // with filter.
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
        })
        .run();
  }

  {
    SCOPED_TRACE("null filter and key column");
    auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"t0", "t1"},
          {
              makeFlatVector<int32_t>(
                  200, [](auto row) { return row % 11; }, nullEvery(23)),
              makeFlatVector<int32_t>(200, folly::identity, nullEvery(29)),
          });
    });
    auto buildVectors = makeBatches(3, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"u0", "u1"},
          {
              makeFlatVector<int32_t>(
                  234, [](auto row) { return row % 5; }, nullEvery(31)),
              makeFlatVector<int32_t>(234, folly::identity, nullEvery(37)),
          });
    });
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::move(buildVectors))
        .joinType(core::JoinType::kAnti)
        .nullAware(true)
        .joinFilter(joinFilter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(referenceSql)
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          // Verify spilling is not triggered in case of null-aware anti-join
          // with filter.
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, antiJoin) {
  auto probeVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 1, 2}),
            makeFlatVector<int32_t>({0, 1, 2}),
        });
  });
  auto buildVectors = makeBatches(4, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 2, 3}),
            makeFlatVector<int32_t>({0, 2, 3}),
        });
  });
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t0"})
      .probeVectors(std::vector<RowVectorPtr>(probeVectors))
      .buildKeys({"u0"})
      .buildVectors(std::vector<RowVectorPtr>(buildVectors))
      .joinType(core::JoinType::kAnti)
      .joinOutputLayout({"t0", "t1"})
      .referenceQuery(
          "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.u0 = t.t0)")
      .run();

  std::vector<std::string> filters({
      "u1 > t1",
      "u1 * t1 > 0",
      // This filter is true on rows without a match. It should not prevent
      // the row from being returned.
      "coalesce(u1, t1, 0::integer) is not null",
      // This filter throws if evaluated on rows without a match. The join
      // should not evaluate filter on those rows and therefore should not
      // fail.
      "t1 / coalesce(u1, 0::integer) is not null",
      // This filter triggers memory pool allocation at
      // HashBuild::setupFilterForAntiJoins, which should not be invoked in
      // operator's constructor.
      "contains(array[1, 2, NULL], 1)",
  });
  for (const std::string& filter : filters) {
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::vector<RowVectorPtr>(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::vector<RowVectorPtr>(buildVectors))
        .joinType(core::JoinType::kAnti)
        .joinFilter(filter)
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(fmt::format(
            "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.u0 = t.t0 AND {})",
            filter))
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, antiJoinWithFilterAndEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    auto probeVectors = makeBatches(4, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"t0", "t1"},
          {
              makeNullableFlatVector<int32_t>({std::nullopt, 1, 2}),
              makeFlatVector<int32_t>({0, 1, 2}),
          });
    });
    auto buildVectors = makeBatches(4, [&](int32_t /*unused*/) {
      return makeRowVector(
          {"u0", "u1"},
          {
              makeNullableFlatVector<int32_t>({3, 2, 3}),
              makeFlatVector<int32_t>({0, 2, 3}),
          });
    });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"t0"})
        .probeVectors(std::vector<RowVectorPtr>(probeVectors))
        .buildKeys({"u0"})
        .buildVectors(std::vector<RowVectorPtr>(buildVectors))
        .buildFilter("u0 < 0")
        .joinType(core::JoinType::kAnti)
        .joinFilter("u1 > t1")
        .joinOutputLayout({"t0", "t1"})
        .referenceQuery(
            "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u0 < 0 AND u.u0 = t.t0)")
        .checkSpillStats(false)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_EQ(statsPair.first.spilledRows, 0);
          ASSERT_EQ(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 0);
          ASSERT_EQ(statsPair.first.spilledFiles, 0);
          ASSERT_EQ(statsPair.second.spilledRows, 0);
          ASSERT_EQ(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 0);
          ASSERT_EQ(statsPair.second.spilledFiles, 0);
          verifyTaskSpilledRuntimeStats(*task, false);
          ASSERT_EQ(maxHashBuildSpillLevel(*task), -1);
        })
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, leftJoin) {
  // Left side keys are [0, 1, 2,..20].
  // Use 3-rd column as row number to allow for asserting the order of
  // results.
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        77, [](auto row) { return row % 21; }, nullEvery(13)),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        97,
                        [](auto row) { return (row + 3) % 21; },
                        nullEvery(13)),
                    makeFlatVector<int32_t>(97, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(
                        97, [](auto row) { return 97 + row; }),
                });
          }),
      true);

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                73, [](auto row) { return row % 5; }, nullEvery(7)),
            makeFlatVector<int32_t>(
                73, [](auto row) { return -111 + row * 2; }, nullEvery(7)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kLeft)
      .joinOutputLayout({"row_number", "c0", "c1", "u_c0"})
      .referenceQuery(
          "SELECT t.row_number, t.c0, t.c1, u.c0 FROM t LEFT JOIN u ON t.c0 = u.c0")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        int nullJoinBuildKeyCount = 0;
        int nullJoinProbeKeyCount = 0;
        int hashBuildCount = 0;

        for (auto& pipeline : task->taskStats().pipelineStats) {
          for (auto op : pipeline.operatorStats) {
            if (op.operatorType == "HashBuild") {
              nullJoinBuildKeyCount += op.numNullKeys;
              int64_t hashModeMetricCount = 0;
              for (const char* name :
                   {"hashtable.hashModeArray",
                    "hashtable.hashModeNormalizedKey",
                    "hashtable.hashModeHash"}) {
                const auto it = op.runtimeStats.find(name);
                if (it == op.runtimeStats.end()) {
                  continue;
                }
                const auto& metric = it->second;
                EXPECT_EQ(metric.sum, metric.count);
                hashModeMetricCount += metric.count;
                EXPECT_EQ(metric.min, 1);
                EXPECT_EQ(metric.max, 1);
              }
              EXPECT_GT(hashModeMetricCount, 0);
              ++hashBuildCount;
            }
            if (op.operatorType == "HashProbe") {
              nullJoinProbeKeyCount += op.numNullKeys;
            }
          }
        }
        ASSERT_EQ(nullJoinBuildKeyCount, 33 * GetParam().numDrivers);
        ASSERT_EQ(nullJoinProbeKeyCount, 34 * GetParam().numDrivers);
        ASSERT_EQ(hashBuildCount, 1);
      })
      .run();
}

TEST_P(MultiThreadedHashJoinTest, nullStatsWithEmptyBuild) {
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(1, [&](int32_t /*unused*/) {
        return makeRowVector(
            {"c0", "c1", "row_number"},
            {
                makeFlatVector<int32_t>(
                    77, [](auto row) { return row % 21; }, nullEvery(13)),
                makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                makeFlatVector<int32_t>(77, [](auto row) { return row; }),
            });
      });

  // All null keys on build side.
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(1, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                1, [](auto row) { return row % 5; }, nullEvery(1)),
            makeFlatVector<int32_t>(
                1, [](auto row) { return -111 + row * 2; }, nullEvery(1)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kLeft)
      .joinOutputLayout({"row_number", "c0", "c1", "u_c0"})
      .referenceQuery(
          "SELECT t.row_number, t.c0, t.c1, u.c0 FROM t LEFT JOIN u ON t.c0 = u.c0")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        int nullJoinBuildKeyCount = 0;
        int nullJoinProbeKeyCount = 0;

        for (auto& pipeline : task->taskStats().pipelineStats) {
          for (auto op : pipeline.operatorStats) {
            if (op.operatorType == "HashBuild") {
              nullJoinBuildKeyCount += op.numNullKeys;
            }
            if (op.operatorType == "HashProbe") {
              nullJoinProbeKeyCount += op.numNullKeys;
            }
          }
        }
        // Due to inaccurate stats tracking in case of empty build side,
        // we will report 0 null keys on probe side.
        ASSERT_EQ(nullJoinProbeKeyCount, 0);
        ASSERT_EQ(nullJoinBuildKeyCount, 1 * GetParam().numDrivers);
      })
      .checkSpillStats(false)
      .run();
}

TEST_P(MultiThreadedHashJoinTest, leftJoinWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    // Left side keys are [0, 1, 2,..10].
    // Use 3-rd column as row number to allow for asserting the order of
    // results.
    std::vector<RowVectorPtr> probeVectors = mergeBatches(
        makeBatches(
            3,
            [&](int32_t /*unused*/) {
              return makeRowVector(
                  {"c0", "c1", "row_number"},
                  {
                      makeFlatVector<int32_t>(
                          77, [](auto row) { return row % 11; }, nullEvery(13)),
                      makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                      makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                  });
            }),
        makeBatches(
            2,
            [&](int32_t /*unused*/) {
              return makeRowVector(
                  {"c0", "c1", "row_number"},
                  {
                      makeFlatVector<int32_t>(
                          97,
                          [](auto row) { return (row + 3) % 11; },
                          nullEvery(13)),
                      makeFlatVector<int32_t>(97, [](auto row) { return row; }),
                      makeFlatVector<int32_t>(
                          97, [](auto row) { return 97 + row; }),
                  });
            }),
        true);

    std::vector<RowVectorPtr> buildVectors =
        makeBatches(3, [&](int32_t /*unused*/) {
          return makeRowVector({
              makeFlatVector<int32_t>(
                  73, [](auto row) { return row % 5; }, nullEvery(7)),
              makeFlatVector<int32_t>(
                  73, [](auto row) { return -111 + row * 2; }, nullEvery(7)),
          });
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(buildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .buildFilter("c0 < 0")
        .joinType(core::JoinType::kLeft)
        .joinOutputLayout({"row_number", "c1"})
        .referenceQuery(
            "SELECT t.row_number, t.c1 FROM t LEFT JOIN (SELECT c0 FROM u WHERE c0 < 0) u ON t.c0 = u.c0")
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, leftJoinWithNoJoin) {
  // Left side keys are [0, 1, 2,..10].
  // Use 3-rd column as row number to allow for asserting the order of
  // results.
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        77, [](auto row) { return row % 11; }, nullEvery(13)),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        97,
                        [](auto row) { return (row + 3) % 11; },
                        nullEvery(13)),
                    makeFlatVector<int32_t>(97, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(
                        97, [](auto row) { return 97 + row; }),
                });
          }),
      true);

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                73, [](auto row) { return row % 5; }, nullEvery(7)),
            makeFlatVector<int32_t>(
                73, [](auto row) { return -111 + row * 2; }, nullEvery(7)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 - 123::INTEGER AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kLeft)
      .joinOutputLayout({"row_number", "c0", "u_c1"})
      .referenceQuery(
          "SELECT t.row_number, t.c0, u.c1 FROM t LEFT JOIN (SELECT c0 - 123::INTEGER AS u_c0, c1 FROM u) u ON t.c0 = u.u_c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, leftJoinWithAllMatch) {
  // Left side keys are [0, 1, 2,..10].
  // Use 3-rd column as row number to allow for asserting the order of
  // results.
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        77, [](auto row) { return row % 11; }, nullEvery(13)),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        97,
                        [](auto row) { return (row + 3) % 11; },
                        nullEvery(13)),
                    makeFlatVector<int32_t>(97, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(
                        97, [](auto row) { return 97 + row; }),
                });
          }),
      true);

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                73, [](auto row) { return row % 5; }, nullEvery(7)),
            makeFlatVector<int32_t>(
                73, [](auto row) { return -111 + row * 2; }, nullEvery(7)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .probeFilter("c0 < 5")
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kLeft)
      .joinOutputLayout({"row_number", "c0", "c1", "u_c1"})
      .referenceQuery(
          "SELECT t.row_number, t.c0, t.c1, u.c1 FROM (SELECT * FROM t WHERE c0 < 5) t LEFT JOIN u ON t.c0 = u.c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, leftJoinWithFilter) {
  // Left side keys are [0, 1, 2,..10].
  // Use 3-rd column as row number to allow for asserting the order of
  // results.
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        77, [](auto row) { return row % 11; }, nullEvery(13)),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(77, [](auto row) { return row; }),
                });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector(
                {"c0", "c1", "row_number"},
                {
                    makeFlatVector<int32_t>(
                        97,
                        [](auto row) { return (row + 3) % 11; },
                        nullEvery(13)),
                    makeFlatVector<int32_t>(97, [](auto row) { return row; }),
                    makeFlatVector<int32_t>(
                        97, [](auto row) { return 97 + row; }),
                });
          }),
      true);

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                73, [](auto row) { return row % 5; }, nullEvery(7)),
            makeFlatVector<int32_t>(
                73, [](auto row) { return -111 + row * 2; }, nullEvery(7)),
        });
      });

  // Additional filter.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kLeft)
        .joinFilter("(c1 + u_c1) % 2 = 1")
        .joinOutputLayout({"row_number", "c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.row_number, t.c0, t.c1, u.c1 FROM t LEFT JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 1")
        .run();
  }

  // No rows pass the additional filter.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kLeft)
        .joinFilter("(c1 + u_c1) % 2  = 3")
        .joinOutputLayout({"row_number", "c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.row_number, t.c0, t.c1, u.c1 FROM t LEFT JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 3")
        .run();
  }
}

/// Tests left join with a filter that may evaluate to true, false or null.
/// Makes sure that null filter results are handled correctly, e.g. as if the
/// filter returned false.
TEST_P(MultiThreadedHashJoinTest, leftJoinWithNullableFilter) {
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          5,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>({1, 2, 3, 4, 5}),
                makeNullableFlatVector<int32_t>(
                    {10, std::nullopt, 30, std::nullopt, 50}),
            });
          }),
      makeBatches(
          5,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>({1, 2, 3, 4, 5}),
                makeNullableFlatVector<int32_t>(
                    {std::nullopt, 20, 30, std::nullopt, 50}),
            });
          }),
      true);

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector({makeFlatVector<int32_t>({1, 2, 10, 30, 40})});
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0"})
      .joinType(core::JoinType::kLeft)
      .joinFilter("c1 + u_c0 > 0")
      .joinOutputLayout({"c0", "c1", "u_c0"})
      .referenceQuery(
          "SELECT * FROM t LEFT JOIN u ON (t.c0 = u.c0 AND t.c1 + u.c0 > 0)")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, rightJoin) {
  // Left side keys are [0, 1, 2,..20].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137, [](auto row) { return row % 21; }, nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    234,
                    [](auto row) { return (row + 3) % 21; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(234, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kRight)
      .joinOutputLayout({"c0", "c1", "u_c1"})
      .referenceQuery(
          "SELECT t.c0, t.c1, u.c1 FROM t RIGHT JOIN u ON t.c0 = u.c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, rightJoinWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    // Left side keys are [0, 1, 2,..10].
    std::vector<RowVectorPtr> probeVectors = mergeBatches(
        makeBatches(
            3,
            [&](int32_t /*unused*/) {
              return makeRowVector({
                  makeFlatVector<int32_t>(
                      137, [](auto row) { return row % 11; }, nullEvery(13)),
                  makeFlatVector<int32_t>(137, [](auto row) { return row; }),
              });
            }),
        makeBatches(
            3,
            [&](int32_t /*unused*/) {
              return makeRowVector({
                  makeFlatVector<int32_t>(
                      234,
                      [](auto row) { return (row + 3) % 11; },
                      nullEvery(13)),
                  makeFlatVector<int32_t>(234, [](auto row) { return row; }),
              });
            }),
        true);

    // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
    std::vector<RowVectorPtr> buildVectors =
        makeBatches(3, [&](int32_t /*unused*/) {
          return makeRowVector({
              makeFlatVector<int32_t>(
                  123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
              makeFlatVector<int32_t>(
                  123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
          });
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(buildVectors))
        .buildFilter("c0 > 100")
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kRight)
        .joinOutputLayout({"c1"})
        .referenceQuery("SELECT null LIMIT 0")
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, rightJoinWithAllMatch) {
  // Left side keys are [0, 1, 2,..20].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137, [](auto row) { return row % 21; }, nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    234,
                    [](auto row) { return (row + 3) % 21; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(234, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildFilter("c0 >= 0")
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kRight)
      .joinOutputLayout({"c0", "c1", "u_c1"})
      .referenceQuery(
          "SELECT t.c0, t.c1, u.c1 FROM t RIGHT JOIN (SELECT * FROM u WHERE c0 >= 0) u ON t.c0 = u.c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, rightJoinWithFilter) {
  // Left side keys are [0, 1, 2,..20].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137, [](auto row) { return row % 21; }, nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    234,
                    [](auto row) { return (row + 3) % 21; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(234, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  // Filter with passed rows.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kRight)
        .joinFilter("(c1 + u_c1) % 2 = 1")
        .joinOutputLayout({"c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.c0, t.c1, u.c1 FROM t RIGHT JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 1")
        .run();
  }

  // Filter without passed rows.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kRight)
        .joinFilter("(c1 + u_c1) % 2 = 3")
        .joinOutputLayout({"c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.c0, t.c1, u.c1 FROM t RIGHT JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 3")
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, fullJoin) {
  // Left side keys are [0, 1, 2,..20].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    213, [](auto row) { return row % 21; }, nullEvery(13)),
                makeFlatVector<int32_t>(213, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137,
                    [](auto row) { return (row + 3) % 21; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1,
  // 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kFull)
      .joinOutputLayout({"c0", "c1", "u_c1"})
      .referenceQuery(
          "SELECT t.c0, t.c1, u.c1 FROM t FULL OUTER JOIN u ON t.c0 = u.c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, fullJoinWithEmptyBuild) {
  const std::vector<bool> finishOnEmptys = {false, true};
  for (bool finishOnEmpty : finishOnEmptys) {
    SCOPED_TRACE(fmt::format("finishOnEmpty: {}", finishOnEmpty));

    // Left side keys are [0, 1, 2,..10].
    std::vector<RowVectorPtr> probeVectors = mergeBatches(
        makeBatches(
            3,
            [&](int32_t /*unused*/) {
              return makeRowVector({
                  makeFlatVector<int32_t>(
                      213, [](auto row) { return row % 11; }, nullEvery(13)),
                  makeFlatVector<int32_t>(213, [](auto row) { return row; }),
              });
            }),
        makeBatches(
            2,
            [&](int32_t /*unused*/) {
              return makeRowVector({
                  makeFlatVector<int32_t>(
                      137,
                      [](auto row) { return (row + 3) % 11; },
                      nullEvery(13)),
                  makeFlatVector<int32_t>(137, [](auto row) { return row; }),
              });
            }),
        true);

    // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
    std::vector<RowVectorPtr> buildVectors =
        makeBatches(3, [&](int32_t /*unused*/) {
          return makeRowVector({
              makeFlatVector<int32_t>(
                  123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
              makeFlatVector<int32_t>(
                  123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
          });
        });

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .hashProbeFinishEarlyOnEmptyBuild(finishOnEmpty)
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(probeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(buildVectors))
        .buildFilter("c0 > 100")
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kFull)
        .joinOutputLayout({"c1"})
        .referenceQuery(
            "SELECT t.c1 FROM t FULL OUTER JOIN (SELECT * FROM u WHERE c0 > 100) u ON t.c0 = u.c0")
        .checkSpillStats(false)
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, fullJoinWithNoMatch) {
  // Left side keys are [0, 1, 2,..10].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    213, [](auto row) { return row % 11; }, nullEvery(13)),
                makeFlatVector<int32_t>(213, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137,
                    [](auto row) { return (row + 3) % 11; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildFilter("c0 < 0")
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kFull)
      .joinOutputLayout({"c1"})
      .referenceQuery(
          "SELECT t.c1 FROM t FULL OUTER JOIN (SELECT * FROM u WHERE c0 < 0) u ON t.c0 = u.c0")
      .run();
}

TEST_F(HashJoinTest, fullJoinWithNoMatchRangePartition) {
  // Left side keys are [0, 1, 2,..10].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    213, [](auto row) { return row % 11; }, nullEvery(13)),
                makeFlatVector<int32_t>(213, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137,
                    [](auto row) { return (row + 3) % 11; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  std::vector<RowVectorPtr> probeVectors1 = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    213, [](auto row) { return row % 11; }, nullEvery(13)),
                makeFlatVector<int32_t>(213, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137,
                    [](auto row) { return (row + 3) % 11; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors1 =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors))
      .buildFilter("c0 < 0")
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kFull)
      .joinOutputLayout({"c1"})
      .referenceQuery(
          "SELECT t.c1 FROM t FULL OUTER JOIN (SELECT * FROM u WHERE c0 < 0) u ON t.c0 = u.c0")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .probeKeys({"c0"})
      .probeVectors(std::move(probeVectors1))
      .buildKeys({"u_c0"})
      .buildVectors(std::move(buildVectors1))
      .buildFilter("c0 < 0")
      .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
      .joinType(core::JoinType::kLeft)
      .joinOutputLayout({"c1"})
      .referenceQuery(
          "SELECT t.c1 FROM t LEFT OUTER JOIN (SELECT * FROM u WHERE c0 < 0) u ON t.c0 = u.c0")
      .run();
}

TEST_P(MultiThreadedHashJoinTest, fullJoinWithFilters) {
  // Left side keys are [0, 1, 2,..10].
  std::vector<RowVectorPtr> probeVectors = mergeBatches(
      makeBatches(
          3,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    213, [](auto row) { return row % 11; }, nullEvery(13)),
                makeFlatVector<int32_t>(213, [](auto row) { return row; }),
            });
          }),
      makeBatches(
          2,
          [&](int32_t /*unused*/) {
            return makeRowVector({
                makeFlatVector<int32_t>(
                    137,
                    [](auto row) { return (row + 3) % 11; },
                    nullEvery(13)),
                makeFlatVector<int32_t>(137, [](auto row) { return row; }),
            });
          }),
      true);

  // Right side keys are [-3, -2, -1, 0, 1, 2, 3].
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(3, [&](int32_t /*unused*/) {
        return makeRowVector({
            makeFlatVector<int32_t>(
                123, [](auto row) { return -3 + row % 7; }, nullEvery(11)),
            makeFlatVector<int32_t>(
                123, [](auto row) { return -111 + row * 2; }, nullEvery(13)),
        });
      });

  // Filter with passed rows.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kFull)
        .joinFilter("(c1 + u_c1) % 2 = 1")
        .joinOutputLayout({"c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.c0, t.c1, u.c1 FROM t FULL OUTER JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 1")
        .run();
  }

  // Filter without passed rows.
  {
    auto testProbeVectors = probeVectors;
    auto testBuildVectors = buildVectors;
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .probeKeys({"c0"})
        .probeVectors(std::move(testProbeVectors))
        .buildKeys({"u_c0"})
        .buildVectors(std::move(testBuildVectors))
        .buildProjections({"c0 AS u_c0", "c1 AS u_c1"})
        .joinType(core::JoinType::kFull)
        .joinFilter("(c1 + u_c1) % 2 = 3")
        .joinOutputLayout({"c0", "c1", "u_c1"})
        .referenceQuery(
            "SELECT t.c0, t.c1, u.c1 FROM t FULL OUTER JOIN u ON t.c0 = u.c0 AND (t.c1 + u.c1) % 2 = 3")
        .run();
  }
}

TEST_P(MultiThreadedHashJoinTest, noSpillLevelLimit) {
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .keyTypes({INTEGER()})
      .probeVectors(1600, 5)
      .buildVectors(1500, 5)
      .referenceQuery(
          "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t.t_k0 = u.u_k0")
      .maxSpillLevel(-1)
      .config(core::QueryConfig::kSpillStartPartitionBit, "48")
      .config(core::QueryConfig::kSpillNumPartitionBits, "3")
      .config(core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false")
      .checkSpillStats(false)
      .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
        if (!hasSpill) {
          return;
        }
        const auto spillLevel = maxHashBuildSpillLevel(*task);
        const auto stats = task->taskStats();
        for (const auto& pipeline : stats.pipelineStats) {
          for (const auto& op : pipeline.operatorStats) {
            if (op.operatorType == "HashBuild" && op.numDrivers > 1) {
              // Parallel builders use the fixed 3 bits per repartition level.
              ASSERT_EQ(spillLevel, 4);
              return;
            }
          }
        }
        // A serial build can also run with parallel probing. Its adaptive
        // repartitioning may consume the available hash bits in fewer levels.
        ASSERT_GT(spillLevel, 0);
        ASSERT_LE(spillLevel, 4);
      })
      .run();
}

// Verify that dynamic filter pushed down from null-aware right semi project
// join into table scan doesn't filter out nulls.
TEST_F(HashJoinTest, nullAwareRightSemiProjectOverScan) {
  auto probe = makeRowVector(
      {"t0"},
      {
          makeNullableFlatVector<int32_t>({1, std::nullopt, 2}),
      });

  auto build = makeRowVector(
      {"u0"},
      {
          makeNullableFlatVector<int32_t>({1, 2, 3, std::nullopt}),
      });

  std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
  writeToFile(probeFile->path, {probe});

  std::shared_ptr<TempFilePath> buildFile = TempFilePath::create();
  writeToFile(buildFile->path, {build});

  createDuckDbTable("t", {probe});
  createDuckDbTable("u", {build});

  core::PlanNodeId probeScanId;
  core::PlanNodeId buildScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .tableScan(asRowType(probe->type()))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(asRowType(build->type()))
                          .capturePlanNodeId(buildScanId)
                          .planNode(),
                      "",
                      {"u0", "match"},
                      core::JoinType::kRightSemiProject,
                      true /*nullAware*/)
                  .planNode();

  SplitInput splitInput = {
      {probeScanId, {exec::Split(makeHiveConnectorSplit(probeFile->path))}},
      {buildScanId, {exec::Split(makeHiveConnectorSplit(buildFile->path))}},
  };

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery("SELECT u0, u0 IN (SELECT t0 FROM t) FROM u")
      .run();
}

TEST_F(HashJoinTest, duplicateJoinKeys) {
  auto leftVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeNullableFlatVector<int64_t>(
            {1, 2, 2, 3, 3, std::nullopt, 4, 5, 5, 6, 7}),
        makeNullableFlatVector<int64_t>(
            {1, 2, 2, std::nullopt, 3, 3, 4, 5, 5, 6, 8}),
    });
  });

  auto rightVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeNullableFlatVector<int64_t>({1, 1, 3, 4, std::nullopt, 5, 7, 8}),
        makeNullableFlatVector<int64_t>({1, 1, 3, 4, 5, std::nullopt, 7, 8}),
    });
  });

  createDuckDbTable("t", leftVectors);
  createDuckDbTable("u", rightVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto assertPlan = [&](const std::vector<std::string>& leftProject,
                        const std::vector<std::string>& leftKeys,
                        const std::vector<std::string>& rightProject,
                        const std::vector<std::string>& rightKeys,
                        const std::vector<std::string>& outputLayout,
                        core::JoinType joinType,
                        const std::string& query) {
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(leftVectors)
                    .project(leftProject)
                    .hashJoin(
                        leftKeys,
                        rightKeys,
                        PlanBuilder(planNodeIdGenerator)
                            .values(rightVectors)
                            .project(rightProject)
                            .planNode(),
                        "",
                        outputLayout,
                        joinType)
                    .planNode();
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(plan)
        .referenceQuery(query)
        .run();
  };

  std::vector<std::pair<core::JoinType, std::string>> joins = {
      {core::JoinType::kInner, "INNER JOIN"},
      {core::JoinType::kLeft, "LEFT JOIN"},
      {core::JoinType::kRight, "RIGHT JOIN"},
      {core::JoinType::kFull, "FULL OUTER JOIN"}};

  for (const auto& [joinType, joinTypeSql] : joins) {
    // Duplicate keys on the build side.
    assertPlan(
        {"c0 AS t0", "c1 as t1"}, // leftProject
        {"t0", "t1"}, // leftKeys
        {"c0 AS u0"}, // rightProject
        {"u0", "u0"}, // rightKeys
        {"t0", "t1", "u0"}, // outputLayout
        joinType,
        "SELECT t.c0, t.c1, u.c0 FROM t " + joinTypeSql +
            " u ON t.c0 = u.c0 and t.c1 = u.c0");
  }

  for (const auto& [joinType, joinTypeSql] : joins) {
    // Duplicated keys on the probe side.
    assertPlan(
        {"c0 AS t0"}, // leftProject
        {"t0", "t0"}, // leftKeys
        {"c0 AS u0", "c1 AS u1"}, // rightProject
        {"u0", "u1"}, // rightKeys
        {"t0", "u0", "u1"}, // outputLayout
        joinType,
        "SELECT t.c0, u.c0, u.c1 FROM t " + joinTypeSql +
            " u ON t.c0 = u.c0 and t.c0 = u.c1");
  }
}

TEST_F(HashJoinTest, semiProject) {
  // Some keys have multiple rows: 2, 3, 5.
  auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeFlatVector<int64_t>({1, 2, 2, 3, 3, 3, 4, 5, 5, 6, 7}),
        makeFlatVector<int64_t>({10, 20, 21, 30, 31, 32, 40, 50, 51, 60, 70}),
    });
  });

  // Some keys are missing: 2, 6.
  // Some have multiple rows: 1, 5.
  // Some keys are not present on probe side: 8.
  auto buildVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeFlatVector<int64_t>({1, 1, 3, 4, 5, 5, 7, 8}),
        makeFlatVector<int64_t>({100, 101, 300, 400, 500, 501, 700, 800}),
    });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors)
                  .project({"c0 AS t0", "c1 AS t1"})
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors)
                          .project({"c0 AS u0", "c1 AS u1"})
                          .planNode(),
                      "",
                      {"t0", "t1", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0) FROM t")
      .run();

  // With extra filter.
  planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  plan = PlanBuilder(planNodeIdGenerator)
             .values(probeVectors)
             .project({"c0 AS t0", "c1 AS t1"})
             .hashJoin(
                 {"t0"},
                 {"u0"},
                 PlanBuilder(planNodeIdGenerator)
                     .values(buildVectors)
                     .project({"c0 AS u0", "c1 AS u1"})
                     .planNode(),
                 "t1 * 10 <> u1",
                 {"t0", "t1", "match"},
                 core::JoinType::kLeftSemiProject)
             .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0 AND t.c1 * 10 <> u.c1) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0 AND t.c1 * 10 <> u.c1) FROM t")
      .run();

  // Empty build side.
  planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  plan = PlanBuilder(planNodeIdGenerator)
             .values(probeVectors)
             .project({"c0 AS t0", "c1 AS t1"})
             .hashJoin(
                 {"t0"},
                 {"u0"},
                 PlanBuilder(planNodeIdGenerator)
                     .values(buildVectors)
                     .project({"c0 AS u0", "c1 AS u1"})
                     .filter("u0 < 0")
                     .planNode(),
                 "",
                 {"t0", "t1", "match"},
                 core::JoinType::kLeftSemiProject)
             .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE u.c0 < 0 AND t.c0 = u.c0) FROM t")
      // NOTE: there is no spilling in empty build test case as all the
      // build-side rows have been filtered out.
      .checkSpillStats(false)
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE u.c0 < 0 AND t.c0 = u.c0) FROM t")
      // NOTE: there is no spilling in empty build test case as all the
      // build-side rows have been filtered out.
      .checkSpillStats(false)
      .run();
}

TEST_F(HashJoinTest, semiProjectWithNullKeys) {
  // Some keys have multiple rows: 2, 3, 5.
  auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<int64_t>(
                {1, 2, 2, 3, 3, 3, 4, std::nullopt, 5, 5, 6, 7}),
            makeFlatVector<int64_t>(
                {10, 20, 21, 30, 31, 32, 40, -1, 50, 51, 60, 70}),
        });
  });

  // Some keys are missing: 2, 6.
  // Some have multiple rows: 1, 5.
  // Some keys are not present on probe side: 8.
  auto buildVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<int64_t>(
                {1, 1, 3, 4, std::nullopt, 5, 5, 7, 8}),
            makeFlatVector<int64_t>(
                {100, 101, 300, 400, -100, 500, 501, 700, 800}),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto makePlan = [&](bool nullAware,
                      const std::string& probeFilter = "",
                      const std::string& buildFilter = "") {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    return PlanBuilder(planNodeIdGenerator)
        .values(probeVectors)
        .optionalFilter(probeFilter)
        .hashJoin(
            {"t0"},
            {"u0"},
            PlanBuilder(planNodeIdGenerator)
                .values(buildVectors)
                .optionalFilter(buildFilter)
                .planNode(),
            "",
            {"t0", "t1", "match"},
            core::JoinType::kLeftSemiProject,
            nullAware)
        .planNode();
  };

  // Null join keys on both sides.
  auto plan = makePlan(false /*nullAware*/);

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0) FROM t")
      .run();

  plan = makePlan(true /*nullAware*/);

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery("SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery("SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t")
      .run();

  // Null join keys on build side-only.
  plan = makePlan(false /*nullAware*/, "t0 IS NOT NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0) FROM t WHERE t0 IS NOT NULL")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0) FROM t WHERE t0 IS NOT NULL")
      .run();

  plan = makePlan(true /*nullAware*/, "t0 IS NOT NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t WHERE t0 IS NOT NULL")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t WHERE t0 IS NOT NULL")
      .run();

  // Null join keys on probe side-only.
  plan = makePlan(false /*nullAware*/, "", "u0 IS NOT NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 IS NOT NULL) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 IS NOT NULL) FROM t")
      .run();

  plan = makePlan(true /*nullAware*/, "", "u0 IS NOT NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 IS NOT NULL) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 IS NOT NULL) FROM t")
      .run();

  // Empty build side.
  plan = makePlan(false /*nullAware*/, "", "u0 < 0");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(plan)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 < 0) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(flipJoinSides(plan))
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 < 0) FROM t")
      .run();

  plan = makePlan(true /*nullAware*/, "", "u0 < 0");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(plan)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 < 0) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(flipJoinSides(plan))
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 < 0) FROM t")
      .run();

  // Build side with all rows having null join keys.
  plan = makePlan(false /*nullAware*/, "", "u0 IS NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(plan)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 IS NULL) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(flipJoinSides(plan))
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE u0 = t0 AND u0 IS NULL) FROM t")
      .run();

  plan = makePlan(true /*nullAware*/, "", "u0 IS NULL");

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(plan)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 IS NULL) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, executor_.get())
      .planNode(flipJoinSides(plan))
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE u0 IS NULL) FROM t")
      .run();
}

TEST_F(HashJoinTest, semiProjectWithFilter) {
  auto probeVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<int32_t>({1, 2, 3, std::nullopt, 5}),
            makeFlatVector<int64_t>({10, 20, 30, 40, 50}),
        });
  });

  auto buildVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<int32_t>({1, 2, 3, std::nullopt}),
            makeFlatVector<int64_t>({11, 22, 33, 44}),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto makePlan = [&](bool nullAware, const std::string& filter) {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    return PlanBuilder(planNodeIdGenerator)
        .values(probeVectors)
        .hashJoin(
            {"t0"},
            {"u0"},
            PlanBuilder(planNodeIdGenerator).values(buildVectors).planNode(),
            filter,
            {"t0", "t1", "match"},
            core::JoinType::kLeftSemiProject,
            nullAware)
        .planNode();
  };

  std::vector<std::string> filters = {
      "t1 <> u1",
      "t1 < u1",
      "t1 > u1",
      "t1 is not null AND u1 is not null",
      "t1 is null OR u1 is null",
  };
  for (const auto& filter : filters) {
    auto plan = makePlan(true /*nullAware*/, filter);

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(plan)
        .referenceQuery(fmt::format(
            "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE {}) FROM t", filter))
        .injectSpill(false)
        .run();

    plan = makePlan(false /*nullAware*/, filter);

    // DuckDB Exists operator returns NULL when u0 or t0 is NULL. We exclude
    // these values.
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(plan)
        .referenceQuery(fmt::format(
            "SELECT t0, t1, EXISTS (SELECT * FROM u WHERE (u0 is not null OR t0 is not null) AND u0 = t0 AND {}) FROM t",
            filter))
        .injectSpill(false)
        .run();
  }
}

TEST_F(HashJoinTest, nullAwareRightSemiProjectWithFilterNotAllowed) {
  auto probe = makeRowVector(ROW({"t0", "t1"}, {INTEGER(), BIGINT()}), 10);
  auto build = makeRowVector(ROW({"u0", "u1"}, {INTEGER(), BIGINT()}), 10);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  BOLT_ASSERT_THROW(
      PlanBuilder(planNodeIdGenerator)
          .values({probe})
          .hashJoin(
              {"t0"},
              {"u0"},
              PlanBuilder(planNodeIdGenerator).values({build}).planNode(),
              "t1 > u1",
              {"u0", "u1", "match"},
              core::JoinType::kRightSemiProject,
              true /* nullAware */),
      "Null-aware right semi project join doesn't support extra filter");
}

TEST_F(HashJoinTest, nullAwareMultiKeyNotAllowed) {
  auto probe = makeRowVector(
      ROW({"t0", "t1", "t2"}, {INTEGER(), BIGINT(), VARCHAR()}), 10);
  auto build = makeRowVector(
      ROW({"u0", "u1", "u2"}, {INTEGER(), BIGINT(), VARCHAR()}), 10);

  // Null-aware left semi project join.
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  BOLT_ASSERT_THROW(
      PlanBuilder(planNodeIdGenerator)
          .values({probe})
          .hashJoin(
              {"t0", "t1"},
              {"u0", "u1"},
              PlanBuilder(planNodeIdGenerator).values({build}).planNode(),
              "",
              {"t0", "t1", "match"},
              core::JoinType::kLeftSemiProject,
              true /* nullAware */),
      "Null-aware joins allow only one join key");

  // Null-aware right semi project join.
  BOLT_ASSERT_THROW(
      PlanBuilder(planNodeIdGenerator)
          .values({probe})
          .hashJoin(
              {"t0", "t1"},
              {"u0", "u1"},
              PlanBuilder(planNodeIdGenerator).values({build}).planNode(),
              "",
              {"u0", "u1", "match"},
              core::JoinType::kRightSemiProject,
              true /* nullAware */),
      "Null-aware joins allow only one join key");

  // Null-aware anti join.
  BOLT_ASSERT_THROW(
      PlanBuilder(planNodeIdGenerator)
          .values({probe})
          .hashJoin(
              {"t0", "t1"},
              {"u0", "u1"},
              PlanBuilder(planNodeIdGenerator).values({build}).planNode(),
              "",
              {"t0", "t1"},
              core::JoinType::kAnti,
              true /* nullAware */),
      "Null-aware joins allow only one join key");
}

TEST_F(HashJoinTest, semiProjectOverLazyVectors) {
  auto probeVectors = makeBatches(1, [&](auto /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(1'000, [](auto row) { return row; }),
            makeFlatVector<int64_t>(1'000, [](auto row) { return row * 10; }),
        });
  });

  auto buildVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                1'000, [](auto row) { return -100 + (row / 5); }),
            makeFlatVector<int64_t>(
                1'000, [](auto row) { return -1000 + (row / 5) * 10; }),
        });
  });

  std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
  writeToFile(probeFile->path, probeVectors);

  std::shared_ptr<TempFilePath> buildFile = TempFilePath::create();
  writeToFile(buildFile->path, buildVectors);

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  core::PlanNodeId probeScanId;
  core::PlanNodeId buildScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .tableScan(asRowType(probeVectors[0]->type()))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(asRowType(buildVectors[0]->type()))
                          .capturePlanNodeId(buildScanId)
                          .planNode(),
                      "",
                      {"t0", "t1", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();

  SplitInput splitInput = {
      {probeScanId, {exec::Split(makeHiveConnectorSplit(probeFile->path))}},
      {buildScanId, {exec::Split(makeHiveConnectorSplit(buildFile->path))}},
  };

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery("SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery("SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t")
      .run();

  // With extra filter.
  planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  plan = PlanBuilder(planNodeIdGenerator)
             .tableScan(asRowType(probeVectors[0]->type()))
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"t0"},
                 {"u0"},
                 PlanBuilder(planNodeIdGenerator)
                     .tableScan(asRowType(buildVectors[0]->type()))
                     .capturePlanNodeId(buildScanId)
                     .planNode(),
                 "(t1 + u1) % 3 = 0",
                 {"t0", "t1", "match"},
                 core::JoinType::kLeftSemiProject)
             .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0) FROM t")
      .run();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(flipJoinSides(plan))
      .inputSplits(splitInput)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0) FROM t")
      .run();
}

BOLT_INSTANTIATE_TEST_SUITE_P(
    HashJoinTest,
    MultiThreadedHashJoinTest,
    testing::ValuesIn(MultiThreadedHashJoinTest::getTestParams()));

TEST_F(HashJoinTest, varcharInnerJoinTwoBatches) {
  const std::vector<RowVectorPtr> users = {
      makeRowVector(
          {"name", "info"},
          {makeFlatVector<std::string>(
               {"user_name_alice",
                "user_name_bob",
                "user_name_carol",
                "user_name_dave",
                "user_name_erin"}),
           makeFlatVector<std::string>(
               {"alice_profile_info",
                "bob_profile_info",
                "carol_profile_info",
                "dave_profile_info",
                "erin_profile_info"})}),
      makeRowVector(
          {"name", "info"},
          {makeFlatVector<std::string>(
               {"user_name_frank",
                "user_name_grace",
                "user_name_heidi",
                "user_name_ivan",
                "user_name_judy"}),
           makeFlatVector<std::string>(
               {"frank_profile_info",
                "grace_profile_info",
                "heidi_profile_info",
                "ivan_profile_info",
                "judy_profile_info"})})};
  const std::vector<RowVectorPtr> addresses = {
      makeRowVector(
          {"name", "addr"},
          {makeFlatVector<std::string>(
               {"user_name_carol",
                "user_name_alice",
                "user_name_erin",
                "missing_user_one",
                "user_name_bob"}),
           makeFlatVector<std::string>(
               {"carol_street_addr",
                "alice_street_addr",
                "erin_street_addr",
                "missing_one_addr",
                "bob_street_addr"})}),
      makeRowVector(
          {"name", "addr"},
          {makeFlatVector<std::string>(
               {"user_name_judy",
                "user_name_frank",
                "missing_user_two",
                "user_name_heidi",
                "user_name_grace"}),
           makeFlatVector<std::string>(
               {"judy_street_addr",
                "frank_street_addr",
                "missing_two_addr",
                "heidi_street_addr",
                "grace_street_addr"})})};

  createDuckDbTable("t", users);
  createDuckDbTable("u", addresses);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(users, true)
                  .hashJoin(
                      {"name"},
                      {"address_name"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(addresses, true)
                          .project({"name AS address_name", "addr"})
                          .planNode(),
                      "",
                      {"name", "info", "addr"},
                      core::JoinType::kInner)
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(plan)
      .checkSpillStats(false)
      .referenceQuery(
          "SELECT t.name, t.info, u.addr FROM t INNER JOIN u ON t.name = u.name")
      .run();
}

// TODO: try to parallelize the following test cases if possible.
TEST_F(HashJoinTest, memory) {
  // Measures memory allocation in a 1:n hash join followed by
  // projection and aggregation. We expect vectors to be mostly
  // reused, except for t_k0 + 1, which is a dictionary after the
  // join.
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(10, [&](int32_t /*unused*/) {
        return std::dynamic_pointer_cast<RowVector>(
            BatchMaker::createBatch(probeType_, 1000, *pool_));
      });

  // auto buildType = makeRowType(keyTypes, "u_");
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(10, [&](int32_t /*unused*/) {
        return std::dynamic_pointer_cast<RowVector>(
            BatchMaker::createBatch(buildType_, 1000, *pool_));
      });

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  CursorParameters params;
  params.planNode = PlanBuilder(planNodeIdGenerator)
                        .values(probeVectors, true)
                        .hashJoin(
                            {"t_k1"},
                            {"u_k1"},
                            PlanBuilder(planNodeIdGenerator)
                                .values(buildVectors, true)
                                .planNode(),
                            "",
                            concat(probeType_->names(), buildType_->names()))
                        .project({"t_k1 % 1000 AS k1", "u_k1 % 1000 AS k2"})
                        .singleAggregation({}, {"sum(k1)", "sum(k2)"})
                        .planNode();
  params.queryCtx = core::QueryCtx::create(driverExecutor_.get());
  auto [taskCursor, rows] = readCursor(params, [](Task*) {});
  EXPECT_GT(3'500, params.queryCtx->pool()->stats().numAllocs);
  EXPECT_GT(18'000'000, params.queryCtx->pool()->stats().cumulativeBytes);
}

TEST_F(HashJoinTest, lazyVectors) {
  // a dataset of multiple row groups with multiple columns. We create
  // different dictionary wrappings for different columns and load the
  // rows in scope at different times.
  auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector(
        {makeFlatVector<int32_t>(3'000, [](auto row) { return row; }),
         makeFlatVector<int64_t>(30'000, [](auto row) { return row % 23; }),
         makeFlatVector<int32_t>(30'000, [](auto row) { return row % 31; }),
         makeFlatVector<StringView>(30'000, [](auto row) {
           return StringView::makeInline(fmt::format("{}   string", row % 43));
         })});
  });

  std::vector<RowVectorPtr> buildVectors =
      makeBatches(4, [&](int32_t /*unused*/) {
        return makeRowVector(
            {makeFlatVector<int32_t>(1'000, [](auto row) { return row * 3; }),
             makeFlatVector<int64_t>(
                 10'000, [](auto row) { return row % 31; })});
      });

  std::vector<std::shared_ptr<TempFilePath>> tempFiles;

  for (const auto& probeVector : probeVectors) {
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->path, probeVector);
  }
  createDuckDbTable("t", probeVectors);

  for (const auto& buildVector : buildVectors) {
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->path, buildVector);
  }
  createDuckDbTable("u", buildVectors);

  auto makeInputSplits = [&](const core::PlanNodeId& probeScanId,
                             const core::PlanNodeId& buildScanId) {
    return [&] {
      std::vector<exec::Split> probeSplits;
      for (int i = 0; i < probeVectors.size(); ++i) {
        probeSplits.push_back(
            exec::Split(makeHiveConnectorSplit(tempFiles[i]->path)));
      }
      std::vector<exec::Split> buildSplits;
      for (int i = 0; i < buildVectors.size(); ++i) {
        buildSplits.push_back(exec::Split(
            makeHiveConnectorSplit(tempFiles[probeSplits.size() + i]->path)));
      }
      SplitInput splits;
      splits.emplace(probeScanId, probeSplits);
      splits.emplace(buildScanId, buildSplits);
      return splits;
    };
  };

  {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    core::PlanNodeId probeScanId;
    core::PlanNodeId buildScanId;
    auto op = PlanBuilder(planNodeIdGenerator)
                  .tableScan(ROW({"c0", "c1"}, {INTEGER(), BIGINT()}))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"c0"},
                      {"c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(ROW({"c0"}, {INTEGER()}))
                          .capturePlanNodeId(buildScanId)
                          .planNode(),
                      "",
                      {"c1"})
                  .project({"c1 + 1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId, buildScanId))
        .referenceQuery("SELECT t.c1 + 1 FROM t, u WHERE t.c0 = u.c0")
        .run();
  }

  {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    core::PlanNodeId probeScanId;
    core::PlanNodeId buildScanId;
    auto op = PlanBuilder(planNodeIdGenerator)
                  .tableScan(
                      ROW({"c0", "c1", "c2", "c3"},
                          {INTEGER(), BIGINT(), INTEGER(), VARCHAR()}))
                  .capturePlanNodeId(probeScanId)
                  .filter("c2 < 29")
                  .hashJoin(
                      {"c0"},
                      {"bc0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(ROW({"c0", "c1"}, {INTEGER(), BIGINT()}))
                          .capturePlanNodeId(buildScanId)
                          .project({"c0 as bc0", "c1 as bc1"})
                          .planNode(),
                      "(c1 + bc1) % 33 < 27",
                      {"c1", "bc1", "c3"})
                  .project({"c1 + 1", "bc1", "length(c3)"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId, buildScanId))
        .referenceQuery(
            "SELECT t.c1 + 1, U.c1, length(t.c3) FROM t, u WHERE t.c0 = u.c0 and t.c2 < 29 and (t.c1 + u.c1) % 33 < 27")
        .run();
  }

  {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    core::PlanNodeId probeScanId;
    core::PlanNodeId buildScanId;
    auto op = PlanBuilder(planNodeIdGenerator)
                  .tableScan(
                      ROW({"c0", "c1", "c2", "c3"},
                          {INTEGER(), BIGINT(), INTEGER(), VARCHAR()}))
                  .capturePlanNodeId(probeScanId)
                  .filter("c2 < 29")
                  .hashJoin(
                      {"c0"},
                      {"bc0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(ROW({"c0", "c1"}, {INTEGER(), BIGINT()}))
                          .capturePlanNodeId(buildScanId)
                          .project({"c0 as bc0", "c1 as bc1"})
                          .planNode(),
                      "(c1 + bc1) % 33 < 27",
                      {"c1", "bc1", "c3"},
                      core::JoinType::kLeft)
                  .filter("bc1 is null")
                  .project({"c1 + 1", "bc1", "length(c3)"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId, buildScanId))
        .referenceQuery(
            "SELECT t.c1 + 1, U.c1, length(t.c3) FROM t left join u on t.c0 = u.c0 and (t.c1 + u.c1) % 33 < 27 where t.c2 < 29 and u.c1 is null")
        .run();
  }
  {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    core::PlanNodeId probeScanId;
    core::PlanNodeId buildScanId;
    auto op = PlanBuilder(planNodeIdGenerator)
                  .tableScan(
                      ROW({"c0", "c1", "c2", "c3"},
                          {INTEGER(), BIGINT(), INTEGER(), VARCHAR()}))
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"c0"},
                      {"bc0"},
                      PlanBuilder(planNodeIdGenerator)
                          .tableScan(ROW({"c0", "c1"}, {INTEGER(), BIGINT()}))
                          .capturePlanNodeId(buildScanId)
                          .project({"c0 as bc0", "c1 as bc1"})
                          .planNode(),
                      "",
                      {"c1", "bc1", "c3"},
                      core::JoinType::kLeft)
                  .filter("bc1 is null")
                  .project({"c1 + 1", "bc1", "length(c3)"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId, buildScanId))
        .referenceQuery(
            "SELECT t.c1 + 1, U.c1, length(t.c3) FROM t left join u on t.c0 = u.c0 where u.c1 is null")
        .run();
  }
}

TEST_F(HashJoinTest, lazyVectorNotLoadedInFilter) {
  // Ensure that if lazy vectors are temporarily wrapped during a filter's
  // execution and remain unloaded, the temporary wrap is promptly
  // discarded. This precaution prevents the generation of the probe's output
  // from wrapping an unloaded vector while the temporary wrap is
  // still alive.
  // This is done by generating a sufficiently small batch to allow the lazy
  // vector to remain unloaded, as it doesn't need to be split between batches.
  // Then we use a filter that skips the execution of the expression containing
  // the lazy vector, thereby avoiding its loading.

  testLazyVectorsWithFilter(
      core::JoinType::kInner,
      "c1 >= 0 OR c2 > 0",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t, u WHERE t.c0 = u.c0");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterLeftJoin) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kLeft,
      "c1 > 0 AND c2 > 0",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t LEFT JOIN u ON t.c0 = u.c0 AND (c1 > 0 AND c2 > 0)");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterFullJoin) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kFull,
      "c1 > 0 AND c2 > 0",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t FULL OUTER JOIN u ON t.c0 = u.c0 AND (c1 > 0 AND c2 > 0)");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterLeftSemiProject) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kLeftSemiProject,
      "c1 > 0 AND c2 > 0",
      {"c1", "c2", "match"},
      "SELECT t.c1, t.c2, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0 AND (t.c1 > 0 AND t.c2 > 0)) FROM t");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterAntiJoin) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kAnti,
      "c1 > 0 AND c2 > 0",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE t.c0 = u.c0 AND (t.c1 > 0 AND t.c2 > 0))");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterInnerJoin) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kInner,
      "not (c1 < 15 and c2 >= 0)",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t, u WHERE t.c0 = u.c0 AND NOT (c1 < 15 AND c2 >= 0)");
}

TEST_F(HashJoinTest, lazyVectorPartiallyLoadedInFilterLeftSemiFilter) {
  // Test the case where a filter loads a subset of the rows that will be output
  // from a column on the probe side.

  testLazyVectorsWithFilter(
      core::JoinType::kLeftSemiFilter,
      "not (c1 < 15 and c2 >= 0)",
      {"c1", "c2"},
      "SELECT t.c1, t.c2 FROM t WHERE c0 IN (SELECT u.c0 FROM u WHERE t.c0 = u.c0 AND NOT (t.c1 < 15 AND t.c2 >= 0))");
}

TEST_F(HashJoinTest, dynamicFilters) {
  const int32_t numSplits = 10;
  const int32_t numRowsProbe = 333;
  const int32_t numRowsBuild = 100;

  std::vector<RowVectorPtr> probeVectors;
  probeVectors.reserve(numSplits);

  std::vector<std::shared_ptr<TempFilePath>> tempFiles;
  for (int32_t i = 0; i < numSplits; ++i) {
    auto rowVector = makeRowVector({
        makeFlatVector<int32_t>(
            numRowsProbe, [&](auto row) { return row - i * 10; }),
        makeFlatVector<int64_t>(numRowsProbe, [](auto row) { return row; }),
    });
    probeVectors.push_back(rowVector);
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->path, rowVector);
  }
  auto makeInputSplits = [&](const core::PlanNodeId& nodeId) {
    return [&] {
      std::vector<exec::Split> probeSplits;
      for (auto& file : tempFiles) {
        probeSplits.push_back(exec::Split(makeHiveConnectorSplit(file->path)));
      }
      SplitInput splits;
      splits.emplace(nodeId, probeSplits);
      return splits;
    };
  };

  // 100 key values in [35, 233] range.
  std::vector<RowVectorPtr> buildVectors;
  for (int i = 0; i < 5; ++i) {
    buildVectors.push_back(makeRowVector({
        makeFlatVector<int32_t>(
            numRowsBuild / 5,
            [i](auto row) { return 35 + 2 * (row + i * numRowsBuild / 5); }),
        makeFlatVector<int64_t>(numRowsBuild / 5, [](auto row) { return row; }),
    }));
  }
  std::vector<RowVectorPtr> keyOnlyBuildVectors;
  for (int i = 0; i < 5; ++i) {
    keyOnlyBuildVectors.push_back(
        makeRowVector({makeFlatVector<int32_t>(numRowsBuild / 5, [i](auto row) {
          return 35 + 2 * (row + i * numRowsBuild / 5);
        })}));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto probeType = ROW({"c0", "c1"}, {INTEGER(), BIGINT()});

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto buildSide = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(buildVectors)
                       .project({"c0 AS u_c0", "c1 AS u_c1"})
                       .planNode();
  auto keyOnlyBuildSide = PlanBuilder(planNodeIdGenerator, pool_.get())
                              .values(keyOnlyBuildVectors)
                              .project({"c0 AS u_c0"})
                              .planNode();

  // Basic push-down.
  {
    // Inner join.
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType)
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      buildSide,
                      "",
                      {"c0", "c1", "u_c1"},
                      core::JoinType::kInner)
                  .capturePlanNodeId(joinId)
                  .project({"c0", "c1 + 1", "c1 + u_c1"})
                  .planNode();
    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c0, t.c1 + 1, t.c1 + u.c1 FROM t, u WHERE t.c0 = u.c0")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            }
          })
          .run();
    }

    // Left semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType)
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"c0", "c1"},
                 core::JoinType::kLeftSemiFilter)
             .project({"c0", "c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c0, t.c1 + 1 FROM t WHERE t.c0 IN (SELECT c0 FROM u)")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
              ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_GT(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            }
          })
          .run();
    }

    // Right semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType)
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"u_c0", "u_c1"},
                 core::JoinType::kRightSemiFilter)
             .project({"u_c0", "u_c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT u.c0, u.c1 + 1 FROM u WHERE u.c0 IN (SELECT c0 FROM t)")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            }
          })
          .run();
    }

    // Right join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType)
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"c0", "c1", "u_c1"},
                 core::JoinType::kRight)
             .capturePlanNodeId(joinId)
             .project({"c0", "c1 + 1", "c1 + u_c1"})
             .planNode();
    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c0, t.c1 + 1, t.c1 + u.c1 FROM t RIGHT JOIN u ON t.c0 = u.c0")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            auto planStats = toPlanStats(task->taskStats());
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_EQ(
                  planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                  std::unordered_set<core::PlanNodeId>({joinId}));
            }
          })
          .run();
    }
  }

  // Basic push-down with column names projected out of the table scan
  // having different names than column names in the files.
  {
    auto scanOutputType = ROW({"a", "b"}, {INTEGER(), BIGINT()});
    ColumnHandleMap assignments;
    assignments["a"] = regularColumn("c0", INTEGER());
    assignments["b"] = regularColumn("c1", BIGINT());

    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .startTableScan()
                  .outputType(scanOutputType)
                  .assignments(assignments)
                  .endTableScan()
                  .capturePlanNodeId(probeScanId)
                  .hashJoin({"a"}, {"u_c0"}, buildSide, "", {"a", "b", "u_c1"})
                  .capturePlanNodeId(joinId)
                  .project({"a", "b + 1", "b + u_c1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery(
            "SELECT t.c0, t.c1 + 1, t.c1 + u.c1 FROM t, u WHERE t.c0 = u.c0")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
          auto planStats = toPlanStats(task->taskStats());
          if (hasSpill) {
            // Dynamic filtering should be disabled with spilling triggered.
            ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
          } else {
            ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_EQ(
                planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                std::unordered_set<core::PlanNodeId>({joinId}));
          }
        })
        .run();
  }

  // Push-down that requires merging filters.
  {
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType, {"c0 < 500::INTEGER"})
                  .capturePlanNodeId(probeScanId)
                  .hashJoin({"c0"}, {"u_c0"}, buildSide, "", {"c1", "u_c1"})
                  .capturePlanNodeId(joinId)
                  .project({"c1 + u_c1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery(
            "SELECT t.c1 + u.c1 FROM t, u WHERE t.c0 = u.c0 AND t.c0 < 500")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
          auto planStats = toPlanStats(task->taskStats());
          if (hasSpill) {
            // Dynamic filtering should be disabled with spilling triggered.
            ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
          } else {
            ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_EQ(
                planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                std::unordered_set<core::PlanNodeId>({joinId}));
          }
        })
        .run();
  }

  // Push-down that turns join into a no-op.
  {
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op =
        PlanBuilder(planNodeIdGenerator, pool_.get())
            .tableScan(probeType)
            .capturePlanNodeId(probeScanId)
            .hashJoin({"c0"}, {"u_c0"}, keyOnlyBuildSide, "", {"c0", "c1"})
            .capturePlanNodeId(joinId)
            .project({"c0", "c1 + 1"})
            .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery("SELECT t.c0, t.c1 + 1 FROM t, u WHERE t.c0 = u.c0")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
          auto planStats = toPlanStats(task->taskStats());
          if (hasSpill) {
            // Dynamic filtering should be disabled with spilling triggered.
            ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
          } else {
            ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(
                getReplacedWithFilterRows(task, 1).sum,
                numRowsBuild * numSplits);
            ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_EQ(
                planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                std::unordered_set<core::PlanNodeId>({joinId}));
          }
        })
        .run();
  }

  // Push-down that turns join into a no-op with output having a different
  // number of columns than the input.
  {
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType)
                  .capturePlanNodeId(probeScanId)
                  .hashJoin({"c0"}, {"u_c0"}, keyOnlyBuildSide, "", {"c0"})
                  .capturePlanNodeId(joinId)
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery("SELECT t.c0 FROM t JOIN u ON (t.c0 = u.c0)")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
          auto planStats = toPlanStats(task->taskStats());
          if (hasSpill) {
            // Dynamic filtering should be disabled with spilling triggered.
            ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
            ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
          } else {
            ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(
                getReplacedWithFilterRows(task, 1).sum,
                numRowsBuild * numSplits);
            ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_EQ(
                planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                std::unordered_set<core::PlanNodeId>({joinId}));
          }
        })
        .run();
  }

  // Push-down that requires merging filters and turns join into a no-op.
  {
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType, {"c0 < 500::INTEGER"})
                  .capturePlanNodeId(probeScanId)
                  .hashJoin({"c0"}, {"u_c0"}, keyOnlyBuildSide, "", {"c1"})
                  .capturePlanNodeId(joinId)
                  .project({"c1 + 1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery(
            "SELECT t.c1 + 1 FROM t, u WHERE t.c0 = u.c0 AND t.c0 < 500")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
          auto planStats = toPlanStats(task->taskStats());
          if (hasSpill) {
            // Dynamic filtering should be disabled with spilling triggered.
            ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
            ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
            ASSERT_EQ(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
          } else {
            ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
            ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
            ASSERT_GT(getReplacedWithFilterRows(task, 1).sum, 0);
            ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
            ASSERT_EQ(
                planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                std::unordered_set<core::PlanNodeId>({joinId}));
          }
        })
        .run();
  }

  // Push-down with highly selective filter in the scan.
  {
    // Inner join.
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op =
        PlanBuilder(planNodeIdGenerator, pool_.get())
            .tableScan(probeType, {"c0 < 200::INTEGER"})
            .capturePlanNodeId(probeScanId)
            .hashJoin(
                {"c0"}, {"u_c0"}, buildSide, "", {"c1"}, core::JoinType::kInner)
            .capturePlanNodeId(joinId)
            .project({"c1 + 1"})
            .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c1 + 1 FROM t, u WHERE t.c0 = u.c0 AND t.c0 < 200")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            auto planStats = toPlanStats(task->taskStats());
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_GT(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_EQ(
                  planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                  std::unordered_set<core::PlanNodeId>({joinId}));
            }
          })
          .run();
    }

    // Left semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType, {"c0 < 200::INTEGER"})
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"c1"},
                 core::JoinType::kLeftSemiFilter)
             .capturePlanNodeId(joinId)
             .capturePlanNodeId(joinId)
             .project({"c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c1 + 1 FROM t WHERE t.c0 IN (SELECT c0 FROM u) AND t.c0 < 200")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            auto planStats = toPlanStats(task->taskStats());
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_GT(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_EQ(
                  planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                  std::unordered_set<core::PlanNodeId>({joinId}));
            }
          })
          .run();
    }

    // Right semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType, {"c0 < 200::INTEGER"})
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"u_c1"},
                 core::JoinType::kRightSemiFilter)
             .capturePlanNodeId(joinId)
             .project({"u_c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT u.c1 + 1 FROM u WHERE u.c0 IN (SELECT c0 FROM t) AND u.c0 < 200")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            auto planStats = toPlanStats(task->taskStats());
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_EQ(
                  planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                  std::unordered_set<core::PlanNodeId>({joinId}));
            }
          })
          .run();
    }

    // Right join.
    op =
        PlanBuilder(planNodeIdGenerator, pool_.get())
            .tableScan(probeType, {"c0 < 200::INTEGER"})
            .capturePlanNodeId(probeScanId)
            .hashJoin(
                {"c0"}, {"u_c0"}, buildSide, "", {"c1"}, core::JoinType::kRight)
            .capturePlanNodeId(joinId)
            .project({"c1 + 1"})
            .planNode();

    {
      SCOPED_TRACE("Right join");
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c1 + 1 FROM (SELECT * FROM t WHERE t.c0 < 200) t RIGHT JOIN u ON t.c0 = u.c0")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            auto planStats = toPlanStats(task->taskStats());
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(getInputPositions(task, 1), numRowsProbe * numSplits);
              ASSERT_EQ(
                  planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
                  std::unordered_set<core::PlanNodeId>({joinId}));
            }
          })
          .run();
    }
  }

  // Disable filter push-down by using values in place of scan.
  {
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .values(probeVectors)
                  .hashJoin({"c0"}, {"u_c0"}, buildSide, "", {"c1"})
                  .capturePlanNodeId(joinId)
                  .project({"c1 + 1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .referenceQuery("SELECT t.c1 + 1 FROM t, u WHERE t.c0 = u.c0")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          auto planStats = toPlanStats(task->taskStats());
          ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
          ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
          ASSERT_EQ(numRowsProbe * numSplits, getInputPositions(task, 1));
        })
        .run();
  }

  // Disable filter push-down by using an expression as the join key on the
  // probe side.
  {
    core::PlanNodeId probeScanId;
    core::PlanNodeId joinId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType)
                  .capturePlanNodeId(probeScanId)
                  .project({"cast(c0 + 1 as integer) AS t_key", "c1"})
                  .hashJoin({"t_key"}, {"u_c0"}, buildSide, "", {"c1"})
                  .capturePlanNodeId(joinId)
                  .project({"c1 + 1"})
                  .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(std::move(op))
        .makeInputSplits(makeInputSplits(probeScanId))
        .referenceQuery("SELECT t.c1 + 1 FROM t, u WHERE (t.c0 + 1) = u.c0")
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          auto planStats = toPlanStats(task->taskStats());
          ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
          ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
          ASSERT_EQ(numRowsProbe * numSplits, getInputPositions(task, 1));
          ASSERT_TRUE(planStats.at(probeScanId).dynamicFilterStats.empty());
        })
        .run();
  }
}

TEST_F(HashJoinTest, dynamicFiltersStatsWithChainedJoins) {
  const int32_t numSplits = 10;
  const int32_t numProbeRows = 333;
  const int32_t numBuildRows = 100;

  std::vector<RowVectorPtr> probeVectors;
  probeVectors.reserve(numSplits);
  std::vector<std::shared_ptr<TempFilePath>> tempFiles;
  for (int32_t i = 0; i < numSplits; ++i) {
    auto rowVector = makeRowVector({
        makeFlatVector<int32_t>(
            numProbeRows, [&](auto row) { return row - i * 10; }),
        makeFlatVector<int64_t>(numProbeRows, [](auto row) { return row; }),
    });
    probeVectors.push_back(rowVector);
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->getPath(), rowVector);
  }
  auto makeInputSplits = [&](const core::PlanNodeId& nodeId) {
    return [&] {
      std::vector<exec::Split> probeSplits;
      for (auto& file : tempFiles) {
        probeSplits.push_back(
            exec::Split(makeHiveConnectorSplit(file->getPath())));
      }
      SplitInput splits;
      splits.emplace(nodeId, probeSplits);
      return splits;
    };
  };

  // 100 key values in [35, 233] range.
  std::vector<RowVectorPtr> buildVectors;
  for (int i = 0; i < 5; ++i) {
    buildVectors.push_back(makeRowVector({
        makeFlatVector<int32_t>(
            numBuildRows / 5,
            [i](auto row) { return 35 + 2 * (row + i * numBuildRows / 5); }),
        makeFlatVector<int64_t>(numBuildRows / 5, [](auto row) { return row; }),
    }));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto probeType = ROW({"c0", "c1"}, {INTEGER(), BIGINT()});

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto buildSide1 = PlanBuilder(planNodeIdGenerator, pool_.get())
                        .values(buildVectors)
                        .project({"c0 AS u_c0", "c1 AS u_c1"})
                        .planNode();
  auto buildSide2 = PlanBuilder(planNodeIdGenerator, pool_.get())
                        .values(buildVectors)
                        .project({"c0 AS u_c0", "c1 AS u_c1"})
                        .planNode();
  // Inner join pushdown.
  core::PlanNodeId probeScanId;
  core::PlanNodeId joinId1;
  core::PlanNodeId joinId2;
  auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                .tableScan(probeType)
                .capturePlanNodeId(probeScanId)
                .hashJoin(
                    {"c0"},
                    {"u_c0"},
                    buildSide1,
                    "",
                    {"c0", "c1"},
                    core::JoinType::kInner)
                .capturePlanNodeId(joinId1)
                .hashJoin(
                    {"c0"},
                    {"u_c0"},
                    buildSide2,
                    "",
                    {"c0", "c1", "u_c1"},
                    core::JoinType::kInner)
                .capturePlanNodeId(joinId2)
                .project({"c0", "c1 + 1", "c1 + u_c1"})
                .planNode();
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(op))
      .makeInputSplits(makeInputSplits(probeScanId))
      .injectSpill(false)
      .referenceQuery(
          "SELECT t.c0, t.c1 + 1, t.c1 + u.c1 FROM t, u WHERE t.c0 = u.c0")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        auto planStats = toPlanStats(task->taskStats());
        ASSERT_EQ(
            planStats.at(probeScanId).dynamicFilterStats.producerNodeIds,
            std::unordered_set<core::PlanNodeId>({joinId1, joinId2}));
      })
      .run();
}

TEST_F(HashJoinTest, dynamicFiltersWithSkippedSplits) {
  const int32_t numSplits = 20;
  const int32_t numNonSkippedSplits = 10;
  const int32_t numRowsProbe = 333;
  const int32_t numRowsBuild = 100;

  std::vector<RowVectorPtr> probeVectors;
  probeVectors.reserve(numSplits);

  std::vector<std::shared_ptr<TempFilePath>> tempFiles;
  // Each split has a column containing
  // the split number. This is used to filter out whole splits based
  // on metadata. We test how using metadata for dropping splits
  // interactts with dynamic filters. In specific, if the first split
  // is discarded based on metadata, the dynamic filters must not be
  // lost even if there is no actual reader for the split.
  for (int32_t i = 0; i < numSplits; ++i) {
    auto rowVector = makeRowVector({
        makeFlatVector<int32_t>(
            numRowsProbe, [&](auto row) { return row - i * 10; }),
        makeFlatVector<int64_t>(numRowsProbe, [](auto row) { return row; }),
        makeFlatVector<int64_t>(
            numRowsProbe, [&](auto /*row*/) { return i % 2 == 0 ? 0 : i; }),
    });
    probeVectors.push_back(rowVector);
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->path, rowVector);
  }

  auto makeInputSplits = [&](const core::PlanNodeId& nodeId) {
    return [&] {
      std::vector<exec::Split> probeSplits;
      for (auto& file : tempFiles) {
        probeSplits.push_back(exec::Split(makeHiveConnectorSplit(file->path)));
      }
      // We add splits that have no rows.
      auto makeEmpty = [&]() {
        return exec::Split(HiveConnectorSplitBuilder(tempFiles.back()->path)
                               .connectorId(kHiveConnectorId)
                               .fileFormat(dwio::common::FileFormat::DWRF)
                               .start(10000000)
                               .length(1)
                               .build());
      };
      std::vector<exec::Split> emptyFront = {makeEmpty(), makeEmpty()};
      std::vector<exec::Split> emptyMiddle = {makeEmpty(), makeEmpty()};
      probeSplits.insert(
          probeSplits.begin(), emptyFront.begin(), emptyFront.end());
      probeSplits.insert(
          probeSplits.begin() + 13, emptyMiddle.begin(), emptyMiddle.end());
      SplitInput splits;
      splits.emplace(nodeId, probeSplits);
      return splits;
    };
  };

  // 100 key values in [35, 233] range.
  std::vector<RowVectorPtr> buildVectors;
  for (int i = 0; i < 5; ++i) {
    buildVectors.push_back(makeRowVector({
        makeFlatVector<int32_t>(
            numRowsBuild / 5,
            [i](auto row) { return 35 + 2 * (row + i * numRowsBuild / 5); }),
        makeFlatVector<int64_t>(numRowsBuild / 5, [](auto row) { return row; }),
    }));
  }
  std::vector<RowVectorPtr> keyOnlyBuildVectors;
  for (int i = 0; i < 5; ++i) {
    keyOnlyBuildVectors.push_back(
        makeRowVector({makeFlatVector<int32_t>(numRowsBuild / 5, [i](auto row) {
          return 35 + 2 * (row + i * numRowsBuild / 5);
        })}));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto probeType = ROW({"c0", "c1", "c2"}, {INTEGER(), BIGINT(), BIGINT()});

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto buildSide = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(buildVectors)
                       .project({"c0 AS u_c0", "c1 AS u_c1"})
                       .planNode();
  auto keyOnlyBuildSide = PlanBuilder(planNodeIdGenerator, pool_.get())
                              .values(keyOnlyBuildVectors)
                              .project({"c0 AS u_c0"})
                              .planNode();

  // Basic push-down.
  {
    // Inner join.
    core::PlanNodeId probeScanId;
    auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .tableScan(probeType, {"c2 > 0"})
                  .capturePlanNodeId(probeScanId)
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      buildSide,
                      "",
                      {"c0", "c1", "u_c1"},
                      core::JoinType::kInner)
                  .project({"c0", "c1 + 1", "c1 + u_c1"})
                  .planNode();
    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .numDrivers(1)
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c0, t.c1 + 1, t.c1 + u.c1 FROM t, u WHERE t.c0 = u.c0 AND t.c2 > 0")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
              ASSERT_LT(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            }
          })
          .run();
    }

    // Left semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType, {"c2 > 0"})
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"c0", "c1"},
                 core::JoinType::kLeftSemiFilter)
             .project({"c0", "c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .numDrivers(1)
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT t.c0, t.c1 + 1 FROM t WHERE t.c0 IN (SELECT c0 FROM u) AND t.c2 > 0")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(0, getReplacedWithFilterRows(task, 1).sum);
              ASSERT_EQ(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_GT(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            }
          })
          .run();
    }

    // Right semi join.
    op = PlanBuilder(planNodeIdGenerator, pool_.get())
             .tableScan(probeType, {"c2 > 0"})
             .capturePlanNodeId(probeScanId)
             .hashJoin(
                 {"c0"},
                 {"u_c0"},
                 buildSide,
                 "",
                 {"u_c0", "u_c1"},
                 core::JoinType::kRightSemiFilter)
             .project({"u_c0", "u_c1 + 1"})
             .planNode();

    {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .planNode(std::move(op))
          .numDrivers(1)
          .makeInputSplits(makeInputSplits(probeScanId))
          .referenceQuery(
              "SELECT u.c0, u.c1 + 1 FROM u WHERE u.c0 IN (SELECT c0 FROM t WHERE t.c2 > 0)")
          .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
            SCOPED_TRACE(fmt::format("hasSpill:{}", hasSpill));
            if (hasSpill) {
              // Dynamic filtering should be disabled with spilling triggered.
              ASSERT_EQ(0, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(0, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_EQ(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            } else {
              ASSERT_EQ(1, getFiltersProduced(task, 1).sum);
              ASSERT_EQ(1, getFiltersAccepted(task, 0).sum);
              ASSERT_EQ(getReplacedWithFilterRows(task, 1).sum, 0);
              ASSERT_LT(
                  getInputPositions(task, 1),
                  numRowsProbe * numNonSkippedSplits);
            }
          })
          .run();
    }
  }
}

TEST_F(HashJoinTest, dynamicFiltersAppliedToPreloadedSplits) {
  vector_size_t size = 1000;
  const int32_t numSplits = 5;

  std::vector<RowVectorPtr> probeVectors;
  probeVectors.reserve(numSplits);

  // Prepare probe side table.
  std::vector<std::shared_ptr<TempFilePath>> tempFiles;
  std::vector<exec::Split> probeSplits;
  for (int32_t i = 0; i < numSplits; ++i) {
    auto rowVector = makeRowVector(
        {"p0", "p1"},
        {
            makeFlatVector<int64_t>(
                size, [&](auto row) { return (row + 1) * (i + 1); }),
            makeFlatVector<int64_t>(size, [&](auto /*row*/) { return i; }),
        });
    probeVectors.push_back(rowVector);
    tempFiles.push_back(TempFilePath::create());
    writeToFile(tempFiles.back()->path, rowVector);
    auto split = HiveConnectorSplitBuilder(tempFiles.back()->path)
                     .connectorId(kHiveConnectorId)
                     .fileFormat(dwio::common::FileFormat::DWRF)
                     .partitionKey("p1", std::to_string(i))
                     .build();
    probeSplits.push_back(exec::Split(split));
  }

  auto outputType = ROW({"p0", "p1"}, {BIGINT(), BIGINT()});
  ColumnHandleMap assignments = {
      {"p0", regularColumn("p0", BIGINT())},
      {"p1", partitionKey("p1", BIGINT())}};
  createDuckDbTable("p", probeVectors);

  // Prepare build side table.
  std::vector<RowVectorPtr> buildVectors{
      makeRowVector({"b0"}, {makeFlatVector<int64_t>({0, numSplits})})};
  createDuckDbTable("b", buildVectors);

  // Executing the join with p1=b0, we expect a dynamic filter for p1 to prune
  // the entire file/split. There are total of five splits, and all except the
  // first one are expected to be pruned. The result 'preloadedSplits' > 1
  // confirms the successful push of dynamic filters to the preloading data
  // source.
  core::PlanNodeId probeScanId;
  core::PlanNodeId joinNodeId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto op =
      PlanBuilder(planNodeIdGenerator)
          .startTableScan()
          .outputType(outputType)
          .assignments(assignments)
          .endTableScan()
          .capturePlanNodeId(probeScanId)
          .hashJoin(
              {"p1"},
              {"b0"},
              PlanBuilder(planNodeIdGenerator).values(buildVectors).planNode(),
              "",
              {"p0"},
              core::JoinType::kInner)
          .capturePlanNodeId(joinNodeId)
          .project({"p0"})
          .planNode();
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(op))
      .config(core::QueryConfig::kMaxSplitPreloadPerDriver, "3")
      .injectSpill(false)
      .inputSplits({{probeScanId, probeSplits}})
      .referenceQuery("select p.p0 from p, b where b.b0 = p.p1")
      .checkSpillStats(false)
      .verifier([&](const std::shared_ptr<Task>& task, bool /*hasSpill*/) {
        auto planStats = toPlanStats(task->taskStats());
        auto getStatSum = [&](const core::PlanNodeId& id,
                              const std::string& name) {
          return planStats.at(id).customStats.at(name).sum;
        };
        ASSERT_EQ(1, getStatSum(joinNodeId, "dynamicFiltersProduced"));
        ASSERT_EQ(1, getStatSum(probeScanId, "dynamicFiltersAccepted"));
        ASSERT_EQ(4, getStatSum(probeScanId, "skippedSplits"));
        ASSERT_LT(1, getStatSum(probeScanId, "preloadSplits"));
      })
      .run();
}

TEST_F(HashJoinTest, dynamicFiltersPushDownThroughAgg) {
  const int32_t numRowsProbe = 300;
  const int32_t numRowsBuild = 100;

  // Create probe data
  std::vector<RowVectorPtr> probeVectors{makeRowVector({
      makeFlatVector<int32_t>(numRowsProbe, [&](auto row) { return row - 10; }),
      makeFlatVector<int64_t>(numRowsProbe, folly::identity),
  })};
  std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
  writeToFile(probeFile->getPath(), probeVectors);

  // Create build data
  std::vector<RowVectorPtr> buildVectors{makeRowVector(
      {"u0"}, {makeFlatVector<int32_t>(numRowsBuild, [&](auto row) {
        return 35 + 2 * (row + numRowsBuild / 5);
      })})};

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto probeType = ROW({"c0", "c1"}, {INTEGER(), BIGINT()});
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto buildSide =
      PlanBuilder(planNodeIdGenerator).values(buildVectors).planNode();

  // Inner join.
  core::PlanNodeId scanNodeId;
  core::PlanNodeId joinNodeId;
  core::PlanNodeId aggNodeId;
  auto op = PlanBuilder(planNodeIdGenerator, pool_.get())
                .tableScan(probeType)
                .capturePlanNodeId(scanNodeId)
                .partialAggregation({"c0"}, {"sum(c1)"})
                .capturePlanNodeId(aggNodeId)
                .hashJoin(
                    {"c0"},
                    {"u0"},
                    buildSide,
                    "",
                    {"c0", "a0"},
                    core::JoinType::kInner)
                .capturePlanNodeId(joinNodeId)
                .planNode();

  SplitInput splitInput = {
      {scanNodeId, {Split(makeHiveConnectorSplit(probeFile->getPath()))}}};
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(op))
      .inputSplits(splitInput)
      .injectSpill(false)
      .checkSpillStats(false)
      .referenceQuery("SELECT c0, sum(c1) FROM t, u WHERE c0 = u0 group by c0")
      .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
        auto planStats = toPlanStats(task->taskStats());
        auto dynamicFilterStats = planStats.at(scanNodeId).dynamicFilterStats;
        ASSERT_EQ(
            1, getFiltersProduced(task, getOperatorIndex(joinNodeId)).sum);
        ASSERT_EQ(
            1, getFiltersAccepted(task, getOperatorIndex(scanNodeId)).sum);
        ASSERT_LT(
            getInputPositions(task, getOperatorIndex(aggNodeId)), numRowsProbe);
        ASSERT_EQ(
            dynamicFilterStats.producerNodeIds,
            std::unordered_set({joinNodeId}));
      })
      .run();
}

TEST_F(HashJoinTest, noDynamicFiltersPushDownThroughRightJoin) {
  std::vector<RowVectorPtr> innerBuild = {makeRowVector(
      {"a"},
      {
          makeFlatVector<int64_t>(5, [](auto i) { return 2 * i; }),
      })};
  std::vector<RowVectorPtr> rightBuild = {makeRowVector(
      {"b"},
      {
          makeFlatVector<int64_t>(5, [](auto i) { return 1 + 2 * i; }),
      })};
  std::vector<RowVectorPtr> rightProbe = {makeRowVector(
      {"aa", "bb"},
      {
          makeFlatVector<int64_t>(10, folly::identity),
          makeFlatVector<int64_t>(10, folly::identity),
      })};
  auto file = TempFilePath::create();
  writeToFile(file->getPath(), rightProbe);
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  core::PlanNodeId scanNodeId;
  auto plan =
      PlanBuilder(planNodeIdGenerator)
          .tableScan(asRowType(rightProbe[0]->type()))
          .capturePlanNodeId(scanNodeId)
          .hashJoin(
              {"bb"},
              {"b"},
              PlanBuilder(planNodeIdGenerator).values(rightBuild).planNode(),
              "",
              {"aa", "b"},
              core::JoinType::kRight)
          .hashJoin(
              {"aa"},
              {"a"},
              PlanBuilder(planNodeIdGenerator).values(innerBuild).planNode(),
              "",
              {"aa"})
          .planNode();
  AssertQueryBuilder(plan)
      .split(scanNodeId, Split(makeHiveConnectorSplit(file->getPath())))
      .assertResults(
          BaseVector::create<RowVector>(innerBuild[0]->type(), 0, pool_.get()));
}

// Verify the size of the join output vectors when projecting build-side
// variable-width column.
TEST_F(HashJoinTest, memoryUsage) {
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(10, [&](int32_t /*unused*/) {
        return makeRowVector(
            {makeFlatVector<int32_t>(1'000, [](auto row) { return row % 5; })});
      });
  std::vector<RowVectorPtr> buildVectors =
      makeBatches(5, [&](int32_t /*unused*/) {
        return makeRowVector(
            {"u_c0", "u_c1"},
            {makeFlatVector<int32_t>({0, 1, 2}),
             makeFlatVector<std::string>({
                 std::string(40, 'a'),
                 std::string(50, 'b'),
                 std::string(30, 'c'),
             })});
      });
  core::PlanNodeId joinNodeId;

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors)
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values({buildVectors})
                          .planNode(),
                      "",
                      {"c0", "u_c1"})
                  .capturePlanNodeId(joinNodeId)
                  .singleAggregation({}, {"count(1)"})
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(plan))
      .referenceQuery("SELECT 30000")
      .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
        if (hasSpill) {
          return;
        }
        auto planStats = toPlanStats(task->taskStats());
        auto outputBytes = planStats.at(joinNodeId).outputBytes;
        ASSERT_LT(outputBytes, ((40 + 50 + 30) / 3 + 8) * 1000 * 10 * 5);
        // Verify number of memory allocations. Should not be too high if
        // hash join is able to reuse output vectors that contain
        // build-side data.
        ASSERT_GT(40, task->pool()->stats().numAllocs);
      })
      .run();
}

/// Test an edge case in producing small output batches where the logic to
/// calculate the set of probe-side rows to load lazy vectors for was
/// triggering a crash.
TEST_F(HashJoinTest, smallOutputBatchSize) {
  // Setup probe data with 50 non-null matching keys followed by 50 null
  // keys: 1, 2, 1, 2,...null, null.
  auto probeVectors = makeRowVector({
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
      makeFlatVector<int32_t>(100, [](auto row) { return row * 10; }),
  });

  // Setup build side to match non-null probe side keys.
  auto buildVectors = makeRowVector(
      {"u_c0", "u_c1"},
      {
          makeFlatVector<int32_t>({1, 2}),
          makeFlatVector<int32_t>({100, 200}),
      });

  createDuckDbTable("t", {probeVectors});
  createDuckDbTable("u", {buildVectors});

  // Plan hash inner join with a filter.
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values({probeVectors})
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values({buildVectors})
                          .planNode(),
                      "c1 < u_c1",
                      {"c0", "u_c1"})
                  .planNode();

  // Use small output batch size to trigger logic for calculating set of
  // probe-side rows to load lazy vectors for.
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(plan))
      .config(core::QueryConfig::kPreferredOutputBatchRows, std::to_string(10))
      .referenceQuery("SELECT c0, u_c1 FROM t, u WHERE c0 = u_c0 AND c1 < u_c1")
      .injectSpill(false)
      .run();
}

TEST_F(HashJoinTest, spillFileSize) {
  const std::vector<uint64_t> maxSpillFileSizes({0, 1, 1'000'000'000});
  for (const auto spillFileSize : maxSpillFileSizes) {
    SCOPED_TRACE(fmt::format("spillFileSize: {}", spillFileSize));
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .keyTypes({BIGINT()})
        .probeVectors(100, 3)
        .buildVectors(100, 3)
        .referenceQuery(
            "SELECT t_k0, t_data, u_k0, u_data FROM t, u WHERE t.t_k0 = u.u_k0")
        .config(core::QueryConfig::kSpillStartPartitionBit, "48")
        .config(core::QueryConfig::kSpillNumPartitionBits, "3")
        .config(
            core::QueryConfig::kMaxSpillFileSize, std::to_string(spillFileSize))
        .checkSpillStats(false)
        .maxSpillLevel(0)
        .verifier([&](const std::shared_ptr<Task>& task, bool hasSpill) {
          if (!hasSpill) {
            return;
          }
          const auto statsPair = taskSpilledStats(*task);
          const int32_t numPartitions = statsPair.first.spilledPartitions;
          ASSERT_EQ(statsPair.second.spilledPartitions, numPartitions);
          const auto fileSizes = numTaskSpillFiles(*task);
          if (spillFileSize != 1) {
            ASSERT_EQ(fileSizes.first, numPartitions);
          } else {
            ASSERT_GT(fileSizes.first, numPartitions);
          }
          verifyTaskSpilledRuntimeStats(*task, true);
        })
        .run();
  }
}

TEST_F(HashJoinTest, semiJoinAbandonBuildNoDupHashEarly) {
  auto probeVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeFlatVector<int64_t>({1, 2, 2, 3, 3, 3, 4, 5, 5, 6, 7}),
        makeFlatVector<int64_t>({10, 20, 21, 30, 31, 32, 40, 50, 51, 60, 70}),
    });
  });

  auto buildVectors = makeBatches(3, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeFlatVector<int64_t>({1, 1, 3, 4, 5, 5, 7, 8}),
        makeFlatVector<int64_t>({100, 101, 300, 400, 500, 501, 700, 800}),
    });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors)
                  .project({"c0 AS t0", "c1 AS t1"})
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors)
                          .project({"c0 AS u0", "c1 AS u1"})
                          .planNode(),
                      "",
                      {"t0", "t1", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinRows, "1")
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinPct, "10")
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0) FROM t")
      .run();
}

TEST_F(HashJoinTest, semiJoinDeduplicateInfinityLoopWhenInsert) {
  // According to the requirements of the VectorHasher::cardinality function
  // called in HashTable<ignoreNullKeys>::analyze(), the number of data rows
  // must be greater than 10k, so that the HashTable<ignoreNullKeys>::analyze()
  // function can return true.
  const int vectorSize = 110, batches = 1100;
  auto probeVectors = makeBatches(batches, [&](int32_t /*unused*/) {
    return makeRowVector({
        makeFlatVector<int64_t>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
        makeFlatVector<int64_t>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
    });
  });

  // According to the requirements of the VectorHasher::cardinality function
  // called in HashTable<ignoreNullKeys>::analyze(), the difference between the
  // max and min values ​​of the data must be greater than
  // VectorHasher::kMaxRange.
  auto buildVectors = makeBatches(batches, [&](int32_t batch) {
    if (batch < batches - 1) {
      return makeRowVector({
          makeFlatVector<int64_t>(
              vectorSize, [&](vector_size_t row) { return batch * 100 + row; }),
          makeFlatVector<int64_t>(
              vectorSize, [&](vector_size_t row) { return rand(); }),
      });
    } else {
      // Ensure `VectorHasher::max_ - VectorHasher::min_` greater than
      // VectorHasher::kMaxRange
      return makeRowVector({
          makeFlatVector<int64_t>(
              vectorSize,
              [&](vector_size_t row) {
                if (row % 2) {
                  return INT64_MAX;
                } else {
                  return INT64_MIN;
                }
              }),
          makeFlatVector<int64_t>(
              vectorSize, [&](vector_size_t row) { return rand(); }),
      });
    }
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors)
                  .project({"c0 AS t0", "c1 AS t1"})
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors)
                          .project({"c0 AS u0", "c1 AS u1"})
                          .planNode(),
                      "",
                      {"t0", "t1", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinRows, "10")
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinPct, "50")
      .numDrivers(1)
      .checkSpillStats(false)
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0) FROM t")
      .run();
}

TEST_F(HashJoinTest, semiJoinDeduplicateResetCapacity) {
  // The initial size of HashTable is 2048. After detecting the
  // kAbandonBuildNoDupHashMinRows row, it is found that the duplication rate is
  // lower than kAbandonBuildNoDupHashMinPct, so no more data is inserted into
  // HashTable (the capacity_ variable does not change afterwards). However,
  // data will continue to be added to RowContainer, causing numDistinct_ to be
  // greater than 2048, and eventually an error is reported in the
  // HashTable<ignoreNullKeys>::checkSize function.
  const int vectorSize = 10, batches = 210;
  auto probeVectors = makeBatches(batches, [&](int32_t /*unused*/) {
    return makeRowVector({
        // Join Key is double -> VectorHasher::typeKindSupportsValueIds will
        // return false -> HashMode is kHash
        makeFlatVector<double>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
        makeFlatVector<int64_t>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
    });
  });

  auto buildVectors = makeBatches(batches, [&](int32_t batch) {
    return makeRowVector({
        makeFlatVector<double>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
        makeFlatVector<int64_t>(
            vectorSize, [&](vector_size_t /*row*/) { return rand(); }),
    });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors)
                  .project({"c0 AS t0", "c1 AS t1"})
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors)
                          .project({"c0 AS u0", "c1 AS u1"})
                          .planNode(),
                      "",
                      {"t0", "t1", "match"},
                      core::JoinType::kLeftSemiProject)
                  .planNode();

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinRows, "10")
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinPct, "50")
      .numDrivers(1)
      .checkSpillStats(false)
      .planNode(plan)
      .referenceQuery(
          "SELECT t.c0, t.c1, EXISTS (SELECT * FROM u WHERE t.c0 = u.c0) FROM t")
      .run();
}

TEST_F(HashJoinTest, antiJoinAbandomBuildNoDupHashEarly) {
  auto probeVectors = makeBatches(64, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 1, 2, 3, 4, 5, 6}),
            makeFlatVector<int32_t>({0, 1, 2, 3, 4, 5, 6}),
        });
  });
  auto buildVectors = makeBatches(64, [&](int32_t /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeNullableFlatVector<int32_t>({std::nullopt, 2, 3, 4, 6, 7, 8}),
            makeFlatVector<int32_t>({0, 2, 3, 4, 6, 7, 8}),
        });
  });
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinRows, "1")
      .config(core::QueryConfig::kAbandonBuildNoDupHashMinPct, "10")
      // Leave enough hash bits for two levels of adaptive repartitioning.
      .config(core::QueryConfig::kSpillStartPartitionBit, "29")
      .numDrivers(numDrivers_)
      .hybridJoin(hybridJoin_)
      .probeKeys({"t0"})
      .probeVectors(std::vector<RowVectorPtr>(probeVectors))
      .buildKeys({"u0"})
      .buildVectors(std::vector<RowVectorPtr>(buildVectors))
      .joinType(core::JoinType::kAnti)
      .joinOutputLayout({"t0", "t1"})
      .referenceQuery(
          "SELECT t.* FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE u.u0 = t.t0)")
      .run();
}

TEST_F(HashJoinTest, adaptiveRepartitionBits) {
  for (const auto numBuildBatches : {2, 20}) {
    SCOPED_TRACE(numBuildBatches);
    // All rows land in one partition. Spilling after the first 100 rows
    // leaves either 200 or 2,000 rows to restore. Repartitioning should keep
    // the default 3 bits or increase to 5 bits, respectively.
    const auto buildBatch = makeRowVector(
        {"u0"}, {makeFlatVector<int64_t>(100, [](auto) { return 1; })});
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .probeKeys({"t0"})
        .probeVectors({makeRowVector({"t0"}, {makeFlatVector<int64_t>({1})})})
        .buildKeys({"u0"})
        .buildVectors(std::vector<RowVectorPtr>(numBuildBatches, buildBatch))
        .joinOutputLayout({"t0", "u0"})
        .referenceQuery("SELECT t0, u0 FROM t, u WHERE t0 = u0")
        .injectSpill(false)
        .spillMemoryThreshold(1)
        .maxSpillLevel(1)
        .config(core::QueryConfig::kSpillStartPartitionBit, "29")
        .config(core::QueryConfig::kSpillNumPartitionBits, "3")
        .config(core::QueryConfig::kSpillWriteBufferSize, "0")
        .config(core::QueryConfig::kRowBasedSpillMode, "disable")
        .config(core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false")
        .verifier([&](const std::shared_ptr<Task>& task, bool) {
          EXPECT_EQ(maxHashBuildSpillLevel(*task), 1);
          // Count the initial 8 partitions and the repartitioned set.
          EXPECT_EQ(
              taskSpilledStats(*task).first.spilledPartitions,
              8 + (numBuildBatches == 2 ? 8 : 32));
        })
        .run();
  }
}

TEST_F(HashJoinTest, spillPartitionBitsOverlap) {
  auto builder =
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .keyTypes({BIGINT(), BIGINT()})
          .probeVectors(2'000, 3)
          .buildVectors(2'000, 3)
          .referenceQuery(
              "SELECT t_k0, t_k1, t_data, u_k0, u_k1, u_data FROM t, u WHERE t_k0 = u_k0 and t_k1 = u_k1")
          .config(core::QueryConfig::kSpillStartPartitionBit, "8")
          .config(core::QueryConfig::kSpillNumPartitionBits, "1")
          .checkSpillStats(false)
          .maxSpillLevel(0);
  BOLT_ASSERT_THROW(builder.run(), "vs. 8");
}

// The test is to verify if the hash build reservation has been released on
// task error.
DEBUG_ONLY_TEST_F(HashJoinTest, buildReservationReleaseCheck) {
  std::vector<RowVectorPtr> probeVectors =
      makeBatches(1, [&](int32_t /*unused*/) {
        return std::dynamic_pointer_cast<RowVector>(
            BatchMaker::createBatch(probeType_, 1000, *pool_));
      });
  std::vector<RowVectorPtr> buildVectors = makeBatches(10, [&](int32_t index) {
    return std::dynamic_pointer_cast<RowVector>(
        BatchMaker::createBatch(buildType_, 5000 * (1 + index), *pool_));
  });

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  CursorParameters params;
  params.planNode = PlanBuilder(planNodeIdGenerator)
                        .values(probeVectors, true)
                        .hashJoin(
                            {"t_k1"},
                            {"u_k1"},
                            PlanBuilder(planNodeIdGenerator)
                                .values(buildVectors, true)
                                .planNode(),
                            "",
                            concat(probeType_->names(), buildType_->names()))
                        .planNode();
  params.queryCtx = core::QueryCtx::create(driverExecutor_.get());
  // NOTE: the spilling setup is to trigger memory reservation code path which
  // only gets executed when spilling is enabled. We don't care about if
  // spilling is really triggered in test or not.
  auto spillDirectory = exec::test::TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryCtx->testingOverrideConfigUnsafe(
      {{core::QueryConfig::kSpillEnabled, "true"},
       {core::QueryConfig::kMaxSpillLevel, "0"},
       {core::QueryConfig::kJoinSpillEnabled, "true"}});
  params.maxDrivers = 1;

  auto cursor = TaskCursor::create(params);
  auto* task = cursor->task().get();

  // Set up a testvalue to trigger task abort when hash build tries to reserve
  // memory.
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::common::memory::MemoryPoolImpl::maybeReserve",
      std::function<void(memory::MemoryPool*)>(
          [&](memory::MemoryPool* /*unused*/) { task->requestAbort(); }));
  auto runTask = [&]() {
    while (cursor->moveNext()) {
    }
  };
  BOLT_ASSERT_THROW(runTask(), "");
  ASSERT_TRUE(waitForTaskAborted(task, 5'000'000));
}

TEST_F(HashJoinTest, dynamicFilterOnPartitionKey) {
  vector_size_t size = 10;
  auto filePaths = makeFilePaths(1);
  auto rowVector = makeRowVector(
      {makeFlatVector<int64_t>(size, [&](auto row) { return row; })});
  createDuckDbTable("u", {rowVector});
  writeToFile(filePaths[0]->path, rowVector);
  std::vector<RowVectorPtr> buildVectors{
      makeRowVector({"c0"}, {makeFlatVector<int64_t>({0, 1, 2})})};
  createDuckDbTable("t", buildVectors);
  auto split = HiveConnectorSplitBuilder(filePaths[0]->path)
                   .connectorId(kHiveConnectorId)
                   .fileFormat(dwio::common::FileFormat::DWRF)
                   .partitionKey("k", "0")
                   .build();
  auto outputType = ROW({"n1_0", "n1_1"}, {BIGINT(), BIGINT()});
  ColumnHandleMap assignments = {
      {"n1_0", regularColumn("c0", BIGINT())},
      {"n1_1", partitionKey("k", BIGINT())}};

  core::PlanNodeId probeScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto op =
      PlanBuilder(planNodeIdGenerator)
          .startTableScan()
          .outputType(outputType)
          .assignments(assignments)
          .endTableScan()
          .capturePlanNodeId(probeScanId)
          .hashJoin(
              {"n1_1"},
              {"c0"},
              PlanBuilder(planNodeIdGenerator).values(buildVectors).planNode(),
              "",
              {"c0"},
              core::JoinType::kInner)
          .project({"c0"})
          .planNode();
  SplitInput splits = {{probeScanId, {exec::Split(split)}}};

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(op))
      .inputSplits(splits)
      .referenceQuery("select t.c0 from t, u where t.c0 = 0")
      .checkSpillStats(false)
      .run();
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimDuringInputProcessing) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  struct {
    // 0: trigger reclaim with some input processed.
    // 1: trigger reclaim after all the inputs processed.
    int triggerCondition;
    bool spillEnabled;
    bool expectedReclaimable;

    std::string debugString() const {
      return fmt::format(
          "triggerCondition {}, spillEnabled {}, expectedReclaimable {}",
          triggerCondition,
          spillEnabled,
          expectedReclaimable);
    }
  } testSettings[] = {
      {0, true, true}, {0, true, true}, {0, false, false}, {0, false, false}};
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());

    auto tempDirectory = exec::test::TempDirectoryPath::create();
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, false)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, false)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<int> numInputs{0};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
          ++numInputs;
          if (testData.triggerCondition == 0) {
            if (numInputs != 2) {
              return;
            }
          }
          if (testData.triggerCondition == 1) {
            if (numInputs != numBuildVectors) {
              return;
            }
          }
          ASSERT_EQ(op->canReclaim(), testData.expectedReclaimable);
          uint64_t reclaimableBytes{0};
          const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
          ASSERT_EQ(reclaimable, testData.expectedReclaimable);
          if (testData.expectedReclaimable) {
            ASSERT_GT(reclaimableBytes, 0);
          } else {
            ASSERT_EQ(reclaimableBytes, 0);
          }
          testWait.notify();
          driverWait.wait(driverWaitKey);
        })));

    std::thread taskThread([&]() {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .planNode(plan)
          .queryPool(std::move(queryPool))
          .injectSpill(false)
          .spillDirectory(testData.spillEnabled ? tempDirectory->path : "")
          .referenceQuery(
              "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
          .config(core::QueryConfig::kSpillStartPartitionBit, "29")
          .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
            const auto statsPair = taskSpilledStats(*task);
            if (testData.expectedReclaimable) {
              ASSERT_GT(statsPair.first.spilledBytes, 0);
              ASSERT_EQ(statsPair.first.spilledPartitions, 4);
              ASSERT_GT(statsPair.second.spilledBytes, 0);
              ASSERT_EQ(statsPair.second.spilledPartitions, 4);
              verifyTaskSpilledRuntimeStats(*task, true);
            } else {
              ASSERT_EQ(statsPair.first.spilledBytes, 0);
              ASSERT_EQ(statsPair.first.spilledPartitions, 0);
              ASSERT_EQ(statsPair.second.spilledBytes, 0);
              ASSERT_EQ(statsPair.second.spilledPartitions, 0);
              verifyTaskSpilledRuntimeStats(*task, false);
            }
          })
          .run();
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    auto taskPauseWait = task->requestPause();
    driverWait.notify();
    taskPauseWait.wait();

    uint64_t reclaimableBytes{0};
    const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
    ASSERT_EQ(op->canReclaim(), testData.expectedReclaimable);
    ASSERT_EQ(reclaimable, testData.expectedReclaimable);
    if (testData.expectedReclaimable) {
      ASSERT_GT(reclaimableBytes, 0);
    } else {
      ASSERT_EQ(reclaimableBytes, 0);
    }

    if (testData.expectedReclaimable) {
      reclaimAndRestoreCapacity(
          op,
          folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
          reclaimerStats_);
      ASSERT_GT(reclaimerStats_.reclaimExecTimeUs, 0);
      ASSERT_GT(reclaimerStats_.reclaimedBytes, 0);
      reclaimerStats_.reset();
      ASSERT_EQ(op->pool()->currentBytes(), 0);
    } else {
      BOLT_ASSERT_THROW(
          op->reclaim(
              folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
              reclaimerStats_),
          "");
    }

    Task::resume(task);
    task.reset();

    taskThread.join();
  }
  ASSERT_EQ(reclaimerStats_, memory::MemoryReclaimer::Stats{});
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimDuringReserve) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  const int32_t numBuildVectors = 3;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    const size_t size = i == 0 ? 1 : 1'000;
    VectorFuzzer fuzzer({.vectorSize = size}, pool());
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }

  const int32_t numProbeVectors = 3;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    VectorFuzzer fuzzer({.vectorSize = 1'000}, pool());
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto tempDirectory = exec::test::TempDirectoryPath::create();
  auto queryPool = memory::memoryManager()->addRootPool(
      "", kMaxBytes, memory::MemoryReclaimer::create());

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, false)
                  .hashJoin(
                      {"t_k1"},
                      {"u_k1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, false)
                          .planNode(),
                      "",
                      concat(probeType_->names(), buildType_->names()))
                  .planNode();

  folly::EventCount driverWait;
  std::atomic_bool driverWaitFlag{true};
  folly::EventCount testWait;
  std::atomic_bool testWaitFlag{true};

  Operator* op{nullptr};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::addInput",
      std::function<void(Operator*)>(([&](Operator* testOp) {
        if (testOp->operatorType() != "HashBuild") {
          return;
        }
        op = testOp;
      })));

  std::atomic<bool> injectOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::common::memory::MemoryPoolImpl::maybeReserve",
      std::function<void(memory::MemoryPoolImpl*)>(
          ([&](memory::MemoryPoolImpl* pool) {
            ASSERT_TRUE(op != nullptr);
            if (!isHashBuildMemoryPool(*pool)) {
              return;
            }
            ASSERT_TRUE(op->canReclaim());
            if (op->pool()->currentBytes() == 0) {
              // We skip trigger memory reclaim when the hash table is empty on
              // memory reservation.
              return;
            }
            if (!injectOnce.exchange(false)) {
              return;
            }
            uint64_t reclaimableBytes{0};
            const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
            ASSERT_TRUE(reclaimable);
            ASSERT_GT(reclaimableBytes, 0);
            auto* driver = op->testingOperatorCtx()->driver();
            SuspendedSection suspendedSection(driver);
            testWaitFlag = false;
            testWait.notifyAll();
            driverWait.await([&]() { return !driverWaitFlag.load(); });
          })));

  std::thread taskThread([&]() {
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .planNode(plan)
        .queryPool(std::move(queryPool))
        .injectSpill(false)
        .spillDirectory(tempDirectory->path)
        .referenceQuery(
            "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
        .config(core::QueryConfig::kSpillStartPartitionBit, "29")
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_GT(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 4);
          ASSERT_GT(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 4);
          verifyTaskSpilledRuntimeStats(*task, true);
        })
        .run();
  });

  testWait.await([&]() { return !testWaitFlag.load(); });
  ASSERT_TRUE(op != nullptr);
  auto task = op->testingOperatorCtx()->task();
  task->requestPause().wait();

  uint64_t reclaimableBytes{0};
  const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
  ASSERT_TRUE(op->canReclaim());
  ASSERT_TRUE(reclaimable);
  ASSERT_GT(reclaimableBytes, 0);

  reclaimAndRestoreCapacity(
      op,
      folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
      reclaimerStats_);
  ASSERT_GT(reclaimerStats_.reclaimedBytes, 0);
  ASSERT_GT(reclaimerStats_.reclaimExecTimeUs, 0);
  ASSERT_EQ(op->pool()->currentBytes(), 0);

  driverWaitFlag = false;
  driverWait.notifyAll();
  Task::resume(task);
  task.reset();

  taskThread.join();
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimDuringAllocation) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  const std::vector<bool> enableSpillings = {false, true};
  for (bool enableSpilling : enableSpillings) {
    SCOPED_TRACE(fmt::format("enableSpilling {}", enableSpilling));

    auto tempDirectory = exec::test::TempDirectoryPath::create();
    auto queryPool = memory::memoryManager()->addRootPool("", kMaxBytes);

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, false)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, false)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
        })));

    std::atomic<bool> injectOnce{true};
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::common::memory::MemoryPoolImpl::allocateNonContiguous",
        std::function<void(memory::MemoryPoolImpl*)>(
            ([&](memory::MemoryPoolImpl* pool) {
              ASSERT_TRUE(op != nullptr);
              const std::string re(".*HashBuild");
              if (!RE2::FullMatch(pool->name(), re)) {
                return;
              }
              if (!injectOnce.exchange(false)) {
                return;
              }
              ASSERT_EQ(op->canReclaim(), enableSpilling);
              uint64_t reclaimableBytes{0};
              const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
              ASSERT_EQ(reclaimable, enableSpilling);
              if (enableSpilling) {
                ASSERT_GE(reclaimableBytes, 0);
              } else {
                ASSERT_EQ(reclaimableBytes, 0);
              }
              auto* driver = op->testingOperatorCtx()->driver();
              SuspendedSection suspendedSection(driver);
              testWait.notify();
              driverWait.wait(driverWaitKey);
            })));

    std::thread taskThread([&]() {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .planNode(plan)
          .queryPool(std::move(queryPool))
          .injectSpill(false)
          .spillDirectory(enableSpilling ? tempDirectory->path : "")
          .referenceQuery(
              "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
          .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
            const auto statsPair = taskSpilledStats(*task);
            ASSERT_EQ(statsPair.first.spilledBytes, 0);
            ASSERT_EQ(statsPair.first.spilledPartitions, 0);
            ASSERT_EQ(statsPair.second.spilledBytes, 0);
            ASSERT_EQ(statsPair.second.spilledPartitions, 0);
            verifyTaskSpilledRuntimeStats(*task, false);
          })
          .run();
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    auto taskPauseWait = task->requestPause();
    taskPauseWait.wait();

    uint64_t reclaimableBytes{0};
    const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
    ASSERT_EQ(op->canReclaim(), enableSpilling);
    ASSERT_EQ(reclaimable, enableSpilling);
    if (enableSpilling) {
      ASSERT_GE(reclaimableBytes, 0);
    } else {
      ASSERT_EQ(reclaimableBytes, 0);
    }
    BOLT_ASSERT_THROW(
        op->reclaim(
            folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
            reclaimerStats_),
        "");

    driverWait.notify();
    Task::resume(task);
    task.reset();

    taskThread.join();
  }
  ASSERT_EQ(reclaimerStats_, memory::MemoryReclaimer::Stats{0});
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimDuringOutputProcessing) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  const std::vector<bool> enableSpillings = {false, true};
  for (bool enableSpilling : enableSpillings) {
    SCOPED_TRACE(fmt::format("enableSpilling {}", enableSpilling));
    auto tempDirectory = exec::test::TempDirectoryPath::create();
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, false)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, false)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<bool> injectOnce{true};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::noMoreInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
          if (!injectOnce.exchange(false)) {
            return;
          }
          ASSERT_EQ(op->canReclaim(), enableSpilling);
          uint64_t reclaimableBytes{0};
          const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
          ASSERT_EQ(reclaimable, enableSpilling);
          if (enableSpilling) {
            ASSERT_GT(reclaimableBytes, 0);
          } else {
            ASSERT_EQ(reclaimableBytes, 0);
          }
          testWait.notify();
          driverWait.wait(driverWaitKey);
        })));

    std::thread taskThread([&]() {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .hybridJoin(hybridJoin_)
          .planNode(plan)
          .queryPool(std::move(queryPool))
          .injectSpill(false)
          .spillDirectory(enableSpilling ? tempDirectory->path : "")
          .referenceQuery(
              "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
          .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
            const auto statsPair = taskSpilledStats(*task);
            ASSERT_EQ(statsPair.first.spilledBytes, 0);
            ASSERT_EQ(statsPair.first.spilledPartitions, 0);
            ASSERT_EQ(statsPair.second.spilledBytes, 0);
            ASSERT_EQ(statsPair.second.spilledPartitions, 0);
            verifyTaskSpilledRuntimeStats(*task, false);
          })
          .run();
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    auto taskPauseWait = task->requestPause();
    driverWait.notify();
    taskPauseWait.wait();

    uint64_t reclaimableBytes{0};
    const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
    ASSERT_EQ(op->canReclaim(), enableSpilling);
    ASSERT_EQ(reclaimable, enableSpilling);

    if (enableSpilling) {
      ASSERT_GT(reclaimableBytes, 0);
      const auto usedMemoryBytes = op->pool()->currentBytes();
      reclaimAndRestoreCapacity(
          op,
          folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
          reclaimerStats_);
      ASSERT_GT(reclaimerStats_.reclaimedBytes, 0);
      ASSERT_GT(reclaimerStats_.reclaimExecTimeUs, 0);
      // No reclaim as the operator has started output processing.
      ASSERT_EQ(usedMemoryBytes, op->pool()->currentBytes());
    } else {
      ASSERT_EQ(reclaimableBytes, 0);
      BOLT_ASSERT_THROW(
          op->reclaim(
              folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
              reclaimerStats_),
          "");
    }

    Task::resume(task);
    task.reset();

    taskThread.join();
  }
  ASSERT_EQ(reclaimerStats_.numNonReclaimableAttempts, 1);
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimDuringWaitForProbe) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto tempDirectory = exec::test::TempDirectoryPath::create();
  auto queryPool = memory::memoryManager()->addRootPool(
      "", kMaxBytes, memory::MemoryReclaimer::create());

  core::PlanNodeId probeScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, false)
                  .hashJoin(
                      {"t_k1"},
                      {"u_k1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, false)
                          .planNode(),
                      "",
                      concat(probeType_->names(), buildType_->names()))
                  .planNode();

  folly::EventCount driverWait;
  auto driverWaitKey = driverWait.prepareWait();
  folly::EventCount testWait;
  auto testWaitKey = testWait.prepareWait();

  Operator* op = nullptr;
  std::atomic<bool> injectSpillOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::addInput",
      std::function<void(Operator*)>(([&](Operator* testOp) {
        if (testOp->operatorType() != "HashBuild") {
          return;
        }
        op = testOp;
        if (!injectSpillOnce.exchange(false)) {
          return;
        }
        auto* driver = op->testingOperatorCtx()->driver();
        auto task = driver->task();
        SuspendedSection suspendedSection(driver);
        auto taskPauseWait = task->requestPause();
        taskPauseWait.wait();
        op->reclaim(0, reclaimerStats_);
        Task::resume(task);
      })));

  std::atomic<bool> injectOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::noMoreInput",
      std::function<void(Operator*)>(([&](Operator* testOp) {
        if (testOp->operatorType() != "HashProbe") {
          return;
        }
        ASSERT_TRUE(testOp->canReclaim());
        if (!injectOnce.exchange(false)) {
          return;
        }
        ASSERT_TRUE(op != nullptr);
        ASSERT_TRUE(op->canReclaim());
        uint64_t reclaimableBytes{0};
        const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
        ASSERT_TRUE(reclaimable);
        ASSERT_GT(reclaimableBytes, 0);
        testWait.notify();
        auto* driver = testOp->testingOperatorCtx()->driver();
        auto task = driver->task();
        SuspendedSection suspendedSection(driver);
        driverWait.wait(driverWaitKey);
      })));

  std::thread taskThread([&]() {
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .planNode(plan)
        .queryPool(std::move(queryPool))
        .injectSpill(false)
        .spillDirectory(tempDirectory->path)
        .referenceQuery(
            "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
        .config(core::QueryConfig::kSpillStartPartitionBit, "29")
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          const auto statsPair = taskSpilledStats(*task);
          ASSERT_GT(statsPair.first.spilledBytes, 0);
          ASSERT_EQ(statsPair.first.spilledPartitions, 4);
          ASSERT_GT(statsPair.second.spilledBytes, 0);
          ASSERT_EQ(statsPair.second.spilledPartitions, 4);
        })
        .run();
  });

  testWait.wait(testWaitKey);
  ASSERT_TRUE(op != nullptr);
  auto task = op->testingOperatorCtx()->task();
  auto taskPauseWait = task->requestPause();
  taskPauseWait.wait();

  uint64_t reclaimableBytes{0};
  const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
  ASSERT_TRUE(op->canReclaim());
  ASSERT_TRUE(reclaimable);
  ASSERT_GT(reclaimableBytes, 0);

  const auto usedMemoryBytes = op->pool()->currentBytes();
  reclaimerStats_.reset();
  reclaimAndRestoreCapacity(
      op,
      folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
      reclaimerStats_);
  ASSERT_GT(reclaimerStats_.reclaimedBytes, 0);
  ASSERT_GT(reclaimerStats_.reclaimExecTimeUs, 0);
  //  No reclaim as the build operator is not in building table state.
  ASSERT_EQ(usedMemoryBytes, op->pool()->currentBytes());

  driverWait.notify();
  Task::resume(task);
  task.reset();

  taskThread.join();
  ASSERT_EQ(reclaimerStats_.numNonReclaimableAttempts, 1);
}

DEBUG_ONLY_TEST_F(HashJoinTest, hashBuildAbortDuringOutputProcessing) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  struct {
    bool abortFromRootMemoryPool;
    int numDrivers;

    std::string debugString() const {
      return fmt::format(
          "abortFromRootMemoryPool {} numDrivers {}",
          abortFromRootMemoryPool,
          numDrivers);
    }
  } testSettings[] = {{true, 1}, {false, 1}, {true, 4}, {false, 4}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, true)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, true)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<bool> injectOnce{true};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::noMoreInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
          if (!injectOnce.exchange(false)) {
            return;
          }
          auto* driver = op->testingOperatorCtx()->driver();
          ASSERT_EQ(
              driver->task()->enterSuspended(driver->state()),
              StopReason::kNone);
          testWait.notify();
          driverWait.wait(driverWaitKey);
          ASSERT_EQ(
              driver->task()->leaveSuspended(driver->state()),
              StopReason::kAlreadyTerminated);
          BOLT_MEM_POOL_ABORTED("Memory pool aborted");
        })));

    std::thread taskThread([&]() {
      BOLT_ASSERT_THROW(
          HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
              .numDrivers(numDrivers_)
              .hybridJoin(hybridJoin_)
              .planNode(plan)
              .queryPool(std::move(queryPool))
              .injectSpill(false)
              .referenceQuery(
                  "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
              .run(),
          "");
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    testData.abortFromRootMemoryPool ? abortPool(queryPool.get())
                                     : abortPool(op->pool());
    ASSERT_TRUE(op->pool()->aborted());
    ASSERT_TRUE(queryPool->aborted());
    ASSERT_EQ(queryPool->currentBytes(), 0);
    driverWait.notify();
    taskThread.join();
    task.reset();
    waitForAllTasksToBeDeleted();
  }
}

DEBUG_ONLY_TEST_F(HashJoinTest, hashBuildAbortDuringInputgProcessing) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  struct {
    bool abortFromRootMemoryPool;
    int numDrivers;

    std::string debugString() const {
      return fmt::format(
          "abortFromRootMemoryPool {} numDrivers {}",
          abortFromRootMemoryPool,
          numDrivers);
    }
  } testSettings[] = {{true, 1}, {false, 1}, {true, 4}, {false, 4}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, true)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, true)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<int> numInputs{0};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
          ++numInputs;
          if (numInputs != 2) {
            return;
          }
          auto* driver = op->testingOperatorCtx()->driver();
          ASSERT_EQ(
              driver->task()->enterSuspended(driver->state()),
              StopReason::kNone);
          testWait.notify();
          driverWait.wait(driverWaitKey);
          ASSERT_EQ(
              driver->task()->leaveSuspended(driver->state()),
              StopReason::kAlreadyTerminated);
          BOLT_MEM_POOL_ABORTED("Memory pool aborted");
        })));

    std::thread taskThread([&]() {
      BOLT_ASSERT_THROW(
          HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
              .numDrivers(numDrivers_)
              .hybridJoin(hybridJoin_)
              .planNode(plan)
              .queryPool(std::move(queryPool))
              .injectSpill(false)
              .referenceQuery(
                  "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
              .run(),
          "");
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    testData.abortFromRootMemoryPool ? abortPool(queryPool.get())
                                     : abortPool(op->pool());
    ASSERT_TRUE(op->pool()->aborted());
    ASSERT_TRUE(queryPool->aborted());
    ASSERT_EQ(queryPool->currentBytes(), 0);
    driverWait.notify();
    taskThread.join();
    task.reset();
    waitForAllTasksToBeDeleted();
  }
}

DEBUG_ONLY_TEST_F(HashJoinTest, hashProbeAbortDuringInputProcessing) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  struct {
    bool abortFromRootMemoryPool;
    int numDrivers;

    std::string debugString() const {
      return fmt::format(
          "abortFromRootMemoryPool {} numDrivers {}",
          abortFromRootMemoryPool,
          numDrivers);
    }
  } testSettings[] = {{true, 1}, {false, 1}, {true, 4}, {false, 4}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, true)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, true)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()))
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<int> numInputs{0};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashProbe") {
            return;
          }
          op = testOp;
          ++numInputs;
          if (numInputs != 2) {
            return;
          }
          auto* driver = op->testingOperatorCtx()->driver();
          ASSERT_EQ(
              driver->task()->enterSuspended(driver->state()),
              StopReason::kNone);
          testWait.notify();
          driverWait.wait(driverWaitKey);
          ASSERT_EQ(
              driver->task()->leaveSuspended(driver->state()),
              StopReason::kAlreadyTerminated);
          BOLT_MEM_POOL_ABORTED("Memory pool aborted");
        })));

    std::thread taskThread([&]() {
      BOLT_ASSERT_THROW(
          HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
              .numDrivers(numDrivers_)
              .hybridJoin(hybridJoin_)
              .planNode(plan)
              .queryPool(std::move(queryPool))
              .injectSpill(false)
              .referenceQuery(
                  "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
              .run(),
          "");
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    testData.abortFromRootMemoryPool ? abortPool(queryPool.get())
                                     : abortPool(op->pool());
    ASSERT_TRUE(op->pool()->aborted());
    ASSERT_TRUE(queryPool->aborted());
    ASSERT_EQ(queryPool->currentBytes(), 0);
    driverWait.notify();
    taskThread.join();
    task.reset();
    waitForAllTasksToBeDeleted();
  }
}

TEST_F(HashJoinTest, leftJoinWithMissAtEndOfBatch) {
  // Tests some cases where the row at the end of an output batch fails the
  // filter.
  auto probeVectors = std::vector<RowVectorPtr>{makeRowVector(
      {"t_k1", "t_k2"},
      {makeFlatVector<int32_t>(20, [](auto row) { return 1 + row % 2; }),
       makeFlatVector<int32_t>(20, [](auto row) { return row; })})};
  auto buildVectors = std::vector<RowVectorPtr>{
      makeRowVector({"u_k1"}, {makeFlatVector<int32_t>({1, 2})})};
  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", {buildVectors});
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto test = [&](const std::string& filter) {
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, true)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, true)
                            .planNode(),
                        filter,
                        {"t_k1", "u_k1"},
                        core::JoinType::kLeft)
                    .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(plan)
        .injectSpill(false)
        .checkSpillStats(false)
        .spillMemoryThreshold(1)
        .maxSpillLevel(0)
        .numDrivers(1)
        .config(
            core::QueryConfig::kPreferredOutputBatchRows, std::to_string(10))
        .referenceQuery(fmt::format(
            "SELECT t_k1, u_k1 from t left join u on t_k1 = u_k1 and {}",
            filter))
        .run();
  };

  // Alternate rows pass this filter and last row of a batch fails.
  test("t_k1=1");

  // All rows fail this filter.
  test("t_k1=5");

  // All rows in the second batch pass this filter.
  test("t_k2 > 9");
}

TEST_F(HashJoinTest, leftJoinWithMissAtEndOfBatchMultipleBuildMatches) {
  // Tests some cases where the row at the end of an output batch fails the
  // filter and there are multiple matches with the build side..
  auto probeVectors = std::vector<RowVectorPtr>{makeRowVector(
      {"t_k1", "t_k2"},
      {makeFlatVector<int32_t>(10, [](auto row) { return 1 + row % 2; }),
       makeFlatVector<int32_t>(10, [](auto row) { return row; })})};
  auto buildVectors = std::vector<RowVectorPtr>{
      makeRowVector({"u_k1"}, {makeFlatVector<int32_t>({1, 2, 1, 2})})};
  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", {buildVectors});
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto test = [&](const std::string& filter) {
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, true)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, true)
                            .planNode(),
                        filter,
                        {"t_k1", "u_k1"},
                        core::JoinType::kLeft)
                    .planNode();

    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .planNode(plan)
        .injectSpill(false)
        .checkSpillStats(false)
        .spillMemoryThreshold(1)
        .maxSpillLevel(0)
        .numDrivers(1)
        .config(
            core::QueryConfig::kPreferredOutputBatchRows, std::to_string(10))
        .referenceQuery(fmt::format(
            "SELECT t_k1, u_k1 from t left join u on t_k1 = u_k1 and {}",
            filter))
        .run();
  };

  // In this case the rows with t_k2 = 4 appear at the end of the first batch,
  // meaning the last rows in that output batch are misses, and don't get added.
  // The rows with t_k2 = 8 appear in the second batch so only one row is
  // written, meaning there is space in the second output batch for the miss
  // with tk_2 = 4 to get written.
  test("t_k2 != 4 and t_k2 != 8");
}

DEBUG_ONLY_TEST_F(HashJoinTest, minSpillableMemoryReservation) {
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzInputRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzInputRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  core::PlanNodeId probeScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, false)
                  .hashJoin(
                      {"t_k1"},
                      {"u_k1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, false)
                          .planNode(),
                      "",
                      concat(probeType_->names(), buildType_->names()))
                  .planNode();

  for (int32_t minSpillableReservationPct : {5, 50, 100}) {
    SCOPED_TRACE(fmt::format(
        "minSpillableReservationPct: {}", minSpillableReservationPct));

    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::HashBuild::addInput",
        std::function<void(exec::HashBuild*)>(([&](exec::HashBuild* hashBuild) {
          memory::MemoryPool* pool = hashBuild->pool();
          const auto availableReservationBytes = pool->availableReservation();
          const auto currentUsedBytes = pool->currentBytes();
          // Verifies we always have min reservation after ensuring the
          // input.
          ASSERT_GE(
              availableReservationBytes,
              currentUsedBytes * minSpillableReservationPct / 100);
        })));

    auto tempDirectory = exec::test::TempDirectoryPath::create();
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .hybridJoin(hybridJoin_)
        .planNode(plan)
        .injectSpill(false)
        .spillDirectory(tempDirectory->path)
        .referenceQuery(
            "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
        .run();
  }
}

TEST_F(HashJoinTest, exceededMaxSpillLevel) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 10;
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t i = 0; i < numBuildVectors; ++i) {
    buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  core::PlanNodeId probeScanId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, false)
                  .hashJoin(
                      {"t_k1"},
                      {"u_k1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, false)
                          .planNode(),
                      "",
                      concat(probeType_->names(), buildType_->names()))
                  .planNode();

  auto tempDirectory = exec::test::TempDirectoryPath::create();
  const int exceededMaxSpillLevelCount =
      common::globalSpillStats().spillMaxLevelExceededCount;
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .planNode(plan)
      .injectSpill(false)
      // Always trigger spilling.
      .spillMemoryThreshold(1)
      .maxSpillLevel(0)
      .spillDirectory(tempDirectory->path)
      .referenceQuery(
          "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t, u WHERE t.t_k1 = u.u_k1")
      .config(core::QueryConfig::kSpillStartPartitionBit, "29")
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        auto joinStats = task->taskStats()
                             .pipelineStats.back()
                             .operatorStats.back()
                             .runtimeStats;
        // kSpillNumPartitionBits default value change from 2 to 3
        ASSERT_EQ(joinStats["exceededMaxSpillLevel"].sum, 8);
        ASSERT_EQ(joinStats["exceededMaxSpillLevel"].count, 8);
      })
      .run();
  ASSERT_EQ(
      common::globalSpillStats().spillMaxLevelExceededCount,
      exceededMaxSpillLevelCount + 8);
}

TEST_F(HashJoinTest, maxSpillBytes) {
  const auto rowType =
      ROW({"c0", "c1", "c2"}, {INTEGER(), INTEGER(), VARCHAR()});
  const auto probeVectors = createVectors(rowType, 1024, 10 << 20);
  const auto buildVectors = createVectors(rowType, 1024, 10 << 20);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, true)
                  .project({"c0", "c1", "c2"})
                  .hashJoin(
                      {"c0"},
                      {"u1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, true)
                          .project({"c0 AS u0", "c1 AS u1", "c2 AS u2"})
                          .planNode(),
                      "",
                      {"c0", "c1", "c2"},
                      core::JoinType::kInner)
                  .planNode();

  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto queryCtx = core::QueryCtx::create(executor_.get());

  struct {
    int32_t maxSpilledBytes;
    bool expectedExceedLimit;
    std::string debugString() const {
      return fmt::format("maxSpilledBytes {}", maxSpilledBytes);
    }
  } testSettings[] = {{1 << 30, false}, {16 << 20, true}, {0, false}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    try {
      AssertQueryBuilder(plan)
          .spillDirectory(spillDirectory->path)
          .queryCtx(queryCtx)
          .config(core::QueryConfig::kSpillEnabled, true)
          .config(core::QueryConfig::kJoinSpillEnabled, true)
          // Set a small capacity to trigger threshold based spilling
          .config(core::QueryConfig::kJoinSpillMemoryThreshold, 5 << 20)
          .config(core::QueryConfig::kMaxSpillBytes, testData.maxSpilledBytes)
          .config(core::QueryConfig::kRowBasedSpillMode, "disable")
          .copyResults(pool_.get());
      ASSERT_FALSE(testData.expectedExceedLimit);
    } catch (const BoltRuntimeError& e) {
      ASSERT_TRUE(testData.expectedExceedLimit);
      ASSERT_NE(
          e.message().find(
              "Query exceeded per-query local spill limit of 16.00MB"),
          std::string::npos);
      ASSERT_EQ(
          e.errorCode(), bytedance::bolt::error_code::kSpillLimitExceeded);
    }
  }
}

TEST_F(HashJoinTest, onlyHashBuildMaxSpillBytes) {
  const auto rowType =
      ROW({"c0", "c1", "c2"}, {INTEGER(), INTEGER(), VARCHAR()});
  const auto probeVectors = createVectors(rowType, 32, 128);
  const auto buildVectors = createVectors(rowType, 1024, 10 << 20);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(probeVectors, true)
                  .hashJoin(
                      {"c0"},
                      {"u1"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(buildVectors, true)
                          .project({"c0 AS u0", "c1 AS u1", "c2 AS u2"})
                          .planNode(),
                      "",
                      {"c0", "c1", "c2"},
                      core::JoinType::kInner)
                  .planNode();

  auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto queryCtx = core::QueryCtx::create(executor_.get());

  struct {
    int32_t maxSpilledBytes;
    bool expectedExceedLimit;
    std::string debugString() const {
      return fmt::format("maxSpilledBytes {}", maxSpilledBytes);
    }
  } testSettings[] = {{1 << 30, false}, {16 << 20, true}, {0, false}};

  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    try {
      AssertQueryBuilder(plan)
          .spillDirectory(spillDirectory->path)
          .queryCtx(queryCtx)
          .config(core::QueryConfig::kSpillEnabled, true)
          .config(core::QueryConfig::kJoinSpillEnabled, true)
          // Set a small capacity to trigger threshold based spilling
          .config(core::QueryConfig::kJoinSpillMemoryThreshold, 5 << 20)
          .config(core::QueryConfig::kMaxSpillBytes, testData.maxSpilledBytes)
          .config(core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false")
          .config(core::QueryConfig::kRowBasedSpillMode, "disable")
          .copyResults(pool_.get());
      ASSERT_FALSE(testData.expectedExceedLimit);
    } catch (const BoltRuntimeError& e) {
      ASSERT_TRUE(testData.expectedExceedLimit);
      ASSERT_NE(
          e.message().find(
              "Query exceeded per-query local spill limit of 16.00MB"),
          std::string::npos);
      ASSERT_EQ(
          e.errorCode(), bytedance::bolt::error_code::kSpillLimitExceeded);
    }
  }
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimFromJoinBuild) {
  std::vector<RowVectorPtr> vectors = createVectors(8, buildType_, fuzzerOpts_);
  createDuckDbTable(vectors);
  std::unique_ptr<memory::MemoryManager> memoryManager = createMemoryManager();
  std::vector<bool> sameQueries = {false, true};
  for (bool sameQuery : sameQueries) {
    SCOPED_TRACE(fmt::format("sameQuery {}", sameQuery));
    const auto spillDirectory = exec::test::TempDirectoryPath::create();
    std::shared_ptr<core::QueryCtx> fakeQueryCtx =
        newQueryCtx(memoryManager.get(), executor_.get(), kMemoryCapacity * 2);
    std::shared_ptr<core::QueryCtx> joinQueryCtx;
    if (sameQuery) {
      joinQueryCtx = fakeQueryCtx;
    } else {
      joinQueryCtx = newQueryCtx(
          memoryManager.get(), executor_.get(), kMemoryCapacity * 2);
    }

    folly::EventCount arbitrationWait;
    std::atomic_bool arbitrationWaitFlag{true};
    folly::EventCount taskPauseWait;
    std::atomic_bool taskPauseWaitFlag{true};

    std::atomic_int numInputs{0};
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* op) {
          if (op->operatorType() != "HashBuild") {
            return;
          }
          if (++numInputs != 5) {
            return;
          }
          arbitrationWaitFlag = false;
          arbitrationWait.notifyAll();

          // Wait for task pause to be triggered.
          taskPauseWait.await([&] { return !taskPauseWaitFlag.load(); });
        })));

    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Task::requestPauseLocked",
        std::function<void(Task*)>(([&](Task* /*unused*/) {
          taskPauseWaitFlag = false;
          taskPauseWait.notifyAll();
        })));

    std::unordered_map<std::string, std::string> config{
        {core::QueryConfig::kSpillEnabled, "true"},
        {core::QueryConfig::kJoinSpillEnabled, "true"},
        {core::QueryConfig::kSpillNumPartitionBits, "2"},
    };
    joinQueryCtx->testingOverrideConfigUnsafe(std::move(config));

    std::thread joinThread([&]() {
      auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      auto task =
          AssertQueryBuilder(duckDbQueryRunner_)
              .spillDirectory(spillDirectory->path)
              .queryCtx(joinQueryCtx)
              .plan(PlanBuilder(planNodeIdGenerator)
                        .values(vectors)
                        .project({"u_k1 AS t0", "u_k2 AS t1", "u_v1 AS t2"})
                        .hashJoin(
                            {"t0"},
                            {"u0"},
                            PlanBuilder(planNodeIdGenerator)
                                .values(vectors)
                                .project(
                                    {"u_k1 AS u0", "u_k2 AS u1", "u_v1 AS u2"})
                                .planNode(),
                            "",
                            {"t1"},
                            core::JoinType::kAnti)
                        .planNode())
              .assertResults(
                  "SELECT u_k2 FROM tmp WHERE u_k1 NOT IN (SELECT u_k1 FROM tmp)");
      auto stats = task->taskStats().pipelineStats;
      ASSERT_GT(stats[1].operatorStats[2].spilledBytes, 0);
    });

    arbitrationWait.await([&] { return !arbitrationWaitFlag.load(); });

    memory::testingRunArbitration();

    joinThread.join();

    waitForAllTasksToBeDeleted();
  }
}

TEST_F(HashJoinTest, reclaimFromJoinBuilderWithMultiDrivers) {
  auto rowType = ROW({
      {"c0", INTEGER()},
      {"c1", INTEGER()},
      {"c2", VARCHAR()},
  });
  const auto vectors = createVectors(rowType, 64 << 20, fuzzerOpts_);
  const int numDrivers = 4;

  memory::MemoryManager::Options options;
  options.allocatorCapacity = 8L << 30;
  auto memoryManagerWithoutArbitrator =
      std::make_unique<memory::MemoryManager>(options);
  const auto expectedResult =
      runHashJoinTask(
          vectors,
          newQueryCtx(
              memoryManagerWithoutArbitrator.get(), executor_.get(), 8L << 30),
          false,
          numDrivers,
          pool(),
          false)
          .data;

  auto memoryManagerWithArbitrator = createMemoryManager();
  const auto& arbitrator = memoryManagerWithArbitrator->arbitrator();
  // Create a query ctx with a small capacity to trigger spilling.
  auto result = runHashJoinTask(
      vectors,
      newQueryCtx(
          memoryManagerWithArbitrator.get(), executor_.get(), 128 << 20),
      false,
      numDrivers,
      pool(),
      true,
      expectedResult);
  auto taskStats = exec::toPlanStats(result.task->taskStats());
  auto& planStats = taskStats.at(result.planNodeId);
  ASSERT_GT(planStats.spilledBytes, 0);
  result.task.reset();

  // This test uses on-demand created memory manager instead of the global
  // one. We need to make sure any used memory got cleaned up before exiting
  // the scope
  waitForAllTasksToBeDeleted();
  ASSERT_GT(arbitrator->stats().numRequests, 0);
  ASSERT_GT(arbitrator->stats().reclaimedUsedBytes, 0);
}

DEBUG_ONLY_TEST_F(
    HashJoinTest,
    failedToReclaimFromHashJoinBuildersInNonReclaimableSection) {
  auto rowType = ROW({
      {"c0", INTEGER()},
      {"c1", INTEGER()},
      {"c2", VARCHAR()},
  });
  const auto vectors = createVectors(rowType, 64 << 20, fuzzerOpts_);
  const int numDrivers = 1;
  std::shared_ptr<core::QueryCtx> queryCtx =
      newQueryCtx(memory::memoryManager(), executor_.get(), 512 << 20);
  const auto expectedResult =
      runHashJoinTask(vectors, queryCtx, false, numDrivers, pool(), false).data;

  std::atomic_bool nonReclaimableSectionWaitFlag{true};
  folly::EventCount nonReclaimableSectionWait;
  std::atomic_bool memoryArbitrationWaitFlag{true};
  folly::EventCount memoryArbitrationWait;

  std::atomic<bool> injectNonReclaimableSectionOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::common::memory::MemoryPoolImpl::allocateNonContiguous",
      std::function<void(memory::MemoryPoolImpl*)>(
          ([&](memory::MemoryPoolImpl* pool) {
            if (!isHashBuildMemoryPool(*pool)) {
              return;
            }
            if (!injectNonReclaimableSectionOnce.exchange(false)) {
              return;
            }

            // Signal the test control that one of the hash build operator has
            // entered into non-reclaimable section.
            nonReclaimableSectionWaitFlag = false;
            nonReclaimableSectionWait.notifyAll();

            // Suspend the driver to simulate the arbitration.
            pool->reclaimer()->enterArbitration();
            // Wait for the memory arbitration to complete.
            memoryArbitrationWait.await(
                [&]() { return !memoryArbitrationWaitFlag.load(); });
            pool->reclaimer()->leaveArbitration();
          })));

  std::thread joinThread([&]() {
    const auto result = runHashJoinTask(
        vectors, queryCtx, false, numDrivers, pool(), true, expectedResult);
    auto taskStats = exec::toPlanStats(result.task->taskStats());
    auto& planStats = taskStats.at(result.planNodeId);
    ASSERT_EQ(planStats.spilledBytes, 0);
  });

  // Wait for the hash build operators to enter into non-reclaimable section.
  nonReclaimableSectionWait.await(
      [&]() { return !nonReclaimableSectionWaitFlag.load(); });

  // We expect capacity grow fails as we can't reclaim from hash join operators.
  memory::testingRunArbitration();

  // Notify the hash build operator that memory arbitration has been done.
  memoryArbitrationWaitFlag = false;
  memoryArbitrationWait.notifyAll();

  joinThread.join();
  waitForAllTasksToBeDeleted();
  ASSERT_EQ(
      memory::memoryManager()->arbitrator()->stats().numNonReclaimableAttempts,
      2);
}

DEBUG_ONLY_TEST_F(HashJoinTest, reclaimFromHashJoinBuildInWaitForTableBuild) {
  std::unique_ptr<memory::MemoryManager> memoryManager = createMemoryManager();
  const auto& arbitrator = memoryManager->arbitrator();
  auto rowType = ROW({
      {"c0", INTEGER()},
      {"c1", INTEGER()},
      {"c2", VARCHAR()},
  });
  const auto vectors = createVectors(rowType, 32 << 20, fuzzerOpts_);
  const int numDrivers = 4;
  const auto expectedResult =
      runHashJoinTask(vectors, nullptr, false, numDrivers, pool(), false).data;
  std::shared_ptr<core::QueryCtx> queryCtx =
      newQueryCtx(memoryManager.get(), executor_.get(), kMemoryCapacity);

  folly::EventCount arbitrationWait;
  std::atomic_bool arbitrationWaitFlag{true};
  folly::EventCount taskPauseWait;
  std::atomic_bool taskPauseWaitFlag{true};

  std::atomic_int blockedBuildOperators{0};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal",
      std::function<void(Driver*)>(([&](Driver* driver) {
        // Check if the driver is from hash join build.
        if (driver->driverCtx()->pipelineId != 1) {
          return;
        }

        if (++blockedBuildOperators > numDrivers - 1) {
          return;
        }

        taskPauseWait.await([&]() { return !taskPauseWaitFlag.load(); });
      })));

  std::atomic_bool injectNoMoreInputOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::noMoreInput",
      std::function<void(Operator*)>(([&](Operator* op) {
        if (op->operatorType() != "HashBuild") {
          return;
        }

        if (!injectNoMoreInputOnce.exchange(false)) {
          return;
        }

        arbitrationWaitFlag = false;
        arbitrationWait.notifyAll();
        taskPauseWait.await([&]() { return !taskPauseWaitFlag.load(); });
      })));

  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Task::requestPauseLocked",
      std::function<void(Task*)>([&](Task* /*unused*/) {
        taskPauseWaitFlag = false;
        taskPauseWait.notifyAll();
      }));

  std::thread joinThread([&]() {
    BOLT_ASSERT_THROW(
        runHashJoinTask(
            vectors, queryCtx, false, numDrivers, pool(), true, expectedResult),
        "Exceeded memory pool cap of");
  });

  arbitrationWait.await([&] { return !arbitrationWaitFlag.load(); });
  auto fakePool = queryCtx->pool()->addLeafChild(
      "fakePool", true, FakeMemoryReclaimer::create());
  void* fakeBuffer{nullptr};
  arbitrationWait.await([&]() { return !arbitrationWaitFlag.load(); });
  // Let the first hash build operator reaches to wait for table build state.
  std::this_thread::sleep_for(std::chrono::seconds(1));
  fakeBuffer = fakePool->allocate(kMemoryCapacity);

  joinThread.join();

  // We expect the reclaimed bytes from hash build.
  ASSERT_GT(arbitrator->stats().reclaimedUsedBytes, 0);
  waitForAllTasksToBeDeleted();
  ASSERT_TRUE(fakeBuffer != nullptr);
  fakePool->free(fakeBuffer, kMemoryCapacity);
  waitForAllTasksToBeDeleted();
}

DEBUG_ONLY_TEST_F(HashJoinTest, arbitrationTriggeredDuringParallelJoinBuild) {
  std::unique_ptr<memory::MemoryManager> memoryManager = createMemoryManager();
  const auto& arbitrator = memoryManager->arbitrator();
  auto rowType = ROW({
      {"c0", INTEGER()},
      {"c1", INTEGER()},
      {"c2", VARCHAR()},
  });
  // Build a large vector to trigger memory arbitration.
  fuzzerOpts_.vectorSize = 10'000;
  std::vector<RowVectorPtr> vectors = createVectors(2, rowType, fuzzerOpts_);
  createDuckDbTable(vectors);

  const int numDrivers = 4;
  std::shared_ptr<core::QueryCtx> joinQueryCtx =
      newQueryCtx(memoryManager.get(), executor_.get(), kMemoryCapacity);
  // Make sure the parallel build has been triggered.
  std::atomic<bool> parallelBuildTriggered{false};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashTable::parallelJoinBuild",
      std::function<void(void*)>(
          [&](void*) { parallelBuildTriggered = true; }));

  // TODO: add driver context to test if the memory allocation is triggered in
  // driver context or not.
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  AssertQueryBuilder(duckDbQueryRunner_)
      // Set very low table size threshold to trigger parallel build.
      .config(core::QueryConfig::kMinTableRowsForParallelJoinBuild, 0)
      // Set multiple hash build drivers to trigger parallel build.
      .maxDrivers(4)
      .queryCtx(joinQueryCtx)
      .plan(PlanBuilder(planNodeIdGenerator)
                .values(vectors, true)
                .project({"c0 AS t0", "c1 AS t1", "c2 AS t2"})
                .hashJoin(
                    {"t0", "t1"},
                    {"u1", "u0"},
                    PlanBuilder(planNodeIdGenerator)
                        .values(vectors, true)
                        .project({"c0 AS u0", "c1 AS u1", "c2 AS u2"})
                        .planNode(),
                    "",
                    {"t1"},
                    core::JoinType::kInner)
                .planNode())
      .assertResults(
          "SELECT t.c1 FROM tmp as t, tmp AS u WHERE t.c0 == u.c1 AND t.c1 == u.c0");
  ASSERT_TRUE(parallelBuildTriggered);
  waitForAllTasksToBeDeleted();
}

DEBUG_ONLY_TEST_F(HashJoinTest, arbitrationTriggeredByEnsureJoinTableFit) {
  std::atomic<bool> injectOnce{true};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashBuild::ensureTableFits",
      std::function<void(HashBuild*)>([&](HashBuild* buildOp) {
        // Inject the allocation once to ensure the merged table allocation will
        // trigger memory arbitration.
        if (!injectOnce.exchange(false)) {
          return;
        }
        testingRunArbitration(buildOp->pool());
      }));

  fuzzerOpts_.vectorSize = 128;
  auto probeVectors = createVectors(10, probeType_, fuzzerOpts_);
  auto buildVectors = createVectors(20, buildType_, fuzzerOpts_);
  const auto spillDirectory = exec::test::TempDirectoryPath::create();
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(1)
      .spillDirectory(spillDirectory->path)
      .probeKeys({"t_k1"})
      .probeVectors(std::move(probeVectors))
      .buildKeys({"u_k1"})
      .buildVectors(std::move(buildVectors))
      .config(core::QueryConfig::kJoinSpillEnabled, "true")
      .joinType(core::JoinType::kRight)
      .joinOutputLayout({"t_k1", "t_k2", "u_k1", "t_v1"})
      .referenceQuery(
          "SELECT t.t_k1, t.t_k2, u.u_k1, t.t_v1 FROM t RIGHT JOIN u ON t.t_k1 = u.u_k1")
      .injectSpill(false)
      .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
        auto opStats = toOperatorStats(task->taskStats());
        ASSERT_GT(opStats.at("HashProbe").spilledBytes, 0);
        ASSERT_GT(opStats.at("HashBuild").spilledBytes, 0);
      })
      .run();
}

DEBUG_ONLY_TEST_F(HashJoinTest, joinBuildSpillError) {
  const int kMemoryCapacity = 32 << 20;
  // Set a small memory capacity to trigger spill.
  std::unique_ptr<memory::MemoryManager> memoryManager =
      createMemoryManager(kMemoryCapacity, 0);
  const auto& arbitrator = memoryManager->arbitrator();
  auto rowType = ROW(
      {{"c0", INTEGER()},
       {"c1", INTEGER()},
       {"c2", VARCHAR()},
       {"c3", VARCHAR()}});

  std::vector<RowVectorPtr> vectors = createVectors(16, rowType, fuzzerOpts_);
  createDuckDbTable(vectors);

  std::shared_ptr<core::QueryCtx> joinQueryCtx =
      newQueryCtx(memoryManager.get(), executor_.get(), kMemoryCapacity);

  const int numDrivers = 4;
  std::atomic<int> numAppends{0};
  const std::string injectedErrorMsg("injected spillError");
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::SpillState::appendToPartition",
      std::function<void(exec::SpillState*)>([&](exec::SpillState* state) {
        if (++numAppends != numDrivers) {
          return;
        }
        BOLT_FAIL(injectedErrorMsg);
      }));

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  const auto spillDirectory = exec::test::TempDirectoryPath::create();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values(vectors)
                  .project({"c0 AS t0", "c1 AS t1", "c2 AS t2"})
                  .hashJoin(
                      {"t0"},
                      {"u0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values(vectors)
                          .project({"c0 AS u0", "c1 AS u1", "c2 AS u2"})
                          .planNode(),
                      "",
                      {"t1"},
                      core::JoinType::kAnti)
                  .planNode();
  BOLT_ASSERT_THROW(
      AssertQueryBuilder(plan)
          .queryCtx(joinQueryCtx)
          .spillDirectory(spillDirectory->path)
          .config(core::QueryConfig::kSpillEnabled, true)
          .config(core::QueryConfig::kJoinSpillEnabled, true)
          .copyResults(pool()),
      injectedErrorMsg);

  waitForAllTasksToBeDeleted();
  ASSERT_EQ(arbitrator->stats().numFailures, 1);

  // Wait again here as this test uses on-demand created memory manager instead
  // of the global one. We need to make sure any used memory got cleaned up
  // before exiting the scope
  waitForAllTasksToBeDeleted();
}

DEBUG_ONLY_TEST_F(HashJoinTest, taskWaitTimeout) {
  const int queryMemoryCapacity = 128 << 20;
  // Creates a large number of vectors based on the query capacity to trigger
  // memory arbitration.
  fuzzerOpts_.vectorSize = 10'000;
  auto rowType = ROW(
      {{"c0", INTEGER()},
       {"c1", INTEGER()},
       {"c2", VARCHAR()},
       {"c3", VARCHAR()}});
  const auto vectors =
      createVectors(rowType, queryMemoryCapacity / 2, fuzzerOpts_);
  const int numDrivers = 4;
  const auto expectedResult =
      runHashJoinTask(vectors, nullptr, false, numDrivers, pool(), false).data;

  for (uint64_t timeoutMs : {0, 1'000, 30'000}) {
    SCOPED_TRACE(fmt::format("timeout {}", succinctMillis(timeoutMs)));
    auto memoryManager = createMemoryManager(512 << 20, 0, 0, timeoutMs);
    auto queryCtx =
        newQueryCtx(memoryManager.get(), executor_.get(), queryMemoryCapacity);

    // Set test injection to block one hash build operator to inject delay when
    // memory reclaim waits for task to pause.
    folly::EventCount buildBlockWait;
    std::atomic<bool> buildBlockWaitFlag{true};
    std::atomic<bool> blockOneBuild{true};
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::common::memory::MemoryPoolImpl::maybeReserve",
        std::function<void(memory::MemoryPool*)>([&](memory::MemoryPool* pool) {
          const std::string re(".*HashBuild");
          if (!RE2::FullMatch(pool->name(), re)) {
            return;
          }
          if (!blockOneBuild.exchange(false)) {
            return;
          }
          buildBlockWait.await([&]() { return !buildBlockWaitFlag.load(); });
        }));

    folly::EventCount taskPauseWait;
    std::atomic<bool> taskPauseWaitFlag{false};
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Task::requestPauseLocked",
        std::function<void(Task*)>(([&](Task* /*unused*/) {
          taskPauseWaitFlag = true;
          taskPauseWait.notifyAll();
        })));

    std::thread queryThread([&]() {
      // We expect failure on short time out.
      if (timeoutMs == 1'000) {
        BOLT_ASSERT_THROW(
            runHashJoinTask(
                vectors,
                queryCtx,
                false,
                numDrivers,
                pool(),
                true,
                expectedResult),
            "Memory reclaim failed to wait");
      } else {
        // We expect succeed on large time out or no timeout.
        const auto result = runHashJoinTask(
            vectors, queryCtx, false, numDrivers, pool(), true, expectedResult);
        auto taskStats = exec::toPlanStats(result.task->taskStats());
        auto& planStats = taskStats.at(result.planNodeId);
        ASSERT_GT(planStats.spilledBytes, 0);
      }
    });

    // Wait for task pause to reach, and then delay for a while before unblock
    // the blocked hash build operator.
    taskPauseWait.await([&]() { return taskPauseWaitFlag.load(); });
    // Wait for two seconds and expect the short reclaim wait timeout.
    std::this_thread::sleep_for(std::chrono::seconds(2));
    // Unblock the blocked build operator to let memory reclaim proceed.
    buildBlockWaitFlag = false;
    buildBlockWait.notifyAll();

    queryThread.join();
    waitForAllTasksToBeDeleted();
  }
}

DEBUG_ONLY_TEST_F(HashJoinTest, skewPartitionSpill) {
  constexpr int64_t kMaxBytes = 1LL << 30; // 1GB
  VectorFuzzer fuzzer({.vectorSize = 1000}, pool());
  const int32_t numBuildVectors = 30;
  std::vector<RowVectorPtr> buildVectors;
  buildVectors.push_back(fuzzer.fuzzRow(buildType_));
  for (int32_t i = 1; i < numBuildVectors; ++i) {
    auto vector = fuzzer.fuzzRow(buildType_);
    // Build the build vector with the same join key to make build side skewed
    vector->childAt(0) = makeFlatVector<int32_t>(
        vector->size(), [](auto /*unused*/) { return 1; });
    buildVectors.push_back(std::move(vector));
  }
  const int32_t numProbeVectors = 5;
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t i = 0; i < numProbeVectors; ++i) {
    probeVectors.push_back(fuzzer.fuzzRow(probeType_));
  }

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  struct {
    // 0: trigger reclaim with some input processed.
    // 1: trigger reclaim after all the inputs processed.
    int triggerCondition;
    bool spillEnabled;
    bool expectedReclaimable;

    std::string debugString() const {
      return fmt::format(
          "triggerCondition {}, spillEnabled {}, expectedReclaimable {}",
          triggerCondition,
          spillEnabled,
          expectedReclaimable);
    }
  } testSettings[] = {{0, true, true}};
  /*, {{0, true, true}, {0, false, false}, {0, false, false}};*/
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());

    auto tempDirectory = exec::test::TempDirectoryPath::create();
    auto queryPool = memory::memoryManager()->addRootPool(
        "", kMaxBytes, memory::MemoryReclaimer::create());

    core::PlanNodeId probeScanId;
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors, false)
                    .hashJoin(
                        {"t_k1"},
                        {"u_k1"},
                        PlanBuilder(planNodeIdGenerator)
                            .values(buildVectors, false)
                            .planNode(),
                        "",
                        concat(probeType_->names(), buildType_->names()),
                        core::JoinType::kLeft)
                    .planNode();

    folly::EventCount driverWait;
    auto driverWaitKey = driverWait.prepareWait();
    folly::EventCount testWait;
    auto testWaitKey = testWait.prepareWait();

    std::atomic<int> numInputs{0};
    Operator* op = nullptr;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::Driver::runInternal::addInput",
        std::function<void(Operator*)>(([&](Operator* testOp) {
          if (testOp->operatorType() != "HashBuild") {
            return;
          }
          op = testOp;
          ++numInputs;
          if (testData.triggerCondition == 0) {
            if (numInputs != 2) {
              return;
            }
          }
          if (testData.triggerCondition == 1) {
            if (numInputs != numBuildVectors) {
              return;
            }
          }
          ASSERT_EQ(op->canReclaim(), testData.expectedReclaimable);
          uint64_t reclaimableBytes{0};
          const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
          ASSERT_EQ(reclaimable, testData.expectedReclaimable);
          if (testData.expectedReclaimable) {
            ASSERT_GT(reclaimableBytes, 0);
          } else {
            ASSERT_EQ(reclaimableBytes, 0);
          }
          testWait.notify();
          driverWait.wait(driverWaitKey);
        })));

    std::thread taskThread([&]() {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(1)
          .planNode(plan)
          .queryPool(std::move(queryPool))
          .injectSpill(false)
          .spillDirectory(testData.spillEnabled ? tempDirectory->path : "")
          .joinType(core::JoinType::kLeft)
          .referenceQuery(
              "SELECT t_k1, t_k2, t_v1, u_k1, u_k2, u_v1 FROM t LEFT JOIN u ON t.t_k1 = u.u_k1")
          .config(core::QueryConfig::kMaxSpillFileSize, std::to_string(1000))
          .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
            const auto statsPair = taskSpilledStats(*task);
            if (testData.expectedReclaimable) {
              ASSERT_GT(statsPair.first.spilledBytes, 0);
              ASSERT_EQ(statsPair.first.spilledPartitions, 4);
              ASSERT_GT(statsPair.second.spilledBytes, 0);
              ASSERT_EQ(statsPair.second.spilledPartitions, 4);
              verifyTaskSpilledRuntimeStats(*task, true);
            } else {
              ASSERT_EQ(statsPair.first.spilledBytes, 0);
              ASSERT_EQ(statsPair.first.spilledPartitions, 0);
              ASSERT_EQ(statsPair.second.spilledBytes, 0);
              ASSERT_EQ(statsPair.second.spilledPartitions, 0);
              verifyTaskSpilledRuntimeStats(*task, false);
            }
          })
          .run();
    });

    testWait.wait(testWaitKey);
    ASSERT_TRUE(op != nullptr);
    auto task = op->testingOperatorCtx()->task();
    auto taskPauseWait = task->requestPause();
    driverWait.notify();
    taskPauseWait.wait();

    uint64_t reclaimableBytes{0};
    const bool reclaimable = op->reclaimableBytes(reclaimableBytes);
    ASSERT_EQ(op->canReclaim(), testData.expectedReclaimable);
    ASSERT_EQ(reclaimable, testData.expectedReclaimable);
    if (testData.expectedReclaimable) {
      ASSERT_GT(reclaimableBytes, 0);
    } else {
      ASSERT_EQ(reclaimableBytes, 0);
    }

    if (testData.expectedReclaimable) {
      reclaimAndRestoreCapacity(
          op,
          folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
          reclaimerStats_);
      ASSERT_GT(reclaimerStats_.reclaimExecTimeUs, 0);
      ASSERT_GT(reclaimerStats_.reclaimedBytes, 0);
      reclaimerStats_.reset();
      ASSERT_EQ(op->pool()->currentBytes(), 0);
    } else {
      BOLT_ASSERT_THROW(
          op->reclaim(
              folly::Random::oneIn(2) ? 0 : folly::Random::rand32(),
              reclaimerStats_),
          "");
    }

    Task::resume(task);
    task.reset();

    taskThread.join();
  }
  ASSERT_EQ(reclaimerStats_, memory::MemoryReclaimer::Stats{});
}

TEST_F(HashJoinTest, duplicateLazyNotLoadedProbeVector) {
  // VectorMaker vectorMaker{pool_};
  auto lazyVectorA = vectorMaker_.lazyFlatVector<int32_t>(
      100,
      [](auto row) { return 1 + row % 2; },
      [](auto row) { return row > 50; });
  auto flatVectorA = makeFlatVector<int32_t>(
      100,
      [](auto row) { return 1 + row % 2; },
      [](auto row) { return row > 50; });

  auto probeVectors =
      vectorMaker_.rowVector({flatVectorA, lazyVectorA, lazyVectorA});

  auto probeVectorsFlat = makeRowVector({
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
  });

  // Setup build side to match non-null probe side keys.
  auto buildVectors = makeRowVector(
      {"u_c0", "u_c1"},
      {
          makeFlatVector<int32_t>({1, 2}),
          makeFlatVector<int32_t>({100, 200}),
      });

  createDuckDbTable("t", {probeVectorsFlat});
  createDuckDbTable("u", {buildVectors});

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values({probeVectors})
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values({buildVectors})
                          .planNode(),
                      "",
                      {"c0", "c1", "c2", "u_c1"})
                  .planNode();

  // Use small output batch size to trigger logic for calculating set of
  // probe-side rows to load lazy vectors for.
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(plan))
      .config(
          core::QueryConfig::kPreferredOutputBatchRows, std::to_string(1000))
      .referenceQuery(
          "SELECT t.c0, t.c1, t.c2, u.u_c1 FROM t inner join u on t.c0 = u.u_c0")
      .injectSpill(false)
      .run();
}

/// a lazy vector can't be wrapped twice, such as when filtering and get output
TEST_F(HashJoinTest, wrapLazyVectorInFilterAndOutput) {
  // VectorMaker vectorMaker{pool_};
  auto lazyVectorA = vectorMaker_.lazyFlatVector<int32_t>(
      100,
      [](auto row) { return 1 + row % 2; },
      [](auto row) { return row > 50; });
  auto flatVectorA = makeFlatVector<int32_t>(
      100,
      [](auto row) { return 1 + row % 2; },
      [](auto row) { return row > 50; });

  auto probeVectors =
      vectorMaker_.rowVector({flatVectorA, lazyVectorA, lazyVectorA});

  auto probeVectorsFlat = makeRowVector({
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
      makeFlatVector<int32_t>(
          100,
          [](auto row) { return 1 + row % 2; },
          [](auto row) { return row > 50; }),
  });

  // Setup build side to match non-null probe side keys.
  auto buildVectors = makeRowVector(
      {"u_c0", "u_c1"},
      {
          makeFlatVector<int32_t>({1, 2}),
          makeFlatVector<int32_t>({100, 200}),
      });

  createDuckDbTable("t", {probeVectorsFlat});
  createDuckDbTable("u", {buildVectors});

  // Plan hash inner join with a filter.
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator)
                  .values({probeVectors})
                  .hashJoin(
                      {"c0"},
                      {"u_c0"},
                      PlanBuilder(planNodeIdGenerator)
                          .values({buildVectors})
                          .planNode(),
                      "c1 < u_c1 + 1",
                      {"c0", "c1", "c2", "u_c1"})
                  .planNode();

  // Use small output batch size to trigger logic for calculating set of
  // probe-side rows to load lazy vectors for.
  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .planNode(std::move(plan))
      .config(
          core::QueryConfig::kPreferredOutputBatchRows, std::to_string(1000))
      .referenceQuery(
          "SELECT t.c0, t.c1, t.c2, u.u_c1 FROM t inner join u on t.c0 = u.u_c0 and t.c1 < u.u_c1 + 1")
      .injectSpill(false)
      .run();
}

TEST_F(HashJoinTest, reuseHashTable) {
  // Create build and probe vectors.
  std::vector<RowVectorPtr> buildVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector(
        {"u_0"},
        {
            makeFlatVector<int64_t>(100, [](auto row) { return row % 23; }),
        });
  });

  std::vector<RowVectorPtr> probeVectors = makeBatches(5, [&](int32_t) {
    return makeRowVector(
        {"t_0"},
        {
            makeFlatVector<int64_t>(100, [](auto row) { return row % 23; }),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto outputType = ROW({"t_0", "u_0"}, {BIGINT(), BIGINT()});

  // Build the HashTable for build side data
  std::vector<std::unique_ptr<VectorHasher>> hashers;
  hashers.push_back(std::make_unique<VectorHasher>(BIGINT(), 0));

  std::shared_ptr<bytedance::bolt::exec::BaseHashTable> table =
      HashTable<false>::createForJoin(
          std::move(hashers),
          {}, /*dependentTypes*/
          true /*allowDuplicates*/,
          true /*hasProbedFlag*/,
          BaseHashTable::HashMode::kArray,
          1 /*minTableSizeForParallelJoinBuild*/,
          pool(),
          true);

  auto rowContainer = table->rows();
  auto nextOffset = rowContainer->nextOffset();
  uint32_t numColumns = buildVectors[0]->childrenSize();
  std::vector<DecodedVector> decodedVectors;
  decodedVectors.reserve(numColumns);
  for (const auto& rowVector : buildVectors) {
    if (!rowVector || rowVector->size() == 0)
      continue;

    decodedVectors.clear();
    SelectivityVector rows(rowVector->size());
    for (auto& child : rowVector->children()) {
      decodedVectors.emplace_back(*child, rows);
    }

    for (auto i = 0; i < rowVector->size(); ++i) {
      auto* row = rowContainer->newRow();
      if (nextOffset) {
        *reinterpret_cast<char**>(row + nextOffset) = nullptr;
      }
      for (auto j = 0; j < numColumns; ++j) {
        rowContainer->store(decodedVectors[j], i, row, j);
      }
    }
  }

  table->prepareJoinTable(
      {}, nullptr, false, BaseHashTable::kNoSpillInputStartPartitionBit);

  auto opaqueSharedHashTable = std::shared_ptr<core::OpaqueHashTable>(
      table, reinterpret_cast<core::OpaqueHashTable*>(table.get()));

  auto node = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .values(probeVectors)
                  .hashJoin(
                      {"t_0"},
                      {"u_0"},
                      PlanBuilder(planNodeIdGenerator, pool_.get())
                          .values(buildVectors)
                          .planNode(),
                      "",
                      {"t_0", "u_0"},
                      core::JoinType::kInner)
                  .planNode();
  auto joinNode = std::dynamic_pointer_cast<const core::HashJoinNode>(node);
  joinNode->setReusableHashTable(opaqueSharedHashTable);

#ifndef NDEBUG
  std::atomic_bool reusedHashTable{false};
  // NOTE: TestValue hooks are compiled out in release (NDEBUG) builds.
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashBuild::HashBuild",
      std::function<void(HashBuild*)>(
          [&](HashBuild* /*build*/) { reusedHashTable.store(true); }));
#endif

  auto task =
      AssertQueryBuilder(joinNode, duckDbQueryRunner_)
          .maxDrivers(1)
          .assertResults("SELECT t.t_0, u.u_0 FROM t, u WHERE t.t_0 = u.u_0");
#ifndef NDEBUG
  ASSERT_TRUE(reusedHashTable.load());
#endif
}

TEST_F(HashJoinTest, reusedHashTableDisablesSpill) {
  // Build once (Gluten production path): reusableHashTable is set while
  // useHashTableCache remains false.
  std::vector<RowVectorPtr> probeVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector({"t_0"}, {makeFlatVector<int64_t>({1, 2, 3})});
  });
  std::vector<RowVectorPtr> buildVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector({"u_0"}, {makeFlatVector<int64_t>({1, 2, 3})});
  });
  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  std::vector<std::unique_ptr<VectorHasher>> hashers;
  hashers.push_back(std::make_unique<VectorHasher>(BIGINT(), 0));
  std::shared_ptr<BaseHashTable> table = HashTable<false>::createForJoin(
      std::move(hashers),
      {}, /*dependentTypes*/
      true /*allowDuplicates*/,
      true /*hasProbedFlag*/,
      BaseHashTable::HashMode::kArray,
      1 /*minTableSizeForParallelJoinBuild*/,
      pool(),
      true);
  auto rowContainer = table->rows();
  auto nextOffset = rowContainer->nextOffset();
  SelectivityVector rows(buildVectors[0]->size());
  DecodedVector decoded(*buildVectors[0]->childAt(0), rows);
  for (auto i = 0; i < buildVectors[0]->size(); ++i) {
    auto* row = rowContainer->newRow();
    if (nextOffset) {
      *reinterpret_cast<char**>(row + nextOffset) = nullptr;
    }
    rowContainer->store(decoded, i, row, 0);
  }
  table->prepareJoinTable(
      {}, nullptr, false, BaseHashTable::kNoSpillInputStartPartitionBit);
  auto opaqueSharedHashTable = std::shared_ptr<core::OpaqueHashTable>(
      table, reinterpret_cast<core::OpaqueHashTable*>(table.get()));

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto probeNode = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(probeVectors)
                       .planNode();
  auto buildNode = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(buildVectors)
                       .planNode();
  auto joinNode = std::make_shared<core::HashJoinNode>(
      "reused_hash_table_spill_disabled_join",
      core::JoinType::kInner,
      false /*nullAware*/,
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "t_0")},
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "u_0")},
      nullptr /*filter*/,
      probeNode,
      buildNode,
      ROW({"t_0", "u_0"}, {BIGINT(), BIGINT()}),
      false /*useHashTableCache*/,
      false /*joinHasNullKeys*/,
      opaqueSharedHashTable);

  std::unordered_map<std::string, std::string> spillConfigs{
      {core::QueryConfig::kSpillEnabled, "true"},
      {core::QueryConfig::kJoinSpillEnabled, "true"}};
  // PlanNode::canSpill only reflects join type and query config; the
  // operator-level guard in HashBuild/HashProbe disables spill when a reusable
  // hash table is actually provided.
  EXPECT_TRUE(joinNode->canSpill(
      core::QueryConfig{std::unordered_map<std::string, std::string>{
          {core::QueryConfig::kSpillEnabled, "true"},
          {core::QueryConfig::kJoinSpillEnabled, "true"}}}));
  auto cacheFlagOnlyJoinNode = std::make_shared<core::HashJoinNode>(
      "cache_flag_only_join",
      core::JoinType::kInner,
      false /*nullAware*/,
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "t_0")},
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "u_0")},
      nullptr /*filter*/,
      probeNode,
      buildNode,
      ROW({"t_0", "u_0"}, {BIGINT(), BIGINT()}),
      true /*useHashTableCache*/,
      false /*joinHasNullKeys*/,
      nullptr);
  // The cache flag alone does not create a shared table in Bolt; spilling
  // remains enabled unless a reusable table is actually provided.
  EXPECT_TRUE(cacheFlagOnlyJoinNode->canSpill(
      core::QueryConfig{std::unordered_map<std::string, std::string>{
          {core::QueryConfig::kSpillEnabled, "true"},
          {core::QueryConfig::kJoinSpillEnabled, "true"}}}));
  auto queryPool = memory::memoryManager()->addRootPool(
      "", memory::kMaxMemory, memory::MemoryReclaimer::create());
  auto queryCtx = core::QueryCtx::create(
      nullptr,
      core::QueryConfig{std::move(spillConfigs)},
      {},
      nullptr,
      std::move(queryPool));
  auto spillDirectory = TempDirectoryPath::create();

  CursorParameters params;
  params.planNode = joinNode;
  params.serialExecution = true;
  params.spillDirectory = spillDirectory->path;
  params.queryCtx = queryCtx;
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();

  bool foundBuild = false;
  bool foundProbe = false;
  task->testingVisitDrivers([&](Driver* driver) {
    auto* op = driver->findOperator(joinNode->id());
    if (op == nullptr) {
      return;
    }
    if (op->operatorType() == "HashBuild") {
      foundBuild = true;
      EXPECT_FALSE(op->canReclaim());
    } else if (op->operatorType() == "HashProbe") {
      foundProbe = true;
      EXPECT_FALSE(op->canReclaim());
    }
  });
  EXPECT_TRUE(foundBuild);
  EXPECT_TRUE(foundProbe);

  {
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    assertResults(
        results,
        joinNode->outputType(),
        "SELECT t.t_0, u.u_0 FROM t, u WHERE t.t_0 = u.u_0",
        duckDbQueryRunner_);
  }
  cursor.reset();
  waitForAllTasksToBeDeleted();

  {
    CursorParameters cacheParams = params;
    cacheParams.planNode = cacheFlagOnlyJoinNode;
    auto cacheCursor = TaskCursor::create(cacheParams);
    const auto& cacheTask = cacheCursor->task();
    bool cacheFoundBuild = false;
    bool cacheFoundProbe = false;
    cacheTask->testingVisitDrivers([&](Driver* driver) {
      auto* op = driver->findOperator(cacheFlagOnlyJoinNode->id());
      if (op == nullptr) {
        return;
      }
      if (op->operatorType() == "HashBuild") {
        cacheFoundBuild = true;
        EXPECT_TRUE(op->canReclaim());
      } else if (op->operatorType() == "HashProbe") {
        cacheFoundProbe = true;
        EXPECT_TRUE(op->canReclaim());
      }
    });
    EXPECT_TRUE(cacheFoundBuild);
    EXPECT_TRUE(cacheFoundProbe);
    while (cacheCursor->moveNext()) {
    }
    cacheCursor.reset();
    waitForAllTasksToBeDeleted();
  }
}

TEST_F(HashJoinTest, nullAwareLeftSemiProjectWithFilterDisablesSpill) {
  auto probeVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector({"t_0"}, {makeFlatVector<int64_t>({1, 2, 3})});
  });
  auto buildVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector({"u_0"}, {makeFlatVector<int64_t>({1, 2, 3})});
  });
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(planNodeIdGenerator, pool_.get())
                  .values(probeVectors)
                  .hashJoin(
                      {"t_0"},
                      {"u_0"},
                      PlanBuilder(planNodeIdGenerator, pool_.get())
                          .values(buildVectors)
                          .planNode(),
                      "t_0 = u_0",
                      {"t_0", "match"},
                      core::JoinType::kLeftSemiProject,
                      /*nullAware=*/true)
                  .planNode();
  auto joinNode = std::dynamic_pointer_cast<const core::HashJoinNode>(plan);
  ASSERT_NE(joinNode, nullptr);
  EXPECT_FALSE(joinNode->canSpill(
      core::QueryConfig{std::unordered_map<std::string, std::string>{
          {core::QueryConfig::kSpillEnabled, "true"},
          {core::QueryConfig::kJoinSpillEnabled, "true"}}}));
  const auto expected = makeRowVector(
      {"t_0", "match"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<bool>({true, true, true})});
  auto task = AssertQueryBuilder(joinNode, duckDbQueryRunner_)
                  .config(core::QueryConfig::kSpillEnabled, "true")
                  .config(core::QueryConfig::kJoinSpillEnabled, "true")
                  .assertResults(expected);
  EXPECT_EQ(toPlanStats(task->taskStats()).at(joinNode->id()).spilledBytes, 0);
}

TEST_F(HashJoinTest, reuseHashTableRightSemiProjectNotSupported) {
  auto buildVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector(
        {"u_0"},
        {
            makeFlatVector<int64_t>({1, 2, 3}),
        });
  });

  std::vector<std::unique_ptr<VectorHasher>> hashers;
  hashers.push_back(std::make_unique<VectorHasher>(BIGINT(), 0));

  std::shared_ptr<BaseHashTable> table = HashTable<false>::createForJoin(
      std::move(hashers),
      {}, /*dependentTypes*/
      true /*allowDuplicates*/,
      true /*hasProbedFlag*/,
      BaseHashTable::HashMode::kArray,
      1 /*minTableSizeForParallelJoinBuild*/,
      pool(),
      true);

  auto rowContainer = table->rows();
  const auto nextOffset = rowContainer->nextOffset();
  SelectivityVector rows(buildVectors[0]->size());
  DecodedVector decoded(*buildVectors[0]->childAt(0), rows);
  for (auto i = 0; i < buildVectors[0]->size(); ++i) {
    auto* row = rowContainer->newRow();
    if (nextOffset) {
      *reinterpret_cast<char**>(row + nextOffset) = nullptr;
    }
    rowContainer->store(decoded, i, row, 0);
  }
  table->prepareJoinTable(
      {}, nullptr, false, BaseHashTable::kNoSpillInputStartPartitionBit);

  auto opaqueSharedHashTable = std::shared_ptr<core::OpaqueHashTable>(
      table, reinterpret_cast<core::OpaqueHashTable*>(table.get()));

  auto makePlan = [&](std::vector<RowVectorPtr> probeVectors) {
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto node = PlanBuilder(planNodeIdGenerator, pool_.get())
                    .values(probeVectors)
                    .hashJoin(
                        {"t_0"},
                        {"u_0"},
                        PlanBuilder(planNodeIdGenerator, pool_.get())
                            .values(buildVectors)
                            .planNode(),
                        "",
                        {"u_0", "match"},
                        core::JoinType::kRightSemiProject)
                    .planNode();
    auto joinNode = std::dynamic_pointer_cast<const core::HashJoinNode>(node);
    joinNode->setReusableHashTable(opaqueSharedHashTable);
    return joinNode;
  };

  BOLT_ASSERT_THROW(
      AssertQueryBuilder(
          makePlan({makeRowVector({"t_0"}, {makeFlatVector<int64_t>({1})})}))
          .maxDrivers(1)
          .copyResults(pool()),
      "Reusable hash table is not supported for join types that require "
      "build-side probed flags");
}

DEBUG_ONLY_TEST_F(HashJoinTest, reusedHashBuildDoesNotNeedInput) {
  auto probeVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector(
        {"t_0"},
        {
            makeFlatVector<int64_t>({1, 2, 3}),
        });
  });
  auto buildVectors = makeBatches(1, [&](int32_t) {
    return makeRowVector(
        {"u_0"},
        {
            makeNullableFlatVector<int64_t>({std::nullopt}),
        });
  });

  std::vector<std::unique_ptr<VectorHasher>> hashers;
  hashers.push_back(std::make_unique<VectorHasher>(BIGINT(), 0));
  std::shared_ptr<BaseHashTable> table = HashTable<false>::createForJoin(
      std::move(hashers),
      {}, /*dependentTypes*/
      true /*allowDuplicates*/,
      true /*hasProbedFlag*/,
      BaseHashTable::HashMode::kArray,
      1 /*minTableSizeForParallelJoinBuild*/,
      pool(),
      true);
  auto opaqueSharedHashTable = std::shared_ptr<core::OpaqueHashTable>(
      table, reinterpret_cast<core::OpaqueHashTable*>(table.get()));

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto probeNode = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(probeVectors)
                       .planNode();
  auto buildNode = PlanBuilder(planNodeIdGenerator, pool_.get())
                       .values(buildVectors)
                       .planNode();
  auto joinNode = std::make_shared<core::HashJoinNode>(
      "reused_hash_build_lifecycle_join",
      core::JoinType::kAnti,
      true /*nullAware*/,
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "t_0")},
      std::vector<core::FieldAccessTypedExprPtr>{
          std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "u_0")},
      nullptr /*filter*/,
      probeNode,
      buildNode,
      ROW({"t_0"}, {BIGINT()}),
      true /*useHashTableCache*/,
      true /*joinHasNullKeys*/,
      opaqueSharedHashTable);

  std::atomic<HashBuild*> capturedHashBuild{nullptr};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::HashBuild::HashBuild",
      std::function<void(HashBuild*)>(
          [&](HashBuild* hashBuild) { capturedHashBuild.store(hashBuild); }));

  std::atomic_bool checked{false};
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal",
      std::function<void(Driver*)>([&](Driver*) {
        auto* hashBuild = capturedHashBuild.load();
        if (hashBuild == nullptr) {
          return;
        }
        if (checked.exchange(true)) {
          return;
        }
        EXPECT_TRUE(hashBuild->isFinished());
        EXPECT_FALSE(hashBuild->needsInput());
        EXPECT_NO_THROW(hashBuild->noMoreInput());
      }));

  AssertQueryBuilder(joinNode).serialExecution(true).assertEmptyResults();
  ASSERT_TRUE(checked.load());
}

// Verifies that LeftSemiFilterJoinTracker flushes its pending matched probe row
// before releasing an input batch whose trailing rows are all lookup misses,
// preventing stale row indices from leaking into a smaller subsequent batch and
// corrupting nested DictionaryVector<StringView> outputs.
TEST_F(HashJoinTest, leftSemiFilterPendingRowWithTrailingMisses) {
  auto makeDictStringColumn =
      [&](const std::vector<std::string>& baseStrings,
          const std::vector<vector_size_t>& dictIndices) {
        auto base = makeFlatVector<std::string>(baseStrings);
        auto indices = makeIndices(dictIndices);
        return BaseVector::wrapInDictionary(
            nullptr, indices, dictIndices.size(), base);
      };

  // Use VARCHAR keys so HashTable runs in kHash mode and lookup_->rows retains
  // all non-null probe rows including lookup misses.
  // Batch 1 (6 rows): rows 0 and 3 match and pass filter (filling maxBatch=2
  // with row 3 held pending in LeftSemiFilterJoinTracker), while rows 4 and 5
  // are trailing misses so the next listJoinResults() call returns 0.
  auto batch1 = makeRowVector(
      {"t_key", "t_ts", "t_str"},
      {
          makeFlatVector<std::string>(
              {"k1", "miss_a", "miss_b", "k2", "miss_c", "miss_d"}),
          makeFlatVector<int64_t>({5, 5, 5, 8, 5, 5}),
          makeDictStringColumn(
              {"unused_0",
               "batch1_long_string_k1_row0",
               "batch1_miss_str",
               "batch1_long_string_k2_row3",
               "unused_4"},
              {1, 2, 2, 3, 2, 2}),
      });

  // Batch 2 (2 rows, smaller than Batch 1's pending row index 3): without the
  // tracker flush fix, stale row index 3 leaks into outputRowMapping_[0] of
  // Batch 2 and reads past Batch 2's 2-element dictionary index buffer.
  auto batch2 = makeRowVector(
      {"t_key", "t_ts", "t_str"},
      {
          makeFlatVector<std::string>({"k1", "miss_e"}),
          makeFlatVector<int64_t>({6, 6}),
          makeDictStringColumn(
              {"batch2_long_string_k1_row0", "batch2_miss_str"}, {0, 1}),
      });

  // Batch 3 (5 rows, larger than a prior pending row index): verifies no
  // silent cross-batch row substitution when staleRow < current inputSize, and
  // also ends with trailing misses before EOF to verify the final batch does
  // not drop its last matched row.
  auto batch3 = makeRowVector(
      {"t_key", "t_ts", "t_str"},
      {
          makeFlatVector<std::string>(
              {"k1", "k2", "wrong_row", "miss_f", "miss_g"}),
          makeFlatVector<int64_t>({4, 9, 100, 4, 4}),
          makeDictStringColumn(
              {"batch3_long_string_k1_row0",
               "batch3_long_string_k2_row1",
               "batch3_wrong_unmatched_row2",
               "batch3_miss_str"},
              {0, 1, 2, 3, 3}),
      });

  std::vector<RowVectorPtr> probeVectors = {batch1, batch2, batch3};
  std::vector<RowVectorPtr> buildVectors = {makeRowVector(
      {"u_key", "u_ts"},
      {
          makeFlatVector<std::string>({"k1", "k2"}),
          makeFlatVector<int64_t>({10, 10}),
      })};

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan =
      PlanBuilder(planNodeIdGenerator)
          .values(probeVectors)
          .hashJoin(
              {"t_key"},
              {"u_key"},
              PlanBuilder(planNodeIdGenerator).values(buildVectors).planNode(),
              "t_ts <= u_ts",
              {"t_key", "t_str"},
              core::JoinType::kLeftSemiFilter)
          .planNode();

  for (int32_t batchSize : {1, 2, 3}) {
    SCOPED_TRACE(fmt::format("batchSize={}", batchSize));
    CursorParameters params;
    params.planNode = plan;
    params.maxDrivers = 1;
    params.serialExecution = true;
    params.copyResult = false;
    params.queryCtx = core::QueryCtx::create();
    params.queryCtx->testingOverrideConfigUnsafe(
        {{core::QueryConfig::kPreferredOutputBatchRows,
          std::to_string(batchSize)},
         {core::QueryConfig::kMaxOutputBatchRows, std::to_string(batchSize)}});

    auto cursor = TaskCursor::create(params);
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      auto output = cursor->current();
      ASSERT_GT(output->size(), 0);
      ASSERT_LE(output->size(), batchSize);
      output->validate({});

      // Exercise the same dictionary flatten path as BoltShuffleWriter.
      std::vector<VectorPtr> flattenedChildren = output->children();
      for (auto& child : flattenedChildren) {
        BaseVector::flattenVector(child);
        child->validate({});
      }
      results.push_back(std::make_shared<RowVector>(
          pool(),
          output->type(),
          nullptr,
          output->size(),
          std::move(flattenedChildren)));
    }

    ASSERT_TRUE(assertEqualResults(
        duckDbQueryRunner_.execute(
            "SELECT t_key, t_str FROM t WHERE EXISTS "
            "(SELECT 1 FROM u WHERE t.t_key = u.u_key AND t.t_ts <= u.u_ts)",
            asRowType(plan->outputType())),
        plan->outputType(),
        results));
  }
}

// Verifies that LeftSemiFilterJoinTracker and LeftSemiProjectJoinTracker (both
// standard and null-aware) never exceed maxOutputBatchRows when a carried-over
// pending row combines with a full batch of passing rows at results_.atEnd().
TEST_F(HashJoinTest, leftSemiStrictMaxOutputBatchRowsWithCarryOver) {
  // Build side: key "k0" has 2 rows so the first listJoinResults(maxOut=2)
  // fills up on probe row 0 alone and leaves probe row 0 pending in the
  // tracker; keys "k1".."k70" have 1 row each so the final chunk can fill all
  // maxOut slots with distinct passing rows right as results_.atEnd() becomes
  // true.
  std::vector<std::optional<std::string>> buildKeys = {
      "k0", "k0", std::nullopt};
  std::vector<int64_t> buildVals = {10, 20, 15};
  for (int32_t i = 1; i <= 70; ++i) {
    buildKeys.push_back(fmt::format("k{}", i));
    buildVals.push_back(100);
  }
  auto buildVector = makeRowVector(
      {"u_key", "u_val"},
      {
          makeNullableFlatVector<std::string>(buildKeys),
          makeFlatVector<int64_t>(buildVals),
      });

  std::vector<std::optional<std::string>> probeKeys;
  std::vector<int64_t> probeVals;
  probeKeys.push_back("k0");
  probeVals.push_back(5);
  for (int32_t i = 1; i <= 66; ++i) {
    probeKeys.push_back(fmt::format("k{}", i));
    // Alternate passing (<= 100) and failing (> 100, which becomes NULL under
    // null-aware IN because build has a null u_key with u_val=15 >= 0).
    probeVals.push_back((i % 3 == 0) ? 200 : 10);
  }
  auto probeBatch1 = makeRowVector(
      {"t_key", "t_val"},
      {
          makeNullableFlatVector<std::string>(probeKeys),
          makeFlatVector<int64_t>(probeVals),
      });
  auto probeBatch2 = makeRowVector(
      {"t_key", "t_val"},
      {
          makeNullableFlatVector<std::string>({"k1", "no_match", std::nullopt}),
          makeFlatVector<int64_t>({10, 10, 10}),
      });
  std::vector<RowVectorPtr> probeVectors = {probeBatch1, probeBatch2};

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", {buildVector});

  auto verifyPlanBatchBounds = [&](const core::PlanNodePtr& plan,
                                   const std::string& referenceSql,
                                   int32_t maxBatchRows) {
    SCOPED_TRACE(
        fmt::format("sql={} maxBatchRows={}", referenceSql, maxBatchRows));
    CursorParameters params;
    params.planNode = plan;
    params.maxDrivers = 1;
    params.serialExecution = true;
    params.copyResult = true;
    params.queryCtx = core::QueryCtx::create();
    params.queryCtx->testingOverrideConfigUnsafe(
        {{core::QueryConfig::kPreferredOutputBatchRows,
          std::to_string(maxBatchRows)},
         {core::QueryConfig::kMaxOutputBatchRows,
          std::to_string(maxBatchRows)}});

    auto cursor = TaskCursor::create(params);
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      auto output = cursor->current();
      ASSERT_GT(output->size(), 0);
      ASSERT_LE(output->size(), maxBatchRows);
      output->validate({});
      results.push_back(output);
    }

    ASSERT_TRUE(assertEqualResults(
        duckDbQueryRunner_.execute(referenceSql, asRowType(plan->outputType())),
        plan->outputType(),
        results));
  };

  for (int32_t maxBatchRows : {1, 2, 64}) {
    // 1. LeftSemiFilter with extra filter.
    {
      auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      auto plan = PlanBuilder(planNodeIdGenerator)
                      .values(probeVectors)
                      .hashJoin(
                          {"t_key"},
                          {"u_key"},
                          PlanBuilder(planNodeIdGenerator)
                              .values({buildVector})
                              .planNode(),
                          "t_val <= u_val",
                          {"t_key", "t_val"},
                          core::JoinType::kLeftSemiFilter)
                      .planNode();
      verifyPlanBatchBounds(
          plan,
          "SELECT t_key, t_val FROM t WHERE EXISTS "
          "(SELECT 1 FROM u WHERE t.t_key = u.u_key AND t.t_val <= u.u_val)",
          maxBatchRows);
    }

    // 2. LeftSemiProject (non-null-aware) with extra filter.
    {
      auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      auto plan = PlanBuilder(planNodeIdGenerator)
                      .values(probeVectors)
                      .hashJoin(
                          {"t_key"},
                          {"u_key"},
                          PlanBuilder(planNodeIdGenerator)
                              .values({buildVector})
                              .planNode(),
                          "t_val <= u_val",
                          {"t_key", "t_val", "match"},
                          core::JoinType::kLeftSemiProject,
                          /*nullAware=*/false)
                      .planNode();
      verifyPlanBatchBounds(
          plan,
          "SELECT t_key, t_val, EXISTS "
          "(SELECT 1 FROM u WHERE (u.u_key IS NOT NULL OR t.t_key IS NOT NULL) "
          "AND t.t_key = u.u_key AND t.t_val <= u.u_val) FROM t",
          maxBatchRows);
    }

    // 3. Null-aware LeftSemiProject with extra filter across 64-bit word
    // boundaries where leftSemiProjectIsNull_ records NULL match outcomes.
    {
      auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      auto plan = PlanBuilder(planNodeIdGenerator)
                      .values(probeVectors)
                      .hashJoin(
                          {"t_key"},
                          {"u_key"},
                          PlanBuilder(planNodeIdGenerator)
                              .values({buildVector})
                              .planNode(),
                          "t_val <= u_val + 1000",
                          {"t_key", "t_val", "match"},
                          core::JoinType::kLeftSemiProject,
                          /*nullAware=*/true)
                      .planNode();
      verifyPlanBatchBounds(
          plan,
          "SELECT t_key, t_val, "
          "t_key IN (SELECT u_key FROM u WHERE t.t_val <= u.u_val + 1000) "
          "FROM t",
          maxBatchRows);
    }
  }
}

// Verifies that HashProbe loads LazyVector and Dictionary(LazyVector) probe
// payload columns (VARCHAR / VARBINARY / TIMESTAMP) before wrapping output
// batches when results_.atEnd() becomes true while a tracker still holds a
// pending input row (deferring finish() to the next getOutput() call).
TEST_F(HashJoinTest, leftSemiDeferredFlushWithLazyPayloads) {
  struct ProbeRow {
    std::optional<std::string> key;
    Timestamp ts;
    std::optional<std::string> str;
    std::optional<std::string> bin;
    std::optional<Timestamp> payloadTs;
  };

  auto buildVector = makeRowVector(
      {"u_key", "u_ts", "u_str"},
      {
          makeNullableFlatVector<std::string>(
              {"k0_2",
               "k0_2",
               "k0_3",
               "k0_3",
               "k0_3",
               "k1",
               "k2",
               "k3",
               std::nullopt}),
          makeFlatVector<Timestamp>(
              {Timestamp(10, 0),
               Timestamp(20, 0),
               Timestamp(10, 0),
               Timestamp(20, 0),
               Timestamp(30, 0),
               Timestamp(100, 0),
               Timestamp(200, 0),
               Timestamp(300, 0),
               Timestamp(50, 0)}),
          makeNullableFlatVector<std::string>(
              {"u_str_0_non_null",
               std::nullopt,
               "u_str_2_non_null",
               std::nullopt,
               "u_str_4_non_null",
               "u_str_k1_non_null",
               std::nullopt,
               "u_str_k3_non_null",
               std::nullopt}),
      });

  // Batch 1 (2 rows): triggers results_.atEnd() == true with numPassed == 1 on
  // maxBatchRows = 1.
  // Batch 2 (3 rows, k0_2 has 2 build matches): triggers results_.atEnd() ==
  // true with numPassed == 2 on maxBatchRows = 2.
  // Batch 3 (4 rows, k0_3 has 3 build matches): triggers results_.atEnd() ==
  // true with numPassed == 3 on maxBatchRows = 3.
  // Batch 4 (4 rows): covers misses, filter failures, NULL probe keys, and
  // null-aware NULL vs FALSE outcomes.
  const std::vector<std::vector<ProbeRow>> batchRowsList = {
      {
          {"k1",
           Timestamp(50, 123),
           "b1_r0_long_varchar_payload_value",
           "b1_r0_long_varbinary_payload",
           Timestamp(1001, 11)},
          {"k2",
           Timestamp(50, 456),
           std::nullopt,
           "b1_r1_long_varbinary_payload",
           Timestamp(1002, 22)},
      },
      {
          {"k0_2",
           Timestamp(15, 0),
           "b2_r0_long_varchar_payload_value",
           "b2_r0_long_varbinary_payload",
           Timestamp(2001, 33)},
          {"k1",
           Timestamp(60, 0),
           "b2_r1_long_varchar_payload_value",
           std::nullopt,
           Timestamp(2002, 44)},
          {"k2",
           Timestamp(70, 0),
           std::nullopt,
           "b2_r2_long_varbinary_payload",
           std::nullopt},
      },
      {
          {"k0_3",
           Timestamp(25, 0),
           "b3_r0_long_varchar_payload_value",
           "b3_r0_long_varbinary_payload",
           Timestamp(3001, 55)},
          {"k1",
           Timestamp(80, 0),
           "b3_r1_long_varchar_payload_value",
           "b3_r1_long_varbinary_payload",
           Timestamp(3002, 66)},
          {"k2",
           Timestamp(90, 0),
           std::nullopt,
           "b3_r2_long_varbinary_payload",
           Timestamp(3003, 77)},
          {"k3",
           Timestamp(100, 0),
           "b3_r3_long_varchar_payload_value",
           "b3_r3_long_varbinary_payload",
           Timestamp(3004, 88)},
      },
      {
          {"k1",
           Timestamp(500, 0),
           "b4_r0_long_varchar_payload_value",
           "b4_r0_long_varbinary_payload",
           Timestamp(4001, 11)},
          {"miss_a",
           Timestamp(5, 0),
           std::nullopt,
           "b4_r1_long_varbinary_payload",
           Timestamp(4002, 22)},
          {"k2",
           Timestamp(50, 0),
           "b4_r2_long_varchar_fails_filter",
           "b4_r2_long_varbinary_payload",
           Timestamp(4003, 33)},
          {std::nullopt,
           Timestamp(5, 0),
           std::nullopt,
           "b4_r3_long_varbinary_payload",
           Timestamp(4004, 44)},
      },
  };

  std::vector<ProbeRow> allProbeRows;
  for (const auto& batch : batchRowsList) {
    allProbeRows.insert(allProbeRows.end(), batch.begin(), batch.end());
  }

  auto makeBatchVector = [&](const std::vector<ProbeRow>& rows) {
    const vector_size_t size = static_cast<vector_size_t>(rows.size());
    std::vector<std::optional<std::string>> keys;
    std::vector<Timestamp> tss;
    std::vector<std::optional<std::string>> strs;
    std::vector<std::optional<std::string>> bins;
    std::vector<std::optional<Timestamp>> payloadTss;
    keys.reserve(size);
    tss.reserve(size);
    strs.reserve(size);
    bins.reserve(size);
    payloadTss.reserve(size);
    for (const auto& r : rows) {
      keys.push_back(r.key);
      tss.push_back(r.ts);
      strs.push_back(r.str);
      bins.push_back(r.bin);
      payloadTss.push_back(r.payloadTs);
    }

    // Build Dictionary(LazyVector) columns with an unused sentinel at index 0
    // and reversed data at [1..size] so loading only the first output batch's
    // index would leave the deferred last row unloaded.
    std::vector<std::optional<std::string>> dictStrBase(size + 1);
    std::vector<std::optional<std::string>> dictBinBase(size + 1);
    std::vector<std::optional<Timestamp>> dictTsBase(size + 1);
    dictStrBase[0] = "unused_sentinel_varchar_value";
    dictBinBase[0] = "unused_sentinel_varbinary_value";
    dictTsBase[0] = Timestamp(9999, 999);
    for (vector_size_t i = 0; i < size; ++i) {
      dictStrBase[size - i] = strs[i];
      dictBinBase[size - i] = bins[i];
      dictTsBase[size - i] = payloadTss[i];
    }
    auto reversedIndices =
        makeIndices(size, [size](vector_size_t i) { return size - i; });

    auto lazyStr = VectorFuzzer::wrapInLazyVector(
        makeNullableFlatVector<std::string>(strs));
    auto lazyBin = VectorFuzzer::wrapInLazyVector(
        makeNullableFlatVector<std::string>(bins, VARBINARY()));
    auto lazyPayloadTs = VectorFuzzer::wrapInLazyVector(
        makeNullableFlatVector<Timestamp>(payloadTss));

    auto dictOverLazyStr = BaseVector::wrapInDictionary(
        nullptr,
        reversedIndices,
        size,
        VectorFuzzer::wrapInLazyVector(
            makeNullableFlatVector<std::string>(dictStrBase)));
    auto dictOverLazyBin = BaseVector::wrapInDictionary(
        nullptr,
        reversedIndices,
        size,
        VectorFuzzer::wrapInLazyVector(
            makeNullableFlatVector<std::string>(dictBinBase, VARBINARY())));
    auto dictOverLazyTs = BaseVector::wrapInDictionary(
        nullptr,
        reversedIndices,
        size,
        VectorFuzzer::wrapInLazyVector(
            makeNullableFlatVector<Timestamp>(dictTsBase)));

    return makeRowVector(
        {"t_key",
         "t_ts",
         "t_str",
         "t_bin",
         "t_payload_ts",
         "t_dict_str",
         "t_dict_bin",
         "t_dict_ts"},
        {
            makeNullableFlatVector<std::string>(keys),
            makeFlatVector<Timestamp>(tss),
            std::move(lazyStr),
            std::move(lazyBin),
            std::move(lazyPayloadTs),
            std::move(dictOverLazyStr),
            std::move(dictOverLazyBin),
            std::move(dictOverLazyTs),
        });
  };

  auto makeProbeBatches = [&](const std::vector<std::vector<ProbeRow>>& list) {
    std::vector<RowVectorPtr> vectors;
    vectors.reserve(list.size());
    for (const auto& batch : list) {
      vectors.push_back(makeBatchVector(batch));
    }
    return vectors;
  };

  auto buildExpected =
      [&](const std::vector<size_t>& rowIndices,
          const std::optional<std::vector<std::optional<bool>>>& matches =
              std::nullopt,
          const std::optional<std::vector<std::optional<std::string>>>& uStrs =
              std::nullopt) {
        std::vector<std::optional<std::string>> keys;
        std::vector<std::optional<std::string>> strs;
        std::vector<std::optional<std::string>> bins;
        std::vector<std::optional<Timestamp>> payloadTss;
        for (size_t idx : rowIndices) {
          const auto& r = allProbeRows[idx];
          keys.push_back(r.key);
          strs.push_back(r.str);
          bins.push_back(r.bin);
          payloadTss.push_back(r.payloadTs);
        }
        std::vector<std::string> names = {
            "t_key",
            "t_str",
            "t_bin",
            "t_payload_ts",
            "t_dict_str",
            "t_dict_bin",
            "t_dict_ts"};
        std::vector<VectorPtr> children = {
            makeNullableFlatVector<std::string>(keys),
            makeNullableFlatVector<std::string>(strs),
            makeNullableFlatVector<std::string>(bins, VARBINARY()),
            makeNullableFlatVector<Timestamp>(payloadTss),
            makeNullableFlatVector<std::string>(strs),
            makeNullableFlatVector<std::string>(bins, VARBINARY()),
            makeNullableFlatVector<Timestamp>(payloadTss),
        };
        if (matches.has_value()) {
          BOLT_CHECK_EQ(matches->size(), rowIndices.size());
          names.emplace_back("match");
          children.push_back(makeNullableFlatVector<bool>(*matches));
        }
        if (uStrs.has_value()) {
          BOLT_CHECK_EQ(uStrs->size(), rowIndices.size());
          names.emplace_back("u_str");
          children.push_back(makeNullableFlatVector<std::string>(*uStrs));
        }
        return makeRowVector(names, children);
      };

  auto runAndVerify = [&](core::JoinType joinType,
                          bool nullAware,
                          const std::string& filter,
                          const std::vector<std::string>& outputLayout,
                          const std::vector<std::vector<ProbeRow>>& inputs,
                          const RowVectorPtr& expected,
                          int32_t maxBatchRows,
                          bool serialExecution) {
    SCOPED_TRACE(fmt::format(
        "joinType={} nullAware={} filter={} maxBatchRows={} serial={}",
        core::joinTypeName(joinType),
        nullAware,
        filter,
        maxBatchRows,
        serialExecution));
    auto probeVectors = makeProbeBatches(inputs);
    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .values(probeVectors)
                    .hashJoin(
                        {"t_key"},
                        {"u_key"},
                        PlanBuilder(planNodeIdGenerator)
                            .values({buildVector})
                            .planNode(),
                        filter,
                        outputLayout,
                        joinType,
                        nullAware)
                    .planNode();

    CursorParameters params;
    params.planNode = plan;
    params.maxDrivers = 1;
    params.serialExecution = serialExecution;
    params.copyResult = !serialExecution;
    params.queryCtx = serialExecution
        ? core::QueryCtx::create()
        : core::QueryCtx::create(driverExecutor_.get());
    params.queryCtx->testingOverrideConfigUnsafe(
        {{core::QueryConfig::kPreferredOutputBatchRows,
          std::to_string(maxBatchRows)},
         {core::QueryConfig::kMaxOutputBatchRows,
          std::to_string(maxBatchRows)}});

    auto cursor = TaskCursor::create(params);
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      auto output = cursor->current();
      ASSERT_GT(output->size(), 0);
      ASSERT_LE(output->size(), maxBatchRows);
      output->validate({});

      std::vector<VectorPtr> flattenedChildren = output->children();
      for (auto& child : flattenedChildren) {
        BaseVector::flattenVector(child);
        child->validate({});
      }
      results.push_back(std::make_shared<RowVector>(
          pool(),
          output->type(),
          nullptr,
          output->size(),
          std::move(flattenedChildren)));
    }
    ASSERT_TRUE(assertEqualResults({expected}, results));
  };

  const std::vector<std::string> semiFilterLayout = {
      "t_key",
      "t_str",
      "t_bin",
      "t_payload_ts",
      "t_dict_str",
      "t_dict_bin",
      "t_dict_ts"};
  const std::vector<std::string> semiProjectLayout = {
      "t_key",
      "t_str",
      "t_bin",
      "t_payload_ts",
      "t_dict_str",
      "t_dict_bin",
      "t_dict_ts",
      "match"};
  const std::vector<size_t> allRowIndices = {
      0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};

  const auto expectedTsSemiFilter =
      buildExpected({0, 1, 2, 3, 4, 5, 6, 7, 8, 11});
  const auto expectedTsSemiProject = buildExpected(
      allRowIndices,
      std::vector<std::optional<bool>>{
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          false,
          false,
          true,
          false});
  const auto expectedTsSemiProjectNullAware = buildExpected(
      allRowIndices,
      std::vector<std::optional<bool>>{
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          false,
          std::nullopt,
          true,
          std::nullopt});

  const auto expectedStrSemiFilter =
      buildExpected({0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
  const auto expectedStrSemiProject = buildExpected(
      allRowIndices,
      std::vector<std::optional<bool>>{
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          false,
          false,
          false});
  const auto expectedStrSemiProjectNullAware = buildExpected(
      allRowIndices,
      std::vector<std::optional<bool>>{
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          true,
          std::nullopt,
          false,
          std::nullopt});

  for (int32_t maxBatchRows : {1, 2, 3}) {
    for (bool serialExecution : {true, false}) {
      if (!serialExecution && maxBatchRows != 1) {
        continue;
      }
      runAndVerify(
          core::JoinType::kLeftSemiFilter,
          false,
          "t_ts <= u_ts",
          semiFilterLayout,
          batchRowsList,
          expectedTsSemiFilter,
          maxBatchRows,
          serialExecution);
      runAndVerify(
          core::JoinType::kLeftSemiProject,
          false,
          "t_ts <= u_ts",
          semiProjectLayout,
          batchRowsList,
          expectedTsSemiProject,
          maxBatchRows,
          serialExecution);
      runAndVerify(
          core::JoinType::kLeftSemiProject,
          true,
          "t_ts <= u_ts",
          semiProjectLayout,
          batchRowsList,
          expectedTsSemiProjectNullAware,
          maxBatchRows,
          serialExecution);

      runAndVerify(
          core::JoinType::kLeftSemiFilter,
          false,
          "t_str IS NULL OR u_str IS NOT NULL",
          semiFilterLayout,
          batchRowsList,
          expectedStrSemiFilter,
          maxBatchRows,
          serialExecution);
      runAndVerify(
          core::JoinType::kLeftSemiProject,
          false,
          "t_str IS NULL OR u_str IS NOT NULL",
          semiProjectLayout,
          batchRowsList,
          expectedStrSemiProject,
          maxBatchRows,
          serialExecution);
      runAndVerify(
          core::JoinType::kLeftSemiProject,
          true,
          "t_str IS NULL OR u_str IS NOT NULL",
          semiProjectLayout,
          batchRowsList,
          expectedStrSemiProjectNullAware,
          maxBatchRows,
          serialExecution);
    }
  }

  // Also verify NoMatchDetector deferred flush when results_.atEnd() becomes
  // true while lastMissedRow is still carried forward at maxBatchRows = 1.
  const std::vector<std::vector<ProbeRow>> leftJoinBatches = {{
      allProbeRows[9], // k1, ts=500 -> fails filter, carried in lastMissedRow
      allProbeRows[8], // k3, ts=100 -> passes filter, fills maxBatchRows = 1
  }};
  const auto expectedLeftJoin = buildExpected(
      {8, 9},
      std::nullopt,
      std::vector<std::optional<std::string>>{
          "u_str_k3_non_null", std::nullopt});
  runAndVerify(
      core::JoinType::kLeft,
      false,
      "t_ts <= u_ts",
      {"t_key",
       "t_str",
       "t_bin",
       "t_payload_ts",
       "t_dict_str",
       "t_dict_bin",
       "t_dict_ts",
       "u_str"},
      leftJoinBatches,
      expectedLeftJoin,
      /*maxBatchRows=*/1,
      /*serialExecution=*/true);
}

// Verifies that null-aware LeftSemiProject loads LazyVector and
// Dictionary(LazyVector) filter-only probe columns before partial filter
// evaluation or row-by-row ConstantVector wrapping across null-key/all-build
// rows.
TEST_F(HashJoinTest, nullAwareSemiJoinWithLazyFilterInput) {
  auto makeReversedDictOverLazyStr =
      [&](const std::vector<std::optional<std::string>>& values) {
        const vector_size_t size = static_cast<vector_size_t>(values.size());
        std::vector<std::optional<std::string>> baseVals(size + 1);
        baseVals[0] = "unused_sentinel_str";
        for (vector_size_t i = 0; i < size; ++i) {
          baseVals[size - i] = values[i];
        }
        auto indices =
            makeIndices(size, [size](vector_size_t i) { return size - i; });
        return BaseVector::wrapInDictionary(
            nullptr,
            indices,
            size,
            VectorFuzzer::wrapInLazyVector(
                makeNullableFlatVector<std::string>(baseVals)));
      };

  auto verifyCase =
      [&](const std::function<RowVectorPtr()>& makeProbeBatch,
          const RowVectorPtr& buildVector,
          const std::vector<std::optional<std::string>>& expectedKeys,
          const std::vector<std::optional<std::string>>& expectedBins,
          const std::vector<std::optional<bool>>& expectedMatches) {
        auto expected = makeRowVector(
            {"t_key", "t_bin", "match"},
            {
                makeNullableFlatVector<std::string>(expectedKeys),
                makeNullableFlatVector<std::string>(expectedBins, VARBINARY()),
                makeNullableFlatVector<bool>(expectedMatches),
            });

        for (int32_t maxBatchRows : {1, 2, 3}) {
          SCOPED_TRACE(fmt::format("maxBatchRows={}", maxBatchRows));
          auto probeVector = makeProbeBatch();
          auto planNodeIdGenerator =
              std::make_shared<core::PlanNodeIdGenerator>();
          auto plan = PlanBuilder(planNodeIdGenerator)
                          .values({probeVector})
                          .hashJoin(
                              {"t_key"},
                              {"u_key"},
                              PlanBuilder(planNodeIdGenerator)
                                  .values({buildVector})
                                  .planNode(),
                              "t_str IS NULL OR u_str IS NOT NULL",
                              {"t_key", "t_bin", "match"},
                              core::JoinType::kLeftSemiProject,
                              /*nullAware=*/true)
                          .planNode();

          CursorParameters params;
          params.planNode = plan;
          params.maxDrivers = 1;
          params.serialExecution = true;
          params.copyResult = false;
          params.queryCtx = core::QueryCtx::create();
          params.queryCtx->testingOverrideConfigUnsafe(
              {{core::QueryConfig::kPreferredOutputBatchRows,
                std::to_string(maxBatchRows)},
               {core::QueryConfig::kMaxOutputBatchRows,
                std::to_string(maxBatchRows)}});

          auto cursor = TaskCursor::create(params);
          std::vector<RowVectorPtr> results;
          while (cursor->moveNext()) {
            auto output = cursor->current();
            ASSERT_GT(output->size(), 0);
            ASSERT_LE(output->size(), maxBatchRows);
            output->validate({});
            std::vector<VectorPtr> flattenedChildren = output->children();
            for (auto& child : flattenedChildren) {
              BaseVector::flattenVector(child);
              child->validate({});
            }
            results.push_back(std::make_shared<RowVector>(
                pool(),
                output->type(),
                nullptr,
                output->size(),
                std::move(flattenedChildren)));
          }
          ASSERT_TRUE(assertEqualResults({expected}, results));
        }
      };

  // Case 1: filterInputRows_ selects only row 0 ("k1"), while rows 1 ("miss")
  // and 2 (NULL) are evaluated later in evalFilterForNullAwareJoin against
  // u_str = NULL rows.
  {
    auto buildVector = makeRowVector(
        {"u_key", "u_str"},
        {
            makeNullableFlatVector<std::string>({"k1", std::nullopt}),
            makeNullableFlatVector<std::string>({std::nullopt, std::nullopt}),
        });
    const std::vector<std::optional<std::string>> keys = {
        "k1", "miss", std::nullopt};
    const std::vector<std::optional<std::string>> bins = {
        "bin_payload_row0_long_value",
        "bin_payload_row1_long_value",
        "bin_payload_row2_long_value"};
    const std::vector<std::optional<std::string>> filterStrs = {
        "probe_str_non_null_0", std::nullopt, "probe_str_non_null_2"};

    verifyCase(
        [&]() {
          return makeRowVector(
              {"t_key", "t_str", "t_bin"},
              {
                  makeNullableFlatVector<std::string>(keys),
                  VectorFuzzer::wrapInLazyVector(
                      makeNullableFlatVector<std::string>(filterStrs)),
                  VectorFuzzer::wrapInLazyVector(
                      makeNullableFlatVector<std::string>(bins, VARBINARY())),
              });
        },
        buildVector,
        keys,
        bins,
        {false, std::nullopt, false});

    verifyCase(
        [&]() {
          return makeRowVector(
              {"t_key", "t_str", "t_bin"},
              {
                  makeNullableFlatVector<std::string>(keys),
                  makeReversedDictOverLazyStr(filterStrs),
                  VectorFuzzer::wrapInLazyVector(
                      makeNullableFlatVector<std::string>(bins, VARBINARY())),
              });
        },
        buildVector,
        keys,
        bins,
        {false, std::nullopt, false});
  }

  // Case 2: filterInputRows_ is empty (no probe row hits a non-null build
  // key), so applyFilterOnTableRowsForNullAwareJoin is the first consumer of
  // Dictionary(LazyVector) t_str across multiple rows.
  {
    const std::vector<std::optional<std::string>> keys = {
        "miss_a", "miss_b", std::nullopt};
    const std::vector<std::optional<std::string>> bins = {
        "bin_miss_a_long_payload",
        "bin_miss_b_long_payload",
        "bin_null_key_long_payload"};
    const std::vector<std::optional<std::string>> filterStrs = {
        "probe_str_non_null_0", std::nullopt, "probe_str_non_null_2"};

    auto makeEmptyMatchProbe = [&]() {
      return makeRowVector(
          {"t_key", "t_str", "t_bin"},
          {
              makeNullableFlatVector<std::string>(keys),
              makeReversedDictOverLazyStr(filterStrs),
              VectorFuzzer::wrapInLazyVector(
                  makeNullableFlatVector<std::string>(bins, VARBINARY())),
          });
    };

    auto buildAllNullStr = makeRowVector(
        {"u_key", "u_str"},
        {
            makeNullableFlatVector<std::string>({"k1", std::nullopt}),
            makeNullableFlatVector<std::string>({std::nullopt, std::nullopt}),
        });
    verifyCase(
        makeEmptyMatchProbe,
        buildAllNullStr,
        keys,
        bins,
        {false, std::nullopt, false});

    auto buildNonNullStr = makeRowVector(
        {"u_key", "u_str"},
        {
            makeNullableFlatVector<std::string>({"k1", std::nullopt}),
            makeNullableFlatVector<std::string>(
                {"u_non_null_0", "u_non_null_1"}),
        });
    verifyCase(
        makeEmptyMatchProbe,
        buildNonNullStr,
        keys,
        bins,
        {std::nullopt, std::nullopt, std::nullopt});
  }
}

TEST_F(HashJoinTest, combineSmallVectorsAfterFilter) {
  auto probeVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(
                1'000, [](auto row) { return row; }, nullEvery(400)),
            makeFlatVector<int64_t>(
                1'000, [](auto row) { return row * 10; }, nullEvery(400)),
        });
  });

  auto buildVectors = makeBatches(3, [&](auto /*unused*/) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                1'000,
                [](auto row) { return -100 + (row / 5); },
                nullEvery(300)),
            makeFlatVector<int64_t>(
                1'000,
                [](auto row) { return -1000 + (row / 5) * 10; },
                nullEvery(300)),
        });
  });

  std::shared_ptr<TempFilePath> probeFile = TempFilePath::create();
  writeToFile(probeFile->getPath(), probeVectors);

  std::shared_ptr<TempFilePath> buildFile = TempFilePath::create();
  writeToFile(buildFile->getPath(), buildVectors);

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);
  core::PlanNodeId probeScanId;
  core::PlanNodeId buildScanId;
  core::PlanNodeId joinNodeId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

  auto verifyJoin = [&](int maxExpectedVectors,
                        core::JoinType joinType,
                        const std::string& refQuery,
                        bool nullAware = false,
                        bool flipJoinSide = false) {
    std::vector<std::string> output = {"t0", "t1"};
    if (joinType == core::JoinType::kLeftSemiProject) {
      output.emplace_back("match");
    }
    auto plan = PlanBuilder(planNodeIdGenerator)
                    .tableScan(asRowType(probeVectors[0]->type()))
                    .capturePlanNodeId(probeScanId)
                    .hashJoin(
                        {"t0"},
                        {"u0"},
                        PlanBuilder(planNodeIdGenerator)
                            .tableScan(asRowType(buildVectors[0]->type()))
                            .capturePlanNodeId(buildScanId)
                            .planNode(),
                        "(t1 + u1) % 3 = 0",
                        output,
                        joinType,
                        nullAware)
                    .capturePlanNodeId(joinNodeId)
                    .planNode();

    SplitInput splitInput = {
        {probeScanId,
         {exec::Split(makeHiveConnectorSplit(probeFile->getPath()))}},
        {buildScanId,
         {exec::Split(makeHiveConnectorSplit(buildFile->getPath()))}},
    };
    if (flipJoinSide) {
      plan = flipJoinSides(plan);
    }
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .planNode(plan)
        .inputSplits(splitInput)
        .checkSpillStats(false)
        .config(core::QueryConfig::kPreferredOutputBatchRows, "1000")
        .referenceQuery(refQuery)
        .verifier([&](const std::shared_ptr<Task>& task, bool /*unused*/) {
          EXPECT_LE(
              toPlanStats(task->taskStats()).at(joinNodeId).outputVectors,
              maxExpectedVectors);
        })
        .run();
  };

  {
    SCOPED_TRACE("inner join");
    verifyJoin(
        3,
        core::JoinType::kInner,
        "SELECT t0, t1 FROM t, u WHERE t0 = u0 AND (t1 + u1) % 3 = 0");
  }
  {
    SCOPED_TRACE("full join");
    verifyJoin(
        8,
        core::JoinType::kFull,
        "SELECT t0, t1 FROM t FULL OUTER JOIN u ON t0 = u0 AND (t1 + u1) % 3 = 0");
  }
  {
    SCOPED_TRACE("left join");
    verifyJoin(
        5,
        core::JoinType::kLeft,
        "SELECT t0, t1 FROM t LEFT JOIN u ON t0 = u0 AND (t1 + u1) % 3 = 0");
  }
  {
    SCOPED_TRACE("semi project join");
    verifyJoin(
        3,
        core::JoinType::kLeftSemiProject,
        "SELECT t0, t1, EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0) FROM t");
    verifyJoin(
        3,
        core::JoinType::kLeftSemiProject,
        "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0) FROM t",
        true);
    verifyJoin(
        3,
        core::JoinType::kLeftSemiProject,
        "SELECT t0, t1, EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0) FROM t",
        false,
        true);
  }
  {
    SCOPED_TRACE("semi filter join");
    verifyJoin(
        3,
        core::JoinType::kLeftSemiFilter,
        "SELECT t0, t1 FROM t WHERE EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0)");
    verifyJoin(
        3,
        core::JoinType::kLeftSemiFilter,
        "SELECT t0, t1 FROM t WHERE EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0)",
        false,
        true);
  }
  {
    SCOPED_TRACE("anti join");
    verifyJoin(
        3,
        core::JoinType::kAnti,
        "SELECT t0, t1 FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0)");
    verifyJoin(
        3,
        core::JoinType::kAnti,
        "SELECT t0, t1 FROM t WHERE t0 NOT IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0)",
        true);
  }
}

/// Regression test for the dictionary vector corruption bug that caused
/// Velox PR #12711 to revert PR #11739. Exercises RIGHT/LEFT/FULL/INNER JOIN
/// with dictionary-encoded probe columns (including StringView and reversed
/// bool filter column), duplicate build keys, small batch size to force
/// multiple accumulation iterations, and a bare probe bool filter to exercise
/// filterResult_[0] aliasing outputRowMapping_.
TEST_F(HashJoinTest, outputBatchCombineWithDictionary) {
  std::vector<RowVectorPtr> buildVectors = makeBatches(1, [&](auto) {
    return makeRowVector(
        {"u0", "u1", "u2"},
        {
            makeFlatVector<int32_t>(2'000, [](auto row) { return row % 500; }),
            makeFlatVector<StringView>(
                2'000,
                [](auto row) {
                  return StringView::makeInline(fmt::format("bv{}", row % 100));
                }),
            makeFlatVector<int64_t>(
                2'000, [](auto row) { return row * 10; }, nullEvery(50)),
        });
  });

  std::vector<RowVectorPtr> probeVectors = makeBatches(1, [&](auto) {
    auto indices = makeIndices(3'000, [](auto row) { return row; });
    auto reversedIndices =
        makeIndices(3'000, [](auto row) { return 2'999 - row; });
    return makeRowVector(
        {"t0", "t1", "t2", "t3"},
        {
            wrapInDictionary(
                indices,
                3'000,
                makeFlatVector<int32_t>(
                    3'000, [](auto row) { return row % 700; })),
            wrapInDictionary(
                indices,
                3'000,
                makeFlatVector<StringView>(
                    3'000,
                    [](auto row) {
                      return StringView::makeInline(
                          fmt::format("pv{}", row % 200));
                    })),
            wrapInDictionary(
                reversedIndices,
                3'000,
                makeFlatVector<int64_t>(
                    3'000, [](auto row) { return row * 7; }, nullEvery(30))),
            wrapInDictionary(
                reversedIndices,
                3'000,
                makeFlatVector<bool>(
                    3'000, [](auto row) { return row % 5 != 0; })),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  auto runTest = [&](core::JoinType joinType,
                     const std::string& filter,
                     const std::string& refQuery) {
    HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
        .numDrivers(numDrivers_)
        .probeVectors(std::vector<RowVectorPtr>(probeVectors))
        .buildVectors(std::vector<RowVectorPtr>(buildVectors))
        .probeKeys({"t0"})
        .buildKeys({"u0"})
        .joinType(joinType)
        .joinFilter(filter)
        .joinOutputLayout({"t0", "t1", "u1"})
        .config(core::QueryConfig::kPreferredOutputBatchRows, "100")
        .referenceQuery(refQuery)
        .checkSpillStats(false)
        .run();
  };

  {
    SCOPED_TRACE("right join with filter and string columns");
    runTest(
        core::JoinType::kRight,
        "t3 AND (t2 + u2) % 7 = 0",
        "SELECT t0, t1, u1 FROM t RIGHT JOIN u ON t0 = u0 AND t3 AND (t2 + u2) % 7 = 0");
  }
  {
    SCOPED_TRACE("left join with filter and string columns");
    runTest(
        core::JoinType::kLeft,
        "t3 AND (t2 + u2) % 7 = 0",
        "SELECT t0, t1, u1 FROM t LEFT JOIN u ON t0 = u0 AND t3 AND (t2 + u2) % 7 = 0");
  }
  {
    SCOPED_TRACE("full join with filter and string columns");
    runTest(
        core::JoinType::kFull,
        "t3 AND (t2 + u2) % 7 = 0",
        "SELECT t0, t1, u1 FROM t FULL OUTER JOIN u ON t0 = u0 AND t3 AND (t2 + u2) % 7 = 0");
  }
  {
    SCOPED_TRACE("inner join with filter and string columns");
    runTest(
        core::JoinType::kInner,
        "t3 AND (t2 + u2) % 7 = 0",
        "SELECT t0, t1, u1 FROM t, u WHERE t0 = u0 AND t3 AND (t2 + u2) % 7 = 0");
  }
  {
    SCOPED_TRACE("inner join with bare bool probe filter");
    runTest(
        core::JoinType::kInner,
        "t3",
        "SELECT t0, t1, u1 FROM t, u WHERE t0 = u0 AND t3");
  }
  {
    SCOPED_TRACE("left join with bare bool probe filter");
    runTest(
        core::JoinType::kLeft,
        "t3",
        "SELECT t0, t1, u1 FROM t LEFT JOIN u ON t0 = u0 AND t3");
  }
}

TEST_F(HashJoinTest, outputBatchCombineWithNullAwareLeftSemiProject) {
  auto buildVectors = makeBatches(1, [&](auto) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                2'000, [](auto row) { return row % 500; }, nullEvery(50)),
            makeFlatVector<int64_t>(
                2'000, [](auto row) { return row * 3; }, nullEvery(70)),
        });
  });

  auto probeVectors = makeBatches(1, [&](auto) {
    auto indices = makeIndices(3'000, [](auto row) { return row; });
    return makeRowVector(
        {"t0", "t1"},
        {
            wrapInDictionary(
                indices,
                3'000,
                makeFlatVector<int32_t>(
                    3'000, [](auto row) { return row % 700; })),
            makeFlatVector<int64_t>(
                3'000, [](auto row) { return row * 7; }, nullEvery(30)),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
      .numDrivers(numDrivers_)
      .probeVectors(std::vector<RowVectorPtr>(probeVectors))
      .buildVectors(std::vector<RowVectorPtr>(buildVectors))
      .probeKeys({"t0"})
      .buildKeys({"u0"})
      .joinType(core::JoinType::kLeftSemiProject)
      .nullAware(true)
      .joinFilter("u0 IS NULL OR (t1 + u1) % 7 = 0")
      .joinOutputLayout({"t0", "t1", "match"})
      .config(core::QueryConfig::kPreferredOutputBatchRows, "100")
      .referenceQuery(
          "SELECT t0, t1, CASE WHEN EXISTS (SELECT 1 FROM u WHERE u0 = t0 AND "
          "(u0 IS NULL OR (t1 + u1) % 7 = 0)) THEN true "
          "WHEN EXISTS (SELECT 1 FROM u WHERE u0 IS NULL) THEN NULL "
          "ELSE false END FROM t")
      .checkSpillStats(false)
      .run();
}

TEST_F(HashJoinTest, outputBatchCombineCarryoverBoundary) {
  auto probeVectors = makeBatches(1, [&](auto) {
    return makeRowVector(
        {"t0", "t1"},
        {
            makeFlatVector<int32_t>(
                60, [](auto row) { return row % 15; }, nullEvery(11)),
            makeFlatVector<int64_t>(
                60, [](auto row) { return row * 5; }, nullEvery(13)),
        });
  });

  auto buildVectors = makeBatches(1, [&](auto) {
    return makeRowVector(
        {"u0", "u1"},
        {
            makeFlatVector<int32_t>(
                60, [](auto row) { return row % 12; }, nullEvery(9)),
            makeFlatVector<int64_t>(
                60, [](auto row) { return row * 3; }, nullEvery(7)),
        });
  });

  createDuckDbTable("t", probeVectors);
  createDuckDbTable("u", buildVectors);

  for (const auto& batchRows : {"1", "2", "3", "7"}) {
    SCOPED_TRACE(fmt::format("preferredOutputBatchRows={}", batchRows));
    auto runCase = [&](core::JoinType joinType,
                       bool nullAware,
                       std::vector<std::string> outputLayout,
                       const std::string& refQuery) {
      HashJoinBuilder(*pool_, duckDbQueryRunner_, driverExecutor_.get())
          .numDrivers(numDrivers_)
          .probeVectors(std::vector<RowVectorPtr>(probeVectors))
          .buildVectors(std::vector<RowVectorPtr>(buildVectors))
          .probeKeys({"t0"})
          .buildKeys({"u0"})
          .joinType(joinType)
          .nullAware(nullAware)
          .joinFilter("(t1 + u1) % 3 = 0")
          .joinOutputLayout(std::move(outputLayout))
          .config(core::QueryConfig::kPreferredOutputBatchRows, batchRows)
          .referenceQuery(refQuery)
          .checkSpillStats(false)
          .run();
    };

    runCase(
        core::JoinType::kLeft,
        false,
        {"t0", "t1"},
        "SELECT t0, t1 FROM t LEFT JOIN u ON t0 = u0 AND (t1 + u1) % 3 = 0");
    runCase(
        core::JoinType::kFull,
        false,
        {"t0", "t1"},
        "SELECT t0, t1 FROM t FULL OUTER JOIN u ON t0 = u0 AND (t1 + u1) % 3 = 0");
    runCase(
        core::JoinType::kAnti,
        false,
        {"t0", "t1"},
        "SELECT t0, t1 FROM t WHERE NOT EXISTS (SELECT * FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0)");
    runCase(
        core::JoinType::kAnti,
        true,
        {"t0", "t1"},
        "SELECT t0, t1 FROM t WHERE t0 NOT IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0)");
    runCase(
        core::JoinType::kLeftSemiFilter,
        false,
        {"t0", "t1"},
        "SELECT t0, t1 FROM t WHERE EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0)");
    runCase(
        core::JoinType::kLeftSemiProject,
        false,
        {"t0", "t1", "match"},
        "SELECT t0, t1, EXISTS (SELECT u0 FROM u WHERE t0 = u0 AND (t1 + u1) % 3 = 0) FROM t");
    runCase(
        core::JoinType::kLeftSemiProject,
        true,
        {"t0", "t1", "match"},
        "SELECT t0, t1, t0 IN (SELECT u0 FROM u WHERE (t1 + u1) % 3 = 0) FROM t");
  }
}

TEST_F(HashJoinTest, mixedGroupedExecutionMultipleSplitGroupsSingleDriver) {
  constexpr int32_t kNumGroups = 4;
  std::vector<RowVectorPtr> probeByGroup = {
      makeRowVector(
          {"t0", "t1"},
          {makeNullableFlatVector<int32_t>({0, 4, std::nullopt, 8}),
           makeFlatVector<int64_t>({10, 11, 12, 13})}),
      makeRowVector(
          {"t0", "t1"},
          {makeNullableFlatVector<int32_t>({1, 5, 1}),
           makeFlatVector<int64_t>({20, 21, 22})}),
      makeRowVector(
          {"t0", "t1"},
          {makeNullableFlatVector<int32_t>({2, 6, std::nullopt}),
           makeFlatVector<int64_t>({30, 31, 32})}),
      makeRowVector(
          {"t0", "t1"},
          {makeNullableFlatVector<int32_t>({3, 7, 11}),
           makeFlatVector<int64_t>({40, 41, 42})}),
  };

  auto buildVector = makeRowVector(
      {"u0", "u1"},
      {makeNullableFlatVector<int32_t>({0, 1, 1, 3, 4, 7, std::nullopt}),
       makeFlatVector<int64_t>({100, 101, 102, 103, 104, 105, 106})});

  // Partition build rows by key % kNumGroups for the unmixed grouped check.
  std::vector<RowVectorPtr> buildByGroup = {
      makeRowVector(
          {"u0", "u1"},
          {makeNullableFlatVector<int32_t>({0, 4, std::nullopt}),
           makeFlatVector<int64_t>({100, 104, 106})}),
      makeRowVector(
          {"u0", "u1"},
          {makeNullableFlatVector<int32_t>({1, 1}),
           makeFlatVector<int64_t>({101, 102})}),
      RowVector::createEmpty(buildVector->type(), pool()),
      makeRowVector(
          {"u0", "u1"},
          {makeNullableFlatVector<int32_t>({3, 7}),
           makeFlatVector<int64_t>({103, 105})}),
  };

  std::vector<std::shared_ptr<TempFilePath>> probeFiles;
  std::vector<std::shared_ptr<TempFilePath>> groupedBuildFiles;
  probeFiles.reserve(kNumGroups);
  groupedBuildFiles.reserve(kNumGroups);
  for (int32_t g = 0; g < kNumGroups; ++g) {
    probeFiles.push_back(TempFilePath::create());
    writeToFile(probeFiles.back()->path, {probeByGroup[g]});
    groupedBuildFiles.push_back(TempFilePath::create());
    writeToFile(groupedBuildFiles.back()->path, {buildByGroup[g]});
  }
  auto ungroupedBuildFile = TempFilePath::create();
  writeToFile(ungroupedBuildFile->path, {buildVector});

  createDuckDbTable("t", probeByGroup);
  createDuckDbTable("u", {buildVector});

  struct JoinTestCase {
    core::JoinType joinType;
    bool nullAware;
    std::string filter;
    std::vector<std::string> outputLayout;
    std::string referenceSql;
  };

  const std::vector<JoinTestCase> testCases = {
      {core::JoinType::kInner,
       false,
       "",
       {"t0", "t1", "u1"},
       "SELECT t.t0, t.t1, u.u1 FROM t INNER JOIN u ON t.t0 = u.u0"},
      {core::JoinType::kLeftSemiFilter,
       false,
       "",
       {"t0", "t1"},
       "SELECT t0, t1 FROM t WHERE EXISTS (SELECT 1 FROM u WHERE t.t0 = u.u0)"},
      {core::JoinType::kLeftSemiFilter,
       false,
       "t1 % 2 = 0 AND u1 > 101",
       {"t0", "t1"},
       "SELECT t0, t1 FROM t WHERE EXISTS "
       "(SELECT 1 FROM u WHERE t.t0 = u.u0 AND t.t1 % 2 = 0 AND u.u1 > 101)"},
      {core::JoinType::kLeftSemiProject,
       false,
       "",
       {"t0", "t1", "match"},
       "SELECT t0, t1, EXISTS (SELECT 1 FROM u WHERE t.t0 = u.u0) FROM t"},
      {core::JoinType::kLeftSemiProject,
       true,
       "",
       {"t0", "t1", "match"},
       "SELECT t0, t1, t0 IN (SELECT u0 FROM u) FROM t"},
  };

  for (const auto& testCase : testCases) {
    for (const bool mixedMode : {true, false}) {
      if (!mixedMode && testCase.nullAware) {
        continue;
      }
      for (const int32_t concurrentGroups : {1, kNumGroups}) {
        SCOPED_TRACE(fmt::format(
            "joinType={} nullAware={} mixedMode={} concurrentGroups={}",
            core::joinTypeName(testCase.joinType),
            testCase.nullAware,
            mixedMode,
            concurrentGroups));

        auto planNodeIdGenerator =
            std::make_shared<core::PlanNodeIdGenerator>();
        core::PlanNodeId probeScanId;
        core::PlanNodeId buildScanId;
        auto plan = PlanBuilder(planNodeIdGenerator)
                        .tableScan(asRowType(probeByGroup[0]->type()))
                        .capturePlanNodeId(probeScanId)
                        .hashJoin(
                            {"t0"},
                            {"u0"},
                            PlanBuilder(planNodeIdGenerator)
                                .tableScan(asRowType(buildVector->type()))
                                .capturePlanNodeId(buildScanId)
                                .planNode(),
                            testCase.filter,
                            testCase.outputLayout,
                            testCase.joinType,
                            testCase.nullAware)
                        .planNode();

        CursorParameters params;
        params.planNode = plan;
        params.maxDrivers = 1;
        params.executionStrategy = core::ExecutionStrategy::kGrouped;
        params.numSplitGroups = kNumGroups;
        params.numConcurrentSplitGroups = concurrentGroups;
        params.groupedExecutionLeafNodeIds = {probeScanId};
        if (!mixedMode) {
          params.groupedExecutionLeafNodeIds.insert(buildScanId);
        }

        auto cursor = TaskCursor::create(params);
        cursor->start();
        auto* task = cursor->task().get();

        for (int32_t g = 0; g < kNumGroups; ++g) {
          task->addSplit(
              probeScanId,
              exec::Split(makeHiveConnectorSplit(probeFiles[g]->path), g));
          task->noMoreSplitsForGroup(probeScanId, g);
        }
        task->noMoreSplits(probeScanId);

        if (mixedMode) {
          task->addSplit(
              buildScanId,
              exec::Split(makeHiveConnectorSplit(ungroupedBuildFile->path)));
        } else {
          for (int32_t g = 0; g < kNumGroups; ++g) {
            task->addSplit(
                buildScanId,
                exec::Split(
                    makeHiveConnectorSplit(groupedBuildFiles[g]->path), g));
            task->noMoreSplitsForGroup(buildScanId, g);
          }
        }
        task->noMoreSplits(buildScanId);

        std::vector<RowVectorPtr> results;
        while (cursor->moveNext()) {
          results.push_back(cursor->current());
        }
        ASSERT_TRUE(waitForTaskCompletion(task));
        assertResults(
            results,
            asRowType(plan->outputType()),
            testCase.referenceSql,
            duckDbQueryRunner_);
        results.clear();
        cursor.reset();
        waitForAllTasksToBeDeleted();
      }
    }
  }
}

} // namespace
