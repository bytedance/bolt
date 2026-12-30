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
 *
 * Tests memory reclamation and partition restoration during hash join probing.
 */

#include <array>
#include <condition_variable>
#include <future>
#include <thread>

#include <fmt/format.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/synchronization/Baton.h>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/common/testutil/TestValue.h"
#include "bolt/exec/HashJoinBridge.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/Spill.h"
#include "bolt/exec/tests/utils/ArbitratorTestUtil.h"
#include "bolt/exec/tests/utils/OperatorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/expression/EvalCtx.h"
#include "bolt/expression/Expr.h"

namespace bytedance::bolt::exec::test {
namespace {

uint64_t reclaimTaskMemory(Task& task) {
  memory::ScopedMemoryArbitrationContext arbitration;
  memory::MemoryReclaimer::Stats stats;
  return task.pool()->reclaim(0, 0, stats);
}

bool waitForFinishedDrivers(const Task& task, uint32_t count) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (task.numFinishedDrivers() < count) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

enum class RangeSpillTrigger {
  kBuildSpill,
  kProbeReclaim,
  kBridgeReclaim,
};

class HashProbeReclaimTest : public OperatorTestBase {
 protected:
  void testPartialLimit(
      bool reclaimAfterExit,
      core::JoinType joinType,
      int32_t hotKey = 0);
  void testLazyProbePayload(int32_t collectionKind, bool filtered = false);
  void testCancellationDuringOutputSpill(bool finalBuildOutput);

  void testReclaimAfterOutput(
      bool reclaimOnRestoredPartition,
      bool spillEnabled = true,
      bool hybridJoin = false,
      bool zeroPartitionBits = false,
      const std::string& maxSpillLevel = "");

  void testRangePartitionProbeSpill(
      RangeSpillTrigger trigger,
      core::JoinType joinType,
      const std::string& filter,
      const std::vector<std::string>& output,
      const std::string& sql,
      const std::string& rowBasedSpillMode = "");

  std::shared_ptr<core::QueryCtx> newSpillQuery(
      folly::Executor* executor = nullptr,
      std::unordered_map<std::string, std::string> configs = {},
      std::shared_ptr<memory::MemoryPool> queryPool = nullptr,
      folly::Executor* spillExecutor = nullptr) {
    configs.emplace(core::QueryConfig::kSpillEnabled, "true");
    configs.emplace(core::QueryConfig::kJoinSpillEnabled, "true");
    if (!queryPool) {
      queryPool = memory::memoryManager()->addRootPool(
          "", memory::kMaxMemory, memory::MemoryReclaimer::create());
    }
    return core::QueryCtx::create(
        executor,
        core::QueryConfig{std::move(configs)},
        {},
        nullptr,
        std::move(queryPool),
        spillExecutor);
  }

  void SetUp() override {
    OperatorTestBase::SetUp();
    filesystems::registerLocalFileSystem();
  }
};

void HashProbeReclaimTest::testRangePartitionProbeSpill(
    RangeSpillTrigger trigger,
    core::JoinType joinType,
    const std::string& filter,
    const std::vector<std::string>& output,
    const std::string& sql,
    const std::string& rowBasedSpillMode) {
  constexpr int32_t kBuildRows = 512;
  constexpr int32_t kProbeRows = 64;
  const std::string payload(4096, 'x');
  std::vector<RowVectorPtr> buildVectors;
  for (int32_t batch = 0; batch < 4; ++batch) {
    constexpr int32_t kBatchRows = kBuildRows / 4;
    buildVectors.push_back(makeRowVector(
        {"bk", "build_id", "payload"},
        {makeFlatVector<int64_t>(
             kBatchRows,
             [batch](auto row) {
               const auto global = batch * kBatchRows + row;
               return global < 480 ? 0 : (global - 480) % 4 + 1;
             }),
         makeFlatVector<int64_t>(
             kBatchRows,
             [batch](auto row) { return batch * kBatchRows + row; }),
         makeFlatVector<std::string>(kBatchRows, [&](auto row) {
           return fmt::format("{}-{}", payload, row);
         })}));
  }
  std::vector<RowVectorPtr> probeVectors;
  for (int32_t batch = 0; batch < 2; ++batch) {
    probeVectors.push_back(makeRowVector(
        {"pk", "probe_id"},
        {makeFlatVector<int64_t>(
             kProbeRows, [batch](auto row) { return (row + batch) % 8; }),
         makeFlatVector<int64_t>(kProbeRows, [batch](auto row) {
           return batch * kProbeRows + row;
         })}));
  }
  createDuckDbTable("probe", probeVectors);
  createDuckDbTable("build", buildVectors);

  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto spillDirectory = TempDirectoryPath::create();
  core::PlanNodeId joinId;
  CursorParameters params;
  params.planNode =
      PlanBuilder(idGenerator)
          .values(probeVectors)
          .hashJoin(
              {"pk"},
              {"bk"},
              PlanBuilder(idGenerator).values(buildVectors).planNode(),
              filter,
              output,
              joinType)
          .capturePlanNodeId(joinId)
          .planNode();
  params.serialExecution = true;
  params.spillDirectory = spillDirectory->path;
  std::unordered_map<std::string, std::string> configs{
      {core::QueryConfig::kSpillWriteBufferSize, "0"},
      {core::QueryConfig::kSpillNumPartitionBits, "2"},
      {core::QueryConfig::kMaxSpillFileSize, "1024"},
      {core::QueryConfig::kPreferredOutputBatchRows, "64"},
      {core::QueryConfig::kHashJoinSkewedPartitionEnabled, "true"}};
  if (!rowBasedSpillMode.empty()) {
    configs.emplace(core::QueryConfig::kRowBasedSpillMode, rowBasedSpillMode);
  }
  params.queryCtx = newSpillQuery(nullptr, std::move(configs));
  std::optional<TestScopedSpillInjection> spillInjection;
  if (trigger == RangeSpillTrigger::kBuildSpill) {
    spillInjection.emplace(100);
  }
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto bridge = task->getHashJoinBridge(kUngroupedGroupId, joinId);
  if (trigger == RangeSpillTrigger::kBridgeReclaim) {
    std::shared_ptr<Driver> buildDriver;
    task->testingVisitDrivers([&](Driver* driver) {
      auto* op = driver->findOperator(joinId);
      if (op != nullptr && op->operatorType() == "HashBuild") {
        buildDriver = driver->shared_from_this();
      }
    });
    ASSERT_NE(buildDriver, nullptr);
    std::shared_ptr<BlockingState> blocked;
    ASSERT_EQ(buildDriver->next(blocked), nullptr);
    ASSERT_NE(blocked, nullptr);
    ASSERT_EQ(blocked->reason(), BlockingReason::kWaitForJoinProbe);
    ASSERT_TRUE(bridge->canSpillHashTable());
    EXPECT_GT(reclaimTaskMemory(*task), 0);
  } else {
    ASSERT_TRUE(cursor->moveNext());
    if (trigger == RangeSpillTrigger::kProbeReclaim) {
      EXPECT_GT(reclaimTaskMemory(*task), 0);
    }
  }
  if (trigger == RangeSpillTrigger::kBuildSpill) {
    const auto stats = toPlanStats(task->taskStats());
    const auto& joinStats = stats.at(joinId);
    EXPECT_GT(
        joinStats.customStats.count("skewedHashBuildUsingRangePartition") == 0
            ? 0
            : joinStats.customStats.at("skewedHashBuildUsingRangePartition")
                  .sum,
        0);
  } else {
    auto future = ContinueFuture::makeEmpty();
    auto result = bridge->tableOrFuture(&future);
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(std::any_of(
        result->spillPartitionIds.begin(),
        result->spillPartitionIds.end(),
        [](const SpillPartitionId& id) { return id.isSubRangePartiton(); }));
  }
  {
    std::vector<RowVectorPtr> results;
    if (trigger != RangeSpillTrigger::kBridgeReclaim) {
      results.push_back(cursor->current());
    }
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    assertResults(
        results, params.planNode->outputType(), sql, duckDbQueryRunner_);
  }
  cursor.reset();
  waitForAllTasksToBeDeleted();
}

void HashProbeReclaimTest::testReclaimAfterOutput(
    bool reclaimOnRestoredPartition,
    bool spillEnabled,
    bool hybridJoin,
    bool zeroPartitionBits,
    const std::string& maxSpillLevel) {
  constexpr int32_t kRows = 1024;
  constexpr int32_t kProbeBatches = 3;
  // The restored table must cross a reservation quantum on its own, even
  // while the build spill reader still holds workspace in the same pool.
  const std::string payloadPrefix(reclaimOnRestoredPartition ? 4096 : 0, 'x');
  const auto build = makeRowVector(
      {"build_key", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kRows, [&](auto row) {
         return fmt::format("{}payload for build key {}", payloadPrefix, row);
       })});
  std::vector<RowVectorPtr> probe;
  for (int64_t batch = 0; batch < kProbeBatches; ++batch) {
    probe.push_back(makeRowVector(
        {"probe_key", "probe_id"},
        {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
         makeFlatVector<int64_t>(
             kRows, [batch](auto row) { return batch * kRows + row; })}));
  }
  createDuckDbTable("probe", probe);
  createDuckDbTable("build", {build});

  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto spillDirectory = TempDirectoryPath::create();
  core::PlanNodeId probeId;
  CursorParameters params;
  params.planNode = PlanBuilder(idGenerator)
                        .values(probe)
                        .capturePlanNodeId(probeId)
                        .hashJoin(
                            {"probe_key"},
                            {"build_key"},
                            PlanBuilder(idGenerator).values({build}).planNode(),
                            "",
                            {"probe_id", "payload"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = spillDirectory->path;
  std::unordered_map<std::string, std::string> configs;
  if (reclaimOnRestoredPartition) {
    configs.emplace(core::QueryConfig::kSpillWriteBufferSize, "0");
    configs.emplace(
        core::QueryConfig::kSpillNumPartitionBits,
        zeroPartitionBits ? "0" : "1");
    configs.emplace(
        core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false");
  }
  if (!spillEnabled) {
    configs.emplace(core::QueryConfig::kJoinSpillEnabled, "false");
  }
  configs.emplace(
      core::QueryConfig::kHybridJoinEnabled, hybridJoin ? "true" : "false");
  if (!maxSpillLevel.empty()) {
    configs.emplace(core::QueryConfig::kMaxSpillLevel, maxSpillLevel);
  }
  params.queryCtx = newSpillQuery(nullptr, std::move(configs));

  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto cancelOnFailure = folly::makeGuard([&] {
    if (task->isRunning()) {
      task->requestCancel().wait();
    }
  });
  ASSERT_TRUE(cursor->moveNext());
  ASSERT_GT(cursor->current()->size(), 0);
  const auto beforeReclaim = toPlanStats(task->taskStats());
  ASSERT_LT(beforeReclaim.at(probeId).outputVectors, kProbeBatches);
  ASSERT_EQ(beforeReclaim.at(params.planNode->id()).spilledBytes, 0);

  // A serial cursor leaves the probe between calls, with input still pending.
  // Reclaim through the task pool, including the join node's reclaimer.
  const bool expectReclaim = spillEnabled && !hybridJoin;
  EXPECT_EQ(reclaimTaskMemory(*task) > 0, expectReclaim);

  std::vector<RowVectorPtr> results{cursor->current()};
  if (reclaimOnRestoredPartition) {
    ASSERT_TRUE(cursor->moveNext());
    const auto beforeSecondReclaim = toPlanStats(task->taskStats());
    ASSERT_EQ(beforeSecondReclaim.at(probeId).outputVectors, kProbeBatches);
    // Each remaining probe batch contains the same keys, so each restored
    // partition has more input after its first result. Reclaim is disabled if
    // the restored partition reached the configured max spill level.
    const bool expectSecondReclaim = !zeroPartitionBits && maxSpillLevel != "0";
    EXPECT_EQ(reclaimTaskMemory(*task) > 0, expectSecondReclaim);
    results.push_back(cursor->current());
  }
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT probe_id, payload FROM probe JOIN build ON probe_key = build_key",
      duckDbQueryRunner_);
  const auto afterReclaim = toPlanStats(task->taskStats());
  EXPECT_EQ(
      afterReclaim.at(params.planNode->id()).spilledBytes > 0, expectReclaim);
}

TEST_F(HashProbeReclaimTest, reclaimAfterOutput) {
  testReclaimAfterOutput(false);
}

TEST_F(HashProbeReclaimTest, reclaimAgainAfterRestore) {
  testReclaimAfterOutput(true);
}

TEST_F(HashProbeReclaimTest, zeroPartitionBitsDoNotReclaimRestoredTable) {
  testReclaimAfterOutput(true, true, false, true);
}

TEST_F(HashProbeReclaimTest, spillDisabledDoesNotReclaim) {
  testReclaimAfterOutput(false, false);
}

TEST_F(HashProbeReclaimTest, hybridJoinDoesNotReclaim) {
  testReclaimAfterOutput(false, true, true);
}

TEST_F(HashProbeReclaimTest, maxSpillLevelDisablesProbeReclaim) {
  testReclaimAfterOutput(true, true, false, false, "0");
}

TEST_F(HashProbeReclaimTest, smallTargetReclaimKeepsPublishedTable) {
  constexpr int32_t kRows = 4096;
  constexpr int32_t kOutputBatchRows = 262144;
  const auto build = makeRowVector(
      {"build_key", "build_id"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  const auto probe = makeRowVector(
      {"probe_key"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  createDuckDbTable("probe", {probe});
  createDuckDbTable("build", {build});

  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto spillDirectory = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(idGenerator)
                        .values({probe})
                        .hashJoin(
                            {"probe_key"},
                            {"build_key"},
                            PlanBuilder(idGenerator).values({build}).planNode(),
                            "",
                            {"build_id"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = spillDirectory->path;
  std::unordered_map<std::string, std::string> configs{
      {core::QueryConfig::kSpillWriteBufferSize, "0"},
      {core::QueryConfig::kSpillNumPartitionBits, "3"},
      {core::QueryConfig::kPreferredOutputBatchRows,
       std::to_string(kOutputBatchRows)},
      {core::QueryConfig::kMaxOutputBatchRows,
       std::to_string(kOutputBatchRows)},
      {core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false"}};
  params.queryCtx = newSpillQuery(nullptr, std::move(configs));

  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto cancelOnFailure = folly::makeGuard([&] {
    if (task->isRunning()) {
      task->requestCancel().wait();
    }
  });
  ASSERT_TRUE(cursor->moveNext());
  ASSERT_EQ(cursor->current()->size(), kRows);
  const auto beforeReclaim = toPlanStats(task->taskStats());
  ASSERT_EQ(beforeReclaim.at(params.planNode->id()).spilledRows, 0);

  // The small target is satisfied by releasing probe buffers; the published
  // hash table must stay in memory.
  memory::ScopedMemoryArbitrationContext arbitration;
  memory::MemoryReclaimer::Stats stats;
  task->pool()->reclaim(1, 0, stats);
  const auto afterReclaim = toPlanStats(task->taskStats());
  EXPECT_EQ(afterReclaim.at(params.planNode->id()).spilledRows, 0);

  std::vector<RowVectorPtr> results{cursor->current()};
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT build_id FROM probe JOIN build ON probe_key = build_key",
      duckDbQueryRunner_);
  results.clear();
  cursor.reset();
  waitForAllTasksToBeDeleted();
}

TEST_F(HashProbeReclaimTest, probeTriggeredRangePartitionSpill) {
  const std::vector<std::string> output{"probe_id", "build_id"};
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kInner,
      "",
      output,
      "SELECT probe_id, build_id FROM probe JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kLeft,
      "",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kLeft,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kFull,
      "",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kFull,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kLeft,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5",
      "raw");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kProbeReclaim,
      core::JoinType::kFull,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk AND probe_id % 5 = build_id % 5",
      "compression");
}

TEST_F(HashProbeReclaimTest, probeTriggeredRangePartitionSpillTwoDrivers) {
  constexpr int32_t kBuildRows = 512;
  const std::string payload(4096, 'x');
  auto build = makeRowVector(
      {"bk", "build_id", "payload"},
      {makeFlatVector<int64_t>(
           kBuildRows,
           [](auto row) { return row < 480 ? 0 : (row - 480) % 4 + 1; }),
       makeFlatVector<int64_t>(kBuildRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kBuildRows, [&](auto row) {
         return fmt::format("{}-{}", payload, row);
       })});
  constexpr int32_t kProbeRows = 256;
  auto probe = makeRowVector(
      {"pk", "probe_id"},
      {makeFlatVector<int64_t>(
           kProbeRows, [](auto row) { return row < 5 ? row : 100 + row; }),
       makeFlatVector<int64_t>(kProbeRows, [](auto row) { return row; })});
  createDuckDbTable("probe", {probe, probe});
  createDuckDbTable("build", {build});

  struct Case {
    core::JoinType joinType;
    std::string filter;
    std::string sql;
  };
  const std::vector<Case> cases{
      {core::JoinType::kInner,
       "",
       "SELECT probe_id, build_id FROM probe JOIN build ON pk = bk"},
      {core::JoinType::kLeft,
       "probe_id % 5 = build_id % 5",
       "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5"},
      {core::JoinType::kFull,
       "probe_id % 5 = build_id % 5",
       "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk AND probe_id % 5 = build_id % 5"}};
  for (const auto& testCase : cases) {
    SCOPED_TRACE(testCase.sql);
    auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto plan = PlanBuilder(idGenerator)
                    .values({probe}, true)
                    .hashJoin(
                        {"pk"},
                        {"bk"},
                        PlanBuilder(idGenerator).values({build}).planNode(),
                        testCase.filter,
                        {"probe_id", "build_id"},
                        testCase.joinType)
                    .planNode();
    auto spillDirectory = TempDirectoryPath::create();
    std::mutex mutex;
    std::condition_variable firstOutputs;
    std::vector<ContinuePromise> unblock;
    std::vector<RowVectorPtr> results;
    auto task = Task::create(
        "probe-range-two-drivers",
        core::PlanFragment{plan},
        0,
        newSpillQuery(
            driverExecutor_.get(),
            {{core::QueryConfig::kSpillWriteBufferSize, "0"},
             {core::QueryConfig::kSpillNumPartitionBits, "2"},
             {core::QueryConfig::kMaxSpillFileSize, "1024"},
             {core::QueryConfig::kPreferredOutputBatchRows, "32"},
             {core::QueryConfig::kHashJoinSkewedPartitionEnabled, "true"}}),
        Task::ExecutionMode::kParallel,
        [&](RowVectorPtr output, ContinueFuture* future, uint32_t) {
          if (!output) {
            return BlockingReason::kNotBlocked;
          }
          auto copy = BaseVector::create<RowVector>(
              output->type(), output->size(), pool());
          copy->copy(output.get(), 0, 0, output->size());
          std::lock_guard<std::mutex> lock(mutex);
          results.push_back(std::move(copy));
          if (unblock.size() == 2) {
            return BlockingReason::kNotBlocked;
          }
          auto [promise, blocked] = makeBoltContinuePromiseContract();
          unblock.push_back(std::move(promise));
          *future = std::move(blocked);
          firstOutputs.notify_one();
          return BlockingReason::kWaitForConsumer;
        });
    task->setSpillDirectory(spillDirectory->path);
    task->start(2);
    auto cancelOnFailure =
        folly::makeGuard([&] { task->requestCancel().wait(); });
    {
      std::unique_lock<std::mutex> lock(mutex);
      ASSERT_TRUE(firstOutputs.wait_for(
          lock, std::chrono::seconds(10), [&] { return unblock.size() == 2; }));
    }
    EXPECT_GT(reclaimTaskMemory(*task), 0);
    auto bridge = task->getHashJoinBridge(kUngroupedGroupId, plan->id());
    auto future = ContinueFuture::makeEmpty();
    auto result = bridge->tableOrFuture(&future);
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(std::any_of(
        result->spillPartitionIds.begin(),
        result->spillPartitionIds.end(),
        [](const SpillPartitionId& id) { return id.isSubRangePartiton(); }));
    for (auto& promise : unblock) {
      promise.setValue();
    }
    ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(10)));
    ASSERT_TRUE(task->isFinished()) << task->errorMessage();
    cancelOnFailure.dismiss();
    assertResults(
        results, plan->outputType(), testCase.sql, duckDbQueryRunner_);
  }
}

TEST_F(HashProbeReclaimTest, buildTriggeredRangePartitionSpill) {
  const std::vector<std::string> output{"probe_id", "build_id"};
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kInner,
      "",
      output,
      "SELECT probe_id, build_id FROM probe JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kLeft,
      "",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kLeft,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kFull,
      "",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kFull,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kRight,
      "",
      output,
      "SELECT probe_id, build_id FROM probe RIGHT JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBuildSpill,
      core::JoinType::kRight,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe RIGHT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
}

TEST_F(HashProbeReclaimTest, bridgeReclaimRangePartitionSpill) {
  const std::vector<std::string> output{"probe_id", "build_id"};
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBridgeReclaim,
      core::JoinType::kInner,
      "",
      output,
      "SELECT probe_id, build_id FROM probe JOIN build ON pk = bk");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBridgeReclaim,
      core::JoinType::kLeft,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe LEFT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBridgeReclaim,
      core::JoinType::kFull,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe FULL JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
  testRangePartitionProbeSpill(
      RangeSpillTrigger::kBridgeReclaim,
      core::JoinType::kRight,
      "probe_id % 5 = build_id % 5",
      output,
      "SELECT probe_id, build_id FROM probe RIGHT JOIN build ON pk = bk AND probe_id % 5 = build_id % 5");
}

TEST_F(HashProbeReclaimTest, publishedTablePreservesAllMatchesAndRecordsStats) {
  constexpr int32_t kRows = 256;
  const auto keys = makeFlatVector<int64_t>(kRows, [](auto i) { return i; });
  const auto build = makeRowVector({"bk"}, {keys});
  const auto probe = makeRowVector({"pk"}, {keys});
  for (auto mode : {"disable", "raw", "compression"}) {
    SCOPED_TRACE(mode);
    auto id = std::make_shared<core::PlanNodeIdGenerator>();
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = PlanBuilder(id)
                          .values({probe})
                          .hashJoin(
                              {"pk"},
                              {"bk"},
                              PlanBuilder(id).values({build}).planNode(),
                              "",
                              {"pk", "bk"},
                              core::JoinType::kRight)
                          .planNode();
    params.serialExecution = true;
    params.spillDirectory = dir->path;
    params.queryCtx = newSpillQuery(
        nullptr,
        {{core::QueryConfig::kRowBasedSpillMode, mode},
         {core::QueryConfig::kPreferredOutputBatchRows, "256"}});
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    ASSERT_TRUE(cursor->moveNext());
    ASSERT_EQ(cursor->current()->size(), kRows);
    // Every file ends in a matched build row. No probe input or output is
    // left to spill, so the join's write statistics are exactly the build's.
    EXPECT_GT(reclaimTaskMemory(*task), 0);
    EXPECT_EQ(
        toPlanStats(task->taskStats()).at(params.planNode->id()).spilledRows,
        kRows);
    vector_size_t extraRows = 0;
    while (cursor->moveNext()) {
      extraRows += cursor->current()->size();
    }
    EXPECT_EQ(extraRows, 0);
    const auto stats = toPlanStats(task->taskStats());
    const auto& join = stats.at(params.planNode->id());
    EXPECT_EQ(join.spilledRows, kRows);
    EXPECT_GT(join.spilledBytes, 0);
    EXPECT_GT(join.spilledFiles, 0);
  }
}

TEST_F(HashProbeReclaimTest, reclaimPublishedTableBeforeFirstProbeRequest) {
  constexpr int32_t kRows = 1024;
  const std::string prefix(4096, 'x');
  auto build = makeRowVector(
      {"bk", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           kRows, [&](auto row) { return fmt::format("{}{}", prefix, row); })});
  auto probe = makeRowVector(
      {"pk"}, {makeFlatVector<int64_t>({-1, 0, 13, 13, kRows - 1, kRows})});
  createDuckDbTable("build", {build});
  createDuckDbTable("probe", {probe});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  const auto plan = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "payload"})
                        .planNode();

  enum class ProbeRequest { kNone, kBeforePublication, kAfterPublication };
  for (auto request :
       {ProbeRequest::kNone,
        ProbeRequest::kBeforePublication,
        ProbeRequest::kAfterPublication}) {
    SCOPED_TRACE(static_cast<int>(request));
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = plan;
    params.serialExecution = true;
    params.queryCtx = newSpillQuery(nullptr);
    params.spillDirectory = dir->path;
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    auto bridge = task->getHashJoinBridge(kUngroupedGroupId, plan->id());
    auto future = ContinueFuture::makeEmpty();
    if (request == ProbeRequest::kBeforePublication) {
      ASSERT_FALSE(bridge->tableOrFuture(&future).has_value());
      ASSERT_TRUE(future.valid());
    }

    // Run only the build driver, until it publishes the table and waits.
    // The serial cursor has not scheduled the probe driver yet.
    std::shared_ptr<Driver> buildDriver;
    task->testingVisitDrivers([&](Driver* driver) {
      auto* op = driver->findOperator(plan->id());
      if (op && op->operatorType() == "HashBuild") {
        buildDriver = driver->shared_from_this();
      }
    });
    ASSERT_NE(buildDriver, nullptr);
    std::shared_ptr<BlockingState> blocked;
    ASSERT_EQ(buildDriver->next(blocked), nullptr);
    ASSERT_NE(blocked, nullptr);
    ASSERT_EQ(blocked->reason(), BlockingReason::kWaitForJoinProbe);
    ASSERT_TRUE(bridge->canSpillHashTable());
    if (request == ProbeRequest::kBeforePublication) {
      ASSERT_TRUE(future.isReady());
    } else if (request == ProbeRequest::kAfterPublication) {
      ASSERT_TRUE(bridge->tableOrFuture(&future).has_value());
    }

    const bool expectSpill = request == ProbeRequest::kNone;
    EXPECT_EQ(reclaimTaskMemory(*task) > 0, expectSpill);
    const auto buildStats = toOperatorStats(task->taskStats()).at("HashBuild");
    EXPECT_EQ(buildStats.spilledRows, expectSpill ? kRows : 0);
    EXPECT_EQ(buildStats.spilledBytes > 0, expectSpill);
    EXPECT_EQ(buildStats.spilledFiles > 0, expectSpill);
    auto result = bridge->tableOrFuture(&future);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->table->numDistinct(), expectSpill ? 0 : kRows);
    EXPECT_EQ(!result->spillPartitionIds.empty(), expectSpill);

    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    assertResults(
        results,
        plan->outputType(),
        "SELECT pk, payload FROM probe JOIN build ON pk = bk",
        duckDbQueryRunner_);
  }
}

TEST_F(HashProbeReclaimTest, publishedTableSpillUsesTaskCallbacks) {
  constexpr int32_t kRows = 256;
  const std::string prefix(4096, 'x');
  auto build = makeRowVector(
      {"bk", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           kRows, [&](auto row) { return fmt::format("{}{}", prefix, row); })});
  auto probe = makeRowVector(
      {"pk"}, {makeFlatVector<int64_t>({-1, 0, 13, 13, kRows - 1, kRows})});
  createDuckDbTable("build", {build});
  createDuckDbTable("probe", {probe});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  const auto plan = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "payload"})
                        .planNode();

  auto waitForPublishedTable = [&](const std::shared_ptr<Task>& task) {
    std::shared_ptr<Driver> buildDriver;
    task->testingVisitDrivers([&](Driver* driver) {
      auto* op = driver->findOperator(plan->id());
      if (op != nullptr && op->operatorType() == "HashBuild") {
        buildDriver = driver->shared_from_this();
      }
    });
    EXPECT_NE(buildDriver, nullptr);
    if (buildDriver == nullptr) {
      return;
    }
    std::shared_ptr<BlockingState> blocked;
    EXPECT_EQ(buildDriver->next(blocked), nullptr);
    EXPECT_NE(blocked, nullptr);
    if (blocked != nullptr) {
      EXPECT_EQ(blocked->reason(), BlockingReason::kWaitForJoinProbe);
    }
    auto bridge = task->getHashJoinBridge(kUngroupedGroupId, plan->id());
    EXPECT_TRUE(bridge->canSpillHashTable());
  };

  {
    auto baseDir = TempDirectoryPath::create();
    auto dynamicDir = baseDir->path + "/dynamic";
    std::atomic<int32_t> spillDirCalls{0};
    std::optional<common::SpillDiskOptions> spillOpts;
    spillOpts = common::SpillDiskOptions{
        .spillDirPath = baseDir->path,
        .spillDirCreated = false,
        .spillDirCreateCb = [&, dynamicDir]() -> std::string {
          ++spillDirCalls;
          auto fs = filesystems::getFileSystem(dynamicDir, nullptr);
          if (!fs->exists(dynamicDir)) {
            fs->mkdir(dynamicDir);
          }
          return dynamicDir;
        }};
    folly::CPUThreadPoolExecutor spillExecutor(2);
    auto task = Task::create(
        "published_table_spill_callbacks",
        core::PlanFragment{plan},
        0,
        newSpillQuery(
            nullptr,
            {{core::QueryConfig::kMaxSpillBytes, std::to_string(1ULL << 30)}},
            nullptr,
            &spillExecutor),
        Task::ExecutionMode::kSerial,
        exec::Consumer{},
        0,
        std::move(spillOpts));
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    waitForPublishedTable(task);
    ASSERT_TRUE(task->getHashJoinBridge(kUngroupedGroupId, plan->id())
                    ->canSpillHashTable());
    EXPECT_GT(reclaimTaskMemory(*task), 0);
    EXPECT_GT(spillDirCalls.load(), 0);
    const auto buildStats = toOperatorStats(task->taskStats()).at("HashBuild");
    EXPECT_EQ(buildStats.spilledRows, kRows);
    EXPECT_GT(buildStats.spilledBytes, 0);
    EXPECT_GT(buildStats.spilledFiles, 0);
    auto fs = filesystems::getFileSystem(dynamicDir, nullptr);
    EXPECT_TRUE(fs->exists(dynamicDir));
    while (task->next() != nullptr) {
    }
    EXPECT_TRUE(task->isFinished());
    cancel.dismiss();
  }

  {
    auto dir = TempDirectoryPath::create();
    auto task = Task::create(
        "published_table_spill_limit",
        core::PlanFragment{plan},
        0,
        newSpillQuery(nullptr, {{core::QueryConfig::kMaxSpillBytes, "1"}}),
        Task::ExecutionMode::kSerial,
        exec::Consumer{},
        0,
        common::SpillDiskOptions{
            .spillDirPath = dir->path,
            .spillDirCreated = true,
            .spillDirCreateCb = nullptr});
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    waitForPublishedTable(task);
    ASSERT_TRUE(task->getHashJoinBridge(kUngroupedGroupId, plan->id())
                    ->canSpillHashTable());
    BOLT_ASSERT_THROW(reclaimTaskMemory(*task), "spill limit");
  }
}

void HashProbeReclaimTest::testPartialLimit(
    bool reclaimAfterExit,
    core::JoinType joinType,
    int32_t hotKey) {
  const auto build = makeRowVector(
      {"bk"}, {makeFlatVector<int64_t>(32, [](auto i) { return i; })});
  // One partition reaches its limit on the hot key, before seeing later
  // matches. Every build key does have a match in the complete probe input.
  const auto hot = makeRowVector(
      {"pk"},
      {makeFlatVector<int64_t>(2048, [hotKey](auto) { return hotKey; })});
  const auto allKeys = makeRowVector({"pk"}, {build->childAt(0)});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  const auto plan = PlanBuilder(id)
                        .values({hot, allKeys})
                        .localPartition({"pk"})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "bk"},
                            joinType)
                        .limit(0, 128, true)
                        .planNode();
  std::optional<int32_t> expectedRows;
  for (bool spill : {false, true}) {
    const bool reclaim = spill && reclaimAfterExit;
    SCOPED_TRACE(fmt::format("spill={}, reclaim={}", spill, reclaim));
    auto dir = TempDirectoryPath::create();
    folly::Baton<> smallPartitionReady;
    auto [resume, blocked] = makeBoltContinuePromiseContract();
    std::atomic_bool blockOnce{reclaim};
    std::atomic<int32_t> rows{0};
    std::atomic<int32_t> unmatched{0};
    std::mutex driverMutex;
    std::shared_ptr<Driver> retiredDriver;
    auto task = Task::create(
        "partial-limit",
        core::PlanFragment{plan},
        0,
        newSpillQuery(
            driverExecutor_.get(),
            {{core::QueryConfig::kJoinSpillEnabled, spill ? "true" : "false"}}),
        Task::ExecutionMode::kParallel,
        [&](RowVectorPtr output, ContinueFuture* future, uint32_t) {
          if (output) {
            rows += output->size();
            if (reclaim && output->size() == 128) {
              std::lock_guard<std::mutex> lock(driverMutex);
              retiredDriver = driverThreadContext()
                                  ->driverCtx()
                                  ->driver->shared_from_this();
            }
            for (vector_size_t i = 0; i < output->size(); ++i) {
              if (output->childAt(0)->isNullAt(i)) {
                ++unmatched;
              }
            }
            if (output->size() < 128 && blockOnce.exchange(false)) {
              *future = std::move(blocked);
              smallPartitionReady.post();
              return BlockingReason::kWaitForConsumer;
            }
          }
          return BlockingReason::kNotBlocked;
        });
    task->setSpillDirectory(dir->path);
    task->start(2);
    auto cancel = folly::makeGuard([&] { task->requestCancel().wait(); });
    if (reclaim) {
      ASSERT_TRUE(smallPartitionReady.try_wait_for(std::chrono::seconds(5)));
      // Wait for the Values driver and the probe that satisfied its limit.
      ASSERT_TRUE(waitForFinishedDrivers(*task, 2));
      {
        // Keeping the object alive must not keep its closed pool reclaimable.
        std::lock_guard<std::mutex> lock(driverMutex);
        ASSERT_NE(retiredDriver, nullptr);
        auto* probe = retiredDriver->findOperator(plan->sources()[0]->id());
        ASSERT_NE(probe, nullptr);
        ASSERT_FALSE(probe->pool()->reclaimableBytes().has_value());
      }
      EXPECT_GT(reclaimTaskMemory(*task), 0);
      resume.setValue();
    }
    ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(5)));
    ASSERT_TRUE(task->isFinished()) << task->errorMessage();
    cancel.dismiss();
    if (!expectedRows) {
      expectedRows = rows.load();
      ASSERT_GT(*expectedRows, 128);
    }
    EXPECT_EQ(rows.load(), *expectedRows);
    EXPECT_EQ(unmatched.load(), 0);
  }
}

TEST_F(HashProbeReclaimTest, partialLimitClosesBeforePeer) {
  testPartialLimit(false, core::JoinType::kRight);
}

TEST_F(HashProbeReclaimTest, partialLimitBeforeLocalMergeCompletes) {
  const auto keys = makeFlatVector<int64_t>(32, [](auto row) { return row; });
  const auto build = makeRowVector({"bk"}, {keys});
  const auto hot = makeRowVector(
      {"pk"}, {makeFlatVector<int64_t>(1024, [](auto) { return 0; })});
  const auto allKeys = makeRowVector({"pk"}, {keys});
  const auto id = std::make_shared<core::PlanNodeIdGenerator>();
  const auto plan = PlanBuilder(id)
                        .values({hot, allKeys})
                        .localPartition({"pk"})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk"})
                        .limit(0, 128, true)
                        .orderBy({"pk"}, true)
                        .localMerge({"pk"})
                        .planNode();
  std::vector<int64_t> expected;
  for (const auto& [spill, queueSize] :
       {std::pair{false, 1}, std::pair{true, 64}, std::pair{true, 1}}) {
    SCOPED_TRACE(fmt::format("spill={}, queueSize={}", spill, queueSize));
    std::vector<int64_t> results;
    auto dir = TempDirectoryPath::create();
    auto task = Task::create(
        "partial-limit-merge",
        core::PlanFragment{plan},
        0,
        newSpillQuery(
            driverExecutor_.get(),
            {{core::QueryConfig::kJoinSpillEnabled, spill ? "true" : "false"},
             {core::QueryConfig::kLocalMergeSourceQueueSize,
              std::to_string(queueSize)},
             {core::QueryConfig::kPreferredOutputBatchRows, "8"},
             {core::QueryConfig::kMaxOutputBatchRows, "8"}}),
        Task::ExecutionMode::kParallel,
        [&](RowVectorPtr output, ContinueFuture*, uint32_t) {
          if (output) {
            auto* keys = output->childAt(0)->as<SimpleVector<int64_t>>();
            for (vector_size_t i = 0; i < output->size(); ++i) {
              results.push_back(keys->valueAt(i));
            }
          }
          return BlockingReason::kNotBlocked;
        });
    task->setSpillDirectory(dir->path);
    task->start(2);
    auto cancel = folly::makeGuard([&] { task->requestCancel().wait(); });
    ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(5)))
        << task->toString();
    ASSERT_TRUE(task->isFinished()) << task->errorMessage();
    cancel.dismiss();
    if (expected.empty()) {
      // The hot partition supplies 128 rows. The other partition must
      // exhaust the join before it can send its first sorted batch.
      ASSERT_GT(results.size(), 128);
      ASSERT_LT(results.size(), 160);
      expected = results;
    } else {
      EXPECT_EQ(results, expected);
    }
  }
}

TEST_F(HashProbeReclaimTest, partialLimitRetiresProbeFromFutureRounds) {
  for (int32_t hotKey = 0; hotKey < 8; ++hotKey) {
    SCOPED_TRACE(hotKey);
    testPartialLimit(true, core::JoinType::kInner, hotKey);
  }
}

TEST_F(HashProbeReclaimTest, earlyCloseReleasesBuildBeforeTaskFinishes) {
  auto keys = makeFlatVector<int64_t>(1024, [](auto i) { return i; });
  auto probe = makeRowVector({"pk"}, {keys});
  auto build = makeRowVector({"bk"}, {keys});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  core::PlanNodeId joinId;
  auto plan = PlanBuilder(id)
                  .values({probe, probe})
                  .hashJoin(
                      {"pk"},
                      {"bk"},
                      PlanBuilder(id).values({build}).planNode(),
                      "",
                      {"pk", "bk"})
                  .capturePlanNodeId(joinId)
                  .limit(0, 1, true)
                  .localPartition(std::vector<std::string>{})
                  .planNode();
  for (bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    auto dir = TempDirectoryPath::create();
    folly::Baton<> outputReady;
    auto [resume, blocked] = makeBoltContinuePromiseContract();
    auto task = Task::create(
        "early-close",
        core::PlanFragment{plan},
        0,
        newSpillQuery(
            driverExecutor_.get(),
            {{core::QueryConfig::kJoinSpillEnabled, spill ? "true" : "false"}}),
        Task::ExecutionMode::kParallel,
        [&](RowVectorPtr output, ContinueFuture* future, uint32_t) {
          if (!output) {
            return BlockingReason::kNotBlocked;
          }
          *future = std::move(blocked);
          outputReady.post();
          return BlockingReason::kWaitForConsumer;
        });
    task->setSpillDirectory(dir->path);
    task->start(1);
    auto cancel = folly::makeGuard([&] { task->requestCancel().wait(); });
    ASSERT_TRUE(outputReady.try_wait_for(std::chrono::seconds(5)));
    EXPECT_TRUE(waitForFinishedDrivers(*task, 2));
    auto bridge = task->getHashJoinBridge(kUngroupedGroupId, joinId);
    auto future = ContinueFuture::makeEmpty();
    auto published = bridge->tableOrFuture(&future);
    EXPECT_FALSE(published && published->table);
    resume.setValue();
    ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(5)));
    ASSERT_TRUE(task->isFinished());
    cancel.dismiss();
  }
}

TEST_F(HashProbeReclaimTest, releasesFinishedTableWhileConsumersAreBlocked) {
  constexpr int32_t kRows = 2048;
  constexpr int32_t kPayloadBytes = 4096;
  const std::string payload(kPayloadBytes, 'x');
  const auto build = makeRowVector(
      {"bk", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kRows, [&](auto) { return payload; })});
  const auto probe =
      makeRowVector({"pk"}, {makeFlatVector<int64_t>({1, 2, 3})});
  const auto expected =
      makeRowVector({"pk", "bk"}, {probe->childAt(0), probe->childAt(0)});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  core::PlanNodeId joinId;
  auto plan = PlanBuilder(id)
                  .values({probe}, true)
                  .hashJoin(
                      {"pk"},
                      {"bk"},
                      PlanBuilder(id).values({build}).planNode(),
                      "length(payload) > 0",
                      {"pk", "bk"})
                  .capturePlanNodeId(joinId)
                  .orderBy({"pk"}, true)
                  .planNode();
  for (uint32_t numDrivers : {1, 2}) {
    SCOPED_TRACE(numDrivers);
    auto dir = TempDirectoryPath::create();
    std::mutex mutex;
    std::vector<ContinuePromise> resumes;
    std::vector<RowVectorPtr> output;
    folly::Baton<> consumersBlocked;
    auto task = Task::create(
        "finished-probe",
        core::PlanFragment{plan},
        0,
        newSpillQuery(driverExecutor_.get()),
        Task::ExecutionMode::kParallel,
        [&](RowVectorPtr rows, ContinueFuture* future, uint32_t) {
          if (!rows) {
            return BlockingReason::kNotBlocked;
          }
          auto copy =
              BaseVector::create<RowVector>(rows->type(), rows->size(), pool());
          copy->copy(rows.get(), 0, 0, rows->size());
          std::lock_guard<std::mutex> lock(mutex);
          output.push_back(std::move(copy));
          if (resumes.size() == numDrivers) {
            return BlockingReason::kNotBlocked;
          }
          auto [resume, blocked] = makeBoltContinuePromiseContract();
          resumes.push_back(std::move(resume));
          *future = std::move(blocked);
          if (resumes.size() == numDrivers) {
            consumersBlocked.post();
          }
          return BlockingReason::kWaitForConsumer;
        });
    task->setSpillDirectory(dir->path);
    task->start(numDrivers);
    auto cancel = folly::makeGuard([&] { task->requestCancel().wait(); });
    ASSERT_TRUE(consumersBlocked.try_wait_for(std::chrono::seconds(5)));
    ASSERT_TRUE(waitForFinishedDrivers(*task, 1));

    // All probes have finished feeding their sorts. The consumers may remain
    // blocked indefinitely while keeping the probe drivers alive.
    memory::MemoryPool* joinPool = nullptr;
    uint32_t finishedProbes = 0;
    task->testingVisitDrivers([&](Driver* driver) {
      auto* op = driver->findOperator(joinId);
      if (op && op->operatorType() == "HashProbe" && op->isFinished()) {
        ++finishedProbes;
        joinPool = op->pool()->parent();
      }
    });
    ASSERT_EQ(finishedProbes, numDrivers);
    ASSERT_NE(joinPool, nullptr);
    uint64_t buildBytes = 0;
    uint64_t peakBuildBytes = 0;
    joinPool->visitChildren([&](memory::MemoryPool* pool) {
      if (isHashBuildMemoryPool(*pool)) {
        buildBytes += pool->currentBytes();
        peakBuildBytes += pool->peakBytes();
      }
      return true;
    });
    ASSERT_GE(peakBuildBytes, kRows * kPayloadBytes);
    EXPECT_LT(buildBytes, 1 << 20);

    for (auto& resume : resumes) {
      resume.setValue();
    }
    ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(5)));
    ASSERT_TRUE(task->isFinished()) << task->errorMessage();
    cancel.dismiss();
    assertEqualResults(std::vector<RowVectorPtr>(numDrivers, expected), output);
  }
}

void HashProbeReclaimTest::testLazyProbePayload(
    int32_t collectionKind,
    bool filtered) {
  constexpr vector_size_t kRows = 256;
  bool loaded = false;
  bool reclaimedWhileLoading = false;
  auto triggerReclaim = [&]() {
    if (!loaded) {
      loaded = true;
      EXPECT_FALSE(memory::underMemoryArbitration());
      auto* context = driverThreadContext();
      EXPECT_NE(context, nullptr);
      if (context) {
        auto* driver = context->driverCtx()->driver;
        SuspendedSection suspended(driver);
        EXPECT_GT(reclaimTaskMemory(*driver->task()), 0);
        reclaimedWhileLoading = true;
      }
    }
  };
  auto keys = makeFlatVector<int64_t>(kRows, [](auto i) { return i; });
  auto unused = makeLazyFlatVector<int64_t>(kRows, [&](auto row) {
    // Preloading must not touch unused columns. Re-probing may spill the
    // complete input, which materializes them outside arbitration.
    EXPECT_TRUE(reclaimedWhileLoading);
    EXPECT_FALSE(memory::underMemoryArbitration());
    return row;
  });
  VectorPtr projected;
  VectorPtr expectedProjected;
  if (collectionKind == 0) {
    projected = makeLazyFlatVector<int64_t>(kRows, [&](auto row) {
      triggerReclaim();
      return row;
    });
    expectedProjected = keys;
  } else if (collectionKind == 1) {
    auto array = makeArrayVector<int64_t>(
        kRows, [](auto) { return 1; }, [](auto i) { return i; });
    expectedProjected = array;
    projected = std::make_shared<LazyVector>(
        pool(),
        array->type(),
        kRows,
        std::make_unique<bolt::test::SimpleVectorLoader>(
            [&, array](RowSet /*rows*/) {
              triggerReclaim();
              return array;
            }));
  } else {
    auto map = makeMapVector<int64_t, int64_t>(
        kRows,
        [](auto) { return 1; },
        [](auto i) { return i; },
        [](auto i) { return i; });
    expectedProjected = map;
    projected = std::make_shared<LazyVector>(
        pool(),
        map->type(),
        kRows,
        std::make_unique<bolt::test::SimpleVectorLoader>(
            [&, map](RowSet /*rows*/) {
              triggerReclaim();
              return map;
            }));
  }
  auto probe =
      makeRowVector({"pk", "payload", "unused"}, {keys, projected, unused});
  const auto duplicates = filtered ? 16 : 1;
  auto build = makeRowVector(
      {"bk", "build_id"},
      {makeFlatVector<int64_t>(
           kRows * duplicates,
           [duplicates](auto row) { return row / duplicates; }),
       makeFlatVector<int64_t>(
           kRows * duplicates, [](auto row) { return row; })});
  createDuckDbTable(
      "probe", {makeRowVector({"pk", "payload"}, {keys, expectedProjected})});
  createDuckDbTable("build", {build});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode =
      PlanBuilder(id)
          .values({probe})
          .hashJoin(
              {"pk"},
              {"bk"},
              PlanBuilder(id).values({build}).planNode(),
              filtered ? "payload % 4 = 0 AND build_id % 4 = 0" : "",
              {"pk", "payload", "bk", "build_id"})
          .planNode();
  params.queryCtx = newSpillQuery(
      driverExecutor_.get(),
      {{core::QueryConfig::kPreferredOutputBatchRows, "32"}});
  params.spillDirectory = dir->path;
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  EXPECT_TRUE(loaded);
  EXPECT_TRUE(reclaimedWhileLoading);
  assertResults(
      results,
      params.planNode->outputType(),
      filtered
          ? "SELECT pk, payload, bk, build_id FROM probe JOIN build ON pk = bk AND payload % 4 = 0 AND build_id % 4 = 0"
          : "SELECT pk, payload, bk, build_id FROM probe JOIN build ON pk = bk",
      duckDbQueryRunner_);
}

TEST_F(HashProbeReclaimTest, lazyReclaimPreservesJoinResults) {
  constexpr vector_size_t kRows = 256;
  // The first probe row matches more than one output batch. All build rows
  // spill to one partition, leaving probe misses against an empty table.
  auto keys = makeFlatVector<int64_t>(
      kRows, [](auto row) { return row == 0 ? 0 : row + 100; });
  auto rowIds = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto build = makeRowVector(
      {"bk", "build_id"},
      {makeFlatVector<int64_t>(kRows, [](auto) { return 0; }), rowIds});
  createDuckDbTable(
      "probe", {makeRowVector({"pk", "payload"}, {keys, rowIds})});
  createDuckDbTable("build", {build});

  const std::string condition = "pk = bk AND payload <> build_id";
  const auto exists = "EXISTS (SELECT 1 FROM build WHERE " + condition + ")";
  const std::vector<std::string> joined{"pk", "payload", "build_id"};
  struct {
    core::JoinType type;
    std::vector<std::string> output;
    std::string sql;
  } cases[] = {
      {core::JoinType::kInner,
       joined,
       "SELECT pk, payload, build_id FROM probe JOIN build ON " + condition},
      {core::JoinType::kLeft,
       joined,
       "SELECT pk, payload, build_id FROM probe LEFT JOIN build ON " +
           condition},
      {core::JoinType::kFull,
       joined,
       "SELECT pk, payload, build_id FROM probe FULL JOIN build ON " +
           condition},
      {core::JoinType::kAnti,
       {"pk", "payload"},
       "SELECT pk, payload FROM probe WHERE NOT " + exists},
      {core::JoinType::kLeftSemiProject,
       {"pk", "payload", "match"},
       "SELECT pk, payload, " + exists + " FROM probe"}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.sql);
    uint64_t reclaimedBytes = 0;
    auto payload = makeLazyFlatVector<int64_t>(kRows, [&](auto row) {
      if (row == 0) {
        auto* context = driverThreadContext();
        BOLT_CHECK_NOT_NULL(context);
        auto* driver = context->driverCtx()->driver;
        SuspendedSection suspended(driver);
        reclaimedBytes = reclaimTaskMemory(*driver->task());
      }
      return row;
    });
    auto probe = makeRowVector({"pk", "payload"}, {keys, payload});
    auto id = std::make_shared<core::PlanNodeIdGenerator>();
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = PlanBuilder(id)
                          .values({probe})
                          .hashJoin(
                              {"pk"},
                              {"bk"},
                              PlanBuilder(id).values({build}).planNode(),
                              "payload <> build_id",
                              test.output,
                              test.type)
                          .planNode();
    params.spillDirectory = dir->path;
    params.queryCtx = newSpillQuery(
        driverExecutor_.get(),
        {{core::QueryConfig::kPreferredOutputBatchRows, "32"},
         {core::QueryConfig::kSpillNumPartitionBits, "1"},
         {core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false"}});
    assertQuery(params, test.sql);
    EXPECT_GT(reclaimedBytes, 0);
  }
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyProbePayload) {
  testLazyProbePayload(0);
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyArrayColumn) {
  testLazyProbePayload(1);
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyMapColumn) {
  testLazyProbePayload(2);
}

TEST_F(HashProbeReclaimTest, lazyLoadingReclaimsBeforeFilterAccumulation) {
  testLazyProbePayload(0, true);
}

TEST_F(HashProbeReclaimTest, reclaimWhileForceLoadingWrappedSemiJoinPayload) {
  constexpr vector_size_t kRows = 256;
  int32_t loads = 0;
  uint64_t reclaimedBytes = 0;
  auto payload = std::make_shared<LazyVector>(
      pool(),
      BIGINT(),
      kRows,
      std::make_unique<bolt::test::SimpleVectorLoader>([&](RowSet rows) {
        ++loads;
        EXPECT_EQ(rows.size(), kRows / 2);
        for (size_t i = 0; i < rows.size(); ++i) {
          EXPECT_EQ(rows[i], 2 * i);
        }
        EXPECT_FALSE(memory::underMemoryArbitration());
        auto* context = driverThreadContext();
        EXPECT_NE(context, nullptr);
        if (context) {
          auto* driver = context->driverCtx()->driver;
          SuspendedSection suspended(driver);
          reclaimedBytes = reclaimTaskMemory(*driver->task());
        }
        return makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
      }));
  // The sibling dictionary already wraps the projected lazy column. Even on
  // the final batch, HashProbe must load it before wrapping it a second time.
  auto wrapped = wrapInDictionary(
      makeIndices(kRows, [](auto row) { return row / 2 * 2; }), payload);
  ASSERT_TRUE(payload->containingLazyAndWrapped());
  auto probe = makeRowVector(
      {"pk", "payload", "wrapped"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       payload,
       wrapped});
  auto matches =
      makeFlatVector<int64_t>(kRows / 2, [](auto row) { return 2 * row; });
  auto build = makeRowVector({"bk"}, {matches});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"payload"},
                            core::JoinType::kLeftSemiFilter)
                        .planNode();
  params.queryCtx = newSpillQuery(driverExecutor_.get());
  params.spillDirectory = dir->path;
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  EXPECT_EQ(loads, 1);
  EXPECT_GT(reclaimedBytes, 0);
  assertEqualResults({makeRowVector({"payload"}, {matches})}, results);
}

struct ProbeInputAccess : Operator {
  static auto inputMember() {
    return &ProbeInputAccess::input_;
  }
};

DEBUG_ONLY_TEST_F(
    HashProbeReclaimTest,
    reclaimWhileOneOfTwoPeersLoadsLazyInput) {
  constexpr vector_size_t kRows = 256;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto probe = makeRowVector({"pk", "payload"}, {keys, keys});
  auto build = makeRowVector({"bk"}, {keys});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(id)
                  .values({probe}, true)
                  .hashJoin(
                      {"pk"},
                      {"bk"},
                      PlanBuilder(id).values({build}).planNode(),
                      "",
                      {"pk", "payload", "bk"})
                  .planNode();
  auto dir = TempDirectoryPath::create();
  folly::Baton<> peerOutputReady;
  auto [resumePeer, blocked] = makeBoltContinuePromiseContract();
  std::atomic_bool blockPeer{true};
  std::atomic_bool reclaimed{false};
  std::array<std::atomic_bool, 2> installed{};
  std::mutex mutex;
  std::vector<RowVectorPtr> results;
  auto task = Task::create(
      "lazy-reclaim-two-peers",
      core::PlanFragment{plan},
      0,
      newSpillQuery(
          driverExecutor_.get(),
          {{core::QueryConfig::kPreferredOutputBatchRows, "32"}}),
      Task::ExecutionMode::kParallel,
      [&](RowVectorPtr output, ContinueFuture* future, uint32_t) {
        if (!output) {
          return BlockingReason::kNotBlocked;
        }
        auto copy = BaseVector::create<RowVector>(
            output->type(), output->size(), pool());
        copy->copy(output.get(), 0, 0, output->size());
        {
          std::lock_guard<std::mutex> lock(mutex);
          results.push_back(std::move(copy));
        }
        if (driverThreadContext()->driverCtx()->driverId == 1 &&
            blockPeer.exchange(false)) {
          *future = std::move(blocked);
          peerOutputReady.post();
          return BlockingReason::kWaitForConsumer;
        }
        return BlockingReason::kNotBlocked;
      });
  task->setSpillDirectory(dir->path);
  BOLT_TEST_VALUE_ENABLE();
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::Driver::runInternal::getOutput",
      std::function<void(Operator*)>([&](Operator* op) {
        if (op->operatorType() != "HashProbe") {
          return;
        }
        auto* driver = op->testingOperatorCtx()->driver();
        const auto driverId = driver->driverCtx()->driverId;
        auto& input = op->*ProbeInputAccess::inputMember();
        if (!input || installed[driverId].exchange(true)) {
          return;
        }
        // Give each driver its own lazy vector without mutating Values' input.
        auto children = input->children();
        children[1] = makeLazyFlatVector<int64_t>(
            kRows,
            [&,
             driver,
             driverId,
             first = std::make_shared<std::atomic_bool>(true)](auto row) {
              if (driverId == 0 && first->exchange(false)) {
                const bool ready =
                    peerOutputReady.try_wait_for(std::chrono::seconds(5));
                EXPECT_TRUE(ready);
                if (ready) {
                  SuspendedSection suspended(driver);
                  EXPECT_GT(reclaimTaskMemory(*task), 0);
                  reclaimed = true;
                  resumePeer.setValue();
                }
              }
              return driverId * 1000 + row;
            });
        input = std::make_shared<RowVector>(
            input->pool(),
            asRowType(input->type()),
            input->nulls(),
            input->size(),
            std::move(children));
      }));
  task->start(2);
  auto cancel = folly::makeGuard([&] { task->requestCancel().wait(); });
  ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(10)));
  ASSERT_TRUE(task->isFinished()) << task->errorMessage();
  EXPECT_TRUE(reclaimed);
  cancel.dismiss();
  std::vector<RowVectorPtr> expected;
  for (int driverId = 0; driverId < 2; ++driverId) {
    expected.push_back(makeRowVector(
        {"pk", "payload", "bk"},
        {keys,
         makeFlatVector<int64_t>(
             kRows, [driverId](auto row) { return driverId * 1000 + row; }),
         keys}));
  }
  assertEqualResults(expected, results);
}

DEBUG_ONLY_TEST_F(HashProbeReclaimTest, cancelDuringPublishedTableSpill) {
  constexpr vector_size_t kRows = 1024;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto i) { return i; });
  auto probe = makeRowVector({"pk"}, {keys});
  auto build = makeRowVector({"bk"}, {keys});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({probe, probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "bk"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "32"}});
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  ASSERT_TRUE(cursor->moveNext());

  folly::Baton<> appendStarted;
  std::promise<void> cancellation;
  auto cancelled = cancellation.get_future();
  std::thread cancel([&] {
    if (appendStarted.try_wait_for(std::chrono::seconds(5))) {
      task->requestCancel();
    }
    cancellation.set_value();
  });
  auto join = folly::makeGuard([&] { cancel.join(); });
  bool triggered = false;
  BOLT_TEST_VALUE_ENABLE();
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::SpillState::appendToPartition",
      std::function<void(SpillState*)>([&](SpillState* state) {
        if (state->maxPartitions() == 1 || triggered) {
          return;
        }
        triggered = true;
        appendStarted.post();
        // Cancellation must finish while the reclaimer is held inside I/O.
        EXPECT_EQ(
            cancelled.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
      }));
  BOLT_ASSERT_THROW(reclaimTaskMemory(*task), "cancelled");
  EXPECT_TRUE(triggered);
  EXPECT_TRUE(task->isCancelled());
}

TEST_F(HashProbeReclaimTest, supportedJoinTypes) {
  const auto build = makeRowVector(
      {"build_key", "payload"},
      {makeNullableFlatVector<int64_t>({1, 1, 2, 3, std::nullopt}),
       makeFlatVector<std::string>(5, [](auto row) {
         return fmt::format("{}{}", std::string(8192, 'x'), row);
       })});
  const auto probe = makeRowVector(
      {"probe_key", "probe_id"},
      {makeNullableFlatVector<int64_t>({1, 5, std::nullopt, 2}),
       makeFlatVector<int64_t>({0, 1, 2, 3})});
  createDuckDbTable("probe", {probe, probe});
  createDuckDbTable("build", {build});

  struct TestCase {
    core::JoinType joinType;
    bool nullAware;
    std::vector<std::string> output;
    std::string sql;
  };
  const std::vector<TestCase> cases{
      {core::JoinType::kLeft,
       false,
       {"probe_id", "payload"},
       "SELECT probe_id, payload FROM probe LEFT JOIN build ON probe_key = build_key"},
      {core::JoinType::kLeftSemiFilter,
       false,
       {"probe_id"},
       "SELECT probe_id FROM probe WHERE EXISTS (SELECT 1 FROM build WHERE probe_key = build_key)"},
      {core::JoinType::kLeftSemiProject,
       false,
       {"probe_id", "match"},
       "SELECT probe_id, EXISTS (SELECT 1 FROM build WHERE probe_key = build_key) FROM probe"},
      {core::JoinType::kAnti,
       false,
       {"probe_id"},
       "SELECT probe_id FROM probe WHERE NOT EXISTS (SELECT 1 FROM build WHERE probe_key = build_key)"},
      {core::JoinType::kRightSemiFilter,
       false,
       {"payload"},
       "SELECT payload FROM build WHERE EXISTS (SELECT 1 FROM probe WHERE probe_key = build_key)"},
      {core::JoinType::kRightSemiProject,
       false,
       {"payload", "match"},
       "SELECT payload, EXISTS (SELECT 1 FROM probe WHERE probe_key = build_key) FROM build"},
      {core::JoinType::kRightSemiProject,
       true,
       {"payload", "match"},
       "SELECT payload, build_key IN (SELECT probe_key FROM probe) FROM build"},
      {core::JoinType::kLeftSemiProject,
       true,
       {"probe_id", "match"},
       "SELECT probe_id, probe_key IN (SELECT build_key FROM build) FROM probe"}};
  for (const auto& test : cases) {
    SCOPED_TRACE(test.sql);
    auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    auto spillDirectory = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode =
        PlanBuilder(idGenerator)
            .values({probe, probe})
            .hashJoin(
                {"probe_key"},
                {"build_key"},
                PlanBuilder(idGenerator).values({build}).planNode(),
                "",
                test.output,
                test.joinType,
                test.nullAware)
            .planNode();
    params.serialExecution = true;
    params.spillDirectory = spillDirectory->path;
    params.queryCtx = newSpillQuery(
        nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "1"}});
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cancelOnFailure = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    ASSERT_TRUE(cursor->moveNext());
    EXPECT_GT(reclaimTaskMemory(*task), 0);
    std::vector<RowVectorPtr> results{cursor->current()};
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    assertResults(
        results, params.planNode->outputType(), test.sql, duckDbQueryRunner_);
  }
}

TEST_F(HashProbeReclaimTest, nullAwareAntiJoinUnderSpillFiltersNullProbeKeys) {
  auto probe = makeRowVector(
      {"pk", "id"},
      {makeNullableFlatVector<int64_t>({std::nullopt, 1, 2, 3}),
       makeFlatVector<int64_t>({0, 1, 2, 3})});
  auto buildBatch1 = makeRowVector({"bk"}, {makeFlatVector<int64_t>({1})});
  auto buildBatch2 = makeRowVector({"bk"}, {makeFlatVector<int64_t>({2})});
  createDuckDbTable("probe", {probe});
  createDuckDbTable("build", {buildBatch1, buildBatch2});

  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode =
      PlanBuilder(id)
          .values({probe})
          .hashJoin(
              {"pk"},
              {"bk"},
              PlanBuilder(id).values({buildBatch1, buildBatch2}).planNode(),
              "",
              {"id"},
              core::JoinType::kAnti,
              /*nullAware=*/true)
          .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr,
      {{core::QueryConfig::kSpillNumPartitionBits, "2"},
       {core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false"}});
  TestScopedSpillInjection injection(100, 1);
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT id FROM probe WHERE pk NOT IN (SELECT bk FROM build)",
      duckDbQueryRunner_);
}

TEST_F(HashProbeReclaimTest, nullAwareAntiJoinWithoutFilterReclaims) {
  const auto build = makeRowVector(
      {"build_key", "payload"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<std::string>(3, [](auto row) {
         return fmt::format("{}{}", std::string(8192, 'x'), row);
       })});
  const auto probe = makeRowVector(
      {"probe_key", "probe_id"},
      {makeNullableFlatVector<int64_t>({1, 5, std::nullopt, 2}),
       makeFlatVector<int64_t>({0, 1, 2, 3})});
  createDuckDbTable("probe", {probe, probe});
  createDuckDbTable("build", {build});
  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto spillDirectory = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(idGenerator)
                        .values({probe, probe})
                        .hashJoin(
                            {"probe_key"},
                            {"build_key"},
                            PlanBuilder(idGenerator).values({build}).planNode(),
                            "",
                            {"probe_id"},
                            core::JoinType::kAnti,
                            /*nullAware=*/true)
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = spillDirectory->path;
  params.queryCtx = newSpillQuery(
      nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "1"}});
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto cancelOnFailure = folly::makeGuard([&] {
    if (task->isRunning()) {
      task->requestCancel().wait();
    }
  });
  ASSERT_TRUE(cursor->moveNext());
  EXPECT_GT(reclaimTaskMemory(*task), 0);
  std::vector<RowVectorPtr> results{cursor->current()};
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT probe_id FROM probe WHERE probe_key NOT IN (SELECT build_key FROM build)",
      duckDbQueryRunner_);
  cancelOnFailure.dismiss();
}

TEST_F(HashProbeReclaimTest, releasesFilterCacheAfterReclaim) {
  constexpr vector_size_t kRows = 128;
  constexpr vector_size_t kBatchRows = 32;
  constexpr vector_size_t kBaseRows = 1 << 19;
  const auto keys = makeFlatVector<int64_t>(kRows, [](auto i) { return i; });
  // The first output only uses low dictionary indices. Later outputs use
  // the same base, but the peeled BIGINT filter result grows to several MiB.
  const auto sparse = wrapInDictionary(
      makeIndices(
          kRows,
          [](auto i) { return i < kRows / 2 ? i : kBaseRows - kRows + i; }),
      kRows,
      makeFlatVector<int64_t>(kBaseRows, [](auto i) { return i; }));
  const auto first = makeRowVector({"pk", "payload"}, {keys, sparse});
  const auto second = makeRowVector(
      {"pk", "payload"},
      {keys, makeFlatVector<int64_t>(kRows, [](auto i) { return i + 1; })});
  const auto build = makeRowVector(
      {"bk", "build_id"},
      {makeFlatVector<int64_t>(4 * kRows, [](auto i) { return i / 4; }),
       makeFlatVector<int64_t>(4 * kRows, [](auto i) { return i; })});
  createDuckDbTable("probe", {first, second});
  createDuckDbTable("build", {build});

  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({first, second})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "payload % 4 = build_id % 4",
                            {"pk", "build_id"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr,
      {{core::QueryConfig::kPreferredOutputBatchRows,
        std::to_string(kBatchRows)}});
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto cancelOnFailure = folly::makeGuard([&] {
    if (task->isRunning()) {
      task->requestCancel().wait();
    }
  });
  ASSERT_TRUE(cursor->moveNext());
  ASSERT_EQ(cursor->current()->size(), kBatchRows);
  memory::MemoryPool* probePool = nullptr;
  task->testingVisitDrivers([&](Driver* driver) {
    auto* op = driver->findOperator(params.planNode->id());
    if (op && op->operatorType() == "HashProbe") {
      probePool = op->pool();
    }
  });
  ASSERT_NE(probePool, nullptr);
  const auto reservedBefore = probePool->reservedBytes();
  const auto peakBefore = probePool->peakBytes();
  EXPECT_GT(reclaimTaskMemory(*task), 0);
  EXPECT_GT(probePool->peakBytes(), std::max(peakBefore, reservedBefore));
  EXPECT_LE(probePool->reservedBytes(), reservedBefore);

  std::vector<RowVectorPtr> results{cursor->current()};
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  EXPECT_GT(
      toPlanStats(task->taskStats()).at(params.planNode->id()).spilledBytes, 0);
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT pk, build_id FROM probe JOIN build "
      "ON pk = bk AND payload % 4 = build_id % 4",
      duckDbQueryRunner_);
}

TEST_F(HashProbeReclaimTest, preservesBuildMatchesWithoutSpareCapacity) {
  constexpr int32_t kRows = 1024;
  constexpr int32_t kOutputBatchRows = 128;
  constexpr int32_t kPayloadSize = 16 << 10;
  const auto build = makeRowVector(
      {"build_key", "payload", "data"},
      {makeFlatVector<int64_t>(2 * kRows, [](auto row) { return row / 2; }),
       makeFlatVector<int64_t>(2 * kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(2 * kRows, [](auto row) {
         return std::string(kPayloadSize, 'a' + row % 26);
       })});
  const std::vector<RowVectorPtr> probe{
      makeRowVector(
          {"probe_key", "probe_id"},
          {makeFlatVector<int64_t>(kRows / 2, [](auto row) { return row; }),
           makeFlatVector<int64_t>(kRows / 2, [](auto row) { return row; })}),
      makeRowVector(
          {"probe_key", "probe_id"},
          {makeFlatVector<int64_t>(
               kRows / 2,
               [](auto row) {
                 return row < kRows / 4 ? row + kRows / 2 : row + kRows;
               }),
           makeFlatVector<int64_t>(
               kRows / 2, [](auto row) { return row + kRows / 2; })})};
  createDuckDbTable("probe", probe);
  createDuckDbTable("build", {build});

  constexpr int64_t kQueryCapacity = 256 << 20;
  memory::MemoryManager::Options options;
  options.allocatorCapacity = kQueryCapacity;
  memory::MemoryManager boundedMemory(options);

#ifndef NDEBUG
  // Peeling a dictionary in the join filter must not change the ExecCtx that
  // owns its memoized vectors, even when called from reclaim.
  bool evaluatedDuringReclaim = false;
  BOLT_TEST_VALUE_ENABLE();
  SCOPED_TESTVALUE_SET(
      "bytedance::bolt::exec::EvalCtx::restore",
      std::function<void(EvalCtx*)>([&](EvalCtx* ctx) {
        if (memory::underMemoryArbitration()) {
          if (!evaluatedDuringReclaim) {
            EXPECT_EQ(ctx->execCtx(), ctx->exprSet()->execCtx());
          }
          evaluatedDuringReclaim = true;
        }
      }));
#endif
  // The first batch matches just one build row per duplicate key. Some rows
  // in each duplicate chain must still appear as unmatched after restore.
  constexpr auto kFilter = "payload % 2 = 0 OR probe_id >= 512";
  for (const auto& [joinType, joinSql] :
       {std::pair{core::JoinType::kRight, "RIGHT"},
        std::pair{core::JoinType::kFull, "FULL"}}) {
    for (const auto* spillMode : {"disable", "raw"}) {
      SCOPED_TRACE(
          fmt::format("{} join with spill mode {}", joinSql, spillMode));
      auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
      auto spillDirectory = TempDirectoryPath::create();
      CursorParameters params;
      params.planNode =
          PlanBuilder(idGenerator)
              .values(probe)
              .hashJoin(
                  {"probe_key"},
                  {"build_key"},
                  PlanBuilder(idGenerator).values({build}).planNode(),
                  kFilter,
                  {"probe_id", "payload", "data"},
                  joinType)
              .planNode();
      params.serialExecution = true;
      params.spillDirectory = spillDirectory->path;
      auto queryPool = boundedMemory.addRootPool(
          "", kQueryCapacity, memory::MemoryReclaimer::create());
      params.queryCtx = newSpillQuery(
          nullptr,
          {{core::QueryConfig::kRowBasedSpillMode, spillMode},
           {core::QueryConfig::kPreferredOutputBatchRows,
            std::to_string(kOutputBatchRows)}},
          queryPool);

      auto cursor = TaskCursor::create(params);
      const auto& task = cursor->task();
      auto cancelOnFailure = folly::makeGuard([&] {
        if (task->isRunning()) {
          task->requestCancel().wait();
        }
      });
      ASSERT_TRUE(cursor->moveNext());
      EXPECT_GT(cursor->current()->size(), 0);
      EXPECT_LT(cursor->current()->size(), kRows / 2);
      const auto beforeReclaim = toPlanStats(task->taskStats());
      ASSERT_EQ(beforeReclaim.at(params.planNode->id()).spilledBytes, 0);

      // The root has no free reservation, but its allocator has headroom:
      // arbitration may temporarily grow the reservation while draining.
      const auto shrunkBytes = queryPool->shrink(0);
      ASSERT_GT(shrunkBytes, 0);
      ASSERT_EQ(queryPool->freeBytes(), 0);
      auto* taskPool = task->pool();
      memory::MemoryArbitrationContext context;
      memory::MemoryReclaimer::Stats stats;
      {
        memory::ScopedMemoryArbitrationContext arbitration(&context);
        EXPECT_GT(taskPool->reclaim(1, 100, stats), 0);
      }
      ASSERT_TRUE(queryPool->grow(shrunkBytes));

      std::vector<RowVectorPtr> results{cursor->current()};
      while (cursor->moveNext()) {
        results.push_back(cursor->current());
      }
      assertResults(
          results,
          params.planNode->outputType(),
          fmt::format(
              "SELECT probe_id, payload, data FROM probe {} JOIN build "
              "ON probe_key = build_key AND ({})",
              joinSql,
              kFilter),
          duckDbQueryRunner_);
      const auto afterReclaim = toPlanStats(task->taskStats());
      EXPECT_GT(afterReclaim.at(params.planNode->id()).spilledBytes, 0);
    }
  }
#ifndef NDEBUG
  EXPECT_TRUE(evaluatedDuringReclaim);
#endif
}

TEST_F(HashProbeReclaimTest, reclaimAfterOutputWithTwoDrivers) {
  constexpr size_t kDrivers = 2;
  constexpr int32_t kRows = 1024;
  const auto build = makeRowVector(
      {"build_key", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kRows, [](auto row) {
         return fmt::format("payload for build key {}", row);
       })});
  const auto probe = makeRowVector(
      {"probe_key"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  createDuckDbTable("probe", {probe, probe, probe, probe});
  createDuckDbTable("build", {build, build});

  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto plan = PlanBuilder(idGenerator)
                  .values({probe, probe}, true)
                  .hashJoin(
                      {"probe_key"},
                      {"build_key"},
                      PlanBuilder(idGenerator).values({build}, true).planNode(),
                      "",
                      {"probe_key", "payload"})
                  .planNode();
  auto spillDirectory = TempDirectoryPath::create();
  std::mutex mutex;
  std::condition_variable firstOutputs;
  std::vector<ContinuePromise> unblock;
  std::vector<RowVectorPtr> results;
  auto task = Task::create(
      "probe-reclaim-two-drivers",
      core::PlanFragment{plan},
      0,
      newSpillQuery(driverExecutor_.get()),
      Task::ExecutionMode::kParallel,
      [&](RowVectorPtr output, ContinueFuture* future, uint32_t) {
        if (!output) {
          return BlockingReason::kNotBlocked;
        }
        auto copy = BaseVector::create<RowVector>(
            output->type(), output->size(), pool());
        copy->copy(output.get(), 0, 0, output->size());
        std::lock_guard<std::mutex> lock(mutex);
        results.push_back(std::move(copy));
        if (unblock.size() == kDrivers) {
          return BlockingReason::kNotBlocked;
        }
        // Each driver stops at its first result until reclamation completes.
        auto [promise, blocked] = makeBoltContinuePromiseContract();
        unblock.push_back(std::move(promise));
        *future = std::move(blocked);
        firstOutputs.notify_one();
        return BlockingReason::kWaitForConsumer;
      });
  task->setSpillDirectory(spillDirectory->path);
  task->start(kDrivers);
  auto cancelOnFailure =
      folly::makeGuard([&] { task->requestCancel().wait(); });

  {
    std::unique_lock<std::mutex> lock(mutex);
    ASSERT_TRUE(firstOutputs.wait_for(lock, std::chrono::seconds(10), [&] {
      return unblock.size() == kDrivers;
    }));
  }
  const auto beforeReclaim = toPlanStats(task->taskStats());
  ASSERT_EQ(beforeReclaim.at(plan->id()).outputVectors, kDrivers);
  ASSERT_EQ(beforeReclaim.at(plan->id()).spilledBytes, 0);
  EXPECT_GT(reclaimTaskMemory(*task), 0);
  for (auto& promise : unblock) {
    promise.setValue();
  }

  ASSERT_TRUE(task->taskCompletionFuture().wait(std::chrono::seconds(10)));
  ASSERT_TRUE(task->isFinished());
  cancelOnFailure.dismiss();
  assertResults(
      results,
      plan->outputType(),
      "SELECT probe_key, payload FROM probe JOIN build ON probe_key = build_key",
      duckDbQueryRunner_);
  const auto afterReclaim = toPlanStats(task->taskStats());
  EXPECT_GT(afterReclaim.at(plan->id()).spilledBytes, 0);
}

TEST_F(HashProbeReclaimTest, reclaimForOutputReservation) {
  constexpr vector_size_t kBatchRows = 32;
  constexpr int64_t kCapacity = 128 << 20;
  auto build = makeRowVector(
      {"bk", "payload"},
      {makeFlatVector<int64_t>(512, [](auto row) { return row; }),
       makeFlatVector<std::string>(512, [](auto row) {
         return std::string(row < kBatchRows ? 1 : 64 << 10, 'a' + row % 26);
       })});
  auto probe = makeRowVector(
      {"pk"},
      {makeFlatVector<int64_t>(2 * kBatchRows, [](auto row) { return row; })});
  createDuckDbTable("probe", {probe});
  createDuckDbTable("build", {build});

  auto manager = createMemoryManager(kCapacity, kCapacity);
  auto queryPool =
      manager->addRootPool("", kCapacity, memory::MemoryReclaimer::create());
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "payload"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr,
      {{core::QueryConfig::kPreferredOutputBatchRows,
        std::to_string(kBatchRows)},
       {core::QueryConfig::kPreferredOutputBatchBytes,
        std::to_string(2 << 20)}},
      queryPool);
  auto cursor = TaskCursor::create(params);
  const auto& task = cursor->task();
  auto cancel = folly::makeGuard([&] {
    if (task->isRunning()) {
      task->requestCancel().wait();
    }
  });
  ASSERT_TRUE(cursor->moveNext());
  ASSERT_EQ(cursor->current()->size(), kBatchRows);
  ASSERT_EQ(
      toPlanStats(task->taskStats()).at(params.planNode->id()).spilledBytes, 0);
  std::vector<RowVectorPtr> results{cursor->current()};
  {
    // Leave the published build table reclaimable, and consume exactly the
    // rest of the query pool. The next output must copy 2 MiB of strings.
    auto pressure = queryPool->addLeafChild("other operator");
    auto tail = queryPool->addLeafChild("other operator tail");
    memory::ContiguousAllocation bulkAllocation;
    memory::ContiguousAllocation tailAllocation;
    constexpr uint64_t kQuantum = 8 << 20;
    const auto bulkBytes = queryPool->freeBytes() / kQuantum * kQuantum;
    ASSERT_GT(bulkBytes, 0);
    pressure->allocateContiguous(
        memory::AllocationTraits::numPages(bulkBytes), bulkAllocation);
    if (const auto remainder = queryPool->freeBytes()) {
      tail->allocateContiguous(
          memory::AllocationTraits::numPages(remainder), tailAllocation);
    }
    ASSERT_EQ(queryPool->freeBytes(), 0);
    ASSERT_TRUE(cursor->moveNext());
    results.push_back(cursor->current());
  }
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  EXPECT_GT(
      toPlanStats(task->taskStats()).at(params.planNode->id()).spilledBytes, 0);
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT pk, payload FROM probe JOIN build ON pk = bk",
      duckDbQueryRunner_);
}

void HashProbeReclaimTest::testCancellationDuringOutputSpill(
    bool finalBuildOutput) {
  constexpr vector_size_t kRows = 64;
  constexpr vector_size_t kBatchRows = 32;
  const auto buildRows = finalBuildOutput ? kRows * 4 : kRows;
  auto keys = makeConstant<int64_t>(0, kRows);
  auto ids = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto probe = makeRowVector({"pk", "pid"}, {keys, ids});
  auto build = makeRowVector(
      {"bk", "bid"},
      {makeConstant<int64_t>(0, buildRows),
       makeFlatVector<int64_t>(buildRows, [](auto row) { return row; })});
  createDuckDbTable("p", {probe});
  createDuckDbTable("b", {build});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  const std::vector<std::string> columns = finalBuildOutput
      ? std::vector<std::string>{"bid"}
      : std::vector<std::string>{"pid", "bid"};
  auto plan = PlanBuilder(id)
                  .values({probe})
                  .hashJoin(
                      {"pk"},
                      {"bk"},
                      PlanBuilder(id).values({build}).planNode(),
                      "",
                      columns,
                      finalBuildOutput ? core::JoinType::kRightSemiFilter
                                       : core::JoinType::kInner)
                  .planNode();

  BOLT_TEST_VALUE_ENABLE();
  for (const bool cancelAfterFirstAppend : {false, true}) {
    SCOPED_TRACE(
        fmt::format("cancel after first append {}", cancelAfterFirstAppend));
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = plan;
    params.serialExecution = true;
    params.spillDirectory = dir->path;
    params.queryCtx = newSpillQuery(
        nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "32"}});
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cleanup = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    ASSERT_TRUE(cursor->moveNext());
    ASSERT_EQ(cursor->current()->size(), kBatchRows);
    folly::Baton<> appendStarted;
    std::future<void> cancellation;
    if (cancelAfterFirstAppend) {
      cancellation = std::async(std::launch::async, [&] {
        if (appendStarted.try_wait_for(std::chrono::seconds(5))) {
          task->requestCancel();
        }
      });
    }
    int32_t outputAppends = 0;
    SCOPED_TESTVALUE_SET(
        "bytedance::bolt::exec::SpillState::appendToPartition",
        std::function<void(SpillState*)>([&](SpillState* state) {
          if (state->maxPartitions() != 1) {
            return;
          }
          if (++outputAppends == 1 && cancelAfterFirstAppend) {
            appendStarted.post();
            EXPECT_EQ(
                cancellation.wait_for(std::chrono::seconds(2)),
                std::future_status::ready);
          }
        }));
    if (cancelAfterFirstAppend) {
      std::string failure;
      try {
        reclaimTaskMemory(*task);
      } catch (const BoltException& error) {
        failure = error.message();
      }
      EXPECT_NE(failure.find("cancelled"), std::string::npos) << failure;
      EXPECT_TRUE(task->isCancelled());
      EXPECT_EQ(outputAppends, 1);
    } else {
      EXPECT_GT(reclaimTaskMemory(*task), 0);
      const auto outputRows = finalBuildOutput ? buildRows : kRows * buildRows;
      EXPECT_EQ(outputAppends, outputRows / kBatchRows - 1);
      std::vector<RowVectorPtr> results{cursor->current()};
      while (cursor->moveNext()) {
        results.push_back(cursor->current());
      }
      assertResults(
          results,
          plan->outputType(),
          finalBuildOutput
              ? "SELECT bid FROM b WHERE EXISTS (SELECT 1 FROM p WHERE pk = bk)"
              : "SELECT pid, bid FROM p JOIN b ON pk = bk",
          duckDbQueryRunner_);
    }
  }
}

DEBUG_ONLY_TEST_F(HashProbeReclaimTest, cancelStopsPendingOutputSpill) {
  testCancellationDuringOutputSpill(false);
}

DEBUG_ONLY_TEST_F(HashProbeReclaimTest, cancelStopsFinalBuildSideSpill) {
  testCancellationDuringOutputSpill(true);
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingFinalBatchFilterOnly) {
  constexpr vector_size_t kRows = 16;
  constexpr int64_t kCapacity = 128 << 20;
  constexpr int64_t kPayloadBytes = 512 << 10;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto build = makeRowVector(
      {"bk", "bid", "padding"},
      {makeFlatVector<int64_t>(2048, [](auto row) { return row; }),
       makeFlatVector<int64_t>(2048, [](auto row) { return row; }),
       makeFlatVector<std::string>(2048, [](auto row) {
         return std::string(16 << 10, 'a' + row % 26);
       })});
  createDuckDbTable("b", {build});
  createDuckDbTable(
      "p",
      {makeRowVector(
          {"pk", "payload_size"},
          {keys, makeFlatVector<int64_t>(kRows, [](auto row) {
             return kPayloadBytes + row % 3;
           })})});

  for (const bool projectPayload : {true, false}) {
    SCOPED_TRACE(
        fmt::format("join projects its predicate input {}", projectPayload));
    auto manager = createMemoryManager(kCapacity, kCapacity);
    auto root =
        manager->addRootPool("", kCapacity, memory::MemoryReclaimer::create());
    auto pressure = root->addLeafChild("concurrent consumer");
    core::PlanNodeId sourceId;
    // Values retains its input vector after the source operator closes.
    std::shared_ptr<memory::MemoryPool> sourcePool;
    auto payload = std::make_shared<LazyVector>(
        pool(),
        VARCHAR(),
        kRows,
        std::make_unique<bolt::test::SimpleVectorLoader>([&](RowSet rows) {
          EXPECT_EQ(rows.size(), kRows);
          // Another consumer occupies spare query capacity during this read.
          // The source must materialize the same strings in both plans.
          constexpr uint64_t kQuantum = 8 << 20;
          const auto bytes = root->freeBytes() / kQuantum * kQuantum;
          BOLT_CHECK_GT(bytes, 0);
          memory::ContiguousAllocation held;
          pressure->allocateContiguous(
              memory::AllocationTraits::numPages(bytes), held);
          auto* driver = driverThreadContext()->driverCtx()->driver;
          auto* source = driver->findOperator(sourceId);
          BOLT_CHECK_NOT_NULL(source);
          sourcePool = source->pool()->shared_from_this();
          bolt::test::VectorMaker reader(sourcePool.get());
          return reader.flatVector<std::string>(kRows, [](auto row) {
            return std::string(kPayloadBytes + row % 3, 'x');
          });
        }));
    auto probe = makeRowVector({"pk", "payload"}, {keys, payload});
    auto id = std::make_shared<core::PlanNodeIdGenerator>();
    std::vector<std::string> outputs{"pk", "bid", "padding"};
    if (projectPayload) {
      outputs.push_back("payload");
    }
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = PlanBuilder(id)
                          .values({probe})
                          .capturePlanNodeId(sourceId)
                          .hashJoin(
                              {"pk"},
                              {"bk"},
                              PlanBuilder(id).values({build}).planNode(),
                              "length(payload) % 2 = bid % 2",
                              outputs)
                          .project({"pk", "bid", "length(padding) AS bytes"})
                          .planNode();
    params.serialExecution = true;
    params.spillDirectory = dir->path;
    params.queryCtx = newSpillQuery(nullptr, {}, root);
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    EXPECT_GT(
        toPlanStats(task->taskStats())
            .at(params.planNode->sources()[0]->id())
            .spilledBytes,
        0);
    assertResults(
        results,
        params.planNode->outputType(),
        "SELECT pk, bid, length(padding) FROM p JOIN b "
        "ON pk = bk AND payload_size % 2 = bid % 2",
        duckDbQueryRunner_);
  }
}

TEST_F(HashProbeReclaimTest, lazyArrayMapColumnsAcrossSlicedProbeBatches) {
  constexpr vector_size_t kRows = 16;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto build = makeRowVector({"bk"}, {keys});
  auto source = makeRowVector(
      {"pk", "payload", "map_payload"},
      {keys,
       makeArrayVector<int64_t>(
           kRows, [](auto) { return 1; }, [](auto row) { return 100 + row; }),
       makeMapVector<int64_t, int64_t>(
           kRows,
           [](auto) { return 1; },
           [&](auto row) { return 100 + row % (kRows / 2); },
           [](auto row) { return 100 + row; })});
  createDuckDbTable("p", {source});
  createDuckDbTable("b", {build});

  int32_t arrayLoads = 0;
  int32_t mapLoads = 0;
  std::vector<RowVectorPtr> batches;
  for (auto start : {0, kRows / 2}) {
    const auto batch =
        std::static_pointer_cast<RowVector>(source->slice(start, kRows / 2));
    auto children = batch->children();
    auto arraySlice = children[1];
    children[1] = std::make_shared<LazyVector>(
        pool(),
        arraySlice->type(),
        arraySlice->size(),
        std::make_unique<bolt::test::SimpleVectorLoader>(
            [&, arraySlice](RowSet /*rows*/) {
              ++arrayLoads;
              return arraySlice;
            }));
    auto mapSlice = children[2];
    children[2] = std::make_shared<LazyVector>(
        pool(),
        mapSlice->type(),
        mapSlice->size(),
        std::make_unique<bolt::test::SimpleVectorLoader>(
            [&, mapSlice](RowSet /*rows*/) {
              ++mapLoads;
              return mapSlice;
            }));
    batches.push_back(
        makeRowVector({"pk", "payload", "map_payload"}, children));
  }

  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values(batches)
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "payload", "map_payload"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "4"}});
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    auto copy =
        BaseVector::create<RowVector>(output->type(), output->size(), pool());
    copy->copy(output.get(), 0, 0, output->size());
    results.push_back(std::move(copy));
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT pk, payload, map_payload FROM p JOIN b ON pk = bk",
      duckDbQueryRunner_);
  EXPECT_EQ(arrayLoads, 2);
  EXPECT_EQ(mapLoads, 2);
}

TEST_F(HashProbeReclaimTest, lazyArrayColumnLoadsOnlyPassingRows) {
  constexpr vector_size_t kRows = 8;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto arrays = makeArrayVector<int64_t>(
      kRows, [](auto) { return 1; }, [](auto row) { return row; });
  auto matches = makeFlatVector<int64_t>({0, 2, 4, 6});
  int32_t loads = 0;
  std::vector<vector_size_t> requestedRows;
  auto lazyArray = std::make_shared<LazyVector>(
      pool(),
      arrays->type(),
      kRows,
      std::make_unique<bolt::test::SimpleVectorLoader>([&](RowSet rows) {
        ++loads;
        requestedRows.assign(rows.begin(), rows.end());
        return arrays;
      }));
  auto probe = makeRowVector({"pk", "payload"}, {keys, lazyArray});
  auto build = makeRowVector({"bk"}, {matches});
  createDuckDbTable(
      "probe", {makeRowVector({"pk", "payload"}, {keys, arrays})});
  createDuckDbTable("build", {build});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "payload"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "2"}});
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertResults(
      results,
      params.planNode->outputType(),
      "SELECT pk, payload FROM probe JOIN build ON pk = bk",
      duckDbQueryRunner_);
  EXPECT_EQ(loads, 1);
  EXPECT_EQ(requestedRows, (std::vector<vector_size_t>{0, 2, 4, 6}));
}

TEST_F(HashProbeReclaimTest, selectivelyLoadPresentRowFields) {
  constexpr vector_size_t kRows = 16;
  auto keys = makeFlatVector<int64_t>(kRows, [](auto row) { return row; });
  auto selected = makeLazyFlatVector<int64_t>(
      kRows,
      [](auto row) { return 100 + row; },
      [](auto) { return false; },
      kRows / 2,
      [](auto i) { return 2 * i; });
  auto nested = std::make_shared<RowVector>(
      pool(),
      ROW({"unused", "value"}, {BIGINT(), BIGINT()}),
      nullptr,
      kRows,
      std::vector<VectorPtr>{nullptr, selected});
  auto probe = makeRowVector({"pk", "nested"}, {keys, nested});
  auto matches =
      makeFlatVector<int64_t>(kRows / 2, [](auto row) { return 2 * row; });
  auto build = makeRowVector({"bk"}, {matches});
  auto id = std::make_shared<core::PlanNodeIdGenerator>();
  auto dir = TempDirectoryPath::create();
  CursorParameters params;
  params.planNode = PlanBuilder(id)
                        .values({probe})
                        .hashJoin(
                            {"pk"},
                            {"bk"},
                            PlanBuilder(id).values({build}).planNode(),
                            "",
                            {"pk", "nested"})
                        .project({"pk", "nested.value AS v"})
                        .planNode();
  params.serialExecution = true;
  params.spillDirectory = dir->path;
  params.queryCtx = newSpillQuery(
      nullptr, {{core::QueryConfig::kPreferredOutputBatchRows, "2"}});
  auto cursor = TaskCursor::create(params);
  std::vector<RowVectorPtr> results;
  while (cursor->moveNext()) {
    results.push_back(cursor->current());
  }
  assertEqualResults(
      {makeRowVector(
          {"pk", "v"},
          {matches,
           makeFlatVector<int64_t>(
               kRows / 2, [](auto i) { return 100 + 2 * i; })})},
      results);
}

TEST_F(HashProbeReclaimTest, rightSemiDoesNotReserveOutputWhileMarkingMatches) {
  constexpr int64_t kCapacity = 128 << 20;
  constexpr vector_size_t kRows = 16;
  auto build = makeRowVector(
      {"bk", "payload"},
      {makeFlatVector<int64_t>(2048, [](auto row) { return row; }),
       makeFlatVector<std::string>(2048, [](auto row) {
         return std::string(8 << 10, 'a' + row % 26);
       })});
  createDuckDbTable("b", {build});
  for (const int64_t outputBytes : {64 << 10, 10 << 20}) {
    SCOPED_TRACE(fmt::format("preferred output bytes {}", outputBytes));
    auto manager = createMemoryManager(kCapacity, kCapacity);
    auto root =
        manager->addRootPool("", kCapacity, memory::MemoryReclaimer::create());
    auto pressure = root->addLeafChild("concurrent consumer");
    std::optional<memory::ContiguousAllocation> held;
    core::PlanNodeId joinId;
    std::optional<uint64_t> spilledWhileProbing;
    auto makeProbe = [&](bool first) {
      auto key = std::make_shared<LazyVector>(
          pool(),
          BIGINT(),
          kRows,
          std::make_unique<bolt::test::SimpleVectorLoader>([&, first](RowSet) {
            if (first) {
              // Keep 8 to 16 MiB available, enough to record 16 matches.
              constexpr uint64_t kQuantum = 8 << 20;
              BOLT_CHECK_GE(root->freeBytes(), 2 * kQuantum);
              const auto bytes = (root->freeBytes() / kQuantum - 1) * kQuantum;
              held.emplace();
              pressure->allocateContiguous(
                  memory::AllocationTraits::numPages(bytes), *held);
              EXPECT_GE(root->freeBytes(), kQuantum);
              EXPECT_LT(root->freeBytes(), 2 * kQuantum);
            } else {
              held.reset();
              auto* driver = driverThreadContext()->driverCtx()->driver;
              spilledWhileProbing = toPlanStats(driver->task()->taskStats())
                                        .at(joinId)
                                        .spilledBytes;
            }
            return makeFlatVector<int64_t>(kRows, [&, first](auto row) {
              return first ? row : kRows + row;
            });
          }));
      return makeRowVector({"pk"}, {key});
    };
    auto id = std::make_shared<core::PlanNodeIdGenerator>();
    auto dir = TempDirectoryPath::create();
    CursorParameters params;
    params.planNode = PlanBuilder(id)
                          .values({makeProbe(true), makeProbe(false)})
                          .hashJoin(
                              {"pk"},
                              {"bk"},
                              PlanBuilder(id).values({build}).planNode(),
                              "",
                              {"bk", "payload"},
                              core::JoinType::kRightSemiFilter)
                          .capturePlanNodeId(joinId)
                          .project({"bk", "length(payload) AS bytes"})
                          .planNode();
    params.serialExecution = true;
    params.spillDirectory = dir->path;
    params.queryCtx = newSpillQuery(
        nullptr,
        {{core::QueryConfig::kPreferredOutputBatchBytes,
          std::to_string(outputBytes)}},
        root);
    auto cursor = TaskCursor::create(params);
    const auto& task = cursor->task();
    auto cancel = folly::makeGuard([&] {
      if (task->isRunning()) {
        task->requestCancel().wait();
      }
    });
    std::vector<RowVectorPtr> results;
    while (cursor->moveNext()) {
      results.push_back(cursor->current());
    }
    ASSERT_TRUE(spilledWhileProbing.has_value());
    EXPECT_EQ(*spilledWhileProbing, 0);
    assertResults(
        results,
        params.planNode->outputType(),
        "SELECT bk, length(payload) FROM b WHERE bk BETWEEN 0 AND 31",
        duckDbQueryRunner_);
  }
}

} // namespace
} // namespace bytedance::bolt::exec::test
