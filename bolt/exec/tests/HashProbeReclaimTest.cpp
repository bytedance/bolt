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

#include <condition_variable>

#include <fmt/format.h>
#include <folly/ScopeGuard.h>
#include <folly/executors/CPUThreadPoolExecutor.h>

#include "bolt/common/file/FileSystems.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/tests/utils/OperatorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"

namespace bytedance::bolt::exec::test {
namespace {

uint64_t reclaimTaskMemory(Task& task) {
  memory::ScopedMemoryArbitrationContext arbitration;
  memory::MemoryReclaimer::Stats stats;
  return task.pool()->reclaim(1, 0, stats);
}

class HashProbeReclaimTest : public OperatorTestBase {
 protected:
  void testReclaimAfterOutput(
      bool reclaimOnRestoredPartition,
      bool spillEnabled = true,
      bool hybridJoin = false);

  std::shared_ptr<core::QueryCtx> newSpillQuery(
      folly::Executor* executor = nullptr,
      std::unordered_map<std::string, std::string> configs = {},
      std::shared_ptr<memory::MemoryPool> queryPool = nullptr) {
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
        std::move(queryPool));
  }

  void SetUp() override {
    OperatorTestBase::SetUp();
    filesystems::registerLocalFileSystem();
  }
};

void HashProbeReclaimTest::testReclaimAfterOutput(
    bool reclaimOnRestoredPartition,
    bool spillEnabled,
    bool hybridJoin) {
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
    configs.emplace(core::QueryConfig::kSpillNumPartitionBits, "1");
    configs.emplace(
        core::QueryConfig::kHashJoinSkewedPartitionEnabled, "false");
  }
  if (!spillEnabled) {
    configs.emplace(core::QueryConfig::kJoinSpillEnabled, "false");
  }
  configs.emplace(
      core::QueryConfig::kHybridJoinEnabled, hybridJoin ? "true" : "false");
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
    // partition has more input after its first result.
    EXPECT_GT(reclaimTaskMemory(*task), 0);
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

TEST_F(HashProbeReclaimTest, spillDisabledDoesNotReclaim) {
  testReclaimAfterOutput(false, false);
}

TEST_F(HashProbeReclaimTest, hybridJoinDoesNotReclaim) {
  testReclaimAfterOutput(false, true, true);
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
       "SELECT payload, build_key IN (SELECT probe_key FROM probe) FROM build"}};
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

      // Reclaim with the task's existing reservations and no spare capacity
      // from the root, then restore the unused credit before the next pull.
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

} // namespace
} // namespace bytedance::bolt::exec::test
