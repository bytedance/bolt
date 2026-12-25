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
  return task.pool()->reclaim(1, 0, stats);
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

class HashProbeReclaimTest : public OperatorTestBase {
 protected:
  void testPartialLimit(
      bool reclaimAfterExit,
      core::JoinType joinType,
      int32_t hotKey = 0);
  void testLazyProbePayload(int32_t collectionKind, bool filtered = false);

  void testReclaimAfterOutput(
      bool reclaimOnRestoredPartition,
      bool spillEnabled = true,
      bool hybridJoin = false,
      bool zeroPartitionBits = false);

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
    bool hybridJoin,
    bool zeroPartitionBits) {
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
    EXPECT_EQ(reclaimTaskMemory(*task) > 0, !zeroPartitionBits);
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

void HashProbeReclaimTest::testLazyProbePayload(
    int32_t collectionKind,
    bool filtered) {
  constexpr vector_size_t kRows = 256;
  bool loaded = false;
  bool reclaimedWhileLoading = false;
  auto payload = makeLazyFlatVector<int64_t>(kRows, [&](auto row) {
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
    return row;
  });
  auto keys = makeFlatVector<int64_t>(kRows, [](auto i) { return i; });
  auto unused = makeLazyFlatVector<int64_t>(kRows, [&](auto row) {
    // Preloading must not touch unused columns. Re-probing may spill the
    // complete input, which materializes them outside arbitration.
    EXPECT_TRUE(reclaimedWhileLoading);
    EXPECT_FALSE(memory::underMemoryArbitration());
    return row;
  });
  VectorPtr projected = payload;
  VectorPtr expectedProjected = keys;
  if (collectionKind == 1) {
    auto array = makeArrayVector<int64_t>(
        kRows, [](auto) { return 1; }, [](auto i) { return i; });
    array->elements() = payload;
    projected = array;
    expectedProjected = makeArrayVector<int64_t>(
        kRows, [](auto) { return 1; }, [](auto i) { return i; });
  } else if (collectionKind == 2) {
    auto map = makeMapVector<int64_t, int64_t>(
        kRows,
        [](auto) { return 1; },
        [](auto i) { return i; },
        [](auto i) { return i; });
    map->mapValues() = payload;
    projected = map;
    expectedProjected = makeMapVector<int64_t, int64_t>(
        kRows,
        [](auto) { return 1; },
        [](auto i) { return i; },
        [](auto i) { return i; });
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

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyProbePayload) {
  testLazyProbePayload(0);
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyArrayElements) {
  testLazyProbePayload(1);
}

TEST_F(HashProbeReclaimTest, reclaimWhileLoadingLazyMapValues) {
  testLazyProbePayload(2);
}

TEST_F(HashProbeReclaimTest, lazyLoadingReclaimsBeforeFilterAccumulation) {
  testLazyProbePayload(0, true);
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

} // namespace
} // namespace bytedance::bolt::exec::test
