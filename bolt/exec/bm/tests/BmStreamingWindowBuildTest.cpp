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

#include "bolt/exec/bm/BmStreamingWindowBuild.h"
#include "bolt/exec/bm/BmAggregateWindow.h"
#include "bolt/exec/bm/BmWindowPartition.h"

#include "bolt/common/base/SpillConfig.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/common/memory/bm/file/tests/FileSegmentAllocatorTestUtil.h"
#include "bolt/common/memory/bm/io/DiskIoScheduler.h"
#include "bolt/common/memory/sparksql/ConfigurationResolver.h"
#include "bolt/common/memory/sparksql/ExecutionMemoryPool.h"
#include "bolt/common/memory/sparksql/MemoryTarget.h"
#include "bolt/common/memory/sparksql/NativeMemoryManagerFactory.h"
#include "bolt/common/memory/sparksql/Spiller.h"
#include "bolt/common/memory/sparksql/TaskMemoryManager.h"
#include "bolt/exec/Driver.h"
#include "bolt/exec/PlanNodeStats.h"
#include "bolt/exec/Task.h"
#include "bolt/exec/Window.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/OperatorTestBase.h"
#include "bolt/exec/tests/utils/PlanBuilder.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "bolt/vector/DecodedVector.h"

#include <folly/String.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>

using namespace bytedance::bolt::exec::test;

namespace bytedance::bolt::exec {
namespace {

class BmStreamingWindowBuildTest : public OperatorTestBase {
 public:
  void SetUp() override {
    OperatorTestBase::SetUp();
    bytedance::bolt::window::prestosql::registerAllWindowFunctions();
    filesystems::registerLocalFileSystem();
  }
};

class BmStreamingWindowBuildDiskIoTest : public BmStreamingWindowBuildTest {
 public:
  void SetUp() override {
    try {
      memory::bm::diskIoScheduler().ensureReady();
    } catch (const std::exception& e) {
      if (std::string(e.what()).find("io_uring_queue_init failed") !=
          std::string::npos) {
        GTEST_SKIP() << e.what();
      }
      throw;
    }
    BmStreamingWindowBuildTest::SetUp();
  }
};

class PlainWindowPartition final : public WindowPartition {
 public:
  PlainWindowPartition()
      : WindowPartition(
            std::vector<column_index_t>{},
            std::vector<std::pair<column_index_t, core::SortOrder>>{}) {}
};

struct AutoSpillTestStats {
  uint64_t triggers{0};
  uint64_t requestedBytes{0};
  uint64_t reclaimedBytes{0};
  uint64_t shrunkenBytes{0};
  uint64_t returnedBytes{0};
};

int64_t nextAutoSpillTaskAttemptId() {
  static std::atomic<int64_t> id{0};
  return id++;
}

class AutoReclaimSpiller final : public memory::sparksql::Spiller {
 public:
  explicit AutoReclaimSpiller(std::function<int64_t(int64_t)> spill)
      : spill_(std::move(spill)) {}

  int64_t spill(memory::sparksql::MemoryTargetWeakPtr /*self*/, int64_t size)
      override {
    if (size <= 0) {
      return 0;
    }
    return spill_(size);
  }

  const std::set<memory::sparksql::SpillerPhase>& applicablePhases() override {
    return memory::sparksql::SpillerHelper::phaseSetAll();
  }

 private:
  std::function<int64_t(int64_t)> spill_;
};

class AutoSpillTestContext {
 public:
  AutoSpillTestContext(std::string name, int64_t memoryLimitBytes)
      : memoryLimitBytes_(memoryLimitBytes) {
    initializeExecutionMemoryPool(memoryLimitBytes_);
    taskMemoryManager_ = std::make_shared<memory::sparksql::TaskMemoryManager>(
        memory::sparksql::ExecutionMemoryPool::instance(),
        nextAutoSpillTaskAttemptId());

    std::unordered_map<std::string, std::string> sessionConf;
    sessionConf.emplace(
        memory::sparksql::ConfigurationResolver::kDynamicMemoryQuotaManager,
        "false");
    memory::sparksql::NativeMemoryManagerFactoryParam param{
        .name = std::move(name),
        .memoryIsolation = false,
        .conservativeTaskOffHeapMemorySize = memoryLimitBytes_,
        .overAcquiredRatio = 0,
        .taskMemoryManager = taskMemoryManager_,
        .sessionConf = std::move(sessionConf)};
    holder_ =
        memory::sparksql::NativeMemoryManagerFactory::contextInstance(param);
    BOLT_CHECK_NOT_NULL(holder_);

    memory::sparksql::SpillerPtr spiller = std::make_shared<AutoReclaimSpiller>(
        [this](int64_t size) { return spillFixedSize(size); });
    holder_->appendSpiller(spiller);
  }

  ~AutoSpillTestContext() {
    delete holder_;
    holder_ = nullptr;

    memory::sparksql::MemoryTargetBuilder::invalidate(
        taskMemoryManager_, false, memoryLimitBytes_);
    if (memory::sparksql::ExecutionMemoryPool::inited()) {
      memory::sparksql::ExecutionMemoryPool::instance()
          ->releaseAllMemoryForTask(taskMemoryManager_->getTaskAttemptId());
    }
  }

  std::shared_ptr<memory::MemoryPool> rootPool() const {
    BOLT_CHECK_NOT_NULL(holder_);
    auto pool = holder_->getManager()->getAggregateMemoryPool();
    BOLT_CHECK_NOT_NULL(pool);
    return pool->shared_from_this();
  }

  AutoSpillTestStats stats() const {
    std::lock_guard<std::mutex> lock(statsMutex_);
    return stats_;
  }

 private:
  static void initializeExecutionMemoryPool(int64_t memoryLimitBytes) {
    BOLT_CHECK_GT(memoryLimitBytes, 0);
    constexpr int64_t minMemoryMaxWaitMs = 10'000;
    constexpr int32_t maxTaskNumber = 1;
    if (!memory::sparksql::ExecutionMemoryPool::inited()) {
      memory::sparksql::ExecutionMemoryPool::init(
          true, memoryLimitBytes, maxTaskNumber, {}, minMemoryMaxWaitMs);
      return;
    }
    BOLT_CHECK_GE(
        memory::sparksql::ExecutionMemoryPool::instance()->maxTaskNumber(),
        maxTaskNumber);
    memory::sparksql::ExecutionMemoryPool::testingResetPoolSize(
        memoryLimitBytes);
  }

  int64_t spillFixedSize(int64_t size) {
    BOLT_CHECK_NOT_NULL(holder_);
    BOLT_CHECK_GT(size, 0);
    {
      std::lock_guard<std::mutex> lock(statsMutex_);
      ++stats_.triggers;
      stats_.requestedBytes += static_cast<uint64_t>(size);
    }

    auto manager = holder_->getManager();
    BOLT_CHECK_NOT_NULL(manager);
    auto aggregatePool = manager->getAggregateMemoryPool();
    BOLT_CHECK_NOT_NULL(aggregatePool);

    memory::MemoryReclaimer::Stats reclaimStats;
    uint64_t reclaimed = 0;
    {
      memory::ScopedMemoryArbitrationContext arbitrationContext{
          aggregatePool.get()};
      reclaimed = aggregatePool->reclaim(
          static_cast<uint64_t>(size), 10'000, reclaimStats);
    }
    const auto shrunken = manager->shrink(size);

    std::lock_guard<std::mutex> lock(statsMutex_);
    stats_.reclaimedBytes += reclaimed;
    stats_.shrunkenBytes += static_cast<uint64_t>(shrunken);
    stats_.returnedBytes += static_cast<uint64_t>(shrunken);
    return shrunken;
  }

  const int64_t memoryLimitBytes_;
  mutable std::mutex statsMutex_;
  AutoSpillTestStats stats_;
  std::shared_ptr<memory::sparksql::TaskMemoryManager> taskMemoryManager_;
  memory::sparksql::BoltMemoryManagerHolder* holder_{nullptr};
};

std::shared_ptr<memory::bm::BufferManager> createWindowTestBufferManager(
    memory::MemoryPool* root,
    const std::string& name) {
  memory::bm::BufferManagerConfig config;
  config.poolName = name;
  config.spillStoreConfig.fileAllocatorConfig =
      memory::bm::test::ValidConfigWithDirectory(
          memory::bm::test::UniqueTempDir(name));
  return memory::bm::BufferManager::Create(*root, std::move(config));
}

std::shared_ptr<Task> runBmStreamingWindow(
    const core::PlanNodePtr& plan,
    const std::string& duckDbSql,
    DuckDbQueryRunner& duckDbQueryRunner,
    const std::string& spillDirectory) {
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  return AssertQueryBuilder(plan, duckDbQueryRunner)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory)
      .assertResults(duckDbSql);
}

std::shared_ptr<Task> makeDirectWindowTask(
    const core::PlanNodePtr& plan,
    const std::string& spillDirectory,
    std::shared_ptr<memory::MemoryPool> queryPool = nullptr,
    std::unordered_map<std::string, std::string> extraConfig = {}) {
  core::PlanFragment fragment;
  fragment.planNode = plan;
  auto queryCtx = core::QueryCtx::create();
  std::unordered_map<std::string, std::string> config{
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kSpillEnabled, "true"},
      {core::QueryConfig::kWindowSpillEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"},
  };
  for (auto& [key, value] : extraConfig) {
    config[key] = std::move(value);
  }
  queryCtx->testingOverrideConfigUnsafe(std::move(config));
  if (queryPool != nullptr) {
    queryCtx->testingOverrideMemoryPool(std::move(queryPool));
  }
  return Task::create(
      "bm-streaming-window-direct",
      std::move(fragment),
      0,
      std::move(queryCtx),
      Task::ExecutionMode::kParallel,
      Consumer{},
      0,
      common::SpillDiskOptions{spillDirectory, true});
}

struct AutoSpillWindowRunStats {
  AutoSpillTestStats autoSpill;
  memory::bm::BufferManagerStats bufferManager;
  uint64_t outputReclaimedBytes{0};
};

RowVectorPtr expectedSortWindowResults(
    memory::MemoryPool* pool,
    const RowVectorPtr& data,
    const std::vector<std::string>& functions) {
  auto plan = PlanBuilder().values({data}).window(functions).planNode();
  TestWindowInjection windowInjection(WindowBuildType::kSortWindowBuild);
  return AssertQueryBuilder(plan).copyResults(pool);
}

void runAutoSpillWindow(
    const core::PlanNodePtr& plan,
    const std::vector<RowVectorPtr>& input,
    const RowVectorPtr& expected,
    AutoSpillTestContext& context,
    AutoSpillWindowRunStats* runStats) {
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);
  ASSERT_NE(nullptr, expected);
  ASSERT_NE(nullptr, runStats);

  auto spillDirectory = TempDirectoryPath::create();
  auto task =
      makeDirectWindowTask(plan, spillDirectory->path, context.rootPool());
  ASSERT_NE(nullptr, task->bufferManager());

  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));
  task->testingIncrementThreads();
  driver->state().setThread();
  auto leaveDriverGuard =
      folly::makeGuard([&]() { task->leave(driver->state(), nullptr); });
  ScopedDriverThreadContext scopedDriverThreadContext{driver->driverCtx()};

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();

  for (const auto& batch : input) {
    ASSERT_TRUE(window.needsInput());
    window.addInput(batch);
  }

  runStats->autoSpill = context.stats();
  EXPECT_GT(runStats->autoSpill.triggers, 0);
  EXPECT_GT(runStats->autoSpill.returnedBytes, 0);
  EXPECT_GT(task->bufferManager()->stats().spillWriteBytes, 0);

  window.noMoreInput();
  vector_size_t outputRows = 0;
  for (auto attempts = 0; attempts < 128 && !window.isFinished(); ++attempts) {
    Operator::NonReclaimableSectionGuard guard(&window);
    auto output = window.getOutput();
    if (output == nullptr) {
      continue;
    }

    runStats->outputReclaimedBytes += task->bufferManager()->Reclaim(
        task->bufferManager()->reclaimableBytes());

    ASSERT_LE(outputRows + output->size(), expected->size());
    for (auto row = 0; row < output->size(); ++row) {
      ASSERT_TRUE(output->equalValueAt(expected.get(), row, outputRows + row))
          << "Mismatch at output row " << outputRows + row;
    }
    outputRows += output->size();
  }

  EXPECT_EQ(expected->size(), outputRows);
  EXPECT_TRUE(window.isFinished());
  runStats->bufferManager = task->bufferManager()->stats();
  EXPECT_GT(runStats->bufferManager.spillReadCount, 0);
  EXPECT_GT(runStats->outputReclaimedBytes, 0);
}

std::string selectAllWithWindowFunctions(
    const RowVectorPtr& data,
    const std::vector<std::string>& functions) {
  auto rowType = asRowType(data->type());
  return fmt::format(
      "SELECT {}, {} FROM tmp",
      folly::join(", ", rowType->names()),
      folly::join(", ", functions));
}

std::shared_ptr<Task> runBmStreamingWindow(
    const RowVectorPtr& data,
    const core::PlanNodePtr& plan,
    const std::vector<std::string>& functions,
    DuckDbQueryRunner& duckDbQueryRunner,
    const std::string& spillDirectory) {
  return runBmStreamingWindow(
      plan,
      selectAllWithWindowFunctions(data, functions),
      duckDbQueryRunner,
      spillDirectory);
}

TEST_F(BmStreamingWindowBuildTest, outputBatchSizeRecoversAfterWideRows) {
  constexpr vector_size_t size = 1024;
  constexpr vector_size_t capacity = 128;
  auto data = makeRowVector(
      {"s", "v"},
      {makeFlatVector<int64_t>(size, [](auto row) { return row; }),
       makeFlatVector<std::string>(size, [](auto row) {
         return row < capacity ? std::string(4096, 'x') : "x";
       })});
  CursorParameters params;
  params.planNode = PlanBuilder()
                        .values({data})
                        .streamingWindow({"row_number() over (order by s)"})
                        .planNode();
  params.serialExecution = true;
  auto spillDirectory = TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryConfigs = {
      {core::QueryConfig::kPreferredOutputBatchRows, std::to_string(capacity)},
      {core::QueryConfig::kMaxOutputBatchRows, std::to_string(capacity)},
      {core::QueryConfig::kPreferredOutputBatchBytes, "8192"},
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  auto cursor = TaskCursor::create(params);
  vector_size_t rows = 0;
  vector_size_t minObservedBatchRows = capacity;
  bool recovered = false;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    ASSERT_GT(output->size(), 0);
    ASSERT_LE(output->size(), capacity);
    if (rows + output->size() < size) {
      minObservedBatchRows = std::min(minObservedBatchRows, output->size());
    }
    if (minObservedBatchRows == 1 && output->size() == capacity) {
      recovered = true;
    }
    DecodedVector keys(*output->childAt(0));
    DecodedVector values(*output->childAt(1));
    DecodedVector ranks(*output->childAt(2));
    for (vector_size_t i = 0; i < output->size(); ++i) {
      const auto row = rows + i;
      EXPECT_EQ(row, keys.valueAt<int64_t>(i));
      EXPECT_EQ(row + 1, ranks.valueAt<int64_t>(i));
      EXPECT_EQ(
          row < capacity ? std::string(4096, 'x') : "x",
          values.valueAt<StringView>(i).str());
    }
    rows += output->size();
    cursor->current().reset();
  }
  EXPECT_EQ(size, rows);
  EXPECT_EQ(1, minObservedBatchRows);
  EXPECT_TRUE(recovered);
}

TEST_F(BmStreamingWindowBuildTest, nonBmOutputBatchSizingIgnoresBmConfig) {
  constexpr vector_size_t size = 1024;
  constexpr vector_size_t capacity = 128;
  auto data = makeRowVector(
      {"s", "v"},
      {makeFlatVector<int64_t>(size, [](auto row) { return row; }),
       makeFlatVector<std::string>(size, [](auto row) {
         return row < capacity ? std::string(4096, 'x') : "x";
       })});
  auto spillDirectory = TempDirectoryPath::create();
  for (auto buildType :
       {WindowBuildType::kSortWindowBuild,
        WindowBuildType::kRowStreamingWindowBuild,
        WindowBuildType::kSpillableWindowBuild}) {
    SCOPED_TRACE(static_cast<int>(buildType));
    const bool spillable = buildType == WindowBuildType::kSpillableWindowBuild;
    auto plan =
        PlanBuilder()
            .values({data})
            .window(
                {spillable
                     ? "sum(s) over (order by s rows between unbounded preceding and unbounded following)"
                     : "row_number() over (order by s)"})
            .planNode();
    std::vector<vector_size_t> baselineBatchSizes;
    for (bool bmEnabled : {false, true}) {
      SCOPED_TRACE(bmEnabled);
      CursorParameters params;
      params.planNode = plan;
      params.serialExecution = true;
      params.spillDirectory = spillDirectory->path;
      params.queryConfigs = {
          {core::QueryConfig::kPreferredOutputBatchRows,
           std::to_string(capacity)},
          {core::QueryConfig::kMaxOutputBatchRows, std::to_string(capacity)},
          {core::QueryConfig::kPreferredOutputBatchBytes, "8192"},
          {core::QueryConfig::kBufferManagerEnabled, "true"},
          {core::QueryConfig::kBmStreamingWindowBuildEnabled,
           bmEnabled ? "true" : "false"}};
      TestWindowInjection injection(buildType);
      auto cursor = TaskCursor::create(params);
      vector_size_t rows = 0;
      std::vector<vector_size_t> batchSizes;
      while (cursor->moveNext()) {
        const auto& output = cursor->current();
        ASSERT_GT(output->size(), 0);
        ASSERT_LE(output->size(), capacity);
        bytedance::bolt::test::assertEqualVectors(
            data->slice(rows, output->size()),
            makeRowVector({output->childAt(0), output->childAt(1)}));
        DecodedVector ranks(*output->childAt(2));
        for (vector_size_t i = 0; i < output->size(); ++i) {
          EXPECT_EQ(
              spillable ? size * (size - 1) / 2 : rows + i + 1,
              ranks.valueAt<int64_t>(i));
        }
        rows += output->size();
        batchSizes.push_back(output->size());
        cursor->current().reset();
      }
      EXPECT_EQ(size, rows);
      if (buildType == WindowBuildType::kSortWindowBuild) {
        // Preserve the legacy pool-delta sizing, even with BM configured.
        ASSERT_GT(batchSizes.size(), 2);
        EXPECT_LT(batchSizes[batchSizes.size() - 2], capacity);
      }
      if (!bmEnabled) {
        baselineBatchSizes = std::move(batchSizes);
      } else {
        EXPECT_EQ(baselineBatchSizes, batchSizes);
      }
    }
  }
}

TEST_F(BmStreamingWindowBuildTest, firstOutputUsesStoredChunkWidth) {
  constexpr vector_size_t kRows = 128;
  constexpr vector_size_t kStringBytes = 128 << 10;
  auto input = makeRowVector(
      {"p", "v"},
      {makeFlatVector<int64_t>(kRows, [](auto) { return 0; }),
       makeFlatVector<std::string>(kRows, [](auto row) {
         return std::string(kStringBytes, 'a' + row % 26);
       })});
  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values({input})
          .streamingWindow({"count(1) over (partition by p rows between "
                            "unbounded preceding and unbounded following)"})
          .planNode();
  params.serialExecution = true;
  auto spillDirectory = TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryConfigs = {
      {core::QueryConfig::kPreferredOutputBatchRows, "128"},
      {core::QueryConfig::kMaxOutputBatchRows, "128"},
      {core::QueryConfig::kPreferredOutputBatchBytes, "1048576"},
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  auto cursor = TaskCursor::create(params);
  vector_size_t rows = 0;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    if (rows == 0) {
      ASSERT_GT(output->size(), 0);
      EXPECT_LE(output->size(), 8);
    }
    DecodedVector strings(*output->childAt(1));
    DecodedVector counts(*output->childAt(2));
    for (auto i = 0; i < output->size(); ++i) {
      const auto value = strings.valueAt<StringView>(i);
      EXPECT_EQ(kStringBytes, value.size());
      EXPECT_EQ('a' + (rows + i) % 26, value.data()[0]);
      EXPECT_EQ(kRows, counts.valueAt<int64_t>(i));
    }
    rows += output->size();
    cursor->current().reset();
  }
  EXPECT_EQ(kRows, rows);
}

TEST_F(BmStreamingWindowBuildTest, outputBatchUsesNextChunkWidth) {
  // 128 x (1 MiB - 64) reaches the 128 MiB chunk heap target (4 strings per
  // 4 MiB heap block) and seals chunk 0 before the 32 x 4 MiB rows are written
  // into chunk 1. Subtracting the 64-byte AlignedBuffer header avoids rounding
  // an 8-row output buffer up into the next size class so batches land cleanly
  // on kFirstRows.
  constexpr vector_size_t kFirstRows = 128;
  constexpr vector_size_t kRows = kFirstRows + 32;
  auto input = makeRowVector(
      {"p", "v"},
      {makeFlatVector<int64_t>(kRows, [](auto) { return 0; }),
       makeFlatVector<std::string>(kRows, [](auto row) {
         return std::string(row < kFirstRows ? (1 << 20) - 64 : 4 << 20, 'x');
       })});
  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values({input})
          .streamingWindow({"count(1) over (partition by p rows between "
                            "unbounded preceding and unbounded following)"})
          .planNode();
  params.serialExecution = true;
  auto spillDirectory = TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryConfigs = {
      {core::QueryConfig::kPreferredOutputBatchRows, "128"},
      {core::QueryConfig::kMaxOutputBatchRows, "128"},
      {core::QueryConfig::kPreferredOutputBatchBytes, "8912896"},
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  auto cursor = TaskCursor::create(params);
  vector_size_t rows = 0;
  bool sawNextChunkStart = false;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    if (rows == kFirstRows) {
      sawNextChunkStart = true;
    }
    if (rows >= kFirstRows) {
      EXPECT_LE(output->size(), 2);
    }
    rows += output->size();
    cursor->current().reset();
  }
  EXPECT_TRUE(sawNextChunkStart);
  EXPECT_EQ(kRows, rows);
}

TEST_F(
    BmStreamingWindowBuildTest,
    variableWidthWindowResultSamplesFirstOutputBatch) {
  constexpr vector_size_t kRows = 512;
  constexpr vector_size_t kPayloadBytes = 3'072;
  auto input = makeRowVector(
      {"p", "s", "v"},
      {makeFlatVector<int64_t>(kRows, [](auto) { return 0; }),
       makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kRows, [](auto row) {
         return std::string(kPayloadBytes, 'a' + (row % 26));
       })});
  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values({input})
          .streamingWindow({"lag(v, 1) over (partition by p order by s)"})
          .planNode();
  params.serialExecution = true;
  auto spillDirectory = TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryConfigs = {
      {core::QueryConfig::kPreferredOutputBatchRows, "512"},
      {core::QueryConfig::kMaxOutputBatchRows, "512"},
      {core::QueryConfig::kPreferredOutputBatchBytes,
       std::to_string(64LL << 20)},
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  auto cursor = TaskCursor::create(params);
  vector_size_t rows = 0;
  std::vector<vector_size_t> batchSizes;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    batchSizes.push_back(output->size());
    auto* lagValues = output->childAt(3)->asFlatVector<StringView>();
    ASSERT_NE(nullptr, lagValues);
    for (vector_size_t i = 0; i < output->size(); ++i) {
      const auto expectedRow = rows + i;
      if (expectedRow == 0) {
        EXPECT_TRUE(lagValues->isNullAt(i));
      } else {
        ASSERT_FALSE(lagValues->isNullAt(i));
        EXPECT_EQ(
            std::string(kPayloadBytes, 'a' + ((expectedRow - 1) % 26)),
            lagValues->valueAt(i).str());
      }
    }
    rows += output->size();
    cursor->current().reset();
  }
  EXPECT_EQ(kRows, rows);
  ASSERT_GE(batchSizes.size(), 2);
  EXPECT_EQ(64, batchSizes[0]);
  EXPECT_GT(batchSizes[1], 64);
}

TEST_F(BmStreamingWindowBuildTest, outputBatchSizeRecoversAfterShortWideSlice) {
  constexpr vector_size_t batchRows = 128;
  auto first = makeRowVector(
      {"p", "s", "v"},
      {makeFlatVector<int64_t>(1, [](auto) { return 0; }),
       makeFlatVector<int64_t>(1, [](auto) { return 0; }),
       makeFlatVector<std::string>(
           1, [](auto) { return std::string(1 << 20, 'x'); })});
  auto rest = makeRowVector(
      {"p", "s", "v"},
      {makeFlatVector<int64_t>(batchRows * 4, [](auto) { return 1; }),
       makeFlatVector<int64_t>(batchRows * 4, [](auto row) { return row + 1; }),
       makeFlatVector<std::string>(batchRows * 4, [](auto) { return "x"; })});

  CursorParameters params;
  params.planNode =
      PlanBuilder()
          .values({first, rest})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  params.serialExecution = true;
  auto spillDirectory = TempDirectoryPath::create();
  params.spillDirectory = spillDirectory->path;
  params.queryConfigs = {
      {core::QueryConfig::kPreferredOutputBatchRows, std::to_string(batchRows)},
      {core::QueryConfig::kMaxOutputBatchRows, std::to_string(batchRows)},
      {core::QueryConfig::kPreferredOutputBatchBytes, "8192"},
      {core::QueryConfig::kBufferManagerEnabled, "true"},
      {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  auto cursor = TaskCursor::create(params);

  vector_size_t rows = 0;
  bool sawShortWideSlice = false;
  bool recovered = false;
  while (cursor->moveNext()) {
    const auto& output = cursor->current();
    ASSERT_GT(output->size(), 0);
    ASSERT_LE(output->size(), batchRows);
    if (rows == 0 && output->size() < batchRows) {
      sawShortWideSlice = true;
    }
    if (sawShortWideSlice && output->size() == batchRows) {
      recovered = true;
    }
    rows += output->size();
    cursor->current().reset();
  }
  EXPECT_EQ(1 + batchRows * 4, rows);
  EXPECT_TRUE(sawShortWideSlice);
  EXPECT_TRUE(recovered);
}

TEST_F(
    BmStreamingWindowBuildTest,
    bmSmallPartitionsDoNotProduceSingleRowBatches) {
  constexpr vector_size_t size = 4096;
  constexpr vector_size_t batchRows = 128;
  for (const vector_size_t partitionRows : {1, 36}) {
    for (const bool stringResult : {false, true}) {
      SCOPED_TRACE(partitionRows);
      SCOPED_TRACE(stringResult);
      auto data = makeRowVector(
          {"p", "s", "v"},
          {makeFlatVector<int64_t>(
               size, [partitionRows](auto row) { return row / partitionRows; }),
           makeFlatVector<int64_t>(size, [](auto row) { return row; }),
           makeFlatVector<std::string>(size, [](auto row) {
             return fmt::format("long-value-{:06}", row);
           })});
      const auto function = stringResult ? "min(v)" : "count(s)";
      CursorParameters params;
      params.planNode = PlanBuilder()
                            .values(split(data, 16))
                            .streamingWindow({fmt::format(
                                "{} over (partition by p rows between "
                                "unbounded preceding and unbounded following)",
                                function)})
                            .planNode();
      params.serialExecution = true;
      auto spillDirectory = TempDirectoryPath::create();
      params.spillDirectory = spillDirectory->path;
      params.queryConfigs = {
          {core::QueryConfig::kPreferredOutputBatchRows, "128"},
          {core::QueryConfig::kMaxOutputBatchRows, "128"},
          {core::QueryConfig::kPreferredOutputBatchBytes, "1048576"},
          {core::QueryConfig::kSpillEnabled, "true"},
          {core::QueryConfig::kWindowSpillEnabled, "true"},
          {core::QueryConfig::kBufferManagerEnabled, "true"},
          {core::QueryConfig::kBmStreamingWindowBuildEnabled, "true"}};
      TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
      auto cursor = TaskCursor::create(params);
      vector_size_t rows = 0;
      vector_size_t batches = 0;
      while (cursor->moveNext()) {
        const auto& output = cursor->current();
        ASSERT_GT(output->size(), 0);
        ASSERT_LE(output->size(), batchRows);
        DecodedVector keys(*output->childAt(0));
        DecodedVector ids(*output->childAt(1));
        DecodedVector values(*output->childAt(2));
        DecodedVector result(*output->childAt(3));
        for (vector_size_t i = 0; i < output->size(); ++i) {
          const auto row = rows + i;
          const auto begin = row / partitionRows * partitionRows;
          EXPECT_EQ(row / partitionRows, keys.valueAt<int64_t>(i));
          EXPECT_EQ(row, ids.valueAt<int64_t>(i));
          EXPECT_EQ(
              fmt::format("long-value-{:06}", row),
              values.valueAt<StringView>(i).str());
          if (stringResult) {
            EXPECT_EQ(
                fmt::format("long-value-{:06}", begin),
                result.valueAt<StringView>(i).str());
          } else {
            EXPECT_EQ(
                std::min(partitionRows, size - begin),
                result.valueAt<int64_t>(i));
          }
        }
        rows += output->size();
        ++batches;
        cursor->current().reset();
      }
      EXPECT_EQ(size, rows);
      // Variable-width outputs may legitimately need smaller batches. They
      // should not collapse to one row per batch when cached results are freed.
      EXPECT_LT(batches, size / 4);
    }
  }
}

TEST_F(BmStreamingWindowBuildTest, rowNumber) {
  const vector_size_t size = 100;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 5; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row % 5; }),
      });

  createDuckDbTable({data});

  auto plan =
      PlanBuilder()
          .values(split(data, 7))
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          "SELECT *, row_number() over (partition by p order by s) FROM tmp");
}

TEST_F(
    BmStreamingWindowBuildTest,
    doesNotExposePendingPartitionWhileCurrentPartitionLives) {
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({0, 1, 2, 3, 4, 5}),
          makeFlatVector<int16_t>({0, 0, 1, 1, 2, 2}),
          makeFlatVector<int32_t>({0, 1, 0, 1, 0, 1}),
      });
  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-streaming-window-single-partition-state",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto bufferManager =
      createWindowTestBufferManager(root.get(), root->name() + "-bm");
  tsan_atomic<bool> nonReclaimableSection{false};
  window::BmStreamingWindowBuild build(
      windowNode,
      pool(),
      nullptr,
      &nonReclaimableSection,
      0,
      false,
      std::move(bufferManager));

  build.addInput(data);
  ASSERT_TRUE(build.hasNextPartition());

  auto first = build.nextPartition();
  ASSERT_EQ(2, first->numRows());
  EXPECT_FALSE(build.hasNextPartition());
  EXPECT_FALSE(build.needsInput());

  first.reset();
  ASSERT_TRUE(build.hasNextPartition());
  auto second = build.nextPartition();
  ASSERT_EQ(2, second->numRows());
  EXPECT_FALSE(build.hasNextPartition());

  second.reset();
  EXPECT_FALSE(build.hasNextPartition());
  EXPECT_TRUE(build.needsInput());
  build.noMoreInput();
  ASSERT_TRUE(build.hasNextPartition());
  auto third = build.nextPartition();
  ASSERT_EQ(2, third->numRows());
  third.reset();

  EXPECT_FALSE(build.hasNextPartition());
  EXPECT_FALSE(build.needsInput());
}

TEST_F(BmStreamingWindowBuildTest, acceptsIgnorePeerFlag) {
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({0, 1, 2}),
          makeFlatVector<int16_t>({0, 0, 0}),
          makeFlatVector<int32_t>({0, 1, 2}),
      });
  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-streaming-window-ignore-peer",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto bufferManager =
      createWindowTestBufferManager(root.get(), root->name() + "-bm");
  tsan_atomic<bool> nonReclaimableSection{false};
  window::BmStreamingWindowBuild build(
      windowNode,
      pool(),
      nullptr,
      &nonReclaimableSection,
      0,
      false,
      std::move(bufferManager));

  EXPECT_NO_THROW(build.setIgnorePeer(true));
  EXPECT_NO_THROW(build.setIgnorePeer(false));
}

TEST_F(BmStreamingWindowBuildTest, nonAggregateFunctions) {
  const vector_size_t size = 96;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 24; }),
          makeFlatVector<int32_t>(
              size, [](auto row) { return (row % 24) / 3; }),
      });

  createDuckDbTable({data});

  std::vector<std::string> functions{
      "rank() over (partition by p order by s)",
      "dense_rank() over (partition by p order by s)",
      "percent_rank() over (partition by p order by s)",
      "cume_dist() over (partition by p order by s)",
      "ntile(4) over (partition by p order by s)",
      "lead(d, 1, -1) over (partition by p order by s)",
      "lag(d, 1, -1) over (partition by p order by s)",
      "first_value(d) over (partition by p order by s rows between unbounded preceding and unbounded following)",
      "last_value(d) over (partition by p order by s rows between unbounded preceding and unbounded following)"};
  auto plan = PlanBuilder()
                  .values(split(data, 11))
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)));
}

TEST_F(BmStreamingWindowBuildTest, ignoreNullsValueFunctions) {
  const vector_size_t size = 48;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row; },
              [](auto row) { return row % 5 == 0 || row % 11 == 0; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 12; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row % 12; }),
      });

  createDuckDbTable({data});

  std::vector<std::string> functions{
      "first_value(d IGNORE NULLS) over (partition by p order by s rows between unbounded preceding and unbounded following)",
      "last_value(d IGNORE NULLS) over (partition by p order by s rows between unbounded preceding and unbounded following)",
      "nth_value(d, 2 IGNORE NULLS) over (partition by p order by s rows between unbounded preceding and unbounded following)",
      "lead(d, 1, -1 IGNORE NULLS) over (partition by p order by s)",
      "lag(d, 1, -1 IGNORE NULLS) over (partition by p order by s)"};
  auto plan = PlanBuilder()
                  .values(split(data, 7))
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)));
}

TEST_F(BmStreamingWindowBuildTest, aggregate) {
  const vector_size_t size = 120;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row % 17; },
              [](auto row) { return row % 19 == 0; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 6; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row % 6; }),
      });

  createDuckDbTable({data});

  auto runningSum =
      "sum(d) over (partition by p order by s rows between unbounded preceding and current row)";
  auto boundedSum =
      "sum(d) over (partition by p order by s rows between 1 preceding and 1 following)";
  auto plan = PlanBuilder()
                  .values(split(data, 9))
                  .streamingWindow({runningSum, boundedSum})
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          fmt::format("SELECT *, {}, {} FROM tmp", runningSum, boundedSum));
}

TEST_F(BmStreamingWindowBuildTest, fullPartitionResultBroadcast) {
  // Exercises copyAggregateResultToRows()'s all-selected broadcast path for
  // fixed-width, inline string, non-inline string, and NULL results. Partition
  // layout mixes 1-row and 2-row tiny partitions with one large partition so
  // the broadcast writes single-row and multi-row output ranges at non-zero
  // offsets, and several partitions share one output batch. Partition parity
  // alternates all-NULL and all-non-NULL inputs so the NULL-result branch
  // (source->isNullAt(0)) is covered for every aggregate.
  constexpr vector_size_t kRows = 4096;
  // Partition ids: rows [0,1536) are 1-row partitions; [1536,2048) are 2-row
  // partitions; [2048,kRows) form one large partition.
  auto partitionOf = [](vector_size_t row) -> int64_t {
    if (row < 1536) {
      return row; // one row per partition
    }
    if (row < 2048) {
      return 1536 + (row - 1536) / 2; // two rows per partition
    }
    return 1000000; // single large partition
  };
  auto partitionKey = makeFlatVector<int64_t>(
      kRows, [&](auto row) { return partitionOf(row); });
  // A partition is all-NULL when its id is even; the large partition (even id)
  // is therefore all-NULL too, covering a long NULL broadcast range.
  auto partitionAllNull = [&](vector_size_t row) {
    return partitionOf(row) % 2 == 0;
  };
  auto inlineStr = makeFlatVector<std::string>(
      kRows,
      [](auto row) { return fmt::format("2026-{:02d}", row % 12 + 1); },
      [&](auto row) { return partitionAllNull(row); });
  // Non-inline (>12B) strings to cover shared-buffer broadcast; NULL on the
  // same all-NULL partitions.
  auto longStr = makeFlatVector<std::string>(
      kRows,
      [](auto row) {
        return fmt::format("long-non-inline-payload-{:08d}", row);
      },
      [&](auto row) { return partitionAllNull(row); });
  auto numVal = makeFlatVector<int64_t>(
      kRows,
      [](auto row) { return row % 31; },
      [&](auto row) { return partitionAllNull(row); });
  auto data = makeRowVector(
      {"p", "d", "l", "n"}, {partitionKey, inlineStr, longStr, numVal});

  createDuckDbTable({data});

  std::vector<std::string> functions{
      "min(d) over (partition by p rows between unbounded preceding and unbounded following)",
      "max(l) over (partition by p rows between unbounded preceding and unbounded following)",
      "sum(n) over (partition by p rows between unbounded preceding and unbounded following)",
      "count(n) over (partition by p rows between unbounded preceding and unbounded following)"};
  auto plan = PlanBuilder()
                  .values(split(data, 11))
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)));
}

TEST_F(BmStreamingWindowBuildTest, entirePartitionAggregationPolicy) {
  constexpr vector_size_t size = 512;
  auto data = makeRowVector(
      {"d0", "d1", "d2", "d3", "p", "s"},
      {
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row % 17; },
              [](auto row) { return row % 19 == 0; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row * 3; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row % 31; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row % 43; }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  for (const bool keyed : {false, true}) {
    SCOPED_TRACE(keyed);
    const std::string frame = std::string(keyed ? "partition by p " : "") +
        "order by s rows between unbounded preceding and unbounded following";
    const std::vector<std::string> functions{
        fmt::format("count(d0) over ({})", frame),
        fmt::format("sum(d1) over ({})", frame),
        fmt::format("min(d2) over ({})", frame),
        fmt::format("max(d3) over ({})", frame)};
    auto plan = PlanBuilder()
                    .values(split(data, 8))
                    .streamingWindow(functions)
                    .planNode();
    auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
    ASSERT_NE(nullptr, windowNode);
    for (const auto& function : windowNode->windowFunctions()) {
      EXPECT_EQ(
          core::WindowNode::BoundType::kUnboundedPreceding,
          function.frame.startType);
      EXPECT_EQ(
          core::WindowNode::BoundType::kUnboundedFollowing,
          function.frame.endType);
    }

#ifndef NDEBUG
    window::resetBmAggregateWindowTestStats();
#endif
    auto spillDirectory = TempDirectoryPath::create();
    runBmStreamingWindow(
        plan,
        fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)),
        duckDbQueryRunner_,
        spillDirectory->path);

#ifndef NDEBUG
    const auto stats = window::bmAggregateWindowTestStats();
    EXPECT_EQ(keyed ? 1 : 0, stats.sharedScanCalls);
    EXPECT_EQ(keyed ? size : 0, stats.materializedRows);
    EXPECT_EQ(keyed ? 0 : size, stats.inputAggregationRows);
    EXPECT_EQ(keyed ? 0 : 1, stats.inputAggregationPartitions);
    EXPECT_EQ(keyed ? 0 : functions.size(), stats.inputAggregationFunctions);
#endif
  }
}

TEST_F(
    BmStreamingWindowBuildTest,
    inputAggregationCachesOnlyEligiblePartitions) {
  constexpr vector_size_t kRows = 256;
  const auto full = [](const std::string& call, bool keyed = false) {
    return fmt::format(
        "{} over ({}rows between unbounded preceding and unbounded following)",
        call,
        keyed ? "partition by p " : "");
  };
  struct TestCase {
    bool keyed;
    vector_size_t partitionRows;
    std::vector<std::string> functions;
    size_t cachedResults;
  };
  const std::vector<TestCase> cases{
      {false, kRows, {full("sum(d)")}, 1},
      {false, kRows, {full("count(d)")}, 1},
      {false, kRows, {full("min(d)")}, 1},
      {false, kRows, {full("max(v)")}, 1},
      {false, kRows, {full("avg(d)")}, 1},
      {false, kRows, {full("count(1)"), full("count(*)")}, 2},
      {false,
       kRows,
       {full("sum(d)"),
        full("count(d)"),
        full("min(d)"),
        full("max(v)"),
        full("avg(d)")},
       5},
      {false,
       kRows,
       {"sum(d) over (order by s range between unbounded preceding and "
        "unbounded following)"},
       1},
      // Key presence disables input aggregation even with one large partition.
      {true, kRows, {full("max(v)", true)}, 0},
      {true, 1, {full("max(v)", true)}, 0},
      {true, 4, {full("sum(d)", true), full("max(v)", true)}, 0},
      {false, kRows, {full("max_by(d, s)")}, 0},
      {false, kRows, {full("sum(d)"), full("max_by(d, s)")}, 0},
      {false,
       kRows,
       {"sum(d) over (rows between unbounded preceding and current row)"},
       0},
      {false,
       kRows,
       {"sum(d) over (rows between 2 preceding and 2 following)"},
       0},
      {false,
       kRows,
       {full("max(v)"),
        "sum(d) over (rows between unbounded preceding and current row)"},
       1},
      {false, kRows, {"row_number() over (order by s)"}, 0}};

  for (const auto& test : cases) {
    SCOPED_TRACE(folly::join(", ", test.functions));
    SCOPED_TRACE(test.partitionRows);
    auto data = makeRowVector(
        {"d", "v", "p", "s"},
        {makeFlatVector<int64_t>(
             kRows,
             [](auto row) { return row - 64; },
             [](auto row) { return row % 7 == 0; }),
         makeFlatVector<std::string>(
             kRows,
             [](auto row) {
               return fmt::format("{}-{}", std::string(64, 'x'), row);
             }),
         makeFlatVector<int32_t>(
             kRows, [&](auto row) { return row / test.partitionRows; }),
         makeFlatVector<int32_t>(kRows, [](auto row) { return row; })});
    auto plan = PlanBuilder(pool())
                    .values(split(data, 8))
                    .streamingWindow(test.functions)
                    .planNode();
    auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
    ASSERT_NE(nullptr, node);
    ASSERT_EQ(test.keyed, !node->partitionKeys().empty());
    auto root = memory::memoryManager()->addRootPool(
        "bm-input-aggregation-policy",
        64 << 20,
        memory::MemoryReclaimer::create());
    auto manager = createWindowTestBufferManager(root.get(), root->name());
    tsan_atomic<bool> nonReclaimable{false};
    common::SpillConfig spillConfig;
    window::BmStreamingWindowBuild build(
        node, pool(), &spillConfig, &nonReclaimable, 0, false, manager);
    HashStringAllocator allocator(pool());
    std::vector<std::unique_ptr<WindowFunction>> functions;
    for (const auto& spec : node->windowFunctions()) {
      std::vector<WindowFunctionArg> args;
      for (const auto& arg : spec.functionCall->inputs()) {
        const auto channel = exprToChannel(arg.get(), node->inputType());
        args.push_back(
            channel == kConstantChannel
                ? WindowFunctionArg{
                      arg->type(),
                      core::TypedExprs::asConstant(arg)->toConstantVector(pool()),
                      std::nullopt}
                : WindowFunctionArg{arg->type(), nullptr, channel});
      }
      auto function = window::createBmAggregateWindowFunction(
          spec.functionCall->name(),
          args,
          spec.functionCall->type(),
          spec.ignoreNulls,
          pool(),
          &allocator,
          core::QueryConfig({}));
      if (function == nullptr) {
        function = WindowFunction::create(
            spec.functionCall->name(),
            args,
            spec.functionCall->type(),
            spec.ignoreNulls,
            pool(),
            &allocator,
            core::QueryConfig({}));
      }
      functions.push_back(std::move(function));
    }
    auto inputAggregation =
        window::prepareBmAggregateWindowFunctions(*node, functions, pool());
    EXPECT_EQ(test.cachedResults != 0, inputAggregation != nullptr);
    build.setInputAggregation(std::move(inputAggregation));

    vector_size_t partitions = 0;
    const auto checkReadyPartitions = [&] {
      while (build.hasNextPartition()) {
        auto partition = build.nextPartition();
        auto bmPartition =
            std::dynamic_pointer_cast<window::BmWindowPartition>(partition);
        ASSERT_NE(nullptr, bmPartition);
        // Inspect actual retained results in Release too; Debug counters alone
        // cannot establish whether the input path was used.
        EXPECT_EQ(test.cachedResults, bmPartition->aggregateResults().size());
        ++partitions;
      }
    };
    for (const auto& input : split(data, 8)) {
      build.addInput(input);
      checkReadyPartitions();
    }
    build.noMoreInput();
    checkReadyPartitions();
    EXPECT_EQ(test.keyed ? kRows / test.partitionRows : 1, partitions);
  }
}

TEST_F(BmStreamingWindowBuildTest, inputAggregationReleasesArgumentReferences) {
  auto schemaInput = makeRowVector(
      {"d", "v"},
      {makeFlatVector<int64_t>({0}), makeFlatVector<std::string>({"schema"})});
  auto plan =
      PlanBuilder(pool())
          .values({schemaInput})
          .streamingWindow(
              {"sum(d) over (rows between unbounded preceding and unbounded following)",
               "min(v) over (rows between unbounded preceding and unbounded following)",
               "count(*) over (rows between unbounded preceding and unbounded following)",
               "sum(1) over (rows between unbounded preceding and unbounded following)"})
          .planNode();
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, node);
  HashStringAllocator allocator(pool());
  std::vector<std::unique_ptr<WindowFunction>> functions;
  for (const auto& spec : node->windowFunctions()) {
    std::vector<WindowFunctionArg> args;
    for (const auto& arg : spec.functionCall->inputs()) {
      const auto channel = exprToChannel(arg.get(), node->inputType());
      args.push_back(
          channel == kConstantChannel
              ? WindowFunctionArg{arg->type(), core::TypedExprs::asConstant(arg)->toConstantVector(pool()), std::nullopt}
              : WindowFunctionArg{arg->type(), nullptr, channel});
    }
    functions.push_back(window::createBmAggregateWindowFunction(
        spec.functionCall->name(),
        args,
        spec.functionCall->type(),
        spec.ignoreNulls,
        pool(),
        &allocator,
        core::QueryConfig({})));
    ASSERT_NE(nullptr, functions.back());
  }
  auto aggregation =
      window::prepareBmAggregateWindowFunctions(*node, functions, pool());
  ASSERT_NE(nullptr, aggregation);
  for (int partition = 0; partition < 3; ++partition) {
    const auto prefix = std::string(32, 'a' + partition);
    for (int batch = 0; batch < 3; ++batch) {
      auto input = makeRowVector(
          {"d", "v"},
          {makeFlatVector<int64_t>(
               3,
               [&](auto row) {
                 return 10 * (partition + 1) + batch * 3 + row;
               }),
           makeFlatVector<std::string>(3, [&](auto row) {
             return prefix + std::to_string(batch * 3 + row);
           })});
      std::weak_ptr<BaseVector> numbers = input->childAt(0);
      std::weak_ptr<BaseVector> strings = input->childAt(1);
      aggregation->addInput(input, 0, input->size());
      input.reset();
      // Retaining only capacity must not keep either source column alive.
      EXPECT_TRUE(numbers.expired());
      EXPECT_TRUE(strings.expired());
    }
    auto results = aggregation->finishPartition();
    ASSERT_EQ(4, results.size());
    EXPECT_EQ(
        90 * (partition + 1) + 36,
        results[0]->asFlatVector<int64_t>()->valueAt(0));
    EXPECT_EQ(
        prefix + "0", results[1]->asFlatVector<StringView>()->valueAt(0).str());
    EXPECT_EQ(9, results[2]->asFlatVector<int64_t>()->valueAt(0));
    EXPECT_EQ(9, results[3]->asFlatVector<int64_t>()->valueAt(0));
  }
}

TEST_F(BmStreamingWindowBuildTest, unsupportedInputAggregateUsesSharedScan) {
  constexpr vector_size_t size = 2053;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {makeFlatVector<int64_t>(size, [](auto row) { return row % 17; }),
       makeFlatVector<int32_t>(size, [](auto /*row*/) { return 0; }),
       makeFlatVector<int32_t>(size, [](auto row) { return row; })});
  createDuckDbTable({data});
  const std::string frame =
      "order by s rows between unbounded preceding and "
      "unbounded following";
  for (const bool single : {true, false}) {
    SCOPED_TRACE(single);
    std::vector<std::string> functions;
    std::vector<std::string> expected;
    if (!single) {
      functions.push_back(fmt::format("sum(d) over ({})", frame));
      expected.push_back(functions.back());
    }
    functions.push_back(fmt::format("max_by(d, s) over ({})", frame));
    expected.push_back(fmt::format("arg_max(d, s) over ({})", frame));
    auto plan = PlanBuilder()
                    .values(split(data, 8))
                    .streamingWindow(functions)
                    .planNode();
#ifndef NDEBUG
    window::resetBmAggregateWindowTestStats();
#endif
    auto spillDirectory = TempDirectoryPath::create();
    runBmStreamingWindow(
        plan,
        fmt::format("SELECT *, {} FROM tmp", folly::join(", ", expected)),
        duckDbQueryRunner_,
        spillDirectory->path);
#ifndef NDEBUG
    const auto stats = window::bmAggregateWindowTestStats();
    EXPECT_EQ(0, stats.inputAggregationRows);
    EXPECT_EQ(1, stats.sharedScanCalls);
    EXPECT_EQ(functions.size(), stats.sharedScanFunctions);
    EXPECT_EQ(size, stats.materializedRows);
#endif
  }
}

TEST_F(
    BmStreamingWindowBuildTest,
    outputAggregateResultsAreIndependentPerPartition) {
  constexpr vector_size_t size = 4096;
  std::string value;
  auto data = makeRowVector(
      {"d", "v", "p", "s"},
      {makeFlatVector<int64_t>(
           size,
           [](auto row) { return row % 17; },
           [](auto row) { return row < 683 || row % 3 == 0; }),
       makeFlatVector<StringView>(
           size,
           [&value](auto row) {
             value = fmt::format("long-string-partition-{}-{}", row / 683, row);
             return StringView(value);
           },
           [](auto row) { return row < 683 || row % 5 == 0; }),
       makeFlatVector<int32_t>(size, [](auto row) { return row / 683; }),
       makeFlatVector<int32_t>(size, [](auto row) { return row; })});
  createDuckDbTable({data});
  const std::string frame =
      "partition by p order by s rows between unbounded preceding and "
      "unbounded following";
  for (const bool single : {true, false}) {
    SCOPED_TRACE(single);
    std::vector<std::string> functions{fmt::format("sum(d) over ({})", frame)};
    if (!single) {
      for (const auto* call :
           {"count(d)",
            "min(d)",
            "max(d)",
            "avg(d)",
            "max(v)",
            "count(1)",
            "count(*)"}) {
        functions.push_back(fmt::format("{} over ({})", call, frame));
      }
    }
    auto plan = PlanBuilder()
                    .values(split(data, 12))
                    .streamingWindow(functions)
                    .planNode();
#ifndef NDEBUG
    window::resetBmAggregateWindowTestStats();
#endif
    auto spillDirectory = TempDirectoryPath::create();
    runBmStreamingWindow(
        plan,
        fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)),
        duckDbQueryRunner_,
        spillDirectory->path);
#ifndef NDEBUG
    const auto stats = window::bmAggregateWindowTestStats();
    EXPECT_EQ(0, stats.inputAggregationRows);
    EXPECT_EQ(0, stats.inputAggregationPartitions);
    EXPECT_EQ(0, stats.inputAggregationFunctions);
    EXPECT_EQ(6, stats.sharedScanCalls);
    EXPECT_EQ(size, stats.materializedRows);
#endif
  }
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    inputAggregateInlineHourSurvivesWindowSpill) {
  constexpr vector_size_t kRows = 131072;
  for (const auto& [allNull, mixedFrame] :
       {std::pair{false, false},
        std::pair{true, false},
        std::pair{false, true}}) {
    SCOPED_TRACE(allNull);
    SCOPED_TRACE(mixedFrame);
    auto data = makeRowVector(
        {"hour", "payload", "id"},
        {makeFlatVector<std::string>(
             kRows,
             [](auto row) { return fmt::format("{:02}", row % 24); },
             [allNull](auto row) { return allNull || row % 7 == 0; }),
         makeFlatVector<std::string>(
             kRows, [](auto row) { return std::string(256, 'a' + row % 26); }),
         makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
    std::vector<std::string> functions{
        // Match Spark's full-partition normalization of OVER().
        "max(hour) over (rows between unbounded preceding and unbounded following)"};
    if (mixedFrame) {
      functions.push_back(
          "sum(id) over (rows between unbounded preceding and current row)");
    }
    auto plan = PlanBuilder(pool())
                    .values({data})
                    .streamingWindow(functions)
                    .planNode();
    auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
    ASSERT_NE(nullptr, node);
    ASSERT_EQ(
        core::WindowNode::BoundType::kUnboundedFollowing,
        node->windowFunctions().front().frame.endType);
    auto root = memory::memoryManager()->addRootPool(
        "bm-inline-hour-spill", 128 << 20, memory::MemoryReclaimer::create());
    auto directory = TempDirectoryPath::create();
    auto task = makeDirectWindowTask(plan, directory->path, root);
    auto config = task->queryCtx()->queryConfig().rawConfigsCopy();
    config[core::QueryConfig::kPreferredOutputBatchRows] = "8192";
    config[core::QueryConfig::kMaxOutputBatchRows] = "8192";
    task->queryCtx()->testingOverrideConfigUnsafe(std::move(config));
    auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
    auto* context = driverCtx.get();
    auto driver = Driver::testingCreate(std::move(driverCtx));
    TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
    Window window(0, context, node);
    window.initialize();
#ifndef NDEBUG
    window::resetBmAggregateWindowTestStats();
    window::resetBmWindowPartitionTestStats();
#endif
    window.addInput(data);
    // The physical rows span several 4 MiB row blocks. Finalize and spill them
    // before output, exercising cached results across chunk and batch
    // boundaries.
    memory::MemoryReclaimer::Stats reclaimStats;
    window.reclaim(1, reclaimStats);
    ASSERT_GT(task->bufferManager()->stats().spillWriteCount, 0);
    window.noMoreInput();
    // Select WindowRead under temporary admission pressure, then remove that
    // pressure so the unrelated resident re-pin reservation issue is excluded.
    auto pressurePool = root->addLeafChild("force-window-read");
    // The mixed frame extracts the same chunk again during apply(). Leave
    // space for its existing re-pin reservation while still rejecting the
    // 88 MiB all-segment bulk probe.
    const uint64_t readSlack = (mixedFrame ? 80 : 40) << 20;
    const auto pressureBytes = root->freeBytes() - readSlack;
    auto* pressure = pressurePool->allocate(pressureBytes);
    auto pressureGuard = folly::makeGuard([&] {
      if (pressure != nullptr) {
        pressurePool->free(pressure, pressureBytes);
      }
    });
    const auto liveBlocksBeforeOutput =
        task->bufferManager()->stats().liveBlocks;
    bool releasedBeforePartitionEnd = false;
    vector_size_t offset = 0;
    while (offset < kRows) {
      Operator::NonReclaimableSectionGuard guard(&window);
      auto output = window.getOutput();
      ASSERT_NE(nullptr, output);
      if (pressure != nullptr) {
        pressurePool->free(pressure, pressureBytes);
        pressure = nullptr;
      }
      ASSERT_LE(output->size(), 8192);
      for (vector_size_t row = 0; row < output->size(); ++row) {
        for (column_index_t column = 0; column < 3; ++column) {
          ASSERT_TRUE(output->childAt(column)->equalValueAt(
              data->childAt(column).get(), row, offset + row));
        }
        ASSERT_EQ(allNull, output->childAt(3)->isNullAt(row));
        if (!allNull) {
          ASSERT_EQ(
              "23",
              output->childAt(3)
                  ->asFlatVector<StringView>()
                  ->valueAt(row)
                  .str());
        }
      }
      if (mixedFrame) {
        for (vector_size_t row = 0; row < output->size(); ++row) {
          const int64_t inputRow = offset + row;
          ASSERT_EQ(
              inputRow * (inputRow + 1) / 2,
              output->childAt(4)->asFlatVector<int64_t>()->valueAt(row));
        }
      }
      offset += output->size();
      if (offset < kRows) {
        const auto liveBlocks = task->bufferManager()->stats().liveBlocks;
        releasedBeforePartitionEnd |= liveBlocks < liveBlocksBeforeOutput;
        if (mixedFrame) {
          // A running frame still needs the original rows: caching MAX alone
          // must not grant release eligibility to the whole partition.
          EXPECT_EQ(liveBlocksBeforeOutput, liveBlocks);
        }
      }
    }
    EXPECT_EQ(kRows, offset);
    EXPECT_TRUE(window.isFinished());
    EXPECT_EQ(!mixedFrame, releasedBeforePartitionEnd);
#ifndef NDEBUG
    const auto stats = window::bmAggregateWindowTestStats();
    EXPECT_EQ(kRows, stats.inputAggregationRows);
    EXPECT_EQ(1, stats.inputAggregationPartitions);
    EXPECT_EQ(1, stats.inputAggregationFunctions);
    if (mixedFrame) {
      EXPECT_GT(stats.materializedRows, 0);
    } else {
      EXPECT_EQ(0, stats.materializedRows);
    }
#endif
    EXPECT_GT(task->bufferManager()->stats().spillReadCount, 0);
#ifndef NDEBUG
    EXPECT_GT(window::bmWindowPartitionTestStats().loadRowsCalls, 1);
#endif
  }
}

TEST_F(BmStreamingWindowBuildTest, smallPartitionStringResultMemoryComparison) {
  constexpr vector_size_t kRows = 4096;
  auto values = makeFlatVector<std::string>(
      kRows, [](auto row) { return std::string(64, 'a' + row % 26); });
  auto data = makeRowVector(
      {"p", "v"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }), values});
  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({
              "max(v) over (partition by p rows between unbounded preceding and unbounded following)",
          })
          .planNode();
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  for (const bool bm : {false, true}) {
    SCOPED_TRACE(bm);
    auto root = memory::memoryManager()->addRootPool(
        "window-small-partition-results",
        256 << 20,
        memory::MemoryReclaimer::create());
    auto directory = TempDirectoryPath::create();
    auto task = makeDirectWindowTask(plan, directory->path, root);
    auto config = task->queryCtx()->queryConfig().rawConfigsCopy();
    config[core::QueryConfig::kPreferredOutputBatchRows] = "128";
    config[core::QueryConfig::kMaxOutputBatchRows] = "128";
    task->queryCtx()->testingOverrideConfigUnsafe(std::move(config));
    auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
    auto* context = driverCtx.get();
    auto driver = Driver::testingCreate(std::move(driverCtx));
    TestWindowInjection injection(
        bm ? WindowBuildType::kBmStreamingWindowBuild
           : WindowBuildType::kSpillableWindowBuild);
    Window window(0, context, node);
    window.initialize();
#ifndef NDEBUG
    window::resetBmAggregateWindowTestStats();
#endif
    window.addInput(data);
    // Record the queue before a small output batch can drain it. This is a
    // diagnostic comparison, not a regression bound or a claim of bounded
    // memory.
    RecordProperty(
        bm ? "bm_input_phase_bytes" : "spillable_input_phase_bytes",
        root->currentBytes());
    window.noMoreInput();
    vector_size_t offset = 0;
    while (offset < kRows) {
      Operator::NonReclaimableSectionGuard guard(&window);
      auto output = window.getOutput();
      ASSERT_NE(nullptr, output);
      ASSERT_LE(output->size(), 128);
      for (vector_size_t row = 0; row < output->size(); ++row) {
        ASSERT_TRUE(output->childAt(0)->equalValueAt(
            data->childAt(0).get(), row, offset + row));
        ASSERT_TRUE(
            output->childAt(1)->equalValueAt(values.get(), row, offset + row));
        ASSERT_TRUE(
            output->childAt(2)->equalValueAt(values.get(), row, offset + row));
      }
      offset += output->size();
    }
    EXPECT_EQ(kRows, offset);
    EXPECT_TRUE(window.isFinished());
    RecordProperty(
        bm ? "bm_peak_bytes" : "spillable_peak_bytes", root->peakBytes());
#ifndef NDEBUG
    if (bm) {
      EXPECT_EQ(0, window::bmAggregateWindowTestStats().inputAggregationRows);
      EXPECT_EQ(
          0, window::bmAggregateWindowTestStats().inputAggregationPartitions);
      EXPECT_EQ(kRows, window::bmAggregateWindowTestStats().sharedScanCalls);
    }
#endif
  }
}

TEST_F(BmStreamingWindowBuildDiskIoTest, wideRowsReloadByChunk) {
  constexpr vector_size_t kRows = 129;
  auto values = makeFlatVector<std::string>(
      {std::string(1 << 20, 'a'), std::string(1 << 20, 'b')});
  auto payload = wrapInDictionary(
      makeIndices(kRows, [](auto row) { return row == kRows - 1 ? 1 : 0; }),
      values);
  auto data = makeRowVector(
      {"id", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }), payload});
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (order by id)"})
          .planNode());
  // The partition fits while writing, but its 2x bulk-read reservation does
  // not. A scoped read can load the first chunk without loading the last row.
  auto root = memory::memoryManager()->addRootPool(
      "bm-wide-window-chunks", 192 << 20, memory::MemoryReclaimer::create());
  auto spillDirectory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(node, spillDirectory->path, root);
  auto manager = task->bufferManager();
  tsan_atomic<bool> nonReclaimable{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      node, pool(), &spillConfig, &nonReclaimable, 0, false, manager);
  build.addInput(data);
  build.spill();
  build.noMoreInput();

  auto partition = build.nextPartition();
  auto result = BaseVector::create(VARCHAR(), 1, pool());
  partition->extractColumn(1, 0, 1, 0, result);
  ASSERT_TRUE(result->equalValueAt(payload.get(), 0, 0));
  const auto firstRead = manager->stats();
  ASSERT_GT(firstRead.spillReadBytes, 0);
  EXPECT_LT(firstRead.spillReadBytes, firstRead.spillWriteBytes);

  partition->extractColumn(1, kRows - 1, 1, 0, result);
  EXPECT_TRUE(result->equalValueAt(payload.get(), 0, kRows - 1));
  EXPECT_GT(manager->stats().spillReadBytes, firstRead.spillReadBytes);
  EXPECT_EQ(1, build.windowAccessStats().windowReadPartitions);
}

TEST_F(BmStreamingWindowBuildDiskIoTest, unkeyedPartitionContinuesAfterSpill) {
  auto input = makeRowVector({"d"}, {makeFlatVector<int64_t>({1, 2, 3, 4})});
  auto plan = PlanBuilder(pool())
                  .values({input})
                  .streamingWindow({"row_number() over ()"})
                  .planNode();
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  auto manager = createWindowTestBufferManager(pool()->root(), "unkeyed");
  tsan_atomic<bool> nonReclaimable{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      node, pool(), &spillConfig, &nonReclaimable, 0, false, manager);
  auto batches = split(input, 2);
  build.addInput(batches[0]);
  build.spill();
  ASSERT_GT(manager->stats().spillWriteBytes, 0);
  build.addInput(batches[1]);
  build.noMoreInput();

  auto partition = build.nextPartition();
  ASSERT_EQ(4, partition->numRows());
  auto result = BaseVector::create(BIGINT(), 4, pool());
  partition->extractColumn(0, 0, 4, 0, result);
  bytedance::bolt::test::assertEqualVectors(input->childAt(0), result);
  EXPECT_FALSE(build.hasNextPartition());
}

TEST_F(BmStreamingWindowBuildDiskIoTest, inputAggregateSurvivesExplicitSpill) {
  constexpr vector_size_t size = 16384;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {makeFlatVector<int64_t>(size, [](auto row) { return row; }),
       makeFlatVector<int32_t>(size, [](auto /*row*/) { return 0; }),
       makeFlatVector<int32_t>(size, [](auto row) { return row; })});
  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow(
              {"sum(d) over (rows between unbounded preceding and unbounded following)"})
          .planNode();
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, node);
  auto root = memory::memoryManager()->addRootPool(
      "bm-input-aggregation-spill",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto manager = createWindowTestBufferManager(root.get(), root->name());
  tsan_atomic<bool> nonReclaimable{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      node, pool(), &spillConfig, &nonReclaimable, 0, false, manager);
  HashStringAllocator allocator(pool());
  std::vector<std::unique_ptr<WindowFunction>> functions;
  functions.push_back(window::createBmAggregateWindowFunction(
      "sum",
      {{BIGINT(), nullptr, 0}},
      BIGINT(),
      false,
      pool(),
      &allocator,
      core::QueryConfig({})));
#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
#endif
  build.setInputAggregation(
      window::prepareBmAggregateWindowFunctions(*node, functions, pool()));
  for (const auto& input : split(data, 8)) {
    build.addInput(input);
    build.spill();
  }
  build.noMoreInput();
  auto partition = build.nextPartition();
  functions.front()->resetPartition(partition.get());
  auto starts = AlignedBuffer::allocate<vector_size_t>(17, pool());
  auto ends = AlignedBuffer::allocate<vector_size_t>(17, pool());
  std::fill_n(starts->asMutable<vector_size_t>(), 17, 0);
  std::fill_n(ends->asMutable<vector_size_t>(), 17, size - 1);
  auto result = BaseVector::create(BIGINT(), 17, pool());
  const auto readsBefore = manager->stats().spillReadCount;
  functions.front()->apply(
      nullptr, nullptr, starts, ends, SelectivityVector(17), 0, result);
  for (vector_size_t i = 0; i < 17; ++i) {
    EXPECT_EQ(
        int64_t{size} * (size - 1) / 2,
        result->asFlatVector<int64_t>()->valueAt(i));
  }
  EXPECT_EQ(readsBefore, manager->stats().spillReadCount);
#ifndef NDEBUG
  EXPECT_EQ(size, window::bmAggregateWindowTestStats().inputAggregationRows);
  EXPECT_EQ(0, window::bmAggregateWindowTestStats().materializedRows);
#endif
  EXPECT_GT(build.windowSpilledStats()->spilledBytes, 0);
}

TEST_F(BmStreamingWindowBuildTest, sortNullAndRankingFunctionMatrix) {
  constexpr vector_size_t size = 72;
  auto data = makeRowVector(
      {"d", "p", "s", "t"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(
              size,
              [](auto row) { return row % 6; },
              [](auto row) { return row % 17 == 0; }),
          makeFlatVector<int32_t>(
              size,
              [](auto row) { return (row * 7) % 11; },
              [](auto row) { return row % 10 == 0; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return (row * 5) % 13; },
              [](auto row) { return row % 19 == 0; }),
      });

  createDuckDbTable({data});

  struct SortCase {
    std::vector<std::string> orderByClauses;
    std::string overClause;
  };
  const std::vector<SortCase> cases{
      {{"p NULLS FIRST",
        "s ASC NULLS LAST",
        "t DESC NULLS FIRST",
        "d NULLS FIRST"},
       "partition by p order by s asc nulls last, t desc nulls first, d"},
      {{"p NULLS FIRST",
        "s DESC NULLS FIRST",
        "t ASC NULLS LAST",
        "d NULLS FIRST"},
       "partition by p order by s desc nulls first, t asc nulls last, d"}};

  for (const auto& sortCase : cases) {
    SCOPED_TRACE(sortCase.overClause);
    std::vector<std::string> functions{
        fmt::format("row_number() over ({})", sortCase.overClause),
        fmt::format("rank() over ({})", sortCase.overClause),
        fmt::format("dense_rank() over ({})", sortCase.overClause),
        fmt::format("percent_rank() over ({})", sortCase.overClause),
        fmt::format("cume_dist() over ({})", sortCase.overClause),
        fmt::format("ntile(4) over ({})", sortCase.overClause)};
    auto plan = PlanBuilder()
                    .values(split(data, 9))
                    .orderBy(sortCase.orderByClauses, false)
                    .streamingWindow(functions)
                    .planNode();

    auto spillDirectory = TempDirectoryPath::create();
    runBmStreamingWindow(
        data, plan, functions, duckDbQueryRunner_, spillDirectory->path);
  }
}

TEST_F(BmStreamingWindowBuildTest, valueFunctionNullAndFrameMatrix) {
  constexpr vector_size_t size = 80;
  auto data = makeRowVector(
      {"d", "p", "s", "v", "off", "def"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(
              size,
              [](auto row) { return row % 5; },
              [](auto row) { return row % 23 == 0; }),
          makeFlatVector<int32_t>(
              size,
              [](auto row) { return (row * 3) % 17; },
              [](auto row) { return row % 13 == 0; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row * 10 + 7; },
              [](auto row) { return row % 4 == 0 || row % 9 == 0; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row % 3 + 1; }),
          makeFlatVector<int64_t>(size, [](auto row) { return -1 - row; }),
      });

  createDuckDbTable({data});

  const std::vector<std::string> orderByClauses{
      "p NULLS FIRST", "s DESC NULLS FIRST", "d NULLS FIRST"};
  const std::string overClause =
      "partition by p order by s desc nulls first, d";
  std::vector<std::string> functions{
      fmt::format(
          "first_value(v) over ({} rows between 2 preceding and 1 following)",
          overClause),
      fmt::format(
          "last_value(v) over ({} rows between unbounded preceding and current row)",
          overClause),
      fmt::format(
          "nth_value(v, off) over ({} rows between unbounded preceding and unbounded following)",
          overClause),
      fmt::format(
          "first_value(v IGNORE NULLS) over ({} rows between 2 preceding and 2 following)",
          overClause),
      fmt::format(
          "last_value(v IGNORE NULLS) over ({} rows between unbounded preceding and unbounded following)",
          overClause),
      fmt::format(
          "nth_value(v, off IGNORE NULLS) over ({} rows between unbounded preceding and unbounded following)",
          overClause),
      fmt::format("lead(v, off, def) over ({})", overClause),
      fmt::format("lag(v, off, def) over ({})", overClause),
      fmt::format("lead(v, off, def IGNORE NULLS) over ({})", overClause),
      fmt::format("lag(v, off, def IGNORE NULLS) over ({})", overClause)};

  auto plan = PlanBuilder()
                  .values(split(data, 8))
                  .orderBy(orderByClauses, false)
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  runBmStreamingWindow(
      data, plan, functions, duckDbQueryRunner_, spillDirectory->path);
}

TEST_F(BmStreamingWindowBuildTest, aggregateRowsFrameMatrix) {
  constexpr vector_size_t size = 96;
  auto data = makeRowVector(
      {"d", "p", "s", "v", "pre", "fol", "one"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(
              size,
              [](auto row) { return row / 12; },
              [](auto row) { return row % 29 == 0; }),
          makeFlatVector<int32_t>(
              size, [](auto row) { return (row * 5) % 23; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return (row * 11) % 37; },
              [](auto row) { return row % 7 == 0; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row % 3 + 1; }),
          makeFlatVector<int64_t>(
              size, [](auto row) { return (row + 1) % 3 + 1; }),
          makeFlatVector<int64_t>(size, [](auto /*row*/) { return 1; }),
      });

  createDuckDbTable({data});

  const std::vector<std::string> orderByClauses{
      "p NULLS FIRST", "s ASC NULLS LAST", "d NULLS FIRST"};
  const std::string overClause = "partition by p order by s, d";
  std::vector<std::string> functions{
      fmt::format(
          "sum(v) over ({} rows between unbounded preceding and current row)",
          overClause),
      fmt::format(
          "count(v) over ({} rows between unbounded preceding and unbounded following)",
          overClause),
      fmt::format(
          "sum(one) over ({} rows between 2 preceding and 2 following)",
          overClause),
      fmt::format(
          "avg(v) over ({} rows between pre preceding and fol following)",
          overClause),
      fmt::format(
          "min(v) over ({} rows between current row and unbounded following)",
          overClause),
      fmt::format(
          "max(v) over ({} rows between unbounded preceding and 1 preceding)",
          overClause)};

  auto plan = PlanBuilder()
                  .values(split(data, 12))
                  .orderBy(orderByClauses, false)
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  runBmStreamingWindow(
      data, plan, functions, duckDbQueryRunner_, spillDirectory->path);
}

TEST_F(BmStreamingWindowBuildTest, rangeFrameAscDescMatrix) {
  constexpr vector_size_t size = 90;
  auto data = makeRowVector(
      {"d", "p", "s", "v", "pre_asc", "fol_asc", "pre_desc", "fol_desc"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 30; }),
          makeFlatVector<int64_t>(size, [](auto row) { return row % 30; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return (row * 17) % 101; },
              [](auto row) { return row % 11 == 0; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return static_cast<int64_t>(row % 30) - 2; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return static_cast<int64_t>(row % 30) + 3; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return static_cast<int64_t>(row % 30) + 2; }),
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return static_cast<int64_t>(row % 30) - 3; }),
      });

  createDuckDbTable({data});

  struct RangeCase {
    std::vector<std::string> orderByClauses;
    std::vector<std::string> boltFunctions;
    std::vector<std::string> duckFunctions;
  };
  const std::vector<RangeCase> cases{
      {{"p NULLS FIRST", "s ASC NULLS LAST"},
       {"sum(v) over (partition by p order by s range between pre_asc preceding and fol_asc following)",
        "count(v) over (partition by p order by s range between pre_asc preceding and current row)"},
       {"sum(v) over (partition by p order by s range between 2 preceding and 3 following)",
        "count(v) over (partition by p order by s range between 2 preceding and current row)"}},
      {{"p NULLS FIRST", "s DESC NULLS LAST"},
       {"sum(v) over (partition by p order by s desc range between pre_desc preceding and fol_desc following)",
        "count(v) over (partition by p order by s desc range between pre_desc preceding and current row)"},
       {"sum(v) over (partition by p order by s desc range between 2 preceding and 3 following)",
        "count(v) over (partition by p order by s desc range between 2 preceding and current row)"}}};

  for (const auto& rangeCase : cases) {
    SCOPED_TRACE(folly::join(", ", rangeCase.boltFunctions));
    auto plan = PlanBuilder()
                    .values(split(data, 10))
                    .orderBy(rangeCase.orderByClauses, false)
                    .streamingWindow(rangeCase.boltFunctions)
                    .planNode();

    auto spillDirectory = TempDirectoryPath::create();
    runBmStreamingWindow(
        plan,
        selectAllWithWindowFunctions(data, rangeCase.duckFunctions),
        duckDbQueryRunner_,
        spillDirectory->path);
  }
}

TEST_F(BmStreamingWindowBuildTest, canBeSelectedByQueryConfig) {
  const vector_size_t size = 256;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row % 17; }),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 16; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row % 16; }),
      });

  createDuckDbTable({data});

  auto boundedSum =
      "sum(d) over (partition by p order by s rows between 2 preceding and 2 following)";
  auto plan = PlanBuilder()
                  .values(split(data, 23))
                  .streamingWindow({boundedSum})
                  .planNode();

#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
#endif
  auto spillDirectory = TempDirectoryPath::create();
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kBmStreamingWindowBuildEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(fmt::format("SELECT *, {} FROM tmp", boundedSum));

#ifndef NDEBUG
  EXPECT_GT(window::bmAggregateWindowTestStats().materializeCalls, 0);
#endif
}

TEST_F(BmStreamingWindowBuildTest, aggregateReusesMaterializedChunks) {
  const vector_size_t size = 512;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row % 17; }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  auto runningSum =
      "sum(d) over (partition by p order by s rows between unbounded preceding and current row)";
  auto boundedSum =
      "sum(d) over (partition by p order by s rows between 64 preceding and 64 following)";
  auto plan = PlanBuilder()
                  .values(split(data, 8))
                  .streamingWindow({runningSum, boundedSum})
                  .planNode();

#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
#endif
  auto spillDirectory = TempDirectoryPath::create();
  runBmStreamingWindow(
      plan,
      fmt::format("SELECT *, {}, {} FROM tmp", runningSum, boundedSum),
      duckDbQueryRunner_,
      spillDirectory->path);

#ifndef NDEBUG
  const auto stats = window::bmAggregateWindowTestStats();
  EXPECT_LE(stats.materializeCalls, 4)
      << "Sliding aggregate frames should reuse chunk materialization instead "
         "of rematerializing for each output row.";
  EXPECT_EQ(size * 2, stats.materializedRows);
  EXPECT_EQ(size, stats.maxMaterializedRows);
#endif
}

TEST_F(BmStreamingWindowBuildTest, aggregateUsesReverseIncrementalForSuffix) {
  const vector_size_t size = 512;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row % 17; },
              [](auto row) { return row % 23 == 0; }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  auto suffixSum =
      "sum(d) over (partition by p order by s rows between current row and unbounded following)";
  auto plan = PlanBuilder()
                  .values(split(data, 8))
                  .streamingWindow({suffixSum})
                  .planNode();

#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
#endif
  auto spillDirectory = TempDirectoryPath::create();
  runBmStreamingWindow(
      plan,
      fmt::format("SELECT *, {} FROM tmp", suffixSum),
      duckDbQueryRunner_,
      spillDirectory->path);

#ifndef NDEBUG
  const auto stats = window::bmAggregateWindowTestStats();
  EXPECT_GT(stats.reverseIncrementalCalls, 0);
  EXPECT_EQ(size, stats.reverseIncrementalRows);
  EXPECT_EQ(size, stats.materializedRows);
#endif
}

class BmAggregateWindowRepeatedFrameTest : public BmStreamingWindowBuildTest {
 protected:
  void assertRepeatedFrames(const std::string& name) {
    using Frame = std::pair<vector_size_t, vector_size_t>;
    const std::vector<std::vector<Frame>> batches{
        // Both bounds vary across selected frames, forcing simpleAggregation.
        // Move each bound in both directions across non-null values, so SUM
        // and COUNT detect accidentally comparing only one bound. Include
        // repeated single-row frames at both partition edges.
        {{1, 0}, {0, 0}, {0, 0}, {0, 1}, {0, 1}, {1, 3}, {1, 3},
         {1, 4}, {1, 4}, {2, 4}, {2, 4}, {1, 4}, {1, 4}, {1, 3},
         {1, 3}, {8, 8}, {8, 8}, {6, 7}, {6, 7}, {1, 0}},
        // Take the existing all-equal path between two simple apply calls.
        {{0, 0}, {0, 0}},
        // Start with the preceding simple call's last frame, after the
        // intervening call changed aggregate state. Reuse must be call-local.
        {{6, 7}, {6, 7}, {1, 0}, {3, 5}, {3, 5}, {2, 5}, {2, 5}},
        {{1, 0}, {1, 0}},
        // End at the next partition's first selected frame, [0, 0], to check
        // partition isolation with different values at identical bounds.
        {{2, 5}, {2, 5}, {0, 0}, {0, 0}},
    };
    const std::vector<std::vector<std::optional<int64_t>>> inputs{
        {10, 20, 30, -5, 40, 7, std::nullopt, std::nullopt, 90},
        {100, -13, 3, -50, 17, 11, std::nullopt, std::nullopt, -9},
        std::vector<std::optional<int64_t>>(9, std::nullopt),
    };
#ifndef NDEBUG
    const std::array<uint64_t, 5> expectedResets{9, 1, 3, 0, 2};
#endif

    auto manager = createWindowTestBufferManager(pool()->root(), "repeated");
    bm::BmRowContainer container(
        {BIGINT()}, {true}, 0, manager, memory::bm::MemoryTag::kWindow);
    HashStringAllocator stringAllocator(pool());
    const core::QueryConfig config{
        std::unordered_map<std::string, std::string>{}};
    auto function = window::createBmAggregateWindowFunction(
        name,
        {{BIGINT(), nullptr, column_index_t{0}}},
        BIGINT(),
        false,
        pool(),
        &stringAllocator,
        config);
    ASSERT_NE(function, nullptr);

    bm::RowNumber partitionStart = 0;
    for (const auto& values : inputs) {
      auto input = makeRowVector({makeNullableFlatVector<int64_t>(values)});
      window::BmWindowPartitionDescriptor descriptor;
      descriptor.numRows = input->size();
      container.appendBatch(
          input, bm::kDefaultPartition, &descriptor.residentRows);
      descriptor.ranges.push_back(
          {container.activeSegmentId(),
           partitionStart,
           static_cast<bm::RowNumber>(input->size())});
      partitionStart += input->size();
      window::BmWindowPartition partition(
          &container,
          pool(),
          {BIGINT()},
          std::move(descriptor),
          {0},
          std::vector<std::pair<column_index_t, core::SortOrder>>{});
      function->resetPartition(&partition);

      for (size_t batch = 0; batch < batches.size(); ++batch) {
        const auto& frames = batches[batch];
        const vector_size_t size = frames.size();
        auto starts = AlignedBuffer::allocate<vector_size_t>(size, pool());
        auto ends = AlignedBuffer::allocate<vector_size_t>(size, pool());
        SelectivityVector validRows(size);
        for (vector_size_t row = 0; row < size; ++row) {
          starts->asMutable<vector_size_t>()[row] = frames[row].first;
          ends->asMutable<vector_size_t>()[row] = frames[row].second;
          validRows.setValid(row, frames[row].first <= frames[row].second);
        }
        validRows.updateBounds();

        constexpr vector_size_t kOffset = 2;
        constexpr int64_t kSentinel = -987654;
        auto result = makeFlatVector<int64_t>(
            size + 2 * kOffset, [kSentinel](auto) { return kSentinel; });
#ifndef NDEBUG
        window::resetBmAggregateWindowTestStats();
#endif
        function->apply(
            nullptr, nullptr, starts, ends, validRows, kOffset, result);
#ifndef NDEBUG
        EXPECT_EQ(
            expectedResets[batch],
            window::bmAggregateWindowTestStats().aggregateResets)
            << "batch " << batch << ", aggregate " << name;
#endif
        const auto* flat = result->asFlatVector<int64_t>();
        for (vector_size_t row = 0; row < result->size(); ++row) {
          SCOPED_TRACE(fmt::format("{} output row {}", name, row));
          if (row < kOffset || row >= kOffset + size) {
            ASSERT_FALSE(flat->isNullAt(row));
            EXPECT_EQ(kSentinel, flat->valueAt(row));
            continue;
          }
          const auto [start, end] = frames[row - kOffset];
          int64_t sum = 0;
          int64_t count = 0;
          for (auto inputRow = start; inputRow <= end; ++inputRow) {
            if (values[inputRow].has_value()) {
              sum += values[inputRow].value();
              ++count;
            }
          }
          const bool expectNull = name == "sum" && count == 0;
          ASSERT_EQ(expectNull, flat->isNullAt(row));
          if (!expectNull) {
            EXPECT_EQ(name == "count" ? count : sum, flat->valueAt(row));
          }
        }
      }
    }
  }
};

TEST_F(BmAggregateWindowRepeatedFrameTest, sumAcrossCallsAndPartitions) {
  assertRepeatedFrames("sum");
}

TEST_F(BmAggregateWindowRepeatedFrameTest, countAcrossCallsAndPartitions) {
  assertRepeatedFrames("count");
}

TEST_F(BmAggregateWindowRepeatedFrameTest, collectListPreservesEarlierResults) {
  using Frame = std::pair<vector_size_t, vector_size_t>;
  const std::vector<std::vector<Frame>> batches{
      {{0, 1},
       {0, 1},
       {1, 3},
       {1, 3},
       {1, 0},
       {0, 0},
       {0, 0},
       {3, 3},
       {3, 3},
       {2, 4},
       {2, 4}},
      // The last frame matches the next partition's first frame.
      {{2, 4}, {2, 4}, {3, 4}, {3, 4}, {0, 1}, {0, 1}},
  };
  const std::vector<std::vector<std::optional<std::string>>> inputs{
      {std::string(80, 'a'),
       std::string(80, 'b'),
       std::string(80, 'c'),
       std::nullopt,
       std::string(80, 'd')},
      {std::string(80, 'w'),
       std::string(80, 'x'),
       std::string(80, 'y'),
       std::nullopt,
       std::string(80, 'z')},
  };

  auto manager = createWindowTestBufferManager(pool()->root(), "repeated-list");
  bm::BmRowContainer container(
      {VARCHAR()}, {true}, 0, manager, memory::bm::MemoryTag::kWindow);
  HashStringAllocator stringAllocator(pool());
  const core::QueryConfig config{
      std::unordered_map<std::string, std::string>{}};
  auto function = window::createBmAggregateWindowFunction(
      "collect_list",
      {{VARCHAR(), nullptr, column_index_t{0}}},
      ARRAY(VARCHAR()),
      false,
      pool(),
      &stringAllocator,
      config);
  ASSERT_NE(function, nullptr);

  std::vector<std::pair<VectorPtr, VectorPtr>> priorResults;
  bm::RowNumber partitionStart = 0;
  for (const auto& values : inputs) {
    auto input = makeRowVector({makeNullableFlatVector<std::string>(values)});
    window::BmWindowPartitionDescriptor descriptor;
    descriptor.numRows = input->size();
    container.appendBatch(
        input, bm::kDefaultPartition, &descriptor.residentRows);
    descriptor.ranges.push_back(
        {container.activeSegmentId(),
         partitionStart,
         static_cast<bm::RowNumber>(input->size())});
    partitionStart += input->size();
    window::BmWindowPartition partition(
        &container,
        pool(),
        {VARCHAR()},
        std::move(descriptor),
        {0},
        std::vector<std::pair<column_index_t, core::SortOrder>>{});
    function->resetPartition(&partition);

    for (const auto& frames : batches) {
      const vector_size_t size = frames.size();
      auto starts = AlignedBuffer::allocate<vector_size_t>(size, pool());
      auto ends = AlignedBuffer::allocate<vector_size_t>(size, pool());
      SelectivityVector validRows(size);
      constexpr vector_size_t kOffset = 2;
      const std::string sentinel(80, 's');
      std::vector<std::vector<std::string>> expected(
          size + 2 * kOffset, {sentinel});
      for (vector_size_t row = 0; row < size; ++row) {
        const auto [start, end] = frames[row];
        starts->asMutable<vector_size_t>()[row] = start;
        ends->asMutable<vector_size_t>()[row] = end;
        validRows.setValid(row, start <= end);
        auto& array = expected[kOffset + row];
        array.clear();
        for (auto inputRow = start; inputRow <= end; ++inputRow) {
          if (values[inputRow].has_value()) {
            array.push_back(values[inputRow].value());
          }
        }
      }
      validRows.updateBounds();
      auto result =
          makeArrayVector<std::string>(std::vector<std::vector<std::string>>(
              size + 2 * kOffset, {sentinel}));
      function->apply(
          nullptr, nullptr, starts, ends, validRows, kOffset, result);
      priorResults.emplace_back(makeArrayVector<std::string>(expected), result);
      // Recheck outputs from earlier frames, calls and partitions after the
      // aggregate and its cached result have been reset and reused.
      for (const auto& [expectedResult, actualResult] : priorResults) {
        bytedance::bolt::test::assertEqualVectors(expectedResult, actualResult);
      }
    }
  }
}

TEST_F(BmStreamingWindowBuildTest, aggregateWindowRequiresBmPartition) {
  HashStringAllocator stringAllocator(pool());
  std::vector<WindowFunctionArg> args{{BIGINT(), nullptr, column_index_t{0}}};
  const core::QueryConfig config{
      std::unordered_map<std::string, std::string>{}};
  auto function = window::createBmAggregateWindowFunction(
      "count", args, BIGINT(), false, pool(), &stringAllocator, config);
  ASSERT_NE(function, nullptr);

  PlainWindowPartition partition;
  EXPECT_THROW(function->resetPartition(&partition), BoltRuntimeError);
}

TEST_F(
    BmStreamingWindowBuildTest,
    collectionAndByExtremeAggregatesUseBmWindowFunction) {
  HashStringAllocator stringAllocator(pool());
  const core::QueryConfig config{
      std::unordered_map<std::string, std::string>{}};
  const std::vector<WindowFunctionArg> collectionArgs{
      {BIGINT(), nullptr, column_index_t{0}}};
  for (const auto* name : {"collect_list", "collect_set"}) {
    auto function = window::createBmAggregateWindowFunction(
        name,
        collectionArgs,
        ARRAY(BIGINT()),
        false,
        pool(),
        &stringAllocator,
        config);
    EXPECT_NE(nullptr, function) << name;
  }

  const std::vector<WindowFunctionArg> byExtremeArgs{
      {VARCHAR(), nullptr, column_index_t{0}},
      {BIGINT(), nullptr, column_index_t{1}}};
  for (const auto* name : {"max_by", "min_by"}) {
    auto function = window::createBmAggregateWindowFunction(
        name,
        byExtremeArgs,
        VARCHAR(),
        false,
        pool(),
        &stringAllocator,
        config);
    EXPECT_NE(nullptr, function) << name;
  }
}

TEST_F(BmStreamingWindowBuildTest, percentileUsesGenericWindowFunction) {
  HashStringAllocator stringAllocator(pool());
  const core::QueryConfig config{
      std::unordered_map<std::string, std::string>{}};
  const std::vector<WindowFunctionArg> args{
      {BIGINT(), nullptr, column_index_t{0}}};
  auto function = window::createBmAggregateWindowFunction(
      "percentile", args, BIGINT(), false, pool(), &stringAllocator, config);
  EXPECT_EQ(nullptr, function);
}

TEST_F(BmStreamingWindowBuildTest, featureFlagAcceptsComplexInput) {
  const vector_size_t size = 32;
  auto data = makeRowVector(
      {"a", "p", "s"},
      {
          makeArrayVector<int64_t>(
              std::vector<std::vector<int64_t>>(size, {1, 2, 3})),
          makeFlatVector<int16_t>(size, [](auto row) { return row / 8; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row % 8; }),
      });

  auto plan =
      PlanBuilder()
          .values(split(data, 4))
          .streamingWindow(
              {"sum(s) over (partition by p order by s rows between 2 preceding and 2 following)"})
          .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  std::shared_ptr<Task> task;
  auto result =
      AssertQueryBuilder(plan)
          .config(core::QueryConfig::kBufferManagerEnabled, "true")
          .config(core::QueryConfig::kBmStreamingWindowBuildEnabled, "true")
          .config(core::QueryConfig::kSpillEnabled, "true")
          .config(core::QueryConfig::kWindowSpillEnabled, "true")
          .spillDirectory(spillDirectory->path)
          .copyResults(pool(), task);
  ASSERT_NE(nullptr, result);
  ASSERT_NE(nullptr, task);
  ASSERT_NE(nullptr, task->bufferManager());
  EXPECT_GT(task->bufferManager()->stats().allocatedBlocks, 0);
}

TEST_F(BmStreamingWindowBuildTest, mapPartitionKeyUsesCanonicalOrder) {
  auto maps = makeMapVector<int64_t, int64_t>({
      {{2, 20}, {1, 10}},
      {{1, 10}, {2, 20}},
      {{3, 30}},
      {{3, 30}},
  });
  auto data =
      makeRowVector({"m", "s"}, {maps, makeFlatVector<int32_t>({0, 1, 0, 1})});
  auto plan =
      PlanBuilder()
          .values(split(data, 2))
          .streamingWindow({"row_number() over (partition by m order by s)"})
          .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  auto result = AssertQueryBuilder(plan)
                    .config(core::QueryConfig::kBufferManagerEnabled, "true")
                    .config(core::QueryConfig::kSpillEnabled, "true")
                    .config(core::QueryConfig::kWindowSpillEnabled, "true")
                    .spillDirectory(spillDirectory->path)
                    .copyResults(pool());
  auto* rowNumbers =
      result->childAt(data->childrenSize())->asFlatVector<int64_t>();
  ASSERT_NE(nullptr, rowNumbers);
  ASSERT_EQ(4, rowNumbers->size());
  EXPECT_EQ(1, rowNumbers->valueAt(0));
  EXPECT_EQ(2, rowNumbers->valueAt(1));
  EXPECT_EQ(1, rowNumbers->valueAt(2));
  EXPECT_EQ(2, rowNumbers->valueAt(3));
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    operatorLeafAccountingDoesNotIncludeOtherWindow) {
  class InspectableWindow : public Window {
   public:
    using Window::externalReclaimPool;
    using Window::Window;
  };

  constexpr vector_size_t kRows = 512;
  auto data = makeRowVector(
      {"id", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           kRows, [](auto row) { return std::string(64, 'a' + row % 26); })});
  PlanBuilder builder(pool());
  auto firstNode = std::dynamic_pointer_cast<const core::WindowNode>(
      builder.values({data})
          .streamingWindow({"row_number() over (order by id) as first_rank"})
          .planNode());
  auto secondNode = std::dynamic_pointer_cast<const core::WindowNode>(
      builder
          .streamingWindow({"row_number() over (order by id) as second_rank"})
          .planNode());
  ASSERT_NE(nullptr, firstNode);
  ASSERT_NE(nullptr, secondNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-two-window-leaf-accounting",
      memory::kMaxMemory,
      memory::MemoryReclaimer::create());
  auto directory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(secondNode, directory->path, root);
  auto driver =
      Driver::testingCreate(std::make_unique<DriverCtx>(task, 0, 0, 0, 0));
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  InspectableWindow first(0, driver->driverCtx(), firstNode);
  InspectableWindow second(1, driver->driverCtx(), secondNode);
  first.initialize();
  second.initialize();
  EXPECT_EQ(nullptr, first.externalReclaimPool());
  EXPECT_EQ(nullptr, second.externalReclaimPool());
  first.addInput(std::dynamic_pointer_cast<RowVector>(data->slice(0, 0)));
  EXPECT_EQ(nullptr, first.externalReclaimPool());
  first.addInput(data);
  second.addInput(makeRowVector(
      {"id", "payload", "first_rank"},
      {data->childAt(0),
       data->childAt(1),
       makeFlatVector<int64_t>(kRows, [](auto row) { return row + 1; })}));

  auto* firstBmPool = first.externalReclaimPool();
  auto* secondBmPool = second.externalReclaimPool();
  ASSERT_NE(nullptr, firstBmPool);
  ASSERT_NE(nullptr, secondBmPool);
  ASSERT_NE(firstBmPool, secondBmPool);
  ASSERT_EQ(firstBmPool->parent(), secondBmPool->parent());
  EXPECT_EQ(2, firstBmPool->parent()->getChildCount());
  EXPECT_GT(firstBmPool->currentBytes(), 0);
  EXPECT_GT(secondBmPool->currentBytes(), 0);

  const auto firstBefore =
      first.pool()->reservedBytes() + firstBmPool->reservedBytes();
  const auto secondOpBefore = second.pool()->reservedBytes();
  const auto secondBmBefore = secondBmPool->reservedBytes();
  uint64_t candidateBytes{0};
  ASSERT_TRUE(first.reclaimableBytes(candidateBytes));
  EXPECT_EQ(firstBefore, candidateBytes);
  ASSERT_TRUE(second.reclaimableBytes(candidateBytes));
  EXPECT_EQ(secondOpBefore + secondBmBefore, candidateBytes);

  class LaterReclaimer : public memory::MemoryReclaimer {
   public:
    explicit LaterReclaimer(int& calls)
        : memory::MemoryReclaimer(1000), calls_(calls) {}

    bool reclaimableBytes(const memory::MemoryPool&, uint64_t& bytes)
        const override {
      bytes = 1;
      return true;
    }

    uint64_t reclaim(memory::MemoryPool*, uint64_t, uint64_t, Stats&) override {
      ++calls_;
      return 0;
    }

   private:
    int& calls_;
  };
  int laterReclaimCalls = 0;
  auto laterPool = first.pool()->parent()->addLeafChild(
      "later-reclaim-candidate",
      true,
      std::make_unique<LaterReclaimer>(laterReclaimCalls));

  task->requestPause().wait();
  auto resumeGuard = folly::makeGuard([&]() { Task::resume(task); });
  memory::MemoryReclaimer::Stats stats;
  // The parent must stop once this Window's combined net release meets target.
  uint64_t reclaimed;
  {
    memory::ScopedMemoryArbitrationContext arbitrationContext{first.pool()};
    reclaimed = first.pool()->parent()->reclaim(1, 10'000, stats);
  }
  EXPECT_EQ(0, laterReclaimCalls);
  const auto firstAfter =
      first.pool()->reservedBytes() + firstBmPool->reservedBytes();
  EXPECT_GT(reclaimed, 0);
  EXPECT_EQ(firstBefore - firstAfter, reclaimed);
  EXPECT_EQ(reclaimed, stats.reclaimedBytes);
  EXPECT_EQ(secondOpBefore, second.pool()->reservedBytes());
  EXPECT_EQ(secondBmBefore, secondBmPool->reservedBytes());
  ASSERT_TRUE(second.reclaimableBytes(candidateBytes));
  EXPECT_EQ(secondOpBefore + secondBmBefore, candidateBytes);
  resumeGuard.dismiss();
  Task::resume(task);

  for (auto* window : {&first, &second}) {
    window->noMoreInput();
    vector_size_t rows = 0;
    for (auto attempts = 0; attempts < 32 && !window->isFinished();
         ++attempts) {
      Operator::NonReclaimableSectionGuard guard(window);
      auto output = window->getOutput();
      if (output == nullptr) {
        continue;
      }
      auto* rank =
          output->childAt(output->childrenSize() - 1)->asFlatVector<int64_t>();
      ASSERT_NE(nullptr, rank);
      DecodedVector ids(*output->childAt(0));
      DecodedVector payloads(*output->childAt(1));
      for (vector_size_t row = 0; row < output->size(); ++row) {
        EXPECT_EQ(rows + row, ids.valueAt<int64_t>(row));
        EXPECT_EQ(
            std::string(64, 'a' + (rows + row) % 26),
            payloads.valueAt<StringView>(row).str());
        EXPECT_EQ(rows + row + 1, rank->valueAt(row));
      }
      rows += output->size();
    }
    EXPECT_EQ(kRows, rows);
    EXPECT_TRUE(window->isFinished());
  }
  EXPECT_EQ(firstBmPool, first.externalReclaimPool());
  EXPECT_EQ(secondBmPool, second.externalReclaimPool());
  EXPECT_GT(task->bufferManager()->stats().spillReadCount, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    operatorReclaimClampsCombinedReservationGrowthToZero) {
  class GrowingWindow : public Window {
   public:
    using Window::externalReclaimPool;
    using Window::Window;

    ~GrowingWindow() override {
      if (growth_ != nullptr) {
        pool()->free(growth_, growthBytes_);
      }
    }

    void reclaim(uint64_t targetBytes, memory::MemoryReclaimer::Stats& stats)
        override {
      // Exercise the real Window spill, then offset the freed BM reservation
      // with operator allocation. Only the combined net change is reclaim.
      growthBytes_ = pool()->reservedBytes() +
          externalReclaimPool()->reservedBytes() + (1 << 20);
      Window::reclaim(targetBytes, stats);
      growth_ = pool()->allocate(growthBytes_);
    }

   private:
    void* growth_{nullptr};
    int64_t growthBytes_{0};
  };

  auto data = makeRowVector(
      {"id", "payload"},
      {makeFlatVector<int64_t>(512, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           512, [](auto) { return std::string(64, 'x'); })});
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (order by id) as rank"})
          .planNode());
  auto root = memory::memoryManager()->addRootPool(
      "bm-window-negative-net-reclaim",
      memory::kMaxMemory,
      memory::MemoryReclaimer::create());
  auto directory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(node, directory->path, root);
  auto driver =
      Driver::testingCreate(std::make_unique<DriverCtx>(task, 0, 0, 0, 0));
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  GrowingWindow window(0, driver->driverCtx(), node);
  window.initialize();
  window.addInput(data);
  auto* bmPool = window.externalReclaimPool();
  ASSERT_NE(nullptr, bmPool);
  const auto bmBefore = bmPool->reservedBytes();
  const auto before = window.pool()->reservedBytes() + bmBefore;
  ASSERT_GT(bmBefore, 0);

  task->requestPause().wait();
  auto resumeGuard = folly::makeGuard([&]() { Task::resume(task); });
  memory::MemoryReclaimer::Stats stats;
  {
    memory::ScopedMemoryArbitrationContext arbitrationContext{window.pool()};
    EXPECT_EQ(0, window.pool()->reclaim(1, 10'000, stats));
  }
  EXPECT_EQ(0, stats.reclaimedBytes);
  EXPECT_LT(bmPool->reservedBytes(), bmBefore);
  EXPECT_GT(window.pool()->reservedBytes() + bmPool->reservedBytes(), before);
  EXPECT_GT(task->bufferManager()->stats().spillWriteCount, 0);
}

TEST_F(BmStreamingWindowBuildTest, doesNotSpillDuringStoreWithoutReclaim) {
  const vector_size_t size = 512;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row % 13; }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-streaming-window-no-auto-spill",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto bufferManager =
      createWindowTestBufferManager(root.get(), root->name() + "-bm");
  tsan_atomic<bool> nonReclaimableSection{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      windowNode,
      pool(),
      &spillConfig,
      &nonReclaimableSection,
      1,
      false,
      std::move(bufferManager));

  build.addInput(data);

  EXPECT_FALSE(build.windowSpilledStats().has_value());
}

TEST_F(BmStreamingWindowBuildDiskIoTest, windowReclaimSpillsDuringStore) {
  constexpr vector_size_t size = 4'096;
  constexpr vector_size_t inputRowsPerBatch = 512;
  constexpr vector_size_t payloadBytes = 4'096;
  constexpr int64_t memoryLimitBytes = 48LL << 20;

  auto data = makeRowVector(
      {"d", "payload", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row % 13; }),
          makeFlatVector<std::string>(
              size,
              [](auto row) {
                return std::string(payloadBytes, 'a' + row % 26);
              }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  auto plan =
      PlanBuilder(pool())
          .values(split(data, size / inputRowsPerBatch))
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  AutoSpillTestContext context{
      "bm-streaming-window-store-auto-spill", memoryLimitBytes};

  auto spillDirectory = TempDirectoryPath::create();
  auto task =
      makeDirectWindowTask(plan, spillDirectory->path, context.rootPool());
  ASSERT_NE(nullptr, task->bufferManager());

  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();

  auto batches = split(data, size / inputRowsPerBatch);
  for (const auto& batch : batches) {
    window.addInput(batch);
  }

  const auto contextStats = context.stats();
  EXPECT_GT(contextStats.triggers, 0);
  EXPECT_GT(contextStats.returnedBytes, 0);
  EXPECT_GT(task->bufferManager()->stats().spillWriteBytes, 0);

  window.noMoreInput();

  vector_size_t outputRows = 0;
  for (auto i = 0; i < 16 && !window.isFinished(); ++i) {
    auto output = window.getOutput();
    if (output == nullptr) {
      continue;
    }
    auto rowNumbers = output->childAt(4)->as<FlatVector<int64_t>>();
    ASSERT_NE(nullptr, rowNumbers);
    for (auto row = 0; row < output->size(); ++row) {
      EXPECT_EQ(outputRows + row + 1, rowNumbers->valueAt(row));
    }
    outputRows += output->size();
  }
  EXPECT_EQ(size, outputRows);
  EXPECT_TRUE(window.isFinished());
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    leadLagReadSpilledRowsAcrossChunksAndOutputReclaim) {
  constexpr vector_size_t size = 20'480;
  constexpr vector_size_t inputRowsPerBatch = 4'096;
  constexpr vector_size_t payloadBytes = 4'096;
  constexpr int64_t memoryLimitBytes = 96LL << 20;

  auto data = makeRowVector(
      {"v", "payload", "p", "s", "off", "def"},
      {
          makeFlatVector<std::string>(
              size,
              [](auto row) { return fmt::format("value-{}", row); },
              [](auto row) { return row % 7 == 0; }),
          makeFlatVector<std::string>(
              size,
              [](auto row) {
                return std::string(payloadBytes, 'a' + row % 26);
              }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
          makeFlatVector<int64_t>(
              size,
              [size](auto row) {
                constexpr std::array<int64_t, 5> offsets{
                    0, 1, 2, 1'024, size + 1};
                return offsets[row % offsets.size()];
              }),
          makeFlatVector<std::string>(
              size, [](auto row) { return fmt::format("default-{}", row); }),
      });
  const std::vector<std::string> functions{
      "lead(v, off, def) over (partition by p order by s)",
      "lag(v, off, def) over (partition by p order by s)",
      "lead(v, 2, def IGNORE NULLS) over (partition by p order by s)",
      "lag(v, 2, def IGNORE NULLS) over (partition by p order by s)"};

  auto expected = expectedSortWindowResults(pool(), data, functions);
  auto input = split(data, size / inputRowsPerBatch);
  auto plan = PlanBuilder().values(input).streamingWindow(functions).planNode();

  AutoSpillTestContext context{
      "bm-streaming-window-lead-lag-auto-spill", memoryLimitBytes};
#ifndef NDEBUG
  window::resetBmWindowPartitionTestStats();
#endif
  AutoSpillWindowRunStats runStats;
  runAutoSpillWindow(plan, input, expected, context, &runStats);

#ifndef NDEBUG
  const auto partitionStats = window::bmWindowPartitionTestStats();
  EXPECT_GT(partitionStats.loadRowsCalls, 0);
  EXPECT_GT(partitionStats.loadedRows, size);
  EXPECT_LE(partitionStats.maxLoadedRows, 4'096);
#endif
  EXPECT_GT(runStats.bufferManager.reclaimedBytes, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    complexValueReadsSpilledRowsAcrossChunksAndOutputReclaim) {
  constexpr vector_size_t size = 20'480;
  constexpr vector_size_t inputRowsPerBatch = 4'096;
  constexpr int64_t memoryLimitBytes = 96LL << 20;

  std::vector<std::vector<std::string>> values;
  std::vector<std::vector<std::string>> payloads;
  values.reserve(size);
  payloads.reserve(size);
  for (vector_size_t row = 0; row < size; ++row) {
    values.push_back({fmt::format("value-{}", row)});
    payloads.push_back({std::string(4'096, 'a' + row % 26)});
  }

  auto data = makeRowVector(
      {"v", "payload", "p", "s"},
      {
          makeArrayVector<std::string>(values),
          makeArrayVector<std::string>(payloads),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });
  const std::vector<std::string> functions{
      "lead(v, 1) over (partition by p order by s)"};
  auto expected = expectedSortWindowResults(pool(), data, functions);
  auto input = split(data, size / inputRowsPerBatch);
  auto plan = PlanBuilder().values(input).streamingWindow(functions).planNode();
  AutoSpillTestContext context{
      "bm-streaming-window-complex-value-auto-spill", memoryLimitBytes};
  AutoSpillWindowRunStats stats;
  runAutoSpillWindow(plan, input, expected, context, &stats);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    rankingFunctionsReadSpilledRowsDuringOutputReclaim) {
  constexpr vector_size_t size = 8'192;
  constexpr vector_size_t inputRowsPerBatch = 4'096;
  constexpr vector_size_t payloadBytes = 8'192;
  constexpr int64_t memoryLimitBytes = 64LL << 20;

  auto data = makeRowVector(
      {"d", "payload", "p", "s"},
      {
          makeFlatVector<int64_t>(size, [](auto row) { return row; }),
          makeFlatVector<std::string>(
              size,
              [](auto row) {
                return std::string(payloadBytes, 'a' + row % 26);
              }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row / 31; }),
      });
  const std::vector<std::string> functions{
      "row_number() over (partition by p order by s)",
      "rank() over (partition by p order by s)",
      "dense_rank() over (partition by p order by s)",
      "percent_rank() over (partition by p order by s)",
      "cume_dist() over (partition by p order by s)",
      "ntile(4) over (partition by p order by s)"};

  std::vector<VectorPtr> expectedChildren = data->children();
  expectedChildren.push_back(
      makeFlatVector<int64_t>(size, [](auto row) { return row + 1; }));
  expectedChildren.push_back(makeFlatVector<int64_t>(
      size, [](auto row) { return (row / 31) * 31 + 1; }));
  expectedChildren.push_back(
      makeFlatVector<int64_t>(size, [](auto row) { return row / 31 + 1; }));
  expectedChildren.push_back(makeFlatVector<double>(size, [size](auto row) {
    return static_cast<double>((row / 31) * 31) / (size - 1);
  }));
  expectedChildren.push_back(makeFlatVector<double>(size, [size](auto row) {
    return static_cast<double>(std::min((row / 31 + 1) * 31, size)) / size;
  }));
  expectedChildren.push_back(makeFlatVector<int64_t>(
      size, [size](auto row) { return row / (size / 4) + 1; }));
  auto expected = makeRowVector(expectedChildren);
  auto input = split(data, size / inputRowsPerBatch);
  auto plan = PlanBuilder().values(input).streamingWindow(functions).planNode();

  AutoSpillTestContext context{
      "bm-streaming-window-ranking-auto-spill", memoryLimitBytes};
#ifndef NDEBUG
  window::resetBmWindowPartitionTestStats();
#endif
  AutoSpillWindowRunStats runStats;
  runAutoSpillWindow(plan, input, expected, context, &runStats);

#ifndef NDEBUG
  const auto partitionStats = window::bmWindowPartitionTestStats();
  EXPECT_GT(partitionStats.loadRowsCalls, 0);
  EXPECT_GE(partitionStats.loadedRows, size);
  EXPECT_LE(partitionStats.maxLoadedRows, 4'096);
#endif
  EXPECT_GT(runStats.bufferManager.reclaimedBytes, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    coreAggregatesReadSpilledRowsDuringOutputReclaim) {
  constexpr vector_size_t size = 8'192;
  constexpr vector_size_t inputRowsPerBatch = 4'096;
  constexpr vector_size_t payloadBytes = 8'192;
  constexpr int64_t memoryLimitBytes = 64LL << 20;

  auto data = makeRowVector(
      {"v", "payload", "p", "s"},
      {
          makeFlatVector<int64_t>(
              size,
              [](auto row) { return row % 101; },
              [](auto row) { return row % 17 == 0; }),
          makeFlatVector<std::string>(
              size,
              [](auto row) {
                return std::string(payloadBytes, 'a' + row % 26);
              }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });
  const std::string frame =
      " over (partition by p order by s rows between unbounded preceding and current row)";
  const std::vector<std::string> functions{
      "sum(v)" + frame,
      "count(v)" + frame,
      "max(v)" + frame,
      "min(v)" + frame,
      "avg(v)" + frame};

  auto expected = expectedSortWindowResults(pool(), data, functions);
  auto input = split(data, size / inputRowsPerBatch);
  auto plan = PlanBuilder().values(input).streamingWindow(functions).planNode();

  AutoSpillTestContext context{
      "bm-streaming-window-core-aggregate-auto-spill", memoryLimitBytes};
#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
  window::resetBmWindowPartitionTestStats();
#endif
  AutoSpillWindowRunStats runStats;
  runAutoSpillWindow(plan, input, expected, context, &runStats);

#ifndef NDEBUG
  const auto aggregateStats = window::bmAggregateWindowTestStats();
  EXPECT_GT(aggregateStats.materializeCalls, 0);
  EXPECT_GE(aggregateStats.materializedRows, size);
  EXPECT_LE(aggregateStats.maxMaterializedRows, 4'096);

  const auto partitionStats = window::bmWindowPartitionTestStats();
  EXPECT_GT(partitionStats.loadRowsCalls, 0);
  EXPECT_GT(partitionStats.loadedRows, size);
  EXPECT_LE(partitionStats.maxLoadedRows, 4'096);
#endif
  EXPECT_GT(runStats.bufferManager.reclaimedBytes, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    nextPartitionSpillsActiveSegmentForSpilledPartition) {
  auto firstBatch = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({0, 1, 2}),
          makeFlatVector<int16_t>({0, 0, 0}),
          makeFlatVector<int32_t>({0, 1, 2}),
      });
  auto secondBatch = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({3, 4, 5}),
          makeFlatVector<int16_t>({0, 0, 0}),
          makeFlatVector<int32_t>({3, 4, 5}),
      });

  auto plan =
      PlanBuilder(pool())
          .values({firstBatch, secondBatch})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-streaming-window-spill-active-before-return",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto bufferManager =
      createWindowTestBufferManager(root.get(), root->name() + "-bm");
  tsan_atomic<bool> nonReclaimableSection{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      windowNode,
      pool(),
      &spillConfig,
      &nonReclaimableSection,
      0,
      false,
      std::move(bufferManager));

  build.addInput(firstBatch);
  build.spill();
  ASSERT_TRUE(build.windowSpilledStats().has_value());
  EXPECT_EQ(3, build.windowSpilledStats()->spilledRows);

  build.addInput(secondBatch);
  build.noMoreInput();

  ASSERT_TRUE(build.hasNextPartition());
  auto partition = std::dynamic_pointer_cast<window::BmWindowPartition>(
      build.nextPartition());
  ASSERT_NE(nullptr, partition);
  EXPECT_FALSE(partition->hasResidentRows());
  ASSERT_TRUE(build.windowSpilledStats().has_value());
  EXPECT_EQ(6, build.windowSpilledStats()->spilledRows);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    peerMetadataSurvivesStoreSpillAndCrossBatchPeer) {
  auto firstBatch = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({0, 1, 2}),
          makeFlatVector<int16_t>({0, 0, 0}),
          makeFlatVector<int32_t>({1, 1, 2}),
      });
  auto secondBatch = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({3, 4, 5}),
          makeFlatVector<int16_t>({0, 0, 0}),
          makeFlatVector<int32_t>({2, 3, 3}),
      });

  auto plan = PlanBuilder(pool())
                  .values({firstBatch, secondBatch})
                  .streamingWindow({"rank() over (partition by p order by s)"})
                  .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto root = memory::memoryManager()->addRootPool(
      "bm-streaming-window-peer-metadata-after-spill",
      64 << 20,
      memory::MemoryReclaimer::create());
  auto bufferManager =
      createWindowTestBufferManager(root.get(), root->name() + "-bm");
  tsan_atomic<bool> nonReclaimableSection{false};
  common::SpillConfig spillConfig;
  window::BmStreamingWindowBuild build(
      windowNode,
      pool(),
      &spillConfig,
      &nonReclaimableSection,
      0,
      false,
      std::move(bufferManager));

  build.setIgnorePeer(false);
  build.addInput(firstBatch);
  build.spill();
  build.addInput(secondBatch);
  build.noMoreInput();

  auto partition = std::dynamic_pointer_cast<window::BmWindowPartition>(
      build.nextPartition());
  ASSERT_NE(nullptr, partition);
  ASSERT_FALSE(partition->hasResidentRows());

  std::vector<vector_size_t> peerStarts(6);
  std::vector<vector_size_t> peerEnds(6);
#ifndef NDEBUG
  window::resetBmWindowPartitionTestStats();
#endif
  partition->computePeerBuffers(0, 6, 0, 0, peerStarts.data(), peerEnds.data());

  EXPECT_EQ((std::vector<vector_size_t>{0, 0, 2, 2, 4, 4}), peerStarts);
  EXPECT_EQ((std::vector<vector_size_t>{1, 1, 3, 3, 5, 5}), peerEnds);

#ifndef NDEBUG
  const auto stats = window::bmWindowPartitionTestStats();
  EXPECT_EQ(0, stats.loadRowsCalls);
  EXPECT_EQ(0, stats.loadedRows);
#endif
}

TEST_F(BmStreamingWindowBuildTest, canReclaimThroughWindowDuringBmOutputStage) {
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<int64_t>({0, 1, 2, 3}),
          makeFlatVector<int16_t>({0, 0, 0, 0}),
          makeFlatVector<int32_t>({0, 1, 2, 3}),
      });

  auto plan =
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  auto spillDirectory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(plan, spillDirectory->path);
  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();
  ASSERT_TRUE(window.canReclaim());

  window.addInput(data);
  window.noMoreInput();

  EXPECT_TRUE(window.canReclaim());
}

TEST_F(BmStreamingWindowBuildDiskIoTest, rangeSumReadsSpilledSinglePartition) {
  constexpr vector_size_t size = 8'192;
  constexpr vector_size_t inputRowsPerBatch = 1'024;
  constexpr int64_t framePreceding = 8;
  constexpr int64_t frameFollowing = 8;
  constexpr int32_t payloadColumns = 128;

  std::vector<std::string> names{"d", "p", "s", "pre", "fol"};
  std::vector<VectorPtr> children{
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
      makeFlatVector<int64_t>(size, [](auto row) { return row; }),
      makeFlatVector<int64_t>(
          size,
          [framePreceding](auto row) {
            return static_cast<int64_t>(row) - framePreceding;
          }),
      makeFlatVector<int64_t>(
          size,
          [frameFollowing](auto row) {
            return static_cast<int64_t>(row) + frameFollowing;
          }),
  };
  for (auto column = 0; column < payloadColumns; ++column) {
    names.push_back(folly::to<std::string>("payload_", column));
    children.push_back(makeFlatVector<int64_t>(
        size, [column](auto row) { return row + column; }));
  }
  auto data = makeRowVector(names, children);
  const auto sumChannel = data->childrenSize();

  auto rangeSum =
      "sum(d) over (partition by p order by s range between pre preceding and fol following)";
  auto plan = PlanBuilder(pool())
                  .values(split(data, size / inputRowsPerBatch))
                  .streamingWindow({rangeSum})
                  .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  AutoSpillTestContext context{
      "bm-streaming-window-range-auto-spill", 24LL << 20};

  auto spillDirectory = TempDirectoryPath::create();
  auto task =
      makeDirectWindowTask(plan, spillDirectory->path, context.rootPool());
  ASSERT_NE(nullptr, task->bufferManager());

  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();

  auto batches = split(data, size / inputRowsPerBatch);
  for (const auto& batch : batches) {
    window.addInput(batch);
  }
  const auto contextStats = context.stats();
  EXPECT_GT(contextStats.triggers, 0);
  EXPECT_GT(contextStats.returnedBytes, 0);
  EXPECT_GT(task->bufferManager()->stats().spillWriteBytes, 0);

#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
  window::resetBmWindowPartitionTestStats();
#endif
  window.noMoreInput();

  auto expectedSum = [](int64_t first, int64_t last) {
    return (first + last) * (last - first + 1) / 2;
  };

  vector_size_t outputRows = 0;
  uint64_t reclaimedOutputBytes = 0;
  const auto reclaimedBeforeOutput =
      task->bufferManager()->stats().reclaimedBytes;
  for (auto attempts = 0; attempts < 64 && !window.isFinished(); ++attempts) {
    // Match Driver's protection during getOutput. Expired scoped batches
    // must be reclaimable through BM without calling Window's reclaimer.
    Operator::NonReclaimableSectionGuard guard(&window);
    auto output = window.getOutput();
    if (output == nullptr) {
      continue;
    }

    {
      memory::MemoryReclaimer::Stats stats;
      memory::ScopedMemoryArbitrationContext contextGuard(
          context.rootPool().get());
      reclaimedOutputBytes += context.rootPool()->reclaim(
          task->bufferManager()->reclaimableBytes(), 0, stats);
    }
    auto sums = output->childAt(sumChannel)->as<FlatVector<int64_t>>();
    ASSERT_NE(nullptr, sums);
    for (auto row = 0; row < output->size(); ++row) {
      const auto inputRow = static_cast<int64_t>(outputRows + row);
      const auto first = std::max<int64_t>(0, inputRow - framePreceding);
      const auto last = std::min<int64_t>(size - 1, inputRow + frameFollowing);
      ASSERT_FALSE(sums->isNullAt(row));
      ASSERT_EQ(expectedSum(first, last), sums->valueAt(row))
          << "row " << inputRow;
    }
    outputRows += output->size();
  }

  EXPECT_EQ(size, outputRows);
  EXPECT_TRUE(window.isFinished());

#ifndef NDEBUG
  const auto aggregateStats = window::bmAggregateWindowTestStats();
  EXPECT_GT(aggregateStats.materializeCalls, 0);
  EXPECT_GE(aggregateStats.materializedRows, size);
  EXPECT_LE(aggregateStats.maxMaterializedRows, 4'096);

  const auto partitionStats = window::bmWindowPartitionTestStats();
  EXPECT_GT(partitionStats.loadRowsCalls, 0);
  EXPECT_GT(partitionStats.loadedRows, size);
#endif
  EXPECT_GT(reclaimedOutputBytes, 0);
  EXPECT_GT(
      task->bufferManager()->stats().reclaimedBytes, reclaimedBeforeOutput);
#ifndef NDEBUG
  EXPECT_LE(partitionStats.maxLoadedRows, 4'096);
#endif
}

TEST_F(BmStreamingWindowBuildTest, materializesArgsInChunks) {
  const vector_size_t size = 9'000;
  constexpr vector_size_t inputRowsPerBatch = 1'000;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<std::string>(
              size, [](auto row) { return std::string(128, 'a' + row % 26); }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  auto runningCount =
      "count(d) over (partition by p order by s rows between unbounded preceding and current row)";
  auto plan = PlanBuilder()
                  .values(split(data, size / inputRowsPerBatch))
                  .streamingWindow({runningCount})
                  .planNode();

#ifndef NDEBUG
  window::resetBmAggregateWindowTestStats();
#endif
  auto spillDirectory = TempDirectoryPath::create();
  runBmStreamingWindow(
      plan,
      fmt::format("SELECT *, {} FROM tmp", runningCount),
      duckDbQueryRunner_,
      spillDirectory->path);

#ifndef NDEBUG
  const auto stats = window::bmAggregateWindowTestStats();
  ASSERT_GE(stats.materializeCalls, 3);
  ASSERT_EQ(size, stats.materializedRows);
  ASSERT_LE(stats.maxMaterializedRows, 4'096);
#endif
}

TEST_F(BmStreamingWindowBuildTest, reducesPeakMemory) {
  const vector_size_t size = 8'192;
  constexpr vector_size_t inputRowsPerBatch = 1'024;
  auto data = makeRowVector(
      {"d", "p", "s"},
      {
          makeFlatVector<std::string>(
              size,
              [](auto row) { return std::string(4'096, 'a' + row % 26); }),
          makeFlatVector<int16_t>(size, [](auto /*row*/) { return 0; }),
          makeFlatVector<int32_t>(size, [](auto row) { return row; }),
      });

  createDuckDbTable({data});

  auto fullPartitionCount =
      "count(d) over (partition by p order by s rows between unbounded preceding and unbounded following)";

  auto run = [&](WindowBuildType buildType) {
    core::PlanNodeId windowId;
    auto plan = PlanBuilder()
                    .values(split(data, size / inputRowsPerBatch))
                    .streamingWindow({fullPartitionCount})
                    .capturePlanNodeId(windowId)
                    .planNode();

    auto spillDirectory = TempDirectoryPath::create();
    TestWindowInjection windowInjection(buildType);
    auto task = AssertQueryBuilder(plan, duckDbQueryRunner_)
                    .config(core::QueryConfig::kBufferManagerEnabled, "true")
                    .config(core::QueryConfig::kSpillEnabled, "true")
                    .config(core::QueryConfig::kWindowSpillEnabled, "true")
                    .spillDirectory(spillDirectory->path)
                    .assertResults(fmt::format(
                        "SELECT *, {} FROM tmp", fullPartitionCount));
    return exec::toPlanStats(task->taskStats()).at(windowId).peakMemoryBytes;
  };

  const auto streamingPeak = run(WindowBuildType::kSortWindowBuild);
  const auto bmPeak = run(WindowBuildType::kBmStreamingWindowBuild);

  ASSERT_GT(streamingPeak, 0);
  ASSERT_GT(bmPeak, 0);
  ASSERT_LT(bmPeak, streamingPeak)
      << "streamingPeak=" << streamingPeak << ", bmPeak=" << bmPeak;
}

TEST_F(BmStreamingWindowBuildTest, manyTinyNullablePartitionsWithLargeBatch) {
  // Exercises repeated small-partition extraction and aggregate broadcast into
  // a large pre-sized output batch across mixed nullable primitive types.
  std::vector<int64_t> partitionKeys;
  std::vector<int32_t> sortKeys;
  std::vector<std::optional<int64_t>> bigints;
  std::vector<std::optional<int32_t>> ints;
  std::vector<std::optional<double>> doubles;
  std::vector<std::optional<bool>> bools;
  std::vector<std::optional<std::string>> strings;

  constexpr int32_t kNumPartitions = 1'500;
  for (int32_t p = 0; p < kNumPartitions; ++p) {
    const int32_t partRows = (p % 4) + 1;
    const bool allNullPartition = (p % 17 == 0);
    for (int32_t r = 0; r < partRows; ++r) {
      const int32_t rowId = static_cast<int32_t>(partitionKeys.size());
      partitionKeys.push_back(p);
      sortKeys.push_back(r);
      if (allNullPartition || rowId % 7 == 0) {
        bigints.push_back(std::nullopt);
      } else {
        bigints.push_back(static_cast<int64_t>(p) * 10 + r);
      }
      if (allNullPartition || rowId % 5 == 0) {
        ints.push_back(std::nullopt);
      } else {
        ints.push_back(rowId % 97);
      }
      if (allNullPartition || rowId % 11 == 0) {
        doubles.push_back(std::nullopt);
      } else {
        doubles.push_back(0.25 + (rowId % 31));
      }
      if (allNullPartition || rowId % 9 == 0) {
        bools.push_back(std::nullopt);
      } else {
        bools.push_back(rowId % 2 == 0);
      }
      if (allNullPartition || rowId % 6 == 0) {
        strings.push_back(std::nullopt);
      } else if (rowId % 2 == 0) {
        strings.push_back(fmt::format("2026{:04d}", p % 10000));
      } else {
        strings.push_back(fmt::format("long-payload-value-{:06d}", rowId));
      }
    }
  }

  auto data = makeRowVector(
      {"p", "s", "b", "i", "d", "f", "v"},
      {
          makeFlatVector<int64_t>(partitionKeys),
          makeFlatVector<int32_t>(sortKeys),
          makeNullableFlatVector<int64_t>(bigints),
          makeNullableFlatVector<int32_t>(ints),
          makeNullableFlatVector<double>(doubles),
          makeNullableFlatVector<bool>(bools),
          makeNullableFlatVector<std::string>(strings),
      });

  createDuckDbTable({data});

  const std::vector<std::string> functions{
      "min(v) over (partition by p rows between unbounded preceding and unbounded following)",
      "max(b) over (partition by p rows between unbounded preceding and unbounded following)",
      "sum(i) over (partition by p rows between unbounded preceding and unbounded following)",
      "lead(v, 1) over (partition by p order by s)",
      "lag(d, 1) over (partition by p order by s)",
  };
  auto plan = PlanBuilder()
                  .values(split(data, 13))
                  .streamingWindow(functions)
                  .planNode();

  auto spillDirectory = TempDirectoryPath::create();
  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  AssertQueryBuilder(plan, duckDbQueryRunner_)
      .config(core::QueryConfig::kPreferredOutputBatchRows, "32768")
      .config(core::QueryConfig::kMaxOutputBatchRows, "32768")
      .config(core::QueryConfig::kPreferredOutputBatchBytes, "41943040")
      .config(core::QueryConfig::kBufferManagerEnabled, "true")
      .config(core::QueryConfig::kBmStreamingWindowBuildEnabled, "true")
      .config(core::QueryConfig::kSpillEnabled, "true")
      .config(core::QueryConfig::kWindowSpillEnabled, "true")
      .spillDirectory(spillDirectory->path)
      .assertResults(
          fmt::format("SELECT *, {} FROM tmp", folly::join(", ", functions)));
}

constexpr vector_size_t kResidentAdmissionPayloadBytes = 3'072;
constexpr int32_t kResidentAdmissionFixedColumns = 128;
constexpr vector_size_t kResidentAdmissionRowNumChannel =
    4 + kResidentAdmissionFixedColumns;

RowVectorPtr makeWideMultiChunkBatch(
    bytedance::bolt::test::VectorMaker& maker,
    vector_size_t offset,
    vector_size_t rows,
    int16_t partKey,
    char fillBase,
    bool nullableD = false) {
  std::vector<std::string> names{"d", "payload", "p", "s"};
  auto dVector = nullableD
      ? maker.flatVector<int64_t>(
            rows,
            [offset](auto row) { return offset + row; },
            [offset](auto row) { return (offset + row) % 4 == 0; })
      : maker.flatVector<int64_t>(
            rows, [offset](auto row) { return offset + row; });
  std::vector<VectorPtr> children{
      std::move(dVector),
      maker.flatVector<std::string>(
          rows,
          [offset, fillBase](auto row) {
            return std::string(
                kResidentAdmissionPayloadBytes,
                fillBase + ((offset + row) % 26));
          }),
      maker.flatVector<int16_t>(rows, [partKey](auto) { return partKey; }),
      maker.flatVector<int32_t>(
          rows, [offset](auto row) { return offset + row; }),
  };
  for (int32_t col = 0; col < kResidentAdmissionFixedColumns; ++col) {
    names.push_back(fmt::format("f_{}", col));
    children.push_back(maker.flatVector<int64_t>(
        rows, [offset, col](auto row) { return offset + row + col; }));
  }
  return maker.rowVector(names, children);
}

std::vector<RowVectorPtr> makeWideMultiChunkBatches(
    bytedance::bolt::test::VectorMaker& maker,
    vector_size_t totalRows,
    vector_size_t batchRows,
    int16_t partKey,
    char fillBase,
    bool nullableD = false) {
  std::vector<RowVectorPtr> batches;
  for (vector_size_t offset = 0; offset < totalRows; offset += batchRows) {
    batches.push_back(makeWideMultiChunkBatch(
        maker,
        offset,
        std::min(batchRows, totalRows - offset),
        partKey,
        fillBase,
        nullableD));
  }
  return batches;
}

struct ResidentAdmissionRunResult {
  uint64_t spillWriteBytesAfterInput{0};
  int64_t fastPathPartitions{0};
  int64_t windowReadPartitions{0};
  AutoSpillTestStats autoSpill;
  memory::bm::BufferManagerStats bufferManager;
};

ResidentAdmissionRunResult runSinglePartitionResidentAdmissionTest(
    memory::MemoryPool* pool,
    const std::string& contextName,
    int64_t memoryLimitBytes,
    const std::vector<RowVectorPtr>& batches,
    vector_size_t totalRows,
    std::vector<std::string> windowFunctions,
    std::unordered_map<std::string, std::string> extraConfig,
    const std::function<void(const RowVectorPtr&, vector_size_t)>&
        verifyBatch) {
  auto plan = PlanBuilder(pool)
                  .values(batches)
                  .streamingWindow(std::move(windowFunctions))
                  .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  BOLT_CHECK_NOT_NULL(windowNode);

  AutoSpillTestContext context{contextName, memoryLimitBytes};
  auto spillDirectory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(
      plan, spillDirectory->path, context.rootPool(), std::move(extraConfig));
  BOLT_CHECK_NOT_NULL(task->bufferManager());

  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));
  task->testingIncrementThreads();
  driver->state().setThread();
  auto leaveDriverGuard =
      folly::makeGuard([&]() { task->leave(driver->state(), nullptr); });
  ScopedDriverThreadContext scopedDriverThreadContext{driver->driverCtx()};

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();

  for (const auto& batch : batches) {
    EXPECT_TRUE(window.needsInput());
    window.addInput(batch);
  }
  ResidentAdmissionRunResult result;
  result.spillWriteBytesAfterInput =
      task->bufferManager()->stats().spillWriteBytes;

  window.noMoreInput();
  vector_size_t outputRows = 0;
  for (auto attempts = 0; attempts < 256 && !window.isFinished(); ++attempts) {
    Operator::NonReclaimableSectionGuard guard(&window);
    auto output = window.getOutput();
    if (output == nullptr) {
      continue;
    }
    verifyBatch(output, outputRows);
    outputRows += output->size();
  }
  EXPECT_EQ(totalRows, outputRows);
  EXPECT_TRUE(window.isFinished());

  window.recordWindowStats();
  const auto runtimeStats = window.stats(false).runtimeStats;
  result.fastPathPartitions = runtimeStats.at("bmFastPathPartitions").sum;
  result.windowReadPartitions = runtimeStats.at("bmWindowReadPartitions").sum;
  result.autoSpill = context.stats();
  result.bufferManager = task->bufferManager()->stats();
  return result;
}

ResidentAdmissionRunResult runSinglePartitionResidentAdmissionTest(
    memory::MemoryPool* pool,
    const std::string& contextName,
    int64_t memoryLimitBytes,
    const std::vector<RowVectorPtr>& batches,
    vector_size_t totalRows,
    std::unordered_map<std::string, std::string> extraConfig) {
  return runSinglePartitionResidentAdmissionTest(
      pool,
      contextName,
      memoryLimitBytes,
      batches,
      totalRows,
      {"row_number() over (partition by p order by s)"},
      std::move(extraConfig),
      [](const RowVectorPtr& output, vector_size_t outputRows) {
        auto* ids = output->childAt(0)->asFlatVector<int64_t>();
        auto* payloads = output->childAt(1)->asFlatVector<StringView>();
        auto* rowNumbers = output->childAt(kResidentAdmissionRowNumChannel)
                               ->asFlatVector<int64_t>();
        for (vector_size_t row = 0; row < output->size(); ++row) {
          const auto expectedRow = outputRows + row;
          EXPECT_EQ(expectedRow, ids->valueAt(row));
          EXPECT_EQ(expectedRow + 1, rowNumbers->valueAt(row));
          EXPECT_EQ(
              std::string(
                  kResidentAdmissionPayloadBytes, 'a' + (expectedRow % 26)),
              payloads->valueAt(row).str());
        }
      });
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    largeResidentStringPartitionFinalizesAndEvictsOnOutputPressure) {
  // Reproduces production BM Window OOM where a multi-chunk resident partition
  // fits in memory during addInput() without spilling, then output extraction
  // allocates large FlatVector<StringView> buffers under Driver's
  // NonReclaimableSectionGuard. nextPartition() unpins chunks into
  // kFinalizedResident without upfront disk I/O so BufferManagerReclaimer can
  // evict unpinned chunks on demand during output.
  constexpr vector_size_t kSize = 12'288;
  auto batches = makeWideMultiChunkBatches(vectorMaker_, kSize, 512, 0, 'a');
  const auto result = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-resident-output-pressure",
      96LL << 20,
      batches,
      kSize,
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "12288"},
          {core::QueryConfig::kMaxOutputBatchRows, "12288"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(64LL << 20)},
      });

  EXPECT_EQ(0, result.spillWriteBytesAfterInput);
  EXPECT_EQ(1, result.windowReadPartitions);
  EXPECT_EQ(0, result.fastPathPartitions);
  EXPECT_GT(result.autoSpill.reclaimedBytes, 0);
  EXPECT_GT(result.bufferManager.spillWriteBytes, 0);
  EXPECT_GT(result.bufferManager.spillReadCount, 0);
}

TEST_F(BmStreamingWindowBuildDiskIoTest, rangeBoundsReadOneChunkAtATime) {
  constexpr vector_size_t kSize = 12'288;
  // The 56 MiB input and its full output cannot both fit. f_0 is the
  // precomputed bound f_1 - 1, including across chunk boundaries.
  auto batches = makeWideMultiChunkBatches(vectorMaker_, kSize, 512, 0, 'a');
  const auto result = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-range-output-pressure",
      96LL << 20,
      batches,
      kSize,
      {"count(d) over (partition by p order by f_1 "
       "range between f_0 preceding and current row)"},
      {
          {core::QueryConfig::kPreferredOutputBatchRows, std::to_string(kSize)},
          {core::QueryConfig::kMaxOutputBatchRows, std::to_string(kSize)},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(64LL << 20)},
      },
      [=](const RowVectorPtr& output, vector_size_t /*start*/) {
        ASSERT_EQ(kSize, output->size());
        auto* counts = output->childAt(kResidentAdmissionRowNumChannel)
                           ->asFlatVector<int64_t>();
        for (vector_size_t row = 0; row < output->size(); ++row) {
          EXPECT_EQ(row == 0 ? 1 : 2, counts->valueAt(row));
        }
      });
  EXPECT_EQ(0, result.spillWriteBytesAfterInput);
  EXPECT_EQ(1, result.windowReadPartitions);
  EXPECT_GT(result.bufferManager.spillWriteBytes, 0);
  EXPECT_GT(result.bufferManager.spillReadBytes, 0);
  EXPECT_EQ(0, result.bufferManager.prefetchingBytes);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    multiChunkPartitionKeepsFastPathWhenHeadroomSufficient) {
  constexpr vector_size_t kSize = 12'288;
  auto batches = makeWideMultiChunkBatches(vectorMaker_, kSize, 512, 0, 'a');
  const auto fast = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-multi-chunk-fast-path",
      160LL << 20,
      batches,
      kSize,
      {});
  EXPECT_EQ(0, fast.spillWriteBytesAfterInput);
  EXPECT_EQ(1, fast.fastPathPartitions);
  EXPECT_EQ(0, fast.windowReadPartitions);
  EXPECT_EQ(0, fast.bufferManager.spillWriteBytes);

  // Under 96 MiB with small output batches, kFinalizedResident + kWindowRead
  // completes without triggering disk I/O.
  const auto noSpill = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-finalized-resident-no-spill",
      96LL << 20,
      batches,
      kSize,
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "128"},
          {core::QueryConfig::kMaxOutputBatchRows, "128"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(1LL << 20)},
      });
  EXPECT_EQ(0, noSpill.spillWriteBytesAfterInput);
  EXPECT_EQ(1, noSpill.windowReadPartitions);
  EXPECT_EQ(0, noSpill.fastPathPartitions);
  EXPECT_EQ(0, noSpill.bufferManager.spillWriteBytes);
  EXPECT_EQ(0, noSpill.bufferManager.spillReadCount);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    windowReadFunctionsExtractChunkByChunkUnderMemoryPressure) {
  constexpr vector_size_t kSize = 12'288;
  auto batches =
      makeWideMultiChunkBatches(vectorMaker_, kSize, 512, 0, 'a', true);
  const auto result = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-functions-chunk-bounded-read",
      96LL << 20,
      batches,
      kSize,
      {
          "lag(d, 1) over (partition by p order by s)",
          "lag(d, 1 IGNORE NULLS) over (partition by p order by s)",
          "first_value(d IGNORE NULLS) over (partition by p order by s "
          "rows between unbounded preceding and current row)",
          "max(d) over (partition by p order by s "
          "rows between 2 preceding and 2 following)",
      },
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "12288"},
          {core::QueryConfig::kMaxOutputBatchRows, "12288"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(64LL << 20)},
      },
      [](const RowVectorPtr& output, vector_size_t outputRows) {
        auto* lag = output->childAt(kResidentAdmissionRowNumChannel)
                        ->asFlatVector<int64_t>();
        auto* lagNonNull = output->childAt(kResidentAdmissionRowNumChannel + 1)
                               ->asFlatVector<int64_t>();
        auto* firstNonNull =
            output->childAt(kResidentAdmissionRowNumChannel + 2)
                ->asFlatVector<int64_t>();
        auto* slidingMax = output->childAt(kResidentAdmissionRowNumChannel + 3)
                               ->asFlatVector<int64_t>();
        for (vector_size_t row = 0; row < output->size(); ++row) {
          const auto expectedRow = outputRows + row;
          if (expectedRow == 0 || (expectedRow - 1) % 4 == 0) {
            EXPECT_TRUE(lag->isNullAt(row));
          } else {
            EXPECT_EQ(expectedRow - 1, lag->valueAt(row));
          }
          if (expectedRow <= 1) {
            EXPECT_TRUE(lagNonNull->isNullAt(row));
          } else {
            const auto prev = ((expectedRow - 1) % 4 == 0) ? (expectedRow - 2)
                                                           : (expectedRow - 1);
            EXPECT_EQ(prev, lagNonNull->valueAt(row));
          }
          if (expectedRow == 0) {
            EXPECT_TRUE(firstNonNull->isNullAt(row));
          } else {
            EXPECT_EQ(1, firstNonNull->valueAt(row));
          }
          int64_t expectedMax = -1;
          for (int64_t cand = std::max<int64_t>(0, expectedRow - 2);
               cand <= std::min<int64_t>(kSize - 1, expectedRow + 2);
               ++cand) {
            if (cand % 4 != 0) {
              expectedMax = std::max(expectedMax, cand);
            }
          }
          EXPECT_EQ(expectedMax, slidingMax->valueAt(row));
        }
      });

  EXPECT_EQ(0, result.spillWriteBytesAfterInput);
  EXPECT_EQ(1, result.windowReadPartitions);
  EXPECT_EQ(0, result.fastPathPartitions);
  EXPECT_GT(result.autoSpill.reclaimedBytes, 0);
  EXPECT_GT(result.bufferManager.spillWriteBytes, 0);
  EXPECT_GT(result.bufferManager.spillReadCount, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    openPartitionAcrossFinalizedResidentAndNewActiveSegment) {
  constexpr vector_size_t kFirstPartRows = 10'240;
  constexpr vector_size_t kTailRows = 256;
  auto inputBatches =
      makeWideMultiChunkBatches(vectorMaker_, kFirstPartRows, 512, 0, 'a');
  auto boundaryBatch =
      makeWideMultiChunkBatch(vectorMaker_, 0, kTailRows, 1, 'A');
  auto continuationBatch =
      makeWideMultiChunkBatch(vectorMaker_, kTailRows, kTailRows, 1, 'A');

  auto allBatches = inputBatches;
  allBatches.push_back(boundaryBatch);
  allBatches.push_back(continuationBatch);
  auto plan =
      PlanBuilder(pool())
          .values(allBatches)
          .streamingWindow({"row_number() over (partition by p order by s)"})
          .planNode();
  auto windowNode = std::dynamic_pointer_cast<const core::WindowNode>(plan);
  ASSERT_NE(nullptr, windowNode);

  AutoSpillTestContext context{"bm-window-open-partition-resident", 96LL << 20};
  auto spillDirectory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(
      plan,
      spillDirectory->path,
      context.rootPool(),
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "1024"},
          {core::QueryConfig::kMaxOutputBatchRows, "1024"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(8LL << 20)},
      });
  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));
  task->testingIncrementThreads();
  driver->state().setThread();
  auto leaveGuard =
      folly::makeGuard([&]() { task->leave(driver->state(), nullptr); });
  ScopedDriverThreadContext scopedCtx{driver->driverCtx()};

  TestWindowInjection windowInjection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, windowNode);
  window.initialize();

  for (const auto& batch : inputBatches) {
    window.addInput(batch);
  }
  window.addInput(boundaryBatch);
  ASSERT_EQ(0, task->bufferManager()->stats().spillWriteBytes);
  ASSERT_FALSE(window.needsInput());

  auto drainPart = [&](int16_t expectedPart, char fill, auto stopFn) {
    vector_size_t rows = 0;
    for (auto attempts = 0; attempts < 64 && !stopFn(); ++attempts) {
      Operator::NonReclaimableSectionGuard guard(&window);
      auto output = window.getOutput();
      if (output == nullptr) {
        continue;
      }
      auto* payloads = output->childAt(1)->asFlatVector<StringView>();
      auto* parts = output->childAt(2)->asFlatVector<int16_t>();
      auto* rowNums = output->childAt(kResidentAdmissionRowNumChannel)
                          ->asFlatVector<int64_t>();
      for (vector_size_t row = 0; row < output->size(); ++row) {
        EXPECT_EQ(expectedPart, parts->valueAt(row));
        EXPECT_EQ(rows + row + 1, rowNums->valueAt(row));
        EXPECT_EQ(
            std::string(
                kResidentAdmissionPayloadBytes, fill + ((rows + row) % 26)),
            payloads->valueAt(row).str());
      }
      rows += output->size();
    }
    return rows;
  };

  ASSERT_EQ(
      kFirstPartRows, drainPart(0, 'a', [&] { return window.needsInput(); }));
  window.addInput(continuationBatch);
  window.noMoreInput();
  ASSERT_EQ(
      2 * kTailRows, drainPart(1, 'A', [&] { return window.isFinished(); }));

  window.recordWindowStats();
  const auto runtimeStats = window.stats(false).runtimeStats;
  EXPECT_EQ(2, runtimeStats.at("bmWindowReadPartitions").sum);
  EXPECT_EQ(0, runtimeStats.at("bmFastPathPartitions").sum);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    heapSealedWideStringsFinalizeResidentAndEvictOnOutputPressure) {
  constexpr vector_size_t kSize = 256;
  constexpr vector_size_t kBatchRows = 16;
  constexpr vector_size_t kPayloadBytes = 1 << 20;
  std::vector<RowVectorPtr> batches;
  for (vector_size_t offset = 0; offset < kSize; offset += kBatchRows) {
    batches.push_back(vectorMaker_.rowVector(
        {"d", "payload", "p", "s"},
        {
            vectorMaker_.flatVector<int64_t>(
                kBatchRows, [offset](auto row) { return offset + row; }),
            vectorMaker_.flatVector<std::string>(
                kBatchRows,
                [offset](auto row) {
                  return std::string(
                      kPayloadBytes, 'a' + ((offset + row) % 26));
                }),
            vectorMaker_.flatVector<int16_t>(
                kBatchRows, [](auto) { return 0; }),
            vectorMaker_.flatVector<int32_t>(
                kBatchRows, [offset](auto row) { return offset + row; }),
        }));
  }

  vector_size_t maxObservedBatchRows = 0;
  const auto result = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-heap-sealed-resident-evict",
      320LL << 20,
      batches,
      kSize,
      {"lag(d, 1) over (partition by p order by s)"},
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "256"},
          {core::QueryConfig::kMaxOutputBatchRows, "256"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(64LL << 20)},
      },
      [&](const RowVectorPtr& output, vector_size_t outputRows) {
        maxObservedBatchRows = std::max(maxObservedBatchRows, output->size());
        auto* payloads = output->childAt(1)->asFlatVector<StringView>();
        auto* lagValues = output->childAt(4)->asFlatVector<int64_t>();
        for (vector_size_t row = 0; row < output->size(); ++row) {
          const auto expectedRow = outputRows + row;
          EXPECT_EQ(
              std::string(kPayloadBytes, 'a' + (expectedRow % 26)),
              payloads->valueAt(row).str());
          if (expectedRow == 0) {
            EXPECT_TRUE(lagValues->isNullAt(row));
          } else {
            EXPECT_EQ(expectedRow - 1, lagValues->valueAt(row));
          }
        }
      });

  EXPECT_LE(maxObservedBatchRows, 64);
  EXPECT_EQ(0, result.spillWriteBytesAfterInput);
  EXPECT_EQ(1, result.windowReadPartitions);
  EXPECT_GT(result.bufferManager.spillWriteBytes, 0);
  EXPECT_GT(result.bufferManager.spillReadCount, 0);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    doubleLagPayloadWithLargePreferredBatchCompletesWithoutOom) {
  constexpr vector_size_t kSize = 12'288;
  auto batches = makeWideMultiChunkBatches(vectorMaker_, kSize, 512, 0, 'a');
  std::vector<vector_size_t> batchSizes;
  const auto result = runSinglePartitionResidentAdmissionTest(
      pool(),
      "bm-window-double-lag-payload",
      160LL << 20,
      batches,
      kSize,
      {
          "lag(payload, 1) over (partition by p order by s)",
          "lag(payload, 2) over (partition by p order by s)",
      },
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "12288"},
          {core::QueryConfig::kMaxOutputBatchRows, "12288"},
          {core::QueryConfig::kPreferredOutputBatchBytes,
           std::to_string(64LL << 20)},
      },
      [&](const RowVectorPtr& output, vector_size_t outputRows) {
        batchSizes.push_back(output->size());
        auto* payloads = output->childAt(1)->asFlatVector<StringView>();
        auto* lag1 = output->childAt(kResidentAdmissionRowNumChannel)
                         ->asFlatVector<StringView>();
        auto* lag2 = output->childAt(kResidentAdmissionRowNumChannel + 1)
                         ->asFlatVector<StringView>();
        for (vector_size_t row = 0; row < output->size(); ++row) {
          const auto expectedRow = outputRows + row;
          EXPECT_EQ(
              std::string(
                  kResidentAdmissionPayloadBytes, 'a' + (expectedRow % 26)),
              payloads->valueAt(row).str());
          for (auto [lagVec, delta] :
               {std::pair{lag1, 1}, std::pair{lag2, 2}}) {
            if (expectedRow < delta) {
              EXPECT_TRUE(lagVec->isNullAt(row));
            } else {
              EXPECT_EQ(
                  std::string(
                      kResidentAdmissionPayloadBytes,
                      'a' + ((expectedRow - delta) % 26)),
                  lagVec->valueAt(row).str());
            }
          }
        }
      });

  ASSERT_GE(batchSizes.size(), 2);
  EXPECT_EQ(64, batchSizes[0]);
  EXPECT_GT(batchSizes[1], 64);
  EXPECT_EQ(0, result.spillWriteBytesAfterInput);
  EXPECT_EQ(0, result.bufferManager.spillWriteBytes);
  EXPECT_EQ(1, result.fastPathPartitions);
}

TEST_F(
    BmStreamingWindowBuildDiskIoTest,
    windowOutputReclaimDoesNotSpillOtherBmLeaf) {
  constexpr vector_size_t kRows = 512;
  auto data = makeRowVector(
      {"id", "payload"},
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           kRows, [](auto row) { return std::string(64, 'a' + row % 26); })});
  auto node = std::dynamic_pointer_cast<const core::WindowNode>(
      PlanBuilder(pool())
          .values({data})
          .streamingWindow({"row_number() over (order by id) as rank"})
          .planNode());
  ASSERT_NE(nullptr, node);

  auto root = memory::memoryManager()->addRootPool(
      "bm-window-output-reclaim-isolation",
      memory::kMaxMemory,
      memory::MemoryReclaimer::create());
  auto directory = TempDirectoryPath::create();
  auto task = makeDirectWindowTask(
      node,
      directory->path,
      root,
      {
          {core::QueryConfig::kPreferredOutputBatchRows, "16"},
          {core::QueryConfig::kMaxOutputBatchRows, "16"},
      });
  auto otherLeaf = task->bufferManager()->addOperatorPool("bm.other.operator");
  std::shared_ptr<memory::bm::BlockHandle> otherBlock1;
  std::shared_ptr<memory::bm::BlockHandle> otherBlock2;
  {
    auto h1 = task->bufferManager()->Allocate(
        4ULL << 20, memory::bm::MemoryTag::kWindow, otherLeaf);
    auto h2 = task->bufferManager()->Allocate(
        4ULL << 20, memory::bm::MemoryTag::kWindow, otherLeaf);
    otherBlock1 = h1.block();
    otherBlock2 = h2.block();
  }
  const auto otherReservedBefore = otherLeaf->reservedBytes();
  const auto spillWritesBefore = task->bufferManager()->stats().spillWriteCount;

  auto driverCtx = std::make_unique<DriverCtx>(task, 0, 0, 0, 0);
  auto* driverCtxRaw = driverCtx.get();
  auto driver = Driver::testingCreate(std::move(driverCtx));
  TestWindowInjection injection(WindowBuildType::kBmStreamingWindowBuild);
  Window window(0, driverCtxRaw, node);
  window.initialize();
  window.addInput(data);
  window.noMoreInput();
  {
    Operator::NonReclaimableSectionGuard guard(&window);
    auto firstOutput = window.getOutput();
    ASSERT_NE(nullptr, firstOutput);
    EXPECT_EQ(16, firstOutput->size());
  }

  task->requestPause().wait();
  auto resumeGuard = folly::makeGuard([&]() { Task::resume(task); });
  memory::MemoryReclaimer::Stats stats;
  uint64_t reclaimed = 0;
  {
    memory::ScopedMemoryArbitrationContext arbitrationContext{window.pool()};
    reclaimed = window.pool()->reclaim(1, 10'000, stats);
  }
  resumeGuard.dismiss();
  Task::resume(task);

  EXPECT_EQ(0, reclaimed);
  EXPECT_EQ(spillWritesBefore, task->bufferManager()->stats().spillWriteCount);
  EXPECT_FALSE(task->bufferManager()->IsSpilled(otherBlock1));
  EXPECT_FALSE(task->bufferManager()->IsSpilled(otherBlock2));
  EXPECT_EQ(otherReservedBefore, otherLeaf->reservedBytes());
}

} // namespace
} // namespace bytedance::bolt::exec
