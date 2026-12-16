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

#include "bolt/exec/bm/BmWindowPartition.h"
#include "bolt/exec/bm/tests/BmRowContainerTestBase.h"

#include "bolt/common/memory/sparksql/ExecutionMemoryPool.h"
#include "bolt/common/memory/sparksql/NativeMemoryManagerFactory.h"
#include "bolt/exec/Driver.h"
#include "bolt/exec/Task.h"

#include <folly/ScopeGuard.h>
#include <limits>

namespace bytedance::bolt::exec::bm {
namespace {

using memory::sparksql::ExecutionMemoryPool;
constexpr int64_t kMiB = int64_t{1} << 20;
constexpr int64_t kTask = 101;

class TaskListener final : public memory::sparksql::AllocationListener {
 public:
  explicit TaskListener(ExecutionMemoryPool& tasks) : tasks_(tasks) {}

  int64_t allocationChanged(int64_t bytes) override {
    return bytes > 0 ? tasks_.acquireMemory(bytes, kTask)
                     : -tasks_.releaseMemory(-bytes, kTask);
  }

  int64_t getUsedBytes() override {
    return tasks_.getMemoryUsageForTask(kTask);
  }

 private:
  ExecutionMemoryPool& tasks_;
};

class BmBulkReadAdmissionTest : public BmRowContainerDiskIoTest {
 protected:
  void useTaskPool(int64_t baseBytes) {
    bufferManager_.reset();
    root_.reset();
    memory::sparksql::DynamicMemoryQuotaManagerOption option{};
    option.enable = true;
    option.quotaTriggerRatio = 0;
    option.rssMinRatio = 1000000;
    option.rssMaxRatio = 0;
    option.extendMinRatio = 6;
    option.extendMaxRatio = 6;
    option.extendScaleRatio = 1;
    option.sampleRatio = 1;
    option.sampleSize = std::numeric_limits<int64_t>::max();
    option.changeThresholdRatio = 0;
    option.logPrintFreq = 0;
    if (!ExecutionMemoryPool::inited()) {
      ExecutionMemoryPool::init(true, baseBytes, 1, option, 10000);
    } else {
      ExecutionMemoryPool::testingResetPoolSize(baseBytes);
    }
    tasks_ = ExecutionMemoryPool::instance();
    listener_ = std::make_shared<TaskListener>(*tasks_);
    registration_ =
        std::make_unique<memory::sparksql::ArbitratorFactoryRegister>(
            listener_);
    memory::MemoryManager::Options options;
    options.useMemoryPoolForGluten = true;
    options.arbitratorKind = registration_->getKind();
    manager_ = std::make_unique<memory::MemoryManager>(options);
    root_ = manager_->addRootPool(
        "bulk-read-admission",
        memory::kMaxMemory,
        memory::MemoryReclaimer::create());
    windowPool_ = root_->addLeafChild("window");
    probe_ = root_->addLeafChild("probe");
    resetBufferManagerCompression(memory::bm::compress::CompressionKind::kNone);
  }

  std::shared_ptr<Task> makeTask() {
    core::PlanFragment fragment;
    fragment.planNode = std::make_shared<core::ValuesNode>(
        "values", std::vector<RowVectorPtr>{makeInput()});
    auto queryCtx = core::QueryCtx::create();
    queryCtx->testingOverrideMemoryPool(root_);
    return Task::create(
        "Gluten_Stage_0_TID_101_ATTEMPT_0_VTID_0",
        std::move(fragment),
        0,
        std::move(queryCtx),
        Task::ExecutionMode::kParallel);
  }

  void TearDown() override {
    bufferManager_.reset();
    probe_.reset();
    windowPool_.reset();
    root_.reset();
    manager_.reset();
    registration_.reset();
    listener_.reset();
    if (tasks_) {
      tasks_->releaseAllMemoryForTask(kTask);
    }
  }

  std::shared_ptr<ExecutionMemoryPool> tasks_;
  memory::sparksql::AllocationListenerPtr listener_;
  std::unique_ptr<memory::sparksql::ArbitratorFactoryRegister> registration_;
  std::unique_ptr<memory::MemoryManager> manager_;
  std::shared_ptr<memory::MemoryPool> windowPool_;
  std::shared_ptr<memory::MemoryPool> probe_;
};

TEST_F(BmBulkReadAdmissionTest, ProbeCannotBorrowAdditionalQuota) {
  useTaskPool(4 * kMiB);
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting,
      4 * kMiB,
      4 * kMiB);
  storeAll(container, makeInput());
  const auto segment = container.spillActiveSegment();
  auto task = makeTask();
  DriverCtx driverCtx(task, 0, 0, 0, 0);
  ScopedDriverThreadContext driverContext(&driverCtx);
  ASSERT_FALSE(container.canBulkRead({&segment, 1}));
  EXPECT_EQ(tasks_->configuredPoolSize(), tasks_->poolSize());
  // The scoped guard is gone after canBulkRead returns. An unguarded probe
  // can borrow quota even while the same Driver context is still active.
  EXPECT_TRUE(bufferManager_->MaybeReserve(8 * kMiB));
  bufferManager_->ReleaseUnusedReservation();
  EXPECT_GT(tasks_->poolSize(), tasks_->configuredPoolSize());
}

TEST_F(BmBulkReadAdmissionTest, UnguardedAdmissionPreservesBorrowing) {
  useTaskPool(4 * kMiB);
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting);
  storeAll(container, makeInput());
  const auto segment = container.spillActiveSegment();
  EXPECT_TRUE(container.canBulkRead({&segment, 1}));
  EXPECT_GT(tasks_->poolSize(), tasks_->configuredPoolSize());
}

TEST_F(BmBulkReadAdmissionTest, GuardCanReusePreviouslyBorrowedCapacity) {
  useTaskPool(4 * kMiB);
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting,
      4 * kMiB,
      4 * kMiB);
  storeAll(container, makeInput());
  const auto segment = container.spillActiveSegment();
  ASSERT_TRUE(probe_->maybeReserve(16 * kMiB));
  probe_->release();
  // Like HashBuild, the guard does not revoke historical root capacity.
  auto task = makeTask();
  DriverCtx driverCtx(task, 0, 0, 0, 0);
  ScopedDriverThreadContext driverContext(&driverCtx);
  EXPECT_TRUE(container.canBulkRead({&segment, 1}));
}

TEST_F(BmBulkReadAdmissionTest, LargePartitionSelectsWindowReadBeforeBulkPin) {
  useTaskPool(32 * kMiB);
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting,
      64 * kMiB,
      4 * kMiB);
  auto input = makeInput();
  storeAll(container, input);
  const auto segment = container.spillActiveSegment();
  window::BmWindowPartitionDescriptor descriptor;
  descriptor.numRows = input->size();
  descriptor.ranges.push_back(
      {segment, 0, static_cast<RowNumber>(input->size())});
  descriptor.hasSpilledRows = true;
  auto stats = std::make_shared<window::BmWindowAccessStats>();
  window::BmWindowPartition partition(
      &container,
      windowPool_.get(),
      {BIGINT(), VARCHAR()},
      std::move(descriptor),
      {0, 1},
      {},
      stats);
  auto values = BaseVector::create(VARCHAR(), 0, pool());
  auto task = makeTask();
  DriverCtx driverCtx(task, 0, 0, 0, 0);
  ScopedDriverThreadContext driverContext(&driverCtx);
  partition.extractColumn(1, 0, input->size(), 0, values);
  bytedance::bolt::test::assertEqualVectors(input->childAt(1), values);
  EXPECT_EQ(1, stats->windowReadPartitions);
  EXPECT_EQ(0, stats->fastPathPartitions);
}

TEST_F(BmBulkReadAdmissionTest, FastPathAvoidsReserveWhenRootHasFreeCapacity) {
  useTaskPool(64 * kMiB);
  auto allocPool = bufferManager_->addOperatorPool("bm.admission.fastpath");
  // Pre-warm root capacity so steady-state root->freeBytes() covers the probe.
  ASSERT_TRUE(probe_->maybeReserve(48 * kMiB));
  probe_->release();

  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting,
      128,
      128,
      allocPool);
  // Multiple live chunks so canKeepActiveSegmentResident() runs the admission
  // probe rather than returning early on liveChunks <= 1.
  storeAll(container, makeInput());
  storeAll(container, makeInput());

  auto task = makeTask();
  DriverCtx driverCtx(task, 0, 0, 0, 0);
  ScopedDriverThreadContext driverContext(&driverCtx);
  ASSERT_GE(root_->freeBytes(), 16 * kMiB);

  // MemoryPoolForGluten::maybeReserve() does not increment numReserves, so
  // numReleases (from the matching release() call) tracks slow-path probes.
  const auto releasesBeforeResident = allocPool->stats().numReleases;
  EXPECT_TRUE(container.canKeepActiveSegmentResident());
  EXPECT_EQ(releasesBeforeResident, allocPool->stats().numReleases);

  // Control on the same container: shrink root free capacity below 8 MiB and
  // confirm the same active segment reaches the slow probe (proving liveChunks
  // > 1 held during the fast-path check above).
  const auto freeBeforePressure = root_->freeBytes();
  ASSERT_GT(freeBeforePressure, 4 * kMiB);
  const auto pressureBytes = freeBeforePressure - 4 * kMiB;
  void* pressure = probe_->allocate(pressureBytes);
  auto releasePressure =
      folly::makeGuard([&]() { probe_->free(pressure, pressureBytes); });
  ASSERT_LT(root_->freeBytes(), 8 * kMiB);
  EXPECT_TRUE(container.canKeepActiveSegmentResident());
  EXPECT_GT(allocPool->stats().numReleases, releasesBeforeResident);

  // Free pressure so root has ample headroom again and verify canBulkRead()
  // takes the fast path too.
  releasePressure.dismiss();
  probe_->free(pressure, pressureBytes);
  ASSERT_GE(root_->freeBytes(), 16 * kMiB);
  const auto segment = container.spillActiveSegment();
  const auto releasesBeforeBulk = allocPool->stats().numReleases;
  EXPECT_TRUE(container.canBulkRead({&segment, 1}));
  EXPECT_EQ(releasesBeforeBulk, allocPool->stats().numReleases);
}

TEST_F(
    BmBulkReadAdmissionTest,
    ActiveSegmentSlowPathBlocksBorrowingWhenRootFreeCapacityIsInsufficient) {
  useTaskPool(4 * kMiB);
  auto allocPool = bufferManager_->addOperatorPool("bm.admission.slowpath");
  BmRowContainer container(
      {BIGINT(), VARCHAR()},
      {false, false},
      0,
      bufferManager_,
      memory::bm::MemoryTag::kTesting,
      128,
      128,
      allocPool);
  storeAll(container, makeInput());
  storeAll(container, makeInput());

  auto task = makeTask();
  DriverCtx driverCtx(task, 0, 0, 0, 0);
  ScopedDriverThreadContext driverContext(&driverCtx);
  ASSERT_LT(root_->freeBytes(), 8 * kMiB);

  const auto releasesBefore = allocPool->stats().numReleases;
  EXPECT_FALSE(container.canKeepActiveSegmentResident());
  EXPECT_GT(allocPool->stats().numReleases, releasesBefore);
  EXPECT_EQ(tasks_->configuredPoolSize(), tasks_->poolSize());
}

} // namespace
} // namespace bytedance::bolt::exec::bm
