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

#include "bolt/exec/HashJoinBridge.h"

#include <folly/ScopeGuard.h>

#include "bolt/common/time/Timer.h"

namespace bytedance::bolt::exec {
void HashJoinBridge::start() {
  std::lock_guard<std::mutex> l(mutex_);
  started_ = true;

  // In morsel-driven mode, then it is possible that no builder exists when
  // hashbridge is started when the task is initiated.
  if (!isMorselDriven_) {
    BOLT_CHECK_GT(numBuilders_, 0);
  }
}

void HashJoinBridge::addBuilder() {
  std::lock_guard<std::mutex> l(mutex_);

  // In morsel-driven mode, then it is possible to add more builders after the
  // hashbridge is started when the task is initiated.
  if (!isMorselDriven_) {
    BOLT_CHECK(!started_);
  }
  ++numBuilders_;
}

void HashJoinBridge::addProber() {
  std::lock_guard<std::mutex> l(mutex_);
  numProbers_ = numProbers_.value_or(0) + 1;
}

bool HashJoinBridge::probeArrived(
    uint32_t driverId,
    ContinueFuture* future,
    bool& noInput,
    bool& hasNullKeys) {
  std::lock_guard<std::mutex> l(mutex_);
  BOLT_CHECK(!cancelled_, "Probe barrier after join is aborted");
  arrivedProbers_.insert(driverId);
  probeHasInput_ |= !noInput;
  probeHasNullKeys_ |= hasNullKeys;
  if (arrivedProbers_.size() == numProbers_.value()) {
    lastProber_ = driverId;
    noInput = !probeHasInput_;
    hasNullKeys = probeHasNullKeys_;
    return true;
  }
  if (future != nullptr) {
    // Build and probe waiters are both resumed when the last prober finishes
    // the round (or when the task cancels the bridge).
    promises_.emplace_back("HashJoinBridge::probeArrived");
    *future = promises_.back().getSemiFuture();
  }
  return false;
}

void HashJoinBridge::probeClosed(uint32_t driverId, bool leftInputUnread) {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (leftInputUnread) {
      probeFinishedEarly_.store(true, std::memory_order_relaxed);
    }
    arrivedProbers_.erase(driverId);
    if (--*numProbers_ == 0) {
      // Once any builder has taken a shard, all builders must finish the
      // current restore barrier. An unclaimed restore can be discarded.
      if (restoringSpillPartitionId_ &&
          restoringSpillShards_.size() == numBuilders_) {
        restoringSpillShards_.clear();
        restoringSpillPartitionId_.reset();
      }
      buildResult_.reset();
      tableSpillFunc_ = nullptr;
      recordBridgeSpill_ = nullptr;
      spillPartitionSets_.clear();
    } else if (
        !cancelled_ && buildResult_ &&
        (lastProber_ == driverId ||
         (!lastProber_ && arrivedProbers_.size() == *numProbers_))) {
      probeFinishedLocked();
    } else {
      return;
    }
    promises = std::move(promises_);
  }
  notify(std::move(promises));
}

bool HashJoinBridge::setHashTable(
    std::shared_ptr<BaseHashTable> table,
    SpillPartitionSet spillPartitionSet,
    bool hasNullKeys,
    SpillOffsetToBitsSet offsetToJoinBits,
    HashJoinTableSpillFunc tableSpillFunc,
    std::function<void(const common::SpillStats&)> recordBridgeSpill) {
  BOLT_CHECK_NOT_NULL(table, "setHashTable called with null table");

  auto spillPartitionIdSet = toSpillPartitionIdSet(spillPartitionSet);

  bool waitForProbe;
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    BOLT_CHECK(started_);
    BOLT_CHECK(!buildResult_.has_value());
    BOLT_CHECK(restoringSpillShards_.empty());
    if (numProbers_ == 0) {
      restoringSpillPartitionId_.reset();
      return false;
    }

    if (restoringSpillPartitionId_.has_value()) {
      for (const auto& id : spillPartitionIdSet) {
        BOLT_DCHECK_LT(
            restoringSpillPartitionId_->partitionBitOffset(),
            id.partitionBitOffset());
      }
    }

    for (auto& partitionEntry : spillPartitionSet) {
      const auto id = partitionEntry.first;
      BOLT_CHECK_EQ(spillPartitionSets_.count(id), 0);
      spillPartitionSets_.emplace(id, std::move(partitionEntry.second));
    }
    buildResult_ = HashBuildResult(
        std::move(table),
        std::move(restoringSpillPartitionId_),
        std::move(spillPartitionIdSet),
        hasNullKeys,
        offsetToJoinBits);
    restoringSpillPartitionId_.reset();

    tableSpillFunc_ = std::move(tableSpillFunc);
    recordBridgeSpill_ = std::move(recordBridgeSpill);
    waitForProbe = tableSpillFunc_ || !spillPartitionSets_.empty();
    promises = std::move(promises_);
  }
  notify(std::move(promises));
  return waitForProbe;
}

bool HashJoinBridge::canSpillHashTable() {
  std::lock_guard<std::mutex> l(mutex_);
  return static_cast<bool>(tableSpillFunc_);
}

void HashJoinBridge::reclaim() {
  std::shared_ptr<BaseHashTable> table;
  HashJoinTableSpillFunc spill;
  std::function<void(const common::SpillStats&)> recordStats;
  {
    std::lock_guard<std::mutex> l(mutex_);
    if (cancelled_ || probeStarted_ || reclaiming_ || !tableSpillFunc_ ||
        !buildResult_ || !buildResult_->table ||
        !buildResult_->offsetToJoinBits ||
        buildResult_->table->numDistinct() == 0) {
      return;
    }
    table = buildResult_->table;
    spill = tableSpillFunc_;
    reclaiming_ = true;
  }

  auto finish = folly::makeGuard([&] {
    std::vector<ContinuePromise> promises;
    {
      std::lock_guard<std::mutex> l(mutex_);
      reclaiming_ = false;
      if (probeStarted_) {
        // A probe requested the table during I/O. Build waiters sharing the
        // same queue will check for a restore partition before continuing.
        promises = std::move(promises_);
      }
    }
    notify(std::move(promises));
  });
  auto result = spill(table);
  {
    std::lock_guard<std::mutex> l(mutex_);
    BOLT_CHECK(!cancelled_, "Hash join spill cancelled");
    if (!buildResult_ || buildResult_->table != table) {
      return;
    }
    appendSpilledHashTablePartitionsLocked(
        std::move(result.partitions), result.hashBits);
    table->clear(true);
    for (auto* rows : table->allRows()) {
      rows->pool()->release();
    }
    tableSpillFunc_ = nullptr;
    recordStats = std::move(recordBridgeSpill_);
  }
  if (recordStats) {
    recordStats(result.stats);
  }
}

HashJoinTableSpillResult HashJoinBridge::spillHashTable(
    const std::shared_ptr<BaseHashTable>& table) {
  HashJoinTableSpillFunc spill;
  std::function<void(const common::SpillStats&)> recordStats;
  {
    std::lock_guard<std::mutex> l(mutex_);
    BOLT_CHECK(!cancelled_, "Hash join spill cancelled");
    BOLT_CHECK(tableSpillFunc_);
    probeStarted_ = true;
    spill = tableSpillFunc_;
  }
  // I/O must not hold the lock needed by cancellation. The callback owns its
  // configuration and returns the partition layout by value.
  auto result = spill(table);
  {
    std::lock_guard<std::mutex> l(mutex_);
    BOLT_CHECK(!cancelled_, "Hash join spill cancelled");
    recordStats = std::move(recordBridgeSpill_);
  }
  if (recordStats) {
    recordStats(result.stats);
  }
  return result;
}

void HashJoinBridge::appendSpilledHashTablePartitions(
    SpillPartitionSet spillPartitionSet,
    HashBitRange hashBits) {
  std::lock_guard<std::mutex> l(mutex_);
  appendSpilledHashTablePartitionsLocked(
      std::move(spillPartitionSet), hashBits);
}

void HashJoinBridge::appendSpilledHashTablePartitionsLocked(
    SpillPartitionSet spillPartitionSet,
    HashBitRange hashBits) {
  auto spillPartitionIds = toSpillPartitionIdSet(spillPartitionSet);
  for (const auto& id : spillPartitionIds) {
    BOLT_CHECK_EQ(id.partitionBitOffset(), hashBits.begin());
  }
  spillPartitionSets_.merge(spillPartitionSet);
  buildResult_->spillPartitionIds = std::move(spillPartitionIds);
}

void HashJoinBridge::setAntiJoinHasNullKeys() {
  std::vector<ContinuePromise> promises;
  SpillPartitionSet spillPartitions;
  {
    std::lock_guard<std::mutex> l(mutex_);
    BOLT_CHECK(started_);
    BOLT_CHECK(!buildResult_.has_value());
    BOLT_CHECK(restoringSpillShards_.empty());

    if (numProbers_ == 0) {
      restoringSpillPartitionId_.reset();
      return;
    }
    buildResult_ = HashBuildResult{};
    restoringSpillPartitionId_.reset();
    spillPartitions.swap(spillPartitionSets_);
    promises = std::move(promises_);
  }
  notify(std::move(promises));
}

std::optional<HashJoinBridge::HashBuildResult> HashJoinBridge::tableOrFuture(
    ContinueFuture* future) {
  std::lock_guard<std::mutex> l(mutex_);
  BOLT_CHECK(started_);
  BOLT_CHECK(!cancelled_, "Getting hash table after join is aborted");
  BOLT_CHECK(
      !buildResult_.has_value() ||
      (!restoringSpillPartitionId_.has_value() &&
       restoringSpillShards_.empty()));

  probeStarted_ = true;
  if (buildResult_.has_value() && !reclaiming_) {
    return buildResult_.value();
  }
  promises_.emplace_back("HashJoinBridge::tableOrFuture");
  *future = promises_.back().getSemiFuture();
  return std::nullopt;
}

bool HashJoinBridge::probeFinished() {
  std::vector<ContinuePromise> promises;
  bool hasSpillInput;
  {
    std::lock_guard<std::mutex> l(mutex_);
    hasSpillInput = probeFinishedLocked();
    promises = std::move(promises_);
  }
  notify(std::move(promises));
  return hasSpillInput;
}

bool HashJoinBridge::probeFinishedLocked() {
  arrivedProbers_.clear();
  lastProber_.reset();
  BOLT_CHECK(started_);
  BOLT_CHECK(buildResult_.has_value());
  BOLT_CHECK(
      !restoringSpillPartitionId_.has_value() && restoringSpillShards_.empty());
  BOLT_CHECK_GT(numBuilders_, 0);

  // NOTE: we are clearing the hash table as it has been fully processed and
  // not needed anymore. We'll wait for the HashBuild operator to build a new
  // table from the next spill partition now.
  buildResult_.reset();
  tableSpillFunc_ = nullptr;
  recordBridgeSpill_ = nullptr;
  probeStarted_ = false;

  if (!spillPartitionSets_.empty()) {
    restoringSpillPartitionId_ = spillPartitionSets_.begin()->first;
    restoringSpillShards_ =
        spillPartitionSets_.begin()->second->split(numBuilders_);
    BOLT_CHECK_EQ(restoringSpillShards_.size(), numBuilders_);
    spillPartitionSets_.erase(spillPartitionSets_.begin());
    return true;
  }
  return false;
}

std::optional<HashJoinBridge::SpillInput> HashJoinBridge::spillInputOrFuture(
    ContinueFuture* future) {
  std::lock_guard<std::mutex> l(mutex_);
  BOLT_CHECK(started_);
  BOLT_CHECK(!cancelled_, "Getting spill input after join is aborted");
  BOLT_DCHECK(
      !restoringSpillPartitionId_.has_value() || !buildResult_.has_value());

  if (!restoringSpillPartitionId_.has_value()) {
    if (spillPartitionSets_.empty() && !tableSpillFunc_) {
      return HashJoinBridge::SpillInput{};
    } else {
      promises_.emplace_back("HashJoinBridge::spillInputOrFuture");
      *future = promises_.back().getSemiFuture();
      return std::nullopt;
    }
  }
  BOLT_CHECK(!restoringSpillShards_.empty());
  auto spillShard = std::move(restoringSpillShards_.back());
  restoringSpillShards_.pop_back();
  return SpillInput(std::move(spillShard));
}

bool isLeftNullAwareJoinWithFilter(
    const std::shared_ptr<const core::HashJoinNode>& joinNode) {
  return (joinNode->isAntiJoin() || joinNode->isLeftSemiProjectJoin() ||
          joinNode->isLeftSemiFilterJoin()) &&
      joinNode->isNullAware() && (joinNode->filter() != nullptr);
}

bool canDropDuplicates(
    const std::shared_ptr<const core::HashJoinNode>& joinNode) {
  // Left semi and anti join with no extra filter only needs to know whether
  // there is a match. Hence, no need to store entries with duplicate keys.
  return !joinNode->filter() &&
      (joinNode->isLeftSemiFilterJoin() || joinNode->isLeftSemiProjectJoin() ||
       joinNode->isAntiJoin());
}

uint64_t HashJoinMemoryReclaimer::reclaim(
    memory::MemoryPool* pool,
    uint64_t targetBytes,
    uint64_t maxWaitMs,
    memory::MemoryReclaimer::Stats& stats) {
  const auto reservedBefore = pool->reservedBytes();
  const auto previousStatsBytes = stats.reclaimedBytes;
  bool reclaimedFromBuild{false};
  bool reclaimedFromProbe{false};
  pool->visitChildren([&](memory::MemoryPool* child) {
    BOLT_CHECK_EQ(child->kind(), memory::MemoryPool::Kind::kLeaf);
    if (!child->reclaimableBytes().has_value()) {
      return true;
    }
    // A single operator performs reclaim for all peers on its side.
    if (!reclaimedFromBuild && isHashBuildMemoryPool(*child)) {
      reclaimedFromBuild = true;
      child->reclaim(targetBytes, maxWaitMs, stats);
    } else if (!reclaimedFromProbe && isHashProbeMemoryPool(*child)) {
      reclaimedFromProbe = true;
      child->reclaim(targetBytes, maxWaitMs, stats);
    }
    return !reclaimedFromBuild || !reclaimedFromProbe;
  });

  if (pool->reservedBytes() >= reservedBefore) {
    if (auto joinBridge = joinBridge_.lock()) {
      MicrosecondTimer timer(&stats.reclaimExecTimeUs);
      joinBridge->reclaim();
    }
  }
  // Probe and bridge reclaim can release reservations on multiple build pools.
  const auto reservedAfter = pool->reservedBytes();
  const auto reclaimedBytes =
      reservedBefore > reservedAfter ? reservedBefore - reservedAfter : 0;
  stats.reclaimedBytes = previousStatsBytes + reclaimedBytes;
  return reclaimedBytes;
}

bool isHashBuildMemoryPool(const memory::MemoryPool& pool) {
  return folly::StringPiece(pool.name()).endsWith("HashBuild");
}

bool isHashProbeMemoryPool(const memory::MemoryPool& pool) {
  return folly::StringPiece(pool.name()).endsWith("HashProbe");
}
} // namespace bytedance::bolt::exec
