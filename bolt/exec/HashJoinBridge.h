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

#pragma once

#include <atomic>
#include <functional>
#include <unordered_set>
#include <utility>

#include "bolt/exec/HashTable.h"
#include "bolt/exec/JoinBridge.h"
#include "bolt/exec/MemoryReclaimer.h"
#include "bolt/exec/Spill.h"
namespace bytedance::bolt::exec {

struct HashJoinTableSpillResult {
  SpillPartitionSet partitions;
  HashBitRange hashBits;
  common::SpillStats stats;
};
using HashJoinTableSpillFunc = std::function<HashJoinTableSpillResult(
    const std::shared_ptr<BaseHashTable>&)>;

/// Hands over a hash table from a multi-threaded build pipeline to a
/// multi-threaded probe pipeline. This is owned by shared_ptr by all the build
/// and probe Operator instances concerned. Corresponds to the Presto concept of
/// the same name.
class HashJoinBridge : public JoinBridge {
 public:
  HashJoinBridge(bool isMorselDriven = false) : JoinBridge(isMorselDriven){};
  void start() override;

  /// Invoked by HashBuild operator ctor to add to this bridge by incrementing
  /// 'numBuilders_'. The latter is used to split the spill partition data among
  /// HashBuild operators to parallelize the restoring operation.
  void addBuilder();

  /// Fixed-cohort probes register before execution and retire on close. Only
  /// surviving probes participate in subsequent spill rounds.
  void addProber();

  /// Returns true for the last live prober in this round, updating its input
  /// and null-key flags with observations from all probers and prior rounds.
  /// Earlier arrivals can wait on 'future' for the round to finish.
  bool probeArrived(
      uint32_t driverId,
      ContinueFuture* future,
      bool& noInput,
      bool& hasNullKeys);

  /// Retires this prober from the current and all subsequent rounds.
  void probeClosed(uint32_t driverId, bool leftInputUnread);
  bool probeFinishedEarly() const {
    return probeFinishedEarly_.load(std::memory_order_relaxed);
  }

  /// 'spillPartitionSet' contains the spilled partitions while building
  /// 'table'. Returns true if builders should wait for the probe side because
  /// there are spilled partitions or 'tableSpillFunc' can spill the table.
  /// 'recordBridgeSpill' records a pre-probe spill on the publishing builder.
  bool setHashTable(
      std::shared_ptr<BaseHashTable> table,
      SpillPartitionSet spillPartitionSet,
      bool hasNullKeys,
      SpillOffsetToBitsSet offsetToJoinBits = nullptr,
      HashJoinTableSpillFunc tableSpillFunc = {},
      std::function<void(const common::SpillStats&)> recordBridgeSpill = {});

  /// Spills a published table before the first probe request of this round.
  void reclaim();

  /// Returns whether the published table can be spilled and its builders will
  /// wait for probe to finish.
  bool canSpillHashTable();

  /// Spills the current table on behalf of the paused probe operators.
  HashJoinTableSpillResult spillHashTable(
      const std::shared_ptr<BaseHashTable>& table);

  /// Registers the table partitions spilled during probing for later restore.
  void appendSpilledHashTablePartitions(
      SpillPartitionSet spillPartitionSet,
      HashBitRange hashBits);

  void setAntiJoinHasNullKeys();

  /// Represents the result of HashBuild operators: a hash table, an optional
  /// restored spill partition id associated with the table, and the spilled
  /// partitions while building the table if not empty. In case of an anti join,
  /// a build side entry with a null in a join key makes the join return
  /// nothing. In this case, HashBuild operators finishes early without
  /// processing all the input and without finishing building the hash table.
  struct HashBuildResult {
    HashBuildResult(
        std::shared_ptr<BaseHashTable> _table,
        std::optional<SpillPartitionId> _restoredPartitionId,
        SpillPartitionIdSet _spillPartitionIds,
        bool _hasNullKeys,
        SpillOffsetToBitsSet _offsetToJoinBits)
        : hasNullKeys(_hasNullKeys),
          table(std::move(_table)),
          restoredPartitionId(std::move(_restoredPartitionId)),
          spillPartitionIds(std::move(_spillPartitionIds)),
          offsetToJoinBits(_offsetToJoinBits) {}

    HashBuildResult() : hasNullKeys(true) {}

    bool hasNullKeys;
    std::shared_ptr<BaseHashTable> table;
    std::optional<SpillPartitionId> restoredPartitionId;
    SpillPartitionIdSet spillPartitionIds;
    SpillOffsetToBitsSet offsetToJoinBits{nullptr};
  };

  /// Invoked by HashProbe operator to get the table to probe which is built by
  /// HashBuild operators. If HashProbe operator calls this early, 'future' will
  /// be set to wait asynchronously, otherwise the built table along with
  /// optional spilling related information will be returned in HashBuildResult.
  std::optional<HashBuildResult> tableOrFuture(
      ContinueFuture* FOLLY_NONNULL future);

  /// Invoked by HashProbe operator after finishes probing the built table to
  /// set one of the previously spilled partition to restore. The HashBuild
  /// operators will then build the next hash table from the selected spilled
  /// one. The function returns true if there is spill data to be restored by
  /// HashBuild operators next.
  bool probeFinished();

  /// Contains the spill input for one HashBuild operator: a shard of previously
  /// spilled partition data. 'spillPartition' is null if there is no more spill
  /// data to restore.
  struct SpillInput {
    explicit SpillInput(
        std::unique_ptr<SpillPartition> spillPartition = nullptr)
        : spillPartition(std::move(spillPartition)) {}

    std::unique_ptr<SpillPartition> spillPartition;
  };

  /// Invoked by HashBuild operator to get one of previously spilled partition
  /// shard to restore. The spilled partition to restore is set by HashProbe
  /// operator after finishes probing on the previously built hash table.
  /// If HashBuild operator calls this early, 'future' will be set to wait
  /// asynchronously. If there is no more spill data to restore, then
  /// 'spillPartition' will be set to null in the returned SpillInput.
  std::optional<SpillInput> spillInputOrFuture(
      ContinueFuture* FOLLY_NONNULL future);

  uint32_t numBuilders() const {
    return numBuilders_;
  }

  void resetHashTable() {
    std::lock_guard<std::mutex> l(mutex_);
    if (buildResult_.has_value()) {
      buildResult_->table.reset();
    }
  }

 private:
  bool probeFinishedLocked();
  void appendSpilledHashTablePartitionsLocked(
      SpillPartitionSet spillPartitionSet,
      HashBitRange hashBits);

  uint32_t numBuilders_{0};
  // Disengaged for grouped/morsel execution, which uses the task barrier.
  std::optional<uint32_t> numProbers_;
  std::unordered_set<uint32_t> arrivedProbers_;
  std::optional<uint32_t> lastProber_;
  bool probeHasInput_{false};
  bool probeHasNullKeys_{false};
  std::atomic_bool probeFinishedEarly_{false};

  std::optional<HashBuildResult> buildResult_;

  // Set by the first probe request in a round, even if the table is pending.
  bool probeStarted_{false};
  bool reclaiming_{false};
  HashJoinTableSpillFunc tableSpillFunc_{nullptr};
  std::function<void(const common::SpillStats&)> recordBridgeSpill_;

  // restoringSpillPartitionXxx member variables are populated by the
  // bridge itself. When probe side finished processing, the bridge picks the
  // first partition from 'spillPartitionSets_', splits it into "even" shards
  // among the HashBuild operators and notifies these operators that they can
  // start building HashTables from these shards.

  // If not null, set to the currently restoring spill partition id.
  std::optional<SpillPartitionId> restoringSpillPartitionId_;

  // If 'restoringSpillPartitionId_' is not null, this set to the restoring
  // spill partition data shards. Each shard is expected to have the same number
  // of spill files and will be processed by one of the HashBuild operator.
  std::vector<std::unique_ptr<SpillPartition>> restoringSpillShards_;

  // The spill partitions remaining to restore. This set is populated using
  // information provided by the HashBuild operators if spilling is enabled.
  // This set can grow if HashBuild operator cannot load full partition in
  // memory and engages in recursive spilling.
  SpillPartitionSet spillPartitionSets_;
};

// Indicates if 'joinNode' is null-aware anti or left semi project join type and
// has filter set.
bool isLeftNullAwareJoinWithFilter(
    const std::shared_ptr<const core::HashJoinNode>& joinNode);

// Indicates if 'joinNode' can drop duplicate rows with same join key. For left
// semi and anti join, it is not necessary to store duplicate rows.
bool canDropDuplicates(
    const std::shared_ptr<const core::HashJoinNode>& joinNode);

class HashJoinMemoryReclaimer final : public MemoryReclaimer {
 public:
  static std::unique_ptr<memory::MemoryReclaimer> create(int32_t priority = 0) {
    return create(nullptr, priority);
  }

  static std::unique_ptr<memory::MemoryReclaimer> create(
      const std::shared_ptr<HashJoinBridge>& joinBridge,
      int32_t priority = 0) {
    return std::unique_ptr<memory::MemoryReclaimer>(
        new HashJoinMemoryReclaimer(joinBridge, priority));
  }

  uint64_t reclaim(
      memory::MemoryPool* pool,
      uint64_t targetBytes,
      uint64_t maxWaitMs,
      memory::MemoryReclaimer::Stats& stats) final;

 private:
  HashJoinMemoryReclaimer(
      const std::shared_ptr<HashJoinBridge>& joinBridge,
      int32_t priority)
      : MemoryReclaimer(priority), joinBridge_(joinBridge) {}

  const std::weak_ptr<HashJoinBridge> joinBridge_;
};

/// Returns true if 'pool' is a hash build operator's memory pool. The check is
/// currently based on the pool name.
bool isHashBuildMemoryPool(const memory::MemoryPool& pool);

/// Returns true if 'pool' is a hash probe operator's memory pool. The check is
/// currently based on the pool name.
bool isHashProbeMemoryPool(const memory::MemoryPool& pool);
} // namespace bytedance::bolt::exec
