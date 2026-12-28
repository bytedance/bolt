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

#include "bolt/exec/HashProbe.h"
#include <common/time/Timer.h>
#include <core/PlanNode.h>
#include <core/QueryConfig.h>
#include <exec/Driver.h>
#include <exec/Operator.h>
#include <algorithm>
#include <unordered_map>
#include "bolt/common/base/Counters.h"
#include "bolt/common/base/StatsReporter.h"
#include "bolt/exec/OperatorUtils.h"
#include "bolt/exec/Task.h"
#include "bolt/expression/FieldReference.h"
#include "bolt/vector/BaseVector.h"
namespace bytedance::bolt::exec {

namespace {

// Batch size used when iterating the row container.
constexpr int kBatchSize = 1024;

// Collection children can be lazy even when their parent is materialized.
bool hasUnloadedLazy(const BaseVector& vector) {
  if (isLazyNotLoaded(vector)) {
    return true;
  }
  switch (vector.encoding()) {
    case VectorEncoding::Simple::LAZY:
      return hasUnloadedLazy(
          *vector.asUnchecked<LazyVector>()->loadedVectorShared());
    case VectorEncoding::Simple::DICTIONARY:
    case VectorEncoding::Simple::SEQUENCE:
    case VectorEncoding::Simple::CONSTANT:
      return vector.valueVector() && hasUnloadedLazy(*vector.valueVector());
    case VectorEncoding::Simple::ROW:
      for (const auto& child : vector.asUnchecked<RowVector>()->children()) {
        if (child && hasUnloadedLazy(*child)) {
          return true;
        }
      }
      return false;
    case VectorEncoding::Simple::ARRAY:
      return hasUnloadedLazy(*vector.asUnchecked<ArrayVector>()->elements());
    case VectorEncoding::Simple::MAP: {
      const auto* map = vector.asUnchecked<MapVector>();
      return hasUnloadedLazy(*map->mapKeys()) ||
          hasUnloadedLazy(*map->mapValues());
    }
    default:
      return false;
  }
}

bool containsCollection(const Type& type) {
  if (type.isArray() || type.isMap()) {
    return true;
  }
  if (type.isRow()) {
    for (const auto& field : type.asRow().children()) {
      if (containsCollection(*field)) {
        return true;
      }
    }
  }
  return false;
}

// Different ArrayVector or MapVector slices share their child vectors. A
// one-shot loader below a collection must supply every backing position,
// including those referenced by later input batches. Descend through wrappers
// before initializing them, since a dictionary may select only part of a leaf.
void loadCollectionContents(
    const VectorPtr& vector,
    bool belowCollection,
    folly::F14FastSet<VectorPtr>& visited) {
  if (vector->isFlatEncoding() || (!belowCollection && vector->isScalar()) ||
      (belowCollection && !visited.insert(vector).second)) {
    return;
  }
  switch (vector->encoding()) {
    case VectorEncoding::Simple::LAZY: {
      const auto* lazy = vector->asUnchecked<LazyVector>();
      if (!lazy->isLoaded()) {
        // An opaque collection-bearing parent can hide a backing vector that
        // is also projected as a scalar. Expose its structure first, without
        // eagerly loading scalar-only fields of a ROW it returns.
        if (!belowCollection && !containsCollection(*vector->type())) {
          return;
        }
        raw_vector<vector_size_t> indices;
        lazy->load(RowSet(iota(lazy->size(), indices), lazy->size()), nullptr);
      }
      loadCollectionContents(
          lazy->loadedVectorShared(), belowCollection, visited);
      break;
    }
    case VectorEncoding::Simple::DICTIONARY:
    case VectorEncoding::Simple::SEQUENCE:
    case VectorEncoding::Simple::CONSTANT:
      if (const auto& base = vector->valueVector()) {
        loadCollectionContents(base, belowCollection, visited);
      }
      break;
    case VectorEncoding::Simple::ROW:
      for (const auto& child : vector->asUnchecked<RowVector>()->children()) {
        if (child) {
          loadCollectionContents(child, belowCollection, visited);
        }
      }
      break;
    case VectorEncoding::Simple::ARRAY:
      loadCollectionContents(
          vector->asUnchecked<ArrayVector>()->elements(), true, visited);
      break;
    case VectorEncoding::Simple::MAP: {
      const auto* map = vector->asUnchecked<MapVector>();
      loadCollectionContents(map->mapKeys(), true, visited);
      loadCollectionContents(map->mapValues(), true, visited);
      break;
    }
    default:
      return;
  }
  if (belowCollection) {
    vector->loadedVector();
  }
}

void ensureLazyCollectionContents(const VectorPtr& vector) {
  if (!vector->isScalar()) {
    // Initializing wrappers can replace their children. Keep visited objects
    // alive until the walk finishes so their identities stay distinct.
    folly::F14FastSet<VectorPtr> visited;
    loadCollectionContents(vector, false, visited);
  }
}

// Returns the type for the hash table row. Build side keys first,
// then dependent build side columns.
RowTypePtr makeTableType(
    const RowType* type,
    const std::vector<std::shared_ptr<const core::FieldAccessTypedExpr>>& keys,
    const std::shared_ptr<const core::HashJoinNode>& joinNode) {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  std::unordered_set<column_index_t> keyChannels(keys.size());
  names.reserve(type->size());
  types.reserve(type->size());
  for (const auto& key : keys) {
    auto channel = type->getChildIdx(key->name());
    names.emplace_back(type->nameOf(channel));
    types.emplace_back(type->childAt(channel));
    keyChannels.insert(channel);
  }
  if (!canDropDuplicates(joinNode)) {
    // For left semi and anti join with no extra filter, hash table does not
    // store dependent columns.
    for (auto i = 0; i < type->size(); ++i) {
      if (keyChannels.find(i) == keyChannels.end()) {
        names.emplace_back(type->nameOf(i));
        types.emplace_back(type->childAt(i));
      }
    }
  }
  return ROW(std::move(names), std::move(types));
}

// Copy values from 'rows' of 'table' according to 'projections' in
// 'result'. Reuses 'result' children where possible.
// 'allowSorting': If false, disables sorting even if the hybridData supports
// it. This is needed when the caller also has probe-side columns that won't be
// reordered - we must keep build-side and probe-side in the same order.
void extractColumns(
    BaseHashTable* table,
    folly::Range<char**> rows,
    folly::Range<const IdentityProjection*> projections,
    memory::MemoryPool* pool,
    const std::vector<TypePtr>& resultTypes,
    std::vector<VectorPtr>& resultVectors,
    bool allowSorting = true,
    bool mayHaveNullRows = false) {
  BOLT_CHECK_EQ(resultTypes.size(), resultVectors.size())
  if (projections.empty()) {
    return;
  }
  // Callers set mayHaveNullRows only for probe-side paths that can emit
  // misses. If the table has no distinct keys, every output row is a miss.
  bool allNullRows = mayHaveNullRows && table->numDistinct() == 0;
  bool hasNullRows = allNullRows;
  if (mayHaveNullRows && !allNullRows) {
    hasNullRows = std::find(rows.begin(), rows.end(), nullptr) != rows.end();
    allNullRows = hasNullRows &&
        std::all_of(rows.begin(), rows.end(), [](const char* row) {
                    return row == nullptr;
                  });
  }

  if (allNullRows) {
    for (auto projection : projections) {
      const auto resultChannel = projection.outputChannel;
      BOLT_CHECK_LT(resultChannel, resultVectors.size())
      auto& child = resultVectors[resultChannel];
      if (!child || !BaseVector::isVectorWritable(child) ||
          !child->isFlatEncoding()) {
        child =
            BaseVector::create(resultTypes[resultChannel], rows.size(), pool);
      }
      child->resize(rows.size());
      auto* rawNulls = child->mutableNulls(rows.size())->asMutable<uint64_t>();
      bits::fillBits(rawNulls, 0, rows.size(), bits::kNull);
      child->setNullCount(rows.size());
    }
    return;
  }

  auto hybridData = table->hybridData();
  if (hybridData != nullptr) {
    std::vector<HybridRowId> outputRowIds;
    outputRowIds.resize(rows.size());
    hybridData->getRowIds(rows.data(), rows.size(), outputRowIds);

    // For single container, extract directly without sorting overhead.
    // For multiple containers, sort by containerId for better cache locality.
    // Note: sorting is safe here because the output order of hash join results
    // does not need to match any specific order (SQL doesn't guarantee order).
    // Sorting can be disabled via query config for deterministic testing,
    // or disabled by caller when probe-side columns must stay in sync.
    const bool useSorting = allowSorting && hybridData->shouldUseSorting();

    const char* const* extractRows = rows.data();
    std::vector<HybridRowId>* extractRowIds = &outputRowIds;
    HybridContainer::SortedRows sorted;

    if (useSorting) {
      sorted = hybridData->sortByContainerId(
          rows.data(), folly::Range<const vector_size_t*>{}, outputRowIds);
      extractRows = sorted.rows.data();
      extractRowIds = &sorted.rowIds;
    }

    for (auto projection : projections) {
      const auto resultChannel = projection.outputChannel;
      BOLT_CHECK_LT(resultChannel, resultVectors.size())
      auto& child = resultVectors[resultChannel];
      // TODO: Consider reuse of complex types.
      if (!child || !BaseVector::isVectorWritable(child) ||
          !child->isFlatEncoding()) {
        child =
            BaseVector::create(resultTypes[resultChannel], rows.size(), pool);
      }
      child->resize(rows.size());
      hybridData->extractColumn(
          extractRows,
          extractRowIds->size(),
          projection.inputChannel,
          child,
          *extractRowIds);
    }
  } else {
    for (auto projection : projections) {
      const auto resultChannel = projection.outputChannel;
      BOLT_CHECK_LT(resultChannel, resultVectors.size())

      auto& child = resultVectors[resultChannel];
      // TODO: Consider reuse of complex types.
      if (!child || !BaseVector::isVectorWritable(child) ||
          !child->isFlatEncoding()) {
        child =
            BaseVector::create(resultTypes[resultChannel], rows.size(), pool);
      }
      child->resize(rows.size());
      table->extractColumn(rows, projection.inputChannel, child, hasNullRows);
    }
  }
}

BlockingReason fromStateToBlockingReason(ProbeOperatorState state) {
  switch (state) {
    case ProbeOperatorState::kRunning:
      [[fallthrough]];
    case ProbeOperatorState::kFinish:
      return BlockingReason::kNotBlocked;
    case ProbeOperatorState::kWaitForBuild:
      return BlockingReason::kWaitForJoinBuild;
    case ProbeOperatorState::kWaitForPeers:
      return BlockingReason::kWaitForJoinProbe;
    default:
      BOLT_UNREACHABLE("Unexpected state: ", probeOperatorStateName(state));
  }
}

// Generate partition number set from spill partition id set.
SpillPartitionNumSet toPartitionNumSet(
    const SpillPartitionIdSet& partitionIdSet) {
  SpillPartitionNumSet partitionNumSet;
  partitionNumSet.reserve(partitionIdSet.size());
  for (const auto& partitionId : partitionIdSet) {
    partitionNumSet.insert(partitionId.partitionNumber());
  }
  return partitionNumSet;
}
} // namespace

HashProbe::HashProbe(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const std::shared_ptr<const core::HashJoinNode>& joinNode)
    : Operator(
          driverCtx,
          joinNode->outputType(),
          operatorId,
          joinNode->id(),
          "HashProbe",
          joinNode->canSpill(driverCtx->queryConfig())
              ? driverCtx->makeSpillConfig(operatorId)
              : std::nullopt),
      outputBatchSize_{outputBatchRows()},
      joinNode_(std::move(joinNode)),
      joinType_{joinNode_->joinType()},
      nullAware_{joinNode_->isNullAware()},
      probeType_(joinNode_->sources()[0]->outputType()),
      joinBridge_(operatorCtx_->task()->getHashJoinBridgeLocked(
          operatorCtx_->driverCtx()->splitGroupId,
          planNodeId())),
      registeredProber_(
          driverCtx->task->isUngroupedExecution() &&
          !driverCtx->queryConfig().morselDrivenEnabled()),
      filterResult_(1),
      outputTableRows_(outputBatchSize_) {
  BOLT_CHECK_NOT_NULL(joinBridge_);
  if (registeredProber_.load(std::memory_order_relaxed)) {
    joinBridge_->addProber();
  }
}

void HashProbe::initialize() {
  Operator::initialize();
  auto jitRowEqVectors =
      operatorCtx_->driverCtx()->queryConfig().enableJitRowEqVectors();
  BOLT_CHECK(hashers_.empty());
  hashers_ = createVectorHashers(probeType_, joinNode_->leftKeys());

  const auto numKeys = hashers_.size();
  keyChannels_.reserve(numKeys);
  for (auto& hasher : hashers_) {
    keyChannels_.push_back(hasher->channel());
  }

  BOLT_CHECK_NULL(lookup_);
  lookup_ = std::make_unique<HashLookup>(hashers_, jitRowEqVectors);
  auto buildType = joinNode_->sources()[1]->outputType();
  auto tableType =
      makeTableType(buildType.get(), joinNode_->rightKeys(), joinNode_);
  if (joinNode_->filter()) {
    initializeFilter(joinNode_->filter(), probeType_, tableType);
  }

  size_t numIdentityProjections = 0;
  for (auto i = 0; i < probeType_->size(); ++i) {
    auto& name = probeType_->nameOf(i);
    auto outIndex = outputType_->getChildIdxIfExists(name);
    if (!outIndex.has_value()) {
      continue;
    }
    projectedInputColumns_.emplace_back(i, *outIndex);
    if (!isRightJoin(joinType_) && !isFullJoin(joinType_)) {
      identityProjections_.emplace_back(i, *outIndex);
      if (*outIndex == i) {
        ++numIdentityProjections;
      }
    }
  }

  for (column_index_t i = 0; i < outputType_->size(); ++i) {
    auto tableChannel = tableType->getChildIdxIfExists(outputType_->nameOf(i));
    if (tableChannel.has_value()) {
      tableOutputProjections_.emplace_back(tableChannel.value(), i);
      if (!hitSampling_ &&
          (outputType_->childAt(i)->kind() == TypeKind::VARCHAR ||
           outputType_->childAt(i)->kind() == TypeKind::VARBINARY)) {
        hitSampling_ = true;
      }
    }
  }

  if (numIdentityProjections == probeType_->size() &&
      tableOutputProjections_.empty()) {
    isIdentityProjection_ = true;
  }

  if (nullAware_) {
    filterTableResult_.resize(1);
  }
}

void HashProbe::initializeFilter(
    const core::TypedExprPtr& filter,
    const RowTypePtr& probeType,
    const RowTypePtr& tableType) {
  std::vector<core::TypedExprPtr> filters = {filter};
  filter_ =
      std::make_unique<ExprSet>(std::move(filters), operatorCtx_->execCtx());

  column_index_t filterChannel = 0;
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  auto numFields = filter_->expr(0)->distinctFields().size();
  names.reserve(numFields);
  types.reserve(numFields);
  for (auto& field : filter_->expr(0)->distinctFields()) {
    const auto& name = field->field();
    auto channel = probeType->getChildIdxIfExists(name);
    if (channel.has_value()) {
      auto channelValue = channel.value();
      filterInputProjections_.emplace_back(channelValue, filterChannel++);
      names.emplace_back(probeType->nameOf(channelValue));
      types.emplace_back(probeType->childAt(channelValue));
      continue;
    }
    channel = tableType->getChildIdxIfExists(name);
    if (channel.has_value()) {
      auto channelValue = channel.value();
      filterTableProjections_.emplace_back(channelValue, filterChannel);
      names.emplace_back(tableType->nameOf(channelValue));
      types.emplace_back(tableType->childAt(channelValue));
      ++filterChannel;
      continue;
    }
    BOLT_FAIL(
        "Join filter field {} not in probe or build input", field->toString());
  }

  filterInputType_ = ROW(std::move(names), std::move(types));
}

void HashProbe::setupSpillRestorForRangePartition(
    const std::optional<SpillPartitionId>& restoredPartitionId) {
  if (reuseSpillReader_) {
    spillInputReader_->reuse();
  } else {
    SpillPartitionId restoreId(
        restoredPartitionId->partitionBitOffset(),
        restoredPartitionId->partitionNumber());
    auto iter = spillPartitionSet_.find(restoreId);
    BOLT_CHECK(iter != spillPartitionSet_.end());
    auto partition = std::move(iter->second);
    BOLT_CHECK_EQ(partition->id(), restoreId);
    spillInputReader_ = partition->createUnorderedReader(pool());
    matchFlagType_ = ROW({"col_matchflag"}, {BOOLEAN()});
  }
  // if this is the last range partition, set reuseSpillReader_ to false
  // since next partition should be normal hash partition
  bool isLastOne = restoredPartitionId->isLastSubRangePartition();
  reuseSpillReader_ = !isLastOne;
  probeRangePartition_ = true;
  // for left/full, if it's not last range partition, do not output unmatched
  // left rows
  includingMiss_ = isLastOne;
  if (isLastOne) {
    SpillPartitionId restoreId(
        restoredPartitionId->partitionBitOffset(),
        restoredPartitionId->partitionNumber());
    auto iter = spillPartitionSet_.find(restoreId);
    BOLT_CHECK(iter != spillPartitionSet_.end());
    spillPartitionSet_.erase(iter);
  }
  if (needLastProbeSideOutput()) {
    if (isLastOne) {
      // no need to spill probe flags
      matchFlagSpiller_.reset();
    } else {
      matchFlagSpiller_ = std::make_unique<Spiller>(
          Spiller::Type::kHashJoinProbeMatchFlag,
          matchFlagType_,
          &(spillConfig_.value()));
      matchFlagSpiller_->setPartitionsSpilled(SpillPartitionNumSet{0});
    }
  }
}

void HashProbe::maybeSetupSpillInput(
    const std::optional<SpillPartitionId>& restoredPartitionId,
    const SpillPartitionIdSet& spillPartitionIds,
    SpillOffsetToBitsSet offsetToJoinBits) {
  if (!reuseSpillReader_) {
    BOLT_CHECK_NULL(spillInputReader_);
  }

  // If 'restoredPartitionId' is not null, then 'table_' is built from the
  // spilled build data. Create an unsorted reader to read the probe inputs from
  // the corresponding spilled probe partition on disk.
  if (restoredPartitionId.has_value()) {
    if (restoredPartitionId->isSubRangePartiton()) {
      setupSpillRestorForRangePartition(restoredPartitionId);
    } else {
      auto iter = spillPartitionSet_.find(restoredPartitionId.value());
      BOLT_CHECK(iter != spillPartitionSet_.end());
      BOLT_CHECK(reuseSpillReader_ == false);
      auto partition = std::move(iter->second);
      BOLT_CHECK_EQ(partition->id(), restoredPartitionId.value());
      spillInputReader_ = partition->createUnorderedReader(
          pool(), spillConfig_->spillUringEnabled);
      spillPartitionSet_.erase(iter);
      probeRangePartition_ = false;
    }
  }

  if (!spillPartitionIds.empty()) {
    const auto bitOffset = spillPartitionIds.begin()->partitionBitOffset();
    const auto search = offsetToJoinBits->find(bitOffset);
    BOLT_CHECK(search != offsetToJoinBits->end());
    setupInputSpiller(
        spillPartitionIds, HashBitRange(bitOffset, bitOffset + search->second));
  }
}

void HashProbe::setupInputSpiller(
    const SpillPartitionIdSet& spillPartitionIds,
    HashBitRange hashBits) {
  spillInputPartitionIds_ = spillPartitionIds;
  const auto& spillConfig = spillConfig_.value();
  LOG(INFO) << __FUNCTION__
            << ": setupSpiller startBit = " << (uint32_t)hashBits.begin()
            << ", partitionBits = " << (uint32_t)hashBits.numBits();
  auto* tmpConfig = const_cast<common::SpillConfig*>(&spillConfig);
  operatorCtx_->adjustSpillCompressionKind(tmpConfig);
  spiller_ = std::make_unique<Spiller>(
      Spiller::Type::kHashJoinProbe,
      probeType_,
      hashBits,
      &spillConfig,
      spillConfig.maxFileSize);
  spiller_->setSpillConfig(&spillConfig);

  // Spilled probe partitions must match the spilled build partitions.
  spiller_->setPartitionsSpilled(toPartitionNumSet(spillInputPartitionIds_));

  spillHashFunction_ = std::make_unique<HashPartitionFunction>(
      spiller_->hashBits(), probeType_, keyChannels_);
  spillInputIndicesBuffers_.resize(spillHashFunction_->numPartitions());
  rawSpillInputIndicesBuffers_.resize(spillHashFunction_->numPartitions());
  numSpillInputs_.resize(spillHashFunction_->numPartitions(), 0);

  if (noMoreSpillInput_) {
    // A peer at the barrier has no more input, but must register an empty
    // probe partition for every spilled build partition.
    spiller_->finishSpill(spillPartitionSet_);
    recordSpillStats();
  }
}

void HashProbe::asyncWaitForHashTable() {
  checkRunning();
  BOLT_CHECK_NULL(table_);

  auto hashBuildResult = joinBridge_->tableOrFuture(&future_);
  if (!hashBuildResult.has_value()) {
    BOLT_CHECK(future_.valid());
    setState(ProbeOperatorState::kWaitForBuild);
    return;
  }

  if (hashBuildResult->hasNullKeys) {
    BOLT_CHECK(nullAware_);
    if (isAntiJoin(joinType_) && !joinNode_->filter()) {
      // Null-aware anti join with null keys on the build side without a filter
      // always returns nothing.
      // The flag must be set on the first (and only) built 'table_'.
      BOLT_CHECK(spillPartitionSet_.empty());
      noMoreInput();
      return;
    }
    buildSideHasNullKeys_ = true;
  }

  table_ = std::move(hashBuildResult->table);
  BOLT_CHECK_NOT_NULL(table_);
  canSpillCurrentTable_ = joinBridge_->canSpillHashTable();

  maybeSetupSpillInput(
      hashBuildResult->restoredPartitionId,
      hashBuildResult->spillPartitionIds,
      hashBuildResult->offsetToJoinBits);

  if (table_->numDistinct() == 0) {
    if (skipProbeOnEmptyBuild()) {
      if (!needSpillInput()) {
        if (isSpillInput() ||
            operatorCtx_->driverCtx()
                ->queryConfig()
                .hashProbeFinishEarlyOnEmptyBuild()) {
          noMoreInput();
        } else {
          skipInput_ = true;
        }
      }
    }
  } else if (
      (isInnerJoin(joinType_) || isLeftSemiFilterJoin(joinType_) ||
       isRightSemiFilterJoin(joinType_) || isRightSemiProjectJoin(joinType_) ||
       isRightJoin(joinType_)) &&
      table_->hashMode() != BaseHashTable::HashMode::kHash && !isSpillInput() &&
      !hasMoreSpillData()) {
    // Find out whether there are any upstream operators that can accept
    // dynamic filters on all or a subset of the join keys. Create dynamic
    // filters to push down.
    //
    // NOTE: this optimization is not applied in the following cases: (1) if the
    // probe input is read from spilled data and there is no upstream operators
    // involved; (2) if there is spill data to restore, then we can't filter
    // probe inputs solely based on the current table's join keys.
    const auto& buildHashers = table_->hashers();
    auto channels = operatorCtx_->driverCtx()->driver->canPushdownFilters(
        this, keyChannels_);

    // Null aware Right Semi Project join needs to know whether there are any
    // nulls on the probe side. Hence, cannot filter these out.
    const auto nullAllowed = isRightSemiProjectJoin(joinType_) && nullAware_;

    for (auto i = 0; i < keyChannels_.size(); i++) {
      if (channels.find(keyChannels_[i]) != channels.end()) {
        if (auto filter = buildHashers[i]->getFilter(nullAllowed)) {
          dynamicFilters_.emplace(keyChannels_[i], std::move(filter));
        }
      }
    }
  }
}

bool HashProbe::isSpillInput() const {
  return spillInputReader_ != nullptr;
}

void HashProbe::prepareForSpillRestore() {
  checkRunning();
  BOLT_CHECK(spillEnabled());
  BOLT_CHECK(hasMoreSpillData());

  // Reset the internal states which are relevant to the previous probe run.
  noMoreSpillInput_ = false;
  table_.reset();
  spiller_.reset();
  if (!reuseSpillReader_) {
    spillInputReader_.reset();
  }
  spillInputPartitionIds_.clear();
  lastProbeIterator_.reset();

  finishProbeRound();
}

void HashProbe::finishProbeRound() {
  BOLT_CHECK(promises_.empty() || lastProber_);
  if (!lastProber_) {
    return;
  }
  lastProber_ = false;
  joinBridge_->probeFinished();

  // Let peers wait for the next build table or finish the join.
  auto promises = std::move(promises_);
  for (auto& promise : promises) {
    promise.setValue();
  }
}

void HashProbe::addSpillInput() {
  checkRunning();

  if (input_ != nullptr || noMoreSpillInput_) {
    return;
  }
  if (FOLLY_UNLIKELY(!spillInputReader_->nextBatch(input_))) {
    recordSpillReadStats(*spillInputReader_);
    if (probeRangePartition_ && needLastProbeSideOutput()) {
      spillMatchFlagReader_.reset();
      if (matchFlagSpiller_) {
        auto&& spilledFlags = matchFlagSpiller_->finishSpill();
        // for next range partition
        spillMatchFlagReader_ = spilledFlags.createUnorderedReader(pool());
        matchFlagSpiller_.reset();
      }
    }
    DeltaCpuWallTimer timer{[this](const CpuWallTiming& timing) {
      this->stats().wlock()->finishTiming.add(timing);
    }};
    noMoreInputInternal();
    return;
  }

  if (probeRangePartition_ && needLastProbeSideOutput()) {
    if (spillMatchFlagReader_) {
      spillMatchFlagReader_->nextBatch(accumulatedMatchFlag_);
      // probe flags's bits should equals input rows's size
      BOLT_CHECK(accumulatedMatchFlag_->size() == input_->size());
    } else {
      // probe first range partiion
      prepareMatchFlag(input_->size(), accumulatedMatchFlag_);
    }
  }
  DeltaCpuWallTimer timer{[this](const CpuWallTiming& timing) {
    auto selfDelta = operatorCtx_->driver()->processLazyTiming(*this, timing);
    this->stats().wlock()->addInputTiming.add(selfDelta);
  }};
  addInput(std::move(input_));
}

void HashProbe::spillInput(RowVectorPtr& input) {
  BOLT_CHECK(needSpillInput());

  const auto numInput = input->size();
  prepareInputIndicesBuffers(
      input->size(), spiller_->state().spilledPartitionSet());
  const auto singlePartition =
      spillHashFunction_->partition(*input, spillPartitions_);

  vector_size_t numNonSpillingInput = 0;
  for (auto row = 0; row < numInput; ++row) {
    const auto partition = singlePartition.has_value() ? singlePartition.value()
                                                       : spillPartitions_[row];
    if (!spiller_->isSpilled(partition)) {
      rawNonSpillInputIndicesBuffer_[numNonSpillingInput++] = row;
      continue;
    }
    rawSpillInputIndicesBuffers_[partition][numSpillInputs_[partition]++] = row;
  }
  if (numNonSpillingInput == numInput) {
    return;
  }

  // Ensure vector are lazy loaded before spilling.
  for (int32_t i = 0; i < input->childrenSize(); ++i) {
    input->childAt(i)->loadedVector();
  }

  for (int32_t partition = 0; partition < numSpillInputs_.size(); ++partition) {
    const auto numSpillInputs = numSpillInputs_[partition];
    if (numSpillInputs == 0) {
      continue;
    }
    BOLT_CHECK(spiller_->isSpilled(partition));
    spiller_->spill(
        partition,
        wrapAndCombineDict(
            numSpillInputs, spillInputIndicesBuffers_[partition], input));
  }

  if (numNonSpillingInput == 0) {
    input = nullptr;
  } else {
    input = wrapAndCombineDict(
        numNonSpillingInput, nonSpillInputIndicesBuffer_, input);
  }
}

void HashProbe::prepareInputIndicesBuffers(
    vector_size_t numInput,
    const folly::F14FastSet<uint32_t>& spillPartitions) {
  BOLT_DCHECK(spillEnabled());
  const auto maxIndicesBufferBytes = numInput * sizeof(vector_size_t);
  if (nonSpillInputIndicesBuffer_ == nullptr ||
      !nonSpillInputIndicesBuffer_->isMutable() ||
      nonSpillInputIndicesBuffer_->size() < maxIndicesBufferBytes) {
    nonSpillInputIndicesBuffer_ = allocateIndices(numInput, pool());
    rawNonSpillInputIndicesBuffer_ =
        nonSpillInputIndicesBuffer_->asMutable<vector_size_t>();
  }
  for (const auto& partition : spillPartitions) {
    if (spillInputIndicesBuffers_[partition] == nullptr ||
        spillInputIndicesBuffers_[partition]->size() < maxIndicesBufferBytes) {
      spillInputIndicesBuffers_[partition] = allocateIndices(numInput, pool());
      rawSpillInputIndicesBuffers_[partition] =
          spillInputIndicesBuffers_[partition]->asMutable<vector_size_t>();
    }
  }
  std::fill(numSpillInputs_.begin(), numSpillInputs_.end(), 0);
}

BlockingReason HashProbe::isBlocked(ContinueFuture* future) {
  switch (state_) {
    case ProbeOperatorState::kWaitForBuild:
      BOLT_CHECK_NULL(table_);
      if (!future_.valid()) {
        setRunning();
        asyncWaitForHashTable();
      }
      break;
    case ProbeOperatorState::kRunning:
      BOLT_CHECK_NOT_NULL(table_);
      if (spillInputReader_ != nullptr && !hasSpilledOutput()) {
        addSpillInput();
      }
      break;
    case ProbeOperatorState::kWaitForPeers:
      if (!future_.valid()) {
        setRunning();
      }
      break;
    case ProbeOperatorState::kFinish:
      break;
    default:
      BOLT_UNREACHABLE(probeOperatorStateName(state_));
      break;
  }

  if (future_.valid()) {
    BOLT_CHECK(!isRunning());
    *future = std::move(future_);
  }
  return fromStateToBlockingReason(state_);
}

void HashProbe::clearDynamicFilters() {
  BOLT_CHECK(!hasMoreSpillData());
  BOLT_CHECK(!needSpillInput());

  // The join can be completely replaced with a pushed down
  // filter when the following conditions are met:
  //  * hash table has a single key with unique values,
  //  * build side has no dependent columns.
  if (keyChannels_.size() == 1 && !table_->hasDuplicateKeys() &&
      tableOutputProjections_.empty() && !filter_ && !dynamicFilters_.empty() &&
      !isRightJoin(joinType_)) {
    canReplaceWithDynamicFilter_ = true;
  }

  Operator::clearDynamicFilters();
}

void HashProbe::decodeAndDetectNonNullKeys() {
  nonNullInputRows_.resize(input_->size());
  nonNullInputRows_.setAll();

  for (auto i = 0; i < hashers_.size(); ++i) {
    auto key = input_->childAt(hashers_[i]->channel())->loadedVector();
    hashers_[i]->decode(*key, nonNullInputRows_);
  }

  deselectRowsWithNulls(hashers_, nonNullInputRows_);
  if (isRightSemiProjectJoin(joinType_) &&
      nonNullInputRows_.countSelected() < input_->size()) {
    probeSideHasNullKeys_ = true;
  }
}

void HashProbe::addInput(RowVectorPtr input) {
  if (skipInput_) {
    BOLT_CHECK_NULL(input_);
    return;
  }
  BOLT_CHECK(!noMatchDetector_.hasLastMissedRow());
  BOLT_CHECK(!leftSemiFilterJoinTracker_.hasPendingRow());
  BOLT_CHECK(!leftSemiProjectJoinTracker_.hasPendingRow());
  input_ = std::move(input);

  // Reset passingInputRowsInitialized_ as input_ as changed.
  passingInputRowsInitialized_ = false;

  const auto numInput = input_->size();

  if (numInput > 0) {
    noInput_ = false;
  }

  if (canReplaceWithDynamicFilter_) {
    replacedWithDynamicFilter_ = true;
    return;
  }

  bool hasDecoded = false;

  if (needSpillInput()) {
    if (isRightSemiProjectJoin(joinType_) && !probeSideHasNullKeys_) {
      decodeAndDetectNonNullKeys();
      hasDecoded = true;
    }

    spillInput(input_);
    // Check if all the probe input rows have been spilled.
    if (input_ == nullptr) {
      return;
    }
  }

  if (table_->numDistinct() == 0) {
    if (skipProbeOnEmptyBuild()) {
      BOLT_CHECK(needSpillInput());
      input_ = nullptr;
      return;
    }
    // Build side is empty. This state is valid only for anti, left and full
    // joins.
    BOLT_CHECK(
        isAntiJoin(joinType_) || isLeftJoin(joinType_) ||
        isFullJoin(joinType_) || isLeftSemiProjectJoin(joinType_));
    if (isLeftSemiProjectJoin(joinType_) ||
        (isAntiJoin(joinType_) && filter_)) {
      // For anti join with filter and semi project join we need to decode the
      // join keys columns to initialize 'nonNullInputRows_'. The anti join
      // filter evaluation and semi project join output generation will access
      // 'nonNullInputRows_' later.
      decodeAndDetectNonNullKeys();
    }
    // Re-probing after reclaim can leave rows in an empty build partition.
    // Its last probe row must be flushed by the join filter's tracker.
    lookup_->rows.clear();
    results_.reset(*lookup_);
    return;
  }

  if (!hasDecoded) {
    decodeAndDetectNonNullKeys();
  }
  activeRows_ = nonNullInputRows_;

  // Update statistics for null keys in join operator.
  // Updating here means we will report 0 null keys when build side is empty.
  // If we want more accurate stats, we will have to decode input vector
  // even when not needed. So we tradeoff less accurate stats for more
  // performance.
  {
    auto lockedStats = stats_.wlock();
    lockedStats->numNullKeys +=
        activeRows_.size() - activeRows_.countSelected();
  }

  table_->prepareForJoinProbe(*lookup_.get(), input_, activeRows_, false);

  passingInputRowsInitialized_ = false;
  if (isLeftJoin(joinType_) || isFullJoin(joinType_) || isAntiJoin(joinType_) ||
      isLeftSemiProjectJoin(joinType_)) {
    // Make sure to allocate an entry in 'hits' for every input row to allow for
    // including rows without a match in the output. Also, make sure to
    // initialize all 'hits' to nullptr as HashTable::joinProbe will only
    // process activeRows_.
    auto& hits = lookup_->hits;
    hits.resize(numInput);
    std::fill(hits.data(), hits.data() + numInput, nullptr);
    if (!lookup_->rows.empty()) {
      table_->joinProbe(*lookup_);
    }

    // Update lookup_->rows to include all input rows, not just
    // activeRows_ as we need to include all rows in the output.
    auto& rows = lookup_->rows;
    rows.resize(numInput);
    std::iota(rows.begin(), rows.end(), 0);

    // update and spill probe match flags if needed for left/full join
    if (probeRangePartition_ && needLastProbeSideOutput() && !includingMiss_) {
      // not last range partition and do not have filters, update and spill
      if (!joinNode_->filter()) {
        updateAndSpillProbeMatchFlags(accumulatedMatchFlag_, numInput, true);
      } else {
        // with filter, update tmpMatchFlagForFilter_, do not spill
        prepareMatchFlag(numInput, tmpMatchFlagForFilter_);
        updateAndSpillProbeMatchFlags(tmpMatchFlagForFilter_, numInput, false);
      }
    }
  } else {
    if (lookup_->rows.empty()) {
      input_ = nullptr;
      return;
    }
    lookup_->hits.resize(lookup_->rows.back() + 1);
    table_->joinProbe(*lookup_);
  }
  results_.reset(*lookup_);
}

void HashProbe::prepareOutput(vector_size_t size) {
  // Try to reuse memory for the output vectors that contain build-side data.
  // We expect output vectors containing probe-side data to be null (reset in
  // clearProjectedOutput(). BaseVector::prepareForReuse keeps null
  // children unmodified and makes non-null (build side) children reusable.
  if (output_) {
    VectorPtr output = std::move(output_);
    BaseVector::prepareForReuse(output, size);
    output_ = std::static_pointer_cast<RowVector>(output);
  } else {
    output_ = BaseVector::create<RowVector>(outputType_, size, pool());
  }
}

void HashProbe::prepareMatchFlag(vector_size_t size, RowVectorPtr& matchFlag) {
  if (matchFlag) {
    VectorPtr flags = std::move(matchFlag);
    BaseVector::prepareForReuse(flags, size);
    matchFlag = std::static_pointer_cast<RowVector>(flags);
  } else {
    matchFlag = BaseVector::create<RowVector>(matchFlagType_, size, pool());
  }
  // set match flag to false
  auto flags = matchFlag->childAt(0)->as<FlatVector<bool>>();
  memset(
      (char*)(flags->asRange().data()), 0x00, BaseVector::byteSize<bool>(size));
}

namespace {
VectorPtr createConstantFalse(vector_size_t size, memory::MemoryPool* pool) {
  return std::make_shared<ConstantVector<bool>>(
      pool, size, false /*isNull*/, BOOLEAN(), false /*value*/);
}
} // namespace

void HashProbe::fillLeftSemiProjectMatchColumn(vector_size_t size) {
  if (emptyBuildSide()) {
    // Build side is empty or all rows have null join keys.
    if (nullAware_ && buildSideHasNullKeys_) {
      matchColumn() = BaseVector::createNullConstant(BOOLEAN(), size, pool());
    } else {
      matchColumn() = createConstantFalse(size, pool());
    }
  } else {
    auto flatMatch = matchColumn()->as<FlatVector<bool>>();
    flatMatch->resize(size);
    auto rawValues = flatMatch->mutableRawValues<uint64_t>();
    for (auto i = 0; i < size; ++i) {
      if (nullAware_) {
        // Null-aware join may produce TRUE, FALSE or NULL.
        if (filter_) {
          if (leftSemiProjectIsNull_.isValid(i)) {
            flatMatch->setNull(i, true);
          } else {
            bool hasMatch = outputTableRows_[i] != nullptr;
            bits::setBit(rawValues, i, hasMatch);
          }
        } else {
          if (!nonNullInputRows_.isValid(i)) {
            // Probe key is null.
            flatMatch->setNull(i, true);
          } else {
            // Probe key is not null.
            bool hasMatch = outputTableRows_[i] != nullptr;
            if (!hasMatch && buildSideHasNullKeys_) {
              flatMatch->setNull(i, true);
            } else {
              bits::setBit(rawValues, i, hasMatch);
            }
          }
        }
      } else {
        bool hasMatch = outputTableRows_[i] != nullptr;
        bits::setBit(rawValues, i, hasMatch);
      }
    }
  }
}

void HashProbe::fillOutput(vector_size_t size) {
  prepareOutput(size);
  for (auto projection : projectedInputColumns_) {
    ensureLoadedIfNotAtEnd(projection.inputChannel);
  }

  wrapIndirectChildren(
      projectedInputColumns_,
      input_->children(),
      size,
      outputRowMapping_,
      output_->children());

  if (isLeftSemiProjectJoin(joinType_)) {
    fillLeftSemiProjectMatchColumn(size);
  } else {
    bool wrapInDictionary = false;
    std::map<int64_t, int16_t> addrToIndex;
    // if size too small, no need to sample
    if (hitSampling_ && size > 1024) {
      wrapInDictionary = canWrapInDictionary(size, addrToIndex);
    }
    if (wrapInDictionary) {
      auto numDistinct = addrToIndex.size();
      std::vector<char*> distinctRows(numDistinct);
      for (const auto& [addr, idx] : addrToIndex) {
        distinctRows[idx] = (char*)addr;
      }
      // get dictionary raw value
      RowVectorPtr dictOutput = std::static_pointer_cast<RowVector>(
          BaseVector::create(outputType_, numDistinct, pool()));
      // Disable sorting when there are probe columns to keep build and probe in
      // sync.
      const bool hasProbeColumns = !projectedInputColumns_.empty();
      extractColumns(
          table_.get(),
          folly::Range<char**>(distinctRows.data(), numDistinct),
          tableOutputProjections_,
          pool(),
          outputType_->children(),
          dictOutput->children(),
          /*allowSorting=*/!hasProbeColumns,
          /*mayHaveNullRows=*/joinIncludesMissesFromLeft(joinType_));

      // calculate dictionary index
      BufferPtr indexBuffer;
      auto mapping = initializeRowNumberMapping(indexBuffer, size, pool());
      for (auto i = 0; i < size; ++i) {
        mapping[i] = addrToIndex.find((int64_t)(outputTableRows_[i]))->second;
      }
      for (auto projection : tableOutputProjections_) {
        output_->childAt(projection.outputChannel) = wrapChild(
            size, indexBuffer, dictOutput->childAt(projection.outputChannel));
      }
    } else {
      // Disable sorting when there are probe columns to keep build and probe in
      // sync.
      const bool hasProbeColumns = !projectedInputColumns_.empty();
      extractColumns(
          table_.get(),
          folly::Range<char**>(outputTableRows_.data(), size),
          tableOutputProjections_,
          pool(),
          outputType_->children(),
          output_->children(),
          /*allowSorting=*/!hasProbeColumns,
          /*mayHaveNullRows=*/joinIncludesMissesFromLeft(joinType_));
    }
  }
}

bool HashProbe::canWrapInDictionary(
    vector_size_t size,
    std::map<int64_t, int16_t>& uniqueMap) const {
  int16_t distinctCount = 0;
  vector_size_t nullCount = 0;
  auto sampleSize = size / 10;

  auto sampleMethod = [&](vector_size_t begin, vector_size_t end) {
    for (auto i = begin; i < end; ++i) {
      int64_t addr = (int64_t)(outputTableRows_[i]);
      const auto [it, status] = uniqueMap.insert({addr, distinctCount});
      distinctCount += status;
      nullCount += (addr == 0);
    }
  };
  // sample first 10%
  sampleMethod(0, sampleSize);
  if (distinctCount > sampleSize / 2 || nullCount > sampleSize / 2) {
    return false;
  }
  sampleMethod(sampleSize, size);
  return (distinctCount < size * 0.6 && nullCount < size / 2);
}

RowVectorPtr HashProbe::getBuildSideOutput() {
  // Unread probe rows could match any as-yet unprobed build row. Only
  // positively matched rows are conclusive after a downstream early exit.
  const bool incomplete = joinBridge_->probeFinishedEarly();
  if (incomplete && !isRightSemiFilterJoin(joinType_) &&
      !isRightSemiProjectJoin(joinType_)) {
    return nullptr;
  }
  outputTableRows_.resize(outputBatchSize_);
  int32_t numOut;
  if (isRightSemiFilterJoin(joinType_) ||
      (incomplete && isRightSemiProjectJoin(joinType_))) {
    numOut = table_->listProbedRows(
        &lastProbeIterator_,
        outputBatchSize_,
        RowContainer::kUnlimited,
        outputTableRows_.data());
  } else if (isRightSemiProjectJoin(joinType_)) {
    numOut = table_->listAllRows(
        &lastProbeIterator_,
        outputBatchSize_,
        RowContainer::kUnlimited,
        outputTableRows_.data());
  } else {
    // Must be a right join or full join.
    numOut = table_->listNotProbedRows(
        &lastProbeIterator_,
        outputBatchSize_,
        RowContainer::kUnlimited,
        outputTableRows_.data());
  }
  if (!numOut) {
    return nullptr;
  }

  prepareOutput(numOut);

  // Populate probe-side columns of the output with nulls.
  for (auto projection : projectedInputColumns_) {
    output_->childAt(projection.outputChannel) = BaseVector::createNullConstant(
        outputType_->childAt(projection.outputChannel), numOut, pool());
  }

  extractColumns(
      table_.get(),
      folly::Range<char**>(outputTableRows_.data(), numOut),
      tableOutputProjections_,
      pool(),
      outputType_->children(),
      output_->children());

  if (isRightSemiProjectJoin(joinType_)) {
    // Populate 'match' column.
    if (incomplete) {
      matchColumn() =
          BaseVector::createConstant(BOOLEAN(), true, numOut, pool());
    } else if (noInput_) {
      // Probe side is empty. All rows should return 'match = false', even
      // ones with a null join key.
      matchColumn() = createConstantFalse(numOut, pool());
    } else {
      table_->rows()->extractProbedFlags(
          outputTableRows_.data(),
          numOut,
          nullAware_,
          nullAware_ && probeSideHasNullKeys_,
          matchColumn());
    }
  }

  return output_;
}

void HashProbe::clearProjectedOutput() {
  if (!output_ || output_.use_count() != 1) {
    return;
  }
  for (auto& projection : projectedInputColumns_) {
    output_->childAt(projection.outputChannel) = nullptr;
  }
}

bool HashProbe::needLastProbe() const {
  return !skipInput_ &&
      (isRightJoin(joinType_) || isFullJoin(joinType_) ||
       isRightSemiFilterJoin(joinType_) || isRightSemiProjectJoin(joinType_));
}

bool HashProbe::needLastProbeSideOutput() const {
  return isLeftJoin(joinType_) || isFullJoin(joinType_);
}

bool HashProbe::skipProbeOnEmptyBuild() const {
  return isInnerJoin(joinType_) || isLeftSemiFilterJoin(joinType_) ||
      isRightJoin(joinType_) || isRightSemiFilterJoin(joinType_) ||
      isRightSemiProjectJoin(joinType_);
}

bool HashProbe::spillEnabled() const {
  return spillConfig_.has_value();
}

bool HashProbe::hasMoreSpillData() const {
  BOLT_CHECK(spillPartitionSet_.empty() || spillEnabled());
  return !spillPartitionSet_.empty() || needSpillInput();
}

bool HashProbe::needSpillInput() const {
  BOLT_CHECK(spillInputPartitionIds_.empty() || spillEnabled());
  BOLT_CHECK_EQ(spillInputPartitionIds_.empty(), spiller_ == nullptr);

  return !spillInputPartitionIds_.empty();
}

void HashProbe::setState(ProbeOperatorState state) {
  checkStateTransition(state);
  state_ = state;
}

void HashProbe::checkStateTransition(ProbeOperatorState state) {
  BOLT_CHECK_NE(state_, state);
  switch (state) {
    case ProbeOperatorState::kRunning:
      BOLT_CHECK(
          state_ == ProbeOperatorState::kWaitForBuild ||
          state_ == ProbeOperatorState::kWaitForPeers);
      break;
    case ProbeOperatorState::kWaitForPeers:
      [[fallthrough]];
    case ProbeOperatorState::kWaitForBuild:
      [[fallthrough]];
    case ProbeOperatorState::kFinish:
      BOLT_CHECK_EQ(state_, ProbeOperatorState::kRunning);
      break;
    default:
      BOLT_UNREACHABLE(probeOperatorStateName(state_));
      break;
  }
}

RowVectorPtr HashProbe::getOutput() {
  if (isFinished()) {
    return nullptr;
  }
  checkRunning();
  return getOutputInternal(/*toSpillOutput=*/false);
}

RowVectorPtr HashProbe::getOutputInternal(bool toSpillOutput) {
  // Arbitration can drain pending output and spill the published table.
  bool reserved = false;
  if (!toSpillOutput) {
    reserved = ensureOutputFits();
  }
  auto releaseReservation = folly::makeGuard([&] {
    if (reserved) {
      pool()->release();
    }
  });
  if (auto output = readSpilledOutput()) {
    return output;
  }

  clearProjectedOutput();
  if (!input_) {
    if (!hasMoreInput()) {
      if (needLastProbe() && lastProber_) {
        auto output = getBuildSideOutput();
        if (output != nullptr) {
          return output;
        }
      }
      if (toSpillOutput) {
        return nullptr;
      }
      if (hasMoreSpillData()) {
        prepareForSpillRestore();
        asyncWaitForHashTable();
      } else {
        if (canSpillCurrentTable_) {
          finishProbeRound();
        }
        setState(ProbeOperatorState::kFinish);
        resetHashTable();
      }
    }
    return nullptr;
  }

  const auto inputSize = input_->size();

  if (replacedWithDynamicFilter_) {
    addRuntimeStat("replacedWithDynamicFilterRows", RuntimeCounter(inputSize));
    auto output = Operator::fillOutput(inputSize, nullptr);
    input_ = nullptr;
    return output;
  }

  const bool isLeftSemiOrAntiJoinNoFilter = !filter_ &&
      (isLeftSemiFilterJoin(joinType_) || isLeftSemiProjectJoin(joinType_) ||
       isAntiJoin(joinType_));

  const bool emptyBuildSide = (table_->numDistinct() == 0);

  // Left semi and anti joins are always cardinality reducing, e.g. for a
  // given row of input they produce zero or 1 row of output. Therefore, if
  // there is no extra filter we can process each batch of input in one go.
  const auto maxOutputBatchRows =
      (isLeftSemiOrAntiJoinNoFilter || emptyBuildSide) ? inputSize
                                                       : outputBatchSize_;
  auto mapping =
      initializeRowNumberMapping(outputRowMapping_, maxOutputBatchRows, pool());
  outputTableRows_.resize(maxOutputBatchRows);

  int32_t numOutputRows = 0;
  const bool accumulateIsNullFlags =
      filter_ && isLeftSemiProjectJoin(joinType_) && nullAware_;
  if (filter_) {
    initializeRowNumberMapping(
        accumulatedRowMapping_, maxOutputBatchRows, pool());
    accumulatedTableRows_.resize(maxOutputBatchRows);
    if (accumulateIsNullFlags) {
      leftSemiProjectIsNull_.resize(maxOutputBatchRows);
      leftSemiProjectIsNull_.clearAll();
      accumulatedLeftSemiProjectIsNull_.resize(maxOutputBatchRows);
      accumulatedLeftSemiProjectIsNull_.clearAll();
    }
  }

  // Swaps the accumulation buffers into the working buffers so that
  // fillOutput() can produce the final output batch without copying.
  auto flushAccumulatedResults = [&]() {
    std::swap(outputRowMapping_, accumulatedRowMapping_);
    std::swap(outputTableRows_, accumulatedTableRows_);
    if (accumulateIsNullFlags) {
      accumulatedLeftSemiProjectIsNull_.updateBounds();
      std::swap(leftSemiProjectIsNull_, accumulatedLeftSemiProjectIsNull_);
    }
  };

  for (;;) {
    if (operatorCtx_->task()->isCancelled()) {
      return nullptr;
    }
    int numJoinedRows = 0;

    if (emptyBuildSide) {
      // When build side is empty, anti and left joins return all probe side
      // rows, including ones with null join keys.
      std::iota(mapping.begin(), mapping.begin() + inputSize, 0);
      std::fill(
          outputTableRows_.begin(),
          outputTableRows_.begin() + inputSize,
          nullptr);
      numJoinedRows = inputSize;
    } else if (isAntiJoin(joinType_) && !filter_) {
      if (nullAware_) {
        // When build side is not empty, anti join without a filter returns
        // probe rows with no nulls in the join key and no match in the build
        // side.
        for (auto i = 0; i < inputSize; ++i) {
          if (nonNullInputRows_.isValid(i) &&
              (!activeRows_.isValid(i) || !lookup_->hits[i])) {
            mapping[numJoinedRows] = i;
            ++numJoinedRows;
          }
        }
      } else {
        for (auto i = 0; i < inputSize; ++i) {
          if (!nonNullInputRows_.isValid(i) ||
              (!activeRows_.isValid(i) || !lookup_->hits[i])) {
            mapping[numJoinedRows] = i;
            ++numJoinedRows;
          }
        }
      }
    } else {
      if (filter_ && !outputRowMapping_->unique()) {
        mapping = initializeRowNumberMapping(
            outputRowMapping_, maxOutputBatchRows, pool());
      }
      const auto remainingCapacity = maxOutputBatchRows - numOutputRows;
      BOLT_CHECK_GE(remainingCapacity, 0);
      if (remainingCapacity > 0) {
        if (probeRangePartition_ && needLastProbeSideOutput() &&
            includingMiss_) {
          numJoinedRows = table_->listJoinResults(
              results_,
              joinIncludesMissesFromLeft(joinType_),
              folly::Range(mapping.data(), remainingCapacity),
              folly::Range(outputTableRows_.data(), remainingCapacity),
              accumulatedMatchFlag_->childAt(0).get());
        } else {
          numJoinedRows = table_->listJoinResults(
              results_,
              joinIncludesMissesFromLeft(joinType_),
              folly::Range(mapping.data(), remainingCapacity),
              folly::Range(outputTableRows_.data(), remainingCapacity));
        }
      }
    }

    // We are done processing the input batch if there are no more joined rows
    // to process and no tracker is carrying forward a row that still needs to
    // be written to the output.
    if (!numJoinedRows && !hasPendingInputRow()) {
      if (probeRangePartition_ && needLastProbeSideOutput() &&
          !includingMiss_ && joinNode_->filter()) {
        mergeAndSpillProbeMatchFlags();
      }
      if (numOutputRows > 0) {
        flushAccumulatedResults();
        fillOutput(numOutputRows);
        input_ = nullptr;
        return output_;
      }
      input_ = nullptr;
      return nullptr;
    }
    BOLT_CHECK_LE(numJoinedRows, maxOutputBatchRows);

    // Preload before accumulating any filtered rows: reclaim can clear the
    // table while the loader runs, invalidating all previously listed rows.
    if (!toSpillOutput && numOutputRows == 0) {
      ensureLazyInputLoaded();
      if (!emptyBuildSide && table_->numDistinct() == 0) {
        BOLT_CHECK(needSpillInput());
        addInput(std::move(input_));
        return nullptr;
      }
    }

    const auto numJoinedRowsAfterFilter =
        evalFilter(numJoinedRows, numOutputRows, maxOutputBatchRows);

    if (numJoinedRowsAfterFilter == 0) {
      if (emptyBuildSide) {
        input_ = nullptr;
        return nullptr;
      }
      continue;
    }

    if (needLastProbe()) {
      // Mark build-side rows that have a match on the join condition. With a
      // filter, passing rows were compacted into accumulatedTableRows_.
      table_->rows()->setProbedFlag(
          filter_ ? accumulatedTableRows_.data() + numOutputRows
                  : outputTableRows_.data(),
          numJoinedRowsAfterFilter);
    }

    // Right semi join only returns the build side output when the probe side
    // is fully complete. Do not return anything here.
    if (isRightSemiFilterJoin(joinType_) || isRightSemiProjectJoin(joinType_)) {
      if (results_.atEnd()) {
        input_ = nullptr;
      }
      return nullptr;
    }

    if (!filter_) {
      fillOutput(numJoinedRowsAfterFilter);
      if (isLeftSemiOrAntiJoinNoFilter || emptyBuildSide) {
        input_ = nullptr;
      }
      return output_;
    }

    numOutputRows += numJoinedRowsAfterFilter;
    const bool inputExhausted =
        emptyBuildSide || (results_.atEnd() && !hasPendingInputRow());

    if (numOutputRows >= maxOutputBatchRows || inputExhausted) {
      if (inputExhausted && probeRangePartition_ && needLastProbeSideOutput() &&
          !includingMiss_ && joinNode_->filter()) {
        mergeAndSpillProbeMatchFlags();
      }
      flushAccumulatedResults();
      fillOutput(numOutputRows);
      if (inputExhausted) {
        input_ = nullptr;
      }
      return output_;
    }
  }
}

RowVectorPtr HashProbe::fillFilterInput(vector_size_t size) {
  std::vector<VectorPtr> filterColumns(filterInputType_->size());
  for (auto projection : filterInputProjections_) {
    if (nullAware_ ||
        std::any_of(
            projectedInputColumns_.begin(),
            projectedInputColumns_.end(),
            [&](const auto& p) {
              return p.inputChannel == projection.inputChannel;
            })) {
      // If the column is projected to the output (or reused for null-aware
      // cross-join filtering), ensure it's loaded if it's lazy in case the
      // filter only loads an incomplete subset of rows.
      ensureLoaded(projection.inputChannel);
    } else {
      // If the column isn't projected to the output, the Vector will only be
      // reused if we've broken the input batch into multiple output batches,
      // i.e. if results_ is not at the end of the iterator or a tracker still
      // has a pending input row.
      ensureLoadedIfNotAtEnd(projection.inputChannel);
    }
  }

  wrapIndirectChildren(
      filterInputProjections_,
      input_->children(),
      size,
      outputRowMapping_,
      filterColumns);

  extractColumns(
      table_.get(),
      folly::Range<char**>(outputTableRows_.data(), size),
      filterTableProjections_,
      pool(),
      filterInputType_->children(),
      filterColumns,
      /*allowSorting=*/true,
      /*mayHaveNullRows=*/joinIncludesMissesFromLeft(joinType_));

  return std::make_shared<RowVector>(
      pool(), filterInputType_, nullptr, size, std::move(filterColumns));
}

void HashProbe::prepareFilterRowsForNullAwareJoin(
    const RowVector* filterInput,
    vector_size_t numRows,
    bool filterPropagateNulls) {
  BOLT_CHECK_LE(numRows, kBatchSize);
  if (filterTableInput_ == nullptr) {
    filterTableInput_ =
        BaseVector::create<RowVector>(filterInputType_, kBatchSize, pool());
  }

  if (FOLLY_UNLIKELY(!filterInputRows_.hasSelections())) {
    BOLT_CHECK_NULL(filterInput);
    if (filterPropagateNulls) {
      nullFilterInputRows_.resizeFill(numRows, false);
    }
    return;
  }
  BOLT_CHECK_NOT_NULL(filterInput);

  if (filterPropagateNulls) {
    nullFilterInputRows_.resizeFill(numRows, false);
    auto* rawNullRows = nullFilterInputRows_.asMutableRange().bits();
    for (auto& projection : filterInputProjections_) {
      filterInputColumnDecodedVector_.decode(
          *filterInput->childAt(projection.outputChannel), filterInputRows_);
      if (filterInputColumnDecodedVector_.mayHaveNulls()) {
        SelectivityVector nullsInActiveRows(numRows);
        memcpy(
            nullsInActiveRows.asMutableRange().bits(),
            filterInputColumnDecodedVector_.nulls(&filterInputRows_),
            bits::nbytes(numRows));
        // All rows that are not active count as non-null here.
        bits::orWithNegatedBits(
            nullsInActiveRows.asMutableRange().bits(),
            filterInputRows_.asRange().bits(),
            0,
            numRows);
        // NOTE: the false value of a raw null bit indicates null so we OR with
        // negative of the raw bit.
        bits::orWithNegatedBits(
            rawNullRows, nullsInActiveRows.asRange().bits(), 0, numRows);
      }
    }
    nullFilterInputRows_.updateBounds();
    // TODO: consider to skip filtering on 'nullFilterInputRows_' as we know
    // it will never pass the filtering.
  }

  // NOTE: for null-aware anti join, we will skip filtering on the probe rows
  // with null join key columns(s) as we can apply filtering after they cross
  // join with the table rows later.
  if (!nonNullInputRows_.isAllSelected()) {
    auto* rawMapping = outputRowMapping_->asMutable<vector_size_t>();
    for (int i = 0; i < numRows; ++i) {
      if (filterInputRows_.isValid(i) &&
          !nonNullInputRows_.isValid(rawMapping[i])) {
        filterInputRows_.setValid(i, false);
      }
    }
    filterInputRows_.updateBounds();
  }
}

namespace {

const uint64_t* getFlatFilterResult(VectorPtr& result) {
  if (!result->isFlatEncoding()) {
    return nullptr;
  }
  auto* flat = result->asUnchecked<FlatVector<bool>>();
  if (!flat->mayHaveNulls()) {
    return flat->rawValues<uint64_t>();
  }
  if (!flat->rawValues<uint64_t>()) {
    return flat->rawNulls();
  }
  if (result.use_count() != 1) {
    return nullptr;
  }
  auto* values = flat->mutableRawValues<uint64_t>();
  bits::andBits(values, flat->rawNulls(), 0, flat->size());
  return values;
}

} // namespace

void HashProbe::applyFilterOnTableRowsForNullAwareJoin(
    const SelectivityVector& rows,
    SelectivityVector& filterPassedRows,
    std::function<int32_t(char**, int32_t)> iterator) {
  if (!rows.hasSelections()) {
    return;
  }
  auto* tableRows = table_->rows();
  auto* hybridData = table_->hybridData();
  std::vector<HybridRowId> outputRowIds;
  BOLT_CHECK(tableRows, "Should not move rows in hash joins");
  char* data[kBatchSize];
  bool ensureLoadedFilterInputs = true;
  while (auto numRows = iterator(data, kBatchSize)) {
    if (ensureLoadedFilterInputs) {
      for (const auto& projection : filterInputProjections_) {
        ensureLoaded(projection.inputChannel);
      }
      ensureLoadedFilterInputs = false;
    }
    filterTableInput_->resize(numRows);
    filterTableInputRows_.resizeFill(numRows, true);
    if (hybridData != nullptr) {
      outputRowIds.resize(numRows);
      hybridData->getRowIds(data, numRows, outputRowIds);

      // For single container, extract directly without sorting.
      // For multiple containers, sort by containerId for better cache locality.
      const bool useSorting = hybridData->shouldUseSorting();
      const char* const* extractRows = data;
      std::vector<HybridRowId>* extractRowIds = &outputRowIds;
      HybridContainer::SortedRows sorted;

      if (useSorting) {
        sorted = hybridData->sortByContainerId(
            data, folly::Range<const vector_size_t*>{}, outputRowIds);
        extractRows = sorted.rows.data();
        extractRowIds = &sorted.rowIds;
      }

      for (auto& projection : filterTableProjections_) {
        hybridData->extractColumn(
            extractRows,
            extractRowIds->size(),
            projection.inputChannel,
            filterTableInput_->childAt(projection.outputChannel),
            *extractRowIds);
      }
    } else {
      for (auto& projection : filterTableProjections_) {
        table_->extractColumn(
            folly::Range<char* const*>(data, numRows),
            projection.inputChannel,
            filterTableInput_->childAt(projection.outputChannel));
      }
    }
    rows.applyToSelected([&](vector_size_t row) {
      for (auto& projection : filterInputProjections_) {
        filterTableInput_->childAt(projection.outputChannel) =
            BaseVector::wrapInConstant(
                numRows, row, input_->childAt(projection.inputChannel));
      }
      EvalCtx evalCtx(
          operatorCtx_->execCtx(), filter_.get(), filterTableInput_.get());
      filter_->eval(filterTableInputRows_, evalCtx, filterTableResult_);
      if (auto* values = getFlatFilterResult(filterTableResult_[0])) {
        if (!bits::testSetBits(
                values, 0, numRows, [](vector_size_t) { return false; })) {
          filterPassedRows.setValid(row, true);
        }
      } else {
        decodedFilterTableResult_.decode(
            *filterTableResult_[0], filterTableInputRows_);
        if (decodedFilterTableResult_.isConstantMapping()) {
          if (!decodedFilterTableResult_.isNullAt(0) &&
              decodedFilterTableResult_.valueAt<bool>(0)) {
            filterPassedRows.setValid(row, true);
          }
        } else {
          for (vector_size_t i = 0; i < numRows; ++i) {
            if (!decodedFilterTableResult_.isNullAt(i) &&
                decodedFilterTableResult_.valueAt<bool>(i)) {
              filterPassedRows.setValid(row, true);
              break;
            }
          }
        }
      }
    });
  }
}

SelectivityVector HashProbe::evalFilterForNullAwareJoin(
    vector_size_t numRows,
    bool filterPropagateNulls) {
  auto* rawOutputProbeRowMapping =
      outputRowMapping_->asMutable<vector_size_t>();

  // Subset of probe-side rows with a match that passed the filter.
  SelectivityVector filterPassedRows(input_->size(), false);

  // Subset of probe-side rows with non-null probe key and either no match or
  // no match that passed the filter. We need to combine these with all
  // build-side rows with null keys to see if a filter passes on any of these.
  SelectivityVector nullKeyProbeRows(input_->size(), false);

  // Subset of probe-sie rows with null probe key. We need to combine these
  // with all build-side rows to see if a filter passes on any of these.
  SelectivityVector crossJoinProbeRows(input_->size(), false);

  for (auto i = 0; i < numRows; ++i) {
    // Skip filter input row if it has any null probe side filter column.
    if (filterPropagateNulls && nullFilterInputRows_.isValid(i)) {
      continue;
    }

    const auto probeRow = rawOutputProbeRowMapping[i];
    if (nonNullInputRows_.isValid(probeRow)) {
      if (filterPassed(i)) {
        filterPassedRows.setValid(probeRow, true);
      } else {
        nullKeyProbeRows.setValid(probeRow, true);
      }
    } else {
      crossJoinProbeRows.setValid(probeRow, true);
    }
  }

  if (buildSideHasNullKeys_) {
    BaseHashTable::NullKeyRowsIterator iter;
    nullKeyProbeRows.deselect(filterPassedRows);
    applyFilterOnTableRowsForNullAwareJoin(
        nullKeyProbeRows, filterPassedRows, [&](char** data, int32_t maxRows) {
          return table_->listNullKeyRows(&iter, maxRows, data);
        });
  }
  BaseHashTable::RowsIterator iter;
  crossJoinProbeRows.deselect(filterPassedRows);
  applyFilterOnTableRowsForNullAwareJoin(
      crossJoinProbeRows, filterPassedRows, [&](char** data, int32_t maxRows) {
        return table_->listAllRows(
            &iter, maxRows, RowContainer::kUnlimited, data);
      });
  filterPassedRows.updateBounds();

  return filterPassedRows;
}

int32_t HashProbe::evalFilter(
    int32_t numRows,
    vector_size_t outputOffset,
    vector_size_t maxOutputBatchRows) {
  if (!filter_) {
    return numRows;
  }

  const bool filterPropagateNulls = filter_->expr(0)->propagatesNulls();
  // Read joined rows written by listJoinResults() into the working buffers.
  const auto* rawInputProbeRowMapping = outputRowMapping_->as<vector_size_t>();
  char* const* inputTableRows = outputTableRows_.data();
  // Compact passing rows directly into the accumulation buffers, avoiding
  // copies between the working and the accumulation buffers.
  auto* rawOutputProbeRowMapping =
      accumulatedRowMapping_->asMutable<vector_size_t>() + outputOffset;
  auto* outputTableRows = accumulatedTableRows_.data() + outputOffset;

  filterInputRows_.resizeFill(numRows);

  // Do not evaluate filter on rows with no match to (1) avoid
  // false-positives when filter evaluates to true for rows with NULLs on the
  // build side; (2) avoid errors in filter evaluation that would fail the
  // query unnecessarily.
  // TODO Apply the same to left joins.
  if (isAntiJoin(joinType_) || isLeftSemiProjectJoin(joinType_)) {
    for (auto i = 0; i < numRows; ++i) {
      if (inputTableRows[i] == nullptr) {
        filterInputRows_.setValid(i, false);
      }
    }
    filterInputRows_.updateBounds();
  }

  if (FOLLY_LIKELY(filterInputRows_.hasSelections())) {
    auto filterInput = fillFilterInput(numRows);
    if (nullAware_) {
      prepareFilterRowsForNullAwareJoin(
          filterInput.get(), numRows, filterPropagateNulls);
    }

    EvalCtx evalCtx(operatorCtx_->execCtx(), filter_.get(), filterInput.get());
    filter_->eval(0, 1, true, filterInputRows_, evalCtx, filterResult_);

    decodedFilterResult_.decode(*filterResult_[0], filterInputRows_);
  } else if (nullAware_) {
    prepareFilterRowsForNullAwareJoin(nullptr, numRows, filterPropagateNulls);
  }

  int32_t numPassed = 0;
  if (isLeftJoin(joinType_) || isFullJoin(joinType_)) {
    if (probeRangePartition_) {
      if (includingMiss_) {
        auto addMiss = [&](auto row) {
          auto flags =
              accumulatedMatchFlag_->childAt(0)->as<FlatVector<bool>>();
          if (!flags->valueAtFast(row)) {
            outputTableRows[numPassed] = nullptr;
            rawOutputProbeRowMapping[numPassed++] = row;
          }
        };
        for (auto i = 0; i < numRows; ++i) {
          const bool passed = filterPassed(i);
          noMatchDetector_.advance(rawInputProbeRowMapping[i], passed, addMiss);
          if (passed) {
            outputTableRows[numPassed] = inputTableRows[i];
            rawOutputProbeRowMapping[numPassed++] = rawInputProbeRowMapping[i];
          }
        }

        noMatchDetector_.finishIteration(
            addMiss,
            results_.atEnd(),
            static_cast<size_t>(maxOutputBatchRows - outputOffset - numPassed));
      } else {
        auto addMiss = [&](auto row) {
          auto flags =
              tmpMatchFlagForFilter_->childAt(0)->as<FlatVector<bool>>();
          BOLT_CHECK(flags->valueAtFast(row));
          flags->set(row, false);
        };
        for (auto i = 0; i < numRows; ++i) {
          const bool passed = filterPassed(i);
          noMatchDetector_.advance(rawInputProbeRowMapping[i], passed, addMiss);
          if (passed) {
            outputTableRows[numPassed] = inputTableRows[i];
            rawOutputProbeRowMapping[numPassed++] = rawInputProbeRowMapping[i];
          }
        }

        noMatchDetector_.finishIteration(
            addMiss,
            results_.atEnd(),
            static_cast<size_t>(maxOutputBatchRows - outputOffset - numPassed));
      }
    } else {
      // Identify probe rows which got filtered out and add them back with nulls
      // for build side.
      auto addMiss = [&](auto row) {
        outputTableRows[numPassed] = nullptr;
        rawOutputProbeRowMapping[numPassed++] = row;
      };

      for (auto i = 0; i < numRows; ++i) {
        const bool passed = filterPassed(i);
        noMatchDetector_.advance(rawInputProbeRowMapping[i], passed, addMiss);
        if (passed) {
          outputTableRows[numPassed] = inputTableRows[i];
          rawOutputProbeRowMapping[numPassed++] = rawInputProbeRowMapping[i];
        }
      }

      noMatchDetector_.finishIteration(
          addMiss,
          results_.atEnd(),
          static_cast<size_t>(maxOutputBatchRows - outputOffset - numPassed));
    }
  } else if (isLeftSemiFilterJoin(joinType_)) {
    auto addLastMatch = [&](auto row) {
      outputTableRows[numPassed] = nullptr;
      rawOutputProbeRowMapping[numPassed++] = row;
    };
    for (auto i = 0; i < numRows; ++i) {
      if (filterPassed(i)) {
        leftSemiFilterJoinTracker_.advance(
            rawInputProbeRowMapping[i], addLastMatch);
      }
    }
    if (results_.atEnd() && outputOffset + numPassed < maxOutputBatchRows) {
      leftSemiFilterJoinTracker_.finish(addLastMatch);
    }
  } else if (isLeftSemiProjectJoin(joinType_)) {
    // NOTE: Set output table row to point to a fake string to indicate there
    // is a match for this probe 'row'. 'fillOutput' populates the match
    // column based on the nullable of this pointer.
    static const char* kPassed = "passed";

    if (nullAware_) {
      auto addLast = [&](auto row, std::optional<bool> passed) {
        if (passed.has_value()) {
          outputTableRows[numPassed] =
              passed.value() ? const_cast<char*>(kPassed) : nullptr;
        } else {
          accumulatedLeftSemiProjectIsNull_.setValid(
              outputOffset + numPassed, true);
        }
        rawOutputProbeRowMapping[numPassed++] = row;
      };

      auto passedRows =
          evalFilterForNullAwareJoin(numRows, filterPropagateNulls);
      for (auto i = 0; i < numRows; ++i) {
        // filterPassed(i) -> TRUE
        // else passed -> NULL
        // else FALSE
        auto probeRow = rawInputProbeRowMapping[i];
        std::optional<bool> passed = filterPassed(i)
            ? std::optional(true)
            : (passedRows.isValid(probeRow) ? std::nullopt
                                            : std::optional(false));
        leftSemiProjectJoinTracker_.advance(probeRow, passed, addLast);
      }
      if (results_.atEnd() && outputOffset + numPassed < maxOutputBatchRows) {
        leftSemiProjectJoinTracker_.finish(addLast);
      }
    } else {
      auto addLast = [&](auto row, std::optional<bool> passed) {
        outputTableRows[numPassed] =
            passed.value() ? const_cast<char*>(kPassed) : nullptr;
        rawOutputProbeRowMapping[numPassed++] = row;
      };
      for (auto i = 0; i < numRows; ++i) {
        leftSemiProjectJoinTracker_.advance(
            rawInputProbeRowMapping[i], filterPassed(i), addLast);
      }
      if (results_.atEnd() && outputOffset + numPassed < maxOutputBatchRows) {
        leftSemiProjectJoinTracker_.finish(addLast);
      }
    }
  } else if (isAntiJoin(joinType_)) {
    auto addMiss = [&](auto row) {
      outputTableRows[numPassed] = nullptr;
      rawOutputProbeRowMapping[numPassed++] = row;
    };
    if (nullAware_) {
      auto passedRows =
          evalFilterForNullAwareJoin(numRows, filterPropagateNulls);
      for (auto i = 0; i < numRows; ++i) {
        auto probeRow = rawInputProbeRowMapping[i];
        bool passed = passedRows.isValid(probeRow);
        noMatchDetector_.advance(probeRow, passed, addMiss);
      }
    } else {
      for (auto i = 0; i < numRows; ++i) {
        auto probeRow = rawInputProbeRowMapping[i];
        noMatchDetector_.advance(probeRow, filterPassed(i), addMiss);
      }
    }

    noMatchDetector_.finishIteration(
        addMiss,
        results_.atEnd(),
        static_cast<size_t>(maxOutputBatchRows - outputOffset - numPassed));
  } else {
    for (auto i = 0; i < numRows; ++i) {
      if (filterPassed(i)) {
        outputTableRows[numPassed] = inputTableRows[i];
        rawOutputProbeRowMapping[numPassed++] = rawInputProbeRowMapping[i];
      }
    }
  }
  BOLT_CHECK_LE(outputOffset + numPassed, maxOutputBatchRows);
  return numPassed;
}

bool HashProbe::mustLoadBeforeWrapping(column_index_t channel) const {
  const auto& child = input_->childAt(channel);
  return input_->containsLazyNotLoaded() && child->containingLazyAndWrapped() &&
      isLazyNotLoaded(*child);
}

void HashProbe::ensureLoadedIfNotAtEnd(column_index_t channel) {
  const bool forceLoaded = mustLoadBeforeWrapping(channel);
  if (!forceLoaded && results_.atEnd() && !hasPendingInputRow()) {
    return;
  }

  ensureLoaded(channel, forceLoaded);
}

void HashProbe::ensureLoaded(column_index_t channel, bool forceLoaded) {
  if (!forceLoaded &&
      (!filter_ &&
       (isLeftSemiFilterJoin(joinType_) || isLeftSemiProjectJoin(joinType_) ||
        isAntiJoin(joinType_)))) {
    return;
  }
  LazyVector::ensureLoadedRows(input_->childAt(channel), passingInputRows());
}

const SelectivityVector& HashProbe::passingInputRows() {
  if (!passingInputRowsInitialized_) {
    passingInputRowsInitialized_ = true;
    passingInputRows_.resize(input_->size());
    if (isLeftJoin(joinType_) || isFullJoin(joinType_) ||
        isLeftSemiProjectJoin(joinType_) || isAntiJoin(joinType_)) {
      passingInputRows_.setAll();
    } else {
      passingInputRows_.clearAll();
      auto hitsSize = lookup_->hits.size();
      auto hits = lookup_->hits.data();
      for (auto i = 0; i < hitsSize; ++i) {
        if (hits[i]) {
          passingInputRows_.setValid(i, true);
        }
      }
    }
    passingInputRows_.updateBounds();
  }

  return passingInputRows_;
}

void HashProbe::noMoreInput() {
  Operator::noMoreInput();
  noMoreInputInternal();
}

bool HashProbe::hasMoreInput() const {
  return !noMoreInput_ || (spillInputReader_ != nullptr && !noMoreSpillInput_);
}

void HashProbe::noMoreInputInternal() {
  checkRunning();

  if (noMoreInput_ && pendingOutputSpillStats_.spilledFiles > 0) {
    Operator::recordSpillStats(pendingOutputSpillStats_);
    pendingOutputSpillStats_ = {};
  }
  noMoreSpillInput_ = true;
  if (!spillInputPartitionIds_.empty()) {
    // BOLT_CHECK_EQ(
    //  spillInputPartitionIds_.size(), spiller_->spilledPartitionSet().size());
    spiller_->finishSpill(spillPartitionSet_);
    recordSpillStats();
  }

  // Only wait for peers when spilled data must be restored. Probes that
  // finish without spill data retire from the join bridge in their finish
  // path (resetHashTable) or close(), keeping lifecycle coordination inside
  // HashProbe/HashJoinBridge.
  const bool waitForPeers = hasMoreSpillData();
  if (!needLastProbe() && !waitForPeers) {
    return;
  }

  if (registeredProber_.load(std::memory_order_relaxed)) {
    lastProber_ = joinBridge_->probeArrived(
        operatorCtx_->driverCtx()->driverId,
        waitForPeers ? &future_ : nullptr,
        noInput_,
        probeSideHasNullKeys_);
  } else {
    std::vector<std::shared_ptr<Driver>> peers;
    lastProber_ = operatorCtx_->task()->allPeersFinished(
        planNodeId(),
        operatorCtx_->driver(),
        waitForPeers ? &future_ : nullptr,
        promises_,
        peers);
  }
  if (!lastProber_ && waitForPeers) {
    setState(ProbeOperatorState::kWaitForPeers);
  }
}

void HashProbe::recordSpillStats() {
  BOLT_CHECK_NOT_NULL(spiller_);
  const auto spillStats = spiller_->stats();
  BOLT_CHECK_EQ(spillStats.spillSortTimeUs, 0);
  BOLT_CHECK_EQ(spillStats.spillFillTimeUs, 0);
  Operator::recordSpillStats(spillStats);
}

void HashProbe::recordSpillReadStats(
    const UnorderedStreamReader<BatchStream>& reader) {
  common::SpillReadStats stats;
  stats.spillReadTimeUs = reader.getSpillReadTime();
  stats.spillDecompressTimeUs = reader.getSpillDecompressTime();
  Operator::recordSpillReadStats(stats);
}

bool HashProbe::isFinished() {
  return state_ == ProbeOperatorState::kFinish;
}

bool HashProbe::isRunning() const {
  return state_ == ProbeOperatorState::kRunning;
}

void HashProbe::checkRunning() const {
  BOLT_CHECK(isRunning(), probeOperatorStateName(state_));
}

void HashProbe::setRunning() {
  setState(ProbeOperatorState::kRunning);
}

bool HashProbe::canReclaim() const {
  return registeredProber_.load(std::memory_order_relaxed) && spillEnabled() &&
      !(nullAware_ &&
        (isAntiJoin(joinType_) || isLeftSemiProjectJoin(joinType_)));
}

bool HashProbe::canSpillTable() const {
  return table_ != nullptr && table_->numDistinct() > 0 &&
      spiller_ == nullptr && !probeRangePartition_ && dynamicFilters_.empty() &&
      !canReplaceWithDynamicFilter_ && !hasSpilledOutput();
}

bool HashProbe::ensureOutputFits() {
  if (!canSpillCurrentTable_ || !canReclaim() || !canSpillTable()) {
    return false;
  }
  const bool hasOutput = input_
      ? (filter_ ||
         (!isRightSemiFilterJoin(joinType_) &&
          !isRightSemiProjectJoin(joinType_))) &&
          (!results_.atEnd() || hasPendingInputRow())
      : !hasMoreInput() && lastProber_ && needLastProbe();
  if (!hasOutput) {
    return false;
  }
  const uint64_t bytesToReserve =
      operatorCtx_->driverCtx()->queryConfig().preferredOutputBatchBytes() *
      1.2;
  if (pool()->availableReservation() >= bytesToReserve) {
    return false;
  }
  Operator::ReclaimableSectionGuard guard(this);
  return pool()->maybeReserve(bytesToReserve);
}

void HashProbe::ensureLazyInputLoaded() {
  if (!canReclaim() || !canSpillCurrentTable_ || input_ == nullptr ||
      replacedWithDynamicFilter_ || table_->numDistinct() == 0) {
    return;
  }
  const bool atEnd = results_.atEnd() && !hasPendingInputRow();
  const bool passThrough = !filter_ &&
      (isLeftSemiFilterJoin(joinType_) || isLeftSemiProjectJoin(joinType_) ||
       isAntiJoin(joinType_));
  if (!filter_ && (atEnd || passThrough) && !input_->containsLazyNotLoaded()) {
    return;
  }
  std::vector<column_index_t> channels;
  const auto add = [&](column_index_t channel, bool needsLoad) {
    if ((needsLoad || mustLoadBeforeWrapping(channel)) &&
        hasUnloadedLazy(*input_->childAt(channel)) &&
        std::find(channels.begin(), channels.end(), channel) ==
            channels.end()) {
      channels.push_back(channel);
    }
  };
  for (const auto& projection : projectedInputColumns_) {
    add(projection.inputChannel, !atEnd && !passThrough);
  }
  if (filter_) {
    for (const auto& projection : filterInputProjections_) {
      add(projection.inputChannel, true);
    }
  }
  if (channels.empty()) {
    return;
  }
  loadingLazyInput_ = true;
  auto clearLoading = folly::makeGuard([this] { loadingLazyInput_ = false; });
  Operator::ReclaimableSectionGuard guard(this);
  // Collections may share one-shot backing elements with a scalar channel
  // or a later input slice. Load those before any selective scalar load.
  // Even a final-batch projection that can be wrapped without loading may
  // reference backing positions outside a filter column's selected rows.
  for (const auto& projection : projectedInputColumns_) {
    const auto& vector = input_->childAt(projection.inputChannel);
    if (containsCollection(*vector->type())) {
      ensureLazyCollectionContents(vector);
      if (table_->numDistinct() == 0) {
        return;
      }
    }
  }
  for (const auto channel : channels) {
    ensureLazyCollectionContents(input_->childAt(channel));
    if (table_->numDistinct() == 0) {
      return;
    }
  }
  for (const auto channel : channels) {
    LazyVector::ensureLoadedRows(input_->childAt(channel), passingInputRows());
    if (table_->numDistinct() == 0) {
      break;
    }
  }
}

bool HashProbe::nonReclaimableState() const {
  return (state_ != ProbeOperatorState::kRunning &&
          state_ != ProbeOperatorState::kWaitForPeers) ||
      nonReclaimableSection_ || !canSpillTable();
}

void HashProbe::reclaim(
    uint64_t /*targetBytes*/,
    memory::MemoryReclaimer::Stats& stats) {
  if (!canReclaim() || !joinBridge_->canSpillHashTable()) {
    return;
  }
  const auto& task = operatorCtx_->task();
  BOLT_CHECK(task->pauseRequested());
  auto operators =
      task->findPeerOperators(operatorCtx_->driverCtx()->pipelineId, this);
  std::erase_if(operators, [](auto* op) {
    return static_cast<HashProbe*>(op)->joinBridge_ == nullptr;
  });

  // Validate all peers before advancing any iterator.
  bool hasMoreProbeInput = false;
  for (auto* op : operators) {
    auto* probe = static_cast<HashProbe*>(op);
    if (probe->table_ != table_ || probe->nonReclaimableState()) {
      ++stats.numNonReclaimableAttempts;
      RECORD_METRIC_VALUE(kMetricMemoryNonReclaimableCount);
      return;
    }
    hasMoreProbeInput |= probe->hasMoreInput();
  }

  for (auto* op : operators) {
    auto* probe = static_cast<HashProbe*>(op);
    if (!probe->loadingLazyInput_) {
      RuntimeStatWriterScopeGuard statsWriterGuard(probe);
      probe->spillOutput();
    }
    // A loader keeps its input and selected rows for re-probe. Discard the
    // old iterator and output buffers on every peer before clearing the table.
    probe->clearBuffers();
    probe->pool()->release();
  }

  // Probed flags must include matches from pending input before spilling the
  // build rows. If all input is exhausted, all remaining output is already
  // spilled and the table can simply be discarded.
  if (hasMoreProbeInput) {
    auto spilled = joinBridge_->spillHashTable(table_);
    const auto ids = toSpillPartitionIdSet(spilled.partitions);
    for (auto* op : operators) {
      static_cast<HashProbe*>(op)->setupInputSpiller(ids, spilled.hashBits);
    }
    joinBridge_->appendSpilledHashTablePartitions(
        std::move(spilled.partitions), spilled.hashBits);
  }

  table_->clear(true);
  for (auto* rows : table_->allRows()) {
    rows->pool()->release();
  }
}

void HashProbe::spillOutput() {
  const auto checkCancelled = [&] {
    BOLT_CHECK(
        !operatorCtx_->task()->isCancelled(), "Hash join probe cancelled");
  };
  checkCancelled();
  const bool spillBuildOutput =
      !hasMoreInput() && needLastProbe() && lastProber_;
  if (input_ == nullptr && !spillBuildOutput) {
    return;
  }
  Operator::NonReclaimableSectionGuard guard(this);
  auto config = spillConfig_.value();
  // Internal output replay needs framed batches and lossless timestamps.
  config.singlePartitionSerdeKind = isRegisteredVectorSerde() &&
          getVectorSerde()->kind() == VectorSerde::Kind::kPresto
      ? ""
      : "Presto";
  config.rowBasedSpillMode = common::RowBasedSpillMode::DISABLE;
  config.writeBufferSize = 0;
  std::unique_ptr<Spiller> outputSpiller;
  const auto spill = [&](const RowVectorPtr& output) {
    if (outputSpiller == nullptr) {
      outputSpiller = std::make_unique<Spiller>(
          Spiller::Type::kHashJoinProbe,
          outputType_,
          HashBitRange{},
          &config,
          config.maxFileSize);
      outputSpiller->setPartitionsSpilled({0});
    }
    for (const auto& child : output->children()) {
      child->loadedVector();
    }
    outputSpiller->spill(0, output);
  };
  for (;;) {
    checkCancelled();
    auto output = getOutputInternal(/*toSpillOutput=*/true);
    if (output != nullptr) {
      spill(output);
      continue;
    }
    if (input_ == nullptr) {
      break;
    }
    BOLT_CHECK(
        isRightSemiFilterJoin(joinType_) || isRightSemiProjectJoin(joinType_));
  }

  if (outputSpiller != nullptr) {
    spilledOutput_.emplace(outputSpiller->finishSpill());
    if (noMoreInput_) {
      Operator::recordSpillStats(outputSpiller->stats());
    } else {
      pendingOutputSpillStats_ += outputSpiller->stats();
    }
  }
}

RowVectorPtr HashProbe::readSpilledOutput() {
  if (spilledOutput_.has_value()) {
    spillOutputReader_ = spilledOutput_->createUnorderedReader(
        pool(), spillConfig_->spillUringEnabled);
    spilledOutput_.reset();
  }
  if (spillOutputReader_ == nullptr) {
    return nullptr;
  }
  RowVectorPtr output;
  if (spillOutputReader_->nextBatch(output)) {
    return output;
  }

  recordSpillReadStats(*spillOutputReader_);
  spillOutputReader_.reset();
  return nullptr;
}

void HashProbe::clearBuffers() {
  results_ = {};
  lastProbeIterator_.reset();
  nonSpillInputIndicesBuffer_.reset();
  spillInputIndicesBuffers_.clear();
  outputRowMapping_.reset();
  output_.reset();
  accumulatedRowMapping_.reset();
  accumulatedTableRows_.clear();
  filterTableInput_.reset();
  for (auto& result : filterResult_) {
    result.reset();
  }
  for (auto& result : filterTableResult_) {
    result.reset();
  }
  if (filter_) {
    if (auto* vectorPool = operatorCtx_->execCtx()->vectorPool()) {
      vectorPool->clear();
    }
    filter_->clearCache();
  }
}

void HashProbe::close() {
  releaseJoin();
  Operator::close();
}

void HashProbe::releaseJoin() {
  const bool wasRegistered =
      registeredProber_.exchange(false, std::memory_order_relaxed);
  auto bridge = std::move(joinBridge_);
  if (!bridge) {
    return;
  }
  if (wasRegistered && !operatorCtx_->task()->isCancelled()) {
    const bool leftInputUnread = !isFinished() && needLastProbe() &&
        (input_ != nullptr || hasMoreInput() || hasMoreSpillData());
    bridge->probeClosed(operatorCtx_->driverCtx()->driverId, leftInputUnread);
  }
  // Retirement is terminal even if the operator was waiting for the build or
  // its peers. Drop local references without mutating a shared cached table.
  state_ = ProbeOperatorState::kFinish;
  future_ = ContinueFuture::makeEmpty();
  input_.reset();
  Operator::clearDynamicFilters();
  spiller_.reset();
  matchFlagSpiller_.reset();
  table_.reset();
  spillInputReader_.reset();
  spilledOutput_.reset();
  spillOutputReader_.reset();
  spillMatchFlagReader_.reset();
  spillPartitionSet_.clear();
  spillInputPartitionIds_.clear();
  clearBuffers();
}

void HashProbe::updateAndSpillProbeMatchFlags(
    RowVectorPtr& matchFlag,
    vector_size_t size,
    bool doSpill) {
  BOLT_CHECK(matchFlag);
  auto& hits = lookup_->hits;
  BOLT_CHECK_EQ(hits.size(), size);
  auto flags = matchFlag->childAt(0)->as<FlatVector<bool>>();
  for (auto i = 0; i < size; ++i) {
    if (hits[i]) {
      flags->set(i, true);
    }
  }

  if (doSpill) {
    BOLT_CHECK(matchFlagSpiller_);
    matchFlagSpiller_->spill(0, matchFlag);
  }
}

void HashProbe::mergeAndSpillProbeMatchFlags() {
  BOLT_CHECK(
      accumulatedMatchFlag_ && tmpMatchFlagForFilter_ && matchFlagSpiller_);
  BOLT_CHECK(tmpMatchFlagForFilter_->size() == accumulatedMatchFlag_->size());
  auto size = tmpMatchFlagForFilter_->size();
  auto target = accumulatedMatchFlag_->childAt(0)
                    ->as<FlatVector<bool>>()
                    ->asRange()
                    .bits();
  auto right = tmpMatchFlagForFilter_->childAt(0)
                   ->as<FlatVector<bool>>()
                   ->asRange()
                   .bits();
  bits::orBits(
      const_cast<uint64_t*>(target), const_cast<uint64_t*>(right), 0, size);

  matchFlagSpiller_->spill(0, accumulatedMatchFlag_);
}

void HashProbe::resetHashTable() {
  if (registeredProber_.load(std::memory_order_relaxed)) {
    releaseJoin();
    pool()->release();
    return;
  }
  // [morsel] Under morsel-driven mode, not all drivers for a pipeline are
  // created at init phase, and the actual number of drivers might change
  // dynamically. Therefore, we cannot reset hash table once one hashProbe
  // operator finishes. Otherwise, the task might hang.
  // In mixed grouped execution mode, all split groups share a single
  // ungrouped HashJoinBridge, so we cannot reset the shared bridge when one
  // split group finishes probing.
  if (joinBridge_ &&
      operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()) == 1 &&
      !operatorCtx_->task()->isMixedExecutionModeHashJoin(
          operatorCtx_->driverCtx(), planNodeId()) &&
      isFinished() &&
      FOLLY_LIKELY(
          !operatorCtx_->driverCtx()->queryConfig().morselDrivenEnabled())) {
    table_.reset();
    joinBridge_->resetHashTable();
  }
}
} // namespace bytedance::bolt::exec
