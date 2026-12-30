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

#include "bolt/exec/HashBuild.h"
#include <boost/sort/pdqsort/pdqsort.hpp>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>
#include "bolt/common/base/Counters.h"
#include "bolt/common/base/Exceptions.h"
#include "bolt/common/base/HashBuildSpillStats.h"
#include "bolt/common/base/SpillConfig.h"
#include "bolt/common/base/StatsReporter.h"
#include "bolt/common/base/SuccinctPrinter.h"
#include "bolt/common/testutil/TestValue.h"
#include "bolt/exec/OperatorUtils.h"
#include "bolt/exec/RowContainer.h"
#include "bolt/exec/Spiller.h"
#include "bolt/exec/Task.h"
#include "bolt/expression/FieldReference.h"
using bytedance::bolt::common::testutil::TestValue;
namespace bytedance::bolt::exec {
namespace {
// A reusable hash table is shared across tasks; clearing it after probe would
// corrupt subsequent users. The cache config flag alone does not imply that a
// table is actually shared in Bolt.
bool canSpillHashJoin(
    const core::HashJoinNode& joinNode,
    const core::QueryConfig& queryConfig) {
  return joinNode.reusableHashTable() == nullptr &&
      joinNode.canSpill(queryConfig);
}

// Minimal spill configuration for a published hash table. Callbacks and the
// executor are rebound from the live task inside the spill callback instead of
// capturing the builder DriverCtx or a full SpillConfig.
struct PublishedTableSpillConfig {
  std::string fileNamePrefix;
  uint64_t maxFileSize;
  bool spillUringEnabled;
  uint64_t writeBufferSize;
  common::CompressionKind compressionKind;
  std::string fileCreateConfig;
  std::string singlePartitionSerdeKind;
  uint64_t maxSpillRunRows;
  common::RowBasedSpillMode rowBasedSpillMode;
  bool jitEnabled;
  bool needSetNextEqual;
  size_t aggBypassHTEqualNum;
};

// Map HashBuild 'state' to the corresponding driver blocking reason.
BlockingReason fromStateToBlockingReason(HashBuild::State state) {
  switch (state) {
    case HashBuild::State::kRunning:
      [[fallthrough]];
    case HashBuild::State::kFinish:
      return BlockingReason::kNotBlocked;
    case HashBuild::State::kYield:
      return BlockingReason::kYield;
    case HashBuild::State::kWaitForSpill:
      return BlockingReason::kWaitForSpill;
    case HashBuild::State::kWaitForBuild:
      return BlockingReason::kWaitForJoinBuild;
    case HashBuild::State::kWaitForProbe:
      return BlockingReason::kWaitForJoinProbe;
    default:
      BOLT_UNREACHABLE(HashBuild::stateName(state));
  }
}
} // namespace

HashBuild::HashBuild(
    int32_t operatorId,
    DriverCtx* driverCtx,
    std::shared_ptr<const core::HashJoinNode> joinNode)
    : Operator(
          driverCtx,
          nullptr,
          operatorId,
          joinNode->id(),
          "HashBuild",
          canSpillHashJoin(*joinNode, driverCtx->queryConfig())
              ? driverCtx->makeSpillConfig(operatorId)
              : std::nullopt),
      joinNode_(std::move(joinNode)),
      joinType_{joinNode_->joinType()},
      nullAware_{joinNode_->isNullAware()},
      joinBridge_(operatorCtx_->task()->getHashJoinBridgeLocked(
          operatorCtx_->driverCtx()->splitGroupId,
          planNodeId())),
      spillMemoryThreshold_(
          operatorCtx_->driverCtx()->queryConfig().joinSpillMemoryThreshold()),
      abandonBuildNoDupHashMinRows_(
          driverCtx->queryConfig().abandonBuildNoDupHashMinRows()),
      abandonBuildNoDupHashMinPct_(
          driverCtx->queryConfig().abandonBuildNoDupHashMinPct()),
      keyChannelMap_(joinNode_->rightKeys().size()),
      supportRangePartitionSkewed_(
          driverCtx->queryConfig().isHashJoinSkewedPartitionEnabled()),
      skewFileSizeRatioThreshold_(
          driverCtx->queryConfig().skewFileSizeRatioThreshold()),
      skewRowCountRatioThreshold_(
          driverCtx->queryConfig().skewRowCountRatioThreshold()),
      isDREnabled_(operatorCtx_->driverCtx()
                       ->queryConfig()
                       .isDataRetentionUpdateEnabled()) {
  BOLT_CHECK(pool()->trackUsage());
  BOLT_CHECK_NOT_NULL(joinBridge_);

  spillGroup_ = spillEnabled()
      ? operatorCtx_->task()->getSpillOperatorGroupLocked(
            operatorCtx_->driverCtx()->splitGroupId, planNodeId())
      : nullptr;

  if (isDREnabled_) {
    LOG(INFO) << __FUNCTION__ << ": isDREnabled_ = " << isDREnabled_;
  }
  joinBridge_->addBuilder();
  if (auto opaqueHashTable = joinNode_->reusableHashTable()) {
    TestValue::adjust("bytedance::bolt::exec::HashBuild::HashBuild", this);
    setReusableHashTable(opaqueHashTable);
    return;
  }

  auto inputType = joinNode_->sources()[1]->outputType();

  const auto numKeys = joinNode_->rightKeys().size();
  keyChannels_.reserve(numKeys);
  std::vector<std::string> names;
  names.reserve(inputType->size());
  std::vector<TypePtr> types;
  types.reserve(inputType->size());

  for (int i = 0; i < numKeys; ++i) {
    auto& key = joinNode_->rightKeys()[i];
    auto channel = exprToChannel(key.get(), inputType);
    keyChannelMap_[channel] = i;
    keyChannels_.emplace_back(channel);
    names.emplace_back(inputType->nameOf(channel));
    types.emplace_back(inputType->childAt(channel));
  }

  maxHashTableBucketCount_ =
      operatorCtx_->driverCtx()->queryConfig().maxHashTableSize();
  BOLT_CHECK(maxHashTableBucketCount_ > 1);

  dropDuplicates_ = canDropDuplicates(joinNode_);
  addRuntimeStat(
      "triggerDeduplicateInHashBuild", RuntimeCounter(dropDuplicates_ ? 1 : 0));

  // Identify the non-key build side columns and make a decoder for each.
  const int32_t numDependents = inputType->size() - numKeys;
  std::vector<std::string> dependentNames;
  std::vector<TypePtr> dependentTypes;

  hybridJoin_ = operatorCtx_->driverCtx()->queryConfig().hybridJoinEnabled() &&
      numDependents > 0 && !joinNode_->isLeftSemiFilterJoin() &&
      !joinNode_->isLeftSemiProjectJoin() && !joinNode_->isAntiJoin();
  scatteredMode_ = hybridJoin_ &&
      operatorCtx_->driverCtx()->queryConfig().hybridJoinScatteredModeEnabled();

  if (!dropDuplicates_ && numDependents > 0) {
    // Number of join keys (numKeys) may be less then number of input columns
    // (inputType->size()). In this case numDependents is negative and cannot be
    // used to call 'reserve'. This happens when we join different probe side
    // keys with the same build side key: SELECT * FROM t LEFT JOIN u ON t.k1 =
    // u.k AND t.k2 = u.k.
    dependentChannels_.reserve(numDependents);
    decoders_.reserve(numDependents);
    dependentNames.reserve(numDependents);
    dependentTypes.reserve(numDependents);
  }
  if (!dropDuplicates_) {
    // For left semi and anti join with no extra filter, hash table does not
    // store dependent columns.
    for (auto i = 0; i < inputType->size(); ++i) {
      if (keyChannelMap_.find(i) == keyChannelMap_.end()) {
        dependentChannels_.emplace_back(i);
        decoders_.emplace_back(std::make_unique<DecodedVector>());
        names.emplace_back(inputType->nameOf(i));
        types.emplace_back(inputType->childAt(i));
        dependentNames.emplace_back(inputType->nameOf(i));
        dependentTypes.emplace_back(inputType->childAt(i));
      }
    }
  }

  tableType_ = ROW(std::move(names), std::move(types));
  dependentTypes_ = ROW(std::move(dependentNames), std::move(dependentTypes));
  driverId_ = driverCtx->driverId;
  if (hybridJoin_) {
    BOLT_CHECK_LE(
        driverId_,
        255,
        "driverId {} exceeds maximum 255 for hybrid join mode",
        driverId_);
  }
  setupTable();
  setupSpiller();
  intermediateStateCleared_ = false;

  LOG(INFO) << name() << " HashBuild created for " << operatorCtx_->toString()
            << ", spill enabled: " << spillEnabled()
            << ", maxHashTableSize = " << maxHashTableBucketCount_
            << ", hybrid mode " << (hybridJoin_ ? "enabled" : "disabled")
            << ", scattered mode " << (scatteredMode_ ? "enabled" : "disabled");
}

void HashBuild::initialize() {
  Operator::initialize();

  if (reuseHashTable_) {
    return;
  }

  if (isAntiJoin(joinType_) && joinNode_->filter()) {
    setupFilterForAntiJoins(keyChannelMap_);
  }
}

void HashBuild::setupTable() {
  BOLT_CHECK_NULL(table_);

  const auto numKeys = keyChannels_.size();
  std::vector<std::unique_ptr<VectorHasher>> keyHashers;
  keyHashers.reserve(numKeys);
  for (vector_size_t i = 0; i < numKeys; ++i) {
    keyHashers.emplace_back(
        VectorHasher::create(tableType_->childAt(i), keyChannels_[i]));
  }

  const auto numDependents = tableType_->size() - numKeys;
  std::vector<TypePtr> dependentTypes;
  dependentTypes.reserve(numDependents);
  for (int i = numKeys; i < tableType_->size(); ++i) {
    dependentTypes.emplace_back(tableType_->childAt(i));
  }
  auto& queryConfig = operatorCtx_->driverCtx()->queryConfig();
  const bool simdHashTableEnabled = queryConfig.simdHashTableEnabled();
  if (joinNode_->isRightJoin() || joinNode_->isFullJoin() ||
      joinNode_->isRightSemiProjectJoin()) {
    // Do not ignore null keys.
    table_ = HashTable<false>::createForJoin(
        std::move(keyHashers),
        dependentTypes,
        isDREnabled_ ? false : true, // allowDuplicates
        true, // hasProbedFlag
        isDREnabled_ ? BaseHashTable::HashMode::kHash
                     : BaseHashTable::HashMode::kArray,
        queryConfig.minTableRowsForParallelJoinBuild(),
        pool(),
        queryConfig.enableJitRowEqVectors(),
        hybridJoin_,
        queryConfig.useMonoAlloc(),
        simdHashTableEnabled);
  } else {
    // Right semi join needs to tag build rows that were probed.
    const bool needProbedFlag = joinNode_->isRightSemiFilterJoin();
    if (isLeftNullAwareJoinWithFilter(joinNode_)) {
      // We need to check null key rows in build side in case of null-aware anti
      // or left semi project join with filter set.
      table_ = HashTable<false>::createForJoin(
          std::move(keyHashers),
          dependentTypes,
          isDREnabled_ ? false : !dropDuplicates_, // allowDuplicates
          needProbedFlag, // hasProbedFlag
          isDREnabled_ ? BaseHashTable::HashMode::kHash
                       : BaseHashTable::HashMode::kArray,
          queryConfig.minTableRowsForParallelJoinBuild(),
          pool(),
          queryConfig.enableJitRowEqVectors(),
          hybridJoin_,
          queryConfig.useMonoAlloc(),
          simdHashTableEnabled);
    } else {
      // Ignore null keys
      table_ = HashTable<true>::createForJoin(
          std::move(keyHashers),
          dependentTypes,
          isDREnabled_ ? false : !dropDuplicates_, // allowDuplicates
          needProbedFlag, // hasProbedFlag
          isDREnabled_ ? BaseHashTable::HashMode::kHash
                       : BaseHashTable::HashMode::kArray,
          queryConfig.minTableRowsForParallelJoinBuild(),
          pool(),
          queryConfig.enableJitRowEqVectors(),
          hybridJoin_,
          queryConfig.useMonoAlloc(),
          simdHashTableEnabled);
    }
  }
  lookup_ = std::make_unique<HashLookup>(
      table_->hashers(), queryConfig.enableJitRowEqVectors());
  lookup_->reset(1);
  analyzeKeys_ = table_->hashMode() != BaseHashTable::HashMode::kHash;

  if (hybridJoin_) {
    table_->hybridData()->setId(static_cast<uint8_t>(driverId_));
    // Initialize allContainers_ with itself so spilling can work before table
    // merge.
    std::unordered_map<uint8_t, HybridContainer*> selfContainer;
    selfContainer[static_cast<uint8_t>(driverId_)] = table_->hybridData();
    table_->hybridData()->setAllContainers(selfContainer);
    // Set reorder flag from query config - can be disabled for deterministic
    // testing.
    table_->hybridData()->setReorderEnabled(
        queryConfig.hybridJoinReorderEnabled());
    // Set scattered mode - in scattered mode, payload batches are kept separate
    // and rowId encodes (batchId, rowInBatch) instead of global row index.
    table_->hybridData()->setScatteredModeEnabled(scatteredMode_);
  }
}

void HashBuild::setReusableHashTable(
    std::shared_ptr<core::OpaqueHashTable> opaqueHashTable) {
  LOG(INFO) << "Enter setReusableHashTable!";
  BOLT_USER_CHECK(
      !joinNode_->isRightJoin() && !joinNode_->isFullJoin() &&
          !joinNode_->isRightSemiFilterJoin() &&
          !joinNode_->isRightSemiProjectJoin(),
      "Reusable hash table is not supported for join types that require "
      "build-side probed flags");
  reuseHashTable_ = true;
  joinBridge_->start();
  setState(State::kFinish);

  if (joinNode_->joinHasNullKeys() && isAntiJoin(joinType_) && nullAware_ &&
      !joinNode_->filter()) {
    joinBridge_->setAntiJoinHasNullKeys();
    return;
  }

  auto reusableHashTable =
      std::reinterpret_pointer_cast<exec::BaseHashTable>(opaqueHashTable);

  joinBridge_->setHashTable(
      std::move(reusableHashTable), {}, joinNode_->joinHasNullKeys(), nullptr);
  LOG(INFO) << "setReusableHashTable success!";
}

void HashBuild::setupSpiller(
    SpillPartition* spillPartition,
    uint64_t maxPartitionRowCount) {
  BOLT_CHECK_NULL(spiller_);
  BOLT_CHECK_NULL(spillInputReader_);

  if (!spillEnabled()) {
    return;
  }

  const bool preserveProbedFlags = spillPartition != nullptr &&
      !spillPartition->files().empty() &&
      spillPartition->files().front().type->size() == tableType_->size() + 1;
  const auto& spillConfig = spillConfig_.value();
  bool canUseRowBasedSpill = joinBridge_->numBuilders() == 1 &&
      operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()) == 1 &&
      !hybridJoin_; // Disable row-based spill for hybrid join mode
  if (canUseRowBasedSpill) {
    *const_cast<common::RowBasedSpillMode*>(&spillConfig.rowBasedSpillMode) =
        common::strToRowBasedSpillMode(
            operatorCtx_->driverCtx()->queryConfig().rowBasedSpillMode());
    canUseRowBasedSpill =
        spillConfig.rowBasedSpillMode != common::RowBasedSpillMode::DISABLE;
    if (canUseRowBasedSpill) {
      rowFormatInfo_ = std::make_shared<RowFormatInfo>(
          table_->rows(),
          spillConfig.rowBasedSpillMode ==
              common::RowBasedSpillMode::COMPRESSION);

      LOG(INFO) << name() << " HashBuild Setup rowBasedSpillMode "
                << operatorCtx_->driverCtx()->queryConfig().rowBasedSpillMode()
                << " for " << operatorCtx_->toString();
    }
  }

  HashBitRange hashBits(
      spillConfig.startPartitionBit,
      spillConfig.startPartitionBit + spillConfig.joinPartitionBits);
  if (spillPartition == nullptr) {
    if (isFirstSpill_) {
      spillGroup_->addOperator(
          *this,
          operatorCtx_->driver()->shared_from_this(),
          [&](const std::vector<Operator*>& operators) {
            runSpill(operators);
          });
    }
    offsetTojoinBits_[spillConfig.startPartitionBit] =
        spillConfig.joinPartitionBits;
  } else {
    LOG(INFO) << name() << " HashBuild Setup reader to read spilled input from "
              << spillPartition->toString()
              << ", memory pool: " << pool()->name();

    restoringRangePartition_ = spillPartition->id().isSubRangePartiton();
    spillInputReader_ = spillPartition->createUnorderedReader(
        pool(), spillConfig.spillUringEnabled, canUseRowBasedSpill);

    const auto bitOffset = spillPartition->id().partitionBitOffset();
    auto search = offsetTojoinBits_.find(bitOffset);
    BOLT_CHECK(search != offsetTojoinBits_.end());

    const auto partitionBits = search->second;
    const auto startBit = bitOffset + partitionBits;

    if (hasBeenCalculated_.find(startBit) == hasBeenCalculated_.end()) {
      calculateJoinBits<true>(64 - startBit, maxPartitionRowCount);
      offsetTojoinBits_.emplace(startBit, spillConfig.joinRepartitionBits);
      hasBeenCalculated_.insert(startBit);
    }

    // Disable spilling if exceeding the max spill level and the query might run
    // out of memory if the restored partition still can't fit in memory.
    if (spillConfig.exceedJoinSpillLevelLimit(offsetTojoinBits_)) {
      RECORD_METRIC_VALUE(kMetricMaxSpillLevelExceededCount);
      LOG(WARNING) << "Exceeded spill level limit: "
                   << spillConfig.maxSpillLevel
                   << ", and disable spilling for memory pool: "
                   << pool()->name();
      exceededMaxSpillLevelLimit_ = true;
      return;
    }
    hashBits =
        HashBitRange(startBit, startBit + spillConfig.joinRepartitionBits);
  }

  bool firstLevelSpill = (hashBits.begin() == spillConfig.startPartitionBit);
  spiller_ = std::make_unique<Spiller>(
      Spiller::Type::kHashJoinBuild,
      table_->rows(),
      tableType_,
      std::move(hashBits),
      &spillConfig,
      spillConfig.maxFileSize,
      (firstLevelSpill && supportSkewPartition() &&
       joinBridge_->numBuilders() == 1 &&
       operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()) == 1),
      preserveProbedFlags);
  spiller_->setSpillConfig(&spillConfig);
  spiller_->setSkewThreshold(
      skewFileSizeRatioThreshold_, skewRowCountRatioThreshold_);

  // Enable hybrid mode for spiller if hybrid join is enabled.
  // Works for both initial spill and repartition spill during restoration.
  if (hybridJoin_ && table_->hybridData()) {
    spiller_->setHybridMode(true, table_->hybridData());
  }

  const int32_t numPartitions = spiller_->hashBits().numPartitions();
  spillLevel_ = spillConfig.joinSpillLevel(offsetTojoinBits_);
  spillInputIndicesBuffers_.resize(numPartitions);
  rawSpillInputIndicesBuffers_.resize(numPartitions);
  numSpillInputs_.resize(numPartitions, 0);
  spillChildVectors_.resize(tableType_->size());
}

bool HashBuild::isInputFromSpill() const {
  return spillInputReader_ != nullptr;
}

RowTypePtr HashBuild::inputType() const {
  return isInputFromSpill() ? tableType_
                            : joinNode_->sources()[1]->outputType();
}

void HashBuild::setupFilterForAntiJoins(
    const folly::F14FastMap<column_index_t, column_index_t>& keyChannelMap) {
  BOLT_DCHECK(
      std::is_sorted(dependentChannels_.begin(), dependentChannels_.end()));

  ExprSet exprs({joinNode_->filter()}, operatorCtx_->execCtx());
  BOLT_DCHECK_EQ(exprs.exprs().size(), 1);
  const auto& expr = exprs.expr(0);
  filterPropagatesNulls_ = expr->propagatesNulls();
  if (filterPropagatesNulls_) {
    const auto inputType = joinNode_->sources()[1]->outputType();
    for (const auto& field : expr->distinctFields()) {
      const auto index = inputType->getChildIdxIfExists(field->field());
      if (!index.has_value()) {
        continue;
      }
      auto keyIter = keyChannelMap.find(*index);
      if (keyIter != keyChannelMap.end()) {
        keyFilterChannels_.push_back(keyIter->second);
      } else {
        auto dependentIter = std::lower_bound(
            dependentChannels_.begin(), dependentChannels_.end(), *index);
        BOLT_DCHECK(
            dependentIter != dependentChannels_.end() &&
            *dependentIter == *index);
        dependentFilterChannels_.push_back(
            dependentIter - dependentChannels_.begin());
      }
    }
  }
}

void HashBuild::removeInputRowsForAntiJoinFilter() {
  bool changed = false;
  auto* rawActiveRows = activeRows_.asMutableRange().bits();
  auto removeNulls = [&](DecodedVector& decoded) {
    if (decoded.mayHaveNulls()) {
      changed = true;
      // NOTE: the true value of a raw null bit indicates non-null so we AND
      // 'rawActiveRows' with the raw bit.
      bits::andBits(
          rawActiveRows, decoded.nulls(&activeRows_), 0, activeRows_.end());
    }
  };
  for (auto channel : keyFilterChannels_) {
    removeNulls(table_->hashers()[channel]->decodedVector());
  }
  for (auto channel : dependentFilterChannels_) {
    removeNulls(*decoders_[channel]);
  }
  if (changed) {
    activeRows_.updateBounds();
  }
}

// add spilled Rows
void HashBuild::addSpilledRowInput(std::vector<char*>& rows, uint32_t size) {
  if (rows.empty()) {
    return;
  }
  // TODO: support directly respill rows read from spiller
  // now direct copy spilled rows to table, increase the risic of OOM

  // even though ensureInputFits return false, we still need to spill rows
  ensureInputFits(input_, {&rows, size});
  auto spillStep = 1024;
  auto container = table_->rows();
  for (auto id = 0; id < rows.size(); id += spillStep) {
    auto step = std::min<int>(spillStep, rows.size() - id);
    activeRows_.resize(step);
    activeRows_.setAll();
    for (auto j = id; j < id + step; ++j) {
      container->copySerializedRow(rows[j], rowFormatInfo_.get());
    }
    spillRowBasedInput();
  }
}

void HashBuild::addInput(RowVectorPtr input) {
  checkRunning();

  if (!ensureInputFits(input, {nullptr, 0})) {
    BOLT_CHECK_NOT_NULL(input_);
    BOLT_CHECK(future_.valid());
    return;
  }

  BOLT_TEST_ADJUST("bytedance::bolt::exec::HashBuild::addInput", this);

  activeRows_.resize(input->size());
  activeRows_.setAll();

  auto& hashers = table_->hashers();

  for (auto i = 0; i < hashers.size(); ++i) {
    auto key = input->childAt(hashers[i]->channel())->loadedVector();
    hashers[i]->decode(*key, activeRows_);
  }

  // Update statistics for null keys in join operator.
  // We use activeRows_ to store which rows have some null keys,
  // and reset it after using it.
  // Only process when input is not spilled, to avoid overcounting.
  if (!isInputFromSpill()) {
    auto lockedStats = stats_.wlock();
    deselectRowsWithNulls(hashers, activeRows_);
    lockedStats->numNullKeys +=
        activeRows_.size() - activeRows_.countSelected();
    activeRows_.setAll();
  }

  if (!isRightJoin(joinType_) && !isFullJoin(joinType_) &&
      !isRightSemiProjectJoin(joinType_) &&
      !isLeftNullAwareJoinWithFilter(joinNode_)) {
    deselectRowsWithNulls(hashers, activeRows_);
    if (nullAware_ && !joinHasNullKeys_ &&
        activeRows_.countSelected() < input->size()) {
      joinHasNullKeys_ = true;
    }
  } else if (nullAware_ && !joinHasNullKeys_) {
    for (auto& hasher : hashers) {
      auto& decoded = hasher->decodedVector();
      if (decoded.mayHaveNulls()) {
        auto* nulls = decoded.nulls(&activeRows_);
        if (nulls && bits::countNulls(nulls, 0, activeRows_.end()) > 0) {
          joinHasNullKeys_ = true;
          break;
        }
      }
    }
  }

  for (auto i = 0; i < dependentChannels_.size(); ++i) {
    decoders_[i]->decode(
        *input->childAt(dependentChannels_[i])->loadedVector(), activeRows_);
  }

  if (isAntiJoin(joinType_) && joinNode_->filter()) {
    if (filterPropagatesNulls_) {
      removeInputRowsForAntiJoinFilter();
    }
  } else if (isAntiJoin(joinType_) && nullAware_ && joinHasNullKeys_) {
    // Null-aware anti join with no extra filter returns no rows if build side
    // has nulls in join keys. Hence, we can stop processing on first null.
    noMoreInput();
    return;
  }
  if (spillEnabled()) {
    if (spillConfig_->rowBasedSpillMode != common::RowBasedSpillMode::DISABLE) {
      spillRowBasedInput(); // spill previous input rows in hash tables.
    } else {
      spillInput(input);
    }
  }

  if (!activeRows_.hasSelections()) {
    return;
  }

  numInputRows_ += activeRows_.countSelected();

  if (dropDuplicates_ && !abandonBuildNoDupHash_) {
    const bool abandonEarly = abandonBuildNoDupHashEarly(table_->numDistinct());
    if (abandonEarly) {
      // The hash table is no longer directly constructed in addInput. The data
      // that was previously inserted into the hash table is already in the
      // RowContainer.
      addRuntimeStat("earlyAbandonDeduplicateInHashBuild", RuntimeCounter(1));
      abandonBuildNoDupHash_ = true;
      table_->joinTableMayHaveDuplicates();
    } else {
      // Before this step, all rows containing null keys that need to be
      // excluded have already been excluded. The ignoreNullKeys parameter is
      // no longer effective.
      table_->prepareForGroupProbe(
          *lookup_,
          input,
          activeRows_,
          false,
          BaseHashTable::kNoSpillInputStartPartitionBit);
      if (lookup_->rows.empty()) {
        return;
      }
      table_->groupProbe(*lookup_);
      spillRowBasedInput();
      return;
    }
  }

  if (analyzeKeys_ && hashes_.size() < activeRows_.end()) {
    hashes_.resize(activeRows_.end());
  }

  // As long as analyzeKeys is true, we keep running the keys through
  // the Vectorhashers so that we get a possible mapping of the keys
  // to small ints for array or normalized key. When mayUseValueIds is
  // false for the first time we stop. We do not retain the value ids
  // since the final ones will only be known after all data is
  // received.
  for (auto& hasher : hashers) {
    // TODO: Load only for active rows, except if right/full outer join.
    if (analyzeKeys_) {
      hasher->computeValueIds(activeRows_, hashes_);
      analyzeKeys_ = hasher->mayUseValueIds();
    }
  }
  const bool hasSpilledProbedFlags =
      isInputFromSpill() && input->childrenSize() == tableType_->size() + 1;
  DecodedVector spilledProbedFlags;
  if (hasSpilledProbedFlags) {
    spilledProbedFlags.decode(*input->childAt(tableType_->size()), activeRows_);
  }
  auto rows = table_->rows();
  auto nextOffset = rows->nextOffset();

  if (hybridJoin_) {
    // Get batch/row info before processing
    auto batchId = table_->hybridData()->getNumBatches(); // for scattered mode
    auto baseRow = table_->hybridData()->getNumRows(); // for coalesced mode

    activeRows_.applyToSelected([&](auto rowIndex) {
      char* newRow = rows->newRow();
      if (nextOffset) {
        *reinterpret_cast<char**>(newRow + nextOffset) = nullptr;
      }
      // Store the columns for each row in sequence. At probe time
      // strings of the row will probably be in consecutive places, so
      // reading one will prime the cache for the next.
      for (auto i = 0; i < hashers.size(); ++i) {
        rows->store(hashers[i]->decodedVector(), rowIndex, newRow, i);
      }
      // Store RowId - encoding depends on mode
      uint64_t encodedId;
      if (scatteredMode_) {
        // Scattered mode: rowId = (batchId << 32) | rowInBatch
        // driverId stored in top 8 bits, remaining 56 bits for
        // batchId+rowInBatch
        BOLT_CHECK_LT(batchId, (1u << 24));
        encodedId = (static_cast<uint64_t>(driverId_) << 56) |
            ((static_cast<uint64_t>(batchId) << 32) | rowIndex);
      } else {
        // Coalesced mode: rowId = global row index
        encodedId = (static_cast<uint64_t>(driverId_)
                     << 56) | // top 8 bits: driverId [0, 255]
            (static_cast<uint64_t>(rowIndex + baseRow) & ((1ULL << 56) - 1));
      }
      rows->storeSingleRowId(encodedId, newRow);
    });
    auto payloadInput = wrapColumns(
        input->as<RowVector>(), dependentChannels_, dependentTypes_, pool());
    table_->hybridData()->addPayload(std::move(payloadInput));
  } else {
    activeRows_.applyToSelected([&](auto rowIndex) {
      char* newRow = rows->newRow();
      if (hasSpilledProbedFlags && spilledProbedFlags.valueAt<bool>(rowIndex)) {
        rows->setProbedFlag(&newRow, 1);
      }
      if (nextOffset) {
        *reinterpret_cast<char**>(newRow + nextOffset) = nullptr;
      }
      // Store the columns for each row in sequence. At probe time
      // strings of the row will probably be in consecutive places, so
      // reading one will prime the cache for the next.
      for (auto i = 0; i < hashers.size(); ++i) {
        rows->store(hashers[i]->decodedVector(), rowIndex, newRow, i);
      }
      for (auto i = 0; i < dependentChannels_.size(); ++i) {
        rows->store(*decoders_[i], rowIndex, newRow, i + hashers.size());
      }
    });
  }
  spillRowBasedInput();
}

bool HashBuild::ensureInputFits(RowVectorPtr& input, SpilledRows spilledRows) {
  // NOTE: we don't need memory reservation if all the partitions are spilling
  // as we spill all the input rows to disk directly.
  // if during restore range partition, do no allow spilling
  if (!spillEnabled() || spiller_ == nullptr || spiller_->isAllSpilled() ||
      restoringRangePartition_) {
    return true;
  }

  // NOTE: we simply reserve memory all inputs even though some of them are
  // spilling directly. It is okay as we will accumulate the extra reservation
  // in the operator's memory pool, and won't make any new reservation if there
  // is already sufficient reservations.
  if (!reserveMemory(input, spilledRows)) {
    if (isFirstSpill_) {
      isFirstSpill_ = false;
      if (calculateJoinBits<false>()) {
        spiller_.reset();
        setupSpiller();
      }
      spiller_->setMemoryUsedTriggered(pool()->currentBytes());
      auto* spillConf = const_cast<common::SpillConfig*>(spillConfig());
      operatorCtx_->adjustSpillCompressionKind(spillConf);
    }
    if (!requestSpill(input)) {
      return false;
    }
  } else {
    // Check if any other peer operator has requested group spill.
    if (waitSpill(input)) {
      return false;
    }
  }
  return true;
}

bool HashBuild::reserveMemory(
    const RowVectorPtr& input,
    SpilledRows spilledRows) {
  BOLT_CHECK(spillEnabled());

  Operator::ReclaimableSectionGuard guard(this);
  numSpillRows_ = 0;
  numSpillBytes_ = 0;

  auto* rows = table_->rows();
  const auto numRows = rows->numRows();

  auto [freeRows, outOfLineFreeBytes] = rows->freeSpace();
  const auto outOfLineBytes = rows->variableWidthUsedBytes();
  const auto outOfLineBytesPerRow =
      std::max<uint64_t>(1, numRows == 0 ? 0 : outOfLineBytes / numRows);
  const auto currentUsage = pool()->currentBytes();

  if (numRows != 0) {
    // Test-only spill path.
    if (testingTriggerSpill()) {
      numSpillRows_ = std::max<int64_t>(1, numRows / 10);
      numSpillBytes_ = numSpillRows_ * outOfLineBytesPerRow;
      return false;
    }

    // We check usage from the parent pool to take peers' allocations into
    // account.
    auto nodeUsage = pool()->currentBytes();
    // For hybrid join without scattered mode, include payload memory that
    // is not tracked by the pool but will be needed during coalesceBatches().
    if (hybridJoin_ && table_->hybridData() && !scatteredMode_) {
      nodeUsage += table_->hybridData()->payloadMemoryBytes();
    }
    if (spillMemoryThreshold_ != 0 && nodeUsage > spillMemoryThreshold_) {
      const int64_t bytesToSpill =
          nodeUsage * spillConfig()->spillableReservationGrowthPct / 100;
      numSpillRows_ = std::max<int64_t>(
          1, bytesToSpill / (rows->fixedRowSize() + outOfLineBytesPerRow));
      numSpillBytes_ = numSpillRows_ * outOfLineBytesPerRow;
      return false;
    }
  }
  bool rowBasedSpill = spilledRows.rows != nullptr;

  auto inputBytes =
      rowBasedSpill ? spilledRows.size : input->estimateFlatSize();
  auto inputNum = rowBasedSpill ? spilledRows.rows->size() : input->size();

  const auto minReservationBytes =
      currentUsage * spillConfig_->minSpillableReservationPct / 100;
  const auto availableReservationBytes = pool()->availableReservation();
  const auto tableIncrementBytes = table_->hashTableSizeIncrease(inputNum);
  const int64_t flatBytes = inputBytes;
  const auto rowContainerIncrementBytes = numRows == 0
      ? flatBytes * 2
      : rows->sizeIncrement(inputNum, outOfLineBytes > 0 ? flatBytes * 2 : 0);
  const auto incrementBytes = rowContainerIncrementBytes + tableIncrementBytes;

  // First to check if we have sufficient minimal memory reservation.
  if (availableReservationBytes >= minReservationBytes) {
    if (freeRows > inputNum &&
        (outOfLineBytes == 0 || outOfLineFreeBytes >= flatBytes)) {
      // Enough free rows for input rows and enough variable length free
      // space for the flat size of the whole vector. If outOfLineBytes
      // is 0 there is no need for variable length space.
      return true;
    }

    // If there is variable length data we take the flat size of the
    // input as a cap on the new variable length data needed. There must be at
    // least 2x the increments in reservation.
    if (pool()->availableReservation() > 2 * incrementBytes) {
      return true;
    }
  }

  // Check if we can increase reservation. The increment is the larger of
  // twice the maximum increment from this input and
  // 'spillableReservationGrowthPct_' of the current reservation.
  const auto targetIncrementBytes = std::max<int64_t>(
      incrementBytes * 2,
      currentUsage * spillConfig_->spillableReservationGrowthPct / 100);

  if (pool()->maybeReserve(targetIncrementBytes)) {
    return true;
  }

  LOG(WARNING) << name() << " Failed to reserve "
               << succinctBytes(targetIncrementBytes) << " for memory pool "
               << pool()->name()
               << ", usage: " << succinctBytes(pool()->currentBytes())
               << ", reservation: " << succinctBytes(pool()->reservedBytes());
  return true;
}

void HashBuild::spillRowBasedInput() {
  if (!spillEnabled() ||
      spillConfig_->rowBasedSpillMode == common::RowBasedSpillMode::DISABLE ||
      spiller_ == nullptr || !spiller_->isAnySpilled() ||
      !activeRows_.hasSelections() || spiller_->container()->numRows() == 0) {
    return;
  }
  spiller_->spill();
  table_->clear();
  pool()->release();
  activeRows_.clearAll();
}

void HashBuild::spillInput(const RowVectorPtr& input) {
  BOLT_CHECK_EQ(input->size(), activeRows_.size());

  if (!spillEnabled() ||
      spillConfig_->rowBasedSpillMode != common::RowBasedSpillMode::DISABLE ||
      spiller_ == nullptr || !spiller_->isAnySpilled() ||
      !activeRows_.hasSelections()) {
    return;
  }

  const auto numInput = input->size();
  prepareInputIndicesBuffers(numInput, spiller_->spilledPartitionSet());
  computeSpillPartitions(input);

  vector_size_t numSpillInputs = 0;
  for (auto row = 0; row < numInput; ++row) {
    const auto partition = spillPartitions_[row];
    if (FOLLY_UNLIKELY(!activeRows_.isValid(row))) {
      continue;
    }
    if (!spiller_->isSpilled(partition)) {
      continue;
    }
    activeRows_.setValid(row, false);
    ++numSpillInputs;
    rawSpillInputIndicesBuffers_[partition][numSpillInputs_[partition]++] = row;
  }
  if (numSpillInputs == 0) {
    return;
  }

  maybeSetupSpillChildVectors(input);

  for (uint32_t partition = 0; partition < numSpillInputs_.size();
       ++partition) {
    const int numInputs = numSpillInputs_[partition];
    if (numInputs == 0) {
      continue;
    }
    BOLT_CHECK(spiller_->isSpilled(partition));
    spillPartition(
        partition, numInputs, spillInputIndicesBuffers_[partition], input);
  }
  activeRows_.updateBounds();
}

void HashBuild::maybeSetupSpillChildVectors(const RowVectorPtr& input) {
  if (isInputFromSpill()) {
    return;
  }
  int32_t spillChannel = 0;
  for (const auto& channel : keyChannels_) {
    spillChildVectors_[spillChannel++] = input->childAt(channel);
  }
  for (const auto& channel : dependentChannels_) {
    spillChildVectors_[spillChannel++] = input->childAt(channel);
  }
}

void HashBuild::prepareInputIndicesBuffers(
    vector_size_t numInput,
    const SpillPartitionNumSet& spillPartitions) {
  const auto maxIndicesBufferBytes = numInput * sizeof(vector_size_t);
  for (const auto& partition : spillPartitions) {
    if (spillInputIndicesBuffers_[partition] == nullptr ||
        (spillInputIndicesBuffers_[partition]->size() <
         maxIndicesBufferBytes)) {
      spillInputIndicesBuffers_[partition] = allocateIndices(numInput, pool());
      rawSpillInputIndicesBuffers_[partition] =
          spillInputIndicesBuffers_[partition]->asMutable<vector_size_t>();
    }
  }
  std::fill(numSpillInputs_.begin(), numSpillInputs_.end(), 0);
}

void HashBuild::computeSpillPartitions(const RowVectorPtr& input) {
  if (hashes_.size() < activeRows_.end()) {
    hashes_.resize(activeRows_.end());
  }
  const auto& hashers = table_->hashers();
  for (auto i = 0; i < hashers.size(); ++i) {
    auto& hasher = hashers[i];
    if (hasher->channel() != kConstantChannel) {
      hashers[i]->hash(activeRows_, i > 0, hashes_);
    } else {
      hashers[i]->hashPrecomputed(activeRows_, i > 0, hashes_);
    }
  }

  spillPartitions_.resize(input->size());
  for (auto i = 0; i < spillPartitions_.size(); ++i) {
    spillPartitions_[i] = spiller_->hashBits().partition(hashes_[i]);
  }
}

void HashBuild::spillPartition(
    uint32_t partition,
    vector_size_t size,
    const BufferPtr& indices,
    const RowVectorPtr& input) {
  BOLT_DCHECK(spillEnabled());

  if (isInputFromSpill()) {
    spiller_->spill(partition, wrapAndCombineDict(size, indices, input));
  } else {
    spiller_->spill(
        partition,
        wrapAndCombineDict(
            size, indices, tableType_, spillChildVectors_, input->pool()));
  }
}

bool HashBuild::requestSpill(RowVectorPtr& input) {
  BOLT_CHECK_GT(numSpillRows_, 0);
  BOLT_CHECK_GT(numSpillBytes_, 0);

  // If all the partitions have been spilled, then nothing to spill.
  if (spiller_->isAllSpilled()) {
    return true;
  }

  input_ = std::move(input);
  if (spillGroup_->requestSpill(*this, future_)) {
    BOLT_CHECK(future_.valid());
    setState(State::kWaitForSpill);
    return false;
  }
  input = std::move(input_);
  return true;
}

bool HashBuild::waitSpill(RowVectorPtr& input) {
  if (!spillGroup_->needSpill()) {
    return false;
  }

  if (spillGroup_->waitSpill(*this, future_)) {
    BOLT_CHECK(future_.valid());
    input_ = std::move(input);
    setState(State::kWaitForSpill);
    return true;
  }
  return false;
}

void HashBuild::runSpill(const std::vector<Operator*>& spillOperators) {
  BOLT_CHECK(spillEnabled());
  BOLT_CHECK(!spiller_->state().isAllPartitionSpilled());

  uint64_t targetRows = 0;
  uint64_t targetBytes = 0;
  for (auto& spillOp : spillOperators) {
    HashBuild* build = dynamic_cast<HashBuild*>(spillOp);
    BOLT_CHECK_NOT_NULL(build);
    build->addAndClearSpillTarget(targetRows, targetBytes);
  }
  BOLT_CHECK_GT(targetRows, 0);
  BOLT_CHECK_GT(targetBytes, 0);

  // TODO: consider to offload the partition spill processing to an executor to
  // run in parallel.
  for (auto& spillOp : spillOperators) {
    HashBuild* build = dynamic_cast<HashBuild*>(spillOp);
    // Coalesce batches before spilling to ensure hybrid data is properly laid
    // out. Skip in scattered mode - batches are kept separate.
    if (build->hybridJoin_ && build->table_->hybridData() &&
        !build->scatteredMode_) {
      build->table_->hybridData()->coalesceBatches();
    }
    build->spiller_->spill();
    build->table_->clear();
    build->pool()->release();
  }
}

void HashBuild::addAndClearSpillTarget(uint64_t& numRows, uint64_t& numBytes) {
  numRows += numSpillRows_;
  numSpillRows_ = 0;
  numBytes += numSpillBytes_;
  numSpillBytes_ = 0;
}

void HashBuild::noMoreInput() {
  if (reuseHashTable_) {
    return;
  }

  checkRunning();

  if (noMoreInput_) {
    return;
  }
  Operator::noMoreInput();

  noMoreInputInternal();
}

void HashBuild::noMoreInputInternal() {
  // Coalesce batches in this driver's HybridContainer before merging with
  // peers. This handles both the normal path (from noMoreInput) and spill
  // restore path (from processSpillInput). Each driver does this independently.
  // Skip in scattered mode - we keep batches separate.
  if (hybridJoin_ && table_->hybridData() && !scatteredMode_) {
    table_->hybridData()->coalesceBatches();
  }

  if (spillEnabled()) {
    spillGroup_->operatorStopped(*this);
  }

  if (!finishHashBuild()) {
    return;
  }

  postHashBuildProcess();

  recordHashBuildSpillStats();
}

bool HashBuild::finishHashBuild() {
  checkRunning();

  // Release the unused memory reservation before building the merged join
  // table.
  pool()->release();

  std::vector<ContinuePromise> promises;
  std::vector<std::shared_ptr<Driver>> peers;
  // The last Driver to hit HashBuild::finish gathers the data from
  // all build Drivers and hands it over to the probe side. At this
  // point all build Drivers are continued and will free their
  // state. allPeersFinished is true only for the last Driver of the
  // build pipeline.
  if (!operatorCtx_->task()->allPeersFinished(
          planNodeId(), operatorCtx_->driver(), &future_, promises, peers)) {
    setState(State::kWaitForBuild);
    return false;
  }

  BOLT_TEST_ADJUST("bytedance::bolt::exec::HashBuild::finishHashBuild", this);

  auto promisesGuard = folly::makeGuard([&]() {
    // Realize the promises so that the other Drivers (which were not
    // the last to finish) can continue from the barrier and finish.
    peers.clear();
    for (auto& promise : promises) {
      promise.setValue();
    }
  });

  if (joinHasNullKeys_ && isAntiJoin(joinType_) && nullAware_ &&
      !joinNode_->filter()) {
    joinBridge_->setAntiJoinHasNullKeys();
    return true;
  }

  std::vector<HashBuild*> otherBuilds;
  otherBuilds.reserve(peers.size());
  uint64_t numRows = table_->rows()->numRows();
  for (auto& peer : peers) {
    auto op = peer->findOperator(planNodeId());
    HashBuild* build = dynamic_cast<HashBuild*>(op);
    BOLT_CHECK_NOT_NULL(build);
    if (build->joinHasNullKeys_) {
      joinHasNullKeys_ = true;
      if (isAntiJoin(joinType_) && nullAware_ && !joinNode_->filter()) {
        joinBridge_->setAntiJoinHasNullKeys();
        return true;
      }
    }
    {
      std::lock_guard<std::mutex> l(build->intermediateStateMutex_);
      BOLT_CHECK(
          !build->intermediateStateCleared_,
          "Intermediate state for a peer is empty. It might have been "
          "already closed.");
      numRows += build->table_->rows()->numRows();
    }
    otherBuilds.push_back(build);
  }

  const uint64_t probeReservationBytes =
      probeAdmissionExtraReservationBytes(numRows);
  ensureTableFits(numRows, probeReservationBytes);

  std::vector<std::unique_ptr<BaseHashTable>> otherTables;
  otherTables.reserve(peers.size());
  SpillPartitionSet spillPartitions;
  for (auto* build : otherBuilds) {
    std::unique_ptr<Spiller> buildSpiller;
    {
      std::lock_guard<std::mutex> l(build->intermediateStateMutex_);
      BOLT_CHECK(
          !build->intermediateStateCleared_,
          "Intermediate state for a peer is empty. It might have been "
          "already closed.");
      build->intermediateStateCleared_ = true;
      BOLT_CHECK_NOT_NULL(build->table_);
      otherTables.push_back(std::move(build->table_));
      buildSpiller = std::move(build->spiller_);
    }
    if (buildSpiller != nullptr) {
      buildSpiller->finishSpill(spillPartitions);
    }
    build->recordSpillStats(buildSpiller.get());
  }

  if (spiller_ != nullptr) {
    if (spillThreshold_.has_value()) {
      // after read from spill file, memory used for HashTable entries
      // should be taken into consideration especially when spillThreshold_
      // is extremely large
      BOLT_CHECK(memoryUsedForFirstSpill_.has_value());
      auto maxRestoreRowCount = spillThreshold_.value();
      auto usedMemBytes = memoryUsedForFirstSpill_.value();
      auto bytesForHashTable = bits::nextPowerOfTwo(maxRestoreRowCount) * 8;
      if (usedMemBytes > bytesForHashTable) {
        maxRestoreRowCount =
            (double)(1 - bytesForHashTable * 1.0 / usedMemBytes) *
            maxRestoreRowCount;
        LOG(INFO) << __FUNCTION__
                  << " recalculated : usedMemBytes = " << usedMemBytes
                  << ", bytesForHashTable = " << bytesForHashTable
                  << ", spillThreshold_.value() = " << spillThreshold_.value()
                  << ", maxRestoreRowCount = " << maxRestoreRowCount;
      }
      maxRestoreRowCount =
          std::min(maxRestoreRowCount, (uint64_t)maxHashTableBucketCount_);
      spiller_->setMaxRowsInMemory(maxRestoreRowCount);
    }
    spiller_->finishSpill(spillPartitions);
    if (spiller_->rangePartitioningApplicable()) {
      addRuntimeStat("skewedHashBuildUsingRangePartition", RuntimeCounter(1));
    }

    // Remove the spilled partitions which are empty so as we don't need to
    // trigger unnecessary spilling at hash probe side.
    auto iter = spillPartitions.begin();
    while (iter != spillPartitions.end()) {
      if (iter->second->numFiles() > 0) {
        ++iter;
      } else {
        iter = spillPartitions.erase(iter);
      }
    }
  }
  recordSpillStats();

  // TODO: re-enable parallel join build with spilling triggered after
  // https://github.com/facebookincubator/velox/issues/3567 is fixed.
  const bool allowParallelJoinBuild =
      !otherTables.empty() && spillPartitions.empty();
  table_->prepareJoinTable(
      std::move(otherTables),
      allowParallelJoinBuild ? operatorCtx_->task()->queryCtx()->executor()
                             : nullptr,
      dropDuplicates_,
      isInputFromSpill() ? spillConfig()->startPartitionBit
                         : BaseHashTable::kNoSpillInputStartPartitionBit);
  addRuntimeStats();

  // [Morsel-driven] early capture empty hashtable and stop build side
  // morsel-driven driver schedulers and localExchangeQueue.
  if (operatorCtx_->driverCtx()->queryConfig().morselDrivenEnabled() &&
      operatorCtx_->driverCtx()
          ->queryConfig()
          .hashProbeFinishEarlyOnEmptyBuild() &&
      skipProbeOnEmptyBuild() && table_->numDistinct() == 0) {
    auto sources = joinNode_->sources();
    // note: The while loop here will not fall into an infinite loop unless the
    // plan itself is cyclic.
    while (!sources.empty()) {
      // Find the probe side node
      auto probeSourceNode = sources[0];
      if (auto probeSourceLocalPartitionNode =
              std::dynamic_pointer_cast<const core::LocalPartitionNode>(
                  probeSourceNode)) {
        auto localExchangeQueues =
            this->operatorCtx_->task()->getLocalExchangeQueues(
                this->operatorCtx_->driverCtx()->splitGroupId,
                probeSourceLocalPartitionNode->id());
        bool ifAbortSucceeded = false;
        for (auto localExchangeQueue : localExchangeQueues) {
          // Note: when morsel-driven is off or the pipeline is not
          // morsel-driven, localExchangeQueue->setAbort() will not take effect.
          ifAbortSucceeded |= localExchangeQueue->setAbort();
        }
        if (ifAbortSucceeded) {
          VLOG(1)
              << "[morsel-driven] HashBuild found empty table and can skip probe. Notify probe-side driver creator in localExchangeQueue. task="
              << this->operatorCtx_->taskId()
              << " pipeline=" << this->operatorCtx_->driverCtx()->pipelineId
              << " driver=" << this->operatorCtx_->driverCtx()->driverId;
        }
        // Break, since we already find the LocalPartition
        break;
      } else {
        VLOG(1)
            << "[morsel-driven] HashBuild found empty table and can skip probe. probe-side current source="
            << probeSourceNode
            << ", not LocalPartition, continue to check the source of current source.";
        // Go down to the source of the source
        sources = probeSourceNode->sources();
      }
    }
  }
  HashJoinTableSpillFunc spillPublishedTable;
  std::function<void(const common::SpillStats&)> recordBridgeSpill;
  if (spiller_ != nullptr && !exceededMaxSpillLevelLimit_ &&
      spillPartitions.empty() && !hybridJoin_ && !restoringRangePartition_ &&
      table_->numDistinct() > 0 && joinNode_->reusableHashTable() == nullptr &&
      (!isInputFromSpill() || spiller_->hashBits().numBits() > 0) &&
      !operatorCtx_->task()->isGroupedExecution() &&
      !operatorCtx_->driverCtx()->queryConfig().morselDrivenEnabled()) {
    // The driver's shared ownership also keeps its build operator alive.
    std::weak_ptr<HashBuild> build(std::shared_ptr<HashBuild>(
        operatorCtx_->driver()->shared_from_this(), this));
    recordBridgeSpill = [build](const common::SpillStats& stats) {
      if (auto owner = build.lock()) {
        owner->Operator::recordSpillStats(stats);
      }
    };
    // Range partitioning is only safe for the first-level spill of a
    // single-builder/single-driver table with one row container, matching
    // HashBuild::setupSpiller()'s skew-partition conditions.
    const bool supportRangePartition = supportSkewPartition() &&
        joinBridge_->numBuilders() == 1 &&
        operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()) == 1 &&
        spiller_->hashBits().begin() == spillConfig_->startPartitionBit &&
        table_->allRows().size() == 1;
    // Own only the minimal spill configuration needed by the published table
    // spill and the partition layout. Do not capture spillConfig_ (which
    // contains DriverCtx-bound callbacks) or the builder DriverCtx. Rebind the
    // callbacks from the live task and keep the task alive for the spill so
    // the spill executor and query context remain valid.
    const std::weak_ptr<Task> task(operatorCtx_->task());
    const PublishedTableSpillConfig publishedConfig{
        spillConfig_->fileNamePrefix,
        spillConfig_->maxFileSize,
        spillConfig_->spillUringEnabled,
        spillConfig_->writeBufferSize,
        spillConfig_->compressionKind,
        spillConfig_->fileCreateConfig,
        spillConfig_->singlePartitionSerdeKind,
        spillConfig_->maxSpillRunRows,
        spillConfig_->rowBasedSpillMode,
        spillConfig_->getJITenabledForSpill(),
        spillConfig_->needSetNextEqual,
        spillConfig_->aggBypassHTEqualNum};
    spillPublishedTable =
        [config = std::move(publishedConfig),
         tableType = tableType_,
         hashBits = spiller_->hashBits(),
         task,
         supportRangePartition,
         skewFileSizeRatioThreshold = skewFileSizeRatioThreshold_,
         skewRowCountRatioThreshold = skewRowCountRatioThreshold_](
            const std::shared_ptr<BaseHashTable>& table)
        -> HashJoinTableSpillResult {
      auto owner = task.lock();
      BOLT_CHECK(owner, "Hash join task expired during spill");
      common::SpillConfig spillConfig;
      spillConfig.getSpillDirPathCb = [owner]() -> const std::string& {
        return owner->getOrCreateSpillDirectory();
      };
      spillConfig.updateAndCheckSpillLimitCb = [owner](uint64_t bytes) {
        owner->queryCtx()->updateSpilledBytesAndCheckLimit(bytes);
      };
      spillConfig.fileNamePrefix = config.fileNamePrefix;
      spillConfig.maxFileSize = config.maxFileSize;
      spillConfig.spillUringEnabled = config.spillUringEnabled;
      spillConfig.writeBufferSize = config.writeBufferSize;
      spillConfig.compressionKind = config.compressionKind;
      spillConfig.fileCreateConfig = config.fileCreateConfig;
      spillConfig.singlePartitionSerdeKind = config.singlePartitionSerdeKind;
      spillConfig.maxSpillRunRows = config.maxSpillRunRows;
      spillConfig.rowBasedSpillMode = config.rowBasedSpillMode;
      spillConfig.executor = owner->queryCtx()->spillExecutor();
      spillConfig.jitEnabled = config.jitEnabled;
      spillConfig.needSetNextEqual = config.needSetNextEqual;
      spillConfig.aggBypassHTEqualNum = config.aggBypassHTEqualNum;

      SpillPartitionSet partitions;
      common::SpillStats stats;
      uint32_t containerIndex = 0;
      for (auto* rows : table->allRows()) {
        if (rows->numRows() == 0) {
          continue;
        }
        spillConfig.fileNamePrefix = fmt::format(
            "{}-published-{}-{}",
            config.fileNamePrefix,
            hashBits.begin(),
            containerIndex++);
        Spiller spiller(
            Spiller::Type::kHashJoinBuild,
            rows,
            tableType,
            hashBits,
            &spillConfig,
            spillConfig.maxFileSize,
            supportRangePartition,
            /*spillProbedFlags=*/rows->probedFlagOffset() > 0);
        if (supportRangePartition) {
          spiller.setSkewThreshold(
              skewFileSizeRatioThreshold, skewRowCountRatioThreshold);
        }
        spiller.spill();
        spiller.finishSpill(partitions);
        stats += spiller.stats();
      }
      std::erase_if(partitions, [](const auto& entry) {
        return entry.second->numFiles() == 0;
      });
      return {std::move(partitions), hashBits, stats};
    };
  }
  if (joinBridge_->setHashTable(
          std::move(table_),
          std::move(spillPartitions),
          joinHasNullKeys_,
          &offsetTojoinBits_,
          std::move(spillPublishedTable),
          std::move(recordBridgeSpill))) {
    intermediateStateCleared_ = true;
    spillGroup_->restart();
  }
  // Release the unused memory reservation since we have finished the merged
  // table build.
  pool()->release();
  return true;
}

uint64_t HashBuild::probeAdmissionExtraReservationBytes(
    uint64_t numRows) const {
  const bool notReadyForProbeAdmission =
      !operatorCtx_->driverCtx()
           ->queryConfig()
           .hashBuildProbeAdmissionUnderMemoryPressureEnabled() ||
      !spillEnabled() || isInputFromSpill() || numRows == 0;
  const bool spillUnavailable = spiller_ == nullptr ||
      spiller_->isAllSpilled() || exceededMaxSpillLevelLimit_;
  if (notReadyForProbeAdmission || spillUnavailable) {
    return 0;
  }

  const auto currentBytes = pool()->currentBytes();
  const auto* task = operatorCtx_->task().get();
  const auto pressure = task->memoryPressureSnapshot();
  const auto pressureWatermarkBytes = pressure.admissionWatermarkBytes();
  // Reclaim records a task-level pressure watermark. Borrow-from-RSS records
  // the current task's execution memory usage at the point dynamic memory
  // management is triggered. Taking the minimum non-zero watermark makes the
  // earliest pressure signal drive a stronger pre-probe admission reservation
  // while the build side can still spill.
  LOG(INFO) << name() << " probeAdmissionExtraReservationBytes: currentBytes="
            << succinctBytes(currentBytes) << ", reclaimWatermarkBytes="
            << succinctBytes(pressure.reclaimWatermarkBytes)
            << ", borrowFromRssWatermarkBytes="
            << succinctBytes(pressure.borrowFromRssWatermarkBytes)
            << ", configuredTaskMemoryQuotaBytes="
            << succinctBytes(pressure.configuredTaskMemoryQuotaBytes)
            << ", pressureWatermarkBytes="
            << succinctBytes(pressureWatermarkBytes) << ", details "
            << task->memoryPressureDetails();
  if (pressureWatermarkBytes != 0 &&
      currentBytes > pressureWatermarkBytes *
              operatorCtx_->driverCtx()
                  ->queryConfig()
                  .memoryPressureWatermarkRatio()) {
    return pressureWatermarkBytes;
  }

  const uint64_t probeReservationLimit =
      operatorCtx_->driverCtx()->queryConfig().preferredOutputBatchBytes() *
      operatorCtx_->driverCtx()
          ->queryConfig()
          .outputBatchMemoryReservationMultiple();
  return std::min<uint64_t>(currentBytes / 2, probeReservationLimit);
}

void HashBuild::recordSpillStats() {
  recordSpillStats(spiller_.get());
}

void HashBuild::recordSpillReadStats() {
  if (spillInputReader_) {
    common::SpillReadStats spillReadStats;
    spillReadStats.spillReadTimeUs = spillInputReader_->getSpillReadTime();
    spillReadStats.spillDecompressTimeUs =
        spillInputReader_->getSpillDecompressTime();
    Operator::recordSpillReadStats(spillReadStats);
  }
}

void HashBuild::recordSpillStats(Spiller* spiller) {
  if (spiller != nullptr) {
    const auto spillStats = spiller->stats();
    BOLT_CHECK_EQ(spillStats.spillSortTimeUs, 0);
    Operator::recordSpillStats(spillStats);
  } else if (exceededMaxSpillLevelLimit_) {
    exceededMaxSpillLevelLimit_ = false;
    common::SpillStats spillStats;
    spillStats.spillMaxLevelExceededCount = 1;
    Operator::recordSpillStats(spillStats);
  }
}

void HashBuild::ensureTableFits(
    uint64_t numRows,
    uint64_t extraReservationBytes) {
  // NOTE: we don't need memory reservation if all the partitions have been
  // spilled as nothing need to be built.
  if (!spillEnabled() || spiller_ == nullptr || spiller_->isAllSpilled() ||
      restoringRangePartition_) {
    return;
  }

  // NOTE: reserve a bit more memory to consider the extra memory used for
  // parallel table build operation.
  const uint64_t tableBytesToReserve =
      table_->estimateHashTableSize(numRows) * 1.1;
  const uint64_t bytesToReserve = tableBytesToReserve + extraReservationBytes;

  {
    Operator::ReclaimableSectionGuard guard(this);
    BOLT_TEST_ADJUST("bytedance::bolt::exec::HashBuild::ensureTableFits", this);
    const auto scopedDisableMemoryExpansion =
        operatorCtx_->task()->maybeScopedDisableMemoryExpansion();
    LOG(INFO) << name() << " ensureTableFits: try to reserve "
              << succinctBytes(bytesToReserve) << " for hash table, "
              << "tableReservation=" << succinctBytes(tableBytesToReserve)
              << ", probeExtraReservation="
              << succinctBytes(extraReservationBytes) << ", " << pool()->name()
              << "[" << succinctBytes(pool()->currentBytes()) << ", "
              << succinctBytes(pool()->reservedBytes()) << ", "
              << succinctBytes(pool()->capacity()) << "]"
              << ", memoryPressure="
              << operatorCtx_->task()->memoryPressureDetails();
    if (pool()->maybeReserve(bytesToReserve)) {
      if (spiller_->isAllSpilled()) {
        pool()->release();
      }
      return;
    }
  }

  LOG(WARNING) << name() << " Failed to reserve "
               << succinctBytes(bytesToReserve) << " for memory pool "
               << pool()->name()
               << ", usage: " << succinctBytes(pool()->currentBytes())
               << ", reservation: " << succinctBytes(pool()->reservedBytes())
               << ", tableReservation=" << succinctBytes(tableBytesToReserve)
               << ", probeExtraReservation="
               << succinctBytes(extraReservationBytes);
}

void HashBuild::postHashBuildProcess() {
  checkRunning();

  if (!spillEnabled()) {
    setState(State::kFinish);
    return;
  }

  auto spillInput = joinBridge_->spillInputOrFuture(&future_);
  if (!spillInput.has_value()) {
    BOLT_CHECK(future_.valid());
    setState(State::kWaitForProbe);
    return;
  }
  setupSpillInput(std::move(spillInput.value()));
}

void HashBuild::setupSpillInput(HashJoinBridge::SpillInput spillInput) {
  checkRunning();

  if (spillInput.spillPartition == nullptr) {
    setState(State::kFinish);
    return;
  }

  uint64_t maxPartitionRowCount = 0;
  // when kMaxSpillLevel is been set to 0, exceedJoinSpillLevelLimit will return
  // true, therefore will not create spiller_ when repartition.
  // when spiller_ is nullptr, spillInputReader_ will read spilled data from
  // spilled file and use HashBuild::addInput(RowVectorPtr input) to add input
  // data, but spillInput(input) in addInput(RowVectorPtr input) will not
  // trigger spill again (OOM in end).
  // Peer spillers have already been moved to the last finishing builder.
  // Their row counts are unavailable here, so only adapt repartitioning for
  // a single builder until repartition bits are coordinated across builders.
  if (spiller_ != nullptr && joinBridge_->numBuilders() == 1 &&
      operatorCtx_->task()->numDrivers(operatorCtx_->driverCtx()) == 1) {
    maxPartitionRowCount = spiller_->maxPartitionRowCount();
  }
  table_.reset();
  spiller_.reset();
  spillInputReader_.reset();

  // Reset the key and dependent channels as the spilled data columns have
  // already been ordered.
  std::iota(keyChannels_.begin(), keyChannels_.end(), 0);
  std::iota(
      dependentChannels_.begin(),
      dependentChannels_.end(),
      keyChannels_.size());

  setupTable();
  setupSpiller(spillInput.spillPartition.get(), maxPartitionRowCount);
  intermediateStateCleared_ = false;
  // A published table can spill before this builder has spilled any input.
  // Restored input already has a recursive partition layout.
  isFirstSpill_ = false;
  numInputRows_ = 0;
  // Start to process spill input.
  processSpillInput();
}

bool HashBuild::abandonBuildNoDupHashEarly(int64_t numDistinct) const {
  BOLT_CHECK(dropDuplicates_);
  return numInputRows_ > abandonBuildNoDupHashMinRows_ &&
      100 * numDistinct / numInputRows_ >= abandonBuildNoDupHashMinPct_;
}

void HashBuild::processSpillInput() {
  checkRunning();
  {
    DeltaCpuWallTimer timer{[this](const CpuWallTiming& timing) {
      auto selfDelta = operatorCtx_->driver()->processLazyTiming(*this, timing);
      this->stats().wlock()->addInputTiming.add(selfDelta);
    }};

    if (spillConfig_->rowBasedSpillMode == common::RowBasedSpillMode::DISABLE) {
      while (spillInputReader_->nextBatch(input_)) {
        addInput(std::move(input_));
        if (!isRunning()) {
          return;
        }
      }
    } else { // read row based spill input
      std::vector<char*> rows;
      while (auto size = spillInputReader_->nextBatch(rows)) {
        if (size == 0) {
          break;
        }
        addSpilledRowInput(rows, size);
        if (!isRunning()) {
          return;
        }
      }
    }
  }
  recordSpillReadStats();
  DeltaCpuWallTimer timer{[this](const CpuWallTiming& timing) {
    this->stats().wlock()->finishTiming.add(timing);
  }};
  noMoreInputInternal();
  restoringRangePartition_ = false;
}

void HashBuild::addRuntimeStats() {
  // Report range sizes and number of distinct values for the join keys.
  const auto& hashers = table_->hashers();
  const auto hashTableStats = table_->stats();
  const auto hashMode = table_->hashMode();
  uint64_t asRange;
  uint64_t asDistinct;
  auto lockedStats = stats_.wlock();

  lockedStats->addInputTiming.add(table_->offThreadBuildTiming());
  for (auto i = 0; i < hashers.size(); i++) {
    hashers[i]->cardinality(0, asRange, asDistinct);
    if (asRange != VectorHasher::kRangeTooLarge) {
      lockedStats->addRuntimeStat(
          fmt::format("rangeKey{}", i), RuntimeCounter(asRange));
    }
    if (asDistinct != VectorHasher::kRangeTooLarge) {
      lockedStats->addRuntimeStat(
          fmt::format("distinctKey{}", i), RuntimeCounter(asDistinct));
    }
  }

  lockedStats->runtimeStats["hashtable.capacity"] =
      RuntimeMetric(hashTableStats.capacity);
  lockedStats->runtimeStats["hashtable.numRehashes"] =
      RuntimeMetric(hashTableStats.numRehashes);
  lockedStats->runtimeStats["hashtable.numDistinct"] =
      RuntimeMetric(hashTableStats.numDistinct);
  if (hashTableStats.numTombstones != 0) {
    lockedStats->runtimeStats["hashtable.numTombstones"] =
        RuntimeMetric(hashTableStats.numTombstones);
  }
  detail::addHashModeRuntimeStats(
      lockedStats->runtimeStats,
      std::optional<BaseHashTable::HashMode>{hashMode});

  // Add max spilling level stats if spilling has been triggered.
  if (spiller_ != nullptr && spiller_->isAnySpilled()) {
    lockedStats->addRuntimeStat(
        "maxSpillLevel",
        RuntimeCounter(spillConfig()->joinSpillLevel(offsetTojoinBits_)));
  }
}

BlockingReason HashBuild::isBlocked(ContinueFuture* future) {
  switch (state_) {
    case State::kRunning:
      if (isInputFromSpill()) {
        processSpillInput();
      }
      break;
    case State::kYield:
      setRunning();
      BOLT_CHECK(isInputFromSpill());
      processSpillInput();
      break;
    case State::kFinish:
      break;
    case State::kWaitForSpill:
      if (!future_.valid()) {
        setRunning();
        BOLT_CHECK_NOT_NULL(input_);
        DeltaCpuWallTimer timer{[this](const CpuWallTiming& timing) {
          auto selfDelta =
              operatorCtx_->driver()->processLazyTiming(*this, timing);
          this->stats().wlock()->addInputTiming.add(selfDelta);
        }};
        addInput(std::move(input_));
      }
      break;
    case State::kWaitForBuild:
      [[fallthrough]];
    case State::kWaitForProbe:
      if (!future_.valid()) {
        setRunning();
        postHashBuildProcess();
      }
      break;
    default:
      BOLT_UNREACHABLE("Unexpected state: {}", stateName(state_));
      break;
  }
  if (future_.valid()) {
    BOLT_CHECK(!isRunning() && !isFinished());
    *future = std::move(future_);
  }
  return fromStateToBlockingReason(state_);
}

bool HashBuild::isFinished() {
  return state_ == State::kFinish;
}

bool HashBuild::isRunning() const {
  return state_ == State::kRunning;
}

void HashBuild::checkRunning() const {
  BOLT_CHECK(isRunning(), stateName(state_));
}

void HashBuild::setRunning() {
  setState(State::kRunning);
}

void HashBuild::setState(State state) {
  checkStateTransition(state);
  state_ = state;
}

void HashBuild::checkStateTransition(State state) {
  BOLT_CHECK_NE(state_, state);
  switch (state) {
    case State::kRunning:
      if (!spillEnabled()) {
        BOLT_CHECK_EQ(state_, State::kWaitForBuild);
      } else {
        BOLT_CHECK_NE(state_, State::kFinish);
      }
      break;
    case State::kWaitForBuild:
      [[fallthrough]];
    case State::kWaitForSpill:
      [[fallthrough]];
    case State::kWaitForProbe:
      [[fallthrough]];
    case State::kFinish:
      BOLT_CHECK_EQ(state_, State::kRunning);
      break;
    default:
      BOLT_UNREACHABLE(stateName(state_));
      break;
  }
}

std::string HashBuild::stateName(State state) {
  switch (state) {
    case State::kRunning:
      return "RUNNING";
    case State::kYield:
      return "YIELD";
    case State::kWaitForSpill:
      return "WAIT_FOR_SPILL";
    case State::kWaitForBuild:
      return "WAIT_FOR_BUILD";
    case State::kWaitForProbe:
      return "WAIT_FOR_PROBE";
    case State::kFinish:
      return "FINISH";
    default:
      return fmt::format("UNKNOWN: {}", static_cast<int>(state));
  }
}

void HashBuild::reclaim(
    uint64_t /*unused*/,
    memory::MemoryReclaimer::Stats& stats) {
  BOLT_CHECK(canReclaim());
  auto* driver = operatorCtx_->driver();
  BOLT_CHECK_NOT_NULL(driver);
  BOLT_CHECK(!nonReclaimableSection_);

  BOLT_TEST_ADJUST("bytedance::bolt::exec::HashBuild::reclaim", this);

  // can another thread  call close() while hashbuild is in arbitration and
  // reclaim is called on it?
  if (exceededMaxSpillLevelLimit_) {
    // NOTE: we might have reached to the max spill limit.
    return;
  }

  // NOTE: a hash build operator is reclaimable if it is in the middle of table
  // build processing and is not under non-reclaimable execution section.
  if (nonReclaimableState()) {
    // TODO: reduce the log frequency if it is too verbose.
    RECORD_METRIC_VALUE(kMetricMemoryNonReclaimableCount);
    ++stats.numNonReclaimableAttempts;
    LOG(WARNING) << name() << " can't reclaim from hash build operator, state_["
                 << stateName(state_) << "], nonReclaimableSection_["
                 << nonReclaimableSection_ << "], activeSpiller_["
                 << (!intermediateStateCleared_ && spiller_ &&
                     !spiller_->finalized())
                 << "] " << pool()->name()
                 << ", usage: " << succinctBytes(pool()->currentBytes());
    return;
  }

  const auto& task = driver->task();
  BOLT_CHECK(task->pauseRequested());
  const std::vector<Operator*> operators =
      task->findPeerOperators(operatorCtx_->driverCtx()->pipelineId, this);

  if (isFirstSpill_ && operators.size() == 1) {
    isFirstSpill_ = false;
    LOG(INFO) << name() << " calculateJoinBits triggered by " << __FUNCTION__;
    if (calculateJoinBits<false>()) {
      spiller_.reset();
      setupSpiller();
    }
    spiller_->setMemoryUsedTriggered(pool()->currentBytes());
    auto* spillConf = const_cast<common::SpillConfig*>(spillConfig());
    operatorCtx_->adjustSpillCompressionKind(spillConf);
  }

  for (auto* op : operators) {
    HashBuild* buildOp = dynamic_cast<HashBuild*>(op);
    BOLT_CHECK_NOT_NULL(buildOp);
    BOLT_CHECK(buildOp->canReclaim());
    if (buildOp->nonReclaimableState()) {
      // TODO: reduce the log frequency if it is too verbose.
      RECORD_METRIC_VALUE(kMetricMemoryNonReclaimableCount);
      ++stats.numNonReclaimableAttempts;
      LOG(WARNING) << "Can't reclaim from hash build operator, state_["
                   << stateName(buildOp->state_) << "], nonReclaimableSection_["
                   << buildOp->nonReclaimableSection_ << "], "
                   << buildOp->pool()->name() << ", usage: "
                   << succinctBytes(buildOp->pool()->currentBytes());
      return;
    }
  }

  struct SpillResult {
    const std::exception_ptr error{nullptr};

    explicit SpillResult(std::exception_ptr _error) : error(_error) {}
  };

  std::vector<std::shared_ptr<AsyncSource<SpillResult>>> spillTasks;
  auto* spillExecutor = spillConfig()->executor;
  for (auto* op : operators) {
    HashBuild* buildOp = static_cast<HashBuild*>(op);
    spillTasks.push_back(
        std::make_shared<AsyncSource<SpillResult>>([buildOp]() {
          try {
            // Coalesce batches before spilling to ensure hybrid data is
            // properly laid out. Skip in scattered mode - batches are kept
            // separate.
            if (buildOp->hybridJoin_ && buildOp->table_->hybridData() &&
                !buildOp->scatteredMode_) {
              buildOp->table_->hybridData()->coalesceBatches();
            }
            buildOp->spiller_->spill();
            buildOp->table_->clear();
            // Release the minimum reserved memory.
            buildOp->pool()->release();
            return std::make_unique<SpillResult>(nullptr);
          } catch (const std::exception& e) {
            LOG(ERROR) << "Spill from hash build pool "
                       << buildOp->pool()->name() << " failed: " << e.what();
            // The exception is captured and thrown by the caller.
            return std::make_unique<SpillResult>(std::current_exception());
          }
        }));
    if ((operators.size() > 1) && (spillExecutor != nullptr)) {
      spillExecutor->add([source = spillTasks.back()]() { source->prepare(); });
    }
  }

  auto syncGuard = folly::makeGuard([&]() {
    for (auto& spillTask : spillTasks) {
      // We consume the result for the pending tasks. This is a cleanup in the
      // guard and must not throw. The first error is already captured before
      // this runs.
      try {
        spillTask->move();
      } catch (const std::exception& e) {
      }
    }
  });

  for (auto& spillTask : spillTasks) {
    const auto result = spillTask->move();
    if (result->error) {
      std::rethrow_exception(result->error);
    }
  }
}

bool HashBuild::nonReclaimableState() const {
  // Apart from being in the nonReclaimable section,
  // its also not reclaimable if:
  // 1) the hash table has been built by the last build thread (indicated
  //    by state_)
  // 2) the last build operator has transferred ownership of 'this' operator's
  //    intermediate state (table_ and spiller_) to itself
  // 3) it has completed spilling before reaching either of the previous
  //    two states.
  return ((state_ != State::kRunning) && (state_ != State::kWaitForBuild) &&
          (state_ != State::kYield)) ||
      nonReclaimableSection_ || intermediateStateCleared_ || !spiller_ ||
      spiller_->finalized();
}

void HashBuild::close() {
  Operator::close();

  {
    // Free up major memory usage. Gate access to them as they can be accessed
    // by the last build thread that finishes building the hash table.
    std::lock_guard<std::mutex> l(intermediateStateMutex_);
    intermediateStateCleared_ = true;
    joinBridge_.reset();
    spiller_.reset();
    table_.reset();
  }
}

template <bool isRepartition>
bool HashBuild::calculateJoinBits(
    uint8_t maxjoinBits,
    uint64_t maxPartitionRowCount) {
  uint32_t numPartitions;
  uint64_t rowsInMem = table_->rows()->numRows();

  uint64_t totalRowCnt{0}, processedRowCnt{0};
  if constexpr (!isRepartition) {
    operatorCtx_->traverseOpToGetRowCount(totalRowCnt, processedRowCnt);
    spillThreshold_ = rowsInMem;
    memoryUsedForFirstSpill_ = pool()->currentBytes();

    if (totalRowCnt <= 0 || processedRowCnt <= 0) {
      LOG(INFO) << name() << " DO NOTHING!!!  totalRowCnt=" << totalRowCnt
                << ", processedRowCnt=" << processedRowCnt;
      return false;
    }

    int32_t maxPartitionRowCnt =
        std::min((uint64_t)maxHashTableBucketCount_, processedRowCnt);
    numPartitions =
        (totalRowCnt + maxPartitionRowCnt) / (maxPartitionRowCnt + 1);
  } else {
    if (maxPartitionRowCount > 0 && spillThreshold_.has_value()) {
      totalRowCnt = maxPartitionRowCount;
      processedRowCnt = spillThreshold_.value();

      if (totalRowCnt <= 0 || processedRowCnt <= 0) {
        LOG(INFO) << name() << " DO NOTHING!!!  totalRowCnt=" << totalRowCnt
                  << ", processedRowCnt=" << processedRowCnt;
        return false;
      }

      int32_t maxPartitionRowCnt =
          std::min((uint64_t)maxHashTableBucketCount_, processedRowCnt);
      numPartitions =
          (totalRowCnt + maxPartitionRowCnt) / (maxPartitionRowCnt + 1);
    } else {
      return false;
    }
  }

  uint8_t estimatedJoinBits =
      sizeof(unsigned int) * CHAR_BIT - __builtin_clz(numPartitions);

  uint32_t estimatedPartitions = 1 << estimatedJoinBits;
  if ((estimatedPartitions < spillConfig_->spillPartitionsAdaptiveThreshold &&
       numPartitions >= estimatedPartitions / 4 * 3) ||
      estimatedPartitions == numPartitions) {
    ++estimatedJoinBits;
  }

  LOG(INFO) << name() << " totalRowCnt = " << totalRowCnt
            << ", processedRowCnt = " << processedRowCnt
            << ", maxHashTableSize = " << maxHashTableBucketCount_
            << ", rowsInMem = " << rowsInMem
            << ", numPartitions = " << numPartitions
            << ", estimatedJoinBits = " << (int)estimatedJoinBits
            << ", poolreservedBytes = "
            << succinctBytes(pool()->reservedBytes())
            << ", poolCurrenrBytes = " << succinctBytes(pool()->currentBytes());

  auto* spillConf = const_cast<common::SpillConfig*>(spillConfig());
  if constexpr (!isRepartition) {
    if (estimatedJoinBits <= spillConf->joinPartitionBits) {
      return false;
    }
    spillConf->joinPartitionBits = std::min(estimatedJoinBits, maxjoinBits);
    LOG(INFO) << name() << ": " << __FUNCTION__
              << " Finally, spillConf.joinPartitionBits = "
              << (uint32_t)spillConf->joinPartitionBits;
    useAdaptiveHashBuild_ = 1;
  } else {
    if (estimatedJoinBits <= spillConf->joinRepartitionBits) {
      return false;
    }
    spillConf->joinRepartitionBits = std::min(estimatedJoinBits, maxjoinBits);
    LOG(INFO) << name() << ": " << __FUNCTION__
              << " Finally, spillConf.joinRepartitionBits = "
              << (uint32_t)spillConf->joinRepartitionBits;
  }
  return true;
}

void HashBuild::recordHashBuildSpillStats() {
  common::HashBuildSpillStats stats{spillLevel_, useAdaptiveHashBuild_};
  Operator::recordHashBuildSpillStats(stats);
}

} // namespace bytedance::bolt::exec
