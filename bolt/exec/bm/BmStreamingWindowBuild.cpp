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

#include "bolt/exec/bm/BmStreamingWindowBuild.h"

#include "bolt/common/base/BitUtil.h"
#include "bolt/common/memory/MemoryArbitrator.h"
#include "bolt/common/memory/bm/MemoryTag.h"
#include "bolt/exec/bm/BmAggregateWindow.h"

#include <glog/logging.h>

#include <algorithm>

namespace bytedance::bolt::exec::window {

namespace {

constexpr vector_size_t kMinRowsPerFrontPop = 4096;
constexpr uint64_t kChunkHeapTargetBytes = 128ULL << 20;

std::vector<bool> makeNullableColumns(size_t size) {
  return std::vector<bool>(size, true);
}

} // namespace

BmStreamingWindowBuild::BmStreamingWindowBuild(
    const std::shared_ptr<const core::WindowNode>& windowNode,
    memory::MemoryPool* pool,
    const common::SpillConfig* spillConfig,
    tsan_atomic<bool>* nonReclaimableSection,
    uint64_t spillMemoryThreshold,
    bool enableJit,
    std::shared_ptr<memory::bm::BufferManager> bufferManager)
    : WindowBuild(
          windowNode,
          pool,
          spillConfig,
          nonReclaimableSection,
          spillMemoryThreshold,
          enableJit),
      numWindowFunctions_(windowNode->windowFunctions().size()),
      bufferManager_(std::move(bufferManager)),
      partitionSchema_(makeBmWindowPartitionSchema(
          windowNode->inputType()->children(),
          inversedInputChannels_)) {
  BOLT_CHECK_NOT_NULL(bufferManager_);
  partitionKeyColumns_.reserve(partitionKeyInfo_.size());
  boundaryKeyColumns_.reserve(partitionKeyInfo_.size() + sortKeyInfo_.size());
  auto addBoundaryKeyColumn = [&](int32_t column) {
    if (std::find(
            boundaryKeyColumns_.begin(), boundaryKeyColumns_.end(), column) ==
        boundaryKeyColumns_.end()) {
      boundaryKeyColumns_.push_back(column);
    }
  };
  for (const auto& key : partitionKeyInfo_) {
    partitionKeyColumns_.push_back(key.first);
    addBoundaryKeyColumn(key.first);
  }
  for (const auto& key : sortKeyInfo_) {
    addBoundaryKeyColumn(key.first);
  }
}

void BmStreamingWindowBuild::initializeData() {
  if (bmData_ != nullptr) {
    return;
  }
  if (allocationPool_ == nullptr) {
    allocationPool_ = bufferManager_->addOperatorPool("bm." + pool_->name());
    LOG(INFO) << "BM allocation leaf created: aggregate="
              << allocationPool_->parent()->name()
              << ", op_pool=" << pool_->name()
              << ", bm_leaf=" << allocationPool_->name();
  }
  bmData_ = std::make_unique<exec::bm::BmRowContainer>(
      inputType_->children(),
      makeNullableColumns(inputType_->size()),
      partitionKeyInfo_.size() + sortKeyInfo_.size(),
      bufferManager_,
      memory::bm::MemoryTag::kWindow,
      memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge),
      memory::bm::allocateSizeBytes(memory::bm::AllocateSize::kLarge),
      allocationPool_,
      kChunkHeapTargetBytes);
}

bool BmStreamingWindowBuild::needsInput() {
  releasePartitionIfConsumed();
  return !inputFinished_ && readyPartitions_.empty() &&
      returnedPartitionRows_ == 0;
}

bool BmStreamingWindowBuild::hasOutputAll() {
  releasePartitionIfConsumed();
  return inputFinished_ && readyPartitions_.empty() &&
      !openPartition_.has_value() && returnedPartitionRows_ == 0;
}

RowVectorPtr BmStreamingWindowBuild::makeReorderedInput(
    const RowVectorPtr& input) const {
  std::vector<VectorPtr> children;
  children.reserve(inputChannels_.size());
  for (const auto channel : inputChannels_) {
    children.push_back(input->childAt(channel));
  }
  return std::make_shared<RowVector>(
      pool_, inputType_, nullptr, input->size(), std::move(children));
}

void BmStreamingWindowBuild::appendRowsToOpenPartition(
    exec::bm::SegmentId segment,
    exec::bm::RowNumber begin,
    const std::vector<char*>& rows,
    const RowVectorPtr& input,
    vector_size_t offset,
    vector_size_t size) {
  if (size == 0) {
    return;
  }
  if (!openPartition_.has_value()) {
    openPartition_.emplace();
  }

  auto& descriptor = *openPartition_;
  if (collectPeerBoundaries()) {
    descriptor.peerBoundaryMode = BmPeerBoundaryMode::kPrecomputed;
  }
  const bool keepResidentRows = !descriptor.hasSpilledRows &&
      descriptor.residentRows.size() == descriptor.numRows;
  // Keep a compact physical description of the partition. Adjacent rows from
  // the same BM segment are merged into one range so WindowRead can load by
  // segment-local ranges instead of materializing one RowId per row.
  if (!descriptor.ranges.empty()) {
    auto& last = descriptor.ranges.back();
    if (last.segment == segment && last.begin + last.count == begin) {
      last.count += static_cast<exec::bm::RowNumber>(size);
    } else {
      descriptor.ranges.push_back(
          {segment, begin, static_cast<exec::bm::RowNumber>(size)});
    }
  } else {
    descriptor.ranges.push_back(
        {segment, begin, static_cast<exec::bm::RowNumber>(size)});
  }

  if (keepResidentRows) {
    descriptor.residentRows.insert(
        descriptor.residentRows.end(),
        rows.begin() + offset,
        rows.begin() + offset + size);
  }
  if (inputAggregation_ != nullptr) {
    inputAggregation_->addInput(input, offset, size);
  }
  descriptor.numRows += size;
}

BmStreamingWindowBuild::AdjacentRelation
BmStreamingWindowBuild::classifyAdjacentRows(
    const char* left,
    const char* right) const {
  if (!partitionKeyInfo_.empty() && comparePartitionRows(left, right) != 0) {
    return AdjacentRelation::kNewPartition;
  }
  if (!collectPeerBoundaries() || compareSortRows(left, right) == 0) {
    return AdjacentRelation::kSamePeer;
  }
  return AdjacentRelation::kNewPeer;
}

void BmStreamingWindowBuild::markPeerStart(vector_size_t rowOffset) {
  if (!collectPeerBoundaries() || rowOffset == 0) {
    return;
  }
  if (!openPartition_.has_value()) {
    openPartition_.emplace();
  }
  auto& descriptor = *openPartition_;
  descriptor.peerBoundaryMode = BmPeerBoundaryMode::kPrecomputed;
  const auto words = bits::nwords(static_cast<int32_t>(rowOffset + 1));
  if (descriptor.peerStartBits.size() < words) {
    descriptor.peerStartBits.resize(words, 0);
  }
  bits::setBit(descriptor.peerStartBits.data(), rowOffset);
}

void BmStreamingWindowBuild::closeOpenPartition() {
  if (!openPartition_.has_value() || openPartition_->numRows == 0) {
    openPartition_.reset();
    return;
  }
  if (inputAggregation_ != nullptr) {
    openPartition_->aggregateResults = inputAggregation_->finishPartition();
    const auto& results = openPartition_->aggregateResults;
    BOLT_CHECK_EQ(results.size(), inputAggregation_->numFunctions());
    openPartition_->canReleaseConsumedChunks =
        results.size() == numWindowFunctions_;
  }
  readyPartitions_.push_back(std::move(*openPartition_));
  openPartition_.reset();
}

void BmStreamingWindowBuild::splitRowsIntoPartitions(
    exec::bm::SegmentId segment,
    exec::bm::RowNumber begin,
    const std::vector<char*>& rows,
    const RowVectorPtr& input) {
  if (rows.empty()) {
    return;
  }

  // Check the boundary between the previous input batch and this batch. The
  // upstream sort keeps rows ordered by partition and sort keys, so this single
  // adjacent classification can detect both partition and peer boundaries.
  if (previousRow_.row != nullptr) {
    switch (classifyAdjacentRows(previousRow_.row, rows.front())) {
      case AdjacentRelation::kNewPartition:
        closeOpenPartition();
        break;
      case AdjacentRelation::kNewPeer:
        BOLT_CHECK(openPartition_.has_value());
        markPeerStart(openPartition_->numRows);
        break;
      case AdjacentRelation::kSamePeer:
        break;
    }
  }

  // Fast path for a batch that cannot contain a partition boundary. If there is
  // only one row, or the first and last rows have the same partition and sort
  // keys needed by this build, sorted input guarantees every row in between
  // belongs to the same partition and peer group.
  if (rows.size() == 1 ||
      classifyAdjacentRows(rows.front(), rows.back()) ==
          AdjacentRelation::kSamePeer) {
    appendRowsToOpenPartition(segment, begin, rows, input, 0, rows.size());
    recordResidentPreviousRow(rows.back());
    return;
  }

  vector_size_t runBegin = 0;
  for (vector_size_t i = 1; i < rows.size(); ++i) {
    switch (classifyAdjacentRows(rows[i - 1], rows[i])) {
      case AdjacentRelation::kSamePeer:
        continue;
      case AdjacentRelation::kNewPeer: {
        const auto peerStartOffset = openPartition_.has_value()
            ? openPartition_->numRows + i - runBegin
            : i - runBegin;
        markPeerStart(peerStartOffset);
      }
        continue;
      case AdjacentRelation::kNewPartition:
        break;
    }
    appendRowsToOpenPartition(
        segment,
        static_cast<exec::bm::RowNumber>(begin + runBegin),
        rows,
        input,
        runBegin,
        i - runBegin);
    closeOpenPartition();
    runBegin = i;
  }

  // tail process
  appendRowsToOpenPartition(
      segment,
      static_cast<exec::bm::RowNumber>(begin + runBegin),
      rows,
      input,
      runBegin,
      rows.size() - runBegin);
  recordResidentPreviousRow(rows.back());
}

void BmStreamingWindowBuild::recordResidentPreviousRow(const char* row) {
  if (boundaryKeyColumns_.empty()) {
    return;
  }
  previousRow_.row = row;
  previousRow_.ownedRow.clear();
  previousRow_.ownedVariableData.clear();
}

void BmStreamingWindowBuild::prepareMemoryForAppend(const RowVectorPtr& input) {
  constexpr uint64_t kAppendMemoryAmplification = 2;
  constexpr uint64_t kMinAppendGranularitySlack = 16ULL << 20;
  const auto estimatedBytes = (input->usedSize() * kAppendMemoryAmplification) +
      kMinAppendGranularitySlack;
  // Preflight before entering appendBatch(), which mutates BM segment/chunk
  // metadata under a non-reclaimable section. maybeReserve() can trigger memory
  // arbitration while this Window is still reclaimable, allowing
  // Window::reclaim to spill the current active segment first. The result is
  // only a hint: the real append can still allocate later if memory changes.
  memory::ReclaimableSectionGuard guard(nonReclaimableSection_);
  const auto reserved = allocationPool_->maybeReserve(estimatedBytes);
  allocationPool_->release();
  (void)reserved;
}

void BmStreamingWindowBuild::copyPreviousRowBeforeSpill() {
  if (previousRow_.row == nullptr ||
      previousRow_.row == previousRow_.ownedRow.data() ||
      boundaryKeyColumns_.empty()) {
    return;
  }
  bmData_->copyRowWithDeepColumns(
      previousRow_.row,
      {boundaryKeyColumns_.data(), boundaryKeyColumns_.size()},
      previousRow_.ownedRow,
      previousRow_.ownedVariableData);
  previousRow_.row = previousRow_.ownedRow.data();
}

void BmStreamingWindowBuild::clearAllResidentRowPointers() {
  if (openPartition_.has_value()) {
    openPartition_->residentRows.clear();
  }
  for (auto& descriptor : readyPartitions_) {
    descriptor.residentRows.clear();
  }
}

void BmStreamingWindowBuild::markAllDescriptorsSpilled() {
  if (openPartition_.has_value()) {
    openPartition_->hasSpilledRows = true;
  }
  for (auto& descriptor : readyPartitions_) {
    descriptor.hasSpilledRows = true;
  }
}

vector_size_t BmStreamingWindowBuild::activeRowsInDescriptor(
    const BmWindowPartitionDescriptor& descriptor) const {
  if (bmData_ == nullptr) {
    return 0;
  }
  const auto activeSegment = bmData_->activeSegmentId();
  if (activeSegment == exec::bm::kNoSegment) {
    return 0;
  }

  uint64_t rows = 0;
  for (const auto& range : descriptor.ranges) {
    if (range.segment == activeSegment) {
      rows += range.count;
    }
  }
  return static_cast<vector_size_t>(rows);
}

void BmStreamingWindowBuild::spillActiveRows() {
  if (returnedPartitionRows_ != 0 || activeRows_ == 0) {
    return;
  }

  flushReleasedRows(true);
  copyPreviousRowBeforeSpill();
  markAllDescriptorsSpilled();
  clearAllResidentRowPointers();

  const auto statsBefore = bufferManager_->stats();
  const auto spilledRows = activeRows_;
  bmData_->spillActiveSegment();
  const auto statsAfter = bufferManager_->stats();
  const auto spilledBytes =
      statsAfter.spillWriteBytes - statsBefore.spillWriteBytes;
  const auto spillWrites =
      statsAfter.spillWriteCount - statsBefore.spillWriteCount;

  ++spillStats_.spillRuns;
  ++spillStats_.spilledPartitions;
  spillStats_.spilledInputBytes += spilledBytes;
  spillStats_.spilledBytes += spilledBytes;
  spillStats_.spilledRows += spilledRows;
  spillStats_.spilledFiles += spillWrites;
  spillStats_.spillWrites += spillWrites;

  activeRows_ = 0;
}

void BmStreamingWindowBuild::prepareActiveSegmentForRead(
    const BmWindowPartitionDescriptor& descriptor) {
  if (descriptor.hasSpilledRows) {
    spillActiveRows();
    return;
  }

  // The admission probe must not spill the segment we are deciding to keep.
  memory::NonReclaimableSectionGuard guard(nonReclaimableSection_);
  if (!descriptor.residentRows.empty() &&
      bmData_->canKeepActiveSegmentResident()) {
    return;
  }

  // A deferred front pop can free whole chunks. Retry only after a pop.
  if (releasedRowsPendingPop_ > 0) {
    flushReleasedRows(true);
    if (!descriptor.residentRows.empty() &&
        bmData_->canKeepActiveSegmentResident()) {
      return;
    }
  }

  copyPreviousRowBeforeSpill();
  clearAllResidentRowPointers();
  bmData_->finalizeActiveSegmentResident();
  activeRows_ = 0;
}

void BmStreamingWindowBuild::flushReleasedRows(bool force) {
  if (releasedRowsPendingPop_ == 0) {
    return;
  }
  if (!force && releasedRowsPendingPop_ < kMinRowsPerFrontPop) {
    return;
  }
  bmData_->popFrontRows(releasedRowsPendingPop_);
  releasedRowsPendingPop_ = 0;
}

void BmStreamingWindowBuild::releasePartitionIfConsumed(bool force) {
  if (returnedPartitionRows_ != 0 && returnedPartition_.expired()) {
    releasedRowsPendingPop_ += returnedPartitionRows_;
    activeRows_ = returnedActiveRows_ >= activeRows_
        ? 0
        : (activeRows_ - returnedActiveRows_);
    returnedPartitionRows_ = 0;
    returnedActiveRows_ = 0;
  }

  flushReleasedRows(force);
}

void BmStreamingWindowBuild::addInput(RowVectorPtr input) {
  releasePartitionIfConsumed();
  BOLT_CHECK(
      readyPartitions_.empty(), "Cannot add input while a partition is ready");
  BOLT_CHECK_EQ(
      returnedPartitionRows_,
      0,
      "Cannot add input while a partition is still being consumed");

  if (input->size() == 0) {
    return;
  }

  initializeData();
  auto reordered = makeReorderedInput(input);
  std::vector<char*> rows;
  prepareMemoryForAppend(reordered);
  memory::NonReclaimableSectionGuard guard(nonReclaimableSection_);
  bmData_->appendBatch(reordered, exec::bm::kDefaultPartition, &rows);
  BOLT_CHECK_EQ(rows.size(), input->size());

  const auto segment = bmData_->activeSegmentId();
  const auto end = bmData_->activeSegmentNextRowNumber();
  BOLT_CHECK_GE(end, rows.size());
  const auto begin = static_cast<exec::bm::RowNumber>(end - rows.size());

  splitRowsIntoPartitions(segment, begin, rows, input);
  activeRows_ += rows.size();
  numRows_ += input->size();
}

void BmStreamingWindowBuild::spill() {
  releasePartitionIfConsumed(true);
  if (returnedPartitionRows_ != 0) {
    if (auto partition = returnedPartition_.lock()) {
      if (auto bmPartition =
              std::dynamic_pointer_cast<BmWindowPartition>(partition)) {
        bmPartition->reclaimReadChunks();
      }
    }
    return;
  }
  spillActiveRows();
}

std::optional<common::SpillStats> BmStreamingWindowBuild::windowSpilledStats()
    const {
  if (spillStats_.spillRuns == 0) {
    return std::nullopt;
  }
  return spillStats_;
}

void BmStreamingWindowBuild::noMoreInput() {
  inputFinished_ = true;
  closeOpenPartition();
  const auto sealedChunks = bmData_ ? bmData_->heapTargetSealedChunks() : 0;
  if (sealedChunks > 0) {
    LOG(INFO) << "BM heap chunk sealing summary: pool=" << pool_->name()
              << ", targetBytes=" << kChunkHeapTargetBytes
              << ", sealedChunks=" << sealedChunks;
  }
}

bool BmStreamingWindowBuild::hasNextPartition() {
  releasePartitionIfConsumed();
  if (returnedPartitionRows_ != 0) {
    return false;
  }
  if (inputFinished_) {
    closeOpenPartition();
  }
  return !readyPartitions_.empty();
}

std::shared_ptr<exec::WindowPartition> BmStreamingWindowBuild::nextPartition() {
  BOLT_CHECK(hasNextPartition(), "No window partitions available");
  const auto activeRows = activeRowsInDescriptor(readyPartitions_.front());
  if (activeRows > 0) {
    prepareActiveSegmentForRead(readyPartitions_.front());
  }
  auto descriptor = std::move(readyPartitions_.front());
  readyPartitions_.pop_front();

  returnedPartitionRows_ = descriptor.numRows;
  returnedActiveRows_ = activeRows_ == 0 ? 0 : activeRows;

  auto partition = std::make_shared<BmWindowPartition>(
      bmData_.get(),
      pool_,
      partitionSchema_,
      std::move(descriptor),
      inversedInputChannels_,
      sortKeyInfo_,
      windowAccessStats_);
  returnedPartition_ = partition;
  return partition;
}

void BmStreamingWindowBuild::setInputAggregation(
    std::shared_ptr<BmEntirePartitionAggregation> aggregation) {
  BOLT_CHECK_EQ(numRows_, 0);
  inputAggregation_ = std::move(aggregation);
}

void BmStreamingWindowBuild::finish() {
  inputAggregation_.reset();
  readyPartitions_.clear();
  openPartition_.reset();
  returnedPartition_.reset();
  returnedPartitionRows_ = 0;
  returnedActiveRows_ = 0;
  releasedRowsPendingPop_ = 0;
  previousRow_ = PreviousRow{};
  inputFinished_ = false;
  activeRows_ = 0;
  bmData_.reset();
  if (allocationPool_ != nullptr) {
    allocationPool_->release();
  }
}

} // namespace bytedance::bolt::exec::window
