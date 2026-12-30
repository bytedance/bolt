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

#include "bolt/exec/Spill.h"
#include "bolt/common/base/CompareFlags.h"
#include "bolt/common/base/RuntimeMetrics.h"
#include "bolt/common/file/FileSystems.h"
#include "bolt/common/memory/MemoryResource.h"
#include "bolt/common/testutil/TestValue.h"
#include "bolt/exec/RowContainer.h"
#include "bolt/serializers/PrestoSerializer.h"

using bytedance::bolt::common::testutil::TestValue;
namespace bytedance::bolt::exec {
void SpillMergeStream::pop() {
  BOLT_CHECK(!closed_);
  if (++index_ >= size_) {
    setNextBatch();
  }
}

int32_t SpillMergeStream::compare(const MergeStream& other) const {
  BOLT_CHECK(!closed_);
  const auto& otherStream = static_cast<const SpillMergeStream&>(other);
  const auto& children = rowVector_->children();
  const auto& otherChildren = otherStream.current().children();
  for (const auto& [key, compareFlags] : sortingKeys()) {
    const auto result = children[key]
                            ->compare(
                                otherChildren[key].get(),
                                index_,
                                otherStream.index_,
                                compareFlags)
                            .value();
    if (result != 0) {
      return result;
    }
  }
  return 0;
}

void SpillMergeStream::close() {
  BOLT_CHECK(!closed_);
  closed_ = true;
  rowVector_.reset();
  decoded_.clear();
  rows_.resize(0);
  index_ = 0;
  size_ = 0;
}

SpillState::SpillState(
    const common::SpillConfig::SpillIOConfig& ioConfig,
    int32_t maxPartitions,
    const std::vector<SpillSortKey>& sortingKeys,
    uint64_t targetFileSize,
    memory::MemoryPool* pool,
    folly::Synchronized<common::SpillStats>* stats)
    : ioConfig_(ioConfig),
      maxPartitions_(maxPartitions),
      sortingKeys_(sortingKeys),
      targetFileSize_(targetFileSize),
      pool_(pool),
      stats_(stats),
      partitionWriters_(maxPartitions_) {
  spilledRowCount_.resize(maxPartitions_, 0);
}

std::vector<SpillSortKey> SpillState::makeSortingKeys(
    const std::vector<CompareFlags>& compareFlags) {
  std::vector<SpillSortKey> sortingKeys;
  sortingKeys.reserve(compareFlags.size());
  for (column_index_t i = 0; i < compareFlags.size(); ++i) {
    sortingKeys.emplace_back(i, compareFlags[i]);
  }
  return sortingKeys;
}

std::vector<SpillSortKey> SpillState::makeSortingKeys(
    const std::vector<column_index_t>& indices,
    const std::vector<CompareFlags>& compareFlags) {
  BOLT_CHECK(!indices.empty());
  BOLT_CHECK_EQ(indices.size(), compareFlags.size());
  std::vector<SpillSortKey> sortingKeys;
  sortingKeys.reserve(indices.size());
  for (auto i = 0; i < indices.size(); i++) {
    sortingKeys.emplace_back(indices[i], compareFlags[i]);
  }
  return sortingKeys;
}

void SpillState::setPartitionSpilled(uint32_t partition) {
  BOLT_DCHECK_LT(partition, maxPartitions_);
  BOLT_DCHECK_LT(spilledPartitionSet_.size(), maxPartitions_);
  BOLT_DCHECK(!spilledPartitionSet_.contains(partition));
  spilledPartitionSet_.insert(partition);
  ++stats_->wlock()->spilledPartitions;
  common::incrementGlobalSpilledPartitionStats();
}

void SpillState::updateSpilledInputBytes(uint64_t bytes) {
  auto statsLocked = stats_->wlock();
  statsLocked->spilledInputBytes += bytes;
  common::updateGlobalSpillMemoryBytes(bytes);
}

uint64_t SpillState::appendToPartition(
    uint32_t partition,
    const RowVectorPtr& rows) {
  BOLT_CHECK(
      isPartitionSpilled(partition), "Partition {} is not spilled", partition);

  BOLT_TEST_ADJUST(
      "bytedance::bolt::exec::SpillState::appendToPartition", this);

  BOLT_CHECK_NOT_NULL(
      ioConfig_.getSpillDirPathCb, "Spill directory callback not specified.");
  const std::string& spillDir = ioConfig_.getSpillDirPathCb();
  BOLT_CHECK(!spillDir.empty(), "Spill directory does not exist");
  // Ensure that partition exist before writing.
  if (partitionWriters_.at(partition) == nullptr) {
    partitionWriters_[partition] = std::make_unique<SpillWriter>(
        std::static_pointer_cast<const RowType>(rows->type()),
        sortingKeys_,
        fmt::format(
            "{}/{}-spill-{}{}",
            spillDir,
            ioConfig_.fileNamePrefix,
            partition,
            (immediateFlush_ ? "-flags" : "")),
        targetFileSize_,
        ioConfig_,
        pool_,
        stats_,
        maxBatchRows_,
        std::nullopt);
  }

  updateSpilledInputBytes(rows->estimateFlatSize());
  spilledRowCount_[partition] += rows->size();

  IndexRange range{0, rows->size()};
  if (immediateFlush_) {
    return partitionWriters_[partition]->writeAndFlush(
        rows, folly::Range<IndexRange*>(&range, 1));
  } else {
    return partitionWriters_[partition]->write(
        rows, folly::Range<IndexRange*>(&range, 1));
  }
}

uint64_t SpillState::appendToPartition(
    uint32_t partition,
    const std::vector<char*, memory::SlabAllocator<char*>>& rows,
    RowTypePtr type,
    const RowFormatInfo& info) {
  BOLT_CHECK(
      isPartitionSpilled(partition), "Partition {} is not spilled", partition);

  BOLT_TEST_ADJUST(
      "bytedance::bolt::exec::SpillState::appendToPartition", this);

  BOLT_CHECK_NOT_NULL(
      ioConfig_.getSpillDirPathCb, "Spill directory callback not specified.");
  const std::string& spillDir = ioConfig_.getSpillDirPathCb();
  BOLT_CHECK(!spillDir.empty(), "Spill directory does not exist");
  // Ensure that partition exist before writing.
  if (partitionWriters_.at(partition) == nullptr) {
    partitionWriters_[partition] = std::make_unique<SpillWriter>(
        type,
        sortingKeys_,
        fmt::format(
            "{}/{}-spill-{}", spillDir, ioConfig_.fileNamePrefix, partition),
        targetFileSize_,
        ioConfig_,
        pool_,
        stats_,
        maxBatchRows_,
        info);
  }

  spilledRowCount_[partition] += rows.size();

  auto spillBytes = partitionWriters_[partition]->write(rows, info);
  // for row based spill, spilled size is very close to input size
  updateSpilledInputBytes(spillBytes);
  return spillBytes;
}

SpillWriter* SpillState::partitionWriter(uint32_t partition) const {
  BOLT_DCHECK(isPartitionSpilled(partition));
  return partitionWriters_[partition].get();
}

void SpillState::finishFile(uint32_t partition) {
  auto* writer = partitionWriter(partition);
  if (writer == nullptr) {
    return;
  }
  writer->finishFile();
}

size_t SpillState::numFinishedFiles(uint32_t partition) const {
  if (!isPartitionSpilled(partition)) {
    return 0;
  }
  const auto* writer = partitionWriter(partition);
  if (writer == nullptr) {
    return 0;
  }
  return writer->numFinishedFiles();
}

SpillFiles SpillState::finish(uint32_t partition) {
  auto* writer = partitionWriter(partition);
  if (writer == nullptr) {
    return {};
  }
  return writer->finish();
}

const SpillPartitionNumSet& SpillState::spilledPartitionSet() const {
  return spilledPartitionSet_;
}

std::vector<std::string> SpillState::testingSpilledFilePaths() const {
  std::vector<std::string> spilledFiles;
  for (const auto& writer : partitionWriters_) {
    if (writer != nullptr) {
      const auto partitionSpilledFiles = writer->testingSpilledFilePaths();
      spilledFiles.insert(
          spilledFiles.end(),
          partitionSpilledFiles.begin(),
          partitionSpilledFiles.end());
    }
  }
  return spilledFiles;
}

std::vector<uint32_t> SpillState::testingSpilledFileIds(
    int32_t partitionNum) const {
  return partitionWriters_[partitionNum]->testingSpilledFileIds();
}

SpillPartitionNumSet SpillState::testingNonEmptySpilledPartitionSet() const {
  SpillPartitionNumSet partitionSet;
  for (uint32_t partition = 0; partition < maxPartitions_; ++partition) {
    if (partitionWriters_[partition] != nullptr) {
      partitionSet.insert(partition);
    }
  }
  return partitionSet;
}

std::vector<std::unique_ptr<SpillPartition>> SpillPartition::split(
    int numShards) {
  std::vector<std::unique_ptr<SpillPartition>> shards(numShards);
  const auto numFilesPerShard = files_.size() / numShards;
  int32_t numRemainingFiles = files_.size() % numShards;
  int fileIdx{0};
  for (int shard = 0; shard < numShards; ++shard) {
    SpillFiles files;
    auto numFiles = numFilesPerShard;
    if (numRemainingFiles-- > 0) {
      ++numFiles;
    }
    files.reserve(numFiles);
    while (files.size() < numFiles) {
      files.push_back(std::move(files_[fileIdx++]));
    }
    shards[shard] = std::make_unique<SpillPartition>(id_, std::move(files));
  }
  BOLT_CHECK_EQ(fileIdx, files_.size());
  files_.clear();
  return shards;
}

std::string SpillPartition::toString() const {
  return fmt::format(
      "SPILLED PARTITION[ID:{} FILES:{} SIZE:{} ROWCOUNT:{}]",
      id_.toString(),
      files_.size(),
      succinctBytes(size_),
      rowCount_);
}

std::unique_ptr<UnorderedStreamReader<BatchStream>>
SpillPartition::createUnorderedReader(
    memory::MemoryPool* pool,
    bool spillUringEnabled,
    bool isRowBased) {
  BOLT_CHECK_NOT_NULL(pool);
  std::vector<std::unique_ptr<BatchStream>> streams;
  streams.reserve(files_.size());
  for (auto& fileInfo : files_) {
    if (isRowBased) {
      streams.push_back(RowBasedFileSpillBatchStream::create(
          RowBasedSpillReadFile::create(fileInfo, pool, spillUringEnabled)));
    } else {
      streams.push_back(FileSpillBatchStream::create(
          SpillReadFile::create(fileInfo, pool, spillUringEnabled)));
    }
  }
  files_.clear();
  return std::make_unique<UnorderedStreamReader<BatchStream>>(
      std::move(streams));
}

uint32_t FileSpillMergeStream::id() const {
  BOLT_CHECK(!closed_);
  return spillFile_->id();
}

std::unique_ptr<SpillMergeStream> ConcatFilesSpillMergeStream::create(
    uint32_t id,
    std::vector<std::unique_ptr<SpillReadFile>> spillFiles) {
  auto spillStream = std::unique_ptr<ConcatFilesSpillMergeStream>(
      new ConcatFilesSpillMergeStream(id, std::move(spillFiles)));
  spillStream->nextBatch();
  return spillStream;
}

uint32_t ConcatFilesSpillMergeStream::id() const {
  return id_;
}

void ConcatFilesSpillMergeStream::nextBatch() {
  BOLT_CHECK(!closed_);
  index_ = 0;
  for (; fileIndex_ < spillFiles_.size(); ++fileIndex_) {
    BOLT_CHECK_NOT_NULL(spillFiles_[fileIndex_]);
    if (spillFiles_[fileIndex_]->nextBatch(rowVector_)) {
      BOLT_CHECK_NOT_NULL(rowVector_);
      size_ = rowVector_->size();
      return;
    }
    spillFiles_[fileIndex_].reset();
  }
  size_ = 0;
  close();
}

void ConcatFilesSpillMergeStream::close() {
  BOLT_CHECK(!closed_);
  SpillMergeStream::close();
  spillFiles_.clear();
}

const std::vector<SpillSortKey>& ConcatFilesSpillMergeStream::sortingKeys()
    const {
  BOLT_CHECK(!closed_);
  return spillFiles_[fileIndex_]->sortingKeys();
}

std::unique_ptr<BatchStream> ConcatFilesSpillBatchStream::create(
    std::vector<std::unique_ptr<SpillReadFile>> spillFiles) {
  auto* spillStream = new ConcatFilesSpillBatchStream(std::move(spillFiles));
  return std::unique_ptr<BatchStream>(spillStream);
}

bool ConcatFilesSpillBatchStream::nextBatch(RowVectorPtr& batch) {
  return nextBatch(batch, 0);
}

bool ConcatFilesSpillBatchStream::nextBatch(
    RowVectorPtr& batch,
    vector_size_t resultOffset) {
  TestValue::adjust(
      "bytedance::bolt::exec::ConcatFilesSpillBatchStream::nextBatch", nullptr);
  BOLT_CHECK(!atEnd_);
  if (resultOffset == 0) {
    BOLT_CHECK_NULL(batch);
  } else {
    BOLT_CHECK_NOT_NULL(batch);
  }
  for (; fileIndex_ < spillFiles_.size(); ++fileIndex_) {
    BOLT_CHECK_NOT_NULL(spillFiles_[fileIndex_]);
    if (spillFiles_[fileIndex_]->nextBatch(batch, resultOffset)) {
      BOLT_CHECK_NOT_NULL(batch);
      return true;
    }
    spillFiles_[fileIndex_].reset();
  }
  spillFiles_.clear();
  atEnd_ = true;
  return false;
}

bool ConcatFilesSpillBatchStream::supportsAppendInDeserialize() const {
  for (const auto& spillFile : spillFiles_) {
    if (spillFile != nullptr && !spillFile->supportsAppendInDeserialize()) {
      return false;
    }
  }
  return true;
}

void FileSpillMergeStream::nextBatch() {
  BOLT_CHECK(!closed_);
  MicrosecondTimer timer(&spillReadTimeUs_);
  index_ = 0;
  if (!spillFile_->nextBatch(rowVector_)) {
    spillReadIOTimeUs_ += spillFile_->getSpillReadIOTime();
    size_ = 0;
    close();
    return;
  }
  size_ = rowVector_->size();
}

void FileSpillMergeStream::close() {
  BOLT_CHECK(!closed_);
  SpillMergeStream::close();
  std::string filePath = spillFile_->testingFilePath();
  spillFile_.reset();
  auto fs = filesystems::getFileSystem(filePath, nullptr);
  fs->remove(filePath);
}

std::unique_ptr<TreeOfLosers<SpillMergeStream>>
SpillPartition::createOrderedReader(
    memory::MemoryPool* pool,
    bool spillUringEnabled) {
  std::vector<std::unique_ptr<SpillMergeStream>> streams;
  streams.reserve(files_.size());
  for (auto& fileInfo : files_) {
    auto startCreateReadFile = getCurrentTimeMicro();
    auto spillReadFile =
        SpillReadFile::create(fileInfo, pool, spillUringEnabled);
    streams.push_back(FileSpillMergeStream::createWithInitTime(
        std::move(spillReadFile), getCurrentTimeMicro() - startCreateReadFile));
  }
  files_.clear();
  // Check if the partition is empty or not.
  if (FOLLY_UNLIKELY(streams.empty())) {
    return nullptr;
  }
  return std::make_unique<TreeOfLosers<SpillMergeStream>>(std::move(streams));
}

std::unique_ptr<TreeOfLosers<RowBasedSpillMergeStream>>
SpillPartition::createRowBasedOrderedReader(
    memory::MemoryPool* pool,
    RowContainer* const rows,
    bool canJit,
    bool spillUringEnabled) {
#ifdef ENABLE_BOLT_JIT
  bolt::jit::CompiledModuleSP jitModule;
  if (rows != nullptr && canJit && RowContainer::JITable(rows->keyTypes())) {
    // Extract compare flags from sorting keys
    std::vector<CompareFlags> cmpFlags;
    for (const auto& sortKey : files_[0].sortingKeys) {
      cmpFlags.push_back(sortKey.second);
    }

    if (cmpFlags.empty()) {
      cmpFlags.resize(rows->keyTypes().size(), CompareFlags());
    }
    jitModule = std::get<0>(rows->codegenCompare(
        rows->keyTypes(),
        cmpFlags,
        bytedance::bolt::jit::CmpType::CMP_SPILL,
        true));
    LOG(INFO) << "JIT enabled for row based spill ordered reader!";
  }
#endif

  std::vector<std::unique_ptr<RowBasedSpillMergeStream>> streams;
  streams.reserve(files_.size());
  for (auto& fileInfo : files_) {
    BOLT_CHECK(fileInfo.rowInfo.has_value());
    streams.push_back(RowBasedFileSpillMergeStream::create(
        RowBasedSpillReadFile::create(fileInfo, pool, spillUringEnabled)
#ifdef ENABLE_BOLT_JIT
            ,
        jitModule
#endif
        ));
  }
  files_.clear();
  // Check if the partition is empty or not.
  if (FOLLY_UNLIKELY(streams.empty())) {
    return nullptr;
  }
  return std::make_unique<TreeOfLosers<RowBasedSpillMergeStream>>(
      std::move(streams));
}

std::unique_ptr<TreeOfLosers<RowBasedSpillMergeStream>>
SpillPartition::createRowBasedOrderedReaderWithLength(
    memory::MemoryPool* pool,
    RowContainer* const rows,
    bool canJit,
    bool spillUringEnabled) {
#ifdef ENABLE_BOLT_JIT
  bolt::jit::CompiledModuleSP jitModule;
  if (rows != nullptr && canJit && RowContainer::JITable(rows->keyTypes())) {
    // Extract compare flags from sorting keys
    std::vector<CompareFlags> cmpFlags;
    for (const auto& sortKey : files_[0].sortingKeys) {
      cmpFlags.push_back(sortKey.second);
    }

    if (cmpFlags.empty()) {
      cmpFlags.resize(rows->keyTypes().size(), CompareFlags());
    }
    jitModule = std::get<0>(rows->codegenCompare(
        rows->keyTypes(),
        cmpFlags,
        bytedance::bolt::jit::CmpType::CMP_SPILL,
        true));
    LOG(INFO) << "JIT enabled for row based spill ordered reader!";
  }
#endif

  std::vector<std::unique_ptr<RowBasedSpillMergeStream>> streams;
  streams.reserve(files_.size());
  for (auto& fileInfo : files_) {
    BOLT_CHECK(fileInfo.rowInfo.has_value());
    streams.push_back(RowBasedFileSpillMergeStream::createWithLength(
        RowBasedSpillReadFile::create(fileInfo, pool, spillUringEnabled)
#ifdef ENABLE_BOLT_JIT
            ,
        jitModule
#endif
        ));
  }
  files_.clear();
  // Check if the partition is empty or not.
  if (FOLLY_UNLIKELY(streams.empty())) {
    return nullptr;
  }
  return std::make_unique<TreeOfLosers<RowBasedSpillMergeStream>>(
      std::move(streams));
}

SpillPartitionIdSet toSpillPartitionIdSet(
    const SpillPartitionSet& partitionSet) {
  SpillPartitionIdSet partitionIdSet;
  partitionIdSet.reserve(partitionSet.size());
  for (auto& partitionEntry : partitionSet) {
    partitionIdSet.insert(partitionEntry.first);
  }
  return partitionIdSet;
}

tsan_atomic<int32_t>& testingSpillPct() {
  static tsan_atomic<int32_t> spillPct = 0;
  return spillPct;
}

tsan_atomic<int32_t>& testingSpillCounter() {
  static tsan_atomic<int32_t> spillCounter = 0;
  return spillCounter;
}

TestScopedSpillInjection::TestScopedSpillInjection(
    int32_t spillPct,
    int32_t maxInjections) {
  BOLT_CHECK_EQ(testingSpillCounter(), 0);
  testingSpillPct() = spillPct;
  testingSpillCounter() = maxInjections;
}

TestScopedSpillInjection::~TestScopedSpillInjection() {
  testingSpillPct() = 0;
  testingSpillCounter() = 0;
}

bool testingTriggerSpill() {
  // Do not evaluate further if trigger is not set.
  if (testingSpillCounter() <= 0 || testingSpillPct() <= 0) {
    return false;
  }
  if (folly::Random::rand32() % 100 < testingSpillPct()) {
    return testingSpillCounter()-- > 0;
  }
  return false;
}
} // namespace bytedance::bolt::exec
