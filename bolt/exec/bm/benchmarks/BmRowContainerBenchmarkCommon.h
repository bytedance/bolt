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

#pragma once

#include "bolt/common/memory/bm/io/DiskIoSchedulerStats.h"
#include "bolt/exec/RowContainer.h"
#include "bolt/exec/Spill.h"
#include "bolt/exec/bm/BmRowContainer.h"
#include "bolt/exec/bm/benchmarks/BmRowContainerBenchmarkProfiles.h"
#include "bolt/vector/ComplexVector.h"

#include <gflags/gflags.h>

#include <memory>
#include <string>
#include <vector>

DECLARE_string(bolt_benchmark_bm_zstd_strategy);

namespace bytedance::bolt::exec::bm::benchmarks {

enum class SpillCompressionKind {
  kRaw,
  kLz4,
  kZstd,
  kOpenZl,
};

struct BenchmarkOptions {
  DatasetKind dataset{DatasetKind::kFixed};
  uint64_t dataBytes{0};
  vector_size_t batchRows{0};
  StringProfileOptions stringProfiles;
  SpillCompressionKind compression{SpillCompressionKind::kZstd};
};

struct ReusableInputBatches {
  std::vector<RowVectorPtr> batches;
  uint64_t rows{0};
};

struct BenchmarkContext {
  explicit BenchmarkContext(
      const std::string& name,
      uint64_t dataBytes,
      uint32_t memoryMultiplier = 0,
      SpillCompressionKind compression = SpillCompressionKind::kZstd);
  ~BenchmarkContext();

  std::shared_ptr<memory::MemoryPool> rootPool;
  std::shared_ptr<memory::MemoryPool> pool;
  std::shared_ptr<memory::bm::BufferManager> bufferManager;
  std::string spillDir;
  SpillCompressionKind compression{SpillCompressionKind::kZstd};
};

struct OldStoredRows {
  std::unique_ptr<RowContainer> container;
  std::vector<char*> rows;
};

struct BmStoredRows {
  std::unique_ptr<BmRowContainer> container;
  std::vector<char*> rows;
};

struct OldSpillData {
  std::unique_ptr<RowFormatInfo> rowFormat;
  SpillPartition partition;
};

struct BmSpillData {
  std::unique_ptr<BmRowContainer> container;
  SegmentId segment{0};
};

struct OldSpillWriteMetrics {
  uint64_t spillNs{0};
  uint64_t rows{0};
  uint64_t spillBytes{0};
  uint64_t files{0};
};

struct OldSpillReadMetrics {
  uint64_t createReaderNs{0};
  uint64_t nextBatchNs{0};
  uint64_t copyRowsNs{0};
  uint64_t listRowsNs{0};
  uint64_t batches{0};
  uint64_t rows{0};
  uint64_t serializedBytes{0};
};

struct BmSpillReadMetrics {
  uint64_t beginTimeNs{0};
  uint64_t listRowsNs{0};
  uint64_t windowLoadNs{0};
  uint64_t rows{0};
  uint64_t rowIds{0};
  uint64_t windows{0};
  bool resultPointers{false};
  memory::bm::BufferManagerStats statsDelta;
  memory::bm::DiskIoSchedulerStats ioStatsDelta;
};

BenchmarkOptions options(
    DatasetKind dataset,
    uint64_t dataBytes,
    SpillCompressionKind compression = SpillCompressionKind::kZstd);

uint64_t rowCount(const BenchmarkOptions& options);

uint64_t logicalBytesProcessed(const BenchmarkOptions& options);

void checkOldRowBasedSpillBenchmarkSupported(const BenchmarkOptions& options);

uint64_t benchmarkNowNs();

double nsToMs(uint64_t ns);

uint64_t counterDelta(uint64_t before, uint64_t after);

const char* spillCompressionName(SpillCompressionKind compression);

memory::bm::compress::CompressionKind bmCompressionKind(
    SpillCompressionKind compression);

bool shouldPrintSpillMetrics(
    const char* benchmark,
    DatasetKind dataset,
    SpillCompressionKind compression = SpillCompressionKind::kZstd);

std::vector<TypePtr> columnTypes(DatasetKind dataset);

RowTypePtr rowType(DatasetKind dataset);

RowVectorPtr makeInputBatch(
    memory::MemoryPool* pool,
    const BenchmarkOptions& options,
    uint64_t startRow,
    vector_size_t size);

ReusableInputBatches makeReusableInputBatches(
    memory::MemoryPool* pool,
    const BenchmarkOptions& options,
    uint64_t minReusableRows = 1);

void storeInputBatchOld(
    RowContainer& container,
    const RowVectorPtr& batch,
    std::vector<char*>* rows = nullptr);

void storeInputBatchBm(
    BmRowContainer& container,
    const RowVectorPtr& batch,
    std::vector<char*>* rows = nullptr);

void storeInputBatchOldBatch(
    RowContainer& container,
    const RowVectorPtr& batch);

void storeInputBatchBmBatch(
    BmRowContainer& container,
    const RowVectorPtr& batch,
    std::vector<char*>* rows = nullptr,
    BmBatchStringStoreMode stringStoreMode = BmBatchStringStoreMode::kCopy);

void storeReusableInputBatchesOld(
    RowContainer& container,
    const ReusableInputBatches& input,
    const BenchmarkOptions& options,
    std::vector<char*>* rows = nullptr);

void storeReusableInputBatchesBm(
    BmRowContainer& container,
    const ReusableInputBatches& input,
    const BenchmarkOptions& options,
    std::vector<char*>* rows = nullptr);

void storeReusableInputBatchesOldBatch(
    RowContainer& container,
    const ReusableInputBatches& input,
    const BenchmarkOptions& options);

void storeReusableInputBatchesBmBatch(
    BmRowContainer& container,
    const ReusableInputBatches& input,
    const BenchmarkOptions& options,
    std::vector<char*>* rows = nullptr,
    BmBatchStringStoreMode stringStoreMode = BmBatchStringStoreMode::kCopy);

std::unique_ptr<RowContainer> makeOldRowContainer(
    DatasetKind dataset,
    memory::MemoryPool* pool);

std::unique_ptr<RowContainer> makeOldKeyRowContainer(
    DatasetKind dataset,
    memory::MemoryPool* pool);

std::unique_ptr<BmRowContainer> makeBmRowContainer(
    DatasetKind dataset,
    const std::shared_ptr<memory::bm::BufferManager>& bufferManager,
    uint64_t chunkHeapTargetBytes = 0);

std::unique_ptr<BmRowContainer> makeBmKeyRowContainer(
    DatasetKind dataset,
    const std::shared_ptr<memory::bm::BufferManager>& bufferManager);

OldStoredRows storeOldRows(
    BenchmarkContext& context,
    const BenchmarkOptions& options,
    bool keepRows);

OldStoredRows storeOldKeyRows(
    BenchmarkContext& context,
    const BenchmarkOptions& options,
    bool keepRows);

BmStoredRows storeBmRows(
    BenchmarkContext& context,
    const BenchmarkOptions& options,
    bool keepRows);

BmStoredRows storeBmKeyRows(
    BenchmarkContext& context,
    const BenchmarkOptions& options,
    bool keepRows);

void storeOldRowsOnly(
    RowContainer& container,
    memory::MemoryPool* pool,
    const BenchmarkOptions& options,
    std::vector<char*>* rows = nullptr);

void storeBmRowsOnly(
    BmRowContainer& container,
    memory::MemoryPool* pool,
    const BenchmarkOptions& options,
    std::vector<char*>* rows = nullptr);

void extractOldRows(
    RowContainer& container,
    const std::vector<char*>& rows,
    const BenchmarkOptions& options,
    memory::MemoryPool* pool);

void extractBmRowsResident(
    BmRowContainer& container,
    const std::vector<char*>& rows,
    const BenchmarkOptions& options,
    memory::MemoryPool* pool);

void extractBmRowsResident(
    BmRowContainer& container,
    const std::vector<const char*>& rows,
    const BenchmarkOptions& options,
    memory::MemoryPool* pool);

void readBmSpill(
    BmRowContainer& container,
    SegmentId segment,
    const BenchmarkOptions& options,
    BmSpillReadMetrics* metrics = nullptr);

OldSpillData spillOldRows(
    BenchmarkContext& context,
    RowContainer& container,
    DatasetKind dataset,
    OldSpillWriteMetrics* metrics = nullptr);

BmSpillData spillBmRows(
    BenchmarkContext& context,
    const BenchmarkOptions& options);

std::unique_ptr<RowContainer> readOldSpillIntoNewRowContainer(
    BenchmarkContext& context,
    OldSpillData& spillData,
    DatasetKind dataset,
    OldSpillReadMetrics* metrics = nullptr,
    std::vector<char*>* restoredRows = nullptr);

void warmupStoreOld(const BenchmarkOptions& options);

void warmupStoreBm(const BenchmarkOptions& options);

void warmupStoreBatchOld(const BenchmarkOptions& options);

void warmupStoreBatchBm(
    const BenchmarkOptions& options,
    uint64_t chunkHeapTargetBytes,
    BmBatchStringStoreMode stringStoreMode);

void warmupReadOld(const BenchmarkOptions& options);

void warmupReadBm(const BenchmarkOptions& options);

void warmupSpillWriteOld(const BenchmarkOptions& options);

void warmupSpillWriteBm(const BenchmarkOptions& options);

void warmupSpillReadOld(const BenchmarkOptions& options);

void warmupSpillReadBm(const BenchmarkOptions& options);

} // namespace bytedance::bolt::exec::bm::benchmarks
