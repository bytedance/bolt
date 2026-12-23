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

#include "bolt/common/memory/bm/BufferManager.h"

#include "bolt/common/base/Exceptions.h"
#include "bolt/common/memory/Allocation.h"
#include "bolt/common/memory/bm/BlockMemory.h"
#include "bolt/common/memory/bm/BlockStateMachine.h"
#include "bolt/common/memory/bm/BufferManagerReclaimer.h"
#include "bolt/common/memory/bm/BufferManagerStats.h"
#include "bolt/common/memory/bm/EvictionQueue.h"
#include "bolt/common/memory/bm/SpillCandidateProvider.h"
#include "bolt/common/memory/bm/SpillStore.h"
#include "bolt/common/memory/bm/SpillWriteDriver.h"
#include "bolt/common/memory/bm/compress/CompressionAlgorithm.h"

#include <glog/logging.h>

#include <utility>

namespace bytedance::bolt::memory::bm {
namespace {

constexpr const char* kDefaultAllocationPoolSuffix = ".default_allocation";

bool shouldAllocateHugePageAligned(size_t size) {
  return size >= AllocationTraits::kHugePageSize;
}

void applySpillCompressionOptions(BufferManagerConfig& config) {
  if (!config.spillCompression.has_value()) {
    return;
  }
  const auto& options = *config.spillCompression;
  const auto& compressionKind = options.kind;
  BOLT_USER_CHECK(
      compressionKind.empty() || compressionKind == "none" ||
          compressionKind == "zstd" || compressionKind == "openzl",
      "Unsupported BufferManager spill compression kind '{}'; allowed "
      "values are none, zstd and openzl",
      compressionKind);
  auto& compressionConfig = config.spillStoreConfig.compressionConfig;
  if (compressionKind == "none") {
    compressionConfig.kind = compress::CompressionKind::kNone;
  } else if (compressionKind == "openzl") {
    compressionConfig.kind = compress::CompressionKind::kOpenZlFrame;
  } else {
    compressionConfig.kind = compress::CompressionKind::kZstdFrame;
  }
  if (options.level.has_value()) {
    compress::SetCompressionLevel(compressionConfig, *options.level);
  }
  // Only the resolved typed configuration is retained by the manager.
  config.spillCompression.reset();
}

} // namespace

std::shared_ptr<BufferManager> BufferManager::Create(
    MemoryPool& parent,
    BufferManagerConfig config) {
  BOLT_CHECK(!config.poolName.empty());
  applySpillCompressionOptions(config);
  auto manager =
      std::shared_ptr<BufferManager>(new BufferManager(std::move(config)));
  manager->Initialize(parent);
  return manager;
}

BufferManager::BufferManager(BufferManagerConfig config)
    : config_(std::move(config)),
      accounting_(std::make_unique<BufferManagerStatsCollector>()),
      evictionQueue_(std::make_unique<EvictionQueue>()) {}

BufferManager::~BufferManager() {
  ReleaseUnusedReservation();
}

void BufferManager::Initialize(MemoryPool& parent) {
  aggregatePool_ = parent.addAggregateChild(
      config_.poolName,
      std::make_unique<BufferManagerReclaimer>(
          weak_from_this(), config_.arbitrationReclaimer));
  BOLT_CHECK_NOT_NULL(aggregatePool_);
  spillStore_ = std::make_unique<SpillStore>(config_.spillStoreConfig);
}

std::shared_ptr<MemoryPool> BufferManager::addOperatorPool(
    const std::string& name) {
  BOLT_CHECK(!name.empty());
  BOLT_CHECK_NOT_NULL(aggregatePool_);
  // v1 keeps allocation leaves thread-safe. For strictly thread-local BM
  // instances this can be optimized to addLeafChild(name, false) later.
  auto pool = aggregatePool_->addLeafChild(
      name,
      true,
      std::make_unique<BufferManagerReclaimer>(
          weak_from_this(), config_.arbitrationReclaimer));
  BOLT_CHECK_NOT_NULL(pool);
  allocationPools_.push_back(pool);
  return pool;
}

std::shared_ptr<MemoryPool> BufferManager::defaultAllocationPool() {
  if (defaultAllocationPool_ == nullptr) {
    defaultAllocationPool_ =
        addOperatorPool(config_.poolName + kDefaultAllocationPoolSuffix);
  }
  return defaultAllocationPool_;
}

BufferHandle BufferManager::Allocate(size_t size, MemoryTag tag) {
  return Allocate(size, tag, defaultAllocationPool());
}

BufferHandle BufferManager::Allocate(
    size_t size,
    MemoryTag tag,
    const std::shared_ptr<MemoryPool>& allocationPool) {
  return AllocateOne(size, tag, allocationPool);
}

std::vector<BufferHandle>
BufferManager::BatchAllocate(size_t count, size_t size, MemoryTag tag) {
  if (count == 0) {
    return {};
  }
  const auto allocationPool = defaultAllocationPool();
  std::vector<BufferHandle> handles;
  handles.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    handles.push_back(AllocateOne(size, tag, allocationPool));
  }
  return handles;
}

void BufferManager::ValidateAllocationPool(
    const std::shared_ptr<MemoryPool>& allocationPool) const {
  BOLT_CHECK_NOT_NULL(aggregatePool_);
  BOLT_CHECK_NOT_NULL(allocationPool);
  BOLT_CHECK_EQ(
      allocationPool->kind(),
      MemoryPool::Kind::kLeaf,
      "BM allocation pool must be a leaf, pool={}",
      allocationPool->name());
  BOLT_CHECK(
      allocationPool->parent() == aggregatePool_.get(),
      "BM allocation pool {} is not a direct leaf of aggregate {}",
      allocationPool->name(),
      aggregatePool_->name());
}

BufferHandle BufferManager::AllocateOne(
    size_t size,
    MemoryTag tag,
    const std::shared_ptr<MemoryPool>& allocationPool) {
  BOLT_CHECK_GT(size, 0);
  ValidateAllocationPool(allocationPool);
  auto memory = std::make_shared<BlockMemory>(nextBlockId_++, size, tag);
  memory->allocationPool = allocationPool;
  memory->payload = shouldAllocateHugePageAligned(size)
      ? IoBuffer::allocateHugePageAlignedFromPool(allocationPool.get(), size)
      : IoBuffer::allocateFromPool(allocationPool.get(), size);
  memory->pinCount = 1;
  accounting_->RecordAllocate(*memory);
  memory->owner = weak_from_this();
  auto handle = std::make_shared<BlockHandle>(std::move(memory));
  return MakeHandle(handle);
}

bool BufferManager::MaybeReserve(size_t size) {
  return defaultAllocationPool()->maybeReserve(size);
}

void BufferManager::ReleaseUnusedReservation() {
  for (const auto& pool : allocationPools_) {
    if (pool != nullptr) {
      pool->release();
    }
  }
}

BufferHandle BufferManager::Pin(const std::shared_ptr<BlockHandle>& block) {
  BOLT_CHECK_NOT_NULL(block);
  accounting_->RecordPinRequest(block->tag());
  auto& memory = *block->memory_;
  switch (memory.state) {
    case BlockMemoryState::kInMemory:
      return PinInMemory(block);
    case BlockMemoryState::kSpilled:
      return PinSpilled(block);
    case BlockMemoryState::kPrefetching:
      return PinPrefetching(block);
    case BlockMemoryState::kSpilling:
      BOLT_FAIL(
          "BM cannot pin a block while it is spilling, block_id={}", memory.id);
  }
  BOLT_FAIL("BM encountered unknown block state, block_id={}", memory.id);
}

std::vector<BufferHandle> BufferManager::BatchPin(
    std::span<const std::shared_ptr<BlockHandle>> blocks) {
  accounting_->RecordBatchPin();
  // Protect the entire resident part of the batch before decoding any
  // spilled block. Decoding may reclaim other unpinned blocks.
  std::vector<BufferHandle> handles(blocks.size());
  for (size_t i = 0; i < blocks.size(); ++i) {
    const auto& block = blocks[i];
    BOLT_CHECK_NOT_NULL(block);
    auto& memory = *block->memory_;
    if (memory.state == BlockMemoryState::kInMemory) {
      handles[i] = Pin(block);
    } else if (memory.state == BlockMemoryState::kSpilled) {
      SubmitRead(block, config_.readPriority);
    }
  }
  for (size_t i = 0; i < blocks.size(); ++i) {
    if (!handles[i].valid()) {
      handles[i] = Pin(blocks[i]);
    }
  }
  return handles;
}

void BufferManager::Prefetch(
    std::span<const std::shared_ptr<BlockHandle>> blocks) {
  accounting_->RecordPrefetch();
  for (const auto& block : blocks) {
    BOLT_CHECK_NOT_NULL(block);
    auto& memory = *block->memory_;
    if (memory.state == BlockMemoryState::kSpilled) {
      SubmitRead(block, config_.prefetchPriority);
    }
  }
}

void BufferManager::SpillBlocks(
    std::span<const std::shared_ptr<BlockHandle>> blocks) {
  auto driver = MakeSpillWriteDriver();
  driver.Spill(0, MakeBlockHandleSpillCandidateProvider(blocks));
}

bool BufferManager::HasSpillBacking(
    const std::shared_ptr<BlockHandle>& block) const {
  BOLT_CHECK_NOT_NULL(block);
  BOLT_CHECK_NOT_NULL(block->memory_);
  return block->memory_->segment.has_value();
}

bool BufferManager::IsDirty(const std::shared_ptr<BlockHandle>& block) const {
  BOLT_CHECK_NOT_NULL(block);
  BOLT_CHECK_NOT_NULL(block->memory_);
  return block->memory_->dirty;
}

bool BufferManager::IsSpilled(const std::shared_ptr<BlockHandle>& block) const {
  BOLT_CHECK_NOT_NULL(block);
  BOLT_CHECK_NOT_NULL(block->memory_);
  return block->memory_->state == BlockMemoryState::kSpilled;
}

void BufferManager::MarkDirty(const std::shared_ptr<BlockHandle>& block) {
  BOLT_CHECK_NOT_NULL(block);
  BOLT_CHECK_NOT_NULL(block->memory_);
  auto& memory = *block->memory_;
  BOLT_CHECK(
      memory.state == BlockMemoryState::kInMemory,
      "BM can only mark resident blocks dirty, block_id={}",
      memory.id);
  memory.dirty = true;
}

void BufferManager::SetBlockDescriptor(
    const std::shared_ptr<BlockHandle>& block,
    std::shared_ptr<const BlockDescriptor> descriptor) {
  BOLT_CHECK_NOT_NULL(block);
  BOLT_CHECK_NOT_NULL(block->memory_);
  BOLT_CHECK_NOT_NULL(descriptor);
  auto& memory = *block->memory_;
  BOLT_CHECK(
      memory.owner.lock().get() == this,
      "BM cannot set a descriptor through a different manager, block_id={}",
      memory.id);
  BOLT_CHECK(
      memory.state == BlockMemoryState::kInMemory,
      "BM can only set a descriptor on a resident block, block_id={}",
      memory.id);
  BOLT_CHECK_GT(
      memory.pinCount,
      0,
      "BM can only set a descriptor while the block is pinned, block_id={}",
      memory.id);
  BOLT_CHECK(
      !memory.descriptor,
      "BM block descriptor is immutable once set, block_id={}",
      memory.id);
  ValidateBlockDescriptor(*descriptor, memory.size);
  memory.descriptor = std::move(descriptor);
}

uint64_t BufferManager::DiscardCleanResidentBlocks(
    std::span<const std::shared_ptr<BlockHandle>> blocks) {
  uint64_t reclaimed = 0;
  for (const auto& block : blocks) {
    if (!block || !block->memory_) {
      continue;
    }
    auto& memory = *block->memory_;
    if (!BlockStateMachine::CanDiscardResidentWithBacking(memory)) {
      continue;
    }

    accounting_->OnCleanResidentDiscarded(memory);
    auto payload = BlockStateMachine::DiscardResidentWithBacking(memory);
    reclaimed += memory.size;
  }
  accounting_->RecordReclaimedBytes(reclaimed);
  return reclaimed;
}

uint64_t BufferManager::Reclaim(uint64_t targetBytes) {
  accounting_->RecordReclaim();

  auto driver = MakeSpillWriteDriver();
  const auto reclaimed = driver.Spill(
      targetBytes, [this]() { return evictionQueue_->PopEvictable(); });

  return reclaimed;
}

uint64_t BufferManager::reclaimableBytes() const {
  return accounting_->reclaimableBytes();
}

BufferManagerStats BufferManager::stats() const {
  auto result = accounting_->stats();
  const auto queueStats = evictionQueue_->stats();
  result.evictionQueueSize = queueStats.size;
  result.evictionQueueStaleEntries = queueStats.staleEntries;
  result.reclaimSkippedBlocks = queueStats.staleEntries;
  return result;
}

std::vector<BufferManagerTagStats> BufferManager::tagStats() const {
  return accounting_->tagStats();
}

std::string BufferManager::debugString() const {
  return toDebugString(stats(), accounting_->allTagStats());
}

void BufferManager::Unpin(const std::shared_ptr<BlockHandle>& block) noexcept {
  if (!block || !block->memory_) {
    LOG(FATAL) << "BM Unpin received invalid block handle";
  }

  auto& memory = *block->memory_;
  if (memory.pinCount == 0) {
    LOG(FATAL) << "BM Unpin underflow, block_id=" << memory.id
               << ", tag=" << toString(memory.tag);
  }
  BlockStateMachine::Unpin(memory);
  if (memory.pinCount == 0 && memory.state == BlockMemoryState::kInMemory) {
    accounting_->OnResidentUnpinned(memory);
    evictionQueue_->Add(block->memory_);
  }
}

BufferHandle BufferManager::PinInMemory(
    const std::shared_ptr<BlockHandle>& block) {
  auto& memory = *block->memory_;
  BOLT_CHECK(memory.payload.has_value(), "resident BM block has no payload");
  accounting_->OnResidentPinned(memory);
  BlockStateMachine::PinResident(memory);
  accounting_->RecordPinInMemory();
  return MakeHandle(block);
}

BufferHandle BufferManager::PinSpilled(
    const std::shared_ptr<BlockHandle>& block) {
  SubmitRead(block, config_.readPriority);
  return PinPrefetching(block);
}

BufferHandle BufferManager::PinPrefetching(
    const std::shared_ptr<BlockHandle>& block) {
  auto& memory = *block->memory_;
  auto read = BlockStateMachine::ConsumePrefetch(memory);
  accounting_->OnReadFutureConsumed(memory);
  if (!read.ok()) {
    accounting_->RecordReadIoFailure();
    BlockStateMachine::MarkReadFailed(memory);
    BOLT_FAIL(
        "BM spill read failed, block_id={}, io_error={}, native_error={}, bytes={}",
        memory.id,
        static_cast<int>(read.io.error),
        read.io.nativeErrorCode,
        read.io.bytes);
  }

  accounting_->OnReadCompleted(memory, read);
  BlockStateMachine::CompleteReadKeepBacking(memory, std::move(read.io.buffer));
  return MakeHandle(block);
}

void BufferManager::SubmitRead(
    const std::shared_ptr<BlockHandle>& block,
    IoPriority priority) {
  auto& memory = *block->memory_;
  BOLT_CHECK(
      memory.state == BlockMemoryState::kSpilled,
      "BM read submission expects a spilled block");
  BOLT_CHECK(memory.segment.has_value());
  ValidateAllocationPool(memory.allocationPool);

  auto future = spillStore_->SubmitReadBlock(
      *memory.segment,
      memory.size,
      priority,
      memory.id,
      memory.allocationPool.get());
  BlockStateMachine::SubmitRead(memory, std::move(future));
  accounting_->OnReadSubmitted(memory);
}

SpillWriteDriver BufferManager::MakeSpillWriteDriver() {
  return SpillWriteDriver{
      config_.maxReclaimWriteInflight,
      config_.writePriority,
      [this](
          IoBuffer& payload,
          size_t rawSize,
          IoPriority priority,
          std::shared_ptr<const BlockDescriptor> descriptor) {
        return spillStore_->SubmitWriteBlock(
            payload, rawSize, priority, std::move(descriptor));
      },
      *accounting_};
}

BufferHandle BufferManager::MakeHandle(
    const std::shared_ptr<BlockHandle>& block) {
  auto& memory = *block->memory_;
  BOLT_CHECK(memory.payload.has_value());
  BOLT_CHECK(memory.payload->valid());
  return BufferHandle{weak_from_this(), block, memory.payload->data()};
}

void BufferManager::OnBlockMemoryDestroy(const BlockMemory& memory) noexcept {
  accounting_->OnBlockMemoryDestroy(memory);
}

} // namespace bytedance::bolt::memory::bm
