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

#include "bolt/common/memory/HashStringAllocator.h"
#include "bolt/common/base/tests/GTestUtils.h"

#include <algorithm>
#include <cstring>

#include <folly/Random.h>

#include <folly/container/F14Map.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <stdexcept>
namespace bytedance::bolt {
namespace {
struct Multipart {
  HashStringAllocator::Position start;
  HashStringAllocator::Position current;
  uint64_t size = 0;
  std::string reference;
};

class HashStringAllocatorTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    pool_ = memory::memoryManager()->addLeafPool();
    allocator_ = std::make_unique<HashStringAllocator>(pool_.get());
    rng_.seed(1);
  }

  HashStringAllocator::Header* allocate(int32_t numBytes) {
    auto result = allocator_->allocate(numBytes);
    EXPECT_GE(result->size(), numBytes);
    initializeContents(result);
    return result;
  }

  void initializeContents(HashStringAllocator::Header* header) {
    auto sequence = ++sequence_;
    int32_t numWords = header->size() / sizeof(void*);
    void** ptr = reinterpret_cast<void**>(header->begin());
    ptr[0] = reinterpret_cast<void*>(sequence);
    for (int32_t offset = 1; offset < numWords; offset++) {
      ptr[offset] = ptr + offset + sequence;
    }
  }

  static void checkMultipart(const Multipart& data) {
    std::string storage;
    auto view = StringView(data.start.position, data.reference.size());
    auto contiguous = HashStringAllocator::contiguousString(view, storage);
    EXPECT_EQ(StringView(data.reference), contiguous);
  }

  void checkAndFree(Multipart& data) {
    checkMultipart(data);
    data.reference.clear();
    allocator_->free(data.start.header);
    data.start = HashStringAllocator::Position::null();
  }

  uint32_t rand32() {
    return folly::Random::rand32(rng_);
  }

  std::string randomString(int32_t size = 0) {
    std::string result;
    result.resize(
        size != 0 ? size
                  : 20 +
                (rand32() % 10 > 8 ? rand32() % 200 : 1000 + rand32() % 1000));
    for (auto i = 0; i < result.size(); ++i) {
      result[i] = 32 + (rand32() % 96);
    }
    return result;
  }

  std::shared_ptr<memory::MemoryPool> pool_;
  std::unique_ptr<HashStringAllocator> allocator_;
  int32_t sequence_ = 0;
  folly::Random::DefaultGenerator rng_;
};

TEST_F(HashStringAllocatorTest, isContiguous) {
  ASSERT_TRUE(HashStringAllocator::isContiguous(StringView("inline")));

  auto* header = allocate(32);
  ASSERT_TRUE(HashStringAllocator::isContiguous(
      StringView(header->begin(), header->size())));
  ASSERT_FALSE(HashStringAllocator::isContiguous(
      StringView(header->begin(), header->size() + 1)));

  allocator_->free(header);

  for (const int32_t overflowBytes : {1, 8}) {
    auto* first = allocate(32);
    auto* second = allocate(32);
    auto** continuation = reinterpret_cast<HashStringAllocator::Header**>(
        first->end() - HashStringAllocator::Header::kContinuedPtrSize);
    *continuation = second;
    first->setContinued();

    std::memset(first->begin(), 'a', first->usableSize());
    std::memset(second->begin(), 'b', overflowBytes);
    const auto stringSize = first->usableSize() + overflowBytes;
    StringView multipart(first->begin(), stringSize);

    ASSERT_FALSE(HashStringAllocator::isContiguous(multipart));
    ASSERT_LE(stringSize, first->size());

    std::string storage;
    const auto contiguous =
        HashStringAllocator::contiguousString(multipart, storage);
    const auto expected =
        std::string(first->usableSize(), 'a') + std::string(overflowBytes, 'b');
    EXPECT_EQ(contiguous, StringView(expected));

    allocator_->free(first);
  }
}

TEST_F(HashStringAllocatorTest, headerToString) {
  ASSERT_NO_THROW(allocator_->toString());

  auto h1 = allocate(123);
  auto h2 = allocate(456);

  ASSERT_EQ(h1->toString(), "size: 123");
  ASSERT_EQ(h2->toString(), "size: 456");

  allocator_->free(h1);
  ASSERT_EQ(h1->toString(), "|free| size: 123");
  ASSERT_EQ(h2->toString(), "size: 456, previous is free (123 bytes)");

  auto h3 = allocate(123'456);
  ASSERT_EQ(h3->toString(), "size: 123456");

  ASSERT_NO_THROW(allocator_->toString());

  ByteOutputStream stream(allocator_.get());
  auto h4 = allocator_->newWrite(stream).header;
  std::string data(123'456, 'x');
  stream.appendStringView(data);
  allocator_->finishWrite(stream, 0);

  ASSERT_EQ(h4->toString(), "|multipart| size: 123 [64913, 58436]");

  ASSERT_EQ(
      h4->nextContinued()->toString(),
      "|multipart| size: 64913 [58436], at end");

  ASSERT_EQ(h4->nextContinued()->nextContinued()->toString(), "size: 58436");

  ASSERT_NO_THROW(allocator_->toString());
}

TEST_F(HashStringAllocatorTest, allocate) {
  for (auto count = 0; count < 3; ++count) {
    std::vector<HashStringAllocator::Header*> headers;
    for (auto i = 0; i < 10'000; ++i) {
      headers.push_back(allocate((i % 10) * 10));
    }
    EXPECT_FALSE(allocator_->isEmpty());
    allocator_->checkConsistency();
    for (int32_t step = 7; step >= 1; --step) {
      for (auto i = 0; i < headers.size(); i += step) {
        if (headers[i]) {
          allocator_->free(headers[i]);
          headers[i] = nullptr;
        }
      }
      allocator_->checkConsistency();
    }
  }
  EXPECT_TRUE(allocator_->isEmpty());
  // We allow for some free overhead for free lists after all is freed.
  EXPECT_LE(allocator_->retainedSize() - allocator_->freeSpace(), 250);
}

TEST_F(HashStringAllocatorTest, allocateLarge) {
  // Verify that allocate() can handle sizes larger than the largest class size
  // supported by memory allocators, that is, 256 pages.
  auto size =
      memory::AllocationTraits::pageBytes(pool_->largestSizeClass() + 1);
  auto header = allocate(size);
  allocator_->free(header);
  EXPECT_EQ(0, allocator_->retainedSize());
}

TEST_F(HashStringAllocatorTest, finishWrite) {
  ByteOutputStream stream(allocator_.get());
  auto start = allocator_->newWrite(stream);

  // Write a short string.
  stream.appendStringView(std::string_view("abc"));
  auto [firstStart, firstFinish] = allocator_->finishWrite(stream, 0);

  ASSERT_EQ(start.header, firstStart.header);
  ASSERT_EQ(HashStringAllocator::offset(firstStart.header, firstFinish), 3);

  // Replace short string with a long string that uses two bytes short of
  // available space.
  allocator_->extendWrite(start, stream);
  std::string longString(start.header->size() - 2, 'x');
  stream.appendStringView(longString);
  auto [longStart, longFinish] = allocator_->finishWrite(stream, 0);

  ASSERT_EQ(start.header, longStart.header);
  ASSERT_EQ(
      HashStringAllocator::offset(longStart.header, longFinish),
      longString.size());

  // Append another string after the long string.
  allocator_->extendWrite(longFinish, stream);
  stream.appendStringView(std::string_view("abc"));
  auto [appendStart, appendFinish] = allocator_->finishWrite(stream, 0);

  ASSERT_NE(appendStart.header, longFinish.header);
  ASSERT_EQ(
      HashStringAllocator::offset(longStart.header, appendStart),
      longString.size());
  ASSERT_EQ(
      HashStringAllocator::offset(appendStart.header, appendFinish),
      appendStart.offset() + 3);

  // Replace last string.
  allocator_->extendWrite(appendStart, stream);
  stream.appendStringView(std::string_view("abcd"));
  auto [replaceStart, replaceFinish] = allocator_->finishWrite(stream, 0);

  ASSERT_EQ(appendStart.header, replaceStart.header);
  ASSERT_EQ(
      HashStringAllocator::offset(replaceStart.header, replaceFinish),
      replaceStart.offset() + 4);

  // Read back long and short strings.
  auto inputStream = HashStringAllocator::prepareRead(longStart.header);

  std::string copy;
  copy.resize(longString.size());
  inputStream->readBytes(copy.data(), copy.size());
  ASSERT_EQ(copy, longString);

  copy.resize(4);
  inputStream->readBytes(copy.data(), 4);
  ASSERT_EQ(copy, "abcd");

  allocator_->checkConsistency();

  std::vector<int32_t> sizes = {
      50000, 100000, 200000, 1000000, 3000000, 5000000};
  for (auto size : sizes) {
    auto largeString = randomString(size);

    auto start = allocator_->newWrite(stream);
    stream.appendStringView(largeString);
    allocator_->finishWrite(stream, 0);

    auto inStream = HashStringAllocator::prepareRead(start.header);
    std::string copy;
    copy.resize(largeString.size());
    inStream->readBytes(copy.data(), copy.size());
    ASSERT_EQ(copy, largeString);
    allocator_->checkConsistency();
  }
}

TEST_F(HashStringAllocatorTest, multipart) {
  constexpr int32_t kNumSamples = 10'000;
  std::vector<Multipart> data(kNumSamples);
  for (auto count = 0; count < 3; ++count) {
    for (auto i = 0; i < kNumSamples; ++i) {
      if (data[i].start.header && rand32() % 10 > 7) {
        checkAndFree(data[i]);
        continue;
      }
      auto chars = randomString();
      ByteOutputStream stream(allocator_.get());
      if (data[i].start.header) {
        if (rand32() % 5) {
          // 4/5 of cases append to the end.
          allocator_->extendWrite(data[i].current, stream);
        } else {
          // 1/5 of cases rewrite from the start.
          allocator_->extendWrite(data[i].start, stream);
          data[i].current = data[i].start;
          data[i].reference.clear();
        }
      } else {
        data[i].start = allocator_->newWrite(stream, chars.size());
        data[i].current = data[i].start;
        EXPECT_EQ(
            data[i].start.header,
            HashStringAllocator::headerOf(stream.ranges()[0].buffer));
      }
      stream.appendStringView(chars);
      auto reserve = rand32() % 100;
      data[i].current = allocator_->finishWrite(stream, reserve).second;
      data[i].reference.insert(
          data[i].reference.end(), chars.begin(), chars.end());
    }
    allocator_->checkConsistency();
  }
  for (const auto& d : data) {
    if (d.start.isSet()) {
      checkMultipart(d);
    }
  }
  for (auto& d : data) {
    if (d.start.isSet()) {
      checkAndFree(d);
      allocator_->checkConsistency();
    }
  }
  allocator_->checkConsistency();
}

TEST_F(HashStringAllocatorTest, mixedMultipart) {
  // Create multi-part allocation with a mix of block allocated from Arena and
  // MemoryPool.

  const std::string shortString(25, 'x');
  const std::string extraLongString(5'000, 'y');

  ByteOutputStream stream(allocator_.get());

  auto start = allocator_->newWrite(stream);
  stream.appendStringView(shortString);
  auto current = allocator_->finishWrite(stream, 0);

  allocator_->extendWrite(current.second, stream);

  ByteRange range;
  allocator_->newContiguousRange(extraLongString.size(), &range);
  stream.setRange(range, 0);

  stream.appendStringView(extraLongString);
  current = allocator_->finishWrite(stream, 0);

  allocator_->extendWrite(current.second, stream);
  stream.appendStringView(shortString);
  allocator_->finishWrite(stream, 0);

  allocator_->free(start.header);

  allocator_->checkConsistency();
}

TEST_F(HashStringAllocatorTest, rewrite) {
  ByteOutputStream stream(allocator_.get());
  auto header = allocator_->allocate(5);
  EXPECT_EQ(16, header->size()); // Rounds up to kMinAlloc.
  HashStringAllocator::Position current =
      HashStringAllocator::Position::atOffset(header, 0);
  for (auto i = 0; i < 10; ++i) {
    allocator_->extendWrite(current, stream);
    stream.appendOne(123456789012345LL);
    current = allocator_->finishWrite(stream, 0).second;
    auto offset = HashStringAllocator::offset(header, current);
    EXPECT_EQ((i + 1) * sizeof(int64_t), offset);
    // The allocated writable space from 'header' is at least the amount
    // written.
    auto available = HashStringAllocator::available(
        HashStringAllocator::Position::atOffset(header, 0));
    EXPECT_LE((i + 1) * sizeof(int64_t), available);
  }
  EXPECT_EQ(
      -1,
      HashStringAllocator::offset(
          header, HashStringAllocator::Position::null()));
  for (auto repeat = 0; repeat < 2; ++repeat) {
    auto position = HashStringAllocator::seek(header, sizeof(int64_t));
    // We write the words at index 1 and 2.
    allocator_->extendWrite(position, stream);
    stream.appendOne(12345LL);
    stream.appendOne(67890LL);
    position = allocator_->finishWrite(stream, 0).second;
    EXPECT_EQ(
        3 * sizeof(int64_t), HashStringAllocator::offset(header, position));
    auto inStream = HashStringAllocator::prepareRead(header);
    EXPECT_EQ(123456789012345LL, inStream->read<int64_t>());
    EXPECT_EQ(12345LL, inStream->read<int64_t>());
    EXPECT_EQ(67890LL, inStream->read<int64_t>());
  }
  // The stream contains 3 int64_t's.
  auto end = HashStringAllocator::seek(header, 3 * sizeof(int64_t));
  EXPECT_EQ(0, HashStringAllocator::available(end));
  allocator_->ensureAvailable(32, end);
  EXPECT_EQ(32, HashStringAllocator::available(end));
}

TEST_F(HashStringAllocatorTest, stlAllocator) {
  {
    std::vector<double, StlAllocator<double>> data(
        StlAllocator<double>(allocator_.get()));
    uint32_t counter{0};
    {
      RowSizeTracker trackSize(counter, *allocator_);

      // The contiguous size goes to 80K, rounded to 128K by
      // std::vector. This covers making an extra-large slab in the
      // allocator.
      for (auto i = 0; i < 10'000; i++) {
        data.push_back(i);
      }
    }
    EXPECT_LE(128 * 1024, counter);
    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(i, data[i]);
    }

    data.clear();
    for (auto i = 0; i < 10'000; i++) {
      data.push_back(i);
    }

    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(i, data[i]);
    }

    data.clear();

    // Repeat allocations, now peaking at a largest contiguous block of 256K
    for (auto i = 0; i < 20'000; i++) {
      data.push_back(i);
    }

    for (auto i = 0; i < 20'000; i++) {
      ASSERT_EQ(i, data[i]);
    }
  }

  allocator_->checkConsistency();

  // We allow for some overhead for free lists after all is freed.
  EXPECT_LE(allocator_->retainedSize() - allocator_->freeSpace(), 100);
}

TEST_F(HashStringAllocatorTest, stlAllocatorWithSet) {
  {
    std::unordered_set<
        double,
        std::hash<double>,
        std::equal_to<double>,
        StlAllocator<double>>
        set(StlAllocator<double>(allocator_.get()));

    for (auto i = 0; i < 10'000; i++) {
      set.insert(i);
    }
    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(1, set.count(i));
    }

    set.clear();
    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(0, set.count(i));
    }

    for (auto i = 10'000; i < 20'000; i++) {
      set.insert(i);
    }
    for (auto i = 10'000; i < 20'000; i++) {
      ASSERT_EQ(1, set.count(i));
    }
  }

  allocator_->checkConsistency();

  // We allow for some overhead for free lists after all is freed.
  EXPECT_LE(allocator_->retainedSize() - allocator_->freeSpace(), 220);
}

TEST_F(HashStringAllocatorTest, alignedStlAllocatorWithF14Map) {
  {
    folly::F14FastMap<
        int32_t,
        double,
        std::hash<int32_t>,
        std::equal_to<int32_t>,
        AlignedStlAllocator<std::pair<const int32_t, double>, 16>>
        map(AlignedStlAllocator<std::pair<const int32_t, double>, 16>(
            allocator_.get()));

    for (auto i = 0; i < 10'000; i++) {
      map.try_emplace(i, i + 0.05);
    }
    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(1, map.count(i));
    }

    map.clear();
    for (auto i = 0; i < 10'000; i++) {
      ASSERT_EQ(0, map.count(i));
    }

    for (auto i = 10'000; i < 20'000; i++) {
      map.try_emplace(i, i + 0.15);
    }
    for (auto i = 10'000; i < 20'000; i++) {
      ASSERT_EQ(1, map.count(i));
    }
  }

  allocator_->checkConsistency();

  // We allow for some overhead for free lists after all is freed. F14's
  // allocation layout varies across architectures and may leave as much
  // overhead as std::unordered_set above.
  EXPECT_LE(allocator_->retainedSize() - allocator_->freeSpace(), 220);
}

TEST_F(HashStringAllocatorTest, stlAllocatorOverflow) {
  StlAllocator<int64_t> alloc(allocator_.get());
  BOLT_ASSERT_THROW(alloc.allocate(1ULL << 62), "integer overflow");
  AlignedStlAllocator<int64_t, 16> alignedAlloc(allocator_.get());
  BOLT_ASSERT_THROW(alignedAlloc.allocate(1ULL << 62), "integer overflow");
}

TEST_F(HashStringAllocatorTest, externalLeak) {
  constexpr int32_t kSize = HashStringAllocator ::kMaxAlloc * 10;
  auto root =
      memory::memoryManager()->addRootPool("HashStringAllocatorLeakTestRoot");
  auto pool = root->addLeafChild("HashStringAllocatorLeakLeaf");
  auto initialBytes = pool->currentBytes();
  auto allocator = std::make_unique<HashStringAllocator>(pool.get());

  for (auto i = 0; i < 100; ++i) {
    allocator->allocate(kSize);
  }
  EXPECT_LE(100 * kSize, pool->currentBytes());

  StlAllocator<char> stlAlloc(allocator.get());
  for (auto i = 0; i < 100; ++i) {
    stlAlloc.allocate(kSize);
  }
  EXPECT_LE(200 * kSize, pool->currentBytes());
  allocator->clear();
  EXPECT_GE(initialBytes + 1000, pool->currentBytes());

  allocator.reset();
  EXPECT_EQ(initialBytes, pool->currentBytes());
}

TEST_F(HashStringAllocatorTest, freeLists) {
  constexpr int kSize = 100'000;
  constexpr int kSmall = 17;
  constexpr int kMedium = kSmall + 1;
  constexpr int kLarge = 128;
  std::vector<HashStringAllocator::Header*> allocations;
  for (int i = 0; i < 2 * kSize; ++i) {
    allocations.push_back(allocator_->allocate(i < kSize ? kMedium : kSmall));
    allocations.push_back(allocator_->allocate(kLarge));
  }
  // Release medium blocks, then small ones.
  for (int i = 0; i < allocations.size(); i += 2) {
    allocator_->free(allocations[i]);
  }
  // Make sure we don't traverse the whole small free list while looking for
  // medium free blocks.
  auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < kSize; ++i) {
    allocator_->allocate(kSmall + 1);
  }
  ASSERT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(30));
}

TEST_F(HashStringAllocatorTest, randomAllocFreeReuse) {
  constexpr uint64_t kTargetBytes = 128ULL << 20;
  constexpr int32_t kMaxAllocationSize = 1 << 10;
  constexpr int32_t kNumRandomOperations = 1'000'000;

  struct Allocation {
    HashStringAllocator::Header* header;
    int32_t size;
  };

  uint64_t allocatedBytes = 0;
  std::vector<Allocation> allocations;
  auto allocate = [&]() -> bool {
    const auto size = static_cast<int32_t>(1 + rand32() % kMaxAllocationSize);
    auto* header = allocator_->allocate(size);
    std::memset(header->begin(), 'a', size);
    allocatedBytes += size;
    allocations.push_back({header, size});
    return true;
  };

  auto free = [&](size_t index) {
    const auto allocation = allocations[index];
    allocatedBytes -= allocation.size;
    std::memset(allocation.header->begin(), '\0', allocation.size);
    allocator_->free(allocation.header);
    allocations[index] = allocations.back();
    allocations.pop_back();
  };

  while (allocatedBytes < kTargetBytes) {
    ASSERT_TRUE(allocate());
  }

  for (auto i = 0; i < kNumRandomOperations; ++i) {
    if (allocations.empty() || rand32() % 2 == 0) {
      ASSERT_TRUE(allocate());
    } else {
      free(rand32() % allocations.size());
    }
  }

  while (!allocations.empty()) {
    free(allocations.size() - 1);
  }
  allocator_->checkConsistency();
  EXPECT_TRUE(allocator_->isEmpty());
}

TEST_F(HashStringAllocatorTest, strings) {
  constexpr uint64_t kMagic1 = 0x133788a07;
  constexpr uint64_t kMagic2 = 0xe7ababe11e;
  std::vector<std::string> strings;
  std::vector<StringView> views;
  for (auto i = 0; i < 20000; ++i) {
    std::string str;
    auto freeBytes = allocator_->freeSpace();
    if (freeBytes > 20 && freeBytes < 120) {
      // Target the next allocation to take all of the last free block.
      str.resize(freeBytes - 15);
    } else {
      if (i % 11 == 0) {
        str.resize((i * kMagic1) % 6001);
      } else {
        str.resize(24 + (i % 22));
      }
    }
    for (auto c = 0; c < str.size(); ++c) {
      str[c] = ((c + i) % 64) + 32;
    }
    if (i > 0 && i % 3 == 0) {
      auto freeIdx = ((i * kMagic2) % views.size());
      if (!strings[freeIdx].empty()) {
        strings[freeIdx].clear();
        allocator_->free(HashStringAllocator::headerOf(views[i].data()));
      }
    }
    strings.push_back(str);
    views.push_back(StringView(str.data(), str.size()));
    allocator_->copyMultipart(
        StringView(str), reinterpret_cast<char*>(&views[i]), 0);
    if (i % 10 == 0) {
      allocator_->checkConsistency();
    }
  }
  for (auto i = 0; i < strings.size(); ++i) {
    if (strings[i].empty()) {
      continue;
    }
    std::string temp;
    ASSERT_TRUE(
        StringView(strings[i]) ==
        HashStringAllocator::contiguousString(views[i], temp));
  }
  allocator_->checkConsistency();
}

TEST_F(HashStringAllocatorTest, sizeAndPosition) {
  // We make a stream consisting of multiple non-contiguous ranges
  // and verify that it is writable and appendable and that its
  // size() always reflects the number of written bytes, excluding
  // any overheads.

  // First, we make a free list to make sure things are multipart.
  constexpr int32_t kUnitSize = 256;
  std::vector<HashStringAllocator::Header*> pieces;
  for (auto i = 0; i < 100; ++i) {
    pieces.push_back(allocator_->allocate(kUnitSize + 30));
  }
  for (auto i = 0; i < pieces.size(); i += 2) {
    allocator_->free(pieces[i]);
  }

  // We write each nth character of stream to be  n % kunitSize.
  std::string allChars;
  allChars.resize(kUnitSize);
  for (auto i = 0; i < kUnitSize; ++i) {
    allChars[i] = i;
  }

  ByteOutputStream stream(allocator_.get());
  auto position = allocator_->newWrite(stream, 20);
  // Nothing written yet.
  EXPECT_EQ(0, stream.size());
  for (auto i = 0; i < 10; ++i) {
    stream.appendStringView(allChars);
    // We check that the size reflects the payload size after each write.
    EXPECT_EQ((i + 1) * kUnitSize, stream.size());
  }
  // We expect a multipart allocation.
  EXPECT_TRUE(position.header->isContinued());
  EXPECT_EQ(kUnitSize * 10, stream.tellp());

  // we check and rewrite different offsets in the stream, not to pass past end.
  for (auto start = 90; start < kUnitSize * 9; start += 125) {
    stream.seekp(start);
    EXPECT_EQ(start, stream.tellp());
    EXPECT_EQ(kUnitSize * 10, stream.size());
    auto input = stream.inputStream();
    input->seekp(start);
    EXPECT_EQ(kUnitSize * 10 - start, input->remainingSize());
    for (auto c = 0; c < 10; ++c) {
      uint8_t byte = input->readByte();
      EXPECT_EQ(byte, (start + c) % kUnitSize);
    }
    // Overwrite the bytes just read.
    stream.seekp(start);
    stream.appendStringView(std::string_view(allChars.data(), 100));
    input = stream.inputStream();
    input->seekp(start);
    for (auto c = 0; c < 100; ++c) {
      uint8_t byte = input->readByte();
      EXPECT_EQ(byte, c % kUnitSize);
    }
  }
  EXPECT_EQ(kUnitSize * 10, stream.size());
  stream.seekp(kUnitSize * 10 - 100);
  stream.appendStringView(allChars);
  // The last write extends the size.
  EXPECT_EQ(kUnitSize * 11 - 100, stream.size());
}

TEST_F(HashStringAllocatorTest, storeStringFast) {
  allocator_->allocate(HashStringAllocator::kMinAlloc);
  std::string s(allocator_->freeSpace() + sizeof(void*), 'x');
  StringView sv(s.data(), s.size());
  allocator_->copyMultipart(StringView(s), reinterpret_cast<char*>(&sv), 0);
  ASSERT_NE(sv.data(), s.data());
  ASSERT_EQ(sv, StringView(s));
  allocator_->checkConsistency();
}

TEST_F(HashStringAllocatorTest, copyMultipartString) {
  std::string source(HashStringAllocator::kMaxAlloc + 100, 'x');
  StringView view(source.data(), source.size());

  std::string storage;
  allocator_->copyMultipart(
      StringView(source), reinterpret_cast<char*>(&view), 0);

  auto contiguous = HashStringAllocator::contiguousString(view, storage);
  EXPECT_EQ(contiguous, StringView(source));
}

TEST_F(HashStringAllocatorTest, fastRowStringCmp) {
  allocator_->allocate(HashStringAllocator::kMinAlloc * 4);

  std::vector<std::string> rawStrs;
  std::srand(std::time(nullptr));
  for (auto i = 0; i < 1024; ++i) {
    int rnd = std::rand();
    std::string s(rnd % 64, 'c');
    rawStrs.emplace_back("pre_" + s + std::to_string(i));
  }
  {
    rawStrs.emplace_back("32006141091834900\0\0\0");
    rawStrs.emplace_back("3200614109183\0");
    rawStrs.emplace_back("32006141091\0");
    rawStrs.emplace_back("3200\0");
    rawStrs.emplace_back("aaaaccc");
    rawStrs.emplace_back("bbbbddd");
    rawStrs.emplace_back("aa");
    rawStrs.emplace_back("bb");
    rawStrs.emplace_back("");
    rawStrs.emplace_back("\0\0");
    rawStrs.emplace_back("\0");
  }

  for (auto i = 0; i < rawStrs.size(); ++i) {
    for (auto j = 0; j < rawStrs.size(); ++j) {
      auto& leftStr = rawStrs[i];
      auto& rightStr = rawStrs[j];
      StringView left(leftStr.c_str(), leftStr.size());
      StringView right(rightStr.c_str(), rightStr.size());

      allocator_->copyMultipart(
          StringView(leftStr), reinterpret_cast<char*>(&left), 0);
      allocator_->copyMultipart(
          StringView(rightStr), reinterpret_cast<char*>(&right), 0);

      auto fastRes = HashStringAllocator::FastRowStringViewCompareAsc(
          (char*)(&left), (char*)(&right));

      std::string leftStorage;
      std::string rightStorage;
      auto slowRes = HashStringAllocator::contiguousString(left, leftStorage)
                         .compare(HashStringAllocator::contiguousString(
                             right, rightStorage));

      ASSERT_TRUE(fastRes * slowRes > 0 || (fastRes == 0 && slowRes == 0));
    }
  }
}

TEST_F(HashStringAllocatorTest, multipleFreeAncCheckCumulativeBytes) {
  ASSERT_NO_THROW(allocator_->toString());

  auto h1 = allocate(123);
  auto h2 = allocate(456);
  auto h3 = allocate(789);

  ASSERT_EQ(h1->toString(), "size: 123");
  ASSERT_EQ(h2->toString(), "size: 456");
  ASSERT_EQ(h3->toString(), "size: 789");

  auto allocatedBytes = allocator_->checkConsistency();
  ASSERT_EQ(allocatedBytes, allocator_->cumulativeBytes());

  allocator_->free(h3);
  allocatedBytes = allocator_->checkConsistency();
  ASSERT_EQ(allocatedBytes, allocator_->cumulativeBytes());

  allocator_->free(h2);
  allocatedBytes = allocator_->checkConsistency();
  ASSERT_EQ(allocatedBytes, allocator_->cumulativeBytes());

  allocator_->free(h1);
  allocatedBytes = allocator_->checkConsistency();
  ASSERT_EQ(allocatedBytes, allocator_->cumulativeBytes());

  // After all blocks execute free(), the allocated bytes should be equal to 0.
  ASSERT_EQ(allocator_->cumulativeBytes(), 0);

  allocate(123);
  allocate(456);
  allocate(789);
  allocator_->clear();

  // After all blocks execute clear(), the allocated bytes should be equal to 0.
  ASSERT_EQ(allocator_->cumulativeBytes(), 0);
}

TEST_F(HashStringAllocatorTest, greaterThanMaxAlloc) {
  ASSERT_NO_THROW(allocator_->toString());

  const auto kBigSize = HashStringAllocator::kMaxAlloc * 4;
  const auto kTinySize = 123;
  auto h1 = allocate(kBigSize);
  ASSERT_EQ(h1->toString(), "size: " + std::to_string(kBigSize));
  // Note that `checkConsistency()` does not include the bytes of external
  // allocations.
  ASSERT_EQ(allocator_->checkConsistency(), 0);
  ASSERT_EQ(kBigSize, allocator_->cumulativeBytes());

  auto h2 = allocate(kTinySize);
  ASSERT_EQ(h2->toString(), "size: " + std::to_string(kTinySize));
  // allocator_->checkConsistency() == 123
  ASSERT_EQ(allocator_->checkConsistency(), kTinySize);

  auto h3 = allocate(kBigSize);
  ASSERT_EQ(h3->toString(), "size: " + std::to_string(kBigSize));

  ASSERT_EQ(
      allocator_->checkConsistency() + 2 * kBigSize,
      allocator_->cumulativeBytes());

  allocator_->free(h3);
  ASSERT_EQ(
      allocator_->checkConsistency() + kBigSize, allocator_->cumulativeBytes());

  allocator_->free(h2);
  ASSERT_EQ(
      allocator_->checkConsistency() + kBigSize, allocator_->cumulativeBytes());

  allocator_->free(h1);
  ASSERT_EQ(allocator_->checkConsistency(), allocator_->cumulativeBytes());

  // After all blocks execute free(), the allocated bytes should be equal to 0.
  ASSERT_EQ(allocator_->cumulativeBytes(), 0);
}

} // namespace
} // namespace bytedance::bolt
