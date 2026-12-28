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

#include <folly/Benchmark.h>
#include <folly/init/Init.h>
#include "bolt/exec/VectorHasher.h"
#include "bolt/vector/BaseVector.h"
#include "bolt/vector/tests/utils/VectorMaker.h"
using namespace bytedance::bolt;
using namespace bytedance::bolt::exec;
using namespace bytedance::bolt::test;

namespace {
class BenchmarkBase {
 public:
  VectorMaker vectorMaker() const {
    return vectorMaker_;
  }

  BufferPtr makeIndices(
      vector_size_t size,
      std::function<vector_size_t(vector_size_t)> indexAt) {
    BufferPtr indices =
        AlignedBuffer::allocate<vector_size_t>(size, pool_.get());
    auto rawIndices = indices->asMutable<vector_size_t>();
    for (auto i = 0; i < size; i++) {
      rawIndices[i] = indexAt(i);
    }
    return indices;
  }

  VectorPtr makeDictionary(vector_size_t size, const VectorPtr& base) {
    auto baseSize = base->size();
    return BaseVector::wrapInDictionary(
        BufferPtr(nullptr),
        makeIndices(
            size, [baseSize](vector_size_t row) { return row % baseSize; }),
        size,
        base);
  }

  memory::MemoryPool* pool() {
    return pool_.get();
  }

 private:
  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
  VectorMaker vectorMaker_{pool_.get()};
};

// Keep the batch size and number of distinct keys fixed as run length changes.
void benchmarkBigintDistinct(int runLength, bool withNulls) {
  folly::BenchmarkSuspender suspender;
  constexpr vector_size_t kSize = 8192;
  constexpr vector_size_t kDistinct = 1024;
  BenchmarkBase base;
  auto values = base.vectorMaker().flatVector<int64_t>(
      kSize,
      [runLength](vector_size_t row) { return (row / runLength) % kDistinct; },
      withNulls ? test::VectorMaker::nullEvery(7) : nullptr);
  SelectivityVector rows(kSize);
  raw_vector<uint64_t> ids(kSize);
  VectorHasher hasher(BIGINT(), 0);
  hasher.decode(*values, rows);
  hasher.computeValueIds(rows, ids);
  hasher.enableValueIds(1, 0);
  BOLT_CHECK(hasher.computeValueIds(rows, ids));
  suspender.dismiss();
  for (int i = 0; i < 256; ++i) {
    folly::doNotOptimizeAway(hasher.computeValueIds(rows, ids));
  }
}

template <typename T>
void benchmarkComputeValueIds(bool withNulls) {
  folly::BenchmarkSuspender suspender;
  vector_size_t size = 1'000;
  BenchmarkBase base;
  VectorHasher hasher(CppToType<T>::create(), 0);
  auto values = base.vectorMaker().flatVector<T>(
      size,
      [](vector_size_t row) { return row % 17; },
      withNulls ? test::VectorMaker::nullEvery(7) : nullptr);

  raw_vector<uint64_t> hashes(size);
  SelectivityVector rows(size);
  hasher.decode(*values, rows);
  hasher.computeValueIds(rows, hashes);
  hasher.enableValueRange(1, 0);
  suspender.dismiss();

  for (int i = 0; i < 10'000; i++) {
    hasher.decode(*values, rows);
    bool ok = hasher.computeValueIds(rows, hashes);
    folly::doNotOptimizeAway(ok);
  }
}
} // namespace

BENCHMARK(bigintDistinctInterleaved) {
  benchmarkBigintDistinct(1, false);
}

BENCHMARK(bigintDistinctPairs) {
  benchmarkBigintDistinct(2, false);
}

BENCHMARK(bigintDistinctRunsOfEight) {
  benchmarkBigintDistinct(8, false);
}

BENCHMARK(bigintDistinctNullableRunsOfEight) {
  benchmarkBigintDistinct(8, true);
}

// Uses SIMD acceleration
BENCHMARK(computeValueIdsBigintNoNulls) {
  benchmarkComputeValueIds<int64_t>(false);
}

// Doesn't use SIMD acceleration
BENCHMARK_RELATIVE(computeValueIdsBigintWithNulls) {
  benchmarkComputeValueIds<int64_t>(true);
}

BENCHMARK(computeValueIdsIntegerNoNulls) {
  benchmarkComputeValueIds<int32_t>(false);
}

BENCHMARK_RELATIVE(computeValueIdsIntegerWithNulls) {
  benchmarkComputeValueIds<int32_t>(true);
}

BENCHMARK(computeValueIdsSmallintNoNulls) {
  benchmarkComputeValueIds<int16_t>(false);
}

BENCHMARK_RELATIVE(computeValueIdsSmallintWithNulls) {
  benchmarkComputeValueIds<int16_t>(true);
}

void benchmarkComputeValueIdsForStrings(bool flattenDictionaries) {
  folly::BenchmarkSuspender suspender;
  BenchmarkBase base;
  auto b0 = base.vectorMaker().flatVector({"2021-02-02", "2021-02-01"});
  auto b1 = base.vectorMaker().flatVector({"red", "green"});
  auto b2 = base.vectorMaker().flatVector(
      {"apple", "orange", "grapefruit", "banana", "star fruit", "potato"});
  auto b3 = base.vectorMaker().flatVector(
      {"pine", "birch", "elm", "maple", "chestnut"});

  std::vector<VectorPtr> baseVectors = {b0, b1, b2, b3};

  std::vector<VectorPtr> dictionaryVectors;
  dictionaryVectors.reserve(baseVectors.size());

  vector_size_t size = 1'000;
  for (auto& baseVector : baseVectors) {
    dictionaryVectors.emplace_back(base.makeDictionary(size, baseVector));
  }

  std::vector<VectorPtr> vectors;
  if (flattenDictionaries) {
    vectors.reserve(dictionaryVectors.size());
    for (auto& dictionaryVector : dictionaryVectors) {
      vectors.emplace_back(VectorMaker::flatten(dictionaryVector));
    }
  } else {
    vectors = dictionaryVectors;
  }

  std::vector<std::unique_ptr<exec::VectorHasher>> hashers;
  hashers.reserve(4);
  for (int i = 0; i < 4; i++) {
    hashers.emplace_back(exec::VectorHasher::create(vectors[i]->type(), i));
  }

  SelectivityVector allRows(size);
  uint64_t multiplier = 1;
  for (int i = 0; i < 4; i++) {
    auto hasher = hashers[i].get();
    raw_vector<uint64_t> result(size);
    hasher->decode(*vectors[i], allRows);
    auto ok = hasher->computeValueIds(allRows, result);
    folly::doNotOptimizeAway(ok);

    multiplier = hasher->enableValueIds(multiplier, 0);
  }
  suspender.dismiss();

  raw_vector<uint64_t> result(size);
  for (int i = 0; i < 10'000; i++) {
    for (int j = 0; j < 4; j++) {
      auto hasher = hashers[j].get();
      auto vector = vectors[j];
      hasher->decode(*vector, allRows);
      bool ok = hasher->computeValueIds(allRows, result);
      folly::doNotOptimizeAway(ok);
    }
  }
}

BENCHMARK(computeValueIdsDictionaryStrings) {
  benchmarkComputeValueIdsForStrings(false);
}

BENCHMARK_RELATIVE(computeValueIdsFlatStrings) {
  benchmarkComputeValueIdsForStrings(true);
}

BENCHMARK(computeValueIdsLowCardinalityLargeBatchSize) {
  folly::BenchmarkSuspender suspender;

  vector_size_t cardinality = 300;
  vector_size_t batchSize = 30'000'000;
  BenchmarkBase base;

  std::vector<std::optional<int64_t>> data(batchSize);
  for (int i = 0; i < batchSize; i++) {
    data[i] = i % cardinality;
  }
  auto values = base.vectorMaker().dictionaryVector<int64_t>(data);

  for (int i = 0; i < 10; i++) {
    raw_vector<uint64_t> hashes(batchSize);
    SelectivityVector rows(batchSize);
    VectorHasher hasher(BIGINT(), 0);
    hasher.decode(*values, rows);
    suspender.dismiss();

    bool ok = hasher.computeValueIds(rows, hashes);
    folly::doNotOptimizeAway(ok);
    suspender.rehire();
  }
}

BENCHMARK(computeValueIdsLowCardinalityNotAllUsed) {
  folly::BenchmarkSuspender suspender;

  vector_size_t cardinality = 300;
  vector_size_t batchSize = 30'000'000;
  BenchmarkBase base;

  auto data = base.vectorMaker().flatVector<int64_t>(
      cardinality, [](vector_size_t row) { return row; });
  BufferPtr indices = allocateIndices(batchSize, base.pool());
  auto rawIndices = indices->asMutable<vector_size_t>();
  // Assign indices such that array is reversed.
  for (size_t i = 0; i < batchSize; ++i) {
    rawIndices[i] = i % (cardinality - 1);
  }
  auto values = BaseVector::wrapInDictionary(nullptr, indices, batchSize, data);

  for (int i = 0; i < 10; i++) {
    raw_vector<uint64_t> hashes(batchSize);
    SelectivityVector rows(batchSize);
    VectorHasher hasher(BIGINT(), 0);
    hasher.decode(*values, rows);
    suspender.dismiss();

    bool ok = hasher.computeValueIds(rows, hashes);
    folly::doNotOptimizeAway(ok);
    suspender.rehire();
  }
}

BENCHMARK(computeValueIdsDictionaryForFiltering) {
  folly::BenchmarkSuspender suspender;

  vector_size_t cardinality = 30'000'000;
  vector_size_t batchSize = 300;
  BenchmarkBase base;

  auto data = base.vectorMaker().flatVector<int64_t>(
      cardinality, [](vector_size_t row) { return row; });
  BufferPtr indices = allocateIndices(batchSize, base.pool());
  auto rawIndices = indices->asMutable<vector_size_t>();
  // Assign indices such that array is reversed.
  for (size_t i = 0; i < batchSize; ++i) {
    rawIndices[i] = i * 1000;
  }
  auto values = BaseVector::wrapInDictionary(nullptr, indices, batchSize, data);

  for (int i = 0; i < 10; i++) {
    raw_vector<uint64_t> hashes(batchSize);
    SelectivityVector rows(batchSize);
    VectorHasher hasher(BIGINT(), 0);
    hasher.decode(*values, rows);
    suspender.dismiss();

    bool ok = hasher.computeValueIds(rows, hashes);
    folly::doNotOptimizeAway(ok);
    suspender.rehire();
  }
}

int main(int argc, char** argv) {
  // todo: use folly::Init init after upgrade folly lib
  folly::init(&argc, &argv);
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  folly::runBenchmarks();
  return 0;
}
