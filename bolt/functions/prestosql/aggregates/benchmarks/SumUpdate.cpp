/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates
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

#include <folly/init/Init.h>
#include <chrono>
#include <iostream>
#include <numeric>
#include <type_traits>
#include <vector>

#include "bolt/common/memory/HashStringAllocator.h"
#include "bolt/exec/Aggregate.h"
#include "bolt/functions/lib/aggregates/SumAggregateBase.h"
#include "bolt/vector/FlatVector.h"

DEFINE_int32(
    bolt_benchmark_sum_iterations,
    8192,
    "Batch updates per measured case");
DEFINE_int32(bolt_benchmark_sum_rows, 4096, "Rows per prepared input batch");

namespace bytedance::bolt::aggregate::prestosql {
void registerSumAggregate(const std::string& prefix);
}

using namespace bytedance::bolt;

namespace {

constexpr int32_t kBatches = 8;

template <typename T>
struct alignas(16) State {
  uint8_t nulls{0};
  T value{0};
};

// Exercise the registered aggregate's virtual API, including vector decoding,
// selection and null handling. Input construction, initialization and result
// checking are outside the measured interval. No scan or pushdown is involved.
template <typename TInput>
void runCase(
    memory::MemoryPool* pool,
    const std::string& typeName,
    int32_t groupCount,
    const std::string& encoding,
    bool intermediate,
    bool checkOverflow) {
  using TAccumulator =
      std::conditional_t<std::is_floating_point_v<TInput>, double, int64_t>;
  using TState = State<TAccumulator>;
  const int32_t size = FLAGS_bolt_benchmark_sum_rows;
  const int32_t iterations = FLAGS_bolt_benchmark_sum_iterations;
  functions::aggregate::setSumAggOverflowCheckFlag(checkOverflow);
  HashStringAllocator allocator(pool);
  core::QueryConfig config({});
  auto aggregate = exec::Aggregate::create(
      "sum",
      core::AggregationNode::Step::kSingle,
      {CppToType<TInput>::create()},
      CppToType<TAccumulator>::create(),
      config);
  aggregate->setAllocator(&allocator);
  aggregate->setOffsets(offsetof(TState, value), offsetof(TState, nulls), 1, 0);

  std::vector<TState> states(groupCount);
  std::vector<char*> statePointers(groupCount);
  std::vector<vector_size_t> indices(groupCount);
  std::iota(indices.begin(), indices.end(), 0);
  for (int32_t i = 0; i < groupCount; ++i) {
    statePointers[i] = reinterpret_cast<char*>(&states[i]);
  }
  aggregate->initializeNewGroups(
      statePointers.data(), folly::Range<const vector_size_t*>(indices));
  std::vector<char*> groups(size);
  for (int32_t i = 0; i < size; ++i) {
    groups[i] = statePointers[(i * 17) % groupCount];
  }

  SelectivityVector rows(size);
  if (encoding == "sparse") {
    for (int32_t i = 0; i < size; ++i) {
      rows.setValid(i, i % 2 == 0);
    }
    rows.updateBounds();
  }

  std::vector<std::vector<VectorPtr>> inputs;
  std::vector<TAccumulator> expected(groupCount, 0);
  for (int32_t batch = 0; batch < kBatches; ++batch) {
    auto flat = BaseVector::create<FlatVector<TInput>>(
        CppToType<TInput>::create(), size, pool);
    for (int32_t i = 0; i < size; ++i) {
      flat->set(i, TInput((i + batch * 17) % 127 - 63));
      if (encoding == "nulls" && (i + batch) % 2 == 0) {
        flat->setNull(i, true);
      }
    }
    VectorPtr input = flat;
    if (encoding == "dictionary") {
      auto mapping = AlignedBuffer::allocate<vector_size_t>(size, pool);
      auto raw = mapping->asMutable<vector_size_t>();
      for (int32_t i = 0; i < size; ++i) {
        raw[i] = size - i - 1;
      }
      input = BaseVector::wrapInDictionary(nullptr, mapping, size, flat);
    } else if (encoding == "constant") {
      input = BaseVector::wrapInConstant(size, 0, flat);
    }
    // Compute expected results independently of aggregate decoding.
    rows.applyToSelected([&](vector_size_t i) {
      const auto source = encoding == "dictionary" ? size - i - 1
          : encoding == "constant"                 ? 0
                                                   : i;
      if (!flat->isNullAt(source)) {
        const auto group = groupCount == 1 ? 0 : (i * 17) % groupCount;
        expected[group] += flat->valueAt(source);
      }
    });
    inputs.push_back({input});
  }

  auto update = [&](int32_t batch) {
    const auto& args = inputs[batch % kBatches];
    if (groupCount == 1) {
      if (intermediate) {
        aggregate->addSingleGroupIntermediateResults(
            statePointers[0], rows, args, false);
      } else {
        aggregate->addSingleGroupRawInput(statePointers[0], rows, args, false);
      }
    } else if (intermediate) {
      aggregate->addIntermediateResults(groups.data(), rows, args, false);
    } else {
      aggregate->addRawInput(groups.data(), rows, args, false);
    }
  };
  constexpr int32_t kWarmup = 128;
  for (int32_t i = 0; i < kWarmup; ++i) {
    update(i);
  }
  const auto start = std::chrono::steady_clock::now();
  for (int32_t i = 0; i < iterations; ++i) {
    update(i);
  }
  const auto elapsed = std::chrono::duration<double, std::nano>(
                           std::chrono::steady_clock::now() - start)
                           .count();
  TAccumulator checksum = 0;
  for (int32_t i = 0; i < groupCount; ++i) {
    BOLT_CHECK_EQ(
        states[i].value, expected[i] * ((iterations + kWarmup) / kBatches));
    checksum += states[i].value;
  }
  const auto name = fmt::format(
      "{}_g{}_{}_{}_{}",
      typeName,
      groupCount,
      encoding,
      intermediate ? "intermediate" : "raw",
      checkOverflow ? "checked" : "unchecked");
  std::cout << name << ','
            << elapsed / (iterations * double(rows.countSelected())) << ','
            << checksum << '\n';
}

template <typename T>
void runType(memory::MemoryPool* pool, const std::string& name) {
  for (const auto groups : {1, 256}) {
    for (const auto* encoding :
         {"flat", "nulls", "dictionary", "constant", "sparse"}) {
      runCase<T>(pool, name, groups, encoding, false, true);
    }
  }
}

} // namespace

int main(int argc, char** argv) {
  folly::init(&argc, &argv, true);
  BOLT_CHECK_GT(FLAGS_bolt_benchmark_sum_rows, 0);
  BOLT_CHECK_GT(FLAGS_bolt_benchmark_sum_iterations, 0);
  BOLT_CHECK_EQ(FLAGS_bolt_benchmark_sum_iterations % kBatches, 0);
  memory::MemoryManager::initialize({});
  auto pool = memory::memoryManager()->addLeafPool("sum-update-benchmark");
  aggregate::prestosql::registerSumAggregate("");
  std::cout << "case,ns_per_selected_row,checksum\n";
  runType<int32_t>(pool.get(), "i32");
  runType<int64_t>(pool.get(), "i64");
  runType<double>(pool.get(), "f64");
  for (const auto groups : {1, 256}) {
    for (const auto* encoding : {"flat", "nulls", "dictionary"}) {
      runCase<int64_t>(pool.get(), "i64", groups, encoding, true, true);
      runCase<int64_t>(pool.get(), "i64", groups, encoding, false, false);
    }
  }
  runCase<int64_t>(pool.get(), "i64", 4096, "flat", false, true);
}
