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

#include <gtest/gtest.h>

#include <unistd.h>
#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <optional>
#include <random>
#include <type_traits>

#include <fmt/format.h>
#include <folly/ScopeGuard.h>

#include "bolt/common/base/MemoryCopy.h"
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/common/memory/Memory.h"
#include "bolt/common/memory/MemoryPool.h"
#include "bolt/common/memory/sparksql/ConfigurationResolver.h"
#include "bolt/common/memory/sparksql/ExecutionMemoryPool.h"
#include "bolt/common/memory/sparksql/MemoryTarget.h"
#include "bolt/common/memory/sparksql/NativeMemoryManagerFactory.h"
#include "bolt/common/memory/sparksql/Spiller.h"
#include "bolt/common/memory/sparksql/TaskMemoryManager.h"
#include "bolt/shuffle/sparksql/BoltShuffleWriter.h"
#include "bolt/shuffle/sparksql/base/ShuffleBlockFormat.h"
#include "bolt/shuffle/sparksql/cell/CellShuffleWriter.h"
#include "bolt/shuffle/sparksql/cell/CellSplitter.h"
#include "bolt/shuffle/sparksql/tests/CellTestUtils.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"

/// Flat schemas through the Cell shuffle, seen only from the outside: rows
/// into the writer the factory gives, every partition's bytes - from the
/// data file, or pushed to an RSS client - out through CellShuffleReader,
/// compared row by row with the input; and what the writer's metrics and
/// memory show of spills, seals, compression, reclaims and composite rows.
namespace bytedance::bolt::shuffle::sparksql::cell {
namespace {

using test::ShuffleInput;

/// For each bit width w a block of T packs values in: five blocks of values
/// within w bits, -2^(w-1) and 2^(w-1) - 1 among them, and five of a base
/// far from zero plus w-bit deltas, 0 and 2^w - 1 among them; then half a
/// block.
template <typename T>
std::vector<T> valuesOfEveryWidth(std::mt19937_64& rng) {
  constexpr uint32_t kPerBlock = kCacheLineBytes / sizeof(T);
  constexpr uint32_t kBits = 8 * sizeof(T);
  // The `i`-th of a block's values in [0, span): its extremes first.
  const auto offsetAt = [&](uint32_t i, uint64_t span) -> uint64_t {
    if (i == 0) {
      return 0;
    }
    if (i == 1) {
      return span - 1;
    }
    return rng() % span;
  };
  const int64_t base = std::numeric_limits<T>::min() / 2;
  std::vector<T> values;
  for (uint32_t width = 1; width < kBits; ++width) {
    const uint64_t span = uint64_t{1} << width;
    const int64_t low = -static_cast<int64_t>(span / 2);
    for (uint32_t block = 0; block < 5; ++block) {
      for (uint32_t i = 0; i < kPerBlock; ++i) {
        values.push_back(
            static_cast<T>(low + static_cast<int64_t>(offsetAt(i, span))));
      }
    }
    for (uint32_t block = 0; block < 5; ++block) {
      for (uint32_t i = 0; i < kPerBlock; ++i) {
        values.push_back(
            static_cast<T>(base + static_cast<int64_t>(offsetAt(i, span))));
      }
    }
  }
  for (uint32_t i = 0; i < kPerBlock / 2; ++i) {
    values.push_back(static_cast<T>(i));
  }
  return values;
}

class CellWriterTest : public testing::Test, public bolt::test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::Options options;
    options.trackDefaultUsage = true;
    memory::MemoryManager::testingSetInstance(options);
  }

  void SetUp() override {
    char pathTemplate[] = "/tmp/bolt_cell_writer_test_XXXXXX";
    ASSERT_NE(::mkdtemp(pathTemplate), nullptr);
    dir_ = pathTemplate;
    dataFile_ = dir_ + "/data";
  }

  void TearDown() override {
    std::filesystem::remove_all(dir_);
  }

  /// A hash shuffle of `numPartitions` partitions into the data file, its
  /// old files removed, or pushed to a RecordingRssClient when `rss`.
  ShuffleWriterOptions writerOptions(
      int32_t numPartitions,
      bool rss = false,
      arrow::Compression::type compression = arrow::Compression::LZ4_FRAME) {
    test::removeShuffleFiles(dataFile_);
    return test::shuffleOptions(dataFile_, numPartitions, compression, rss);
  }

  /// A writer pool of test::kSpillLimitBytes: the memory limit a
  /// cellMemorySpillRatio takes its share of.
  memory::MemoryPool* limitedPool() {
    if (limitedPool_ == nullptr) {
      limitedRoot_ = memory::memoryManager()->addRootPool(
          "cellWriterLimited", test::kSpillLimitBytes);
      limitedPool_ = limitedRoot_->addLeafChild("writer");
    }
    return limitedPool_.get();
  }

  /// test::roundTrip() through this test's data file, at the default read
  /// shapes.
  void roundTrip(
      const ShuffleInput& input,
      int32_t numPartitions,
      const std::vector<test::ShuffleOutput>& outputs,
      const std::function<void(CellShuffleOptions&, bool rss)>& tune = nullptr,
      const std::function<void(const test::WrittenShuffle&, bool rss)>& check =
          nullptr) {
    test::roundTrip(
        input,
        numPartitions,
        dataFile_,
        pool(),
        tune,
        check,
        test::kReadShapes,
        outputs);
  }

  /// Row r of `rows` rows going to partition r % `numPartitions`.
  static std::vector<int32_t> roundRobinPids(
      vector_size_t rows,
      int32_t numPartitions) {
    std::vector<int32_t> pids(rows);
    for (vector_size_t row = 0; row < rows; ++row) {
      pids[row] = row % numPartitions;
    }
    return pids;
  }

  /// `data` as consecutive batches of at most `rows` rows, partitioned as
  /// `pids`. With partitionSealBytes = 1, every batch boundary then
  /// closes a window: one payload per batch and partition.
  ShuffleInput sliceBatches(
      const RowVectorPtr& data,
      const std::vector<int32_t>& pids,
      vector_size_t rows) {
    ShuffleInput input;
    for (vector_size_t begin = 0; begin < data->size(); begin += rows) {
      const auto length = std::min(rows, data->size() - begin);
      input.data.push_back(
          std::dynamic_pointer_cast<RowVector>(data->slice(begin, length)));
      input.pids.emplace_back(
          pids.begin() + begin, pids.begin() + begin + length);
    }
    return input;
  }

  /// `n` strings of up to 90 letters, a fifth of them null.
  VectorPtr makeNullableStrings(int n, std::mt19937& rng) {
    std::vector<std::string> storage(n);
    std::vector<std::optional<StringView>> views(n);
    for (int i = 0; i < n; ++i) {
      if (rng() % 5 == 0) {
        views[i] = std::nullopt;
        continue;
      }
      storage[i].assign(rng() % 90, static_cast<char>('a' + rng() % 26));
      views[i] = StringView(storage[i]);
    }
    return makeNullableFlatVector<StringView>(views);
  }

  /// `n` rows of 1KB single-letter strings beside a small bigint - the
  /// strings compress far below their size. Row 0 goes to the last
  /// partition with an 8-byte string, the rest spreads over the others.
  RowVectorPtr makeCompressibleBatch(
      int n,
      int32_t numPartitions,
      std::mt19937& rng,
      std::vector<int32_t>& pids) {
    pids.resize(n);
    std::vector<std::string> storage(n);
    std::vector<std::optional<StringView>> views(n);
    for (int i = 0; i < n; ++i) {
      pids[i] = i == 0 ? numPartitions - 1 : rng() % (numPartitions - 1);
      storage[i].assign(i == 0 ? 8 : 1024, static_cast<char>('a' + i % 4));
      views[i] = StringView(storage[i]);
    }
    return makeRowVector(
        {"v", "s"},
        {makeFlatVector<int64_t>(n, [](auto row) { return row % 977; }),
         makeNullableFlatVector<StringView>(views)});
  }

  /// `numBatches` batches of `rows` rows: a random bigint, a string of 20
  /// to `maxChars` - 1 random letters and, when `nested`, an array of ints
  /// and a struct, each null now and then. Partition 0 takes `hotPercent`%
  /// of the rows, the others the rest in turn.
  ShuffleInput skewedInput(
      int32_t numPartitions,
      int numBatches,
      vector_size_t rows,
      uint32_t hotPercent,
      size_t maxChars,
      bool nested,
      std::mt19937& rng) {
    ShuffleInput input;
    for (int batch = 0; batch < numBatches; ++batch) {
      auto& pids = input.pids.emplace_back(rows);
      int32_t cold = 0;
      for (auto& pid : pids) {
        pid = rng() % 100 < hotPercent ? 0 : 1 + cold++ % (numPartitions - 1);
      }
      std::vector<std::string> strings(rows);
      for (auto& value : strings) {
        value.resize(20 + rng() % (maxChars - 20));
        for (auto& c : value) {
          c = static_cast<char>('a' + rng() % 26);
        }
      }
      std::vector<std::string> names{"v", "s"};
      std::vector<VectorPtr> columns{
          makeFlatVector<int64_t>(
              rows, [&](auto) { return static_cast<int64_t>(rng()); }),
          makeFlatVector<std::string>(
              rows, [&](auto row) { return strings[row]; })};
      if (nested) {
        names.insert(names.end(), {"a", "r"});
        columns.push_back(makeArrayVector<int32_t>(
            rows,
            [](auto row) { return row % 4; },
            [](auto index) { return static_cast<int32_t>(index * 7); },
            nullEvery(9)));
        columns.push_back(makeRowVector(
            {"x", "t"},
            {makeFlatVector<int32_t>(rows, [](auto row) { return row; }),
             makeFlatVector<std::string>(
                 rows, [&](auto row) { return strings[row].substr(0, 9); })},
            nullEvery(11)));
      }
      input.data.push_back(makeRowVector(names, columns));
    }
    return input;
  }

  /// `numBatches` batches of `rows` rows, partition by partition in turn: a
  /// random bigint and a string of 100 to 299 letters, about 210 bytes a
  /// row.
  ShuffleInput spreadInput(
      int32_t numPartitions,
      int numBatches,
      vector_size_t rows,
      std::mt19937& rng) {
    ShuffleInput input;
    for (int batch = 0; batch < numBatches; ++batch) {
      input.pids.push_back(roundRobinPids(rows, numPartitions));
      std::vector<std::string> strings(rows);
      for (auto& value : strings) {
        value.assign(100 + rng() % 200, static_cast<char>('a' + rng() % 26));
      }
      input.data.push_back(makeRowVector(
          {"v", "s"},
          {makeFlatVector<int64_t>(
               rows, [&](auto) { return static_cast<int64_t>(rng()); }),
           makeFlatVector<std::string>(
               rows, [&](auto row) { return strings[row]; })}));
    }
    return input;
  }

  /// Expects every partition of `written` to read back, in order, the rows
  /// of `input` that ordinary batches sent it and, as CompositeRowVectors,
  /// those of the batches `composite` marks.
  void expectMixedReadsBack(
      const ShuffleInput& input,
      const std::vector<bool>& composite,
      const test::WrittenShuffle& written) {
    const auto rowType = asRowType(input.data[0]->type());
    const auto numPartitions = static_cast<int32_t>(written.partitions.size());
    // Per kind, ordinary first, and partition.
    std::vector<std::vector<test::RowRef>> expected[2];
    for (auto& rows : expected) {
      rows.resize(numPartitions);
    }
    for (size_t batch = 0; batch < input.data.size(); ++batch) {
      for (vector_size_t row = 0; row < input.data[batch]->size(); ++row) {
        expected[composite[batch]][input.pids[batch][row]].emplace_back(
            input.data[batch].get(), row);
      }
    }
    const auto codec = test::lz4Codec();
    for (int32_t pid = 0; pid < numPartitions; ++pid) {
      const auto reader = test::makeReader(
          written.partitions[pid], rowType, codec.get(), pool(), 1000, 1 << 20);
      std::vector<RowVectorPtr> batches[2];
      while (auto batch = reader->next()) {
        if (RowVector::isComposite(batch)) {
          batches[1].push_back(test::compositeRows(rowType, batch, pool()));
        } else {
          batches[0].push_back(std::move(batch));
        }
      }
      test::expectPartitionRows(expected[0][pid], batches[0], pid, 1000);
      test::expectPartitionRows(expected[1][pid], batches[1], pid, 1000);
      EXPECT_EQ(
          reader->rowsRead(),
          expected[0][pid].size() + expected[1][pid].size());
    }
  }

  std::string dir_;
  std::string dataFile_;
  std::shared_ptr<memory::MemoryPool> limitedRoot_;
  std::shared_ptr<memory::MemoryPool> limitedPool_;
};

TEST_F(CellWriterTest, factoryPicksTheCellWriter) {
  // With forceShuffleWriterType Cell the factory gives a CellShuffleWriter,
  // whose rows read back. The legacy create() keeps its signature and return
  // type - integrations holding a shared_ptr<BoltShuffleWriter> keep
  // compiling - and refuses Cell. A VARIANT column, at the top level or
  // nested, fails the split as a schema the Cell shuffle does not carry,
  // instead of taking another writer or format.
  static_assert(std::is_same_v<
                decltype(BoltShuffleWriter::create(
                    std::declval<const ShuffleWriterOptions&>(),
                    0,
                    0,
                    0,
                    0,
                    nullptr,
                    nullptr)),
                std::shared_ptr<BoltShuffleWriter>>);
  auto options = writerOptions(2);
  options.forceShuffleWriterType =
      static_cast<int32_t>(ShuffleWriterType::Cell);
  EXPECT_THROW(
      BoltShuffleWriter::create(
          options, 1, 1, 0, 1 << 20, pool(), arrow::default_memory_pool()),
      BoltException);

  const auto input = test::roundRobin(
      {makeRowVector(
          {makeFlatVector<int64_t>(64, [](auto row) { return row * 7; })})},
      2);
  const auto& data = input.data[0];
  {
    auto writer = BoltShuffleWriter::createShuffleWriter(
        options,
        data->childrenSize(),
        data->size(),
        data->estimateFlatSize(),
        1 << 20,
        pool(),
        arrow::default_memory_pool());
    ASSERT_NE(dynamic_cast<CellShuffleWriter*>(writer.get()), nullptr);
    test::expectReadsBack(
        input,
        test::writeShuffle(*writer, options, input, pool()),
        arrow::Compression::LZ4_FRAME,
        pool());
  }

  for (const auto& type : std::vector<TypePtr>{
           VARIANT(), ARRAY(VARIANT()), ROW({"nested"}, {VARIANT()})}) {
    SCOPED_TRACE(type->toString());
    auto writer = BoltShuffleWriter::createShuffleWriter(
        options, 1, 1, 0, 1 << 20, pool(), arrow::default_memory_pool());
    ASSERT_NE(dynamic_cast<CellShuffleWriter*>(writer.get()), nullptr);
    const auto rows = makeRowVector({BaseVector::create(type, 1, pool())});
    BOLT_ASSERT_THROW(
        (void)writer->split(test::withPid({0}, rows, pool()), 0),
        "Unsupported Cell logical schema");
  }
}

TEST_F(CellWriterTest, preferCellShuffleOverridesForcedV1AndV2) {
  // preferCellShuffle takes priority over a forced V1 or V2, not over a
  // forced RowBased, under every partitioning: single and round-robin take
  // Cell exactly where hash does, and V1 elsewhere. The readers decide
  // through useCellShuffle(), which must agree with the writer the
  // factory returns.
  struct Case {
    Partitioning partitioning;
    ShuffleWriterType forced;
    bool prefer;
    bool cell;
  };
  std::vector<Case> cases;
  for (const auto partitioning :
       {Partitioning::kHash,
        Partitioning::kSingle,
        Partitioning::kRoundRobin}) {
    cases.insert(
        cases.end(),
        {{partitioning, ShuffleWriterType::V1, true, true},
         {partitioning, ShuffleWriterType::V2, true, true},
         {partitioning, ShuffleWriterType::RowBased, true, false},
         {partitioning, ShuffleWriterType::V1, false, false},
         {partitioning, ShuffleWriterType::V2, false, false},
         {partitioning, ShuffleWriterType::Adaptive, true, true},
         {partitioning, ShuffleWriterType::Adaptive, false, false},
         {partitioning, ShuffleWriterType::Cell, false, true}});
  }
  for (const auto& c : cases) {
    SCOPED_TRACE(fmt::format(
        "partitioning={} forced={} prefer={}",
        static_cast<int>(c.partitioning),
        static_cast<int>(c.forced),
        c.prefer));
    auto options =
        writerOptions(c.partitioning == Partitioning::kSingle ? 1 : 2);
    options.partitioning = c.partitioning;
    options.forceShuffleWriterType = static_cast<int32_t>(c.forced);
    options.preferCellShuffle = c.prefer;
    auto writer = BoltShuffleWriter::createShuffleWriter(
        options, 1, 64, 64 * 8, 1 << 20, pool(), arrow::default_memory_pool());
    ASSERT_NE(writer, nullptr);
    EXPECT_EQ(
        dynamic_cast<CellShuffleWriter*>(writer.get()) != nullptr, c.cell);
    EXPECT_EQ(writer->useCellShuffle(), c.cell ? 1 : 0);
    if (!c.cell && c.partitioning != Partitioning::kHash) {
      // Without a pid, every other choice is V1.
      EXPECT_EQ(writer->toString(), "BoltShuffleWriter");
    }
    // The readers' mirror: a narrow schema, so the adaptive choice is not
    // the row-based writer.
    EXPECT_EQ(
        useCellShuffle(
            c.partitioning,
            c.forced,
            c.prefer,
            /*isRowBased=*/c.forced == ShuffleWriterType::RowBased),
        c.cell);

    ShuffleReaderOptions readerOptions;
    readerOptions.numPartitions =
        c.partitioning == Partitioning::kSingle ? 1 : 2;
    readerOptions.partitionShortName = c.partitioning == Partitioning::kHash
        ? "hash"
        : c.partitioning == Partitioning::kSingle ? "single"
                                                  : "rr";
    readerOptions.forceShuffleWriterType = static_cast<int32_t>(c.forced);
    readerOptions.preferCellShuffle = c.prefer;
    EXPECT_EQ(useCellShuffleReader(readerOptions, /*numColumns=*/1), c.cell);
  }
  // An adaptive choice of the row-based writer stays row-based.
  EXPECT_FALSE(useCellShuffle(
      Partitioning::kHash, ShuffleWriterType::Adaptive, true, true));
}

TEST_F(CellWriterTest, useCellShuffleReaderSelection) {
  const auto makeReaderOptions = [](const std::string& partitioning,
                                    int32_t forceType,
                                    bool preferCell,
                                    int32_t numPartitions = 4,
                                    int64_t rowBasedThreshold =
                                        kDefaultRowBasedShuffleThreshold) {
    ShuffleReaderOptions options;
    options.partitionShortName = partitioning;
    options.forceShuffleWriterType = forceType;
    options.preferCellShuffle = preferCell;
    options.numPartitions = numPartitions;
    options.rowBasedShuffleThreshold = rowBasedThreshold;
    return options;
  };

  for (const std::string partitioning : {"hash", "range", "single", "rr"}) {
    SCOPED_TRACE(partitioning);
    for (const int32_t writerType :
         {-1,
          static_cast<int32_t>(ShuffleWriterType::Adaptive),
          static_cast<int32_t>(ShuffleWriterType::V1),
          static_cast<int32_t>(ShuffleWriterType::V2),
          static_cast<int32_t>(ShuffleWriterType::RowBased),
          static_cast<int32_t>(ShuffleWriterType::Cell)}) {
      for (const bool preferCell : {false, true}) {
        const auto options =
            makeReaderOptions(partitioning, writerType, preferCell);
        const bool expected =
            writerType == static_cast<int32_t>(ShuffleWriterType::Cell) ||
            (preferCell &&
             (writerType == static_cast<int32_t>(ShuffleWriterType::Adaptive) ||
              writerType == static_cast<int32_t>(ShuffleWriterType::V1) ||
              writerType == static_cast<int32_t>(ShuffleWriterType::V2)));
        EXPECT_EQ(useCellShuffleReader(options, /*numColumns=*/1), expected)
            << "writerType=" << writerType << " preferCell=" << preferCell;
      }
    }
  }

  // Adaptive + preferCellShuffle yields to RowBased only when partitioning
  // supports adaptive selection and the partition x column rule triggers.
  for (const std::string partitioning : {"hash", "range"}) {
    EXPECT_TRUE(useCellShuffleReader(
        makeReaderOptions(
            partitioning,
            static_cast<int32_t>(ShuffleWriterType::Adaptive),
            /*preferCell=*/true,
            /*numPartitions=*/4,
            /*rowBasedThreshold=*/12),
        /*numColumns=*/3));
    EXPECT_FALSE(useCellShuffleReader(
        makeReaderOptions(
            partitioning,
            static_cast<int32_t>(ShuffleWriterType::Adaptive),
            /*preferCell=*/true,
            /*numPartitions=*/4,
            /*rowBasedThreshold=*/12),
        /*numColumns=*/4));
    EXPECT_TRUE(useCellShuffleReader(
        makeReaderOptions(
            partitioning,
            static_cast<int32_t>(ShuffleWriterType::Adaptive),
            /*preferCell=*/true,
            rowBasePartitionThreshold),
        rowBaseColumnNumThreshold - 1));
    EXPECT_FALSE(useCellShuffleReader(
        makeReaderOptions(
            partitioning,
            static_cast<int32_t>(ShuffleWriterType::Adaptive),
            /*preferCell=*/true,
            rowBasePartitionThreshold),
        rowBaseColumnNumThreshold));
  }

  for (const std::string partitioning : {"single", "rr"}) {
    EXPECT_TRUE(useCellShuffleReader(
        makeReaderOptions(
            partitioning,
            static_cast<int32_t>(ShuffleWriterType::Adaptive),
            /*preferCell=*/true,
            rowBasePartitionThreshold,
            /*rowBasedThreshold=*/1),
        rowBaseColumnNumThreshold));
  }

  // Negative numPartitions must not wrap numColumns * numPartitions unsigned.
  EXPECT_TRUE(useCellShuffleReader(
      makeReaderOptions(
          "hash",
          static_cast<int32_t>(ShuffleWriterType::Adaptive),
          /*preferCell=*/true,
          /*numPartitions=*/-1,
          /*rowBasedThreshold=*/1),
      /*numColumns=*/8));

  // Forced Cell or preferCellShuffle=false must not touch partitionShortName.
  EXPECT_TRUE(useCellShuffleReader(
      makeReaderOptions(
          "", static_cast<int32_t>(ShuffleWriterType::Cell), false),
      /*numColumns=*/1));
  for (const int32_t writerType :
       {-1,
        static_cast<int32_t>(ShuffleWriterType::Adaptive),
        static_cast<int32_t>(ShuffleWriterType::V1),
        static_cast<int32_t>(ShuffleWriterType::RowBased)}) {
    EXPECT_FALSE(
        useCellShuffleReader(makeReaderOptions("", writerType, false), 1));
  }
}

TEST_F(CellWriterTest, valuesAtTheirLimits) {
  // Values at the edges of what the format carries read back from every
  // partition, locally and from an RSS client: integers of every bit width
  // a block packs them in, timestamps at their extremes and to the
  // nanosecond, strings from empty to 300 KiB, a null run longer than a
  // null record's, null densities from 0.1% to 99.9% across partition
  // seals, and the pid column flat, in a dictionary and constant.
  constexpr int32_t kPartitions = 3;
  const std::vector<test::ShuffleOutput> outputs{
      {false, arrow::Compression::LZ4_FRAME},
      {true, arrow::Compression::LZ4_FRAME}};
  std::mt19937_64 rng(53);
  {
    SCOPED_TRACE("every bit width");
    // Partition p takes value k at row 3k + p: each partition's stream
    // holds every width's blocks, and the vector path takes the full
    // blocks with data after them, the scalar one the stream's last.
    const auto smallints = valuesOfEveryWidth<int16_t>(rng);
    const auto integers = valuesOfEveryWidth<int32_t>(rng);
    const auto bigints = valuesOfEveryWidth<int64_t>(rng);
    const auto length =
        std::max({smallints.size(), integers.size(), bigints.size()});
    const auto valueAt = [&](const auto& values, vector_size_t row) {
      const size_t k = row / kPartitions;
      return k < values.size() ? values[k] : 0;
    };
    const auto rows = static_cast<vector_size_t>(kPartitions * length);
    roundTrip(
        test::roundRobin(
            {makeRowVector(
                {"s", "i", "b"},
                {makeFlatVector<int16_t>(
                     rows, [&](auto row) { return valueAt(smallints, row); }),
                 makeFlatVector<int32_t>(
                     rows, [&](auto row) { return valueAt(integers, row); }),
                 makeFlatVector<int64_t>(
                     rows, [&](auto row) { return valueAt(bigints, row); })})},
            kPartitions),
        kPartitions,
        outputs);
  }
  {
    SCOPED_TRACE("extreme timestamps and string lengths");
    constexpr vector_size_t kRows = 1500;
    const std::vector<Timestamp> extremes{
        Timestamp(Timestamp::kMinSeconds, 0),
        Timestamp(Timestamp::kMaxSeconds, Timestamp::kMaxNanos),
        Timestamp(-1, 1),
        Timestamp(0, 999'999'999)};
    const std::vector<size_t> lengths{0, 7, 8, 63, 64};
    const std::string large(300 << 10, 'q');
    std::vector<std::string> strings(kRows);
    for (vector_size_t row = 0; row < kRows; ++row) {
      strings[row] = row % 500 == 499
          ? large
          : std::string(lengths[row % lengths.size()], 'a' + row % 26);
    }
    roundTrip(
        test::roundRobin(
            {makeRowVector(
                {"t", "s"},
                {makeFlatVector<Timestamp>(
                     kRows,
                     [&](auto row) {
                       if (row < extremes.size()) {
                         return extremes[row];
                       }
                       // Nanoseconds a microsecond encoding would lose.
                       return Timestamp(
                           1'700'000'000 + row * 37,
                           (row * 7919) % 1'000'000'000);
                     },
                     [](auto row) { return row % 11 == 5; }),
                 makeFlatVector<std::string>(
                     kRows, [&](auto row) { return strings[row]; })})},
            kPartitions),
        kPartitions,
        outputs);
  }
  {
    SCOPED_TRACE("a null run past a null record's");
    // Partition 0 takes 40000 null rows in a row, more than a null
    // record's run holds, in a batch whose other rows are not null.
    constexpr vector_size_t kNullRows = 40'000;
    constexpr vector_size_t kRows = kNullRows + 1000;
    ShuffleInput input;
    input.data.push_back(makeRowVector({makeFlatVector<int64_t>(
        kRows,
        [](auto row) { return row * 3; },
        [](auto row) { return row < kNullRows; })}));
    auto& pids = input.pids.emplace_back(kRows);
    for (vector_size_t row = 0; row < kRows; ++row) {
      pids[row] = row < kNullRows ? 0 : row % kPartitions;
    }
    roundTrip(input, kPartitions, outputs);
  }
  {
    SCOPED_TRACE("every null density");
    // A batch at each density, every partition's payload sealed past
    // 64 KiB along the way.
    constexpr vector_size_t kRows = 4096;
    ShuffleInput input;
    for (const uint32_t perMille : {1, 10, 100, 500, 900, 990, 999, 500}) {
      std::vector<bool> nulls(kRows);
      for (auto&& null : nulls) {
        null = rng() % 1000 < perMille;
      }
      input.data.push_back(makeRowVector(
          {"v", "s"},
          {makeFlatVector<int32_t>(
               kRows,
               [&](auto row) { return static_cast<int32_t>(rng()); },
               [&](auto row) { return nulls[row]; }),
           makeFlatVector<std::string>(kRows, [&](auto row) {
             return std::string(24, 'a' + (row + perMille) % 26);
           })}));
      input.pids.push_back(roundRobinPids(kRows, kPartitions));
    }
    roundTrip(
        input,
        kPartitions,
        outputs,
        [](CellShuffleOptions& cell, bool) {
          cell.partitionSealBytes = 64 << 10;
        },
        [](const test::WrittenShuffle& written, bool) {
          EXPECT_GT(written.metrics.spillCount, 0);
        });
  }
  {
    SCOPED_TRACE("the pid column flat, in a dictionary and constant");
    constexpr vector_size_t kRows = 999;
    // Batch 0's rows go round robin, batch 1's the other way round, batch
    // 2's all to partition 1.
    const auto pidOf = [](int64_t batch, vector_size_t row) {
      if (batch == 0) {
        return row % 3;
      }
      return batch == 1 ? 2 - row % 3 : 1;
    };
    ShuffleInput input;
    for (int64_t batch = 0; batch < 3; ++batch) {
      input.data.push_back(makeRowVector({makeFlatVector<int64_t>(
          kRows, [&](auto row) { return row * 13 + batch; })}));
      auto& pids = input.pids.emplace_back(kRows);
      for (vector_size_t row = 0; row < kRows; ++row) {
        pids[row] = pidOf(batch, row);
      }
    }
    const auto batchOf = [&](size_t batch) -> RowVectorPtr {
      VectorPtr pid;
      if (batch == 0) {
        pid = makeFlatVector<int32_t>(input.pids[0]);
      } else if (batch == 1) {
        pid = BaseVector::wrapInDictionary(
            nullptr,
            makeIndices(kRows, [&](auto row) { return pidOf(1, row); }),
            kRows,
            makeFlatVector<int32_t>({0, 1, 2}));
      } else {
        pid = makeConstant<int32_t>(1, kRows);
      }
      return makeRowVector({"pid", "v"}, {pid, input.data[batch]->childAt(0)});
    };
    for (const bool rss : {false, true}) {
      SCOPED_TRACE(rss ? "rss" : "local");
      const auto options = writerOptions(kPartitions, rss);
      test::expectReadsBack(
          input,
          test::writeShuffle(options, input, pool(), batchOf),
          arrow::Compression::LZ4_FRAME,
          pool());
    }
  }
}

TEST_F(CellWriterTest, lazyInputIsSlicedByLoadedBytes) {
  // Lazy children estimate as zero bytes until loaded; the byte bound must
  // still split a batch whose loaded size exceeds it.
  constexpr vector_size_t kRows = 3300;
  constexpr int32_t kValueBytes = 64 << 10;
  auto chars = AlignedBuffer::allocate<char>(
      static_cast<size_t>(kRows) * kValueBytes, pool());
  ::memset(chars->asMutable<char>(), 'q', chars->size());
  auto views = AlignedBuffer::allocate<StringView>(kRows, pool());
  for (vector_size_t row = 0; row < kRows; ++row) {
    views->asMutable<StringView>()[row] = StringView(
        chars->as<char>() + static_cast<size_t>(row) * kValueBytes,
        kValueBytes);
  }
  auto strings = std::make_shared<FlatVector<StringView>>(
      pool(),
      VARBINARY(),
      nullptr,
      kRows,
      views,
      std::vector<BufferPtr>{chars});
  auto lazy = makeRowVector({wrapInLazyDictionary(strings)});
  ASSERT_GT(kRows * int64_t{kValueBytes}, kMaxShuffleWriterBatchBytes);
  auto options = writerOptions(1);
  options.cellOptions.partitionSealBytes = 1;
  CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
  ASSERT_TRUE(
      writer
          .split(test::withPid(std::vector<int32_t>(kRows, 0), lazy, pool()), 0)
          .ok());
  ASSERT_TRUE(writer.stop().ok());
  EXPECT_EQ(writer.metrics().totalInputBatches, 1);
  EXPECT_GE(writer.metrics().spillCount, 2);
}

TEST_F(CellWriterTest, singleAndRoundRobinKeepPartitionsAcrossSlices) {
  // The first batch exceeds the slice limit. Round-robin state must advance
  // across both those slices and the following input batch.
  constexpr int32_t kRows = 517;
  constexpr int32_t kDictEntries = 26;
  constexpr int32_t kStringLen = 64;
  auto dictBuffer = AlignedBuffer::allocate<char>(11 << 20, pool());
  auto dictViews = AlignedBuffer::allocate<StringView>(kDictEntries, pool());
  for (int32_t i = 0; i < kDictEntries; ++i) {
    char* dst = dictBuffer->asMutable<char>() + i * kStringLen;
    ::memset(dst, 'a' + i, kStringLen);
    dictViews->asMutable<StringView>()[i] = StringView(dst, kStringLen);
  }
  auto dictValues = std::make_shared<FlatVector<StringView>>(
      pool(),
      VARCHAR(),
      nullptr,
      kDictEntries,
      dictViews,
      std::vector<BufferPtr>{dictBuffer});

  for (const auto partitioning :
       {Partitioning::kSingle, Partitioning::kRoundRobin}) {
    SCOPED_TRACE(static_cast<int>(partitioning));
    const bool single = partitioning == Partitioning::kSingle;
    const int32_t numPartitions = single ? 1 : 5;
    const int32_t start = single ? 0 : 3;
    ShuffleInput input;
    int32_t totalRows = 0;
    for (const int32_t count : {kRows, 7}) {
      VectorPtr strings = count == kRows
          ? BaseVector::wrapInDictionary(
                nullptr,
                makeIndices(count, [](auto row) { return row % kDictEntries; }),
                count,
                dictValues)
          : makeFlatVector<std::string>(count, [](auto row) {
              return std::string(kStringLen, 'a' + row % kDictEntries);
            });
      input.data.push_back(makeRowVector(
          {"id", "s"},
          {makeFlatVector<int32_t>(
               count, [&](auto row) { return totalRows + row; }),
           std::move(strings)}));
      auto& pids = input.pids.emplace_back(count);
      for (int32_t row = 0; row < count; ++row) {
        pids[row] = single ? 0 : (start + totalRows + row) % numPartitions;
      }
      totalRows += count;
    }
    ASSERT_GT(input.data[0]->estimateFlatSize(), kMaxShuffleWriterBatchBytes);
    for (const double checkRatio : {0.0, 1.0}) {
      SCOPED_TRACE(checkRatio);
      auto options = writerOptions(numPartitions, true);
      options.partitioning = partitioning;
      options.startPartitionId = start;
      options.shuffleCheckRatio = checkRatio;
      options.shuffleCheckMaxColumns = 1;
      options.cellOptions.enableStringDictionary = false;
      options.cellOptions.partitionSealBytes = 1;
      const auto written =
          test::writeShuffle(options, input, pool(), [&](size_t batch) {
            return input.data[batch];
          });
      EXPECT_EQ(
          written.metrics.totalInputBatches,
          static_cast<int64_t>(input.data.size()));
      EXPECT_GT(
          written.metrics.spillCount, static_cast<int64_t>(input.data.size()));
      test::expectReadsBack(
          input, written, arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, everyCodecShrinksSpillsAndOutput) {
  // Every codec, streaming and one-shot, shrinks what spills and what is
  // written, locally and pushed, to under half of the uncompressed
  // shuffle, despite a column of random numbers; the raw lengths match the
  // uncompressed sizes. A pool with no room to spare compresses alike.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(37);
  std::mt19937_64 random(41);
  ShuffleInput input;
  for (int batch = 0; batch < 6; ++batch) {
    auto& pids = input.pids.emplace_back();
    const auto strings = makeCompressibleBatch(2048, kPartitions, rng, pids);
    input.data.push_back(makeRowVector(
        {"v", "s", "r"},
        {strings->childAt(0),
         strings->childAt(1),
         makeFlatVector<int64_t>(
             2048, [&](auto) { return static_cast<int64_t>(random()); })}));
  }
  const auto write =
      [&](bool rss, arrow::Compression::type compression, bool streaming) {
        auto options = writerOptions(kPartitions, rss, compression);
        options.cellOptions.cellMemorySpillRatio = test::spillRatio(8 << 20);
        options.cellOptions.streamCompression = streaming;
        auto written = test::writeShuffle(options, input, limitedPool());
        test::expectReadsBack(input, written, compression, pool());
        return written;
      };
  for (const bool rss : {false, true}) {
    const auto uncompressed =
        write(rss, arrow::Compression::UNCOMPRESSED, /*streaming=*/true);
    EXPECT_GT(uncompressed.metrics.totalBytesEvicted, 0);
    const auto codecs = rss
        ? std::vector<arrow::Compression::type>{arrow::Compression::LZ4_FRAME}
        : std::vector<arrow::Compression::type>{
              arrow::Compression::LZ4_FRAME,
              arrow::Compression::ZSTD,
              arrow::Compression::GZIP};
    for (const auto codec : codecs) {
      for (const bool streaming : {true, false}) {
        SCOPED_TRACE(fmt::format(
            "{} {}",
            test::ShuffleOutput{rss, codec}.toString(),
            streaming ? "streaming" : "one-shot"));
        const auto compressed = write(rss, codec, streaming);
        const auto& metrics = compressed.metrics;
        EXPECT_LT(
            metrics.totalBytesEvicted * 2,
            uncompressed.metrics.totalBytesEvicted);
        EXPECT_LT(
            metrics.totalBytesWritten * 2,
            uncompressed.metrics.totalBytesWritten);
        EXPECT_EQ(
            metrics.rawPartitionLengths,
            uncompressed.metrics.rawPartitionLengths);
        EXPECT_EQ(metrics.dataSize, uncompressed.metrics.dataSize);
      }
    }
  }

  // 32 MB through a 24 MiB pool, raised after the last batch so that
  // stop() has room to write the output.
  ShuffleInput large;
  int64_t rawBytes = 0;
  for (int batch = 0; batch < 8; ++batch) {
    large.data.push_back(makeCompressibleBatch(
        4096, kPartitions, rng, large.pids.emplace_back()));
    rawBytes += large.data.back()->estimateFlatSize();
  }
  for (const bool streaming : {true, false}) {
    SCOPED_TRACE(streaming ? "streaming, squeezed" : "one-shot, squeezed");
    auto root = memory::memoryManager()->addRootPool(
        fmt::format("squeezedCodec{}", streaming), 24 << 20);
    auto leaf = root->addLeafChild("writer");
    auto options = writerOptions(kPartitions);
    options.cellOptions.partitionSealBytes = 4 << 20;
    options.cellOptions.streamCompression = streaming;
    CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
    const auto written = test::writeShuffle(
        writer, options, large, pool(), nullptr, [&](size_t batch) {
          if (batch + 1 == large.data.size()) {
            static_cast<memory::MemoryPoolImpl*>(root.get())
                ->testingSetCapacity(1LL << 30);
          }
        });
    test::expectReadsBack(
        large, written, arrow::Compression::LZ4_FRAME, pool());
    EXPECT_GT(written.metrics.spillCount, 0);
    EXPECT_LT(written.metrics.totalBytesEvicted * 8, rawBytes);
    EXPECT_LT(written.metrics.totalBytesWritten * 8, rawBytes);
  }
}

TEST_F(CellWriterTest, repeatedWideKeysCompress) {
  // A table keyed by user and version, shuffled by user: 512 user ids, each
  // going to one partition and recurring there among the others, beside a
  // short version string. ZSTD must find the recurring ids, as it does in
  // V1's raw 8-byte values; the output is then over 4 times smaller than
  // the raw bytes. Ids of 40 to 52 bits packed at their exact width, 50-odd
  // bits, take other bytes at each position in a block, and the output was
  // only 2.2 times smaller. Ids clustered between 1.1e12 and 1.9e12 fit
  // 5-byte offsets from a base per block, a quarter smaller than the
  // values, which take other bytes in each block: 2.2 times as well.
  constexpr int32_t kPartitions = 8;
  constexpr vector_size_t kRows = 4096;
  for (const bool clustered : {false, true}) {
    SCOPED_TRACE(clustered ? "clustered ids" : "ids of 40 to 52 bits");
    std::mt19937_64 rng(59);
    std::vector<int64_t> users(512);
    for (auto& user : users) {
      if (clustered) {
        user = 1'100'000'000'000LL +
            static_cast<int64_t>(rng() % 800'000'000'000ULL);
      } else {
        const uint64_t top = uint64_t{1} << (39 + rng() % 13);
        user = static_cast<int64_t>(top | (rng() & (top - 1)));
      }
    }
    ShuffleInput input;
    int64_t rawBytes = 0;
    for (int batch = 0; batch < 8; ++batch) {
      std::vector<int64_t> userIds(kRows);
      std::vector<std::string> versions(kRows);
      auto& pids = input.pids.emplace_back(kRows);
      for (vector_size_t row = 0; row < kRows; ++row) {
        userIds[row] = users[rng() % users.size()];
        versions[row] = fmt::format("v{:06}", rng() % 200);
        pids[row] = static_cast<int32_t>(userIds[row] % kPartitions);
        rawBytes += sizeof(int64_t) + versions[row].size();
      }
      input.data.push_back(makeRowVector(
          {"user_id", "version_id"},
          {makeFlatVector<int64_t>(
               kRows, [&](auto row) { return userIds[row]; }),
           makeFlatVector<std::string>(
               kRows, [&](auto row) { return versions[row]; })}));
    }
    const auto written = test::writeShuffle(
        writerOptions(kPartitions, false, arrow::Compression::ZSTD),
        input,
        pool());
    test::expectReadsBack(input, written, arrow::Compression::ZSTD, pool());
    EXPECT_LT(written.metrics.totalBytesWritten * 3, rawBytes)
        << written.metrics.totalBytesWritten << " bytes written of "
        << rawBytes;
  }
}

TEST_F(CellWriterTest, spillsCompressInSealedAndResidualWindows) {
  // ~4MB per batch: with an 8MB chunk cap every window sees several
  // pressure spills. The last partition takes one short row per batch, so
  // its segments stay below the compression minimum and are stored as they
  // are. The closing small batch leaves resident cells
  // beside the last window's spilled segments. Sealed windows, the first
  // payload of a partition spanning several spill runs, then one window
  // only, whose payload carries its spilled segments and then the resident
  // cells. Spills are compressed: what hits the spill file is far smaller
  // than without a codec.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(31);
  ShuffleInput input;
  for (int batch = 0; batch < 9; ++batch) {
    input.data.push_back(makeCompressibleBatch(
        batch < 8 ? 4096 : 256, kPartitions, rng, input.pids.emplace_back()));
  }
  for (const bool seal : {true, false}) {
    SCOPED_TRACE(seal ? "sealed windows" : "residual window");
    int64_t evicted[2] = {0, 0};
    for (const bool compressed : {true, false}) {
      const auto codec = compressed ? arrow::Compression::LZ4_FRAME
                                    : arrow::Compression::UNCOMPRESSED;
      auto options = writerOptions(kPartitions);
      options.partitionWriterOptions.compressionType = codec;
      options.cellOptions.cellMemorySpillRatio = test::spillRatio(8 << 20);
      options.cellOptions.partitionSealBytes = seal ? 4 << 20 : 1LL << 30;
      const auto written = test::writeShuffle(options, input, limitedPool());
      test::expectReadsBack(input, written, codec, pool());
      EXPECT_GT(written.metrics.totalBytesEvicted, 0);
      EXPECT_EQ(written.metrics.spillCount > 0, seal);
      evicted[compressed] = written.metrics.totalBytesEvicted;
    }
    EXPECT_LT(evicted[1] * 2, evicted[0]);
  }
}

TEST_F(CellWriterTest, dictionaryVocabularies) {
  // String columns probed into dictionary form, behind an UNKNOWN column
  // that has no wire column: the dictionary-form bit is the wire column's.
  // s shifts vocabulary mid-batch, so that a segment closes and a
  // successor chains; takes values too long for any entry and a
  // high-cardinality batch, which demote partitions to the fallback tail;
  // and returns to its vocabulary, re-engaging in a later window. l takes
  // vocabularies of eight-byte and of twelve-byte words, words that are
  // prefixes of each other, and a 70-byte value as the first of every
  // partition's window. Payloads close at 2 KiB, so every window starts
  // over; locally and from an RSS client every row reads back.
  constexpr int32_t kPartitions = 4;
  constexpr int kRows = 1500;
  const std::vector<std::string> vocabA = {
      "north", "south", "east!", "west!", "same1", "same2", "left-", "right"};
  const std::vector<std::string> vocabB = {
      "ocean", "river", "lake!", "pond!", "sea--", "bay--", "gulf-", "creek"};
  const std::vector<std::string> eightBytes = {
      "window-1", "window-2", "window-3", "window-4", "window-5", "window-6"};
  const std::vector<std::string> twelveBytes = {
      "partition-01", "partition-02", "partition-03", "partition-04"};
  // The longest first: it is a partition's first entry.
  const std::vector<std::string> prefixed = {
      "partition-row-0001-x", "partition-row-0001", "partition-row-0002"};
  const std::string longValue(70, 'L');
  std::mt19937 rng(7);
  const auto pick = [&](const std::vector<std::string>& words) {
    return words[rng() % words.size()];
  };
  ShuffleInput input;
  // `s(i)` and `l(i, first)` give row i's values, `first` when it is its
  // partition's first in the batch.
  const auto addBatch =
      [&](const std::function<std::optional<std::string>(int)>& s,
          const std::function<std::string(int, bool)>& l) {
        auto& pids = input.pids.emplace_back(kRows);
        std::vector<std::optional<std::string>> sValues(kRows);
        std::vector<std::string> lValues(kRows);
        std::vector<bool> seen(kPartitions, false);
        for (int i = 0; i < kRows; ++i) {
          pids[i] = rng() % kPartitions;
          sValues[i] = s(i);
          lValues[i] = l(i, !seen[pids[i]]);
          seen[pids[i]] = true;
        }
        input.data.push_back(makeRowVector(
            {"u", "s", "l"},
            {BaseVector::createNullConstant(UNKNOWN(), kRows, pool()),
             makeNullableFlatVector<std::string>(sValues),
             makeFlatVector<std::string>(lValues)}));
      };
  // The probe batch: both columns' vocabularies fit a dictionary.
  addBatch(
      [&](int) -> std::optional<std::string> {
        if (rng() % 9 == 0) {
          return std::nullopt;
        }
        return pick(vocabA);
      },
      [&](int, bool) { return pick(eightBytes); });
  addBatch(
      [&](int i) -> std::optional<std::string> {
        return i < kRows / 2 ? pick(vocabA) : pick(vocabB);
      },
      [&](int, bool) { return pick(twelveBytes); });
  addBatch(
      [&](int i) -> std::optional<std::string> {
        return i % 5 == 0 ? std::string(80, 'x') : pick(vocabB);
      },
      [&](int, bool first) { return first ? prefixed[0] : pick(prefixed); });
  addBatch(
      [&](int) -> std::optional<std::string> {
        return "uid-" + std::to_string(rng());
      },
      [&](int, bool first) { return first ? longValue : pick(eightBytes); });
  addBatch(
      [&](int) -> std::optional<std::string> { return pick(vocabA); },
      [&](int, bool) { return pick(twelveBytes); });
  roundTrip(
      input,
      kPartitions,
      {{false, arrow::Compression::LZ4_FRAME},
       {true, arrow::Compression::LZ4_FRAME}},
      [](CellShuffleOptions& cell, bool) { cell.partitionSealBytes = 2 << 10; },
      [](const test::WrittenShuffle& written, bool) {
        EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
        EXPECT_GT(written.metrics.dictionaryFallbackRows, 0);
        EXPECT_GT(written.metrics.spillCount, 1);
      });

  // A vocabulary that fits a dictionary takes every row, whatever the
  // lengths of its words.
  for (const auto& words : {eightBytes, twelveBytes, prefixed}) {
    SCOPED_TRACE(words[0]);
    constexpr vector_size_t kVocabularyRows = 2048;
    const auto vocabulary = test::roundRobin(
        {makeRowVector(
            {"u", "l"},
            {BaseVector::createNullConstant(UNKNOWN(), kVocabularyRows, pool()),
             makeFlatVector<std::string>(
                 kVocabularyRows,
                 [&](auto row) { return words[row % words.size()]; })})},
        kPartitions);
    const auto written =
        test::writeShuffle(writerOptions(kPartitions), vocabulary, pool());
    test::expectReadsBack(
        vocabulary, written, arrow::Compression::LZ4_FRAME, pool());
    EXPECT_EQ(written.metrics.dictionaryMatchedRows, kVocabularyRows);
    EXPECT_EQ(written.metrics.dictionaryFallbackRows, 0);
  }
}

TEST_F(CellWriterTest, inputMappings) {
  // Cover the encoded numeric, raw numeric, timestamp and both string paths
  // with permutations, compact dictionaries and constants from a nonzero
  // base index. Null rows need not have valid indices, including lookahead.
  // At 257 rows the nullable StringView base exceeds the 4 KiB prefetch cutoff.
  constexpr int32_t kPartitions = 3;
  const std::vector<std::string> words{
      "", "red", "twelve-bytes", "out-of-line-string"};
  const auto fallbackVocabulary =
      makeFlatVector<std::string>({std::string(64, 'x'), "a", "b", "c"});
  for (const vector_size_t rows : {1, 7, 8, 9, 31, 32, 33, 257}) {
    SCOPED_TRACE(rows);
    std::vector<VectorPtr> columns;
    const auto addMappings = [&](const auto& values) {
      using T = typename std::decay_t<decltype(values)>::value_type;
      const auto vocabulary = makeFlatVector<T>(values);
      const auto expanded = makeFlatVector<T>(
          rows, [&](auto row) { return values[row % values.size()]; });
      if constexpr (
          std::is_same_v<T, int8_t> || std::is_floating_point_v<T> ||
          std::is_same_v<T, int128_t>) {
        columns.push_back(expanded);
        columns.push_back(makeFlatVector<T>(
            rows,
            [&](auto row) { return values[row % values.size()]; },
            nullEvery(5)));
      }
      columns.push_back(BaseVector::wrapInDictionary(
          nullptr, makeIndicesInReverse(rows), rows, expanded));
      columns.push_back(BaseVector::wrapInDictionary(
          nullptr,
          makeIndices(rows, [](auto row) { return (3 * row + 1) % 4; }),
          rows,
          vocabulary));
      const auto constant =
          BaseVector::wrapInConstant(rows, 3, vocabulary, false);
      columns.push_back(constant);
      columns.push_back(BaseVector::wrapInDictionary(
          makeNulls(rows, nullEvery(5)),
          makeIndices(rows, [](auto row) { return row; }),
          rows,
          constant));
      columns.push_back(BaseVector::wrapInDictionary(
          makeNulls(rows, nullEvery(5)),
          makeIndices(
              rows,
              [rows](auto row) {
                return row % 5 == 0 ? std::numeric_limits<vector_size_t>::max()
                                    : (3 * row + 2) % rows;
              }),
          rows,
          expanded));
    };
    addMappings(words);
    addMappings(std::vector<int8_t>{
        std::numeric_limits<int8_t>::min(),
        -1,
        0,
        std::numeric_limits<int8_t>::max()});
    addMappings(std::vector<int64_t>{-123, 0, 42, int64_t{1} << 50});
    addMappings(std::vector<double>{-0.5, 0.0, 1.5, 1.0e100});
    addMappings(std::vector<float>{
        -0.0f,
        std::numeric_limits<float>::denorm_min(),
        -std::numeric_limits<float>::infinity(),
        std::numeric_limits<float>::max()});
    addMappings(std::vector<int128_t>{
        std::numeric_limits<int128_t>::min(),
        0,
        -42,
        std::numeric_limits<int128_t>::max()});
    addMappings(std::vector<Timestamp>{
        Timestamp(-1, 1),
        Timestamp(0, 999'999'999),
        Timestamp(1'700'000'000, 123),
        Timestamp(42, 987'654'321)});
    columns.push_back(BaseVector::wrapInDictionary(
        nullptr,
        makeIndices(rows, [](auto row) { return row % 4; }),
        rows,
        fallbackVocabulary));
    const auto input = test::roundRobin({makeRowVector(columns)}, kPartitions);
    for (const bool nonTemporalStores : {false, true}) {
      SCOPED_TRACE(fmt::format("nonTemporalStores={}", nonTemporalStores));
      for (const bool dictionary : {false, true}) {
        SCOPED_TRACE(dictionary);
        roundTrip(
            input,
            kPartitions,
            {{false, arrow::Compression::LZ4_FRAME}},
            [&](CellShuffleOptions& options, bool) {
              options.enableStringDictionary = dictionary;
              options.stringDictionaryProbeRowCount = 0;
              options.enableNonTemporalStores = nonTemporalStores;
            },
            [&](const test::WrittenShuffle& written, bool) {
              const auto& metrics = written.metrics;
              if (dictionary) {
                EXPECT_GT(metrics.dictionaryMatchedRows, 0);
                EXPECT_GT(metrics.dictionaryFallbackRows, 0);
                EXPECT_EQ(
                    metrics.dictionaryMatchedRows +
                        metrics.dictionaryFallbackRows,
                    6 * rows - 2 * ((rows + 4) / 5));
              } else {
                EXPECT_EQ(metrics.dictionaryMatchedRows, 0);
                EXPECT_EQ(metrics.dictionaryFallbackRows, 0);
              }
            });
      }
    }
  }
}

TEST_F(CellWriterTest, dictionaryFallbackBatchPaths) {
  // Mix dictionary and fallback partitions within a batch, then send a
  // batch only to a demoted partition while unused partitions remain in
  // dictionary mode. Later batches exercise new partitions and window
  // resets. Null rows must not be counted as fallback values.
  constexpr int32_t kPartitions = 3;
  constexpr vector_size_t kRows = 257;
  ShuffleInput input;
  uint64_t nonNullRows = 0;
  for (int batch = 0; batch < 5; ++batch) {
    std::vector<std::optional<std::string>> values(kRows);
    auto& pids = input.pids.emplace_back(kRows);
    for (vector_size_t row = 0; row < kRows; ++row) {
      const auto pid = batch == 1 ? 0 : batch == 4 ? 2 : row % 2;
      pids[row] = pid;
      if (row % 7 == 0) {
        continue;
      }
      ++nonNullRows;
      if ((pid == 0 && row >= 10) || (pid == 1 && batch >= 2 && row >= 9)) {
        values[row] = std::string(70 + row % 5, 'a' + batch);
      } else {
        values[row] = pid == 2 ? "fresh" : "keep";
      }
    }
    input.data.push_back(makeRowVector({
        makeFlatVector<int64_t>(
            kRows, [batch](auto row) { return batch * kRows + row; }),
        makeNullableFlatVector<std::string>(values),
    }));
  }
  for (const bool seal : {false, true}) {
    SCOPED_TRACE(seal);
    for (const bool nonTemporalStores : {false, true}) {
      SCOPED_TRACE(fmt::format("nonTemporalStores={}", nonTemporalStores));
      roundTrip(
          input,
          kPartitions,
          {{false, arrow::Compression::LZ4_FRAME},
           {true, arrow::Compression::LZ4_FRAME}},
          [seal, nonTemporalStores](CellShuffleOptions& options, bool) {
            options.stringDictionaryProbeRowCount = 0;
            options.partitionSealBytes = seal ? 1 : 1LL << 30;
            options.enableNonTemporalStores = nonTemporalStores;
          },
          [nonNullRows](const test::WrittenShuffle& written, bool) {
            const auto& metrics = written.metrics;
            EXPECT_GT(metrics.dictionaryMatchedRows, 0);
            EXPECT_GT(metrics.dictionaryFallbackRows, 0);
            EXPECT_EQ(
                metrics.dictionaryMatchedRows + metrics.dictionaryFallbackRows,
                nonNullRows);
          });
    }
  }
}

TEST_F(CellWriterTest, dictionaryProbeUsesFirstBatchThreshold) {
  // The first batch decides the dictionary form. A later large batch must
  // not enable it if the first one fell below the configured threshold.
  EXPECT_EQ(CellShuffleOptions{}.stringDictionaryProbeRowCount, 64);
  constexpr int32_t kPartitions = 2;
  for (const vector_size_t threshold : {64, 16, 128}) {
    for (const vector_size_t firstRows : {threshold, threshold - 1}) {
      SCOPED_TRACE(
          fmt::format("threshold {}, firstRows {}", threshold, firstRows));
      ShuffleInput input;
      for (const vector_size_t rows : {firstRows, 1000}) {
        input.data.push_back(
            makeRowVector({makeFlatVector<StringView>(rows, [](auto row) {
              return StringView(row % 2 == 0 ? "even" : "odd");
            })}));
        input.pids.push_back(roundRobinPids(rows, kPartitions));
      }
      auto options = writerOptions(kPartitions);
      options.cellOptions.stringDictionaryProbeRowCount = threshold;
      const auto written = test::writeShuffle(options, input, pool());
      if (firstRows >= threshold) {
        EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
      } else {
        EXPECT_EQ(written.metrics.dictionaryMatchedRows, 0);
      }
      test::expectReadsBack(
          input, written, arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, zeroDictionaryProbeAdmitsSmallAndAllNullFirstBatches) {
  // Neither a small first batch nor an all-null one disables a column when
  // probing is off. The dictionary switch still takes precedence.
  constexpr int32_t kPartitions = 2;
  for (const bool firstAllNull : {false, true}) {
    const auto first = firstAllNull
        ? BaseVector::createNullConstant(VARCHAR(), 2, pool())
        : makeConstant<StringView>(StringView("x"), 2);
    const auto input = test::roundRobin(
        {makeRowVector({first}),
         makeRowVector({makeConstant<StringView>(StringView("x"), 8)})},
        kPartitions);
    for (const bool enabled : {false, true}) {
      SCOPED_TRACE(fmt::format(
          "firstAllNull {}, enableStringDictionary {}", firstAllNull, enabled));
      auto options = writerOptions(kPartitions);
      options.cellOptions.stringDictionaryProbeRowCount = 0;
      options.cellOptions.enableStringDictionary = enabled;
      const auto written = test::writeShuffle(options, input, pool());
      EXPECT_EQ(
          written.metrics.dictionaryMatchedRows,
          enabled ? (firstAllNull ? 8 : 10) : 0);
      EXPECT_EQ(written.metrics.dictionaryFallbackRows, 0);
      test::expectReadsBack(
          input, written, arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, zeroDictionaryProbeKeepsRuntimeFallback) {
  // These first batches fail the usual vocabulary probe. With probing off,
  // distinct values fill a segment and then fall back; a 63-byte value
  // cannot fit an entry beside its length byte and falls back immediately.
  // A positive threshold still judges the whole first batch's vocabulary.
  constexpr vector_size_t kRows = 64;
  for (const bool highCardinality : {false, true}) {
    SCOPED_TRACE(highCardinality);
    const auto input = test::roundRobin(
        {makeRowVector({makeFlatVector<std::string>(
            kRows,
            [&](auto row) {
              return highCardinality ? std::to_string(row)
                                     : std::string(63, 'x');
            })})},
        1);
    for (const uint32_t stringDictionaryProbeRowCount : {0, 1}) {
      SCOPED_TRACE(stringDictionaryProbeRowCount);
      auto options = writerOptions(1);
      options.cellOptions.stringDictionaryProbeRowCount =
          stringDictionaryProbeRowCount;
      const auto written = test::writeShuffle(options, input, pool());
      const auto& metrics = written.metrics;
      if (stringDictionaryProbeRowCount == 0) {
        if (highCardinality) {
          EXPECT_GT(metrics.dictionaryMatchedRows, 0);
        } else {
          EXPECT_EQ(metrics.dictionaryMatchedRows, 0);
        }
        EXPECT_GT(metrics.dictionaryFallbackRows, 0);
        EXPECT_EQ(
            metrics.dictionaryMatchedRows + metrics.dictionaryFallbackRows,
            kRows);
      } else {
        EXPECT_EQ(metrics.dictionaryMatchedRows, 0);
        EXPECT_EQ(metrics.dictionaryFallbackRows, 0);
      }
      test::expectReadsBack(
          input, written, arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, readerStreamsPayloadsInBatches) {
  // One large payload per partition comes out over many batches of
  // batchSize rows; payloads near a batch's size straddle batches, and
  // many small ones fill one batch across their boundaries. Every column
  // kind, with nulls, inline and out-of-line strings, dictionary strings
  // and an all-null column.
  constexpr int32_t kPartitions = 2;
  constexpr vector_size_t kRows = 20'000;
  std::mt19937 rng(5);
  const auto data = makeRowVector(
      {makeFlatVector<int64_t>(
           kRows,
           [](auto row) { return row * 7919; },
           [](auto row) { return row % 13 == 0; }),
       makeFlatVector<int16_t>(kRows, [](auto row) { return row % 300; }),
       makeFlatVector<bool>(
           kRows,
           [](auto row) { return row % 3 == 0; },
           [](auto row) { return row % 7 == 0; }),
       makeFlatVector<double>(
           kRows,
           [](auto row) { return row * 0.5; },
           [](auto row) { return row % 5 == 0; }),
       makeFlatVector<Timestamp>(
           kRows,
           [](auto row) { return Timestamp(row, row * 1000); },
           [](auto row) { return row % 9 == 0; }),
       makeNullableStrings(kRows, rng),
       makeFlatVector<StringView>(
           kRows,
           [](auto row) {
             return StringView(
                 row % 3 == 0 ? "a dictionary value past inline" : "short");
           }),
       BaseVector::createNullConstant(BIGINT(), kRows, pool())});
  const auto type = asRowType(data->type());
  const auto pids = roundRobinPids(kRows, kPartitions);
  const auto codec = test::lz4Codec();
  for (const vector_size_t windowRows : {0, 2048, 7}) {
    SCOPED_TRACE(windowRows);
    auto options = writerOptions(kPartitions);
    auto input = test::roundRobin({data}, kPartitions);
    if (windowRows != 0) {
      options.cellOptions.partitionSealBytes = 1;
      input = sliceBatches(data, pids, windowRows);
    }
    const auto written = test::writeShuffle(options, input, pool());
    // The dictionary probe needs a first batch of 64 rows.
    if (windowRows == 0 || windowRows >= 64) {
      EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
    }
    const auto rows = input.rowsOf(kPartitions);
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      SCOPED_TRACE(fmt::format("partition {}", pid));
      const auto& bytes = written.partitions[pid];
      if (windowRows == 0) {
        // A window that never closes is one payload per partition.
        EXPECT_EQ(
            test::payloadRowCounts(bytes, type, codec.get(), pool()),
            std::vector<vector_size_t>{kRows / kPartitions});
      }
      for (const int32_t batchSize : {333, 1000}) {
        SCOPED_TRACE(batchSize);
        const auto batches = test::readPartition(
            bytes, type, codec.get(), pool(), batchSize, 1 << 30);
        test::expectPartitionRows(rows[pid], batches, pid, batchSize);
        // Only the last batch of a partition may be short.
        for (size_t b = 0; b + 1 < batches.size(); ++b) {
          EXPECT_EQ(batches[b]->size(), batchSize);
        }
      }
      // A non-positive byte budget is rejected at construction time.
      for (const int64_t batchByteSize : {int64_t{0}, int64_t{-1}}) {
        SCOPED_TRACE(batchByteSize);
        BOLT_ASSERT_THROW(
            test::makeReader(
                bytes, type, codec.get(), pool(), 1000, batchByteSize),
            "maxBatchBytes must be positive");
      }
    }
  }

  // A positive byte target closes a batch once its rows take that many
  // bytes, out-of-line strings counted: payloads of a few rows of 1 KiB
  // strings fill batches of 64 KiB, past it by at most a payload. A batch
  // size of 0 reads a row per batch.
  constexpr vector_size_t kStringRows = 2000;
  constexpr int64_t kBatchBytes = 64 << 10;
  const std::string text(1 << 10, 't');
  const auto strings = makeRowVector(
      {makeFlatVector<int64_t>(kStringRows, [](auto row) { return row; }),
       makeFlatVector<StringView>(
           kStringRows, [&](auto) { return StringView(text); })});
  auto options = writerOptions(kPartitions);
  options.cellOptions.partitionSealBytes = 1;
  const auto input =
      sliceBatches(strings, roundRobinPids(kStringRows, kPartitions), 7);
  const auto written = test::writeShuffle(options, input, pool());
  const auto rows = input.rowsOf(kPartitions);
  const auto stringsType = asRowType(strings->type());
  // A row's bytes: its two columns' and its string's.
  const int64_t rowBytes = 8 + 16 + static_cast<int64_t>(text.size());
  for (int32_t pid = 0; pid < kPartitions; ++pid) {
    SCOPED_TRACE(fmt::format("partition {}", pid));
    auto batches = test::readPartition(
        written.partitions[pid],
        stringsType,
        codec.get(),
        pool(),
        1000,
        kBatchBytes);
    test::expectPartitionRows(rows[pid], batches, pid, 1000);
    for (size_t b = 0; b < batches.size(); ++b) {
      if (b + 1 < batches.size()) {
        EXPECT_GE(batches[b]->size() * rowBytes, kBatchBytes);
      }
      EXPECT_LE(batches[b]->size() * rowBytes, kBatchBytes + 4 * rowBytes);
    }
    batches = test::readPartition(
        written.partitions[pid], stringsType, codec.get(), pool(), 0, 1 << 20);
    test::expectPartitionRows(rows[pid], batches, pid, 1);
  }
}

TEST_F(CellWriterTest, flatReaderSplitsSingleLargePayloadByByteBudget) {
  constexpr vector_size_t kRows = 4096;
  constexpr int64_t kBatchBytes = 64 << 10;
  const std::string text(1 << 10, 's');
  const int64_t rowBytes = 8 + 16 + static_cast<int64_t>(text.size());

  // Both flat and dictionary-encoded strings in a single payload must be split
  // according to the byte budget rather than emitted as one ~4 MiB batch.
  for (const bool enableDict : {false, true}) {
    SCOPED_TRACE(enableDict);
    const auto batch = makeRowVector(
        {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
         makeFlatVector<StringView>(
             kRows, [&](auto) { return StringView(text); })});
    auto options = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
    options.cellOptions.enableStringDictionary = enableDict;
    const auto input = test::roundRobin({batch}, 1);
    const auto written = test::writeShuffle(options, input, pool());
    const auto type = asRowType(batch->type());

    const auto batches = test::readPartition(
        written.partitions[0], type, nullptr, pool(), kRows, kBatchBytes);
    test::expectPartitionRows(input.rowsOf(1)[0], batches, 0, kRows);
    ASSERT_GT(batches.size(), 1u);
    for (size_t b = 0; b < batches.size(); ++b) {
      if (b + 1 < batches.size()) {
        EXPECT_GE(batches[b]->size() * rowBytes, kBatchBytes);
      }
      EXPECT_LE(batches[b]->size() * rowBytes, kBatchBytes + rowBytes);
    }
  }

  // A single row larger than the byte budget still emits one row per batch.
  const std::string huge(128 << 10, 'h');
  const auto hugeBatch = makeRowVector(
      {makeFlatVector<int64_t>(5, [](auto row) { return row; }),
       makeFlatVector<StringView>(5, [&](auto) { return StringView(huge); })});
  auto options = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  options.cellOptions.enableStringDictionary = false;
  const auto hugeInput = test::roundRobin({hugeBatch}, 1);
  const auto hugeWritten = test::writeShuffle(options, hugeInput, pool());
  const auto hugeBatches = test::readPartition(
      hugeWritten.partitions[0],
      asRowType(hugeBatch->type()),
      nullptr,
      pool(),
      100,
      kBatchBytes);
  test::expectPartitionRows(hugeInput.rowsOf(1)[0], hugeBatches, 0, 100);
  ASSERT_EQ(hugeBatches.size(), 5u);
  for (const auto& out : hugeBatches) {
    EXPECT_EQ(out->size(), 1);
  }
}

TEST_F(CellWriterTest, flatReaderUpdatesTargetRowsAcrossPayloads) {
  constexpr int64_t kBatchBytes = 64 << 10;
  constexpr int32_t kBatchSize = 128;

  // Transition 1: wide payload (1 row of 32 KiB -> batchCap = 2) followed by
  // narrow small payloads (16 B strings) closes the first batch at batchCap
  // without reallocating, then opens the next batch at full kBatchSize.
  const std::string wideStr(32 << 10, 'w');
  const std::string narrowStr(16, 'n');
  auto writeSinglePayload = [&](const RowVectorPtr& batch) {
    auto opts = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
    opts.cellOptions.enableStringDictionary = false;
    return test::writeShuffle(opts, test::roundRobin({batch}, 1), pool())
        .partitions[0];
  };
  const auto wideBatch = makeRowVector(
      {makeFlatVector<int64_t>(1, [](auto) { return int64_t{0}; }),
       makeFlatVector<StringView>(
           1, [&](auto) { return StringView(wideStr); })});
  std::string wideToNarrowBytes = writeSinglePayload(wideBatch);
  ShuffleInput wideToNarrowInput;
  wideToNarrowInput.data.push_back(wideBatch);
  wideToNarrowInput.pids.push_back({0});
  for (int i = 0; i < 20; ++i) {
    auto smallBatch = makeRowVector(
        {makeFlatVector<int64_t>(
             10, [&](auto row) { return int64_t{1 + i * 10 + row}; }),
         makeFlatVector<StringView>(
             10, [&](auto) { return StringView(narrowStr); })});
    wideToNarrowBytes.append(writeSinglePayload(smallBatch));
    wideToNarrowInput.data.push_back(smallBatch);
    wideToNarrowInput.pids.push_back(std::vector<int32_t>(10, 0));
  }
  const auto type = asRowType(wideBatch->type());
  const auto wideToNarrowOut = test::readPartition(
      wideToNarrowBytes, type, nullptr, pool(), kBatchSize, kBatchBytes);
  test::expectPartitionRows(
      wideToNarrowInput.rowsOf(1)[0], wideToNarrowOut, 0, kBatchSize);
  ASSERT_EQ(wideToNarrowOut.size(), 3u);
  EXPECT_EQ(wideToNarrowOut[0]->size(), 2);
  EXPECT_EQ(wideToNarrowOut[1]->size(), kBatchSize);
  EXPECT_EQ(wideToNarrowOut[2]->size(), 201 - 2 - kBatchSize);

  // Variable-length payload whose leading rows are shorter than the payload
  // average stops at the initial batchCap instead of reallocating for a few
  // extra rows to reach byteBudget.
  const std::string shortStr(500, 'a');
  const std::string longStr(1500, 'b');
  const auto varBatch = makeRowVector(
      {makeFlatVector<int64_t>(200, [](auto row) { return row; }),
       makeFlatVector<StringView>(200, [&](auto row) {
         return row < 100 ? StringView(shortStr) : StringView(longStr);
       })});
  const std::string varBytes = writeSinglePayload(varBatch);
  const auto varOut =
      test::readPartition(varBytes, type, nullptr, pool(), 1000, kBatchBytes);
  test::expectPartitionRows(
      test::roundRobin({varBatch}, 1).rowsOf(1)[0], varOut, 0, 1000);
  ASSERT_GT(varOut.size(), 2u);
  // Average row width is 1024 B -> batchCap = 64; batch 0 stops at 64 rows
  // (~33.5 KiB) rather than reallocating to chase 64 KiB.
  EXPECT_EQ(varOut[0]->size(), 64);
  EXPECT_LT(
      varOut[0]->childAt(0)->values()->capacity(),
      2 * static_cast<uint64_t>(64) * sizeof(int64_t));

  // Transition 2: narrow payload (10 rows of 16 B) followed by a large payload
  // of 500 x 1 KiB strings updates payloadRowBytes_ mid-batch so the large
  // payload is split by the remaining byte budget instead of appended whole.
  const std::string midStr(1 << 10, 'm');
  const auto smallFirst = makeRowVector(
      {makeFlatVector<int64_t>(10, [](auto row) { return row; }),
       makeFlatVector<StringView>(
           10, [&](auto) { return StringView(narrowStr); })});
  const auto largeSecond = makeRowVector(
      {makeFlatVector<int64_t>(500, [](auto row) { return 10 + row; }),
       makeFlatVector<StringView>(
           500, [&](auto) { return StringView(midStr); })});
  std::string narrowToWideBytes = writeSinglePayload(smallFirst);
  narrowToWideBytes.append(writeSinglePayload(largeSecond));
  ShuffleInput narrowToWideInput;
  narrowToWideInput.data = {smallFirst, largeSecond};
  narrowToWideInput.pids = {
      std::vector<int32_t>(10, 0), std::vector<int32_t>(500, 0)};
  const auto narrowToWideOut = test::readPartition(
      narrowToWideBytes, type, nullptr, pool(), 1000, kBatchBytes);
  test::expectPartitionRows(
      narrowToWideInput.rowsOf(1)[0], narrowToWideOut, 0, 1000);
  ASSERT_GT(narrowToWideOut.size(), 5u);
  EXPECT_LT(narrowToWideOut[0]->size(), 100);

  // Tight byte budget on a wide table caps initial preallocation so reading
  // succeeds in a small reader memory pool (unlike preallocating 4096 rows).
  constexpr uint32_t kWideCols = 256;
  std::vector<VectorPtr> wideCols;
  wideCols.reserve(kWideCols);
  for (uint32_t c = 0; c < kWideCols; ++c) {
    wideCols.push_back(makeFlatVector<int64_t>(
        4, [c](auto row) { return static_cast<int64_t>(c * 100 + row); }));
  }
  const auto wideTable = makeRowVector(std::move(wideCols));
  auto wideOpts = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  const auto wideInput = test::roundRobin({wideTable}, 1);
  const auto wideWritten = test::writeShuffle(wideOpts, wideInput, pool());
  auto smallRoot =
      memory::memoryManager()->addRootPool("cell_reader_tight_budget", 2 << 20);
  auto smallLeaf = smallRoot->addLeafChild("reader");
  const auto wideOut = test::readPartition(
      wideWritten.partitions[0],
      asRowType(wideTable->type()),
      nullptr,
      smallLeaf.get(),
      4096,
      16 << 10);
  test::expectPartitionRows(wideInput.rowsOf(1)[0], wideOut, 0, 4096);
  EXPECT_LE(smallRoot->peakBytes(), 1 << 20);
}

TEST_F(CellWriterTest, oneFlatBatchSpansDecodeChunks) {
  constexpr vector_size_t kRows = (64 << 10) + 11;
  std::mt19937 rng(47);
  const auto input = test::roundRobin(
      {makeRowVector(
          {makeFlatVector<Timestamp>(
               kRows,
               [](auto row) { return Timestamp(row, row * 1000); },
               nullEvery(3)),
           makeNullableStrings(kRows, rng)})},
      1);
  auto options = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  options.cellOptions.enableStringDictionary = false;
  const auto written = test::writeShuffle(options, input, pool());
  const auto batches = test::readPartition(
      written.partitions[0],
      asRowType(input.data[0]->type()),
      nullptr,
      pool(),
      kRows,
      1 << 30);
  ASSERT_EQ(batches.size(), 1);
  test::expectPartitionRows(input.rowsOf(1)[0], batches, 0, kRows);
}

TEST_F(CellWriterTest, readerStringBlockBoundaries) {
  // Length blocks hold eight non-null values. Reader batches split these
  // blocks, cross payloads, and cross the dictionary prefix into fallback.
  // Null bitmap words must not reset the dense position; several decoded
  // blocks can materialize values into the same bitmap word.
  ShuffleInput input;
  const std::vector<size_t> lengths{0, 1, 7, 8, 12, 13, 63, 64, 257};
  const std::vector<size_t> fallbackLengths{63, 0, 12, 13};
  vector_size_t firstRow = 0;
  for (const vector_size_t numRows : {137, 145, 73}) {
    const auto batch = input.data.size();
    std::vector<std::string> dense(numRows);
    std::vector<std::optional<std::string>> nullable(numRows);
    std::vector<std::optional<std::string>> mixed(numRows);
    std::vector<std::string> inlineStrings(numRows);
    std::vector<std::optional<std::string>> inlineNullable(numRows);
    for (vector_size_t row = 0; row < numRows; ++row) {
      const auto length =
          row == 20 ? (32 << 10) + 1 : lengths[(row / 16) % lengths.size()];
      dense[row].assign(length, 'a' + (row + batch) % 26);
      if (length != 0) {
        dense[row][length / 2] = '\0';
      }
      if (batch != 1 && row % 11 != 0 && (row < 64 || row >= 128)) {
        nullable[row] = dense[row];
      }
      if (row % 7 != 0) {
        if (row < 20) {
          mixed[row] = row % 2 == 0 ? "hit-short" : "dictionary-13";
        } else {
          mixed[row] = std::string(
              fallbackLengths[(row - 20) % fallbackLengths.size()],
              'A' + (row + batch) % 26);
        }
      }
      // Every inline width, with enough repetition to chain dictionaries
      // instead of falling back. Nine-row runs put dictionary boundaries
      // inside the reader's eight-value groups.
      const auto inlineLength = (row / 9) % (StringView::kInlineSize + 1);
      inlineStrings[row].assign(
          inlineLength, 'a' + (inlineLength + batch) % 26);
      if (inlineLength != 0) {
        inlineStrings[row][inlineLength / 2] = '\0';
      }
      if (batch != 1 && row % 5 != 0) {
        inlineNullable[row] = inlineStrings[row];
      }
    }
    input.data.push_back(makeRowVector({
        makeFlatVector<int64_t>(
            numRows, [firstRow](auto row) { return firstRow + row; }),
        makeFlatVector<std::string>(dense),
        makeNullableFlatVector<std::string>(nullable),
        makeNullableFlatVector<std::string>(mixed),
        makeFlatVector<StringView>(
            numRows,
            [](auto row) {
              return StringView(row % 2 == 0 ? "short" : "dictionary-13");
            }),
        makeFlatVector<std::string>(inlineStrings),
        makeNullableFlatVector<std::string>(inlineNullable),
    }));
    input.pids.emplace_back(numRows, 0);
    firstRow += numRows;
  }
  const auto type = asRowType(input.data.front()->type());
  const auto rows = input.rowsOf(1);
  const auto codec = test::lz4Codec();
  for (const bool dictionary : {false, true}) {
    SCOPED_TRACE(dictionary);
    auto options = writerOptions(1);
    options.cellOptions.enableStringDictionary = dictionary;
    options.cellOptions.stringDictionaryProbeRowCount = 0;
    options.cellOptions.partitionSealBytes = 1;
    const auto written = test::writeShuffle(options, input, pool());
    if (dictionary) {
      EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
      EXPECT_GT(written.metrics.dictionaryFallbackRows, 0);
    }
    for (const int32_t batchSize : {1, 7, 8, 9, 15, 17}) {
      SCOPED_TRACE(batchSize);
      // readPartition retains every batch until all payloads have been
      // decoded and the reader destroyed. Long strings must still be owned
      // by their output vectors rather than the reused payload buffers.
      const auto batches = test::readPartition(
          written.partitions[0], type, codec.get(), pool(), batchSize, 1 << 30);
      test::expectPartitionRows(rows[0], batches, 0, batchSize);
      // Inline bytes beyond the value must remain zero, including empty
      // values and null rows: hash/equality consumers read the whole words.
      for (const auto& batch : batches) {
        for (const uint32_t col : {5, 6}) {
          const auto* column =
              batch->childAt(col)->as<FlatVector<StringView>>();
          const auto* values = column->rawValues();
          for (vector_size_t row = 0; row < batch->size(); ++row) {
            ASSERT_TRUE(values[row].isInline());
            const auto canonical = column->isNullAt(row)
                ? StringView()
                : StringView(values[row].data(), values[row].size());
            EXPECT_EQ(
                ::memcmp(values + row, &canonical, sizeof(StringView)), 0);
          }
        }
      }
      for (size_t i = 0; i + 1 < batches.size(); ++i) {
        EXPECT_EQ(batches[i]->size(), batchSize);
      }
    }
    // Each input batch wrote its own payload.
    const auto counts = test::payloadRowCounts(
        written.partitions[0], type, codec.get(), pool());
    ASSERT_EQ(counts.size(), input.data.size());
    for (size_t i = 0; i < counts.size(); ++i) {
      EXPECT_EQ(counts[i], input.data[i]->size());
    }
    // A small positive byte budget splits individual payloads as well.
    const auto splitBatches = test::readPartition(
        written.partitions[0], type, codec.get(), pool(), 256, 128);
    test::expectPartitionRows(rows[0], splitBatches, 0, 256);
    EXPECT_GT(splitBatches.size(), input.data.size());
  }
}

TEST_F(CellWriterTest, readerCountsWhatItReads) {
  // The reader counts the rows it returned and the payloads and streams it
  // read. Reading the streams is a share of its decode time of its own,
  // apart from decompression. Each of three windows is a payload of every
  // partition; a partition's bytes read twice, as from two map tasks, are
  // twice its payloads and rows.
  constexpr int32_t kPartitions = 2;
  constexpr vector_size_t kRows = 3000;
  const auto data = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row * 7919; }),
       makeFlatVector<std::string>(
           kRows, [](auto row) { return fmt::format("value {}", row % 97); })});
  auto options = writerOptions(kPartitions);
  options.cellOptions.partitionSealBytes = 1;
  const auto input =
      sliceBatches(data, roundRobinPids(kRows, kPartitions), kRows / 3);
  const auto written = test::writeShuffle(options, input, pool());
  const auto rows = input.rowsOf(kPartitions);
  const auto type = asRowType(data->type());
  const auto codec = test::lz4Codec();
  for (int32_t pid = 0; pid < kPartitions; ++pid) {
    SCOPED_TRACE(fmt::format("partition {}", pid));
    const auto& bytes = written.partitions[pid];
    const auto reader = test::makeReader(
        std::vector<std::string>{bytes, bytes},
        type,
        codec.get(),
        pool(),
        1000,
        1 << 20);
    uint64_t numRows = 0;
    while (auto batch = reader->next()) {
      numRows += batch->size();
    }
    EXPECT_EQ(numRows, 2 * rows[pid].size());
    EXPECT_EQ(reader->rowsRead(), numRows);
    EXPECT_EQ(reader->payloadsRead(), uint64_t{6});
    EXPECT_EQ(reader->streamsRead(), uint64_t{2});
    EXPECT_LE(
        reader->readTimeNs() + reader->decompressTimeNs(),
        reader->decodeTimeNs());
  }
}

TEST_F(CellWriterTest, severalWritersShareAPartition) {
  // Map tasks write a partition each in their own way - one with string
  // dictionaries, one without, one with nulls besides - and its reader
  // takes their bytes as a stream each: the rows come back writer by
  // writer, in order. A flat schema, and a nested one whose strings at the
  // rows' positions take dictionaries as a flat column's do.
  constexpr int32_t kPartitions = 3;
  constexpr vector_size_t kRows = 2048;
  constexpr int kWriters = 3;
  const char* const kWords[] = {"red", "green", "blue", "cyan"};
  for (const bool nested : {false, true}) {
    SCOPED_TRACE(nested ? "nested" : "flat");
    std::vector<ShuffleInput> inputs;
    for (int writer = 0; writer < kWriters; ++writer) {
      const auto nulls = [&](int every) -> std::function<bool(vector_size_t)> {
        if (writer != 2) {
          return nullptr;
        }
        return nullEvery(every);
      };
      const auto words = [&](int shift) {
        return makeFlatVector<StringView>(
            kRows,
            [&, shift](auto row) {
              return StringView(kWords[(row + shift + writer) % 4]);
            },
            nulls(3));
      };
      std::vector<std::string> names{"s", "v"};
      std::vector<VectorPtr> columns{
          words(0),
          makeFlatVector<int64_t>(
              kRows, [&](auto row) { return writer * kRows + row; }, nulls(4))};
      if (nested) {
        names.insert(names.end(), {"a", "r"});
        columns.push_back(makeArrayVector<int64_t>(
            kRows,
            [](auto row) { return row % 3; },
            [&](auto idx) { return writer + idx; },
            nulls(5)));
        columns.push_back(makeRowVector(
            {"x", "t"},
            {makeFlatVector<int32_t>(kRows, [](auto row) { return row; }),
             words(1)},
            nulls(7)));
      }
      inputs.push_back(
          test::roundRobin({makeRowVector(names, columns)}, kPartitions));
    }
    std::vector<test::WrittenShuffle> written;
    for (int writer = 0; writer < kWriters; ++writer) {
      auto options = writerOptions(kPartitions);
      options.cellOptions.enableStringDictionary = writer != 1;
      written.push_back(test::writeShuffle(options, inputs[writer], pool()));
      EXPECT_EQ(written.back().metrics.dictionaryMatchedRows > 0, writer != 1);
    }
    const auto type = asRowType(inputs[0].data[0]->type());
    const auto codec = test::lz4Codec();
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      std::vector<test::RowRef> expected;
      std::vector<std::string> streams;
      for (int writer = 0; writer < kWriters; ++writer) {
        const auto rows = inputs[writer].rowsOf(kPartitions)[pid];
        expected.insert(expected.end(), rows.begin(), rows.end());
        streams.push_back(written[writer].partitions[pid]);
      }
      for (const auto& shape : test::kReadShapes) {
        SCOPED_TRACE(shape.batchSize);
        test::expectPartitionRows(
            expected,
            test::readPartition(
                streams,
                type,
                codec.get(),
                pool(),
                shape.batchSize,
                shape.batchByteSize),
            pid,
            shape.batchSize);
      }
    }
  }
}

TEST_F(CellWriterTest, writerFailsCleanlyWhenThePoolRunsOut) {
  // Under a pool too small for it, a writer either fits - spilling, or
  // pushing windows to an RSS client - and its rows read back, or fails
  // with an error: at its first chunk, or with chunks held, inside a batch
  // larger than the pool. Destroyed, it gives every byte back either way:
  // nothing kept, nothing freed twice. Locally and on an RSS client.
  constexpr int32_t kPartitions = 16;
  constexpr vector_size_t kRows = 4096;
  std::mt19937 rng(59);
  const std::string text(2000, 'p');
  ShuffleInput input;
  for (int batch = 0; batch < 2; ++batch) {
    input.data.push_back(makeRowVector(
        {"v", "s"},
        {makeFlatVector<int64_t>(
             kRows,
             [&](auto) { return static_cast<int64_t>(rng()); },
             nullEvery(5)),
         makeFlatVector<StringView>(
             kRows, [&](auto) { return StringView(text); }, nullEvery(7))}));
    input.pids.push_back(roundRobinPids(kRows, kPartitions));
  }
  for (const bool nonTemporalStores : {false, true}) {
    SCOPED_TRACE(fmt::format("nonTemporalStores={}", nonTemporalStores));
    int failures = 0;
    int fits = 0;
    for (const bool rss : {false, true}) {
      for (const int64_t cap : {4 << 20, 8 << 20, 12 << 20}) {
        SCOPED_TRACE(
            fmt::format("{} cap {} MiB", rss ? "rss" : "local", cap >> 20));
        auto root = memory::memoryManager()->addRootPool(
            fmt::format("cellWriterCap{}{}", rss, cap), cap);
        auto leaf = root->addLeafChild("writer");
        auto options = writerOptions(kPartitions, rss);
        options.cellOptions.enableNonTemporalStores = nonTemporalStores;
        options.cellOptions.enableStringDictionary = false;
        std::optional<test::WrittenShuffle> written;
        {
          CellShuffleWriter writer(
              options, leaf.get(), arrow::default_memory_pool());
          try {
            written = test::writeShuffle(writer, options, input, pool());
          } catch (const BoltException&) {
          }
        }
        EXPECT_EQ(leaf->usedBytes(), 0);
        EXPECT_EQ(root->usedBytes(), 0);
        if (written.has_value()) {
          ++fits;
          test::expectReadsBack(
              input, *written, arrow::Compression::LZ4_FRAME, pool());
        } else {
          ++failures;
        }
      }
    }
    EXPECT_GT(failures, 0);
    EXPECT_GT(fits, 0);
  }
}

TEST_F(CellWriterTest, reclaimCompactsAndKeepsAppending) {
  // A reclaim asking for a quarter of the writer's memory spills the
  // largest partitions, whose cells lie in every chunk, and moves the
  // others' out of the emptiest chunks to give those back - writing far
  // less than the window. The partitions whose cells moved keep taking
  // rows, and a reclaim of three quarters of the memory then moves cells
  // again. Each frees what it asks for, and every row reads back.
  constexpr int32_t kPartitions = 8;
  constexpr vector_size_t kRows = 4096;
  std::mt19937 rng(61);
  ShuffleInput input;
  for (int batch = 0; batch < 14; ++batch) {
    std::vector<std::string> strings(kRows);
    for (auto& value : strings) {
      value.assign(1000, ' ');
      for (auto& c : value) {
        c = static_cast<char>('a' + rng() % 26);
      }
    }
    input.data.push_back(makeRowVector(
        {"v", "s"},
        {makeFlatVector<int64_t>(
             kRows, [&](auto) { return static_cast<int64_t>(rng()); }),
         makeFlatVector<std::string>(
             kRows, [&](auto row) { return strings[row]; })}));
    auto& pids = input.pids.emplace_back(kRows);
    for (auto& pid : pids) {
      pid = static_cast<int32_t>(rng() % kPartitions);
    }
  }
  // The writer's pool shows its memory alone.
  auto root = memory::memoryManager()->addRootPool("cellReclaimCompacts");
  auto leaf = root->addLeafChild("writer");
  auto options =
      writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
  // No run floor: the cells stay below it, where a reclaim writes no run.
  options.cellOptions.reclaimRunFloorBytes = 0;
  CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
  const auto reclaim = [&](int64_t size) {
    int64_t freed = 0;
    ASSERT_TRUE(writer.reclaimFixedSize(size, &freed).ok());
    EXPECT_GE(freed, size);
  };
  const auto written = test::writeShuffle(
      writer, options, input, pool(), nullptr, [&](size_t batch) {
        if (batch == 7) {
          const int64_t held = leaf->usedBytes();
          ASSERT_EQ(writer.metrics().totalBytesEvicted, 0);
          reclaim(held / 4);
          EXPECT_LT(writer.metrics().totalBytesEvicted, held / 2);
        } else if (batch == 11) {
          reclaim(leaf->usedBytes() * 3 / 4);
        }
      });
  test::expectReadsBack(
      input, written, arrow::Compression::UNCOMPRESSED, pool());
}

TEST_F(CellWriterTest, reclaimBelowTheRunFloorWritesNoRun) {
  // Some 10 MB in cells - three chunks and more - under a 128 MiB pool,
  // whose run floor is 16 MiB: a reclaim of a given size writes no run,
  // returning only what it frees without one. A reclaim that asks for
  // everything still writes whatever the cells hold. Every row reads back.
  constexpr int32_t kPartitions = 8;
  std::mt19937 rng(101);
  const auto input = spreadInput(kPartitions, 14, 4096, rng);
  auto root =
      memory::memoryManager()->addRootPool("cellBelowRunFloor", 128 << 20);
  auto leaf = root->addLeafChild("writer");
  const auto options =
      writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
  CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
  const auto written = test::writeShuffle(
      writer, options, input, pool(), nullptr, [&](size_t batch) {
        if (batch != 11) {
          return;
        }
        int64_t freed = 0;
        ASSERT_TRUE(writer.reclaimFixedSize(1 << 20, &freed).ok());
        EXPECT_EQ(writer.metrics().totalBytesEvicted, 0);
        ASSERT_TRUE(writer.reclaimFixedSize(0, &freed).ok());
        EXPECT_GT(freed, 0);
        EXPECT_GT(writer.metrics().totalBytesEvicted, 0);
      });
  test::expectReadsBack(
      input, written, arrow::Compression::UNCOMPRESSED, pool());
  EXPECT_EQ(written.metrics.totalSpillFiles, 1);
}

TEST_F(CellWriterTest, runFloorFollowsReclaimRunFloorBytes) {
  // The rows of reclaimBelowTheRunFloorWritesNoRun, some 10 MB in cells
  // when a reclaim of 1 MiB comes. Without a pool cap the run floor is
  // reclaimRunFloorBytes itself: at the default, 64 MiB, the reclaim writes
  // no run, while 4 MiB, or 0 (off), lets it write one. Under a 32 MiB
  // pool the floor is at most an eighth of it, 4 MiB, so 1 GiB lets the
  // reclaim write a run too. Every row reads back. A negative floor fails
  // the first batch.
  constexpr int32_t kPartitions = 8;
  std::mt19937 rng(101);
  const auto input = spreadInput(kPartitions, 14, 4096, rng);
  struct Floor {
    int64_t optionBytes;
    int64_t poolCap;
    bool runs;
  };
  const std::vector<Floor> floors{
      {int64_t{64} << 20, memory::kMaxMemory, false},
      {int64_t{4} << 20, memory::kMaxMemory, true},
      {0, memory::kMaxMemory, true},
      {int64_t{1} << 30, int64_t{32} << 20, true}};
  for (size_t i = 0; i < floors.size(); ++i) {
    const auto& floor = floors[i];
    SCOPED_TRACE(fmt::format(
        "reclaimRunFloorBytes {}, pool cap {}",
        floor.optionBytes,
        floor.poolCap));
    auto root = memory::memoryManager()->addRootPool(
        fmt::format("cellRunFloorOption{}", i), floor.poolCap);
    auto leaf = root->addLeafChild("writer");
    auto options =
        writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
    options.cellOptions.reclaimRunFloorBytes = floor.optionBytes;
    CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
    const auto written = test::writeShuffle(
        writer, options, input, pool(), nullptr, [&](size_t batch) {
          if (batch != 11) {
            return;
          }
          ASSERT_EQ(writer.metrics().totalBytesEvicted, 0);
          int64_t freed = 0;
          ASSERT_TRUE(writer.reclaimFixedSize(1 << 20, &freed).ok());
          EXPECT_EQ(writer.metrics().totalBytesEvicted > 0, floor.runs);
        });
    test::expectReadsBack(
        input, written, arrow::Compression::UNCOMPRESSED, pool());
  }

  auto options = writerOptions(kPartitions);
  options.cellOptions.reclaimRunFloorBytes = -1;
  CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
  BOLT_ASSERT_USER_THROW(
      writer.split(test::withPid(input.pids[0], input.data[0], pool()), 0),
      "reclaimRunFloorBytes must not be negative");
}

TEST_F(CellWriterTest, smallReclaimsWaitForTheRunFloor) {
  // Under memory pressure the arbitrator may take a little from the writer
  // after every batch. A run must carry real data: a reclaim of a given
  // size writes none while the cells hold less than the run floor -
  // min(reclaimRunFloorBytes, memory limit / 8), 16 MiB under a 128 MiB
  // pool. With a reclaim of 1 MiB after each batch of some 0.85 MB, nothing
  // reaches the disk before the rows written pass the floor, and a run
  // comes as soon as they have. Every row reads back.
  constexpr int32_t kPartitions = 8;
  constexpr int64_t kLimit = 128 << 20;
  constexpr int64_t kRunFloor = kLimit / 8;
  std::mt19937 rng(89);
  const auto input = spreadInput(kPartitions, 32, 4096, rng);
  auto root = memory::memoryManager()->addRootPool("cellSmallReclaims", kLimit);
  auto leaf = root->addLeafChild("writer");
  const auto options =
      writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
  CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
  // The value bytes of the rows written so far - their bigints and string
  // bytes, a little less than the cells hold - and those at the first run.
  int64_t valueBytes = 0;
  int64_t firstRunValueBytes = 0;
  const auto written = test::writeShuffle(
      writer, options, input, pool(), nullptr, [&](size_t batch) {
        const auto* strings =
            input.data[batch]->childAt(1)->asFlatVector<StringView>();
        for (vector_size_t row = 0; row < strings->size(); ++row) {
          valueBytes += sizeof(int64_t) + strings->valueAt(row).size();
        }
        int64_t freed = 0;
        ASSERT_TRUE(writer.reclaimFixedSize(1 << 20, &freed).ok());
        if (firstRunValueBytes == 0 && writer.metrics().totalBytesEvicted > 0) {
          firstRunValueBytes = valueBytes;
        }
      });
  test::expectReadsBack(
      input, written, arrow::Compression::UNCOMPRESSED, pool());
  // Not before the floor, and within two batches past it.
  EXPECT_GE(firstRunValueBytes, kRunFloor * 9 / 10);
  EXPECT_LT(firstRunValueBytes, kRunFloor + (2 << 20));
}

TEST_F(CellWriterTest, smallReclaimLeavesMostCellsResident) {
  // Memory goes back to the pool only in whole 4 MiB chunks. Some 33 MB in
  // the cells of 256 partitions, each far below a chunk, past the run floor
  // - 16 MiB under a 128 MiB pool - and a reclaim of 256 KiB. A run of just
  // that would leave the cells it frees scattered over every chunk, too few
  // for compaction to empty one, and the reclaim would fall through to
  // writing every partition. It writes at least two chunks' worth instead,
  // so compaction empties a chunk: the reclaim frees what it asks for, and
  // most of the cells stay resident. Every row reads back.
  constexpr int32_t kPartitions = 256;
  constexpr int64_t kRequest = 256 << 10;
  std::mt19937 rng(107);
  auto input = spreadInput(kPartitions, 36, 4096, rng);
  // Raw numeric streams also keep appending after their cells are spilled or
  // moved. Use all four full-line NT types, including values wider than 64
  // bits.
  for (size_t batch = 0; batch < input.data.size(); ++batch) {
    auto& data = input.data[batch];
    data = makeRowVector(
        {"v", "s", "f", "d", "h", "t"},
        {data->childAt(0),
         data->childAt(1),
         makeFlatVector<float>(
             data->size(),
             [batch](auto row) { return (batch * 4096 + row) / 32.0f; }),
         makeFlatVector<double>(
             data->size(),
             [batch](auto row) { return (batch * 4096 + row) / 16.0; }),
         makeFlatVector<int128_t>(
             data->size(),
             [batch](auto row) {
               return (static_cast<int128_t>(batch + 1) << 80) + row;
             }),
         makeFlatVector<int8_t>(data->size(), [batch](auto row) {
           return static_cast<int8_t>(
               static_cast<int32_t>((batch * 17 + row) % 256) - 128);
         })});
  }
  for (const bool nonTemporalStores : {false, true}) {
    SCOPED_TRACE(fmt::format("nonTemporalStores={}", nonTemporalStores));
    auto root = memory::memoryManager()->addRootPool(
        fmt::format("cellSmallReclaimRun{}", nonTemporalStores), 128 << 20);
    auto leaf = root->addLeafChild("writer");
    auto options =
        writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
    options.cellOptions.enableNonTemporalStores = nonTemporalStores;
    CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
    const auto written = test::writeShuffle(
        writer, options, input, pool(), nullptr, [&](size_t batch) {
          if (batch != 33) {
            return;
          }
          ASSERT_EQ(writer.metrics().totalBytesEvicted, 0);
          const int64_t held = leaf->usedBytes();
          int64_t freed = 0;
          ASSERT_TRUE(writer.reclaimFixedSize(kRequest, &freed).ok());
          EXPECT_GE(freed, kRequest);
          EXPECT_GT(writer.metrics().totalBytesEvicted, 0);
          EXPECT_LT(writer.metrics().totalBytesEvicted, held / 2);
        });
    test::expectReadsBack(
        input, written, arrow::Compression::UNCOMPRESSED, pool());
  }
}

TEST_F(CellWriterTest, celebornReclaimPushesTheWindowBetweenBatches) {
  // Between batches the window is whole: a reclaim pushes it at once and
  // returns its chunks.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(43);
  ShuffleInput input;
  for (int batch = 0; batch < 6; ++batch) {
    input.data.push_back(makeCompressibleBatch(
        4096, kPartitions, rng, input.pids.emplace_back()));
  }
  const auto options = writerOptions(kPartitions, true);
  const auto& client = test::rssClient(options);
  CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
  int64_t freed = 0;
  const auto written = test::writeShuffle(
      writer, options, input, pool(), nullptr, [&](size_t batch) {
        if (batch != 2) {
          return;
        }
        EXPECT_EQ(client.numPushes, 0);
        ASSERT_TRUE(writer.reclaimFixedSize(1LL << 30, &freed).ok());
        EXPECT_EQ(client.numPushes, kPartitions);
      });
  test::expectReadsBack(input, written, arrow::Compression::LZ4_FRAME, pool());
  EXPECT_GE(freed, 8 << 20);
  EXPECT_EQ(written.metrics.spillCount, 1);
  EXPECT_EQ(client.numPushes, 2 * kPartitions);
}

TEST_F(CellWriterTest, celebornEmptyMapperStillEndsTheAttempt) {
  const auto options = writerOptions(3, true);
  CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
  ASSERT_TRUE(writer.stop().ok());
  const auto& client = test::rssClient(options);
  EXPECT_EQ(client.stops, 1);
  EXPECT_EQ(client.numPushes, 0);
  EXPECT_EQ(writer.metrics().partitionLengths, std::vector<int64_t>(3, 0));
  EXPECT_EQ(writer.metrics().useCellShuffle, 1);
  EXPECT_FALSE(std::filesystem::exists(dataFile_));
}

TEST_F(CellWriterTest, failedPartitioningDoesNotDeferReclaim) {
  constexpr int32_t kPartitions = 2;
  std::mt19937 rng(43);
  ShuffleInput input;
  input.data.push_back(
      makeCompressibleBatch(4096, kPartitions, rng, input.pids.emplace_back()));
  auto options = writerOptions(kPartitions, true);
  options.shuffleCheckRatio = 1.0;
  options.shuffleCheckMaxColumns = 1;
  const auto& client = test::rssClient(options);
  CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
  const auto written =
      test::writeShuffle(writer, options, input, pool(), nullptr, [&](size_t) {
        auto children = input.data[0]->children();
        children.insert(
            children.begin(),
            makeFlatVector<int64_t>(
                input.data[0]->size(), [](auto) { return int64_t{0}; }));
        const auto invalid = makeRowVector(children);
        BOLT_ASSERT_THROW(
            (void)writer.split(invalid, 0), "pid column must be INTEGER");
        EXPECT_EQ(client.numPushes, 0);
        int64_t freed = 0;
        ASSERT_TRUE(writer.reclaimFixedSize(1LL << 30, &freed).ok());
        EXPECT_EQ(client.numPushes, kPartitions);
        EXPECT_GT(freed, 0);
      });
  test::expectReadsBack(input, written, arrow::Compression::LZ4_FRAME, pool());
}

TEST_F(CellWriterTest, compositeBlockKeepsWireHeader) {
  const auto data = makeRowVector(
      {"v", "s"},
      {makeFlatVector<int64_t>({17, -23}),
       makeFlatVector<std::string>({"first", "second"})});
  const ShuffleInput input{{data}, {{0, 0}}};
  const auto composite = test::makeComposite(input.pids[0], data, pool());
  const auto rawBytes = static_cast<uint64_t>(composite->totalRowSize());
  for (const bool rss : {false, true}) {
    SCOPED_TRACE(rss ? "rss" : "local");
    const auto written = test::writeShuffle(
        writerOptions(1, rss, arrow::Compression::UNCOMPRESSED),
        input,
        pool(),
        [&](size_t) { return composite; });
    const auto& bytes = written.partitions[0];
    ASSERT_EQ(bytes.size(), 22 + rawBytes);
    EXPECT_EQ(
        static_cast<uint8_t>(bytes[0]),
        static_cast<uint8_t>(ShuffleBlockKind::kCompositeRows));
    EXPECT_EQ(memory::loadUnaligned<uint32_t>(bytes.data() + 1), 2);
    EXPECT_EQ(memory::loadUnaligned<uint64_t>(bytes.data() + 5), rawBytes);
    EXPECT_EQ(memory::loadUnaligned<uint64_t>(bytes.data() + 13), rawBytes);
    EXPECT_EQ(
        static_cast<RunLayout>(bytes[21]), RunLayout::kCombinedUncompressed);
    EXPECT_EQ(bytes.substr(22), std::string(composite->rowAt(0), rawBytes));
  }
}

TEST_F(CellWriterTest, compositeAndOrdinaryBatchesShareTheShuffle) {
  // Aggregation-state rows and ordinary rows alternate: every switch writes
  // the other side out first, and the reader hands back CompositeRowVectors
  // and ordinary batches, each with its rows intact and in order. The raw
  // lengths count both kinds.
  constexpr int32_t kPartitions = 3;
  const std::vector<bool> composite = {
      true, true, false, true, false, false, true};
  ShuffleInput input;
  int64_t base = 0;
  for (size_t batch = 0; batch < composite.size(); ++batch) {
    constexpr int n = 2500;
    auto& pids = input.pids.emplace_back(n);
    for (int i = 0; i < n; ++i) {
      pids[i] = (base + i * 7) % kPartitions;
    }
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>(n, [&](auto row) { return base + row; }),
         makeFlatVector<std::string>(n, [&](auto row) {
           return std::string((base + row) % 37, 'a' + row % 26);
         })}));
    base += n;
  }
  const auto rowType = asRowType(input.data[0]->type());
  // Per kind, ordinary first, and partition: the rows in order.
  std::vector<std::vector<test::RowRef>> expected[2];
  for (auto& rows : expected) {
    rows.resize(kPartitions);
  }
  for (size_t batch = 0; batch < composite.size(); ++batch) {
    for (vector_size_t row = 0; row < input.data[batch]->size(); ++row) {
      expected[composite[batch]][input.pids[batch][row]].emplace_back(
          input.data[batch].get(), row);
    }
  }
  const auto batchOf = [&](size_t batch) -> RowVectorPtr {
    if (composite[batch]) {
      return test::makeComposite(input.pids[batch], input.data[batch], pool());
    }
    return test::withPid(input.pids[batch], input.data[batch], pool());
  };
  for (const bool rss : {false, true}) {
    std::vector<int64_t> expectedRawLengths;
    for (const auto compression :
         {arrow::Compression::LZ4_FRAME, arrow::Compression::UNCOMPRESSED}) {
      SCOPED_TRACE((test::ShuffleOutput{rss, compression}.toString()));
      const auto written = test::writeShuffle(
          writerOptions(kPartitions, rss, compression), input, pool(), batchOf);
      const auto& metrics = written.metrics;
      EXPECT_EQ(metrics.useCellShuffle, 1);
      EXPECT_GE(metrics.spillCount, 1) << "an ordinary window was sealed";
      EXPECT_GT(metrics.convertTime, 0);
      // Every row and batch counts, composite or ordinary.
      EXPECT_EQ(metrics.totalInputRowNumber, base);
      EXPECT_EQ(
          metrics.totalInputBatches, static_cast<int64_t>(composite.size()));
      if (expectedRawLengths.empty()) {
        expectedRawLengths = metrics.rawPartitionLengths;
      } else {
        EXPECT_EQ(metrics.rawPartitionLengths, expectedRawLengths);
      }
      const auto codec = test::codecOf(compression);
      for (int32_t pid = 0; pid < kPartitions; ++pid) {
        const auto reader = test::makeReader(
            test::partitionStreams(written, pid),
            rowType,
            codec.get(),
            pool(),
            1000,
            1 << 20);
        std::vector<RowVectorPtr> batches[2];
        while (auto batch = reader->next()) {
          if (RowVector::isComposite(batch)) {
            EXPECT_LE(batch->size(), 1000);
            batches[1].push_back(test::compositeRows(rowType, batch, pool()));
          } else {
            batches[0].push_back(std::move(batch));
          }
        }
        test::expectPartitionRows(expected[0][pid], batches[0], pid, 1000);
        SCOPED_TRACE("composite rows");
        test::expectPartitionRows(expected[1][pid], batches[1], pid, 1000);
      }
    }
  }
}

TEST_F(CellWriterTest, compositeRowsNeedHashOrRange) {
  // Single and round-robin batches carry no pid column, and V1 refuses
  // composite rows there as well: the Cell writer fails such a batch with
  // the reason, after ordinary rows as before any.
  const auto data = makeRowVector(
      {"k"}, {makeFlatVector<int64_t>(16, [](auto row) { return row; })});
  for (const auto partitioning :
       {Partitioning::kSingle, Partitioning::kRoundRobin}) {
    for (const bool ordinaryFirst : {false, true}) {
      SCOPED_TRACE(fmt::format(
          "partitioning={} ordinaryFirst={}",
          static_cast<int>(partitioning),
          ordinaryFirst));
      auto options =
          writerOptions(partitioning == Partitioning::kSingle ? 1 : 2);
      options.partitioning = partitioning;
      CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
      if (ordinaryFirst) {
        ASSERT_TRUE(writer.split(data, 0).ok());
      }
      BOLT_ASSERT_THROW(
          (void)writer.split(
              test::makeComposite(std::vector<int32_t>(16, 0), data, pool()),
              0),
          "composite rows only under hash or range partitioning");
    }
  }
}

TEST_F(CellWriterTest, compositeReclaimWritesTheBufferedRows) {
  // While composite rows are held, a reclaim writes them out as blocks and
  // gives their memory back; only-composite output still reaches the data
  // file (local) or the pushes (Celeborn), and the attempt ends once.
  constexpr int32_t kPartitions = 2;
  const auto data = makeRowVector(
      {"k", "s"},
      {makeFlatVector<int64_t>(4000, [](auto row) { return row; }),
       makeFlatVector<std::string>(
           4000, [](auto row) { return std::string(500 + row % 1000, 'z'); })});
  const auto pids = roundRobinPids(data->size(), kPartitions);
  for (const bool rss : {false, true}) {
    SCOPED_TRACE(rss ? "rss" : "local");
    const auto options = writerOptions(kPartitions, rss);
    CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
    ASSERT_TRUE(writer.split(test::makeComposite(pids, data, pool()), 0).ok());
    if (rss) {
      EXPECT_EQ(test::rssClient(options).numPushes, 0);
    }
    int64_t freed = 0;
    ASSERT_TRUE(writer.reclaimFixedSize(1LL << 30, &freed).ok());
    EXPECT_GT(freed, 0);
    if (rss) {
      EXPECT_EQ(test::rssClient(options).numPushes, kPartitions);
    }
    ASSERT_TRUE(writer.split(test::makeComposite(pids, data, pool()), 0).ok());
    ASSERT_TRUE(writer.stop().ok());
    const auto& metrics = writer.metrics();
    // Spark reports these as the stage's records written, which AQE reads
    // as the shuffle's row count: zero would make it an empty relation.
    EXPECT_EQ(metrics.totalInputRowNumber, 2 * data->size());
    EXPECT_EQ(metrics.totalInputBatches, 2);
    EXPECT_GT(metrics.totalBytesWritten, 0);
    EXPECT_GT(metrics.totalBytesEvicted, 0);
    EXPECT_GT(metrics.dataSize, 2 * data->size() * 4);
    int64_t lengthSum = 0;
    for (const auto length : metrics.partitionLengths) {
      lengthSum += length;
    }
    EXPECT_EQ(lengthSum, metrics.totalBytesWritten);
    if (rss) {
      EXPECT_EQ(test::rssClient(options).stops, 1);
      EXPECT_EQ(test::rssClient(options).numPushes, 2 * kPartitions);
    } else {
      EXPECT_EQ(
          static_cast<int64_t>(std::filesystem::file_size(dataFile_)),
          metrics.totalBytesWritten);
    }
  }
}

TEST_F(CellWriterTest, sealsWaitInSpillMemoryWithMemoryToSpare) {
  // A skewed shuffle whose hot partition seals its payload over and over:
  // flat, nested, and with composite rows between the ordinary ones. With
  // memory to spare the seals and the composite blocks wait in spill memory
  // for the merge, and nothing reaches the disk. With spill memory off all
  // of it does, and with 64 KiB of it, which keeps only the newest 64 KiB
  // and writes its oldest block out again and again, all but those. The
  // data file is the same byte for byte, and every row reads back.
  constexpr int32_t kPartitions = 5;
  constexpr int64_t kTinyBytes = 64 << 10;
  std::mt19937 rng(67);
  for (const std::string kind : {"flat", "nested", "composite"}) {
    SCOPED_TRACE(kind);
    const auto input =
        skewedInput(kPartitions, 10, 2048, 70, 60, kind == "nested", rng);
    std::vector<bool> composite(input.data.size(), false);
    if (kind == "composite") {
      composite[3] = composite[4] = composite[7] = true;
    }
    const auto batchOf = [&](size_t batch) -> RowVectorPtr {
      return composite[batch]
          ? test::makeComposite(input.pids[batch], input.data[batch], pool())
          : test::withPid(input.pids[batch], input.data[batch], pool());
    };
    std::vector<test::WrittenShuffle> written;
    for (const int64_t spillMemory : {int64_t{-1}, kTinyBytes, int64_t{0}}) {
      auto options = writerOptions(kPartitions);
      options.cellOptions.partitionSealBytes = 32 << 10;
      options.cellOptions.spillMemoryBytes = spillMemory;
      written.push_back(test::writeShuffle(options, input, pool(), batchOf));
      EXPECT_GT(written.back().metrics.spillCount, 5);
    }
    const auto evicted = [&](size_t i) {
      return written[i].metrics.totalBytesEvicted;
    };
    EXPECT_EQ(evicted(0), 0);
    EXPECT_GT(evicted(2), 4 * kTinyBytes);
    EXPECT_LE(evicted(1), evicted(2));
    EXPECT_GE(evicted(1), evicted(2) - kTinyBytes);
    EXPECT_EQ(written[0].partitions, written[2].partitions);
    EXPECT_EQ(written[1].partitions, written[2].partitions);
    expectMixedReadsBack(input, composite, written[0]);
  }
}

TEST_F(CellWriterTest, reclaimWritesSpillMemoryOutFirst) {
  // Seals with memory to spare wait in spill memory. A reclaim takes the
  // idle chunks first, then the oldest spill memory, as much as it still
  // needs: asked for a byte twice - the first may take only idle chunks -
  // it has written out a block or two of it, 4 MiB each, and the pool's
  // usage drops by what it freed, at least what reached the disk. Asked for
  // more than the idle chunks and the spill memory hold, it writes the rest
  // out and spills partitions too. Every row reads back.
  constexpr int32_t kPartitions = 6;
  std::mt19937 rng(71);
  const auto input = skewedInput(kPartitions, 12, 4096, 50, 600, false, rng);
  // The writer's pool shows its memory alone.
  auto root = memory::memoryManager()->addRootPool("cellReclaimSpillMemory");
  auto leaf = root->addLeafChild("writer");
  auto options = writerOptions(kPartitions);
  options.cellOptions.partitionSealBytes = 2 << 20;
  // No run floor: the cells stay below it, where a reclaim writes no run.
  options.cellOptions.reclaimRunFloorBytes = 0;
  CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
  const auto reclaim = [&](int64_t size) {
    int64_t freed = 0;
    EXPECT_TRUE(writer.reclaimFixedSize(size, &freed).ok());
    EXPECT_GE(freed, size);
    return freed;
  };
  const auto written = test::writeShuffle(
      writer, options, input, pool(), nullptr, [&](size_t batch) {
        if (batch != 9) {
          return;
        }
        ASSERT_EQ(writer.metrics().totalBytesEvicted, 0);
        const int64_t used = leaf->usedBytes();
        int64_t freed = reclaim(1);
        freed += reclaim(1);
        const int64_t evicted = writer.metrics().totalBytesEvicted;
        EXPECT_GT(evicted, 0);
        EXPECT_LE(evicted, int64_t{8} << 20);
        EXPECT_GE(freed, evicted);
        EXPECT_EQ(used - leaf->usedBytes(), freed);
        reclaim(leaf->usedBytes() * 3 / 4);
        EXPECT_GT(writer.metrics().totalBytesEvicted, evicted);
      });
  test::expectReadsBack(input, written, arrow::Compression::LZ4_FRAME, pool());
}

TEST_F(CellWriterTest, chunkGrowthWritesSpillMemoryOutFirst) {
  // A hot partition seals into spill memory while the others keep growing,
  // so the cells take chunk after chunk. A memory threshold at the peak of
  // a writer without spill memory counts the spill memory too: it trips at
  // a growth, and writing the oldest spill memory out, as much as passes
  // the threshold, makes the room. No cell spills, and the data file is
  // that writer's, byte for byte. In a root pool that another consumer, as
  // a task's other operators do, leaves too small for the cells and the
  // spill memory together, the reservations fail instead, and every row
  // still reads back.
  constexpr int32_t kPartitions = 64;
  std::mt19937 rng(73);
  const auto input = skewedInput(kPartitions, 30, 4096, 50, 400, false, rng);
  auto options = writerOptions(kPartitions);
  options.cellOptions.partitionSealBytes = 1 << 20;
  test::WrittenShuffle reference;
  int64_t peak = 0;
  {
    auto root = memory::memoryManager()->addRootPool("cellGrowthReference");
    auto leaf = root->addLeafChild("writer");
    options.cellOptions.spillMemoryBytes = 0;
    CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
    reference = test::writeShuffle(writer, options, input, pool());
    peak = leaf->peakBytes();
  }
  options.cellOptions.spillMemoryBytes = -1;
  options.cellOptions.cellMemorySpillRatio = test::spillRatio(peak);
  const auto written = test::writeShuffle(options, input, limitedPool());
  EXPECT_GT(written.metrics.totalBytesEvicted, 0);
  EXPECT_LE(
      written.metrics.totalBytesEvicted, reference.metrics.totalBytesEvicted);
  EXPECT_EQ(written.partitions, reference.partitions);
  test::expectReadsBack(input, written, arrow::Compression::LZ4_FRAME, pool());

  // 24 MiB, a third of it held by another consumer, raised after the last
  // batch so that stop() has room.
  options.cellOptions.cellMemorySpillRatio = 0;
  auto root =
      memory::memoryManager()->addRootPool("cellGrowthTightPool", 24 << 20);
  auto leaf = root->addLeafChild("writer");
  auto other = root->addLeafChild("other");
  constexpr int64_t kOtherBytes = 8 << 20;
  void* const held = other->allocate(kOtherBytes);
  {
    CellShuffleWriter writer(options, leaf.get(), arrow::default_memory_pool());
    const auto tight = test::writeShuffle(
        writer, options, input, pool(), nullptr, [&](size_t batch) {
          if (batch + 1 == input.data.size()) {
            static_cast<memory::MemoryPoolImpl*>(root.get())
                ->testingSetCapacity(1LL << 30);
          }
        });
    EXPECT_GT(tight.metrics.totalBytesEvicted, 0);
    test::expectReadsBack(input, tight, arrow::Compression::LZ4_FRAME, pool());
  }
  EXPECT_EQ(leaf->usedBytes(), 0);
  other->free(held, kOtherBytes);
}

TEST_F(CellWriterTest, spillMemoryKeepsTheNewestSealsUnderALimit) {
  // Under a 64 MiB pool, every 16 MB batch seals: each partition past
  // partitionSealBytes, or the window for its nulls. The seals fill the
  // spill memory, which then writes its oldest blocks out to take the
  // newest, and the cells' growth meets the pool's limit, which writes
  // spill memory out first and ends its growth. With no cap of the spill
  // memory's own, by default, and with one of 48 MiB, the writer stays
  // within the pool, part of the seals still waits in memory at the merge,
  // and every row reads back.
  constexpr int32_t kPartitions = 8;
  constexpr vector_size_t kRows = 4096;
  constexpr int64_t kLimit = 64 << 20;
  std::mt19937 rng(83);
  ShuffleInput input;
  for (int batch = 0; batch < 4; ++batch) {
    std::vector<std::string> strings(kRows);
    for (auto& value : strings) {
      value.assign(4000, static_cast<char>('a' + rng() % 26));
    }
    input.data.push_back(makeRowVector(
        {"v", "s"},
        {makeFlatVector<int64_t>(
             kRows,
             [&](auto) { return static_cast<int64_t>(rng()); },
             nullEvery(7)),
         makeFlatVector<std::string>(
             kRows, [&](auto row) { return strings[row]; })}));
    input.pids.push_back(roundRobinPids(kRows, kPartitions));
  }
  for (const bool nullSeals : {false, true}) {
    for (const int64_t spillMemory : {int64_t{-1}, int64_t{48} << 20}) {
      SCOPED_TRACE(fmt::format(
          "{} seals, spillMemoryBytes {}",
          nullSeals ? "null" : "partition",
          spillMemory));
      auto root = memory::memoryManager()->addRootPool(
          fmt::format("cellHalfLimit{}{}", nullSeals, spillMemory), kLimit);
      auto leaf = root->addLeafChild("writer");
      auto options =
          writerOptions(kPartitions, false, arrow::Compression::UNCOMPRESSED);
      options.cellOptions.spillMemoryBytes = spillMemory;
      if (nullSeals) {
        options.cellOptions.nullMemLimitBytes = 1;
      } else {
        options.cellOptions.partitionSealBytes = 1 << 20;
      }
      CellShuffleWriter writer(
          options, leaf.get(), arrow::default_memory_pool());
      const auto written = test::writeShuffle(writer, options, input, pool());
      const auto& metrics = written.metrics;
      EXPECT_EQ(metrics.spillCount, static_cast<int64_t>(input.data.size()));
      EXPECT_LE(metrics.peakBytes, kLimit);
      EXPECT_GT(metrics.totalBytesEvicted, 0);
      EXPECT_LT(metrics.totalBytesEvicted, metrics.totalBytesWritten);
      test::expectReadsBack(
          input, written, arrow::Compression::UNCOMPRESSED, pool());
    }
  }
}

TEST_F(CellWriterTest, sealsAndSpillsAreTimedApartFromTheSplit) {
  // splitTime is the split alone, as V1 counts it: the seals, spills and
  // pushes done inside the splits are spillTime, flat or nested, local
  // or pushed. Together with flattenTime, they fit in the time the split()
  // calls took, so none of it is counted twice. A small write that never
  // seals or spills has no spillTime, and neither has a write whose
  // only spill is a reclaim between two splits, which the operator counts
  // as externalReclaimTime.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(79);
  for (const bool nested : {false, true}) {
    for (const bool rss : {false, true}) {
      SCOPED_TRACE(fmt::format(
          "{}, {}", nested ? "nested" : "flat", rss ? "rss" : "local"));
      const auto expectTimes = [&](const test::WrittenShuffle& written) {
        const auto& metrics = written.metrics;
        EXPECT_GT(metrics.splitTime, 0);
        EXPECT_EQ(metrics.flattenTime > 0, nested);
        EXPECT_LE(
            metrics.splitTime + metrics.flattenTime + metrics.convertTime +
                metrics.spillTime,
            written.splitWallNs);
      };
      const auto quietOptions = [&]() {
        auto options = writerOptions(kPartitions, rss);
        options.cellOptions.spillMemoryBytes = 0;
        return options;
      };

      const auto small = skewedInput(kPartitions, 2, 1000, 50, 60, nested, rng);
      const auto plain = test::writeShuffle(quietOptions(), small, pool());
      expectTimes(plain);
      EXPECT_EQ(plain.metrics.spillCount, 0);
      if (!rss) {
        EXPECT_EQ(plain.metrics.totalBytesEvicted, 0);
      }
      EXPECT_EQ(plain.metrics.spillTime, 0);

      // Payloads sealed past 2 MiB, and cells held to one chunk: seals,
      // pushes on Celeborn, partial spills locally.
      const auto input =
          skewedInput(kPartitions, 8, 4096, 50, 600, nested, rng);
      auto options = quietOptions();
      options.cellOptions.partitionSealBytes = 2 << 20;
      options.cellOptions.cellMemorySpillRatio = test::spillRatio(4 << 20);
      const auto busy = test::writeShuffle(options, input, limitedPool());
      expectTimes(busy);
      EXPECT_GT(busy.metrics.spillCount, 0);
      if (!rss) {
        EXPECT_GT(busy.metrics.totalSpillFiles, 0);
      }
      EXPECT_GT(busy.metrics.spillTime, 0);
      test::expectReadsBack(input, busy, arrow::Compression::LZ4_FRAME, pool());

      options = quietOptions();
      // No run floor: the cells stay below it, where a reclaim writes no run.
      options.cellOptions.reclaimRunFloorBytes = 0;
      CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
      const auto reclaimed = test::writeShuffle(
          writer, options, input, pool(), nullptr, [&](size_t batch) {
            if (batch == 4) {
              int64_t freed = 0;
              ASSERT_TRUE(writer.reclaimFixedSize(1 << 30, &freed).ok());
              EXPECT_GT(freed, 0);
            }
          });
      expectTimes(reclaimed);
      // Locally a run, on Celeborn a push of the window.
      EXPECT_EQ(reclaimed.metrics.spillCount, rss ? 1 : 0);
      if (!rss) {
        EXPECT_GT(reclaimed.metrics.totalSpillFiles, 0);
      }
      EXPECT_EQ(reclaimed.metrics.spillTime, 0);
      test::expectReadsBack(
          input, reclaimed, arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, checkedBatchesPreserveSpillAndSealBoundaries) {
  // Four occupied partitions keep reclaim work bounded while checking the
  // larger persistent state and both ends of the partition range.
  constexpr int32_t kPartitions = 1024;
  constexpr int32_t kActivePartitions = 4;
  std::mt19937 rng(97);
  ShuffleInput input;
  for (const vector_size_t rows :
       {113, 113, 4096, 1024, 4096, 16384, 113, 16384}) {
    auto batch = skewedInput(kActivePartitions, 1, rows, 50, 600, false, rng);
    for (auto& pid : batch.pids[0]) {
      pid *= (kPartitions - 1) / (kActivePartitions - 1);
    }
    input.data.push_back(makeRowVector(
        {"v", "n", "s"},
        {batch.data[0]->childAt(0),
         makeFlatVector<int32_t>(
             rows, [](auto row) { return row * 17; }, nullEvery(7)),
         batch.data[0]->childAt(1)}));
    input.pids.push_back(std::move(batch.pids[0]));
  }

  for (const bool rss : {false, true}) {
    SCOPED_TRACE(rss ? "rss" : "local");
    std::vector<std::vector<uint64_t>> boundaries;
    std::vector<test::WrittenShuffle> written;
    for (const double checkRatio : {0.0, 0.25, 0.5, 1.0}) {
      auto options = writerOptions(kPartitions, rss);
      options.shuffleCheckRatio = checkRatio;
      options.shuffleCheckMaxColumns = 2;
      options.taskAttemptId = 25;
      // RSS reclaim requires two live chunks. A 4 MiB cap would seal the
      // large batch at its second chunk, before the reclaim can observe it.
      options.cellOptions.partitionSealBytes = (rss ? 8 : 1) << 20;
      options.cellOptions.cellMemorySpillRatio =
          test::spillRatio((rss ? 12 : 4) << 20);
      options.cellOptions.spillMemoryBytes = 0;
      options.cellOptions.reclaimRunFloorBytes = 0;
      auto root = memory::memoryManager()->addRootPool(
          fmt::format("cellCheckBoundaries{}{}", rss, checkRatio),
          test::kSpillLimitBytes);
      auto leaf = root->addLeafChild("writer");
      CellShuffleWriter writer(
          options, leaf.get(), arrow::default_memory_pool());
      auto& events = boundaries.emplace_back();
      const auto recordBoundary = [&] {
        // spillCount is finalized only at stop(). Observe actual disk bytes
        // or remote pushes at each split and reclaim instead.
        uint64_t progress = 0;
        if (rss) {
          progress = test::rssClient(options).numPushes;
        } else {
          for (const auto& file : std::filesystem::directory_iterator(dir_)) {
            if (file.is_regular_file()) {
              progress += file.file_size();
            }
          }
        }
        events.push_back(progress);
      };
      written.push_back(test::writeShuffle(
          writer, options, input, pool(), nullptr, [&](size_t batch) {
            recordBoundary();
            if (batch == 5) {
              const auto beforeReclaim = events.back();
              int64_t freed = 0;
              ASSERT_TRUE(writer.reclaimFixedSize(1 << 30, &freed).ok());
              EXPECT_GT(freed, 0);
              recordBoundary();
              if (rss) {
                EXPECT_EQ(events.back(), beforeReclaim + kActivePartitions);
              }
            }
          }));
    }
    for (uint32_t variant = 1; variant < written.size(); ++variant) {
      EXPECT_EQ(boundaries[0], boundaries[variant]);
      EXPECT_GT(boundaries[0].back(), 0);
      EXPECT_EQ(written[0].partitions, written[variant].partitions);
      EXPECT_EQ(written[0].pushes, written[variant].pushes);
      const auto& baseline = written[0].metrics;
      const auto& checked = written[variant].metrics;
      EXPECT_GT(baseline.spillCount, 0);
      EXPECT_EQ(checked.spillCount, baseline.spillCount);
      EXPECT_EQ(checked.totalSpillFiles, baseline.totalSpillFiles);
      EXPECT_EQ(checked.totalBytesEvicted, baseline.totalBytesEvicted);
      EXPECT_EQ(checked.rawPartitionLengths, baseline.rawPartitionLengths);
      EXPECT_EQ(checked.totalInputRowNumber, baseline.totalInputRowNumber);
      EXPECT_EQ(checked.totalInputBatches, baseline.totalInputBatches);
      test::expectReadsBack(
          input, written[variant], arrow::Compression::LZ4_FRAME, pool());
    }
  }
}

TEST_F(CellWriterTest, cellThresholdSpillsWithoutMemoryPressure) {
  // Past cellSpillBytesPerStream for every stream of every partition, a
  // local writer spills at a batch boundary though nothing presses on its
  // memory - no pool limit, no reclaim; under a threshold its cells never
  // reach, the floor cellSpillMinBytes raised it to among them, it spills
  // nothing. On Celeborn, where a window is pushed only whole, the
  // threshold changes nothing. Every row reads back, and a threshold that
  // is not positive, or a negative floor, is an error.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(83);
  for (const bool nested : {false, true}) {
    // Some 10 MB of cells: far past 64 KiB a stream, short of 64 MiB.
    const auto input = skewedInput(kPartitions, 8, 4096, 50, 600, nested, rng);
    for (const bool rss : {false, true}) {
      SCOPED_TRACE(fmt::format(
          "{}, {}", nested ? "nested" : "flat", rss ? "rss" : "local"));
      const auto write = [&](int64_t bytesPerStream,
                             int64_t minBytes,
                             int64_t spillMemoryBytes) {
        auto options = writerOptions(kPartitions, rss);
        options.cellOptions.cellSpillBytesPerStream = bytesPerStream;
        options.cellOptions.cellSpillMinBytes = minBytes;
        options.cellOptions.spillMemoryBytes = spillMemoryBytes;
        auto written = test::writeShuffle(options, input, pool());
        test::expectReadsBack(
            input, written, arrow::Compression::LZ4_FRAME, pool());
        return written;
      };
      const auto defaultSpillMemory =
          writerOptions(kPartitions, rss).cellOptions.spillMemoryBytes;
      const auto low = write(64 << 10, 0, defaultSpillMemory);
      const auto high =
          write(std::numeric_limits<int64_t>::max(), 0, defaultSpillMemory);
      if (rss) {
        EXPECT_EQ(low.metrics.spillCount, high.metrics.spillCount);
        EXPECT_EQ(
            low.metrics.totalBytesWritten, high.metrics.totalBytesWritten);
      } else {
        // Without memory pressure, runs stay in spill memory: nothing reaches
        // disk, so neither totalBytesEvicted nor totalSpillFiles moves, while
        // spillTime records the in-memory spills.
        EXPECT_GT(low.metrics.spillTime, 0);
        EXPECT_EQ(low.metrics.totalBytesEvicted, 0);
        EXPECT_EQ(low.metrics.totalSpillFiles, 0);
        EXPECT_EQ(high.metrics.spillTime, 0);
        EXPECT_EQ(high.metrics.totalSpillFiles, 0);
        const auto floored = write(64 << 10, 64 << 20, defaultSpillMemory);
        EXPECT_EQ(floored.metrics.spillTime, 0);
        EXPECT_EQ(floored.metrics.totalSpillFiles, 0);

        // With spill memory off, the same threshold runs land on disk and both
        // disk-spill metrics count them.
        const auto lowDisk = write(64 << 10, 0, 0);
        EXPECT_GT(lowDisk.metrics.totalBytesEvicted, 0);
        EXPECT_GT(lowDisk.metrics.totalSpillFiles, 0);
        const auto highDisk = write(std::numeric_limits<int64_t>::max(), 0, 0);
        EXPECT_EQ(highDisk.metrics.totalBytesEvicted, 0);
        EXPECT_EQ(highDisk.metrics.totalSpillFiles, 0);
        const auto flooredDisk = write(64 << 10, 64 << 20, 0);
        EXPECT_EQ(flooredDisk.metrics.totalBytesEvicted, 0);
        EXPECT_EQ(flooredDisk.metrics.totalSpillFiles, 0);
      }
    }
  }

  const auto input = spreadInput(kPartitions, 1, 16, rng);
  const auto expectRejected = [&](int64_t bytesPerStream,
                                  int64_t minBytes,
                                  const std::string& error) {
    auto options = writerOptions(kPartitions);
    options.cellOptions.cellSpillBytesPerStream = bytesPerStream;
    options.cellOptions.cellSpillMinBytes = minBytes;
    CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
    BOLT_ASSERT_USER_THROW(
        writer.split(test::withPid(input.pids[0], input.data[0], pool()), 0),
        error);
  };
  expectRejected(0, 0, "cellSpillBytesPerStream must be positive");
  expectRejected(64 << 10, -1, "cellSpillMinBytes must not be negative");
}

TEST_F(CellWriterTest, memorySpillRatioIsAShareOfTheMemoryLimit) {
  // cellMemorySpillRatio sets the memory threshold as a share of the
  // writer's memory limit, here its pool's cap: some 10 MB of cells spill
  // past 1/1024 of 4 GiB, stay under 1/1024 of 64 GiB, and with no limit
  // there is no threshold. A ratio outside [0, 2] is an error.
  constexpr int32_t kPartitions = 4;
  std::mt19937 rng(89);
  const auto input = skewedInput(kPartitions, 8, 4096, 50, 600, false, rng);
  const auto evicted = [&](int64_t limitBytes) {
    auto options = writerOptions(kPartitions);
    // Spills to disk, where totalBytesEvicted counts them.
    options.cellOptions.spillMemoryBytes = 0;
    options.cellOptions.cellMemorySpillRatio = 1.0 / 1024;
    auto root = limitBytes > 0
        ? memory::memoryManager()->addRootPool("cellRatio", limitBytes)
        : memory::memoryManager()->addRootPool("cellRatio");
    auto leaf = root->addLeafChild("writer");
    const auto written = test::writeShuffle(options, input, leaf.get());
    test::expectReadsBack(
        input, written, arrow::Compression::LZ4_FRAME, pool());
    return written.metrics.totalBytesEvicted;
  };
  EXPECT_GT(evicted(int64_t{4} << 30), 0);
  EXPECT_EQ(evicted(int64_t{64} << 30), 0);
  EXPECT_EQ(evicted(0), 0);

  for (const double ratio : {-0.5, 2.5}) {
    SCOPED_TRACE(ratio);
    auto options = writerOptions(kPartitions);
    options.cellOptions.cellMemorySpillRatio = ratio;
    CellShuffleWriter writer(options, pool(), arrow::default_memory_pool());
    BOLT_ASSERT_USER_THROW(
        writer.split(test::withPid(input.pids[0], input.data[0], pool()), 0),
        "cellMemorySpillRatio must be within [0, 2]");
  }
}

TEST_F(CellWriterTest, reclaimAfterStopIsHarmless) {
  CellShuffleWriter writer(
      writerOptions(2), pool(), arrow::default_memory_pool());
  auto data = makeRowVector(
      {makeFlatVector<int64_t>(4096, [](auto row) { return row; })});
  ASSERT_TRUE(
      writer
          .split(test::withPid(std::vector<int32_t>(4096, 1), data, pool()), 0)
          .ok());
  ASSERT_TRUE(writer.stop().ok());
  int64_t actual = -1;
  ASSERT_TRUE(writer.reclaimFixedSize(1 << 30, &actual).ok());
  EXPECT_GE(actual, 0);
}

TEST_F(CellWriterTest, sparseSpillsAndPartialSealsPreservePartitionOrder) {
  constexpr int32_t kPartitions = 16;
  ShuffleInput input;
  int64_t seq = 0;
  const auto appendBatch =
      [&](const std::vector<int32_t>& pids,
          const std::vector<std::optional<int64_t>>& ids,
          const std::vector<std::optional<std::string>>& strs) {
        input.data.push_back(makeRowVector(
            {"id", "s"},
            {makeNullableFlatVector<int64_t>(ids),
             makeNullableFlatVector<std::string>(strs)}));
        input.pids.push_back(pids);
      };
  const auto tagged = [&](size_t len) {
    return fmt::format("{:08d}_{}", seq++, std::string(len, 'x'));
  };

  // Batch 0: cold partition 1 exceeds the spill floor (spills into run 0
  // without sealing), partition 2 holds all-null rows (0 cell bytes), and
  // partition 3 keeps tiny resident rows.
  {
    std::vector<int32_t> pids;
    std::vector<std::optional<int64_t>> ids;
    std::vector<std::optional<std::string>> strs;
    for (int i = 0; i < 10; ++i) {
      pids.push_back(1);
      ids.push_back(seq);
      strs.push_back(tagged(1024));
    }
    for (int i = 0; i < 5; ++i) {
      pids.push_back(2);
      ids.push_back(std::nullopt);
      strs.push_back(std::nullopt);
    }
    for (int i = 0; i < 2; ++i) {
      pids.push_back(3);
      ids.push_back(seq);
      strs.push_back(tagged(128));
    }
    appendBatch(pids, ids, strs);
  }

  // Batch 1: cold partition 1 spills a second time into run 1 while staying
  // below partitionSealBytes.
  {
    std::vector<int32_t> pids(8, 1);
    std::vector<std::optional<int64_t>> ids;
    std::vector<std::optional<std::string>> strs;
    for (int i = 0; i < 8; ++i) {
      ids.push_back(seq);
      strs.push_back(tagged(600));
    }
    appendBatch(pids, ids, strs);
  }

  // Batches 2 & 3: hot partition 0 triggers two partial seals while cold
  // partitions 1, 2, and 3 remain open.
  for (int batch = 0; batch < 2; ++batch) {
    std::vector<int32_t> pids(20, 0);
    std::vector<std::optional<int64_t>> ids;
    std::vector<std::optional<std::string>> strs;
    for (int i = 0; i < 20; ++i) {
      ids.push_back(seq);
      strs.push_back(tagged(1024));
    }
    appendBatch(pids, ids, strs);
  }

  // Batch 4: small unspilled resident tail for partition 1 and an extra null
  // row for partition 2.
  const int64_t id0 = seq;
  const auto s0 = tagged(256);
  const int64_t id1 = seq;
  const auto s1 = tagged(256);
  appendBatch({1, 1, 2}, {id0, id1, std::nullopt}, {s0, s1, std::nullopt});

  auto options = writerOptions(kPartitions);
  options.cellOptions.enableStringDictionary = false;
  options.cellOptions.spillMemoryBytes = 0;
  options.cellOptions.partitionSealBytes = 16 << 10;
  options.cellOptions.cellSpillBytesPerStream = 1;
  options.cellOptions.cellSpillMinBytes = 4 << 10;

  const auto written = test::writeShuffle(options, input, pool());
  EXPECT_GT(written.metrics.totalBytesEvicted, 0);
  EXPECT_EQ(written.metrics.spillCount, 2);

  const auto type = asRowType(input.data[0]->type());
  const auto codec = test::lz4Codec();
  EXPECT_EQ(
      test::payloadRowCounts(written.partitions[0], type, codec.get(), pool()),
      (std::vector<vector_size_t>{20, 20}));
  EXPECT_EQ(
      test::payloadRowCounts(written.partitions[1], type, codec.get(), pool()),
      (std::vector<vector_size_t>{20}));
  EXPECT_EQ(
      test::payloadRowCounts(written.partitions[2], type, codec.get(), pool()),
      (std::vector<vector_size_t>{6}));
  EXPECT_EQ(
      test::payloadRowCounts(written.partitions[3], type, codec.get(), pool()),
      (std::vector<vector_size_t>{2}));
  for (int32_t pid = 4; pid < kPartitions; ++pid) {
    EXPECT_TRUE(written.partitions[pid].empty());
  }

  for (const auto& shape : test::kReadShapes) {
    SCOPED_TRACE(shape.batchSize);
    test::expectReadsBack(
        input, written, arrow::Compression::LZ4_FRAME, pool(), shape);
  }
}

TEST_F(CellWriterTest, manySmallStreamsShrinkValuesAndNulls) {
  constexpr int32_t kNumStreams = 2000;
  constexpr vector_size_t kRowsPerStream = 5;
  const auto data = makeRowVector(
      {"id", "s", "flag"},
      {makeNullableFlatVector<int64_t>({0, std::nullopt, 2, 3, 4}),
       makeNullableFlatVector<std::string>(
           {"s_0", "s_1", std::nullopt, "s_3", "s_4"}),
       makeNullableFlatVector<bool>({true, false, std::nullopt, true, false})});
  auto options = writerOptions(1, false, arrow::Compression::LZ4_FRAME);
  options.cellOptions.stringDictionaryProbeRowCount = 0;
  const auto input = test::roundRobin({data}, 1);
  const auto written = test::writeShuffle(options, input, pool());

  const auto type = asRowType(data->type());
  const auto expectedRows = input.rowsOf(1)[0];
  const auto codec = test::lz4Codec();

  auto root =
      memory::memoryManager()->addRootPool("cell_many_small_streams", 32 << 20);
  auto leaf = root->addLeafChild("reader");

  std::vector<RowVectorPtr> batches;
  batches.reserve(kNumStreams);

  for (int32_t i = 0; i < kNumStreams; ++i) {
    auto reader = test::makeReader(
        written.partitions[0], type, codec.get(), leaf.get(), 32768, 40 << 20);
    std::vector<RowVectorPtr> streamBatches;
    while (auto batch = reader->next()) {
      batch->validate({});
      streamBatches.push_back(std::move(batch));
    }
    ASSERT_EQ(streamBatches.size(), 1u);
    EXPECT_EQ(streamBatches[0]->size(), kRowsPerStream);
    if (i == 0) {
      test::expectPartitionRows(expectedRows, streamBatches, 0, 32768);
      const auto* idCol = streamBatches[0]->childAt(0)->asFlatVector<int64_t>();
      ASSERT_NE(idCol, nullptr);
      EXPECT_EQ(idCol->values()->size(), kRowsPerStream * sizeof(int64_t));
      EXPECT_LT(idCol->values()->capacity(), 256u);
      ASSERT_NE(idCol->nulls(), nullptr);
      EXPECT_EQ(idCol->nulls()->size(), bits::nbytes(kRowsPerStream));
      EXPECT_LT(idCol->nulls()->capacity(), 128u);

      const auto* strCol =
          streamBatches[0]->childAt(1)->asFlatVector<StringView>();
      ASSERT_NE(strCol, nullptr);
      EXPECT_EQ(strCol->values()->size(), kRowsPerStream * sizeof(StringView));
      EXPECT_LT(strCol->values()->capacity(), 512u);

      const auto* flagCol = streamBatches[0]->childAt(2)->asFlatVector<bool>();
      ASSERT_NE(flagCol, nullptr);
      EXPECT_EQ(flagCol->values()->size(), bits::nbytes(kRowsPerStream));
      EXPECT_LT(flagCol->values()->capacity(), 128u);
    }
    batches.push_back(std::move(streamBatches[0]));
  }

  EXPECT_LT(root->peakBytes(), 16 << 20);

  batches.clear();
  EXPECT_EQ(leaf->currentBytes(), 0);
}

TEST_F(
    CellWriterTest,
    shrinksOnlyUndersizedBatchesAndPreservesNonInlineStrings) {
  constexpr vector_size_t kSmallRows = 5;
  auto smallBatch = makeRowVector(
      {"id", "s"},
      {makeNullableFlatVector<int64_t>({0, std::nullopt, 2, 3, 4}),
       makeNullableFlatVector<std::string>(
           {"non_inline_string_0",
            "non_inline_string_1",
            std::nullopt,
            "non_inline_string_3",
            "non_inline_string_4"})});
  const auto type = asRowType(smallBatch->type());
  auto smallOpts = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  smallOpts.cellOptions.enableStringDictionary = false;
  const auto smallInput = test::roundRobin({smallBatch}, 1);
  const auto smallWritten = test::writeShuffle(smallOpts, smallInput, pool());
  const auto smallBatches = test::readPartition(
      smallWritten.partitions[0], type, nullptr, pool(), 32768, 40 << 20);
  ASSERT_EQ(smallBatches.size(), 1u);
  EXPECT_EQ(smallBatches[0]->size(), kSmallRows);
  test::expectPartitionRows(smallInput.rowsOf(1)[0], smallBatches, 0, 32768);
  EXPECT_LT(smallBatches[0]->childAt(0)->values()->capacity(), 256u);
  EXPECT_LT(smallBatches[0]->childAt(1)->values()->capacity(), 512u);

  constexpr vector_size_t kLargeRows = 10000;
  constexpr vector_size_t kMaxBatchRows = 4096;
  constexpr vector_size_t kTailRows = kLargeRows - 2 * kMaxBatchRows;
  auto largeBatch = makeRowVector(
      {"id", "s"},
      {makeFlatVector<int64_t>(kLargeRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kLargeRows, [](auto row) {
         return fmt::format("large_payload_string_{:05d}", row);
       })});
  auto largeOpts = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  largeOpts.cellOptions.enableStringDictionary = false;
  const auto largeInput = test::roundRobin({largeBatch}, 1);
  const auto largeWritten = test::writeShuffle(largeOpts, largeInput, pool());
  const auto splitBatches = test::readPartition(
      largeWritten.partitions[0],
      type,
      nullptr,
      pool(),
      kMaxBatchRows,
      40 << 20);
  ASSERT_EQ(splitBatches.size(), 3u);
  EXPECT_EQ(splitBatches[0]->size(), kMaxBatchRows);
  EXPECT_EQ(splitBatches[1]->size(), kMaxBatchRows);
  EXPECT_EQ(splitBatches[2]->size(), kTailRows);
  test::expectPartitionRows(
      largeInput.rowsOf(1)[0], splitBatches, 0, kMaxBatchRows);
  EXPECT_GE(
      splitBatches[0]->childAt(0)->values()->capacity(),
      kMaxBatchRows * sizeof(int64_t));
  EXPECT_GE(
      splitBatches[1]->childAt(0)->values()->capacity(),
      kMaxBatchRows * sizeof(int64_t));
  EXPECT_LT(
      splitBatches[2]->childAt(0)->values()->capacity(),
      2 * kTailRows * sizeof(int64_t));
  EXPECT_LT(
      splitBatches[2]->childAt(1)->values()->capacity(),
      2 * kTailRows * sizeof(StringView));

  constexpr vector_size_t kHalfFullRows = 2500;
  auto halfFullBatch = makeRowVector(
      {"id", "s"},
      {makeFlatVector<int64_t>(kHalfFullRows, [](auto row) { return row; }),
       makeFlatVector<std::string>(kHalfFullRows, [](auto row) {
         return fmt::format("half_full_string_{:05d}", row);
       })});
  auto halfOpts = writerOptions(1, false, arrow::Compression::UNCOMPRESSED);
  halfOpts.cellOptions.enableStringDictionary = false;
  const auto halfInput = test::roundRobin({halfFullBatch}, 1);
  const auto halfWritten = test::writeShuffle(halfOpts, halfInput, pool());
  const auto halfBatches = test::readPartition(
      halfWritten.partitions[0],
      type,
      nullptr,
      pool(),
      kMaxBatchRows,
      40 << 20);
  ASSERT_EQ(halfBatches.size(), 1u);
  EXPECT_EQ(halfBatches[0]->size(), kHalfFullRows);
  test::expectPartitionRows(
      halfInput.rowsOf(1)[0], halfBatches, 0, kMaxBatchRows);
  EXPECT_EQ(
      halfBatches[0]->childAt(0)->values()->size(),
      kHalfFullRows * sizeof(int64_t));
  EXPECT_GE(
      halfBatches[0]->childAt(0)->values()->capacity(),
      kMaxBatchRows * sizeof(int64_t));
}

TEST_F(CellWriterTest, celebornReclaimSucceedsWhenPoolAtCap) {
  constexpr int32_t kPartitions = 4096;
  constexpr int64_t kInitialCap = 256 << 20;
  std::mt19937 rng(113);

  for (const bool enableDict : {false, true}) {
    SCOPED_TRACE(fmt::format("enableDict={}", enableDict));
    ShuffleInput input;
    const auto makeBatch = [&](bool probeBatch) {
      constexpr vector_size_t kRows = 16384;
      std::vector<int32_t> pids(kRows);
      std::vector<int64_t> keys(kRows);
      std::vector<int32_t> ints(kRows);
      std::vector<std::string> storage(kRows);
      std::vector<StringView> strs(kRows);
      for (vector_size_t row = 0; row < kRows; ++row) {
        const int32_t pid = row % kPartitions;
        pids[row] = pid;
        keys[row] = static_cast<int64_t>(rng());
        ints[row] = row * 3 - 7;
        if (probeBatch) {
          storage[row] = fmt::format("dict_{}", row % 8);
        } else if (!enableDict || (pid & 1) != 0) {
          storage[row] = fmt::format("long_{:06d}_", pid) +
              std::string(240, static_cast<char>('a' + (pid % 26)));
        } else {
          storage[row] = fmt::format("dict_{}", (pid + row) % 8);
        }
        strs[row] = StringView(storage[row]);
      }
      input.data.push_back(makeRowVector(
          {"k", "i", "s"},
          {makeFlatVector<int64_t>(keys),
           makeFlatVector<int32_t>(ints),
           makeFlatVector<StringView>(strs)}));
      input.pids.push_back(std::move(pids));
    };

    makeBatch(/*probeBatch=*/true);
    for (int i = 0; i < 6; ++i) {
      makeBatch(/*probeBatch=*/false);
    }

    auto root = memory::memoryManager()->addRootPool(
        fmt::format("celebornReclaimAtCap_{}", enableDict), kInitialCap);
    auto leaf = root->addLeafChild("writer");
    auto options = writerOptions(kPartitions, /*rss=*/true);
    options.cellOptions.enableStringDictionary = enableDict;
    options.cellOptions.cellMemorySpillRatio = 0.0;
    options.cellOptions.partitionSealBytes = 64 << 20;
    const auto& client = test::rssClient(options);

    const int64_t spillPoolBefore =
        memory::spillMemoryPool()->stats().currentBytes;
    bool reclaimed = false;
    int64_t freed = 0;
    int64_t peakBeforeStop = 0;
    test::WrittenShuffle written;
    {
      CellShuffleWriter writer(
          options, leaf.get(), arrow::default_memory_pool());
      for (size_t batch = 0; batch < input.data.size(); ++batch) {
        const auto rv =
            test::withPid(input.pids[batch], input.data[batch], pool());
        ASSERT_TRUE(writer.split(rv, 0).ok());
        if (!reclaimed && leaf->reservedBytes() >= (16 << 20)) {
          ASSERT_EQ(client.numPushes, 0);
          static_cast<memory::MemoryPoolImpl*>(root.get())
              ->testingSetCapacity(root->reservedBytes());
          const int64_t peakBefore = leaf->peakBytes();
          const uint64_t cumulativeBefore = leaf->stats().cumulativeBytes;
          ASSERT_TRUE(writer.reclaimFixedSize(1LL << 30, &freed).ok());
          EXPECT_EQ(leaf->peakBytes(), peakBefore);
          EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBefore);
          EXPECT_GE(freed, 8 << 20);
          EXPECT_GT(client.numPushes, 0);
          EXPECT_EQ(
              memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
          static_cast<memory::MemoryPoolImpl*>(root.get())
              ->testingSetCapacity(kInitialCap);
          reclaimed = true;
        }
      }
      ASSERT_TRUE(reclaimed);
      static_cast<memory::MemoryPoolImpl*>(root.get())
          ->testingSetCapacity(root->reservedBytes());
      peakBeforeStop = leaf->peakBytes();
      const uint64_t cumulativeBeforeStop = leaf->stats().cumulativeBytes;
      ASSERT_TRUE(writer.stop().ok());
      EXPECT_EQ(leaf->peakBytes(), peakBeforeStop);
      EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBeforeStop);
      EXPECT_EQ(
          memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);

      written.metrics = writer.metrics();
      written.partitions = test::partitionBytes(
          options, written.metrics.partitionLengths, &written.pushes);
    }
    EXPECT_EQ(leaf->usedBytes(), 0);
    EXPECT_EQ(root->usedBytes(), 0);
    if (enableDict) {
      EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
      EXPECT_GT(written.metrics.dictionaryFallbackRows, 0);
    }
    test::expectReadsBack(
        input, written, arrow::Compression::LZ4_FRAME, pool());
  }
}

TEST_F(CellWriterTest, celebornSyncReclaimInsideMaybeReserveSucceeds) {
  class TestShuffleSpiller final : public memory::sparksql::Spiller {
   public:
    int64_t spill(memory::sparksql::MemoryTargetWeakPtr /*self*/, int64_t size)
        override {
      if (writer == nullptr) {
        return 0;
      }
      int64_t actual = 0;
      BOLT_CHECK(writer->reclaimFixedSize(size, &actual).ok());
      ++spillCalls;
      totalSpilled += actual;
      if (actual > 0 && holder != nullptr) {
        holder->shrink(actual);
      }
      return actual;
    }

    const std::set<memory::sparksql::SpillerPhase>& applicablePhases()
        override {
      return memory::sparksql::SpillerHelper::phaseSetSpillOnly();
    }

    CellShuffleWriter* writer{nullptr};
    memory::sparksql::BoltMemoryManagerHolder* holder{nullptr};
    int spillCalls{0};
    int64_t totalSpilled{0};
  };

  constexpr int32_t kPartitions = 64;
  constexpr int64_t kTaskPoolBytes = 28 << 20;
  std::mt19937 rng(127);
  ShuffleInput input;
  for (int batch = 0; batch < 12; ++batch) {
    constexpr vector_size_t kRows = 4160;
    std::vector<int32_t> pids(kRows);
    std::vector<int64_t> keys(kRows);
    std::vector<std::string> storage(kRows);
    std::vector<StringView> strs(kRows);
    for (vector_size_t row = 0; row < kRows; ++row) {
      const int32_t pid = row % kPartitions;
      pids[row] = pid;
      keys[row] = static_cast<int64_t>(rng());
      storage[row] = fmt::format("val_{:04d}_", pid) +
          std::string(492, static_cast<char>('a' + (pid % 26)));
      strs[row] = StringView(storage[row]);
    }
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>(keys), makeFlatVector<StringView>(strs)}));
    input.pids.push_back(std::move(pids));
  }

  auto emp = std::make_shared<memory::sparksql::ExecutionMemoryPool>(
      /*maxTaskNumber=*/1, memory::sparksql::DynamicMemoryQuotaManagerOption{});
  emp->setPoolSize(kTaskPoolBytes);

  test::WrittenShuffle written;
  {
    auto tmm = std::make_shared<memory::sparksql::TaskMemoryManager>(
        emp, /*taskAttemptId=*/18);
    SCOPE_EXIT {
      memory::sparksql::MemoryTargetBuilder::invalidate(tmm, false, 0);
    };
    auto spiller = std::make_shared<TestShuffleSpiller>();

    memory::sparksql::NativeMemoryManagerFactoryParam param{
        .name = "CelebornShuffleWriter_TID_18",
        .memoryIsolation = false,
        .conservativeTaskOffHeapMemorySize = 0,
        .overAcquiredRatio = 0.3,
        .taskMemoryManager = tmm,
        .sessionConf = {
            {memory::sparksql::ConfigurationResolver::
                 kDynamicMemoryQuotaManager,
             "true"}}};
    std::unique_ptr<memory::sparksql::BoltMemoryManagerHolder> holder(
        memory::sparksql::NativeMemoryManagerFactory::create(param, {spiller}));
    spiller->holder = holder.get();
    SCOPE_EXIT {
      spiller->holder = nullptr;
    };

    auto options = writerOptions(kPartitions, /*rss=*/true);
    options.cellOptions.enableStringDictionary = false;
    options.cellOptions.cellMemorySpillRatio = 0.0;
    options.cellOptions.partitionSealBytes = 64 << 20;

    auto manager = holder->getManager();
    auto leafPool = manager->getLeafMemoryPool();
    CellShuffleWriter writer(
        options, leafPool.get(), manager->getArrowMemoryPool());
    spiller->writer = &writer;
    SCOPE_EXIT {
      spiller->writer = nullptr;
    };
    written = test::writeShuffle(writer, options, input, pool());
    EXPECT_GT(spiller->spillCalls, 0);
    EXPECT_GT(spiller->totalSpilled, 0);
  }

  EXPECT_GT(written.metrics.spillCount, 0);
  test::expectReadsBack(input, written, arrow::Compression::LZ4_FRAME, pool());
  EXPECT_EQ(emp->memoryUsed(), 0);
}

TEST_F(CellWriterTest, localSealAndStopSucceedAtPoolCapWithCacheOnlyAndDict) {
  std::mt19937 rng(131);

  // 1. Tiny window where cells_.totalBytes() == 0 (rows live solely in caches)
  // sealed via SealReason::kComposite (flushOrdinary) and finalized at stop().
  {
    constexpr int32_t kTinyPartitions = 8;
    const std::vector<bool> isComposite = {false, true, false};
    ShuffleInput input;
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>({10, 20, 30, 40}),
         makeFlatVector<std::string>({"aa", "bb", "cc", "dd"})}));
    input.pids.push_back({0, 1, 2, 3});
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>({50}),
         makeFlatVector<std::string>({"comp"})}));
    input.pids.push_back({4});
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>({11, 21, 31, 41}),
         makeFlatVector<std::string>({"ee", "ff", "gg", "hh"})}));
    input.pids.push_back({0, 1, 2, 3});

    const auto rowType = asRowType(input.data[0]->type());
    std::vector<std::vector<test::RowRef>> expected[2];
    for (auto& rows : expected) {
      rows.resize(kTinyPartitions);
    }
    for (size_t batch = 0; batch < isComposite.size(); ++batch) {
      for (vector_size_t row = 0; row < input.data[batch]->size(); ++row) {
        expected[isComposite[batch]][input.pids[batch][row]].emplace_back(
            input.data[batch].get(), row);
      }
    }

    auto options = writerOptions(kTinyPartitions, /*rss=*/false);
    options.cellOptions.enableStringDictionary = false;
    const auto written = test::writeShuffle(
        options, input, pool(), [&](size_t batch) -> RowVectorPtr {
          if (isComposite[batch]) {
            return test::makeComposite(
                input.pids[batch], input.data[batch], pool());
          }
          return test::withPid(input.pids[batch], input.data[batch], pool());
        });
    EXPECT_GE(written.metrics.spillCount, 1);

    const auto codec = test::lz4Codec();
    for (int32_t pid = 0; pid < kTinyPartitions; ++pid) {
      const auto reader = test::makeReader(
          test::partitionStreams(written, pid),
          rowType,
          codec.get(),
          pool(),
          100,
          1 << 20);
      std::vector<RowVectorPtr> batches[2];
      while (auto batch = reader->next()) {
        if (RowVector::isComposite(batch)) {
          batches[1].push_back(test::compositeRows(rowType, batch, pool()));
        } else {
          batches[0].push_back(std::move(batch));
        }
      }
      if (pid < 4) {
        EXPECT_FALSE(batches[0].empty());
        EXPECT_TRUE(batches[1].empty());
      } else if (pid == 4) {
        EXPECT_TRUE(batches[0].empty());
        EXPECT_FALSE(batches[1].empty());
      } else {
        EXPECT_TRUE(batches[0].empty());
        EXPECT_TRUE(batches[1].empty());
      }
      test::expectPartitionRows(expected[0][pid], batches[0], pid, 100);
      test::expectPartitionRows(expected[1][pid], batches[1], pid, 100);
    }
  }

  // 2. Dictionary (both kDict and kFallback) + nullable + all-null columns at
  // tight pool cap right before stop().
  {
    constexpr int32_t kPartitions = 2048;
    constexpr int64_t kInitialCap = 256 << 20;
    ShuffleInput input;
    const auto makeBatch = [&](bool probeBatch) {
      constexpr vector_size_t kRows = 8192;
      std::vector<int32_t> pids(kRows);
      std::vector<std::optional<int64_t>> allNulls(kRows, std::nullopt);
      std::vector<std::optional<int32_t>> nullableInts(kRows);
      std::vector<std::string> storage(kRows);
      std::vector<std::optional<StringView>> strs(kRows);
      for (vector_size_t row = 0; row < kRows; ++row) {
        const int32_t pid = row % kPartitions;
        pids[row] = pid;
        if (row % 5 != 0) {
          nullableInts[row] = row * 7;
        }
        if (row % 11 == 0) {
          strs[row] = std::nullopt;
        } else if (probeBatch) {
          storage[row] = fmt::format("dict_{}", row % 8);
          strs[row] = StringView(storage[row]);
        } else if ((pid & 1) != 0) {
          storage[row] = fmt::format("fb_{:05d}_", pid) +
              std::string(180, static_cast<char>('a' + (pid % 26)));
          strs[row] = StringView(storage[row]);
        } else {
          storage[row] = fmt::format("dict_{}", (pid + row) % 8);
          strs[row] = StringView(storage[row]);
        }
      }
      input.data.push_back(makeRowVector(
          {"n", "i", "s"},
          {makeNullableFlatVector<int64_t>(allNulls),
           makeNullableFlatVector<int32_t>(nullableInts),
           makeNullableFlatVector<StringView>(strs)}));
      input.pids.push_back(std::move(pids));
    };

    makeBatch(/*probeBatch=*/true);
    makeBatch(/*probeBatch=*/false);
    makeBatch(/*probeBatch=*/false);

    auto root = memory::memoryManager()->addRootPool(
        "localStopAtCapWithDict", kInitialCap);
    auto leaf = root->addLeafChild("writer");
    auto options = writerOptions(kPartitions, /*rss=*/false);
    options.cellOptions.enableStringDictionary = true;
    const int64_t spillPoolBefore =
        memory::spillMemoryPool()->stats().currentBytes;

    test::WrittenShuffle written;
    {
      CellShuffleWriter writer(
          options, leaf.get(), arrow::default_memory_pool());
      for (size_t batch = 0; batch < input.data.size(); ++batch) {
        const auto rv =
            test::withPid(input.pids[batch], input.data[batch], pool());
        ASSERT_TRUE(writer.split(rv, 0).ok());
      }
      static_cast<memory::MemoryPoolImpl*>(root.get())
          ->testingSetCapacity(root->reservedBytes());
      const int64_t peakBeforeStop = leaf->peakBytes();
      const uint64_t cumulativeBeforeStop = leaf->stats().cumulativeBytes;
      ASSERT_TRUE(writer.stop().ok());
      EXPECT_EQ(leaf->peakBytes(), peakBeforeStop);
      EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBeforeStop);
      EXPECT_EQ(
          memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);

      written.metrics = writer.metrics();
      written.partitions = test::partitionBytes(
          options, written.metrics.partitionLengths, &written.pushes);
    }
    EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
    EXPECT_GT(written.metrics.dictionaryFallbackRows, 0);
    test::expectReadsBack(
        input, written, arrow::Compression::LZ4_FRAME, pool());
  }

  // 3. Partial partition seals with shuffleCheckRatio = 1.0 and dictionary
  // both disabled and enabled.
  {
    constexpr int32_t kPartitions = 64;
    for (const bool enableDict : {false, true}) {
      SCOPED_TRACE(fmt::format("partialSeal_enableDict={}", enableDict));
      ShuffleInput input;
      for (int batch = 0; batch < 4; ++batch) {
        constexpr vector_size_t kRows = 2048;
        std::vector<int32_t> pids(kRows);
        std::vector<int64_t> keys(kRows);
        std::vector<std::optional<int32_t>> ints(kRows);
        std::vector<std::string> storage(kRows);
        std::vector<StringView> strs(kRows);
        for (vector_size_t row = 0; row < kRows; ++row) {
          const int32_t pid =
              (row % 4 == 0) ? 0 : 1 + (row % (kPartitions - 1));
          pids[row] = pid;
          keys[row] = static_cast<int64_t>(rng());
          if (row % 9 != 0) {
            ints[row] = static_cast<int32_t>(batch * kRows + row);
          }
          if (batch == 0 || (enableDict && pid != 0 && (pid & 1) == 0)) {
            storage[row] = fmt::format("dict_{}", row % 8);
          } else {
            storage[row] = fmt::format("fb_{:04d}_", pid) +
                std::string(160, static_cast<char>('a' + (pid % 26)));
          }
          strs[row] = StringView(storage[row]);
        }
        input.data.push_back(makeRowVector(
            {"k", "i", "s"},
            {makeFlatVector<int64_t>(keys),
             makeNullableFlatVector<int32_t>(ints),
             makeFlatVector<StringView>(strs)}));
        input.pids.push_back(std::move(pids));
      }
      auto options = writerOptions(kPartitions, /*rss=*/false);
      options.cellOptions.enableStringDictionary = enableDict;
      options.cellOptions.partitionSealBytes = 32 << 10;
      options.shuffleCheckRatio = 1.0;
      options.shuffleCheckMaxColumns = 4;
      options.taskAttemptId = 7;

      const auto written = test::writeShuffle(options, input, pool());
      EXPECT_GT(written.metrics.spillCount, 0);
      const auto type = asRowType(input.data[0]->type());
      const auto codec = test::lz4Codec();
      const auto expectedRows = input.rowsOf(kPartitions);
      EXPECT_GT(
          test::payloadRowCounts(
              written.partitions[0], type, codec.get(), pool())
              .size(),
          1u);
      EXPECT_EQ(expectedRows[1].size(), 96u);
      EXPECT_EQ(
          test::payloadRowCounts(
              written.partitions[1], type, codec.get(), pool()),
          (std::vector<vector_size_t>{
              static_cast<vector_size_t>(expectedRows[1].size())}));
      EXPECT_EQ(
          test::payloadRowCounts(
              written.partitions[2], type, codec.get(), pool()),
          (std::vector<vector_size_t>{
              static_cast<vector_size_t>(expectedRows[2].size())}));
      test::expectReadsBack(
          input, written, arrow::Compression::LZ4_FRAME, pool());
    }
  }

  // 4. Local cache-only seal with in-memory spill enabled at pool cap:
  // ShuffleSpillFile::takeBlock()'s maybeReserve() falls back cleanly to disk
  // without allocating from leaf or OOMing, and every partition reads back.
  {
    constexpr int32_t kPartitions = 4;
    const int64_t spillPoolBefore =
        memory::spillMemoryPool()->stats().currentBytes;
    ShuffleInput input;
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>({10, 20, 30, 40}),
         makeFlatVector<std::string>({"p0", "p1", "p2", "p3"})}));
    input.pids.push_back({0, 1, 2, 3});

    auto options = writerOptions(kPartitions, /*rss=*/false);
    options.cellOptions.enableStringDictionary = false;
    options.cellOptions.spillMemoryBytes = 16 << 20;
    const auto rowType = asRowType(input.data[0]->type());

    auto root = memory::memoryManager()->addRootPool(
        "localSealInMemSpillAtCap", /*maxMemory=*/32 << 20);
    auto leaf = root->addLeafChild("writer");
    test::WrittenShuffle written;
    {
      const auto layout = CellLayout::create(rowType);
      ShuffleSpillFile spillFile(
          options.partitionWriterOptions,
          "cell",
          leaf.get(),
          options.cellOptions.spillMemoryBytes);
      LocalBlockOutput blocks(options.partitionWriterOptions, spillFile);
      LocalCellOutput output(
          blocks,
          spillFile,
          &layout,
          options.cellOptions,
          options.partitionWriterOptions,
          memory::spillMemoryPool());
      ChunkAllocator allocator(
          leaf.get(), /*chunkBytes=*/4096, /*cellBytes=*/128);
      CellSplitter splitter(
          layout, kPartitions, allocator, output, *leaf, false);

      std::vector<DecodedVector> decoded;
      decoded.reserve(rowType->size());
      for (uint32_t c = 0; c < rowType->size(); ++c) {
        decoded.emplace_back(*input.data[0]->childAt(c));
      }
      const std::vector<uint32_t> pids{0, 1, 2, 3};
      const std::vector<uint32_t> pidCounts(kPartitions, 1);
      const std::vector<NullClass> nullClasses(
          rowType->size(), NullClass::kNoNulls);
      SplitBatch batch;
      batch.decoded = decoded;
      batch.row2Partition = pids;
      batch.partition2RowCount = pidCounts;
      batch.nullClass = nullClasses;
      splitter.split(batch);

      ASSERT_TRUE(splitter.hasWindowRows());
      ASSERT_EQ(splitter.cellDataBytes(), 0u);
      ASSERT_EQ(spillFile.peakBytes(), 0);

      static_cast<memory::MemoryPoolImpl*>(root.get())
          ->testingSetCapacity(root->reservedBytes());
      const int64_t peakBefore = leaf->peakBytes();
      const uint64_t cumulativeBefore = leaf->stats().cumulativeBytes;

      splitter.sealWindow({});
      EXPECT_EQ(leaf->peakBytes(), peakBefore);
      EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBefore);
      EXPECT_EQ(spillFile.peakBytes(), 0);
      EXPECT_GT(spillFile.directBytes(), 0u);
      EXPECT_EQ(
          memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);

      splitter.finish(written.metrics, {});
      EXPECT_EQ(leaf->peakBytes(), peakBefore);
      EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBefore);
      EXPECT_EQ(
          memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
    }
    EXPECT_EQ(leaf->usedBytes(), 0);
    EXPECT_EQ(root->usedBytes(), 0);
    EXPECT_EQ(written.metrics.spillCount, 1);
    written.partitions =
        test::partitionBytes(options, written.metrics.partitionLengths);
    test::expectReadsBack(
        input, written, arrow::Compression::LZ4_FRAME, pool());
  }
}

TEST_F(CellWriterTest, cellStreamTailAndDataCellsTryAppend) {
  // 1. DataCells::tryAppend never allocates chunks or cells.
  {
    ChunkAllocator allocator(pool(), /*chunkBytes=*/4096, /*cellBytes=*/64);
    DataCells cells(pool(), &allocator, /*numPartitions=*/2, /*numStreams=*/1);

    EXPECT_FALSE(cells.tryAppend(0, 0, "abc", 3));
    EXPECT_EQ(allocator.allocatedBytes(), 0);
    EXPECT_EQ(cells.bytes(0, 0), 0u);

    EXPECT_TRUE(cells.tryAppend(0, 0, nullptr, 0));
    EXPECT_EQ(allocator.allocatedBytes(), 0);
    EXPECT_EQ(cells.bytes(0, 0), 0u);

    const std::string head(40, 'a');
    cells.append(0, 0, head.data(), static_cast<uint32_t>(head.size()));
    EXPECT_EQ(allocator.allocatedBytes(), 4096);
    EXPECT_EQ(allocator.usedBytes(), 64);
    EXPECT_EQ(cells.bytes(0, 0), 40u);

    EXPECT_TRUE(cells.tryAppend(0, 0, nullptr, 0));
    EXPECT_EQ(cells.bytes(0, 0), 40u);

    const std::string part(16, 'b');
    EXPECT_TRUE(
        cells.tryAppend(0, 0, part.data(), static_cast<uint32_t>(part.size())));
    EXPECT_EQ(cells.bytes(0, 0), 56u);
    EXPECT_EQ(allocator.usedBytes(), 64);

    const std::string over(9, 'c');
    EXPECT_FALSE(
        cells.tryAppend(0, 0, over.data(), static_cast<uint32_t>(over.size())));
    EXPECT_EQ(cells.bytes(0, 0), 56u);
    EXPECT_EQ(allocator.usedBytes(), 64);

    const std::string exact(8, 'd');
    EXPECT_TRUE(cells.tryAppend(
        0, 0, exact.data(), static_cast<uint32_t>(exact.size())));
    EXPECT_EQ(cells.bytes(0, 0), 64u);
    EXPECT_EQ(allocator.usedBytes(), 64);

    EXPECT_FALSE(cells.tryAppend(0, 0, "x", 1));
    EXPECT_EQ(cells.bytes(0, 0), 64u);

    std::string scanned;
    cells.scan(0, 0, [&](const char* data, uint32_t bytes) {
      scanned.append(data, bytes);
    });
    EXPECT_EQ(scanned, head + part + exact);
  }

  // 2. CellStreamTail allocates lazily on the spill pool, supports sparse
  // idempotent reads, and returns all spill-pool bytes on reset().
  {
    const int64_t spillPoolBefore =
        memory::spillMemoryPool()->stats().currentBytes;
    CellStreamTail tail(
        /*numPartitions=*/16, /*numStreams=*/3, memory::spillMemoryPool());
    EXPECT_TRUE(tail.empty());
    EXPECT_EQ(tail.totalBytes(), 0u);
    EXPECT_EQ(tail.bytes(0, 0), 0u);
    uint32_t emptyVisits = 0;
    tail.scan(5, 2, [&](const char*, uint32_t) { ++emptyVisits; });
    EXPECT_EQ(emptyVisits, 0u);
    EXPECT_EQ(memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);

    const std::string maxResidue(kMaxBlockBytes, 'x');
    const std::string smallResidue = "hello-tail";
    tail.append(
        5, 2, maxResidue.data(), static_cast<uint32_t>(maxResidue.size()));
    tail.append(
        12, 0, smallResidue.data(), static_cast<uint32_t>(smallResidue.size()));
    tail.append(12, 1, nullptr, 0);

    EXPECT_FALSE(tail.empty());
    EXPECT_EQ(tail.totalBytes(), maxResidue.size() + smallResidue.size());
    EXPECT_EQ(tail.bytes(5, 2), maxResidue.size());
    EXPECT_EQ(tail.bytes(12, 0), smallResidue.size());
    EXPECT_EQ(tail.bytes(12, 1), 0u);
    EXPECT_EQ(tail.bytes(0, 0), 0u);
    EXPECT_GT(memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);

    const auto readStream = [&](uint32_t pid, uint32_t stream) {
      std::string out;
      tail.scan(pid, stream, [&](const char* data, uint32_t bytes) {
        out.append(data, bytes);
      });
      return out;
    };
    EXPECT_EQ(readStream(5, 2), maxResidue);
    EXPECT_EQ(readStream(5, 2), maxResidue);
    EXPECT_EQ(readStream(12, 0), smallResidue);
    EXPECT_EQ(readStream(12, 0), smallResidue);
    EXPECT_TRUE(readStream(12, 1).empty());
    EXPECT_TRUE(readStream(0, 1).empty());

    tail.reset();
    EXPECT_TRUE(tail.empty());
    EXPECT_EQ(tail.totalBytes(), 0u);
    EXPECT_EQ(tail.bytes(5, 2), 0u);
    EXPECT_EQ(memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
  }

  // 3. CellSplitter::sealWindow fits tail residues into DataCells when they fit
  // (including encoded residues when tryReserve misses) and overflows only
  // non-fitting residues to spillMemoryPool() without touching the task pool.
  class SpyCellOutput final : public CellOutput {
   public:
    explicit SpyCellOutput(std::function<void(const CellWindowInput&)> onSeal)
        : onSeal_(std::move(onSeal)) {}

    bool sealsResidentCells() const override {
      return true;
    }

    void spillCells(const CellWindowInput& /*in*/) override {}

    void sealPayloads(const CellWindowInput& in) override {
      if (onSeal_) {
        onSeal_(in);
      }
    }

    void finalize(
        const CellWindowInput& /*in*/,
        ShuffleWriterMetrics& /*metrics*/) override {}

    int64_t bytesEvicted() const override {
      return 0;
    }

   private:
    std::function<void(const CellWindowInput&)> onSeal_;
  };

  const auto runSealScenario =
      [&](const RowTypePtr& rowType,
          uint32_t cellBytes,
          uint32_t numPartitions,
          const RowVectorPtr& batchVector,
          std::vector<uint32_t> pids,
          const std::string& poolName,
          bool expectOverflow,
          const std::function<void(const CellWindowInput&, int64_t, uint64_t)>&
              checkOnSeal) {
        const int64_t spillPoolBefore =
            memory::spillMemoryPool()->stats().currentBytes;
        auto root = memory::memoryManager()->addRootPool(
            poolName, /*maxMemory=*/32 << 20);
        auto leaf = root->addLeafChild("splitter");
        {
          const auto layout = CellLayout::create(rowType);
          bool sealed = false;
          uint64_t spillCumulativeBefore = 0;
          SpyCellOutput output([&](const CellWindowInput& in) {
            sealed = true;
            checkOnSeal(in, spillPoolBefore, spillCumulativeBefore);
          });
          ChunkAllocator allocator(leaf.get(), /*chunkBytes=*/4096, cellBytes);
          CellSplitter splitter(
              layout, numPartitions, allocator, output, *leaf, false);

          std::vector<DecodedVector> decoded;
          decoded.reserve(rowType->size());
          for (uint32_t c = 0; c < rowType->size(); ++c) {
            decoded.emplace_back(*batchVector->childAt(c));
          }
          std::vector<uint32_t> pidCounts(numPartitions, 0);
          for (uint32_t pid : pids) {
            ++pidCounts[pid];
          }
          std::vector<NullClass> nullClasses(
              rowType->size(), NullClass::kNoNulls);
          SplitBatch batch;
          batch.decoded = decoded;
          batch.row2Partition = pids;
          batch.partition2RowCount = pidCounts;
          batch.nullClass = nullClasses;
          splitter.split(batch);

          static_cast<memory::MemoryPoolImpl*>(root.get())
              ->testingSetCapacity(root->reservedBytes());
          const uint64_t cumulativeBefore = leaf->stats().cumulativeBytes;
          spillCumulativeBefore =
              memory::spillMemoryPool()->stats().cumulativeBytes;
          splitter.sealWindow({});
          EXPECT_TRUE(sealed);
          EXPECT_EQ(leaf->stats().cumulativeBytes, cumulativeBefore);
          if (!expectOverflow) {
            EXPECT_EQ(
                memory::spillMemoryPool()->stats().cumulativeBytes,
                spillCumulativeBefore);
          }
        }
        EXPECT_EQ(leaf->usedBytes(), 0);
        EXPECT_EQ(root->usedBytes(), 0);
        EXPECT_EQ(
            memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
      };

  // 3a. All residues fit in existing DataCells tail cells: tail is omitted and
  // spillMemoryPool() sees zero allocations.
  {
    const auto rowType = ROW({{"k", BIGINT()}, {"d", DOUBLE()}});
    constexpr vector_size_t kRows = 10;
    auto batch = makeRowVector(
        {"k", "d"},
        {makeFlatVector<int64_t>(kRows, [](auto row) { return row; }),
         makeFlatVector<double>(
             kRows, [](auto row) { return 10.0 + static_cast<double>(row); })});
    runSealScenario(
        rowType,
        /*cellBytes=*/128,
        /*numPartitions=*/2,
        batch,
        std::vector<uint32_t>(kRows, 0),
        "tailAllFit",
        /*expectOverflow=*/false,
        [](const CellWindowInput& in,
           int64_t spillPoolBefore,
           uint64_t spillCumulativeBefore) {
          EXPECT_EQ(in.tail, nullptr);
          EXPECT_EQ(
              memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
          EXPECT_EQ(
              memory::spillMemoryPool()->stats().cumulativeBytes,
              spillCumulativeBefore);
          EXPECT_GT(in.cells->bytes(0, 0), 0u);
          EXPECT_EQ(in.cells->bytes(0, 1), 10 * sizeof(double));
        });
  }

  // 3b. Encoded stream misses tryReserve(kMaxBlockBytes=73) when cellBytes=64
  // but still fits in tailLeft via tryAppend(): tail remains nullptr.
  {
    const auto rowType = ROW({{"k", BIGINT()}});
    constexpr vector_size_t kRows = 10;
    auto batch = makeRowVector(
        {"k"}, {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
    runSealScenario(
        rowType,
        /*cellBytes=*/64,
        /*numPartitions=*/2,
        batch,
        std::vector<uint32_t>(kRows, 0),
        "tailTryReserveMissTryAppendHit",
        /*expectOverflow=*/false,
        [](const CellWindowInput& in,
           int64_t spillPoolBefore,
           uint64_t spillCumulativeBefore) {
          EXPECT_EQ(in.tail, nullptr);
          EXPECT_EQ(
              memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
          EXPECT_EQ(
              memory::spillMemoryPool()->stats().cumulativeBytes,
              spillCumulativeBefore);
          EXPECT_GT(in.cells->bytes(0, 0), 4u);
        });
  }

  // 3c. Mixed fit + full-cell (tailLeft == 0) overflow + cache-only overflow
  // + empty partition.
  {
    const auto rowType = ROW({{"k", BIGINT()}, {"d", DOUBLE()}});
    std::vector<uint32_t> pids;
    std::vector<int64_t> keys;
    std::vector<double> doubles;
    std::vector<std::vector<double>> expectedDoubles(4);
    const auto addRows = [&](uint32_t pid, uint32_t count) {
      for (uint32_t i = 0; i < count; ++i) {
        pids.push_back(pid);
        keys.push_back(static_cast<int64_t>(i));
        const double val = static_cast<double>(pid * 100 + i) + 0.5;
        doubles.push_back(val);
        expectedDoubles[pid].push_back(val);
      }
    };
    addRows(0, 18);
    addRows(1, 10);
    addRows(2, 3);

    auto batch = makeRowVector(
        {"k", "d"},
        {makeFlatVector<int64_t>(keys), makeFlatVector<double>(doubles)});
    runSealScenario(
        rowType,
        /*cellBytes=*/128,
        /*numPartitions=*/4,
        batch,
        std::move(pids),
        "tailMixedOverflow",
        /*expectOverflow=*/true,
        [&](const CellWindowInput& in,
            int64_t spillPoolBefore,
            uint64_t spillCumulativeBefore) {
          ASSERT_NE(in.tail, nullptr);
          EXPECT_GT(
              memory::spillMemoryPool()->stats().currentBytes, spillPoolBefore);
          EXPECT_GT(
              memory::spillMemoryPool()->stats().cumulativeBytes,
              spillCumulativeBefore);

          // pid 0: BIGINT fits in DataCells; DOUBLE fills 128 B cell and
          // overflows 16 B to tail.
          EXPECT_GT(in.cells->bytes(0, 0), 0u);
          EXPECT_EQ(in.tail->bytes(0, 0), 0u);
          EXPECT_EQ(in.cells->bytes(0, 1), 128u);
          EXPECT_EQ(in.tail->bytes(0, 1), 16u);

          // pid 1: both streams fit in DataCells.
          EXPECT_GT(in.cells->bytes(1, 0), 0u);
          EXPECT_EQ(in.tail->bytes(1, 0), 0u);
          EXPECT_EQ(in.cells->bytes(1, 1), 80u);
          EXPECT_EQ(in.tail->bytes(1, 1), 0u);

          // pid 2: cache-only, both streams overflow to tail.
          EXPECT_EQ(in.cells->bytes(2, 0), 0u);
          EXPECT_GT(in.tail->bytes(2, 0), 0u);
          EXPECT_EQ(in.cells->bytes(2, 1), 0u);
          EXPECT_EQ(in.tail->bytes(2, 1), 24u);

          // pid 3: empty partition.
          EXPECT_EQ(in.cells->bytes(3, 0), 0u);
          EXPECT_EQ(in.tail->bytes(3, 0), 0u);
          EXPECT_EQ(in.cells->bytes(3, 1), 0u);
          EXPECT_EQ(in.tail->bytes(3, 1), 0u);

          for (uint32_t pid : {0u, 1u, 2u}) {
            std::string raw;
            in.cells->scan(pid, 1, [&](const char* data, uint32_t bytes) {
              raw.append(data, bytes);
            });
            in.tail->scan(pid, 1, [&](const char* data, uint32_t bytes) {
              raw.append(data, bytes);
            });
            ASSERT_EQ(raw.size(), expectedDoubles[pid].size() * sizeof(double));
            std::vector<double> actual(expectedDoubles[pid].size());
            ::memcpy(actual.data(), raw.data(), raw.size());
            EXPECT_EQ(actual, expectedDoubles[pid]);
          }
        });
  }
}

TEST_F(CellWriterTest, rawPartitionLengthsReportLogicalColumnarBytes) {
  auto bitmapBytes = [](int64_t n) -> int64_t {
    return n == 0 ? 0 : (n + 7) / 8;
  };

  // 1. Tightly encoded integers (constant, bit-packed, and FOR-packed) must
  // report Cell's unencoded columnar size (values + unconditional validity
  // bitmaps), independent of compression codec and local vs RSS output.
  {
    constexpr int32_t kPartitions = 4;
    constexpr int32_t kBatchRows = 1024;
    constexpr int32_t kBatches = 4;
    ShuffleInput input;
    std::vector<int64_t> expectedRows(kPartitions, 0);
    for (int32_t b = 0; b < kBatches; ++b) {
      std::vector<int32_t> pids(kBatchRows);
      for (int32_t i = 0; i < kBatchRows; ++i) {
        // Leave partition 3 empty to verify empty partitions report 0.
        pids[i] = i % (kPartitions - 1);
        ++expectedRows[pids[i]];
      }
      input.pids.push_back(std::move(pids));
      input.data.push_back(makeRowVector(
          {"date_sk", "item_sk", "warehouse_sk", "qty"},
          {makeFlatVector<int32_t>(
               kBatchRows, [](auto row) { return 2451545 + (row % 7); }),
           makeFlatVector<int32_t>(
               kBatchRows, [](auto row) { return 100000 + (row % 256); }),
           makeFlatVector<int32_t>(kBatchRows, [](auto) { return 3; }),
           makeFlatVector<int32_t>(
               kBatchRows, [](auto row) { return row % 500; })}));
    }

    std::vector<int64_t> singlePayloadExpected(kPartitions, 0);
    int64_t expectedDataSize = 0;
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      const int64_t rows = expectedRows[pid];
      singlePayloadExpected[pid] =
          rows * 4 * static_cast<int64_t>(sizeof(int32_t)) +
          4 * bitmapBytes(rows);
      expectedDataSize += singlePayloadExpected[pid];
    }

    // Without mid-window seals, every partition is one payload with exact size.
    for (const bool rss : {false, true}) {
      for (const auto codec :
           {arrow::Compression::UNCOMPRESSED,
            arrow::Compression::LZ4_FRAME,
            arrow::Compression::ZSTD}) {
        SCOPED_TRACE((test::ShuffleOutput{rss, codec}.toString()));
        const auto written = test::writeShuffle(
            writerOptions(kPartitions, rss, codec), input, pool());
        EXPECT_EQ(written.metrics.rawPartitionLengths, singlePayloadExpected);
        EXPECT_EQ(written.metrics.dataSize, expectedDataSize);
        // Cell bit-packing/FOR/const shrinks the wire representation well below
        // the unencoded logical size even without a block compression codec.
        EXPECT_LT(written.metrics.totalBytesWritten, expectedDataSize / 2);
      }
    }

    // With forced mid-window spills and partial partition seals, sizes remain
    // codec-independent and bounded by per-payload bitmap rounding.
    for (const bool rss : {false, true}) {
      std::vector<int64_t> sealedRaw;
      for (const auto codec :
           {arrow::Compression::UNCOMPRESSED,
            arrow::Compression::LZ4_FRAME,
            arrow::Compression::ZSTD}) {
        SCOPED_TRACE((test::ShuffleOutput{rss, codec}.toString()));
        auto options = writerOptions(kPartitions, rss, codec);
        options.cellOptions.cellSpillMinBytes = 4096;
        options.cellOptions.cellSpillBytesPerStream = 256;
        options.cellOptions.partitionSealBytes = 4096;
        const auto written = test::writeShuffle(options, input, pool());
        if (sealedRaw.empty()) {
          sealedRaw = written.metrics.rawPartitionLengths;
        } else {
          EXPECT_EQ(written.metrics.rawPartitionLengths, sealedRaw);
        }
        EXPECT_EQ(written.metrics.rawPartitionLengths[3], 0);
        for (int32_t pid = 0; pid < kPartitions - 1; ++pid) {
          EXPECT_GE(
              written.metrics.rawPartitionLengths[pid],
              singlePayloadExpected[pid]);
          EXPECT_LE(
              written.metrics.rawPartitionLengths[pid],
              singlePayloadExpected[pid] + 4 * written.metrics.spillCount);
        }
        EXPECT_LT(written.metrics.totalBytesWritten, expectedDataSize / 2);
      }
    }
  }

  // 2. Wide 20-column non-null INT schema (1 row): reports pure columnar data
  // + validity bitmaps (20 * (4 + 1) = 100 B), excluding any framing header.
  {
    constexpr int32_t kCols = 20;
    std::vector<std::string> names;
    std::vector<VectorPtr> children;
    names.reserve(kCols);
    children.reserve(kCols);
    for (int32_t c = 0; c < kCols; ++c) {
      names.push_back(fmt::format("c{}", c));
      children.push_back(makeFlatVector<int32_t>({c}));
    }
    ShuffleInput input;
    input.pids.push_back({0});
    input.data.push_back(makeRowVector(std::move(names), std::move(children)));
    const auto written = test::writeShuffle(
        writerOptions(
            /*numPartitions=*/2, /*rss=*/false, arrow::Compression::LZ4_FRAME),
        input,
        pool());
    EXPECT_EQ(
        written.metrics.rawPartitionLengths, (std::vector<int64_t>{100, 0}));
    EXPECT_EQ(written.metrics.dataSize, 100);
  }

  // 3. Dictionary-encoded vs plain strings must report identical logical sizes
  // (rows * 4 + raw string bytes + ceil(rows / 8)).
  {
    constexpr int32_t kPartitions = 3;
    constexpr int32_t kRows = 1024;
    // 4 * (1 + 12) = 52B <= kDictSerializedBudget (63B).
    static constexpr const char* kDictValues[] = {
        "region_na_01", "region_eu_02", "region_ap_03", "region_la_04"};
    ShuffleInput input;
    std::vector<int32_t> pids(kRows);
    std::vector<int64_t> rowCounts(kPartitions, 0);
    std::vector<int64_t> expectedRaw(kPartitions, 0);
    std::vector<std::string> strings(kRows);
    for (int32_t i = 0; i < kRows; ++i) {
      const int32_t pid = i % kPartitions;
      pids[i] = pid;
      strings[i] = kDictValues[i % 4];
      ++rowCounts[pid];
      expectedRaw[pid] += static_cast<int64_t>(sizeof(uint32_t)) +
          static_cast<int64_t>(strings[i].size());
    }
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      expectedRaw[pid] += bitmapBytes(rowCounts[pid]);
    }
    input.pids.push_back(std::move(pids));
    input.data.push_back(
        makeRowVector({"region"}, {makeFlatVector<std::string>(strings)}));

    for (const bool dictEnabled : {true, false}) {
      SCOPED_TRACE(fmt::format("dictEnabled={}", dictEnabled));
      auto options = writerOptions(
          kPartitions, /*rss=*/false, arrow::Compression::UNCOMPRESSED);
      options.cellOptions.enableStringDictionary = dictEnabled;
      const auto written = test::writeShuffle(options, input, pool());
      EXPECT_EQ(written.metrics.rawPartitionLengths, expectedRaw);
      if (dictEnabled) {
        EXPECT_GT(written.metrics.dictionaryMatchedRows, 0);
        EXPECT_LT(
            written.metrics.totalBytesWritten, written.metrics.dataSize / 2);
      }
    }
  }

  // 4. Null-distribution independence & all primitive types + empty partition.
  {
    // 4a. [true, null] routed to [0, 1]: both partitions count 1B value +
    // 1B unconditional validity bitmap = [2, 2].
    ShuffleInput splitNullInput;
    splitNullInput.pids.push_back({0, 1});
    splitNullInput.data.push_back(makeRowVector(
        {"flag"}, {makeNullableFlatVector<bool>({true, std::nullopt})}));
    for (const bool rss : {false, true}) {
      SCOPED_TRACE(rss ? "rss-split-null" : "local-split-null");
      const auto written = test::writeShuffle(
          writerOptions(
              /*numPartitions=*/2, rss, arrow::Compression::LZ4_FRAME),
          splitNullInput,
          pool());
      EXPECT_EQ(
          written.metrics.rawPartitionLengths, (std::vector<int64_t>{2, 2}));
      EXPECT_EQ(written.metrics.dataSize, 4);
    }

    // 4b. All 11 primitive types (including mixed nulls, all-null, and empty
    // partition 3) verified against the exact formula.
    constexpr int32_t kPartitions = 4;
    constexpr int32_t kRows = 512;
    ShuffleInput input;
    std::vector<int32_t> pids(kRows);
    std::vector<int64_t> rowCounts(kPartitions, 0);
    std::vector<int64_t> varBytes(kPartitions, 0);
    auto isSomeNull = [](vector_size_t row) { return row % 7 == 0; };
    for (int32_t i = 0; i < kRows; ++i) {
      // Partition 3 stays empty.
      const int32_t pid = i % 3;
      pids[i] = pid;
      ++rowCounts[pid];
      if (!isSomeNull(i)) {
        varBytes[pid] += (i % 2 == 0) ? 5 : 10;
      }
    }
    std::vector<int64_t> expectedRaw(kPartitions, 0);
    int64_t expectedDataSize = 0;
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      const int64_t n = rowCounts[pid];
      // Fixed + length bytes per row: i8(1) + i16(2) + i32(4) + i64(8) +
      // f32(4) + f64(8) + dec128(16) + ts(16) + str_len(4) + all_null_i32(4)
      // = 67; plus 1 bool value bitmap + 11 validity bitmaps = 12 bitmaps.
      expectedRaw[pid] = 67 * n + 12 * bitmapBytes(n) + varBytes[pid];
      expectedDataSize += expectedRaw[pid];
    }
    input.pids.push_back(std::move(pids));
    input.data.push_back(makeRowVector(
        {"b",
         "i8",
         "i16",
         "i32",
         "i64",
         "f32",
         "f64",
         "dec128",
         "ts",
         "str",
         "all_null"},
        {makeFlatVector<bool>(
             kRows, [](auto r) { return (r & 1) != 0; }, isSomeNull),
         makeFlatVector<int8_t>(
             kRows, [](auto r) { return static_cast<int8_t>(r); }),
         makeFlatVector<int16_t>(
             kRows, [](auto r) { return static_cast<int16_t>(r); }, isSomeNull),
         makeFlatVector<int32_t>(kRows, [](auto r) { return r; }),
         makeFlatVector<int64_t>(kRows, [](auto r) { return r * 100LL; }),
         makeFlatVector<float>(
             kRows, [](auto r) { return static_cast<float>(r); }),
         makeFlatVector<double>(
             kRows, [](auto r) { return static_cast<double>(r); }),
         makeFlatVector<int128_t>(
             kRows,
             [](auto r) { return static_cast<int128_t>(r); },
             nullptr,
             DECIMAL(38, 2)),
         makeFlatVector<Timestamp>(
             kRows, [](auto r) { return Timestamp(1700000000 + r, r * 1000); }),
         makeFlatVector<StringView>(
             kRows,
             [](auto r) {
               return (r % 2 == 0) ? StringView("alpha")
                                   : StringView("beta_gamma");
             },
             isSomeNull),
         makeAllNullFlatVector<int32_t>(kRows)}));

    for (const bool rss : {false, true}) {
      SCOPED_TRACE(rss ? "rss-primitives" : "local-primitives");
      const auto written = test::writeShuffle(
          writerOptions(kPartitions, rss, arrow::Compression::LZ4_FRAME),
          input,
          pool());
      EXPECT_EQ(written.metrics.rawPartitionLengths, expectedRaw);
      EXPECT_EQ(written.metrics.dataSize, expectedDataSize);
      EXPECT_EQ(written.metrics.rawPartitionLengths[3], 0);
    }
  }

  // 5. Cross-seal BOOLEAN rounding: bit-packed values and validity bitmaps
  // round up per sealed/finalized payload across both local and RSS outputs.
  // 67 + 5 = 72 rows: single payload = 2 * ceil(72 / 8) = 18 B; sealing after
  // 67 rows (flushes >= 1 cell so partitionSealBytes = 1 seals) gives
  // 2 * ceil(67 / 8) + 2 * ceil(5 / 8) = 18 + 2 = 20 B.
  {
    ShuffleInput input;
    input.pids.push_back(std::vector<int32_t>(67, 0));
    input.data.push_back(makeRowVector(
        {"b"},
        {makeFlatVector<bool>(67, [](auto r) { return (r & 1) != 0; })}));
    input.pids.push_back(std::vector<int32_t>(5, 0));
    input.data.push_back(makeRowVector(
        {"b"}, {makeFlatVector<bool>(5, [](auto r) { return (r & 1) == 0; })}));

    for (const bool rss : {false, true}) {
      SCOPED_TRACE(rss ? "rss-bool-seal" : "local-bool-seal");
      auto singleOpts = writerOptions(
          /*numPartitions=*/1, rss, arrow::Compression::UNCOMPRESSED);
      singleOpts.cellOptions.partitionSealBytes = 1LL << 30;
      const auto single = test::writeShuffle(singleOpts, input, pool());
      EXPECT_EQ(single.metrics.spillCount, 0);
      EXPECT_EQ(single.metrics.rawPartitionLengths, (std::vector<int64_t>{18}));

      auto sealedOpts = writerOptions(
          /*numPartitions=*/1, rss, arrow::Compression::UNCOMPRESSED);
      sealedOpts.cellOptions.partitionSealBytes = 1;
      const auto sealed = test::writeShuffle(sealedOpts, input, pool());
      EXPECT_GE(sealed.metrics.spillCount, 1);
      EXPECT_EQ(sealed.metrics.rawPartitionLengths, (std::vector<int64_t>{20}));
    }
  }

  // 6. Nested columns: native nested counts flattened length + child columns,
  // while adapter mode counts the DenseRow-packed VARBINARY column.
  {
    // 6a. Non-empty native ARRAY<VARCHAR>.
    constexpr int32_t kPartitions = 2;
    constexpr int32_t kRows = 64;
    ShuffleInput input;
    std::vector<int32_t> pids(kRows);
    std::vector<std::vector<std::string>> arrays(kRows);
    std::vector<int64_t> rowCounts(kPartitions, 0);
    for (int32_t i = 0; i < kRows; ++i) {
      const int32_t pid = i % kPartitions;
      pids[i] = pid;
      ++rowCounts[pid];
      arrays[i] = {"tag_0", "tag_1", "tag_2"};
    }
    std::vector<int64_t> expectedRaw(kPartitions, 0);
    for (int32_t pid = 0; pid < kPartitions; ++pid) {
      const int64_t rows = rowCounts[pid];
      const int64_t elems = rows * 3;
      // Physical columns: id (INT), tags length (INT), tags elements (VARCHAR).
      expectedRaw[pid] = rows * 4 + bitmapBytes(rows) + rows * 4 +
          bitmapBytes(rows) + elems * (4 + 5) + bitmapBytes(elems);
    }
    input.pids.push_back(std::move(pids));
    input.data.push_back(makeRowVector(
        {"id", "tags"},
        {makeFlatVector<int32_t>(kRows, [](auto r) { return r; }),
         makeArrayVector<std::string>(arrays)}));

    for (const bool rss : {false, true}) {
      for (const auto codec :
           {arrow::Compression::UNCOMPRESSED, arrow::Compression::LZ4_FRAME}) {
        SCOPED_TRACE((test::ShuffleOutput{rss, codec}.toString()));
        auto options = writerOptions(kPartitions, rss, codec);
        options.cellOptions.nativeNestedTypes = true;
        const auto written = test::writeShuffle(options, input, pool());
        EXPECT_EQ(written.metrics.rawPartitionLengths, expectedRaw);
        EXPECT_EQ(written.metrics.dataSize, expectedRaw[0] + expectedRaw[1]);
      }
    }

    // 6b. 1-row empty ARRAY<INT>: native counts only the non-empty length
    // column (4 B + 1 B validity = 5 B); adapter counts the DenseRow-packed
    // VARBINARY column (4 B length + DenseRow bytes + 1 B validity), both
    // codec-independent.
    ShuffleInput emptyArrayInput;
    emptyArrayInput.pids.push_back({0});
    emptyArrayInput.data.push_back(
        makeRowVector({"arr"}, {makeArrayVector<int32_t>({{}})}));
    int64_t adapterBytes = 0;
    for (const auto codec :
         {arrow::Compression::UNCOMPRESSED, arrow::Compression::LZ4_FRAME}) {
      auto nativeOpts =
          writerOptions(/*numPartitions=*/1, /*rss=*/false, codec);
      nativeOpts.cellOptions.nativeNestedTypes = true;
      const auto nativeWritten =
          test::writeShuffle(nativeOpts, emptyArrayInput, pool());
      EXPECT_EQ(
          nativeWritten.metrics.rawPartitionLengths, (std::vector<int64_t>{5}));

      auto adapterOpts =
          writerOptions(/*numPartitions=*/1, /*rss=*/false, codec);
      adapterOpts.cellOptions.nativeNestedTypes = false;
      const auto adapterWritten =
          test::writeShuffle(adapterOpts, emptyArrayInput, pool());
      ASSERT_EQ(adapterWritten.metrics.rawPartitionLengths.size(), 1);
      if (adapterBytes == 0) {
        adapterBytes = adapterWritten.metrics.rawPartitionLengths[0];
        EXPECT_GT(adapterBytes, 5);
      } else {
        EXPECT_EQ(adapterWritten.metrics.rawPartitionLengths[0], adapterBytes);
      }
    }
  }

  // 7. Composite row batches exclude the 22-byte kRowBlockHeaderBytes wire
  // block header and report identical rawPartitionLengths across codecs.
  {
    constexpr int32_t kPartitions = 2;
    constexpr int32_t kRows = 16;
    ShuffleInput input;
    std::vector<int32_t> pids(kRows);
    for (int32_t i = 0; i < kRows; ++i) {
      pids[i] = i % kPartitions;
    }
    input.pids.push_back(std::move(pids));
    input.data.push_back(makeRowVector(
        {"k", "s"},
        {makeFlatVector<int64_t>(kRows, [](auto r) { return r; }),
         makeFlatVector<std::string>(
             kRows, [](auto r) { return fmt::format("row_{}", r); })}));
    const auto compositeBatch = [&](size_t batch) -> RowVectorPtr {
      return test::makeComposite(input.pids[batch], input.data[batch], pool());
    };
    for (const bool rss : {false, true}) {
      const auto uncompressed = test::writeShuffle(
          writerOptions(kPartitions, rss, arrow::Compression::UNCOMPRESSED),
          input,
          pool(),
          compositeBatch);
      const auto compressed = test::writeShuffle(
          writerOptions(kPartitions, rss, arrow::Compression::LZ4_FRAME),
          input,
          pool(),
          compositeBatch);
      EXPECT_EQ(
          compressed.metrics.rawPartitionLengths,
          uncompressed.metrics.rawPartitionLengths);
      for (int32_t pid = 0; pid < kPartitions; ++pid) {
        // Each partition holds one uncompressed composite block, so wire bytes
        // exceed raw framed-row bytes by exactly kRowBlockHeaderBytes.
        EXPECT_EQ(
            uncompressed.metrics.rawPartitionLengths[pid],
            uncompressed.metrics.partitionLengths[pid] -
                static_cast<int64_t>(kRowBlockHeaderBytes));
      }
    }
  }
}

} // namespace
} // namespace bytedance::bolt::shuffle::sparksql::cell
