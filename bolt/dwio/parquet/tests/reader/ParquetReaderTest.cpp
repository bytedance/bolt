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

#include "bolt/common/base/SparkCompatibility.h"

#include <type/HugeInt.h>
#include <type/Type.h>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <random>
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/core/QueryCtx.h"
#include "bolt/dwio/common/DirectBufferedInput.h"
#include "bolt/dwio/parquet/reader/ParquetReader.h"
#include "bolt/dwio/parquet/reader/RepeatedColumnReader.h"
#include "bolt/dwio/parquet/tests/ParquetTestBase.h"
#include "bolt/dwio/parquet/writer/Writer.h"
#include "bolt/exec/tests/utils/TempFilePath.h"
#include "bolt/expression/Expr.h"
#include "bolt/expression/ExprToSubfieldFilter.h"
#include "bolt/expression/StringWriter.h"
#include "bolt/expression/UdfTypeResolver.h"
#include "bolt/functions/prestosql/registration/RegistrationFunctions.h"
#include "bolt/functions/sparksql/VariantEncoding.h"
#include "bolt/functions/sparksql/VariantFunctions.h"
#include "bolt/vector/BaseVector.h"
#include "bolt/vector/DictionaryVector.h"
#include "bolt/vector/LazyVector.h"
#include "bolt/vector/VariantVector.h"
#include "bolt/vector/tests/utils/VectorMaker.h"

#include "bolt/dwio/parquet/encryption/KmsClient.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::common;
using namespace bytedance::bolt::dwio::common;
using namespace bytedance::bolt::parquet;

using bytedance::bolt::test::emptyArray;

namespace {
std::string getVariantFixturePath(const std::string& fileName) {
  const std::filesystem::path cwd = std::filesystem::current_path();
  const std::filesystem::path sourceDir =
      std::filesystem::path(__FILE__).parent_path();

  const std::filesystem::path candidates[] = {
      // Standard test layout in build tree.
      cwd / "../examples" / fileName,
      // Some builds may copy fixtures next to the test binary.
      cwd / fileName,
      // Fallback to source tree (works when build tree doesn't copy the file).
      sourceDir / "../examples" / fileName,
  };

  for (const auto& p : candidates) {
    std::error_code ec;
    if (std::filesystem::exists(p, ec) && !ec) {
      return std::filesystem::absolute(p).string();
    }
  }

  BOLT_FAIL(
      "VARIANT fixture not found: {}, cwd: {}, source: {}",
      fileName,
      cwd.string(),
      sourceDir.string());
}

template <typename T>
T readHookValue(const void* value) {
  return *reinterpret_cast<const T*>(value);
}

template <>
std::string readHookValue<std::string>(const void* value) {
  return std::string(*reinterpret_cast<const folly::StringPiece*>(value));
}

template <typename T>
class CollectValueHook : public ValueHook {
 public:
  explicit CollectValueHook(vector_size_t size)
      : values_(size), present_(size, false) {}

  void addValue(vector_size_t row, const void* value) override {
    present_[row] = true;
    values_[row] = readHookValue<T>(value);
  }

  const std::vector<T>& values() const {
    return values_;
  }

  const std::vector<bool>& present() const {
    return present_;
  }

 private:
  std::vector<T> values_;
  std::vector<bool> present_;
};

BaseVector* loadedChildAt(RowVector* row, vector_size_t index) {
  return row->childAt(index)->loadedVector();
}

template <typename T>
FlatVector<T>* loadedFlatChildAt(RowVector* row, vector_size_t index) {
  return loadedChildAt(row, index)->asFlatVector<T>();
}

} // namespace

namespace bytedance::bolt::parquet {
struct PageReaderTestPeer {
  static BufferPtr setAndTakeDecompressedBuffer(
      PageReader& reader,
      const std::string& payload) {
    setBuffer<char>(reader.decompressedData_, reader, payload);
    return reader.takeOwnedPageBuffer(
        reader.decompressedData_->as<char>(), payload.size());
  }

  static BufferPtr setAndTakeDecryptionBuffer(
      PageReader& reader,
      const std::string& payload) {
    setBuffer<uint8_t>(reader.decryptionBuffer_, reader, payload);
    return reader.takeOwnedPageBuffer(
        reader.decryptionBuffer_->as<char>(), payload.size());
  }

  static bool hasDecompressedBuffer(const PageReader& reader) {
    return reader.decompressedData_ != nullptr;
  }

  static bool hasDecryptionBuffer(const PageReader& reader) {
    return reader.decryptionBuffer_ != nullptr;
  }

  static BufferPtr
  takeOwnedPageBuffer(PageReader& reader, const char* data, size_t size) {
    return reader.takeOwnedPageBuffer(data, size);
  }

 private:
  template <typename T>
  static void
  setBuffer(BufferPtr& buffer, PageReader& reader, const std::string& payload) {
    buffer = AlignedBuffer::allocate<T>(payload.size(), &reader.pool_);
    memcpy(buffer->asMutable<char>(), payload.data(), payload.size());
    buffer->setSize(payload.size());
  }
};
} // namespace bytedance::bolt::parquet

namespace {
class CountingReadFile final : public ReadFile {
 public:
  explicit CountingReadFile(std::shared_ptr<ReadFile> file)
      : file_(std::move(file)) {}

  std::string_view pread(uint64_t offset, uint64_t length, void* buffer)
      const override {
    ++readCalls_;
    readBytes_ += length;
    return file_->pread(offset, length, buffer);
  }

  uint64_t preadv(
      uint64_t offset,
      const std::vector<folly::Range<char*>>& buffers) const override {
    ++readCalls_;
    for (const auto& buffer : buffers) {
      readBytes_ += buffer.size();
    }
    return file_->preadv(offset, buffers);
  }

  void preadv(
      folly::Range<const common::Region*> regions,
      folly::Range<folly::IOBuf*> iobufs) const override {
    ++readCalls_;
    for (const auto& region : regions) {
      readBytes_ += region.length;
    }
    file_->preadv(regions, iobufs);
  }

  uint64_t size() const override {
    return file_->size();
  }

  uint64_t memoryUsage() const override {
    return file_->memoryUsage();
  }

  bool shouldCoalesce() const override {
    return file_->shouldCoalesce();
  }

  std::string getName() const override {
    return file_->getName();
  }

  uint64_t getNaturalReadSize() const override {
    return file_->getNaturalReadSize();
  }

  void resetCounts() {
    readCalls_ = 0;
    readBytes_ = 0;
  }

  uint64_t readCalls() const {
    return readCalls_;
  }

  uint64_t readBytes() const {
    return readBytes_;
  }

 private:
  const std::shared_ptr<ReadFile> file_;
  mutable std::atomic<uint64_t> readCalls_{0};
  mutable std::atomic<uint64_t> readBytes_{0};
};

class CountingBufferedInput final : public BufferedInput {
 public:
  CountingBufferedInput(
      std::shared_ptr<ReadFile> file,
      memory::MemoryPool& pool,
      std::shared_ptr<std::atomic<uint64_t>> pairCalls)
      : BufferedInput(std::move(file), pool),
        pairCalls_(std::move(pairCalls)) {}

  CountingBufferedInput(
      std::shared_ptr<ReadFileInputStream> input,
      memory::MemoryPool& pool,
      std::shared_ptr<std::atomic<uint64_t>> pairCalls)
      : BufferedInput(std::move(input), pool),
        pairCalls_(std::move(pairCalls)) {}

  SeekableInputStreamPair enqueuePair(
      Region region,
      const StreamIdentifier* streamId = nullptr) override {
    ++*pairCalls_;
    return BufferedInput::enqueuePair(region, streamId);
  }

  std::unique_ptr<BufferedInput> clone() const override {
    return std::make_unique<CountingBufferedInput>(input_, pool_, pairCalls_);
  }

 private:
  const std::shared_ptr<std::atomic<uint64_t>> pairCalls_;
};

} // namespace

class ParquetReaderTest : public ParquetTestBase {
 public:
  static constexpr vector_size_t kFusedLevelConversionRows = 12'000;
  static constexpr uint32_t kFusedLevelConversionSeed = 20260730;

  std::shared_ptr<exec::test::TempFilePath> writeTempParquet(
      const std::vector<RowVectorPtr>& data,
      bytedance::bolt::parquet::WriterOptions options = {}) {
    BOLT_CHECK_GT(data.size(), 0);

    auto tempFile = exec::test::TempFilePath::create();
    auto writeFile =
        std::make_unique<LocalWriteFile>(tempFile->getPath(), true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), tempFile->getPath());
    options.memoryPool = rootPool_.get();

    auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
        std::move(sink), options, asRowType(data[0]->type()));
    for (const auto& batch : data) {
      writer->write(batch);
    }
    writer->close();
    return tempFile;
  }

  std::unique_ptr<dwio::common::RowReader> createRowReaderFromPath(
      const std::string& path,
      const RowTypePtr& rowType) {
    bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    auto reader = createReader(path, readerOptions);

    RowReaderOptions rowReaderOpts;
    rowReaderOpts.select(
        std::make_shared<bytedance::bolt::dwio::common::ColumnSelector>(
            rowType, rowType->names()));
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    return reader->createRowReader(rowReaderOpts);
  }

  std::unique_ptr<dwio::common::RowReader> createRowReader(
      const std::string& fileName,
      const RowTypePtr& rowType) {
    return createRowReaderFromPath(getExampleFilePath(fileName), rowType);
  }

  void assertReadWithExpected(
      const std::string& fileName,
      const RowTypePtr& rowType,
      const RowVectorPtr& expected) {
    auto rowReader = createRowReader(fileName, rowType);
    assertReadWithReaderAndExpected(rowType, *rowReader, expected, *pool_);
  }

  void assertReadWithFilters(
      const std::string& fileName,
      const RowTypePtr& fileSchema,
      FilterMap filters,
      const RowVectorPtr& expected) {
    const auto filePath(getExampleFilePath(fileName));
    bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
    auto reader = createReader(filePath, readerOpts);
    assertReadWithReaderAndFilters(
        std::move(reader), fileName, fileSchema, std::move(filters), expected);
  }

  RowVectorPtr makeFusedLevelConversionData() {
    std::mt19937 rng(kFusedLevelConversionSeed);
    std::uniform_int_distribution<int32_t> lengthDist(0, 12);
    std::vector<int32_t> arrayLengths(kFusedLevelConversionRows);
    std::vector<int32_t> mapLengths(kFusedLevelConversionRows);
    for (vector_size_t row = 0; row < kFusedLevelConversionRows; ++row) {
      arrayLengths[row] = lengthDist(rng);
      mapLengths[row] = lengthDist(rng);
    }

    auto arrays = makeArrayVector<int64_t>(
        kFusedLevelConversionRows,
        [&](vector_size_t row) {
          return row % 17 == 0 || row % 13 == 0 ? 0 : arrayLengths[row];
        },
        [&](vector_size_t row, vector_size_t index) {
          return static_cast<int64_t>(row) * 100 + index;
        },
        [&](vector_size_t row) { return row % 17 == 0 || row % 13 == 0; });
    auto maps = vectorMaker_.mapVector<int32_t, int64_t>(
        kFusedLevelConversionRows,
        [&](vector_size_t row) {
          return row % 19 == 0 || row % 11 == 0 ? 0 : mapLengths[row];
        },
        [&](vector_size_t row, vector_size_t index) {
          return static_cast<int32_t>(index);
        },
        [&](vector_size_t row, vector_size_t index) {
          return static_cast<int64_t>(row) * 1000 + index;
        },
        [&](vector_size_t row) { return row % 19 == 0 || row % 11 == 0; });

    auto arrayStruct = makeRowVector(
        std::vector<std::string>{"items"},
        std::vector<VectorPtr>{arrays},
        [&](vector_size_t row) { return row % 13 == 0; });
    auto mapStruct = makeRowVector(
        std::vector<std::string>{"items"},
        std::vector<VectorPtr>{maps},
        [&](vector_size_t row) { return row % 11 == 0; });
    return makeRowVector(
        std::vector<std::string>{"id", "array_struct", "map_struct"},
        std::vector<VectorPtr>{
            makeFlatVector<int64_t>(
                kFusedLevelConversionRows,
                [](vector_size_t row) { return row; }),
            arrayStruct,
            mapStruct});
  }

  std::shared_ptr<exec::test::TempFilePath> writeFusedLevelConversionData(
      const RowVectorPtr& data) {
    auto file = exec::test::TempFilePath::create();
    auto localWriteFile =
        std::make_unique<LocalWriteFile>(file->path, true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(localWriteFile), file->path);
    bytedance::bolt::parquet::WriterOptions options;
    options.memoryPool = rootPool_.get();
    options.dataPageSize = 4 * 1024;
    bytedance::bolt::parquet::Writer writer(
        std::move(sink), options, asRowType(data->type()));
    writer.write(data);
    writer.close();
    return file;
  }

  std::unique_ptr<dwio::common::RowReader> makeFusedLevelConversionReader(
      const std::string& filePath,
      const RowVectorPtr& data,
      std::shared_ptr<ScanSpec> scanSpec = nullptr) {
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    auto reader = createReader(filePath, readerOptions);
    auto rowReaderOptions = getReaderOpts(asRowType(data->type()));
    rowReaderOptions.setScanSpec(
        scanSpec ? std::move(scanSpec) : makeScanSpec(asRowType(data->type())));
    return reader->createRowReader(rowReaderOptions);
  }

  void testNestedRowsOverMap(int32_t streamingWindowSize) {
    constexpr vector_size_t kSize = 5;
    auto maps = vectorMaker_.mapVector<int32_t, int64_t>(
        kSize,
        [](auto row) {
          if (row == 3) {
            return 0;
          }
          return row == 4 ? 2 : 1;
        },
        [](auto row, auto index) { return row * 10 + index; },
        [](auto row, auto index) { return row * 100 + index; },
        [](auto row) { return row == 2; });
    auto inner =
        makeRowVector({"entries"}, {maps}, [](auto row) { return row == 1; });
    auto outer =
        makeRowVector({"inner"}, {inner}, [](auto row) { return row == 0; });
    auto data = makeRowVector({"outer"}, {outer});
    auto rowType = asRowType(data->type());

    for (const auto pageVersion :
         {bytedance::bolt::parquet::arrow::ParquetDataPageVersion::V1,
          bytedance::bolt::parquet::arrow::ParquetDataPageVersion::V2}) {
      SCOPED_TRACE(fmt::format(
          "windowSize={} pageVersion={}",
          streamingWindowSize,
          static_cast<int32_t>(pageVersion)));
      bytedance::bolt::parquet::WriterOptions writerOptions;
      writerOptions.enableDictionary = false;
      writerOptions.dataPageVersion = pageVersion;
      auto file = writeTempParquet({data}, writerOptions);

      dwio::common::ReaderOptions readerOptions{leafPool_.get()};
      auto reader = createReader(file->getPath(), readerOptions);
      auto rowReaderOptions = getReaderOpts(rowType);
      rowReaderOptions.setScanSpec(makeScanSpec(rowType));
      rowReaderOptions.setParquetRepDefStreamingWindowSize(streamingWindowSize);
      auto rowReader = reader->createRowReader(rowReaderOptions);

      assertReadWithReaderAndExpected(rowType, *rowReader, data, *leafPool_);
    }
  }
};

TEST_F(ParquetReaderTest, parseDecimal) {
  // decimal_int96.parquet holds one column (s: Decimal(28, 10))
  const std::string sample(getExampleFilePath("decimal_int96.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto schema = ROW({"s"}, {DECIMAL(28, 10)});
  auto rowReaderOpts = getReaderOpts(schema);
  auto scanSpec = makeScanSpec(schema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(schema, 1, leafPool_.get());
  rowReader->next(6, result);
  auto decimals = result->as<RowVector>();
  auto a = loadedFlatChildAt<int128_t>(decimals, 0)->rawValues();
  EXPECT_EQ(a[0], 64830000);
}

TEST_F(ParquetReaderTest, decimalReaderCastValueFilters) {
  auto data = makeRowVector(
      {"c0"},
      {makeNullableFlatVector<int64_t>(
          {100, 200, std::nullopt}, DECIMAL(13, 10))});
  bytedance::bolt::parquet::WriterOptions writerOptions;
  writerOptions.enableDictionary = false;
  auto file = writeTempParquet({data}, writerOptions);

  auto createFilteredReader = [&](const TypePtr& requestedType,
                                  std::unique_ptr<Filter> filter) {
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    auto reader = createReader(file->getPath(), readerOptions);
    auto requestedSchema = ROW({"c0"}, {requestedType});
    auto rowReaderOptions = getReaderOpts(requestedSchema);
    rowReaderOptions.setDisableFloatingPointToVarcharMetadataFilter(true);
    auto scanSpec = makeScanSpec(requestedSchema);
    scanSpec->getOrCreateChild(Subfield("c0"))->setFilter(std::move(filter));
    rowReaderOptions.setScanSpec(scanSpec);
    return reader->createRowReader(rowReaderOptions);
  };

  // Precision-only widening keeps the scale and physical representation, so
  // the pushed filter remains valid.
  auto rowReader =
      createFilteredReader(DECIMAL(15, 10), exec::equal(int64_t{100}));
  auto result = BaseVector::create(ROW({"c0"}, {DECIMAL(15, 10)}), 0, pool());
  EXPECT_EQ(rowReader->next(10, result), 3);
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(
      loadedFlatChildAt<int64_t>(result->as<RowVector>(), 0)->valueAt(0), 100);

  // A value-dependent long-decimal filter must not reach short-decimal data.
  BOLT_ASSERT_THROW(
      createFilteredReader(DECIMAL(28, 10), exec::equalHugeint(int128_t{100})),
      "Cannot apply HUGEINT filter to physical BIGINT Parquet column c0");

  // Value-independent filters remain safe across short-to-long widening.
  rowReader = createFilteredReader(DECIMAL(28, 10), exec::isNull());
  result = BaseVector::create(ROW({"c0"}, {DECIMAL(28, 10)}), 0, pool());
  EXPECT_EQ(rowReader->next(10, result), 3);
  ASSERT_EQ(result->size(), 1);
  EXPECT_TRUE(result->as<RowVector>()->childAt(0)->isNullAt(0));

  // Filters added after construction are validated when caches are reset.
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(file->getPath(), readerOptions);
  auto requestedSchema = ROW({"c0"}, {DECIMAL(28, 10)});
  auto rowReaderOptions = getReaderOpts(requestedSchema);
  rowReaderOptions.setDisableFloatingPointToVarcharMetadataFilter(true);
  auto scanSpec = makeScanSpec(requestedSchema);
  rowReaderOptions.setScanSpec(scanSpec);
  rowReader = reader->createRowReader(rowReaderOptions);
  scanSpec->getOrCreateChild(Subfield("c0"))
      ->setFilter(exec::equalHugeint(int128_t{100}));
  BOLT_ASSERT_THROW(
      rowReader->resetFilterCaches(),
      "Cannot apply HUGEINT filter to physical BIGINT Parquet column c0");
}

TEST_F(ParquetReaderTest, decimalReaderCastOnEmptyFile) {
  auto fileSchema = ROW({"c0"}, {DECIMAL(10, 2)});
  auto emptyData = std::static_pointer_cast<RowVector>(
      BaseVector::create(fileSchema, 0, pool()));
  auto file = writeTempParquet({emptyData});

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(file->getPath(), readerOptions);
  auto requestedSchema = ROW({"c0"}, {DECIMAL(15, 4)});
  auto rowReaderOptions = getReaderOpts(requestedSchema);
  auto scanSpec = makeScanSpec(requestedSchema);
  rowReaderOptions.setScanSpec(scanSpec);

  BOLT_ASSERT_THROW(
      reader->createRowReader(rowReaderOptions),
      "Only same-scale decimal precision widening is supported");
}

TEST_F(ParquetReaderTest, varcharFilterAppliedOnlyForStringLogicalType) {
  const std::string sample(getExampleFilePath("nation.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto schema = ROW({"nationkey", "name"}, {BIGINT(), VARCHAR()});
  auto rowReaderOpts = getReaderOpts(schema);
  auto scanSpec = makeScanSpec(schema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto nameSpec = scanSpec->childByName("name");
  ASSERT_TRUE(nameSpec != nullptr);
  EXPECT_EQ(nameSpec->logicalTypeName(), "STRING");
}
TEST_F(ParquetReaderTest, varcharSkipFilterWhenLogicalTypeMissing) {
  const std::string sample(getExampleFilePath("sample.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto schema = sampleSchema();
  auto rowReaderOpts = getReaderOpts(schema);
  auto scanSpec = makeScanSpec(schema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto a = scanSpec->childByName("a");
  auto b = scanSpec->childByName("b");
  ASSERT_TRUE(a != nullptr);
  ASSERT_TRUE(b != nullptr);
  EXPECT_TRUE(a->logicalTypeName().empty());
  EXPECT_TRUE(b->logicalTypeName().empty());
}
TEST_F(ParquetReaderTest, varcharFilterAppliedForStringLogicalType) {
  const std::string filename("nation.parquet");
  const std::string path(getExampleFilePath(filename));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(path, readerOptions);
  auto schema = ROW({"name"}, {VARCHAR()});
  auto rowReaderOpts = getReaderOpts(schema);
  auto scanSpec = makeScanSpec(schema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  // Filter on s: the logical type should be STRING, allowing pruning
  FilterMap filters;
  filters["name"] = std::make_unique<BytesRange>(
      "x",
      false /* lowerUnbounded */,
      false /* lowerExclusive */,
      "x",
      false /* upperUnbounded */,
      false /* upperExclusive */,
      false /* nullAllowed */);
  auto scanSpec2 = makeScanSpec(schema);
  for (auto&& [col, f] : filters) {
    scanSpec2->getOrCreateChild(Subfield(col))->setFilter(std::move(f));
  }
  rowReaderOpts.setScanSpec(scanSpec2);
  auto rowReader2 = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(schema, 0, leafPool_.get());
  auto n = rowReader2->next(5, result);
  EXPECT_GE(n, 0);
}

TEST_F(ParquetReaderTest, dataPageV2CompressionFlags) {
  // Four row groups contain explicitly uncompressed, compressed, default
  // compressed V2 pages, and an UNCOMPRESSED column chunk, respectively.
  // Definition levels stay uncompressed; rows 1 and 4 in each group are null.
  const auto path =
      getExampleFilePath("data_page_v2_compression_flags.parquet");
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(path, readerOptions);
  ASSERT_EQ(reader->numberOfRows(), 32);

  const auto schema = ROW({"a"}, {BIGINT()});
  auto rowReaderOptions = getReaderOpts(schema);
  rowReaderOptions.setScanSpec(makeScanSpec(schema));
  auto rowReader = reader->createRowReader(rowReaderOptions);
  std::vector<std::optional<int64_t>> values;
  for (int64_t row = 0; row < 32; ++row) {
    values.push_back(
        row % 8 == 1 || row % 8 == 4 ? std::nullopt
                                     : std::optional<int64_t>{row});
  }
  auto expected = makeRowVector({makeNullableFlatVector<int64_t>(values)});
  assertReadWithReaderAndExpected(schema, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, legacyDataPageV2CompressionFlag) {
  // Arrow's ARROW-17100 fixture was written by parquet-cpp 1.5.1-SNAPSHOT.
  // Its Snappy-compressed value data is incorrectly marked uncompressed.
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader =
      createReader(getExampleFilePath("ARROW-17100.parquet"), readerOptions);
  ASSERT_EQ(reader->numberOfRows(), 5);
  const auto schema = ROW({"col1"}, {TINYINT()});
  auto rowReaderOptions = getReaderOpts(schema);
  rowReaderOptions.setScanSpec(makeScanSpec(schema));
  auto rowReader = reader->createRowReader(rowReaderOptions);
  auto expected = makeRowVector({makeFlatVector<int8_t>({1, 2, 3, 4, 5})});
  assertReadWithReaderAndExpected(schema, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, dataPageV2WriterVersions) {
  // Actual PyArrow 0.17.1, 2.0.0, 3.0.0 and 19.0.1 writer output.
  for (const auto* name :
       {"data_page_v2_pyarrow_0_17_1_snappy.parquet",
        "data_page_v2_pyarrow_0_17_1_none.parquet",
        "data_page_v2_pyarrow_2_0_0_snappy.parquet",
        "data_page_v2_pyarrow_2_0_0_none.parquet",
        "data_page_v2_pyarrow_3_0_0_snappy.parquet",
        "data_page_v2_pyarrow_3_0_0_none.parquet",
        "data_page_v2_pyarrow_19_0_1_snappy.parquet",
        "data_page_v2_pyarrow_19_0_1_none.parquet"}) {
    SCOPED_TRACE(name);
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    auto reader = createReader(getExampleFilePath(name), readerOptions);
    ASSERT_EQ(reader->numberOfRows(), 5);
    const auto schema = ROW({"a"}, {INTEGER()});
    auto rowReaderOptions = getReaderOpts(schema);
    rowReaderOptions.setScanSpec(makeScanSpec(schema));
    auto rowReader = reader->createRowReader(rowReaderOptions);
    auto expected = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4, 5})});
    assertReadWithReaderAndExpected(schema, *rowReader, expected, *leafPool_);
  }
}

TEST_F(ParquetReaderTest, parseSample) {
  // sample.parquet holds two columns (a: BIGINT, b: DOUBLE) and
  // 20 rows (10 rows per group). Group offsets are 153 and 614.
  // Data is in plain uncompressed format:
  //   a: [1..20]
  //   b: [1.0..20.0]
  const std::string sample(getExampleFilePath("sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 20ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::BIGINT);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col1->type()->kind(), TypeKind::DOUBLE);
  EXPECT_EQ(type->childByName("a"), col0);
  EXPECT_EQ(type->childByName("b"), col1);

  auto rowReaderOpts = getReaderOpts(sampleSchema());
  auto scanSpec = makeScanSpec(sampleSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto expected = makeRowVector({
      makeFlatVector<int64_t>(20, [](auto row) { return row + 1; }),
      makeFlatVector<double>(20, [](auto row) { return row + 1; }),
  });

  assertReadWithReaderAndExpected(
      sampleSchema(), *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, parseUnannotatedList) {
  // unannotated_list.parquet has the following the schema
  // the list is defined without the middle layer
  // message ParquetSchema {
  //   optional group self (LIST) {
  //     repeated group self_tuple {
  //       optional int64 a;
  //       optional boolean b;
  //       required binary c (STRING);
  //     }
  //   }
  // }
  const std::string sample(getExampleFilePath("unannotated_list.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  EXPECT_EQ(reader->numberOfRows(), 22ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::ARRAY);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0)->name_, "self");

  EXPECT_EQ(col0->size(), 3ULL);
  EXPECT_EQ(col0->childAt(0)->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0->childAt(0))
          ->name_,
      "a");

  EXPECT_EQ(col0->childAt(1)->type()->kind(), TypeKind::BOOLEAN);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0->childAt(1))
          ->name_,
      "b");

  EXPECT_EQ(col0->childAt(2)->type()->kind(), TypeKind::VARCHAR);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0->childAt(2))
          ->name_,
      "c");
}

TEST_F(ParquetReaderTest, parseUnannotatedMap) {
  // unannotated_map.parquet has the following the schema
  // the map is defined with a MAP_KEY_VALUE node
  // message hive_schema {
  // optional group test (MAP) {
  //   repeated group key_value (MAP_KEY_VALUE) {
  //       required binary key (STRING);
  //       optional int64 value;
  //   }
  //  }
  //}
  const std::string filename("unnotated_map.parquet");
  const std::string sample(getExampleFilePath(filename));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto numRows = reader->numberOfRows();

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::MAP);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0)->name_, "test");

  EXPECT_EQ(col0->size(), 2ULL);
  EXPECT_EQ(col0->childAt(0)->type()->kind(), TypeKind::VARCHAR);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0->childAt(0))
          ->name_,
      "key");

  EXPECT_EQ(col0->childAt(1)->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(
      std::static_pointer_cast<const ParquetTypeWithId>(col0->childAt(1))
          ->name_,
      "value");
}

TEST_F(ParquetReaderTest, parseSampleRange1) {
  const std::string sample(getExampleFilePath("sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  auto rowReaderOpts = getReaderOpts(sampleSchema());
  auto scanSpec = makeScanSpec(sampleSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  rowReaderOpts.range(0, 200);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto expected = makeRowVector({
      makeFlatVector<int64_t>(10, [](auto row) { return row + 1; }),
      makeFlatVector<double>(10, [](auto row) { return row + 1; }),
  });
  assertReadWithReaderAndExpected(
      sampleSchema(), *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, parseSampleRange2) {
  const std::string sample(getExampleFilePath("sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  auto rowReaderOpts = getReaderOpts(sampleSchema());
  auto scanSpec = makeScanSpec(sampleSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  rowReaderOpts.range(200, 500);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto expected = makeRowVector({
      makeFlatVector<int64_t>(10, [](auto row) { return row + 11; }),
      makeFlatVector<double>(10, [](auto row) { return row + 11; }),
  });
  assertReadWithReaderAndExpected(
      sampleSchema(), *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, parseSampleEmptyRange) {
  const std::string sample(getExampleFilePath("sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  auto rowReaderOpts = getReaderOpts(sampleSchema());
  auto scanSpec = makeScanSpec(sampleSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  rowReaderOpts.range(300, 10);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  VectorPtr result;
  EXPECT_EQ(rowReader->next(1000, result), 0);
}

TEST_F(ParquetReaderTest, parseReadAsLowerCase) {
  // upper.parquet holds two columns (A: BIGINT, b: BIGINT) and
  // 2 rows.
  const std::string upper(getExampleFilePath("upper.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFileColumnNamesReadAsLowerCase(true);
  auto reader = createReader(upper, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 2ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::BIGINT);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col1->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(type->childByName("a"), col0);
  EXPECT_EQ(type->childByName("b"), col1);
}

TEST_F(ParquetReaderTest, parseRowMapArrayReadAsLowerCase) {
  // upper_complex.parquet holds one row of type
  // root
  //  |-- Cc: struct (nullable = true)
  //  |    |-- CcLong0: long (nullable = true)
  //  |    |-- CcMap1: map (nullable = true)
  //  |    |    |-- key: string
  //  |    |    |-- value: struct (valueContainsNull = true)
  //  |    |    |    |-- CcArray2: array (nullable = true)
  //  |    |    |    |    |-- element: struct (containsNull = true)
  //  |    |    |    |    |    |-- CcInt3: integer (nullable = true)
  // data
  // +-----------------------+
  // |Cc                     |
  // +-----------------------+
  // |{120, {key -> {[{1}]}}}|
  // +-----------------------+
  const std::string upper(getExampleFilePath("upper_complex.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFileColumnNamesReadAsLowerCase(true);
  auto reader = createReader(upper, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 1ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);

  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(type->childByName("cc"), col0);

  auto col0_0 = col0->childAt(0);
  EXPECT_EQ(col0_0->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(col0->childByName("cclong0"), col0_0);

  auto col0_1 = col0->childAt(1);
  EXPECT_EQ(col0_1->type()->kind(), TypeKind::MAP);
  EXPECT_EQ(col0->childByName("ccmap1"), col0_1);

  auto col0_1_0 = col0_1->childAt(0);
  EXPECT_EQ(col0_1_0->type()->kind(), TypeKind::VARCHAR);

  auto col0_1_1 = col0_1->childAt(1);
  EXPECT_EQ(col0_1_1->type()->kind(), TypeKind::ROW);

  auto col0_1_1_0 = col0_1_1->childAt(0);
  EXPECT_EQ(col0_1_1_0->type()->kind(), TypeKind::ARRAY);
  EXPECT_EQ(col0_1_1->childByName("ccarray2"), col0_1_1_0);

  auto col0_1_1_0_0 = col0_1_1_0->childAt(0);
  EXPECT_EQ(col0_1_1_0_0->type()->kind(), TypeKind::ROW);
  auto col0_1_1_0_0_0 = col0_1_1_0_0->childAt(0);
  EXPECT_EQ(col0_1_1_0_0_0->type()->kind(), TypeKind::INTEGER);
  EXPECT_EQ(col0_1_1_0_0->childByName("ccint3"), col0_1_1_0_0_0);
}

TEST_F(ParquetReaderTest, parseEmpty) {
  // empty.parquet holds two columns (a: BIGINT, b: DOUBLE) and
  // 0 rows.
  const std::string empty(getExampleFilePath("empty.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(empty, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 0ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::BIGINT);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col1->type()->kind(), TypeKind::DOUBLE);
  EXPECT_EQ(type->childByName("a"), col0);
  EXPECT_EQ(type->childByName("b"), col1);
}

TEST_F(ParquetReaderTest, parseInt) {
  // int.parquet holds integer columns (int: INTEGER, bigint: BIGINT)
  // and 10 rows.
  // Data is in plain uncompressed format:
  //   int: [100 .. 109]
  //   bigint: [1000 .. 1009]
  const std::string sample(getExampleFilePath("int.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  EXPECT_EQ(reader->numberOfRows(), 10ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::INTEGER);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col1->type()->kind(), TypeKind::BIGINT);

  auto rowReaderOpts = getReaderOpts(intSchema());
  auto scanSpec = makeScanSpec(intSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({
      makeFlatVector<int32_t>(10, [](auto row) { return row + 100; }),
      makeFlatVector<int64_t>(10, [](auto row) { return row + 1000; }),
  });
  assertReadWithReaderAndExpected(
      intSchema(), *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, parseUnsignedInt1) {
  // uint.parquet holds unsigned integer columns (uint8: TINYINT, uint16:
  // SMALLINT, uint32: INTEGER, uint64: BIGINT) and 3 rows. Data is in plain
  // uncompressed format:
  //   uint8: [255, 3, 3]
  //   uint16: [65535, 2000, 3000]
  //   uint32: [4294967295, 2000000000, 3000000000]
  //   uint64: [18446744073709551615, 2000000000000000000, 3000000000000000000]
  const std::string sample(getExampleFilePath("uint.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 3ULL);
  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 4ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::TINYINT);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col1->type()->kind(), TypeKind::SMALLINT);
  auto col2 = type->childAt(2);
  EXPECT_EQ(col2->type()->kind(), TypeKind::INTEGER);
  auto col3 = type->childAt(3);
  EXPECT_EQ(col3->type()->kind(), TypeKind::BIGINT);

  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {TINYINT(), SMALLINT(), INTEGER(), BIGINT()});

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.select(
      std::make_shared<bytedance::bolt::dwio::common::ColumnSelector>(
          rowType, rowType->names()));
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector(
      {makeFlatVector<int8_t>({-1, 2, 3}),
       makeFlatVector<int16_t>({-1, 2000, 3000}),
       makeFlatVector<int32_t>({-1, 2000000000, -1294967296}),
       makeFlatVector<int64_t>(
           {-1, 2000000000000000000LL, 3000000000000000000LL})});
  assertReadWithReaderAndExpected(rowType, *rowReader, expected, *pool_);
}

TEST_F(ParquetReaderTest, parseUnsignedInt2) {
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {SMALLINT(), SMALLINT(), INTEGER(), BIGINT()});
  auto expected = makeRowVector(
      {makeFlatVector<int16_t>({255, 2, 3}),
       makeFlatVector<int16_t>({-1, 2000, 3000}),
       makeFlatVector<int32_t>({-1, 2000000000, -1294967296}),
       makeFlatVector<int64_t>(
           {-1, 2000000000000000000LL, 3000000000000000000LL})});
  assertReadWithExpected("uint.parquet", rowType, expected);
}

TEST_F(ParquetReaderTest, parseUnsignedInt3) {
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {SMALLINT(), INTEGER(), INTEGER(), BIGINT()});
  auto expected = makeRowVector(
      {makeFlatVector<int16_t>({255, 2, 3}),
       makeFlatVector<int32_t>({65535, 2000, 3000}),
       makeFlatVector<int32_t>({-1, 2000000000, -1294967296}),
       makeFlatVector<int64_t>(
           {-1, 2000000000000000000LL, 3000000000000000000LL})});
  assertReadWithExpected("uint.parquet", rowType, expected);
}

TEST_F(ParquetReaderTest, parseUnsignedInt4) {
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {SMALLINT(), INTEGER(), INTEGER(), DECIMAL(20, 0)});
  auto expected = makeRowVector(
      {makeFlatVector<int16_t>({255, 2, 3}),
       makeFlatVector<int32_t>({65535, 2000, 3000}),
       makeFlatVector<int32_t>({-1, 2000000000, -1294967296}),
       makeFlatVector<int128_t>(
           {18446744073709551615ULL,
            2000000000000000000ULL,
            3000000000000000000ULL},
           DECIMAL(20, 0))});

  if constexpr (::bytedance::bolt::kSparkCompatible) {
    const std::string sample(getExampleFilePath("uint.parquet"));
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    readerOptions.setFileSchema(rowType);
    auto reader = createReader(sample, readerOptions);

    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    assertReadWithReaderAndExpected(rowType, *rowReader, expected, *pool_);
  } else {
    assertReadWithExpected("uint.parquet", rowType, expected);
  }
}

TEST_F(ParquetReaderTest, rejectUnsupportedUInt64DecimalTypes) {
  if constexpr (!::bytedance::bolt::kSparkCompatible) {
    GTEST_SKIP();
  }
  const std::vector<TypePtr> unsupportedTypes = {
      DECIMAL(18, 0), DECIMAL(19, 0), DECIMAL(20, 1), DECIMAL(21, 0)};
  const std::string sample(getExampleFilePath("uint.parquet"));

  for (const auto& uint64Type : unsupportedTypes) {
    auto rowType =
        ROW({"uint8", "uint16", "uint32", "uint64"},
            {SMALLINT(), INTEGER(), INTEGER(), uint64Type});
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    readerOptions.setFileSchema(rowType);
    BOLT_ASSERT_THROW(
        createReader(sample, readerOptions), kParquetTypeMappingErrorPrefix);
  }
}

TEST_F(ParquetReaderTest, parseUnsignedInt5) {
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {SMALLINT(), INTEGER(), BIGINT(), DECIMAL(20, 0)});
  auto expected = makeRowVector(
      {makeFlatVector<int16_t>({255, 2, 3}),
       makeFlatVector<int32_t>({65535, 2000, 3000}),
       makeFlatVector<int64_t>({4294967295, 2000000000, 3000000000}),
       makeFlatVector<int128_t>(
           {18446744073709551615ULL,
            2000000000000000000ULL,
            3000000000000000000ULL},
           DECIMAL(20, 0))});
  assertReadWithExpected("uint.parquet", rowType, expected);
}

TEST_F(ParquetReaderTest, unsignedIntUsesSignedNativeVectors) {
  // Consumers such as CastExpr access values through
  // as<SimpleVector<NativeType>>(), so unsigned file values must be returned
  // with the signed native type of the requested type.
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {TINYINT(), INTEGER(), BIGINT(), BIGINT()});
  auto rowReader = createRowReader("uint.parquet", rowType);
  VectorPtr result = BaseVector::create(rowType, 0, pool_.get());
  ASSERT_GT(rowReader->next(1000, result), 0);
  auto* rowVector = result->as<RowVector>();
  ASSERT_NE(rowVector, nullptr);
  auto child = [&](int32_t i) {
    return BaseVector::loadedVectorShared(rowVector->childAt(i));
  };
  EXPECT_NE(child(0)->as<SimpleVector<int8_t>>(), nullptr);
  EXPECT_NE(child(1)->as<SimpleVector<int32_t>>(), nullptr);
  auto uint32AsBigint = child(2)->as<SimpleVector<int64_t>>();
  ASSERT_NE(uint32AsBigint, nullptr);
  EXPECT_EQ(uint32AsBigint->valueAt(0), 4294967295LL);
  EXPECT_NE(child(3)->as<SimpleVector<int64_t>>(), nullptr);
}

TEST_F(ParquetReaderTest, allNullUnsignedIntUsesSignedNativeVectors) {
  // uint_all_null.parquet holds the same unsigned integer columns as
  // uint.parquet (uint8, uint16, uint32, uint64) with 3 rows, all null. This
  // covers the all-null path, which returns a constant vector.
  auto rowType =
      ROW({"uint8", "uint16", "uint32", "uint64"},
          {TINYINT(), INTEGER(), BIGINT(), BIGINT()});
  auto rowReader = createRowReader("uint_all_null.parquet", rowType);
  VectorPtr result = BaseVector::create(rowType, 0, pool_.get());
  ASSERT_EQ(rowReader->next(1000, result), 3);
  auto* rowVector = result->as<RowVector>();
  ASSERT_NE(rowVector, nullptr);
  auto child = [&](int32_t i) {
    return BaseVector::loadedVectorShared(rowVector->childAt(i));
  };
  EXPECT_NE(child(0)->as<SimpleVector<int8_t>>(), nullptr);
  EXPECT_NE(child(1)->as<SimpleVector<int32_t>>(), nullptr);
  EXPECT_NE(child(2)->as<SimpleVector<int64_t>>(), nullptr);
  EXPECT_NE(child(3)->as<SimpleVector<int64_t>>(), nullptr);
  for (int32_t i = 0; i < rowType->size(); ++i) {
    for (vector_size_t row = 0; row < 3; ++row) {
      EXPECT_TRUE(child(i)->isNullAt(row)) << "column " << i << " row " << row;
    }
  }
}

TEST_F(ParquetReaderTest, parseDate) {
  // date.parquet holds a single column (date: DATE) and
  // 25 rows.
  // Data is in plain uncompressed format:
  //   date: [1969-12-27 .. 1970-01-20]
  const std::string sample(getExampleFilePath("date.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 25ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type(), DATE());
  EXPECT_EQ(type->childByName("date"), col0);

  auto rowReaderOpts = getReaderOpts(dateSchema());
  auto scanSpec = makeScanSpec(dateSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto expected = makeRowVector({
      makeFlatVector<int32_t>(25, [](auto row) { return row - 5; }),
  });
  assertReadWithReaderAndExpected(
      dateSchema(), *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, dateToVarcharWithVarcharIntegerCastBlocked) {
  functions::prestosql::registerAllScalarFunctions();

  const std::string sample(getExampleFilePath("date.parquet"));
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};

  auto readSchema = ROW({"date"}, {VARCHAR()});
  auto queryCtx = core::QueryCtx::create();
  exec::SimpleExpressionEvaluator evaluator(queryCtx.get(), leafPool_.get());
  auto scanSpec = std::make_shared<ScanSpec>("");
  scanSpec->setExpressionEvaluator(&evaluator);
  scanSpec->addAllChildFields(*readSchema);

  auto rowReaderOpts = getReaderOpts(readSchema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto createRowReader = [&]() {
    return createReader(sample, readerOptions)->createRowReader(rowReaderOpts);
  };

  if (::bytedance::bolt::kSparkCompatible) {
    using CastMask = dwio::common::ParquetReaderImplicitCastMask;
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kVarcharInteger));
    EXPECT_NO_THROW(createRowReader());
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kVarcharDate));
    EXPECT_THROW(createRowReader(), BoltRuntimeError);
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kAll));
    EXPECT_THROW(createRowReader(), BoltRuntimeError);
  }

  rowReaderOpts.setParquetReaderImplicitCastMask(static_cast<int64_t>(
      dwio::common::ParquetReaderImplicitCastMask::kVarcharInteger));
  auto rowReader = createRowReader();

  VectorPtr result = BaseVector::create(readSchema, 0, leafPool_.get());
  ASSERT_EQ(rowReader->next(25, result), 25);
  auto dates = loadedFlatChildAt<StringView>(result->as<RowVector>(), 0);
  ASSERT_NE(dates, nullptr);
  // DATE is stored as epoch days and this reader cast preserves the raw value.
  EXPECT_EQ(dates->valueAt(0), "-5");
  EXPECT_EQ(dates->valueAt(5), "0");
  EXPECT_EQ(dates->valueAt(24), "19");
}

TEST_F(ParquetReaderTest, varcharToDateWithVarcharDateCastBlocked) {
  if constexpr (!::bytedance::bolt::kSparkCompatible) {
    return;
  }

  auto data = makeRowVector(
      {makeFlatVector<StringView>({"1969-12-27", "1970-01-01", "1970-01-20"})});
  auto file = writeTempParquet({data});

  auto readSchema = ROW({"c0"}, {DATE()});
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto queryCtx = core::QueryCtx::create();
  exec::SimpleExpressionEvaluator evaluator(queryCtx.get(), leafPool_.get());
  auto scanSpec = std::make_shared<ScanSpec>("");
  scanSpec->setExpressionEvaluator(&evaluator);
  scanSpec->addAllChildFields(*readSchema);
  auto rowReaderOpts = getReaderOpts(readSchema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto createRowReader = [&]() {
    return createReader(file->getPath(), readerOptions)
        ->createRowReader(rowReaderOpts);
  };

  using CastMask = dwio::common::ParquetReaderImplicitCastMask;
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kVarcharInteger));
  EXPECT_NO_THROW(createRowReader());
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kVarcharDate));
  EXPECT_THROW(createRowReader(), BoltRuntimeError);
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kAll));
  EXPECT_THROW(createRowReader(), BoltRuntimeError);
}

TEST_F(ParquetReaderTest, parseRowMapArray) {
  // sample.parquet holds one row of type (ROW(BIGINT c0, MAP(VARCHAR,
  // ARRAY(INTEGER)) c1) c)
  const std::string sample(getExampleFilePath("row_map_array.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 1ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);

  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(type->childByName("c"), col0);

  auto col0_0 = col0->childAt(0);
  EXPECT_EQ(col0_0->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(col0->childByName("c0"), col0_0);

  auto col0_1 = col0->childAt(1);
  EXPECT_EQ(col0_1->type()->kind(), TypeKind::MAP);
  EXPECT_EQ(col0->childByName("c1"), col0_1);

  auto col0_1_0 = col0_1->childAt(0);
  EXPECT_EQ(col0_1_0->type()->kind(), TypeKind::VARCHAR);

  auto col0_1_1 = col0_1->childAt(1);
  EXPECT_EQ(col0_1_1->type()->kind(), TypeKind::ARRAY);

  auto col0_1_1_0 = col0_1_1->childAt(0);
  EXPECT_EQ(col0_1_1_0->type()->kind(), TypeKind::INTEGER);
}

TEST_F(ParquetReaderTest, projectNoColumns) {
  // This is the case for count(*).
  auto rowType = ROW({}, {});
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(getExampleFilePath("sample.parquet"), readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 1, leafPool_.get());
  constexpr int kBatchSize = 100;
  ASSERT_TRUE(rowReader->next(kBatchSize, result));
  EXPECT_EQ(result->size(), 10);
  ASSERT_TRUE(rowReader->next(kBatchSize, result));
  EXPECT_EQ(result->size(), 10);
  ASSERT_FALSE(rowReader->next(kBatchSize, result));
}

TEST_F(ParquetReaderTest, projectNoColumnsWithAllImplicitCastsBlocked) {
  // A count(*) projection doesn't read any columns and therefore doesn't need
  // any implicit casts, even when all of them are blocked.
  auto rowType = ROW({}, {});
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(getExampleFilePath("sample.parquet"), readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(dwio::common::ParquetReaderImplicitCastMask::kAll));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 1, leafPool_.get());
  constexpr int kBatchSize = 100;
  ASSERT_TRUE(rowReader->next(kBatchSize, result));
  EXPECT_EQ(result->size(), 10);
  ASSERT_TRUE(rowReader->next(kBatchSize, result));
  EXPECT_EQ(result->size(), 10);
  ASSERT_FALSE(rowReader->next(kBatchSize, result));
}

TEST_F(ParquetReaderTest, projectStructSubsetWithAllImplicitCastsBlocked) {
  auto nested = makeRowVector(
      {"a", "b", "c"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<StringView>({"x", "y", "z"}),
       makeFlatVector<double>({1.5, 2.5, 3.5})});
  auto data = makeRowVector(
      {"id", "nested"}, {makeFlatVector<int32_t>({10, 20, 30}), nested});
  auto file = writeTempParquet({data});

  // Scan the nested struct, but project only a subset of its children.
  auto projectedType = ROW({"nested"}, {ROW({"a", "c"}, {BIGINT(), DOUBLE()})});
  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(file->getPath(), readerOptions);
  auto rowReaderOpts = getReaderOpts(projectedType);
  rowReaderOpts.setScanSpec(makeScanSpec(projectedType));
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(dwio::common::ParquetReaderImplicitCastMask::kAll));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector(
      {"nested"},
      {makeRowVector(
          {"a", "c"},
          {makeFlatVector<int64_t>({1, 2, 3}),
           makeFlatVector<double>({1.5, 2.5, 3.5})})});
  assertReadWithReaderAndExpected(
      projectedType, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, producesLazyVectorsForProjectedColumns) {
  constexpr vector_size_t kSize = 12;
  auto data = makeRowVector(
      {"a", "b"},
      {
          makeFlatVector<int64_t>(kSize, [](auto row) { return row + 1; }),
          makeFlatVector<double>(kSize, [](auto row) { return row + 1; }),
      });
  auto file = writeTempParquet({data});
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(5, result));
  auto row = result->asUnchecked<RowVector>();
  ASSERT_EQ(2, row->childrenSize());
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(0)));
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(1)));

  auto a = row->childAt(0)->loadedVector()->asFlatVector<int64_t>();
  auto b = row->childAt(1)->loadedVector()->asFlatVector<double>();
  ASSERT_EQ(5, row->size());
  for (auto i = 0; i < row->size(); ++i) {
    EXPECT_EQ(i + 1, a->valueAt(i));
    EXPECT_EQ(i + 1, b->valueAt(i));
  }
}

TEST_F(ParquetReaderTest, producesLazyVectorsForComplexProjectedColumns) {
  constexpr vector_size_t kSize = 12;
  auto data = makeRowVector(
      {"id", "items", "payload"},
      {
          makeFlatVector<int64_t>(kSize, [](auto row) { return row; }),
          makeArrayVector<int32_t>(
              kSize,
              [](auto row) { return row % 4; },
              [](auto row) { return row * 10; }),
          makeRowVector(
              {"name", "score"},
              {
                  makeFlatVector<std::string>(
                      kSize, [](auto row) { return fmt::format("n{}", row); }),
                  makeFlatVector<double>(
                      kSize, [](auto row) { return row * 1.5; }),
              }),
      });
  auto file = writeTempParquet({data});
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto row = result->asUnchecked<RowVector>();
  ASSERT_EQ(kSize, row->size());
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(0)));
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(1)));
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(2)));

  for (auto i = 0; i < row->childrenSize(); ++i) {
    row->childAt(i)->loadedVector();
  }
  test::assertEqualVectors(data, result);
}

TEST_F(ParquetReaderTest, loadingStaleLazyVectorFailsAfterReaderAdvances) {
  constexpr vector_size_t kSize = 12;
  auto data = makeRowVector(
      {"a", "b"},
      {
          makeFlatVector<int64_t>(kSize, [](auto row) { return row + 1; }),
          makeFlatVector<double>(kSize, [](auto row) { return row + 0.5; }),
      });
  auto file = writeTempParquet({data});
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);

  auto first = BaseVector::create(rowType, 0, leafPool_.get());
  ASSERT_TRUE(rowReader->next(5, first));
  auto staleLazy = first->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*staleLazy));

  auto second = BaseVector::create(rowType, 0, leafPool_.get());
  ASSERT_TRUE(rowReader->next(5, second));
  BOLT_ASSERT_THROW(
      staleLazy->loadedVector(),
      "Loading LazyVector after the enclosing reader has moved");

  auto secondRow = second->asUnchecked<RowVector>();
  ASSERT_TRUE(isLazyNotLoaded(*secondRow->childAt(0)));
  auto loaded = secondRow->childAt(0)->loadedVector()->asFlatVector<int64_t>();
  for (auto i = 0; i < secondRow->size(); ++i) {
    EXPECT_EQ(i + 6, loaded->valueAt(i));
  }
}

TEST_F(ParquetReaderTest, lazyLoadAcrossSmallPages) {
  constexpr vector_size_t kSize = 32;
  auto data = makeRowVector(
      {"id", "name"},
      {
          makeFlatVector<int64_t>(kSize, [](auto row) { return row * 11; }),
          makeFlatVector<std::string>(
              kSize, [](auto row) { return fmt::format("name-{}", row); }),
      });
  bytedance::bolt::parquet::WriterOptions options;
  options.dataPageSize = 1;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto row = result->asUnchecked<RowVector>();
  ASSERT_EQ(kSize, row->size());
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(0)));
  ASSERT_TRUE(isLazyNotLoaded(*row->childAt(1)));

  DecodedVector id(*row->childAt(0), SelectivityVector(kSize));
  DecodedVector name(*row->childAt(1), SelectivityVector(kSize));
  for (auto i = 0; i < kSize; ++i) {
    EXPECT_EQ(i * 11, id.valueAt<int64_t>(i));
    EXPECT_EQ(fmt::format("name-{}", i), name.valueAt<StringView>(i).str());
  }
}

TEST_F(ParquetReaderTest, plainBooleansAcrossBatchesAndPages) {
  constexpr vector_size_t kSize = 1031;
  const auto valueAt = [](vector_size_t row) { return row % 13 < 5; };
  const auto isNullAt = [](vector_size_t row) {
    return row >= 500 && row % 7 == 0;
  };
  auto data = makeRowVector(
      {"all_valid", "mixed_nulls"},
      {makeFlatVector<bool>(kSize, valueAt),
       makeFlatVector<bool>(kSize, valueAt, isNullAt)});
  bytedance::bolt::parquet::WriterOptions options;
  options.enableDictionary = false;
  options.maxRowsPerDataPage = 257;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  vector_size_t offset = 0;
  for (const auto batchSize : {127, 349, 349, 349}) {
    ASSERT_TRUE(rowReader->next(batchSize, result));
    auto row = result->asUnchecked<RowVector>();
    ASSERT_EQ(std::min(batchSize, kSize - offset), row->size());
    auto allValid = loadedFlatChildAt<bool>(row, 0);
    auto mixedNulls = loadedFlatChildAt<bool>(row, 1);
    for (vector_size_t i = 0; i < row->size(); ++i) {
      SCOPED_TRACE(offset + i);
      EXPECT_FALSE(allValid->isNullAt(i));
      EXPECT_EQ(valueAt(offset + i), allValid->valueAt(i));
      EXPECT_EQ(isNullAt(offset + i), mixedNulls->isNullAt(i));
      if (!isNullAt(offset + i)) {
        EXPECT_EQ(valueAt(offset + i), mixedNulls->valueAt(i));
      }
    }
    offset += row->size();
  }
  EXPECT_EQ(kSize, offset);
  EXPECT_FALSE(rowReader->next(349, result));
}

TEST_F(
    ParquetReaderTest,
    valueHookSkipsNullsForSparseLazyRowsAcrossSmallPages) {
  constexpr vector_size_t kSize = 32;
  auto data = makeRowVector(
      {"id"},
      {makeFlatVector<int64_t>(
          kSize,
          [](auto row) { return row * 11; },
          [](auto row) { return row == 3 || row == 14; })});
  bytedance::bolt::parquet::WriterOptions options;
  options.enableDictionary = false;
  options.dataPageSize = 1;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto id = result->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*id));

  const std::vector<vector_size_t> selectedRows = {2, 3, 7, 14, 20};
  CollectValueHook<int64_t> hook(kSize);
  id->asUnchecked<LazyVector>()->load(RowSet(selectedRows), &hook);

  ASSERT_TRUE(hook.present()[0]);
  EXPECT_EQ(22, hook.values()[0]);
  EXPECT_FALSE(hook.present()[1]);
  ASSERT_TRUE(hook.present()[2]);
  EXPECT_EQ(77, hook.values()[2]);
  EXPECT_FALSE(hook.present()[3]);
  ASSERT_TRUE(hook.present()[4]);
  EXPECT_EQ(220, hook.values()[4]);
  for (auto row = selectedRows.size(); row < kSize; ++row) {
    EXPECT_FALSE(hook.present()[row]) << row;
  }
}

TEST_F(ParquetReaderTest, valueHookLoadDoesNotPoisonNextLazyBatch) {
  constexpr vector_size_t kSize = 12;
  auto data = makeRowVector(
      {"id"},
      {makeFlatVector<int64_t>(kSize, [](auto row) { return row * 10; })});
  auto file = writeTempParquet({data});
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);

  auto first = BaseVector::create(rowType, 0, leafPool_.get());
  ASSERT_TRUE(rowReader->next(6, first));
  auto firstId = first->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*firstId));

  std::vector<vector_size_t> firstRows(6);
  std::iota(firstRows.begin(), firstRows.end(), 0);
  CollectValueHook<int64_t> hook(6);
  firstId->asUnchecked<LazyVector>()->load(RowSet(firstRows), &hook);
  for (auto row = 0; row < firstRows.size(); ++row) {
    EXPECT_TRUE(hook.present()[row]) << row;
    EXPECT_EQ(row * 10, hook.values()[row]);
  }

  auto second = BaseVector::create(rowType, 0, leafPool_.get());
  ASSERT_TRUE(rowReader->next(6, second));
  auto secondId = second->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*secondId));
  auto loaded = secondId->loadedVector()->asFlatVector<int64_t>();
  for (auto row = 0; row < second->size(); ++row) {
    EXPECT_EQ((row + 6) * 10, loaded->valueAt(row));
  }
}

TEST_F(ParquetReaderTest, stringValueHookSparseRowsAcrossSmallPages) {
  constexpr vector_size_t kSize = 32;
  auto data =
      makeRowVector({"name"}, {makeFlatVector<std::string>(kSize, [](auto row) {
                      return fmt::format("direct-{}", row);
                    })});
  bytedance::bolt::parquet::WriterOptions options;
  options.enableDictionary = false;
  options.dataPageSize = 1;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto name = result->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*name));

  const std::vector<vector_size_t> selectedRows = {0, 5, 17, 31};
  CollectValueHook<std::string> hook(kSize);
  name->asUnchecked<LazyVector>()->load(RowSet(selectedRows), &hook);

  for (auto row = 0; row < selectedRows.size(); ++row) {
    EXPECT_TRUE(hook.present()[row]) << row;
    EXPECT_EQ(fmt::format("direct-{}", selectedRows[row]), hook.values()[row]);
  }
  for (auto row = selectedRows.size(); row < kSize; ++row) {
    EXPECT_FALSE(hook.present()[row]) << row;
  }
}

TEST_F(ParquetReaderTest, stringDictionaryValueHookAcrossSmallPages) {
  constexpr vector_size_t kSize = 32;
  auto data =
      makeRowVector({"name"}, {makeFlatVector<std::string>(kSize, [](auto row) {
                      return fmt::format("dict-{}", row % 5);
                    })});
  bytedance::bolt::parquet::WriterOptions options;
  options.enableDictionary = true;
  options.dataPageSize = 1;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto name = result->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*name));

  std::vector<vector_size_t> rows(kSize);
  std::iota(rows.begin(), rows.end(), 0);
  CollectValueHook<std::string> hook(kSize);
  name->asUnchecked<LazyVector>()->load(RowSet(rows), &hook);

  for (auto i = 0; i < kSize; ++i) {
    EXPECT_EQ(fmt::format("dict-{}", i % 5), hook.values()[i]);
  }
}

TEST_F(ParquetReaderTest, stringDictionaryValueHookSparseRowsAcrossSmallPages) {
  constexpr vector_size_t kSize = 32;
  auto data =
      makeRowVector({"name"}, {makeFlatVector<std::string>(kSize, [](auto row) {
                      return fmt::format("dict-{}", row % 5);
                    })});
  bytedance::bolt::parquet::WriterOptions options;
  options.enableDictionary = true;
  options.dataPageSize = 1;
  auto file = writeTempParquet({data}, options);
  auto rowType = asRowType(data->type());
  auto rowReader = createRowReaderFromPath(file->getPath(), rowType);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());

  ASSERT_TRUE(rowReader->next(kSize, result));
  auto name = result->asUnchecked<RowVector>()->childAt(0);
  ASSERT_TRUE(isLazyNotLoaded(*name));

  const std::vector<vector_size_t> selectedRows = {1, 3, 7, 14};
  CollectValueHook<std::string> hook(kSize);
  name->asUnchecked<LazyVector>()->load(RowSet(selectedRows), &hook);

  for (auto row = 0; row < selectedRows.size(); ++row) {
    EXPECT_TRUE(hook.present()[row]) << row;
    EXPECT_EQ(
        fmt::format("dict-{}", selectedRows[row] % 5), hook.values()[row]);
  }
  for (auto row = selectedRows.size(); row < kSize; ++row) {
    EXPECT_FALSE(hook.present()[row]) << row;
  }
}

// Validates the per-row size estimate produced by
// ReaderBase::estimatedRowGroupBytesInMemory(), which is summed over the
// ScanSpec-projected top-level Parquet column nodes inside
// ParquetRowReader::estimatedRowSize(). sample.parquet has 20 rows in a
// single row group with two leaf columns:
//   a: INT64  (8 bytes / value)
//   b: DOUBLE (8 bytes / value)
// so the per-column contribution is 8 * 20 = 160 bytes, and the per-row
// sum is 8, 8 or 16 depending on which columns are projected.
TEST_F(ParquetReaderTest, estimatedRowSizeFromColumnNodes) {
  const std::string sample(getExampleFilePath("sample.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};

  // Project both columns: per-row bytes = 8 (BIGINT) + 8 (DOUBLE) = 16.
  {
    auto reader = createReader(sample, readerOpts);
    auto rowType = sampleSchema();
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    auto estimated = rowReader->estimatedRowSize();
    ASSERT_TRUE(estimated.has_value());
    EXPECT_EQ(*estimated, 16);
  }

  // Project only the BIGINT column.
  {
    auto reader = createReader(sample, readerOpts);
    auto rowType = ROW({"a"}, {BIGINT()});
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    auto estimated = rowReader->estimatedRowSize();
    ASSERT_TRUE(estimated.has_value());
    EXPECT_EQ(*estimated, 8);
  }

  // Project only the DOUBLE column.
  {
    auto reader = createReader(sample, readerOpts);
    auto rowType = ROW({"b"}, {DOUBLE()});
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    auto estimated = rowReader->estimatedRowSize();
    ASSERT_TRUE(estimated.has_value());
    EXPECT_EQ(*estimated, 8);
  }

  // No projected columns (count(*)): no nodes are collected, so the
  // estimate is unavailable.
  {
    auto reader = createReader(sample, readerOpts);
    auto rowType = ROW({}, {});
    RowReaderOptions rowReaderOpts;
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    EXPECT_FALSE(rowReader->estimatedRowSize().has_value());
  }
}

// Verifies the per-row size estimate over a string + bigint projection.
// nation.parquet has 25 rows and four leaf columns (nationkey:BIGINT,
// name:VARCHAR, regionkey:BIGINT, comment:VARCHAR). Each BIGINT column
// contributes exactly 8 bytes / row. VARCHAR contributes
// sizeof(StringView) + total_uncompressed_size summed and divided by
// num_rows; for the "name" column on this file that yields 28 bytes /
// row.
TEST_F(ParquetReaderTest, estimatedRowSizeStringAndBigint) {
  const std::string path = getExampleFilePath("nation.parquet");
  auto estimate = [&](const RowTypePtr& rowType) {
    bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
    auto reader = createReader(path, readerOpts);
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    return reader->createRowReader(rowReaderOpts)->estimatedRowSize();
  };

  // BIGINT only.
  {
    auto bytes = estimate(ROW({"nationkey"}, {BIGINT()}));
    ASSERT_TRUE(bytes.has_value());
    EXPECT_EQ(*bytes, 8);
  }

  // Two BIGINT columns.
  {
    auto bytes =
        estimate(ROW({"nationkey", "regionkey"}, {BIGINT(), BIGINT()}));
    ASSERT_TRUE(bytes.has_value());
    EXPECT_EQ(*bytes, 16);
  }

  // VARCHAR only.
  {
    auto bytes = estimate(ROW({"name"}, {VARCHAR()}));
    ASSERT_TRUE(bytes.has_value());
    EXPECT_EQ(*bytes, 28);
  }

  // BIGINT + VARCHAR: sum of the per-column estimates (8 + 28 = 36).
  {
    auto both = estimate(ROW({"nationkey", "name"}, {BIGINT(), VARCHAR()}));
    ASSERT_TRUE(both.has_value());
    EXPECT_EQ(*both, 36);
  }
}

// Verifies the per-row size estimate over a nested MAP projection.
// nested_map.parquet has 5 rows with id:BIGINT and
// data:MAP<VARCHAR, MAP<VARCHAR, BIGINT>>. The MAP subtree contains
// three leaf Parquet columns (outer key, inner key, inner value); all
// of them must be summed by estimatedRowGroupBytesInMemory.
TEST_F(ParquetReaderTest, estimatedRowSizeNestedMap) {
  const std::string path = getExampleFilePath("nested_map.parquet");
  const auto mapType = MAP(VARCHAR(), MAP(VARCHAR(), BIGINT()));
  auto estimate = [&](const RowTypePtr& rowType) {
    bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
    auto reader = createReader(path, readerOpts);
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    return reader->createRowReader(rowReaderOpts)->estimatedRowSize();
  };

  auto idOnly = estimate(ROW({"id"}, {BIGINT()}));
  ASSERT_TRUE(idOnly.has_value());
  EXPECT_EQ(*idOnly, 8);

  auto mapOnly = estimate(ROW({"data"}, {mapType}));
  ASSERT_TRUE(mapOnly.has_value());
  EXPECT_EQ(*mapOnly, 106);

  auto both = estimate(ROW({"id", "data"}, {BIGINT(), mapType}));
  ASSERT_TRUE(both.has_value());
  EXPECT_EQ(*both, 114);
}

// Verifies the per-row size estimate over a STRUCT-of-MAP-of-ARRAY
// projection. row_map_array.parquet has a single row of type
// ROW(c: ROW(c0: BIGINT, c1: MAP<VARCHAR, ARRAY<INTEGER>>)). Selecting
// the top-level struct must descend into all leaf columns under it.
TEST_F(ParquetReaderTest, estimatedRowSizeStructMapArray) {
  const std::string path = getExampleFilePath("row_map_array.parquet");
  const auto structType =
      ROW({"c0", "c1"}, {BIGINT(), MAP(VARCHAR(), ARRAY(INTEGER()))});
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(path, readerOpts);
  const auto rowType = ROW({"c"}, {structType});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto bytes = reader->createRowReader(rowReaderOpts)->estimatedRowSize();
  ASSERT_TRUE(bytes.has_value());
  EXPECT_EQ(*bytes, 99);
}

// Verifies the per-row size estimate over a projection that mixes
// primitive, ARRAY-of-primitive, STRUCT and ARRAY-of-STRUCT columns.
// proto-struct-with-array.parquet has six top-level columns and 1 row.
// Per-column estimates: repeatedPrimitive=4, requiredMessage=4,
// repeatedMessage=8. The full projection sums to 28 bytes / row.
TEST_F(ParquetReaderTest, estimatedRowSizeStructAndArray) {
  const std::string path =
      getExampleFilePath("proto-struct-with-array.parquet");
  auto estimate = [&](const RowTypePtr& rowType) {
    bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
    auto reader = createReader(path, readerOpts);
    auto rowReaderOpts = getReaderOpts(rowType);
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    return reader->createRowReader(rowReaderOpts)->estimatedRowSize();
  };

  const auto fullType =
      ROW({"optionalPrimitive",
           "requiredPrimitive",
           "repeatedPrimitive",
           "optionalMessage",
           "requiredMessage",
           "repeatedMessage"},
          {INTEGER(),
           INTEGER(),
           ARRAY(INTEGER()),
           ROW({"someId"}, {INTEGER()}),
           ROW({"someId"}, {INTEGER()}),
           ARRAY(ROW({"someId"}, {INTEGER()}))});

  auto arrayOnly = estimate(ROW({"repeatedPrimitive"}, {ARRAY(INTEGER())}));
  ASSERT_TRUE(arrayOnly.has_value());
  EXPECT_EQ(*arrayOnly, 4);

  auto structOnly =
      estimate(ROW({"requiredMessage"}, {ROW({"someId"}, {INTEGER()})}));
  ASSERT_TRUE(structOnly.has_value());
  EXPECT_EQ(*structOnly, 4);

  auto arrayStructOnly =
      estimate(ROW({"repeatedMessage"}, {ARRAY(ROW({"someId"}, {INTEGER()}))}));
  ASSERT_TRUE(arrayStructOnly.has_value());
  EXPECT_EQ(*arrayStructOnly, 8);

  auto full = estimate(fullType);
  ASSERT_TRUE(full.has_value());
  EXPECT_EQ(*full, 28);
}

TEST_F(ParquetReaderTest, parseIntDecimal) {
  // decimal_dict.parquet two columns (a: DECIMAL(7,2), b: DECIMAL(14,2)) and
  // 6 rows.
  // The physical type of the decimal columns:
  //   a: int32
  //   b: int64
  // Data is in dictionary encoding:
  //   a: [11.11, 11.11, 22.22, 22.22, 33.33, 33.33]
  //   b: [11.11, 11.11, 22.22, 22.22, 33.33, 33.33]
  auto rowType = ROW({"a", "b"}, {DECIMAL(7, 2), DECIMAL(14, 2)});
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  const std::string decimal_dict(getExampleFilePath("decimal_dict.parquet"));

  auto reader = createReader(decimal_dict, readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  EXPECT_EQ(reader->numberOfRows(), 6ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col0->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(col1->type()->kind(), TypeKind::BIGINT);

  int64_t expectValues[3] = {1111, 2222, 3333};
  auto result = BaseVector::create(rowType, 1, leafPool_.get());
  rowReader->next(6, result);
  EXPECT_EQ(result->size(), 6ULL);
  auto decimals = result->as<RowVector>();
  auto a = loadedFlatChildAt<int64_t>(decimals, 0)->rawValues();
  auto b = loadedFlatChildAt<int64_t>(decimals, 1)->rawValues();
  for (int i = 0; i < 3; i++) {
    int index = 2 * i;
    EXPECT_EQ(a[index], expectValues[i]);
    EXPECT_EQ(a[index + 1], expectValues[i]);
    EXPECT_EQ(b[index], expectValues[i]);
    EXPECT_EQ(b[index + 1], expectValues[i]);
  }
}

TEST_F(ParquetReaderTest, parseMapKeyValueAsMap) {
  // map_key_value.parquet holds a single map column (key: VARCHAR, b: BIGINT)
  // and 1 row that contains 8 map entries. It is with older version of Parquet
  // and uses MAP_KEY_VALUE instead of MAP as the map SchemaElement
  // converted_type. It has 5 SchemaElements in the schema, in the format of
  // schemaIdx: <repetition> <type> name (<converted type>):
  //
  // 0: REQUIRED BOOLEAN hive_schema (UTF8)
  // 1:   OPTIONAL BOOLEAN test (MAP_KEY_VALUE)
  // 2:     REPEATED BOOLEAN map (UTF8)
  // 3:       REQUIRED BYTE_ARRAY key (UTF8)
  // 4:       OPTIONAL INT64 value (UTF8)

  const std::string sample(getExampleFilePath("map_key_value.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 1ULL);

  auto rowType = reader->typeWithId();
  EXPECT_EQ(rowType->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 1ULL);

  auto mapColumnType = rowType->childAt(0);
  EXPECT_EQ(mapColumnType->type()->kind(), TypeKind::MAP);

  auto mapKeyType = mapColumnType->childAt(0);
  EXPECT_EQ(mapKeyType->type()->kind(), TypeKind::VARCHAR);

  auto mapValueType = mapColumnType->childAt(1);
  EXPECT_EQ(mapValueType->type()->kind(), TypeKind::BIGINT);

  auto fileSchema =
      ROW({"test"}, {createType<TypeKind::MAP>({VARCHAR(), BIGINT()})});
  auto rowReaderOpts = getReaderOpts(fileSchema);
  auto scanSpec = makeScanSpec(fileSchema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({vectorMaker_.mapVector<std::string, int64_t>(
      {{{"0", 0},
        {"1", 1},
        {"2", 2},
        {"3", 3},
        {"4", 4},
        {"5", 5},
        {"6", 6},
        {"7", 7}}})});

  assertReadWithReaderAndExpected(fileSchema, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, parseRowArrayTest) {
  // schema:
  //   optionalPrimitive:int
  //   requiredPrimitive:int
  //   repeatedPrimitive:array<int>
  //   optionalMessage:struct<someId:int>
  //   requiredMessage:struct<someId:int>
  //   repeatedMessage:array<struct<someId:int>>
  const std::string sample(
      getExampleFilePath("proto-struct-with-array.parquet"));

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 1ULL);
  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 6ULL);
  auto col6_type = type->childAt(5);
  EXPECT_EQ(col6_type->type()->kind(), TypeKind::ARRAY);
  auto col6_1_type = col6_type->childAt(0);
  EXPECT_EQ(col6_1_type->type()->kind(), TypeKind::ROW);

  auto outputRowType =
      ROW({"optionalPrimitive",
           "requiredPrimitive",
           "repeatedPrimitive",
           "optionalMessage",
           "requiredMessage",
           "repeatedMessage"},
          {INTEGER(),
           INTEGER(),
           ARRAY(INTEGER()),
           ROW({"someId"}, {INTEGER()}),
           ROW({"someId"}, {INTEGER()}),
           ARRAY(ROW({"someId"}, {INTEGER()}))});
  auto rowReaderOpts = getReaderOpts(outputRowType);
  rowReaderOpts.setScanSpec(makeScanSpec(outputRowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  VectorPtr result = BaseVector::create(outputRowType, 0, &*leafPool_);

  ASSERT_TRUE(rowReader->next(1, result));
  // data: 10, 9, <empty>, null, {9}, 2 elements starting at 0 {{9}, {10}}}
  auto structArray =
      loadedChildAt(result->as<RowVector>(), 5)->as<ArrayVector>();
  auto structEle = structArray->elements()
                       ->as<RowVector>()
                       ->childAt(0)
                       ->asFlatVector<int32_t>()
                       ->valueAt(0);
  EXPECT_EQ(structEle, 9);
}

TEST_F(ParquetReaderTest, readSampleBigintRangeFilter) {
  // Read sample.parquet with the int filter "a BETWEEN 16 AND 20".
  FilterMap filters;
  filters.insert({"a", exec::between(16, 20)});
  auto expected = makeRowVector({
      makeFlatVector<int64_t>(5, [](auto row) { return row + 16; }),
      makeFlatVector<double>(5, [](auto row) { return row + 16; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
}

TEST_F(ParquetReaderTest, readSampleBigintValuesUsingBitmaskFilter) {
  // Read sample.parquet with the int filter "a in 16, 17, 18, 19, 20".
  std::vector<int64_t> values{16, 17, 18, 19, 20};
  auto bigintBitmaskFilter =
      std::make_unique<bytedance::bolt::common::BigintValuesUsingBitmask>(
          16, 20, std::move(values), false);
  FilterMap filters;
  filters.insert({"a", std::move(bigintBitmaskFilter)});
  auto expected = makeRowVector({
      makeFlatVector<int64_t>(5, [](auto row) { return row + 16; }),
      makeFlatVector<double>(5, [](auto row) { return row + 16; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
}

TEST_F(ParquetReaderTest, readSampleEqualFilter) {
  // Read sample.parquet with the int filter "a = 16".
  FilterMap filters;
  filters.insert({"a", exec::equal(16)});

  auto expected = makeRowVector({
      makeFlatVector<int64_t>(1, [](auto row) { return row + 16; }),
      makeFlatVector<double>(1, [](auto row) { return row + 16; }),
  });

  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
}

TEST_F(ParquetReaderTest, dateFilters) {
  // Read date.parquet with the date filter "date BETWEEN 5 AND 14".
  FilterMap filters;
  filters.insert({"date", exec::between(5, 14)});

  auto expected = makeRowVector({
      makeFlatVector<int32_t>(10, [](auto row) { return row + 5; }),
  });

  assertReadWithFilters(
      "date.parquet", dateSchema(), std::move(filters), expected);
}

TEST_F(ParquetReaderTest, intMultipleFilters) {
  // Filter int BETWEEN 102 AND 120 AND bigint BETWEEN 900 AND 1006.
  FilterMap filters;
  filters.insert({"int", exec::between(102, 120)});
  filters.insert({"bigint", exec::between(900, 1006)});

  auto expected = makeRowVector({
      makeFlatVector<int32_t>(5, [](auto row) { return row + 102; }),
      makeFlatVector<int64_t>(5, [](auto row) { return row + 1002; }),
  });

  assertReadWithFilters(
      "int.parquet", intSchema(), std::move(filters), expected);
}

TEST_F(ParquetReaderTest, doubleFilters) {
  // Read sample.parquet with the double filter "b < 10.0".
  FilterMap filters;
  filters.insert({"b", exec::lessThanDouble(10.0)});

  auto expected = makeRowVector({
      makeFlatVector<int64_t>(9, [](auto row) { return row + 1; }),
      makeFlatVector<double>(9, [](auto row) { return row + 1; }),
  });

  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
  filters.clear();

  // Test "b <= 10.0".
  filters.insert({"b", exec::lessThanOrEqualDouble(10.0)});
  expected = makeRowVector({
      makeFlatVector<int64_t>(10, [](auto row) { return row + 1; }),
      makeFlatVector<double>(10, [](auto row) { return row + 1; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
  filters.clear();

  // Test "b between 10.0 and 14.0".
  filters.insert({"b", exec::betweenDouble(10.0, 14.0)});
  expected = makeRowVector({
      makeFlatVector<int64_t>(5, [](auto row) { return row + 10; }),
      makeFlatVector<double>(5, [](auto row) { return row + 10; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
  filters.clear();

  // Test "b > 14.0".
  filters.insert({"b", exec::greaterThanDouble(14.0)});
  expected = makeRowVector({
      makeFlatVector<int64_t>(6, [](auto row) { return row + 15; }),
      makeFlatVector<double>(6, [](auto row) { return row + 15; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
  filters.clear();

  // Test "b >= 14.0".
  filters.insert({"b", exec::greaterThanOrEqualDouble(14.0)});
  expected = makeRowVector({
      makeFlatVector<int64_t>(7, [](auto row) { return row + 14; }),
      makeFlatVector<double>(7, [](auto row) { return row + 14; }),
  });
  assertReadWithFilters(
      "sample.parquet", sampleSchema(), std::move(filters), expected);
  filters.clear();
}

TEST_F(ParquetReaderTest, varcharFilters) {
  // Test "name < 'CANADA'".
  FilterMap filters;
  filters.insert({"name", exec::lessThan("CANADA")});

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0, 1, 2}),
      makeFlatVector<std::string>({"ALGERIA", "ARGENTINA", "BRAZIL"}),
      makeFlatVector<int64_t>({0, 1, 1}),
  });

  auto rowType =
      ROW({"nationkey", "name", "regionkey"}, {BIGINT(), VARCHAR(), BIGINT()});

  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name <= 'CANADA'".
  filters.insert({"name", exec::lessThanOrEqual("CANADA")});
  expected = makeRowVector({
      makeFlatVector<int64_t>({0, 1, 2, 3}),
      makeFlatVector<std::string>({"ALGERIA", "ARGENTINA", "BRAZIL", "CANADA"}),
      makeFlatVector<int64_t>({0, 1, 1, 1}),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name > UNITED KINGDOM".
  filters.insert({"name", exec::greaterThan("UNITED KINGDOM")});
  expected = makeRowVector({
      makeFlatVector<int64_t>({21, 24}),
      makeFlatVector<std::string>({"VIETNAM", "UNITED STATES"}),
      makeFlatVector<int64_t>({2, 1}),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name >= 'UNITED KINGDOM'".
  filters.insert({"name", exec::greaterThanOrEqual("UNITED KINGDOM")});
  expected = makeRowVector({
      makeFlatVector<int64_t>({21, 23, 24}),
      makeFlatVector<std::string>(
          {"VIETNAM", "UNITED KINGDOM", "UNITED STATES"}),
      makeFlatVector<int64_t>({2, 3, 1}),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name = 'CANADA'".
  filters.insert({"name", exec::equal("CANADA")});
  expected = makeRowVector({
      makeFlatVector<int64_t>(1, [](auto row) { return row + 3; }),
      makeFlatVector<std::string>({"CANADA"}),
      makeFlatVector<int64_t>(1, [](auto row) { return row + 1; }),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name IN ('CANADA', 'UNITED KINGDOM')".
  filters.insert({"name", exec::in({std::string("CANADA"), "UNITED KINGDOM"})});
  expected = makeRowVector({
      makeFlatVector<int64_t>({3, 23}),
      makeFlatVector<std::string>({"CANADA", "UNITED KINGDOM"}),
      makeFlatVector<int64_t>({1, 3}),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);

  // Test "name IN ('UNITED STATES', 'CANADA', 'INDIA', 'RUSSIA')".
  filters.insert(
      {"name",
       exec::in({std::string("UNITED STATES"), "INDIA", "CANADA", "RUSSIA"})});
  expected = makeRowVector({
      makeFlatVector<int64_t>({3, 8, 22, 24}),
      makeFlatVector<std::string>(
          {"CANADA", "INDIA", "RUSSIA", "UNITED STATES"}),
      makeFlatVector<int64_t>({1, 2, 3, 1}),
  });
  assertReadWithFilters(
      "nation.parquet", rowType, std::move(filters), expected);
}

// This test is to verify filterRowGroups() doesn't throw the fileOffset Bolt
// check failure
TEST_F(ParquetReaderTest, filterRowGroups) {
  // decimal_no_ColumnMetadata.parquet has one columns a: DECIMAL(9,1). It
  // doesn't have ColumnMetaData, and rowGroups_[0].columns[0].file_offset is 0.
  auto rowType = ROW({"_c0"}, {DECIMAL(9, 1)});
  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  const std::string decimal_dict(
      getExampleFilePath("decimal_no_ColumnMetadata.parquet"));

  auto reader = createReader(decimal_dict, readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  EXPECT_EQ(reader->numberOfRows(), 10ULL);
}

TEST_F(ParquetReaderTest, parseLongTagged) {
  // This is a case for long with annotation read
  const std::string sample(getExampleFilePath("tagged_long.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 4ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::BIGINT);
  EXPECT_EQ(type->childByName("_c0"), col0);
}

TEST_F(ParquetReaderTest, preloadSmallFile) {
  const std::string sample(getExampleFilePath("sample.parquet"));

  auto file = std::make_shared<LocalReadFile>(sample);
  auto input = std::make_unique<BufferedInput>(file, *leafPool_);

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader =
      std::make_unique<ParquetReader>(std::move(input), readerOptions);

  auto rowReaderOpts = getReaderOpts(sampleSchema());
  auto scanSpec = makeScanSpec(sampleSchema());
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  // Ensure the input is small parquet file.
  const auto fileSize = file->size();
  ASSERT_TRUE(
      fileSize <= bytedance::bolt::dwio::common::ReaderOptions::
                      kDefaultFilePreloadThreshold ||
      fileSize <= bytedance::bolt::dwio::common::ReaderOptions::
                      kDefaultFooterEstimatedSize);

  // Check the whole file already loaded.
  ASSERT_EQ(file->bytesRead(), fileSize);

  // Reset bytes read to check for duplicate reads.
  file->resetBytesRead();

  constexpr int kBatchSize = 10;
  auto result = BaseVector::create(sampleSchema(), 1, leafPool_.get());
  while (rowReader->next(kBatchSize, result)) {
    // Check no duplicate reads.
    ASSERT_EQ(file->bytesRead(), 0);
  }
}

TEST_F(ParquetReaderTest, directPreloadMultiRowGroupFileReusesPreload) {
  auto rowType = ROW({"id"}, {BIGINT()});
  const std::string sample(getExampleFilePath("multiple_row_groups.parquet"));

  auto file = std::make_shared<LocalReadFile>(sample);
  const auto fileSize = file->size();

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFilePreloadThreshold(fileSize);
  auto ioStats = std::make_shared<io::IoStatistics>();
  auto input = std::make_unique<DirectBufferedInput>(
      file,
      MetricsLog::voidLog(),
      0,
      nullptr,
      0,
      ioStats,
      nullptr,
      readerOptions,
      nullptr);
  auto reader =
      std::make_unique<ParquetReader>(std::move(input), readerOptions);

  EXPECT_EQ(reader->fileMetaData().numRowGroups(), 4);
  const auto rawBytesAfterPreload = ioStats->rawBytesRead();
  const auto readBytesAfterPreload = ioStats->read().sum();
  EXPECT_EQ(rawBytesAfterPreload, fileSize);
  EXPECT_EQ(readBytesAfterPreload, fileSize);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  constexpr int kBatchSize = 1000;
  auto result = BaseVector::create(rowType, kBatchSize, pool_.get());
  uint64_t totalRows = 0;
  while (auto rows = rowReader->next(kBatchSize, result)) {
    totalRows += rows;
  }

  EXPECT_EQ(totalRows, reader->numberOfRows().value());
  EXPECT_EQ(ioStats->rawBytesRead(), rawBytesAfterPreload);
  EXPECT_EQ(ioStats->read().sum(), readBytesAfterPreload);
}

TEST_F(ParquetReaderTest, prefetchRowGroups) {
  auto rowType = ROW({"id"}, {BIGINT()});
  const std::string sample(getExampleFilePath("multiple_row_groups.parquet"));
  const int numRowGroups = 4;

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  // Disable preload of file.
  readerOptions.setFilePreloadThreshold(0);

  // Test different number of prefetch row groups.
  // 2: Less than total number of row groups.
  // 4: Exactly as total number of row groups.
  // 10: More than total number of row groups.
  const std::vector<int> numPrefetchRowGroups{
      bytedance::bolt::dwio::common::ReaderOptions::kDefaultPrefetchRowGroups,
      2,
      4,
      10};
  for (auto numPrefetch : numPrefetchRowGroups) {
    readerOptions.setPrefetchRowGroups(numPrefetch);

    auto reader = createReader(sample, readerOptions);
    EXPECT_EQ(reader->fileMetaData().numRowGroups(), numRowGroups);

    RowReaderOptions rowReaderOpts;
    rowReaderOpts.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOpts);
    auto parquetRowReader = dynamic_cast<ParquetRowReader*>(rowReader.get());

    constexpr int kBatchSize = 1000;
    auto result = BaseVector::create(rowType, kBatchSize, pool_.get());

    for (int i = 0; i < numRowGroups; i++) {
      if (i > 0) {
        // If it's not the first row group, check if the previous row group has
        // been evicted.
        EXPECT_FALSE(parquetRowReader->isRowGroupBuffered(i - 1));
      }
      EXPECT_TRUE(parquetRowReader->isRowGroupBuffered(i));
      if (i < numRowGroups - 1) {
        // If it's not the last row group, check if the configured number of
        // row groups have been prefetched.
        for (int j = 1; j <= numPrefetch && i + j < numRowGroups; j++) {
          EXPECT_TRUE(parquetRowReader->isRowGroupBuffered(i + j));
        }
      }

      // Read current row group.
      auto actualRows = parquetRowReader->next(kBatchSize, result);
      // kBatchSize should be large enough to hold the entire row group.
      EXPECT_LE(actualRows, kBatchSize);
      // Advance to the next row group.
      parquetRowReader->nextRowNumber();
    }
  }
}

TEST_F(ParquetReaderTest, releasesRowGroupReaderStateBeforeLoadingNextWindow) {
  constexpr int32_t kRowsPerGroup = 128;
  constexpr int32_t kNumRowGroups = 4;
  constexpr int32_t kStringBytes = 256 * 1024;
  auto rowType = ROW({"payload"}, {VARCHAR()});

  auto dataPool = rootPool_->addLeafChild("rowGroupReaderReleaseTestData");
  BufferPtr values =
      AlignedBuffer::allocate<StringView>(kRowsPerGroup, dataPool.get());
  BufferPtr stringBuffer =
      AlignedBuffer::allocate<char>(kStringBytes, dataPool.get());
  auto rawString = stringBuffer->asMutable<char>();
  for (int32_t i = 0; i < kStringBytes; ++i) {
    rawString[i] = static_cast<char>('a' + (i % 26));
  }
  stringBuffer->setSize(kStringBytes);
  auto rawValues = values->asMutable<StringView>();
  for (int32_t i = 0; i < kRowsPerGroup; ++i) {
    rawValues[i] = StringView(rawString, kStringBytes);
  }
  auto batch = std::make_shared<RowVector>(
      dataPool.get(),
      rowType,
      nullptr,
      kRowsPerGroup,
      std::vector<VectorPtr>{std::make_shared<FlatVector<StringView>>(
          dataPool.get(),
          VARCHAR(),
          nullptr,
          kRowsPerGroup,
          values,
          std::vector<BufferPtr>{stringBuffer})});

  auto tempFile = exec::test::TempFilePath::create();
  {
    auto writeFile =
        std::make_unique<LocalWriteFile>(tempFile->getPath(), true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), tempFile->getPath());
    bytedance::bolt::parquet::WriterOptions writerOptions;
    writerOptions.memoryPool = rootPool_.get();
    writerOptions.dictionaryPageSizeLimit = kStringBytes * 2;
    auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
        std::move(sink), writerOptions, rowType);
    for (int32_t i = 0; i < kNumRowGroups; ++i) {
      writer->write(batch);
      if (i + 1 < kNumRowGroups) {
        writer->flush();
      }
    }
    writer->close();
  }

  constexpr int64_t kReadMemoryLimit = 2 << 20;
  auto readRootPool = memory::memoryManager()->addRootPool(
      "rowGroupReaderReleaseRead", kReadMemoryLimit);
  auto readPool = readRootPool->addLeafChild("leaf");

  dwio::common::ReaderOptions readerOptions{readPool.get()};
  readerOptions.setFilePreloadThreshold(0);
  readerOptions.setPrefetchRowGroups(1);
  auto reader = createReader(tempFile->getPath(), readerOptions);
  ASSERT_EQ(reader->fileMetaData().numRowGroups(), kNumRowGroups);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto parquetRowReader = dynamic_cast<ParquetRowReader*>(rowReader.get());
  ASSERT_NE(parquetRowReader, nullptr);

  VectorPtr result = BaseVector::create(rowType, 0, readPool.get());
  uint64_t totalRows = 0;
  for (;;) {
    auto rows = parquetRowReader->next(kRowsPerGroup, result);
    if (rows == 0) {
      break;
    }
    totalRows += rows;
    parquetRowReader->nextRowNumber();
  }

  EXPECT_EQ(totalRows, kRowsPerGroup * kNumRowGroups);
  EXPECT_LT(readPool->peakBytes(), kReadMemoryLimit);
}

TEST_F(ParquetReaderTest, stringDictionaryTakesOwnedPageBuffers) {
  auto reader = PageReader(
      nullptr, *leafPool_, thrift::CompressionCodec::UNCOMPRESSED, 0);

  auto assertBufferContent = [](const BufferPtr& buffer,
                                const std::string& expected) {
    ASSERT_NE(buffer, nullptr);
    ASSERT_EQ(buffer->size(), expected.size());
    ASSERT_EQ(std::string(buffer->as<char>(), buffer->size()), expected);
  };

  const std::string decompressedPayload{
      "\x03\x00\x00\x00one\x03\x00\x00\x00two", 2 * sizeof(int32_t) + 6};
  auto decompressed = PageReaderTestPeer::setAndTakeDecompressedBuffer(
      reader, decompressedPayload);
  assertBufferContent(decompressed, decompressedPayload);
  ASSERT_FALSE(PageReaderTestPeer::hasDecompressedBuffer(reader));

  const std::string decryptedPayload{
      "\x05\x00\x00\x00three", sizeof(int32_t) + 5};
  auto decrypted =
      PageReaderTestPeer::setAndTakeDecryptionBuffer(reader, decryptedPayload);
  assertBufferContent(decrypted, decryptedPayload);
  ASSERT_FALSE(PageReaderTestPeer::hasDecryptionBuffer(reader));

  auto external =
      AlignedBuffer::allocate<char>(decryptedPayload.size(), leafPool_.get());
  EXPECT_EQ(
      PageReaderTestPeer::takeOwnedPageBuffer(
          reader, external->as<char>(), external->size()),
      nullptr);
}

TEST_F(
    ParquetReaderTest,
    compressedStringDictionaryDoesNotKeepDuplicatePageCopy) {
  constexpr int32_t kRows = 512;
  constexpr int32_t kDictionaryValues = 40;
  constexpr int32_t kStringBytes = 256 * 1024;
  constexpr int64_t kReadMemoryLimit = 18 << 20;
  constexpr int64_t kDictionaryPageBytes =
      int64_t{kDictionaryValues} * (kStringBytes + sizeof(int32_t));
  auto rowType = ROW({"payload"}, {VARCHAR()});

  auto dataPool = rootPool_->addLeafChild("dictionaryReuseData");
  std::vector<BufferPtr> stringBuffers;
  stringBuffers.reserve(kDictionaryValues);
  std::vector<StringView> dictionary;
  dictionary.reserve(kDictionaryValues);
  for (int32_t i = 0; i < kDictionaryValues; ++i) {
    auto buffer = AlignedBuffer::allocate<char>(kStringBytes, dataPool.get());
    auto* raw = buffer->asMutable<char>();
    memset(raw, static_cast<int>('a' + (i % 26)), kStringBytes);
    raw[kStringBytes - 1] = static_cast<char>('A' + (i % 26));
    buffer->setSize(kStringBytes);
    dictionary.emplace_back(raw, kStringBytes);
    stringBuffers.push_back(std::move(buffer));
  }

  auto values = AlignedBuffer::allocate<StringView>(kRows, dataPool.get());
  auto* rawValues = values->asMutable<StringView>();
  for (int32_t i = 0; i < kRows; ++i) {
    rawValues[i] = dictionary[i % dictionary.size()];
  }
  auto input = std::make_shared<RowVector>(
      dataPool.get(),
      rowType,
      nullptr,
      kRows,
      std::vector<VectorPtr>{std::make_shared<FlatVector<StringView>>(
          dataPool.get(),
          VARCHAR(),
          nullptr,
          kRows,
          values,
          std::move(stringBuffers))});

  auto tempFile = exec::test::TempFilePath::create();
  {
    auto writeFile =
        std::make_unique<LocalWriteFile>(tempFile->getPath(), true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), tempFile->getPath());
    bytedance::bolt::parquet::WriterOptions writerOptions;
    writerOptions.memoryPool = rootPool_.get();
    writerOptions.enableDictionary = true;
    writerOptions.dictionaryPageSizeLimit = kDictionaryPageBytes * 2;
    writerOptions.dataPageSize = 1 << 20;
    writerOptions.compression = common::CompressionKind_SNAPPY;
    auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
        std::move(sink), writerOptions, rowType);
    writer->write(input);
    writer->close();
  }

  auto readRootPool = memory::memoryManager()->addRootPool(
      "compressedDictionaryReuseRead", kReadMemoryLimit);
  auto readPool = readRootPool->addLeafChild("leaf");
  dwio::common::ReaderOptions readerOptions{readPool.get()};
  readerOptions.setFilePreloadThreshold(0);
  readerOptions.setPrefetchRowGroups(0);

  auto reader = createReader(tempFile->getPath(), readerOptions);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  VectorPtr result = BaseVector::create(rowType, 0, readPool.get());

  ASSERT_EQ(rowReader->next(kRows, result), kRows);
  LazyVector::ensureLoadedRows(result, SelectivityVector(kRows));
  test::assertEqualVectors(input, result);
  EXPECT_EQ(rowReader->next(kRows, result), 0);
  EXPECT_LT(readPool->peakBytes(), kReadMemoryLimit);
}

TEST_F(ParquetReaderTest, testEmptyRowGroups) {
  // empty_row_groups.parquet contains empty row groups
  const std::string sample(getExampleFilePath("empty_row_groups.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 5ULL);

  auto rowType = reader->typeWithId();
  EXPECT_EQ(rowType->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 1ULL);

  auto integerType = rowType->childAt(0);
  EXPECT_EQ(integerType->type()->kind(), TypeKind::INTEGER);

  auto fileSchema = ROW({"a"}, {INTEGER()});
  auto rowReaderOpts = getReaderOpts(fileSchema);
  auto scanSpec = makeScanSpec(fileSchema);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({makeFlatVector<int32_t>({0, 3, 3, 3, 3})});

  assertReadWithReaderAndExpected(fileSchema, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, arrayWithEmptyEntry) {
  // empty_array.parquet holds one column (gpslocation : array<string>) and 7
  // rows Data is in plain uncompressed format:
  // ["a","a","a"]
  // ["b","b","b"]
  // ["b","b","b"]
  // []
  // []
  // ["c","c","c"]
  // ["d","d","d"]
  const std::string sample(getExampleFilePath("empty_array.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  EXPECT_EQ(reader->numberOfRows(), 7ULL);
  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  auto col0 = type->childAt(0);
  EXPECT_EQ(col0->type()->kind(), TypeKind::ARRAY);
  EXPECT_EQ(type->childByName("gpslocation"), col0);

  auto rowReaderOpts = getReaderOpts(arrayEmptySchema());
  auto scanSpec = makeScanSpec(arrayEmptySchema());
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto arrayVector = vectorMaker_.arrayVector<StringView>(
      {{"a", "a", "a"},
       {"b", "b", "b"},
       {"b", "b", "b"},
       {},
       {},
       {"c", "c", "c"},
       {"d", "d", "d"}});
  auto expected = vectorMaker_.rowVector({arrayVector});

  auto result = BaseVector::create(arrayEmptySchema(), 7, leafPool_.get());
  rowReader->next(7, result);
  assertEqualVectorPart(expected, result, 0);
}

TEST_F(ParquetReaderTest, readEncryptedParquet) {
  auto rowType = ROW({"id", "name", "salary"}, {BIGINT(), VARCHAR(), BIGINT()});

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};

  std::string encryptionData = getExampleFilePath("encrypted_sample.parquet");

  auto reader = createReader(encryptionData, readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto numRows = reader->numberOfRows();
  ASSERT_TRUE(numRows.has_value());
  EXPECT_EQ(numRows.value(), 3);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), rowType->size());
  EXPECT_EQ(type->type()->kind(), TypeKind::ROW);

  auto result = BaseVector::create(rowType, 3, leafPool_.get());
  auto rowsRead = rowReader->next(3, result);
  EXPECT_EQ(rowsRead, 3);
  EXPECT_EQ(result->size(), 3);

  auto ids = loadedFlatChildAt<int64_t>(result->as<RowVector>(), 0);
  EXPECT_EQ(ids->valueAt(0), 1);
}

TEST_F(ParquetReaderTest, readEncryptedParquetAllValues) {
  auto rowType = ROW({"id", "name", "salary"}, {BIGINT(), VARCHAR(), BIGINT()});

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<std::string>({"Alice", "Bob", "Charlie"}),
      makeFlatVector<int64_t>({100000, 90000, 110000}),
  });

  assertReadWithExpected("encrypted_sample.parquet", rowType, expected);
}

TEST_F(ParquetReaderTest, readEncryptedParquetWithProjection) {
  auto projectedType = ROW({"name", "salary"}, {VARCHAR(), BIGINT()});

  const std::string sample(getExampleFilePath("encrypted_sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFileSchema(projectedType);
  auto reader = createReader(sample, readerOptions);

  auto rowReaderOpts = getReaderOpts(projectedType);
  auto scanSpec = makeScanSpec(projectedType);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({
      makeFlatVector<std::string>({"Alice", "Bob", "Charlie"}),
      makeFlatVector<int64_t>({100000, 90000, 110000}),
  });

  auto result = BaseVector::create(projectedType, 3, leafPool_.get());
  auto rowsRead = rowReader->next(3, result);
  EXPECT_EQ(rowsRead, 3);
  EXPECT_EQ(result->size(), 3);
  assertEqualVectorPart(expected, result, 0);
}

TEST_F(ParquetReaderTest, readEncryptedParquetWithFilters) {
  auto rowType = ROW({"id", "name", "salary"}, {BIGINT(), VARCHAR(), BIGINT()});

  FilterMap filters;
  filters.insert({"salary", exec::greaterThan(int64_t(100000))});

  auto expected = makeRowVector({
      makeFlatVector<int64_t>(1, [](auto row) { return 3; }),
      makeFlatVector<std::string>({"Charlie"}),
      makeFlatVector<int64_t>(1, [](auto row) { return 110000; }),
  });

  assertReadWithFilters(
      "encrypted_sample.parquet", rowType, std::move(filters), expected);
}

TEST_F(ParquetReaderTest, testEnumType) {
  // enum_type.parquet contains 1 column (ENUM) with 3 rows.
  const std::string sample(getExampleFilePath("enum_type.parquet"));

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 3ULL);

  auto rowType = reader->typeWithId();
  EXPECT_EQ(rowType->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 1ULL);

  EXPECT_EQ(rowType->childAt(0)->type()->kind(), TypeKind::VARCHAR);

  auto fileSchema = ROW({"test"}, {VARCHAR()});
  auto rowReaderOpts = getReaderOpts(fileSchema);
  rowReaderOpts.setScanSpec(makeScanSpec(fileSchema));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected =
      makeRowVector({makeFlatVector<StringView>({"FOO", "BAR", "FOO"})});

  assertReadWithReaderAndExpected(fileSchema, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, readBinaryAsStringFromNation) {
  const std::string filename("nation.parquet");
  const std::string sample(getExampleFilePath(filename));

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto outputRowType =
      ROW({"nationkey", "name", "regionkey", "comment"},
          {BIGINT(), VARCHAR(), BIGINT(), VARCHAR()});

  readerOptions.setFileSchema(outputRowType);
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 25ULL);
  auto rowType = reader->typeWithId();
  EXPECT_EQ(rowType->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 4ULL);
  EXPECT_EQ(rowType->childAt(1)->type()->kind(), TypeKind::VARCHAR);

  auto rowReaderOpts = getReaderOpts(outputRowType);
  rowReaderOpts.setScanSpec(makeScanSpec(outputRowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = std::string("ALGERIA");
  VectorPtr result = BaseVector::create(outputRowType, 0, &(*leafPool_));
  rowReader->next(1, result);
  EXPECT_EQ(
      expected,
      loadedFlatChildAt<StringView>(result->as<RowVector>(), 1)->valueAt(0));
}

TEST_F(ParquetReaderTest, readComplexType) {
  const std::string filename("complex_with_varchar_varbinary.parquet");
  const std::string sample(getExampleFilePath(filename));

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto outputRowType =
      ROW({"a", "b", "c", "d"},
          {ARRAY(VARCHAR()),
           ARRAY(VARBINARY()),
           MAP(VARCHAR(), BIGINT()),
           MAP(VARBINARY(), BIGINT())});

  readerOptions.setFileSchema(outputRowType);
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 1);
  auto rowType = reader->rowType();
  EXPECT_EQ(rowType->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 4);
  EXPECT_EQ(*rowType, *outputRowType);

  auto rowReaderOpts = getReaderOpts(outputRowType);
  rowReaderOpts.setScanSpec(makeScanSpec(outputRowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  VectorPtr result = BaseVector::create(outputRowType, 0, &(*leafPool_));
  rowReader->next(1, result);
  auto aColVector = result->as<RowVector>()
                        ->childAt(0)
                        ->loadedVector()
                        ->as<ArrayVector>()
                        ->elements();
  EXPECT_EQ(aColVector->size(), 3);
  EXPECT_EQ(aColVector->encoding(), VectorEncoding::Simple::DICTIONARY);
  EXPECT_EQ(
      aColVector->asUnchecked<DictionaryVector<StringView>>()->valueAt(0).str(),
      "AAAA");

  auto cColVector =
      result->as<RowVector>()->childAt(2)->loadedVector()->as<MapVector>();
  auto mapKeys = cColVector->mapKeys();
  EXPECT_EQ(mapKeys->size(), 2);
  EXPECT_EQ(mapKeys->encoding(), VectorEncoding::Simple::DICTIONARY);
  EXPECT_EQ(
      mapKeys->asUnchecked<DictionaryVector<StringView>>()->valueAt(0).str(),
      "foo");
}

TEST_F(ParquetReaderTest, readFixedLenBinaryAsStringFromUuid) {
  const std::string filename("uuid.parquet");
  const std::string sample(getExampleFilePath(filename));

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto outputRowType = ROW({"uuid_field"}, {VARCHAR()});

  readerOptions.setFileSchema(outputRowType);
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 3ULL);
  auto rowType = reader->typeWithId();
  EXPECT_EQ(rowType->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(rowType->size(), 1ULL);
  EXPECT_EQ(rowType->childAt(0)->type()->kind(), TypeKind::VARCHAR);

  auto rowReaderOpts = getReaderOpts(outputRowType);
  rowReaderOpts.setScanSpec(makeScanSpec(outputRowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = std::string("5468454a-363f-ccc8-7d0b-76072a75dfaa");
  VectorPtr result = BaseVector::create(outputRowType, 0, &(*leafPool_));
  rowReader->next(1, result);
  EXPECT_EQ(
      expected,
      loadedFlatChildAt<StringView>(result->as<RowVector>(), 0)->valueAt(0));
}

TEST_F(ParquetReaderTest, skip) {
  auto parquetData = makeRowVector(
      {"c0", "c1", "c2", "c3", "c4"},
      {makeNullableFlatVector<int32_t>({std::nullopt, 5, 63, std::nullopt}),
       makeNullableFlatVector<double>({15.9, std::nullopt, 20.1, 58.3}),
       makeNullableMapVector<std::string, uint64_t>(
           {std::nullopt,
            {{{"beijing", std::nullopt}}},
            {},
            {{{"shanghai", 1},
              {"guangdongguangzhou", 2},
              {"guangdongshenzhen", 3}}}}),
       makeNullableArrayVector<int32_t>(
           {{{1, 2, std::nullopt, 4}},
            emptyArray,
            std::nullopt,
            {{15, 26, std::nullopt}}}),
       makeRowVector(
           {"c10", "c11"},
           {makeNullableFlatVector<std::string>(
                {std::nullopt, "abc", "guangdongguangzhou", ""}),
            makeNullableFlatVector<double>(
                {15.9, std::nullopt, 20.1, 58.3})})});
  auto rowType = std::static_pointer_cast<const RowType>(parquetData->type());

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  readerOpts.setFileSchema(rowType);
  readerOpts.setFileFormat(dwio::common::FileFormat::PARQUET);
  auto reader =
      createReader(getExampleFilePath("parquetSkip.parquet"), readerOpts);
  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  VectorPtr result = BaseVector::create(rowType, 0, leafPool_.get());
  rowReader->skip(1);
  auto readRowNum = rowReader->next(1, result);
  EXPECT_EQ(1, readRowNum);
  EXPECT_EQ(1, result->size());
  assertEqualVectorPart(parquetData, result, 1);
  rowReader->skip(1);
  readRowNum = rowReader->next(1, result);
  EXPECT_EQ(1, readRowNum);
  EXPECT_EQ(1, result->size());
  assertEqualVectorPart(parquetData, result, 3);
  EXPECT_EQ(0, rowReader->next(1000, result));
}

TEST_F(ParquetReaderTest, readVarbinaryFromFLBA) {
  const std::string filename("varbinary_flba.parquet");
  const std::string sample(getExampleFilePath(filename));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 8ULL);
  auto flbaCol =
      std::static_pointer_cast<const ParquetTypeWithId>(type->childAt(6));
  EXPECT_EQ(flbaCol->name_, "flba_field");
  EXPECT_EQ(flbaCol->parquetType_, thrift::Type::FIXED_LEN_BYTE_ARRAY);

  auto selectedType = ROW({"flba_field"}, {VARBINARY()});
  auto rowReaderOpts = getReaderOpts(selectedType);
  rowReaderOpts.setScanSpec(makeScanSpec(selectedType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = std::string(1024, '*');
  VectorPtr result = BaseVector::create(selectedType, 0, &(*leafPool_));
  rowReader->next(1, result);
  EXPECT_EQ(
      expected,
      loadedFlatChildAt<StringView>(result->as<RowVector>(), 0)->valueAt(0));
}

TEST_F(ParquetReaderTest, arrayOfMapOfIntKeyArrayValue) {
  //  The Schema is of type
  //  message hive_schema {
  //    optional group test (LIST) {
  //      repeated group array (MAP) {
  //        repeated group key_value (MAP_KEY_VALUE) {
  //          required binary key (UTF8);
  //          optional group value (LIST) {
  //            repeated int32 array;
  //          }
  //        }
  //      }
  //    }
  //  }
  const std::string expectedBoltType =
      "ROW<test:ARRAY<MAP<VARCHAR,ARRAY<INTEGER>>>>";
  const std::string sample(
      getExampleFilePath("array_of_map_of_int_key_array_value.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->rowType()->toString(), expectedBoltType);
  auto numRows = reader->numberOfRows();
  auto type = reader->typeWithId();
  RowReaderOptions rowReaderOpts;
  auto rowType = ROW({"test"}, {ARRAY(MAP(VARCHAR(), ARRAY(INTEGER())))});
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 10, leafPool_.get());
  constexpr int kBatchSize = 1000;
  while (rowReader->next(kBatchSize, result)) {
  }
}

TEST_F(ParquetReaderTest, arrayOfMapOfIntKeyStructValue) {
  //  The Schema is of type
  //   message hive_schema {
  //    optional group test (LIST) {
  //      repeated group array (MAP) {
  //        repeated group key_value (MAP_KEY_VALUE) {
  //          required int32 key;
  //          optional group value {
  //            optional binary stringfield (UTF8);
  //            optional int64 longfield;
  //          }
  //        }
  //      }
  //    }
  //  }
  const std::string expectedBoltType =
      "ROW<test:ARRAY<MAP<INTEGER,ROW<stringfield:VARCHAR,longfield:BIGINT>>>>";
  const std::string sample(
      getExampleFilePath("array_of_map_of_int_key_struct_value.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->rowType()->toString(), expectedBoltType);
  auto numRows = reader->numberOfRows();
  auto type = reader->typeWithId();
  RowReaderOptions rowReaderOpts;
  auto rowType = reader->rowType();
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 10, leafPool_.get());
  constexpr int kBatchSize = 1000;
  while (rowReader->next(kBatchSize, result)) {
  }
}

TEST_F(ParquetReaderTest, struct_of_array_of_array) {
  //  The Schema is of type
  //  message hive_schema {
  //    optional group test {
  //      optional group stringarrayfield (LIST) {
  //        repeated group array (LIST) {
  //          repeated binary array (UTF8);
  //        }
  //      }
  //      optional group intarrayfield (LIST) {
  //        repeated group array (LIST) {
  //          repeated int32 array;
  //        }
  //      }
  //    }
  //  }
  const std::string expectedBoltType =
      "ROW<test:ROW<stringarrayfield:ARRAY<ARRAY<VARCHAR>>,intarrayfield:ARRAY<ARRAY<INTEGER>>>>";
  const std::string sample(
      getExampleFilePath("struct_of_array_of_array.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto numRows = reader->numberOfRows();
  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 1ULL);
  EXPECT_EQ(reader->rowType()->toString(), expectedBoltType);

  auto test_column = type->childAt(0);
  EXPECT_EQ(test_column->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(type->childByName("test"), test_column);

  // test_column has 2 children
  EXPECT_EQ(test_column->size(), 2ULL);
  // explore 1st child of test_column
  auto stringarrayfield_column = test_column->childAt(0);
  EXPECT_EQ(stringarrayfield_column->type()->kind(), TypeKind::ARRAY);

  // stringarrayfield_column column has 1 child
  EXPECT_EQ(stringarrayfield_column->size(), 1ULL);
  // explore 1st child of stringarrayfield_column
  auto array_column = stringarrayfield_column->childAt(0);
  EXPECT_EQ(array_column->type()->kind(), TypeKind::ARRAY);

  // array_column column has 1 child
  EXPECT_EQ(array_column->size(), 1ULL);
  // explore 1st child of array_column
  auto array_leaf_column = array_column->childAt(0);
  EXPECT_EQ(array_leaf_column->type()->kind(), TypeKind::VARCHAR);

  // explore 2nd child of test_column
  auto intarrayfield_column = test_column->childAt(1);
  EXPECT_EQ(intarrayfield_column->type()->kind(), TypeKind::ARRAY);
  EXPECT_EQ(test_column->childByName("intarrayfield"), intarrayfield_column);

  // intarrayfield_column column has 1 child
  EXPECT_EQ(intarrayfield_column->size(), 1ULL);
  // explore 1st child of intarrayfield_column
  auto array_column_for_intarrayfield = intarrayfield_column->childAt(0);
  EXPECT_EQ(array_column_for_intarrayfield->type()->kind(), TypeKind::ARRAY);

  // array_column_for_intarrayfield column has 1 child
  EXPECT_EQ(array_column_for_intarrayfield->size(), 1ULL);
  // explore 1st child
  auto array_leaf_column_for_intarrayfield =
      array_column_for_intarrayfield->childAt(0);
  EXPECT_EQ(
      array_leaf_column_for_intarrayfield->type()->kind(), TypeKind::INTEGER);

  RowReaderOptions rowReaderOpts;
  auto rowType =
      ROW({"test"},
          {ROW(
              {"stringarrayfield", "intarrayfield"},
              {ARRAY(ARRAY(VARCHAR())), ARRAY(ARRAY(INTEGER()))})});
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 10, leafPool_.get());
  constexpr int kBatchSize = 1000;
  while (rowReader->next(kBatchSize, result)) {
  }
}

TEST_F(ParquetReaderTest, readDisputedNoLogicalType) {
  const std::string sample(getExampleFilePath("no_logical_type.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFileSchema(ROW({"disputed"}, {VARCHAR()}));
  auto reader = createReader(sample, readerOptions);
  auto rowType = ROW({"disputed"}, {VARCHAR()});
  auto rowReaderOpts = getReaderOpts(rowType);
  auto scanSpec = makeScanSpec(rowType);
  scanSpec->getOrCreateChild(Subfield("disputed"))
      ->setFilter(exec::equal("Yes"));
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);
  auto result = BaseVector::create(rowType, 0, leafPool_.get());
  uint64_t total = 0;
  for (;;) {
    auto n = rowReader->next(1024, result);
    if (n == 0)
      break;
    total += n;
  }
  EXPECT_GT(total, 0);
}

// Verify that when LogicalType is absent but legacy ConvertedType (e.g., UTF8)
// is present on a BYTE_ARRAY column, the reader annotates ScanSpec with the
// converted type. This enables VARCHAR pruning to rely on ConvertedType as a
// fallback.
TEST_F(ParquetReaderTest, varcharConvertedTypePropagatedWhenLogicalMissing) {
  // Use column-only fixture extracted from real data; verifies ConvertedType
  // propagation used by VARCHAR pruning.
  const std::string sample(
      getExampleFilePath("varchar_converted_type_fallback_stat_type.parquet"));
  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  // Request VARCHAR for the 'stat_type' column.
  auto rowType = ROW({"stat_type"}, {VARCHAR()});
  auto rowReaderOpts = getReaderOpts(rowType);
  auto scanSpec = makeScanSpec(rowType);
  rowReaderOpts.setScanSpec(scanSpec);

  auto reader = createReader(sample, readerOptions);
  // Annotation happens during row reader creation.
  auto rowReader = reader->createRowReader(rowReaderOpts);
  (void)rowReader;

  auto spec = scanSpec->childByName("stat_type");
  ASSERT_NE(spec, nullptr);
  // Converted type should be annotated from schema (UTF8 for textual byte
  // data).
  EXPECT_EQ(spec->convertedTypeName(), "UTF8");
}

TEST_F(ParquetReaderTest, dcMapSimple) {
  // dcmapSimple.parquet stores all the values inside dynamic columns.
  const std::string sample(getExampleFilePath("dcmapSimple.parquet"));
  // scanSpec we get from HMS will be map(varchar, varchar)
  // so DCMap reader should be able to handle mismatched types.
  auto rowType =
      ROW({"name", "age", "accounts"},
          {VARCHAR(), BIGINT(), MAP(VARCHAR(), VARCHAR())});
  dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({
      makeFlatVector<StringView>({"xeonliu", "wukong"}),
      makeFlatVector<int64_t>({18, 500}),
      makeMapVector<StringView, StringView>({
          {{"baidu", "2020-01-01"},
           {"douyin", "2012-04-05"},
           {"tencent", "2011-02-03"}},
          {{"baidu", "2015-01-01"}, {"toutiao", "2013-02-04"}},
      }),
  });

  assertReadWithReaderAndExpected(rowType, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, integerToVarcharSchemaMismatchCast) {
  // Register functions needed by the cast expression evaluator.
  functions::prestosql::registerAllScalarFunctions();

  // 1. Write a parquet file with an INTEGER column.
  auto fileSchema = ROW({"col"}, {INTEGER()});
  auto data =
      makeRowVector({"col"}, {makeFlatVector<int32_t>({1, 2, 3, 42, -100})});

  auto tempFile = exec::test::TempFilePath::create();
  {
    auto writeFile =
        std::make_unique<LocalWriteFile>(tempFile->getPath(), true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), tempFile->getPath());
    bytedance::bolt::parquet::WriterOptions writerOptions;
    writerOptions.memoryPool = rootPool_.get();
    auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
        std::move(sink), writerOptions, fileSchema);
    writer->write(data);
    writer->close();
  }

  // 2. Read the file back requesting VARCHAR type for the INTEGER column.
  //    This triggers IntegerColumnReader::makeCastExpr() which needs
  //    scanSpec->getExpressionEvaluator() to be non-null.
  auto readSchema = ROW({"col"}, {VARCHAR()});

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(tempFile->getPath(), readerOptions);

  // set expressionEvaluator on root FIRST, then add child fields.
  auto queryCtx = core::QueryCtx::create();
  exec::SimpleExpressionEvaluator evaluator(queryCtx.get(), leafPool_.get());
  auto scanSpec = std::make_shared<ScanSpec>("");
  scanSpec->setExpressionEvaluator(&evaluator);
  scanSpec->addAllChildFields(*readSchema);

  auto rowReaderOpts = getReaderOpts(readSchema);
  rowReaderOpts.setScanSpec(scanSpec);

  if (::bytedance::bolt::kSparkCompatible) {
    using CastMask = dwio::common::ParquetReaderImplicitCastMask;
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kVarcharInteger));
    EXPECT_THROW(reader->createRowReader(rowReaderOpts), BoltRuntimeError);
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kAll));
    EXPECT_THROW(reader->createRowReader(rowReaderOpts), BoltRuntimeError);
    rowReaderOpts.setParquetReaderImplicitCastMask(
        static_cast<int64_t>(CastMask::kNone));
  }

  // IntegerColumnReader's constructor calls makeCastExpr(), which
  // accesses scanSpec_->getExpressionEvaluator() on a child ScanSpec.
  auto rowReader = reader->createRowReader(rowReaderOpts);

  // 3. Actually read and verify the cast results.
  VectorPtr result = BaseVector::create(readSchema, 0, leafPool_.get());
  auto numRows = rowReader->next(10, result);
  ASSERT_EQ(numRows, 5);

  auto rowResult = result->as<RowVector>();
  auto colResult = loadedFlatChildAt<StringView>(rowResult, 0);
  ASSERT_NE(colResult, nullptr);
  EXPECT_EQ(colResult->valueAt(0).str(), "1");
  EXPECT_EQ(colResult->valueAt(1).str(), "2");
  EXPECT_EQ(colResult->valueAt(2).str(), "3");
  EXPECT_EQ(colResult->valueAt(3).str(), "42");
  EXPECT_EQ(colResult->valueAt(4).str(), "-100");
}

// Same regression test but in the reverse direction: reading a Parquet
// VARCHAR/STRING column as BIGINT, which triggers
// StringColumnReader::makeCastExpr().
TEST_F(ParquetReaderTest, varcharToBigintSchemaMismatchCast) {
  functions::prestosql::registerAllScalarFunctions();

  // 1. Write a parquet file with a VARCHAR column containing numeric strings.
  auto fileSchema = ROW({"col"}, {VARCHAR()});
  auto data = makeRowVector(
      {"col"}, {makeFlatVector<StringView>({"100", "200", "300", "-42", "0"})});

  auto tempFile = exec::test::TempFilePath::create();
  {
    auto writeFile =
        std::make_unique<LocalWriteFile>(tempFile->getPath(), true, false);
    auto sink = std::make_unique<dwio::common::WriteFileSink>(
        std::move(writeFile), tempFile->getPath());
    bytedance::bolt::parquet::WriterOptions writerOptions;
    writerOptions.memoryPool = rootPool_.get();
    auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
        std::move(sink), writerOptions, fileSchema);
    writer->write(data);
    writer->close();
  }

  // 2. Read the file back requesting BIGINT type for the VARCHAR column.
  auto readSchema = ROW({"col"}, {BIGINT()});

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(tempFile->getPath(), readerOptions);

  auto queryCtx = core::QueryCtx::create();
  exec::SimpleExpressionEvaluator evaluator(queryCtx.get(), leafPool_.get());
  auto scanSpec = std::make_shared<ScanSpec>("");
  scanSpec->setExpressionEvaluator(&evaluator);
  scanSpec->addAllChildFields(*readSchema);

  auto rowReaderOpts = getReaderOpts(readSchema);
  rowReaderOpts.setScanSpec(scanSpec);

  if (!::bytedance::bolt::kSparkCompatible) {
    EXPECT_THROW(reader->createRowReader(rowReaderOpts), BoltRuntimeError);
    return;
  }

  // Spark allows this implicit cast by default, but callers can opt out.
  using CastMask = dwio::common::ParquetReaderImplicitCastMask;
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kVarcharInteger));
  EXPECT_THROW(reader->createRowReader(rowReaderOpts), BoltRuntimeError);
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kAll));
  EXPECT_THROW(reader->createRowReader(rowReaderOpts), BoltRuntimeError);
  rowReaderOpts.setParquetReaderImplicitCastMask(
      static_cast<int64_t>(CastMask::kNone));

  // In SPARK-compatible builds, schema mismatch is allowed and cast is applied.
  auto rowReader = reader->createRowReader(rowReaderOpts);

  VectorPtr result = BaseVector::create(readSchema, 0, leafPool_.get());
  auto numRows = rowReader->next(10, result);
  ASSERT_EQ(numRows, 5);

  auto rowResult = result->as<RowVector>();
  auto colVector = rowResult->childAt(0);
  ASSERT_NE(colVector, nullptr);
  // The result may be dictionary-encoded after cast, so decode it.
  DecodedVector decoded(*colVector, SelectivityVector(numRows));
  for (int i = 0; i < numRows; ++i) {
    ASSERT_FALSE(decoded.isNullAt(i));
  }
  EXPECT_EQ(decoded.valueAt<int64_t>(0), 100);
  EXPECT_EQ(decoded.valueAt<int64_t>(1), 200);
  EXPECT_EQ(decoded.valueAt<int64_t>(2), 300);
  EXPECT_EQ(decoded.valueAt<int64_t>(3), -42);
  EXPECT_EQ(decoded.valueAt<int64_t>(4), 0);
}

TEST_F(ParquetReaderTest, fusedLevelConversionContinuousReads) {
  auto data = makeFusedLevelConversionData();
  auto file = writeFusedLevelConversionData(data);

  for (const vector_size_t batchSize : {1, 31, 1024, 4096}) {
    auto reader = makeFusedLevelConversionReader(file->path, data);
    VectorPtr result = BaseVector::create(data->type(), 0, leafPool_.get());
    vector_size_t offset = 0;
    while (reader->next(batchSize, result)) {
      assertEqualVectorPart(data, result, offset);
      offset += result->size();
    }
    EXPECT_EQ(offset, kFusedLevelConversionRows);
  }
}

TEST_F(ParquetReaderTest, fusedLevelConversionNonContiguousReads) {
  auto data = makeFusedLevelConversionData();
  auto file = writeFusedLevelConversionData(data);
  auto reader = makeFusedLevelConversionReader(file->path, data);
  VectorPtr result = BaseVector::create(data->type(), 0, leafPool_.get());
  vector_size_t offset = 0;
  for (const auto& [skipSize, readSize] :
       std::vector<std::pair<vector_size_t, vector_size_t>>{
           {7, 3}, {101, 17}, {2'047, 33}, {4'096, 127}}) {
    EXPECT_EQ(reader->skip(skipSize), skipSize);
    offset += skipSize;
    ASSERT_GT(reader->next(readSize, result), 0);
    assertEqualVectorPart(data, result, offset);
    offset += result->size();
  }
}

TEST_F(ParquetReaderTest, fusedLevelConversionTopLevelFilter) {
  auto data = makeFusedLevelConversionData();
  auto file = writeFusedLevelConversionData(data);
  auto scanSpec = makeScanSpec(asRowType(data->type()));
  scanSpec->getOrCreateChild("id")->setFilter(
      exec::bigintOr(exec::between(1'000, 1'999), exec::between(7'000, 7'999)));
  auto reader = makeFusedLevelConversionReader(file->path, data, scanSpec);
  VectorPtr result = BaseVector::create(data->type(), 0, leafPool_.get());
  vector_size_t totalRows = 0;
  while (reader->next(257, result)) {
    auto* rows = result->as<RowVector>();
    auto* ids = rows->childAt(0)->as<FlatVector<int64_t>>();
    for (vector_size_t row = 0; row < rows->size(); ++row) {
      const auto originalRow = static_cast<vector_size_t>(ids->valueAt(row));
      ASSERT_TRUE(
          (originalRow >= 1'000 && originalRow <= 1'999) ||
          (originalRow >= 7'000 && originalRow <= 7'999));
      ASSERT_TRUE(data->equalValueAt(result.get(), originalRow, row))
          << "original row " << originalRow;
    }
    totalRows += result->size();
  }
  EXPECT_EQ(totalRows, 2'000);
}

TEST_F(ParquetReaderTest, repDefLengthsExposeOnlyConvertedValues) {
  constexpr int32_t kPoison = 0x5a5a5a5a;
  const std::vector<int16_t> definitions = {0, 1, 2, 3, 4, 4, 2, 0};
  const std::vector<int16_t> repetitions = {0, 0, 0, 0, 0, 1, 0, 0};
  const std::vector<int32_t> expectedLengths = {0, 0, 0, 1, 2, 0, 0};

  bytedance::bolt::parquet::arrow::LevelInfo listInfo;
  listInfo.rep_level = 1;
  listInfo.def_level = 3;
  bytedance::bolt::parquet::arrow::LevelInfo structInfo;
  structInfo.rep_level = 0;
  structInfo.def_level = 1;

  for (const bool fused : {false, true}) {
    auto lengths = AlignedBuffer::allocate<int32_t>(
        definitions.size() + 1, leafPool_.get());
    std::fill_n(lengths->asMutable<int32_t>(), definitions.size() + 1, kPoison);

    bytedance::bolt::parquet::arrow::ValidityBitmapInputOutput listOutput;
    listOutput.values_read_upper_bound = definitions.size();
    if (fused) {
      bytedance::bolt::parquet::arrow::ValidityBitmapInputOutput structOutput;
      structOutput.values_read_upper_bound = definitions.size();
      ASSERT_TRUE(bytedance::bolt::parquet::arrow::
                      DefRepLevelsToListLengthsAndStructBitmap(
                          definitions.data(),
                          repetitions.data(),
                          definitions.size(),
                          listInfo,
                          structInfo,
                          &listOutput,
                          lengths->asMutable<int32_t>(),
                          &structOutput));
    } else {
      bytedance::bolt::parquet::arrow::DefRepLevelsToListLengths(
          definitions.data(),
          repetitions.data(),
          definitions.size(),
          listInfo,
          &listOutput,
          lengths->asMutable<int32_t>());
    }

    ASSERT_EQ(listOutput.values_read, expectedLengths.size());
    EXPECT_EQ(
        std::vector<int32_t>(
            lengths->as<int32_t>(),
            lengths->as<int32_t>() + listOutput.values_read),
        expectedLengths);
    for (auto i = listOutput.values_read;
         i < static_cast<int64_t>(definitions.size() + 1);
         ++i) {
      EXPECT_EQ(lengths->as<int32_t>()[i], kPoison);
    }

    lengths->setSize(listOutput.values_read * sizeof(int32_t));
    RepeatedLengths repeatedLengths;
    repeatedLengths.setLengths(std::move(lengths));
    std::vector<int32_t> consumed(definitions.size() + 1, kPoison);
    repeatedLengths.readLengths(consumed.data(), consumed.size());
    EXPECT_EQ(consumed, std::vector<int32_t>({0, 0, 0, 1, 2, 0, 0, 0, 0}));
  }
}

TEST_F(ParquetReaderTest, readVariantParquet) {
  const std::string sample(getVariantFixturePath("variant_sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 4ULL);

  auto type = reader->typeWithId();
  EXPECT_EQ(type->size(), 2ULL);
  auto col0 = type->childAt(0);
  auto col1 = type->childAt(1);
  EXPECT_EQ(col0->type()->kind(), TypeKind::INTEGER);
  EXPECT_EQ(col1->type()->kind(), TypeKind::ROW);
  EXPECT_EQ(col1->type()->size(), 2);
  EXPECT_EQ(col1->type()->childAt(0)->kind(), TypeKind::VARBINARY);
  EXPECT_EQ(col1->type()->childAt(1)->kind(), TypeKind::VARBINARY);

  auto rowType = ROW({"id", "v"}, {INTEGER(), VARIANT()});
  auto rowReaderOpts = getReaderOpts(rowType);
  auto scanSpec = std::make_shared<bytedance::bolt::common::ScanSpec>("");
  scanSpec->addFieldRecursively("id", *rowType->childAt(0), 0);
  scanSpec->addFieldRecursively("v", *VARIANT(), 1);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 4, leafPool_.get());
  auto rowsRead = rowReader->next(10, result);
  EXPECT_EQ(rowsRead, 4);
  EXPECT_EQ(result->size(), 4);

  auto row = result->as<RowVector>();
  auto ids = loadedFlatChildAt<int32_t>(row, 0);
  EXPECT_EQ(ids->valueAt(0), 1);
  EXPECT_EQ(ids->valueAt(1), 2);
  EXPECT_EQ(ids->valueAt(2), 3);
  EXPECT_EQ(ids->valueAt(3), 4);

  auto variants = loadedChildAt(row, 1)->as<VariantVector>();
  std::vector<std::string> expectedJson = {
      "{\"a\":1,\"b\":[true,\"x\"],\"c\":{\"d\":3.14}}",
      "[1,2,3]",
      "\"hello\"",
      "null"};
  auto decodeValue = [&](const VariantValue& value) -> std::string {
    if (value.value.empty()) {
      return "null";
    }
    if (value.metadata.empty()) {
      if (simdjson::validate_utf8(value.value.data(), value.value.size())) {
        return std::string(value.value.data(), value.value.size());
      }
      return "null";
    }
    auto decoded = bytedance::bolt::functions::sparksql::variant::
        SparkVariantReader::decode(value.value, value.metadata);
    return decoded.value_or("null");
  };
  simdjson::dom::parser parser;
  for (int i = 0; i < 3; ++i) {
    auto value = variants->valueAt(i);
    EXPECT_FALSE(variants->isNullAt(i));
    EXPECT_FALSE(value.metadata.empty());
    EXPECT_EQ(
        static_cast<uint8_t>(value.metadata.data()[0]),
        bytedance::bolt::functions::sparksql::variant::VERSION);
    auto decoded = decodeValue(value);
    EXPECT_EQ(decoded, expectedJson[i]);
    simdjson::dom::element doc;
    EXPECT_EQ(parser.parse(decoded).get(doc), simdjson::SUCCESS);
  }
  auto value3 = variants->valueAt(3);
  auto decoded3 = decodeValue(value3);
  EXPECT_EQ(decoded3, expectedJson[3]);

  auto variantGet = [&](const VariantValue& value, const StringView& path) {
    auto out = makeFlatVector<StringView>(1);
    exec::StringWriter<> writer(out.get(), 0);
    bytedance::bolt::functions::sparksql::VariantGetFunction<exec::VectorExec>
        func;
    auto ok = func.call(writer, value, path);
    if (ok) {
      writer.finalize();
      return std::make_pair(ok, std::string(out->valueAt(0)));
    }
    return std::make_pair(ok, std::string());
  };

  auto [ok0, v0] = variantGet(variants->valueAt(0), "$.c.d");
  EXPECT_TRUE(ok0);
  EXPECT_EQ(v0, "3.14");
  auto [ok1, v1] = variantGet(variants->valueAt(0), "$.b[1]");
  EXPECT_TRUE(ok1);
  EXPECT_EQ(v1, "x");
  auto [ok2, v2] = variantGet(variants->valueAt(1), "$[2]");
  EXPECT_TRUE(ok2);
  EXPECT_EQ(v2, "3");
  auto [ok3, v3] = variantGet(variants->valueAt(2), "$");
  EXPECT_TRUE(ok3);
  EXPECT_EQ(v3, "hello");
  auto [ok4, v4] = variantGet(variants->valueAt(3), "$");
  // A VARIANT encoding of JSON null correctly decodes to "null".
  // With the std::optional decode fix, this is no longer confused with
  // a decode failure.
  EXPECT_TRUE(ok4);
  EXPECT_EQ(v4, "null");
}

TEST_F(ParquetReaderTest, readVariantParquetScanSpecOrderMismatch) {
  const std::string sample(getVariantFixturePath("variant_sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);

  auto rowType = ROW({"id", "v"}, {INTEGER(), VARIANT()});
  auto rowReaderOpts = getReaderOpts(rowType);

  // Intentionally add VARIANT children in reverse order.
  auto scanSpec = std::make_shared<bytedance::bolt::common::ScanSpec>("");
  scanSpec->addFieldRecursively("id", *rowType->childAt(0), 0);
  auto vSpec = scanSpec->addField("v", 1);
  vSpec->addFieldRecursively(
      "metadata",
      *rowType->childAt(1)->childAt(1),
      bytedance::bolt::common::ScanSpec::kNoChannel);
  vSpec->addFieldRecursively(
      "value",
      *rowType->childAt(1)->childAt(0),
      bytedance::bolt::common::ScanSpec::kNoChannel);
  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 4, leafPool_.get());
  auto rowsRead = rowReader->next(10, result);
  EXPECT_EQ(rowsRead, 4);

  auto row = result->as<RowVector>();
  auto variants = loadedChildAt(row, 1)->as<VariantVector>();

  auto variantGet = [&](const VariantValue& value, const StringView& path) {
    auto out = makeFlatVector<StringView>(1);
    exec::StringWriter<> writer(out.get(), 0);
    bytedance::bolt::functions::sparksql::VariantGetFunction<exec::VectorExec>
        func;
    auto ok = func.call(writer, value, path);
    if (ok) {
      writer.finalize();
      return std::make_pair(ok, std::string(out->valueAt(0)));
    }
    return std::make_pair(ok, std::string());
  };

  // If the reader fails to correct the ordering mismatch, this lookup is
  // expected to fail.
  auto [ok0, v0] = variantGet(variants->valueAt(0), "$.c.d");
  EXPECT_TRUE(ok0);
  EXPECT_EQ(v0, "3.14");
}

TEST_F(ParquetReaderTest, readVariantParquetPrimitivesSpark) {
  const std::string sample(getVariantFixturePath("variant_primitives.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 12ULL);

  auto rowType = ROW({"id", "v"}, {INTEGER(), VARIANT()});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 12, leafPool_.get());
  auto rowsRead = rowReader->next(100, result);
  EXPECT_EQ(rowsRead, 12);

  auto row = result->as<RowVector>();
  auto ids = loadedFlatChildAt<int32_t>(row, 0);
  auto variants = loadedChildAt(row, 1)->as<VariantVector>();

  auto decodeValue = [&](const VariantValue& value) -> std::string {
    if (value.value.empty()) {
      return "null";
    }
    auto decoded = bytedance::bolt::functions::sparksql::variant::
        SparkVariantReader::decode(value.value, value.metadata);
    return decoded.value_or("null");
  };

  auto variantGet = [&](const VariantValue& value, const StringView& path) {
    auto out = makeFlatVector<StringView>(1);
    exec::StringWriter<> writer(out.get(), 0);
    bytedance::bolt::functions::sparksql::VariantGetFunction<exec::VectorExec>
        func;
    auto ok = func.call(writer, value, path);
    if (ok) {
      writer.finalize();
      return std::make_pair(ok, std::string(out->valueAt(0)));
    }
    return std::make_pair(ok, std::string());
  };

  simdjson::dom::parser parser;
  for (int i = 0; i < 12; ++i) {
    EXPECT_EQ(ids->valueAt(i), i + 1);
    auto decoded = decodeValue(variants->valueAt(i));
    if (decoded != "null") {
      simdjson::dom::element doc;
      EXPECT_EQ(parser.parse(decoded).get(doc), simdjson::SUCCESS);
    }
  }

  // Spot-check path extraction across different shapes.
  auto [okObj, vObj] = variantGet(variants->valueAt(0), "$.c.d");
  EXPECT_TRUE(okObj);
  EXPECT_EQ(vObj, "3.14");

  auto [okArr, vArr] = variantGet(variants->valueAt(1), "$[4].k");
  EXPECT_TRUE(okArr);
  EXPECT_EQ(vArr, "v");

  auto [okNum, vNum] = variantGet(variants->valueAt(6), "$");
  EXPECT_TRUE(okNum);
  EXPECT_EQ(vNum, "2147483648");

  // Validate that Spark metadata dictionary is parseable for non-trivial keys.
  auto dictForComplexKeys = bytedance::bolt::functions::sparksql::variant::
      SparkVariantReader::parseDictionary(variants->valueAt(8).metadata);
  EXPECT_FALSE(dictForComplexKeys.empty());
  bool hasSpaceKey = false;
  bool hasQuoteKey = false;
  for (const auto& k : dictForComplexKeys) {
    if (k == "space_key") {
      hasSpaceKey = true;
    }
    if (k == "quote_key") {
      hasQuoteKey = true;
    }
  }
  EXPECT_TRUE(hasSpaceKey);
  EXPECT_TRUE(hasQuoteKey);

  // Ensure the Spark payload can be decoded.
  auto decodedComplex = decodeValue(variants->valueAt(8));
  EXPECT_NE(decodedComplex, "null");

  auto [okSpace, vSpace] = variantGet(variants->valueAt(8), "$.space_key");
  EXPECT_TRUE(okSpace);
  EXPECT_EQ(vSpace, "ok");

  auto [okQuote, vQuote] = variantGet(variants->valueAt(8), "$.quote_key");
  EXPECT_TRUE(okQuote);
  EXPECT_EQ(vQuote, "2");

  auto [okNull, vNull] = variantGet(variants->valueAt(11), "$");
  // JSON null is now correctly returned instead of being confused with
  // a decode failure (fix #5/N6).
  EXPECT_TRUE(okNull);
  EXPECT_EQ(vNull, "null");
}

TEST_F(ParquetReaderTest, readVariantParquetNestedSpark) {
  const std::string sample(getVariantFixturePath("variant_nested.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 2ULL);

  auto stType = ROW({"v1", "v2"}, {VARIANT(), VARIANT()});
  auto rowType =
      ROW({"id", "arr", "m", "st"},
          {INTEGER(), ARRAY(VARIANT()), MAP(VARCHAR(), VARIANT()), stType});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 2, leafPool_.get());
  auto rowsRead = rowReader->next(10, result);
  EXPECT_EQ(rowsRead, 2);

  auto row = result->as<RowVector>();
  auto arr = loadedChildAt(row, 1)->as<ArrayVector>();
  auto map = loadedChildAt(row, 2)->as<MapVector>();
  auto st = loadedChildAt(row, 3)->as<RowVector>();

  auto variantGet = [&](const VariantValue& value, const StringView& path) {
    auto out = makeFlatVector<StringView>(1);
    exec::StringWriter<> writer(out.get(), 0);
    bytedance::bolt::functions::sparksql::VariantGetFunction<exec::VectorExec>
        func;
    auto ok = func.call(writer, value, path);
    if (ok) {
      writer.finalize();
      return std::make_pair(ok, std::string(out->valueAt(0)));
    }
    return std::make_pair(ok, std::string());
  };

  // ARRAY<VARIANT>
  EXPECT_EQ(arr->sizeAt(0), 3);
  auto arrElements = arr->elements()->as<VariantVector>();
  auto offset0 = arr->offsetAt(0);
  auto [okY, vY] = variantGet(arrElements->valueAt(offset0), "$.y[1]");
  EXPECT_TRUE(okY);
  EXPECT_EQ(vY, "2");

  // MAP<VARCHAR, VARIANT>
  EXPECT_EQ(map->sizeAt(0), 2);
  auto keyVec = map->mapKeys()->as<SimpleVector<StringView>>();
  auto valVec = map->mapValues()->as<VariantVector>();
  auto mapOffset0 = map->offsetAt(0);
  std::string gotK2;
  for (int i = 0; i < 2; ++i) {
    if (keyVec->valueAt(mapOffset0 + i) == StringView("k2")) {
      auto [ok, v] = variantGet(valVec->valueAt(mapOffset0 + i), "$");
      EXPECT_TRUE(ok);
      gotK2 = v;
    }
  }
  EXPECT_EQ(gotK2, "s");

  // STRUCT<VARIANT, VARIANT>
  auto v1 = loadedChildAt(st, 0)->as<VariantVector>()->valueAt(0);
  auto v2 = loadedChildAt(st, 1)->as<VariantVector>()->valueAt(0);
  auto [okA, a] = variantGet(v1, "$.a");
  EXPECT_TRUE(okA);
  EXPECT_EQ(a, "1");
  auto [okEmptyArr, emptyArr] = variantGet(v2, "$");
  EXPECT_TRUE(okEmptyArr);
  EXPECT_EQ(emptyArr, "[]");
}

TEST_F(ParquetReaderTest, readVariantParquetRawJsonStruct) {
  const std::string sample(getVariantFixturePath("variant_rawjson.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 4ULL);

  auto rowType = ROW({"id", "v"}, {INTEGER(), VARIANT()});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 4, leafPool_.get());
  auto rowsRead = rowReader->next(10, result);
  EXPECT_EQ(rowsRead, 4);

  auto row = result->as<RowVector>();
  auto variants = loadedChildAt(row, 1)->as<VariantVector>();

  // Raw JSON payloads are expected to have empty metadata.
  EXPECT_TRUE(variants->valueAt(0).metadata.empty());
  EXPECT_TRUE(variants->valueAt(1).metadata.empty());
  EXPECT_TRUE(variants->valueAt(2).metadata.empty());
  EXPECT_TRUE(variants->valueAt(3).metadata.empty());

  auto variantGet = [&](const VariantValue& value, const StringView& path) {
    auto out = makeFlatVector<StringView>(1);
    exec::StringWriter<> writer(out.get(), 0);
    bytedance::bolt::functions::sparksql::VariantGetFunction<exec::VectorExec>
        func;
    auto ok = func.call(writer, value, path);
    if (ok) {
      writer.finalize();
      return std::make_pair(ok, std::string(out->valueAt(0)));
    }
    return std::make_pair(ok, std::string());
  };

  auto [okA, a] = variantGet(variants->valueAt(0), "$.a");
  EXPECT_TRUE(okA);
  EXPECT_EQ(a, "1");

  auto [okStr, s] = variantGet(variants->valueAt(2), "$");
  EXPECT_TRUE(okStr);
  EXPECT_EQ(s, "hello");

  auto [okNull, vNull] = variantGet(variants->valueAt(3), "$");
  EXPECT_FALSE(okNull);
  EXPECT_TRUE(vNull.empty());
}

TEST_F(ParquetReaderTest, readVariantParquetRawParts) {
  const std::string sample(getVariantFixturePath("variant_sample.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  auto rowType = ROW({"id", "v"}, {INTEGER(), VARIANT()});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto result = BaseVector::create(rowType, 4, leafPool_.get());
  auto rowsRead = rowReader->next(10, result);
  EXPECT_EQ(rowsRead, 4);
  EXPECT_EQ(result->size(), 4);

  auto row = result->as<RowVector>();
  auto variants = loadedChildAt(row, 1)->as<VariantVector>();

  for (int i = 0; i < 4; ++i) {
    if (variants->isNullAt(i)) {
      continue;
    }
    auto value = variants->valueAt(i);
    EXPECT_GT(value.value.size(), 0);
    if (!value.metadata.empty()) {
      auto decoded = bytedance::bolt::functions::sparksql::variant::
          SparkVariantReader::decode(value.value, value.metadata);
      EXPECT_TRUE(decoded.has_value());
      EXPECT_FALSE(decoded->empty());
    }
  }
}

TEST_F(ParquetReaderTest, dcMapNested) {
  const std::string sample(getExampleFilePath("dcmapNested.parquet"));
  auto rowType =
      ROW({"name", "age", "contact"},
          {VARCHAR(),
           BIGINT(),
           ROW({"city", "phone"},
               {VARCHAR(),
                ROW({"key_value", "dynamic_column"},
                    {MAP(VARCHAR(), VARCHAR()),
                     ROW({"value_0",
                          "value_1",
                          "value_2",
                          "value_3",
                          "value_4",
                          "value_5"},
                         {VARCHAR(),
                          VARCHAR(),
                          VARCHAR(),
                          VARCHAR(),
                          VARCHAR(),
                          VARCHAR()})})})});

  dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({
      makeFlatVector<StringView>({"xeonliu", "wukong"}),
      makeFlatVector<int64_t>({18, 500}),
      makeRowVector(
          {makeFlatVector<StringView>({"Shanghai", "Beijing"}),
           makeMapVector<StringView, StringView>(
               {{{"tangchenyipin", "021-88880001"},
                 {"zhongliangyihao", "021-88880002"},
                 {"hepingfandian", "021-88880003"}},
                {{"erhuan", "010-66660001"},
                 {"sanhuan", "010-66660002"},
                 {"sihuan", "010-66660003"}}})}),
  });

  assertReadWithReaderAndExpected(rowType, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, dcMapContainsMap) {
  // dcmapContainsMap.parquet stores values of "tencent" and "toutiao"
  // in dynamic columns and other kv pairs in MAP part of DCMAP.
  const std::string sample(getExampleFilePath("dcmapContainsMap.parquet"));
  // scanSpec we get from HMS will be map(varchar, varchar)
  // so DCMap reader should be able to handle mismatched types.
  auto rowType =
      ROW({"name", "age", "accounts"},
          {VARCHAR(), BIGINT(), MAP(VARCHAR(), VARCHAR())});
  dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  auto expected = makeRowVector({
      makeFlatVector<StringView>({"xeon_liu", "wukong"}),
      makeFlatVector<int64_t>({18, 500}),
      makeMapVector<StringView, StringView>({
          {{"douyin", "2012-04-05"},
           {"baidu", "2010-01-01"},
           {"tencent", "2011-02-03"}},
          {{"toutiao", "2013-02-04"}, {"baidu", "2015-01-01"}},
      }),
  });

  assertReadWithReaderAndExpected(rowType, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, dcMapStaticNullValuesKeepKeys) {
  // dcmapNullValues.parquet stores null-valued entries in the key_value MAP
  // part of DCMAP. map_keys should still expose these keys.
  const std::string sample(getExampleFilePath("dcmapNullValues.parquet"));
  auto rowType = ROW({"accounts"}, {MAP(VARCHAR(), VARCHAR())});
  dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(sample, readerOpts);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  std::vector<std::optional<
      std::vector<std::pair<std::string, std::optional<std::string>>>>>
      maps = {
          std::vector<std::pair<std::string, std::optional<std::string>>>{
              {"null_key", std::nullopt}, {"value_key", "v1"}},
          std::vector<std::pair<std::string, std::optional<std::string>>>{
              {"cold_key", std::nullopt}},
      };
  auto expected = makeRowVector({
      makeNullableMapVector<std::string, std::string>(maps),
  });

  assertReadWithReaderAndExpected(rowType, *rowReader, expected, *leafPool_);
}

TEST_F(ParquetReaderTest, readNestedMap) {
  // Verifies reading a parquet file with a nested
  // MAP<VARCHAR, MAP<VARCHAR, BIGINT>> column.
  //
  // nested_map.parquet schema (one row group, 5 rows):
  //   message schema {
  //     optional int64 id;
  //     optional group data (MAP) {
  //       repeated group key_value {
  //         required binary key (STRING);
  //         optional group value (MAP) {
  //           repeated group key_value {
  //             required binary key (STRING);
  //             optional int64 value;
  //           }
  //         }
  //       }
  //     }
  //   }
  // Row contents:
  //   id=10, data={"a":{"x":1,"y":2}, "b":{"z":3}}
  //   id=20, data=null
  //   id=30, data={"k":{}, "m":{"q":7}}
  //   id=40, data={"only":{"w":100,"x":101,"y":102}}
  //   id=50, data={}
  const std::string sample(getExampleFilePath("nested_map.parquet"));

  bytedance::bolt::dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  auto reader = createReader(sample, readerOptions);
  EXPECT_EQ(reader->numberOfRows(), 5ULL);

  auto fileRowType = reader->rowType();
  ASSERT_EQ(fileRowType->size(), 2ULL);
  EXPECT_TRUE(fileRowType->containsChild("id"));
  EXPECT_TRUE(fileRowType->containsChild("data"));
  auto nestedMapType = fileRowType->findChild("data");
  ASSERT_EQ(nestedMapType->kind(), TypeKind::MAP);
  EXPECT_EQ(nestedMapType->asMap().keyType()->kind(), TypeKind::VARCHAR);
  ASSERT_EQ(nestedMapType->asMap().valueType()->kind(), TypeKind::MAP);
  EXPECT_EQ(
      nestedMapType->asMap().valueType()->asMap().keyType()->kind(),
      TypeKind::VARCHAR);
  EXPECT_EQ(
      nestedMapType->asMap().valueType()->asMap().valueType()->kind(),
      TypeKind::BIGINT);

  auto rowType =
      ROW({"id", "data"}, {BIGINT(), MAP(VARCHAR(), MAP(VARCHAR(), BIGINT()))});
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(makeScanSpec(rowType));
  auto rowReader = reader->createRowReader(rowReaderOpts);

  VectorPtr result = BaseVector::create(rowType, 0, leafPool_.get());
  auto rowsRead = rowReader->next(100, result);
  ASSERT_EQ(rowsRead, 5);
  ASSERT_EQ(result->size(), 5);

  auto row = result->as<RowVector>();
  ASSERT_NE(row, nullptr);

  // Validate the BIGINT id column.
  auto idVec = row->childAt(0)->loadedVector()->as<SimpleVector<int64_t>>();
  ASSERT_NE(idVec, nullptr);
  EXPECT_EQ(idVec->valueAt(0), 10);
  EXPECT_EQ(idVec->valueAt(1), 20);
  EXPECT_EQ(idVec->valueAt(2), 30);
  EXPECT_EQ(idVec->valueAt(3), 40);
  EXPECT_EQ(idVec->valueAt(4), 50);

  // Validate the outer MAP<VARCHAR, MAP<VARCHAR, BIGINT>> structure.
  auto outerMap = row->childAt(1)->loadedVector()->as<MapVector>();
  ASSERT_NE(outerMap, nullptr);
  ASSERT_EQ(outerMap->size(), 5);
  EXPECT_EQ(outerMap->mapKeys()->typeKind(), TypeKind::VARCHAR);
  auto innerMap = outerMap->mapValues()->loadedVector()->as<MapVector>();
  ASSERT_NE(innerMap, nullptr);
  EXPECT_EQ(innerMap->mapKeys()->typeKind(), TypeKind::VARCHAR);
  EXPECT_EQ(innerMap->mapValues()->typeKind(), TypeKind::BIGINT);

  auto outerKeys = outerMap->mapKeys()->as<SimpleVector<StringView>>();
  auto innerKeys = innerMap->mapKeys()->as<SimpleVector<StringView>>();
  auto innerValues = innerMap->mapValues()->as<SimpleVector<int64_t>>();
  ASSERT_NE(outerKeys, nullptr);
  ASSERT_NE(innerKeys, nullptr);
  ASSERT_NE(innerValues, nullptr);

  // Helper: collect outer entries of a row as (key, [(innerKey, innerValue)]).
  auto collectOuter = [&](vector_size_t rowIdx) {
    std::vector<
        std::pair<std::string, std::vector<std::pair<std::string, int64_t>>>>
        out;
    auto offset = outerMap->offsetAt(rowIdx);
    auto size = outerMap->sizeAt(rowIdx);
    for (vector_size_t i = 0; i < size; ++i) {
      auto outerIdx = offset + i;
      std::string outerKey(outerKeys->valueAt(outerIdx));
      std::vector<std::pair<std::string, int64_t>> innerEntries;
      auto innerOffset = innerMap->offsetAt(outerIdx);
      auto innerSize = innerMap->sizeAt(outerIdx);
      for (vector_size_t j = 0; j < innerSize; ++j) {
        auto innerIdx = innerOffset + j;
        innerEntries.emplace_back(
            std::string(innerKeys->valueAt(innerIdx)),
            innerValues->valueAt(innerIdx));
      }
      out.emplace_back(std::move(outerKey), std::move(innerEntries));
    }
    return out;
  };

  // Row 0: {"a":{"x":1,"y":2}, "b":{"z":3}}
  EXPECT_FALSE(outerMap->isNullAt(0));
  {
    auto entries = collectOuter(0);
    ASSERT_EQ(entries.size(), 2);
    EXPECT_EQ(entries[0].first, "a");
    EXPECT_EQ(
        entries[0].second,
        (std::vector<std::pair<std::string, int64_t>>{{"x", 1}, {"y", 2}}));
    EXPECT_EQ(entries[1].first, "b");
    EXPECT_EQ(
        entries[1].second,
        (std::vector<std::pair<std::string, int64_t>>{{"z", 3}}));
  }

  // Row 1: null outer map.
  EXPECT_TRUE(outerMap->isNullAt(1));

  // Row 2: {"k":{}, "m":{"q":7}}
  EXPECT_FALSE(outerMap->isNullAt(2));
  {
    auto entries = collectOuter(2);
    ASSERT_EQ(entries.size(), 2);
    EXPECT_EQ(entries[0].first, "k");
    EXPECT_TRUE(entries[0].second.empty());
    EXPECT_EQ(entries[1].first, "m");
    EXPECT_EQ(
        entries[1].second,
        (std::vector<std::pair<std::string, int64_t>>{{"q", 7}}));
  }

  // Row 3: {"only":{"w":100,"x":101,"y":102}}
  EXPECT_FALSE(outerMap->isNullAt(3));
  {
    auto entries = collectOuter(3);
    ASSERT_EQ(entries.size(), 1);
    EXPECT_EQ(entries[0].first, "only");
    EXPECT_EQ(
        entries[0].second,
        (std::vector<std::pair<std::string, int64_t>>{
            {"w", 100}, {"x", 101}, {"y", 102}}));
  }

  // Row 4: empty outer map.
  EXPECT_FALSE(outerMap->isNullAt(4));
  EXPECT_EQ(outerMap->sizeAt(4), 0);

  EXPECT_FALSE(rowReader->next(100, result));
}

TEST_F(ParquetReaderTest, projectedChunkDataAndRepDefsShareRead) {
  const auto path = getExampleFilePath("row_map_array.parquet");
  const auto fullStructType =
      ROW({"c0", "c1"}, {BIGINT(), MAP(VARCHAR(), ARRAY(INTEGER()))});
  const auto fullType = ROW({"c"}, {fullStructType});
  const auto primitiveProjection = ROW({"c"}, {ROW({"c0"}, {BIGINT()})});
  const auto complexProjection =
      ROW({"c"}, {ROW({"c1"}, {MAP(VARCHAR(), ARRAY(INTEGER()))})});

  auto scan = [&](const RowTypePtr& rowType) {
    auto file = std::make_shared<CountingReadFile>(
        std::make_shared<LocalReadFile>(path));
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    readerOptions.setFilePreloadThreshold(0);
    readerOptions.setFooterEstimatedSize(8);
    auto input = std::make_unique<DirectBufferedInput>(
        file,
        MetricsLog::voidLog(),
        1,
        nullptr,
        1,
        std::make_shared<io::IoStatistics>(),
        nullptr,
        readerOptions,
        nullptr);
    auto reader =
        std::make_unique<ParquetReader>(std::move(input), readerOptions);
    EXPECT_EQ(reader->fileMetaData().numRowGroups(), 1);
    file->resetCounts();

    auto rowReaderOptions = getReaderOpts(rowType);
    rowReaderOptions.setScanSpec(makeScanSpec(rowType));
    auto rowReader = reader->createRowReader(rowReaderOptions);
    VectorPtr result = BaseVector::create(rowType, 0, leafPool_.get());
    uint64_t rows = 0;
    while (rowReader->next(1024, result) > 0) {
      rows += result->size();
      EXPECT_FALSE(result->toString(0).empty());
    }
    EXPECT_EQ(rows, 1);
    return std::pair{file->readCalls(), file->readBytes()};
  };

  const auto fullScan = scan(fullType);
  const auto primitiveScan = scan(primitiveProjection);
  const auto complexScan = scan(complexProjection);
  EXPECT_EQ(fullScan.first, 1);
  EXPECT_EQ(primitiveScan.first, 1);
  EXPECT_EQ(complexScan.first, 1);
  EXPECT_LT(primitiveScan.second, fullScan.second);
  EXPECT_LT(complexScan.second, fullScan.second);
}

TEST_F(ParquetReaderTest, streamingWindowControlsRepDefPath) {
  constexpr vector_size_t kSize = 32;
  auto arrays = makeArrayVector<int64_t>(
      kSize,
      [](auto row) { return row % 5; },
      [](auto row, auto index) { return row * 100 + index; });
  auto maps = vectorMaker_.mapVector<int32_t, int64_t>(
      kSize,
      [](auto row) { return row % 4; },
      [](auto row, auto index) { return index; },
      [](auto row, auto index) { return row * 1'000 + index; });
  auto data = makeRowVector(
      {"id", "array_values", "map_values"},
      {makeFlatVector<int64_t>(kSize, [](auto row) { return row; }),
       arrays,
       maps});
  auto file = writeTempParquet({data});
  auto rowType = asRowType(data->type());

  for (const auto& [windowSize, expectedPairCalls] :
       std::vector<std::pair<int32_t, uint64_t>>{{0, 0}, {2'048, 3}}) {
    SCOPED_TRACE(windowSize);
    auto pairCalls = std::make_shared<std::atomic<uint64_t>>(0);
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    auto input = std::make_unique<CountingBufferedInput>(
        std::make_shared<LocalReadFile>(file->getPath()),
        readerOptions.getMemoryPool(),
        pairCalls);
    auto reader =
        std::make_unique<ParquetReader>(std::move(input), readerOptions);

    auto rowReaderOptions = getReaderOpts(rowType);
    rowReaderOptions.setParquetRepDefStreamingWindowSize(windowSize);
    auto scanSpec = makeScanSpec(rowType);
    scanSpec->getOrCreateChild("id")->setFilter(
        exec::bigintOr(exec::between(3, 7), exec::between(20, 23)));
    rowReaderOptions.setScanSpec(scanSpec);
    auto rowReader = reader->createRowReader(rowReaderOptions);

    VectorPtr result = BaseVector::create(rowType, 0, leafPool_.get());
    vector_size_t outputRows = 0;
    while (rowReader->next(7, result)) {
      auto* rows = result->as<RowVector>();
      auto* ids = rows->childAt(0)->as<FlatVector<int64_t>>();
      for (vector_size_t row = 0; row < rows->size(); ++row) {
        const auto originalRow = static_cast<vector_size_t>(ids->valueAt(row));
        EXPECT_TRUE(
            (originalRow >= 3 && originalRow <= 7) ||
            (originalRow >= 20 && originalRow <= 23));
        EXPECT_TRUE(data->equalValueAt(result.get(), originalRow, row))
            << "original row " << originalRow;
      }
      outputRows += rows->size();
    }
    EXPECT_EQ(outputRows, 9);
    EXPECT_EQ(pairCalls->load(), expectedPairCalls);
  }
}

TEST_F(ParquetReaderTest, nestedRowsOverMapLegacyRepDefs) {
  testNestedRowsOverMap(0);
}

TEST_F(ParquetReaderTest, nestedRowsOverMapStreamingRepDefs) {
  testNestedRowsOverMap(1);
}

// Regression test for the parquet writer-defect tolerance fix in
// RepeatedLengths::readLengths. When the underlying lengths buffer holds
// fewer entries than the parent reader requests (which can happen if a
// nested column's rep/def stream is shorter than its parent expects),
// readLengths must pad the missing tail with zero-length entries instead
// of failing the BOLT_CHECK_LE assertion.
TEST_F(ParquetReaderTest, repeatedLengthsTolerateShortBuffer) {
  bytedance::bolt::parquet::RepeatedLengths repeatedLengths;
  // Underlying buffer has only 3 lengths.
  auto lengthsBuffer = AlignedBuffer::allocate<int32_t>(3, leafPool_.get());
  auto* rawLengths = lengthsBuffer->asMutable<int32_t>();
  rawLengths[0] = 11;
  rawLengths[1] = 22;
  rawLengths[2] = 33;
  lengthsBuffer->setSize(3 * sizeof(int32_t));
  repeatedLengths.setLengths(lengthsBuffer);

  // Case 1: request fewer than available (normal path).
  std::array<int32_t, 5> out{};
  out.fill(-1);
  repeatedLengths.readLengths(out.data(), 2);
  EXPECT_EQ(out[0], 11);
  EXPECT_EQ(out[1], 22);
  EXPECT_EQ(out[2], -1);
  EXPECT_EQ(repeatedLengths.nextLengthIndex(), 2);

  // Case 2: request more than remaining (defect-tolerance path). Only 1
  // entry remains in the buffer; the trailing 3 positions must be zeroed.
  out.fill(-1);
  repeatedLengths.readLengths(out.data(), 4);
  EXPECT_EQ(out[0], 33);
  EXPECT_EQ(out[1], 0);
  EXPECT_EQ(out[2], 0);
  EXPECT_EQ(out[3], 0);
  EXPECT_EQ(out[4], -1);
  // Index advances only by the available count, not the requested count.
  EXPECT_EQ(repeatedLengths.nextLengthIndex(), 3);

  // Case 3: request from already-exhausted buffer; all positions zeroed.
  out.fill(-1);
  repeatedLengths.readLengths(out.data(), 2);
  EXPECT_EQ(out[0], 0);
  EXPECT_EQ(out[1], 0);
  EXPECT_EQ(out[2], -1);
  EXPECT_EQ(repeatedLengths.nextLengthIndex(), 3);
}

// Comprehensive test matrix covering all combinations:
// - Nulls: No nulls, With nulls
// - Dictionary: Enabled, Disabled
// - Filter: None, IsNull, IsNotNull, Value filter
// - Density: Dense (no deletions), Non-dense (with deletions/mutations)

enum class FloatToDoubleFilter {
  kNone,
  kIsNull,
  kIsNotNull,
  kGreaterThanOrEqual, // Value filter: greater than or equal to a threshold
  kMultiRange, // MultiRange filter: a < X OR a > Y
};

struct FloatToDoubleSpec {
  std::vector<std::optional<float>> values;
  std::vector<int64_t> ids;
  bool enableDictionary{true};
  FloatToDoubleFilter filter{FloatToDoubleFilter::kNone};
  std::optional<double> filterValue; // Value for value-based filters
  std::optional<double> filterLowerValue; // Lower bound for MultiRange filter
  std::optional<double> filterUpperValue; // Upper bound for MultiRange filter
  std::vector<vector_size_t> deletedRows;
};

struct FloatToDoubleTestParam {
  bool hasNulls;
  bool enableDictionary;
  FloatToDoubleFilter filter;
  bool isDense;

  std::string toString() const {
    return fmt::format(
        "Nulls_{}_Dict_{}_Filter_{}_Dense_{}",
        hasNulls ? "Yes" : "No",
        enableDictionary ? "Yes" : "No",
        filterName(filter),
        isDense ? "Yes" : "No");
  }

  static std::string filterName(FloatToDoubleFilter filter) {
    switch (filter) {
      case FloatToDoubleFilter::kNone:
        return "None";
      case FloatToDoubleFilter::kIsNull:
        return "IsNull";
      case FloatToDoubleFilter::kIsNotNull:
        return "IsNotNull";
      case FloatToDoubleFilter::kGreaterThanOrEqual:
        return "GreaterThanOrEqual";
      case FloatToDoubleFilter::kMultiRange:
        return "MultiRange";
      default:
        return "Unknown";
    }
  }
};

class FloatToDoubleEvolutionTest
    : public ParquetReaderTest,
      public testing::WithParamInterface<FloatToDoubleTestParam> {
 public:
  static std::vector<FloatToDoubleTestParam> getTestParams() {
    std::vector<FloatToDoubleTestParam> params;
    for (bool hasNulls : {false, true}) {
      for (bool enableDictionary : {false, true}) {
        // When hasNulls is false, only test kNone, kGreaterThanOrEqual, and
        // kMultiRange filter (kIsNull would match nothing, kIsNotNull is
        // equivalent to kNone)
        std::vector<FloatToDoubleFilter> filters;
        if (hasNulls) {
          filters = {
              FloatToDoubleFilter::kNone,
              FloatToDoubleFilter::kIsNull,
              FloatToDoubleFilter::kIsNotNull,
              FloatToDoubleFilter::kGreaterThanOrEqual,
              FloatToDoubleFilter::kMultiRange};
        } else {
          filters = {
              FloatToDoubleFilter::kNone,
              FloatToDoubleFilter::kGreaterThanOrEqual,
              FloatToDoubleFilter::kMultiRange};
        }

        for (auto filter : filters) {
          for (bool isDense : {true, false}) {
            params.push_back({hasNulls, enableDictionary, filter, isDense});
          }
        }
      }
    }
    return params;
  }

  void runFloatToDoubleScenario(const FloatToDoubleSpec& spec);
};

void FloatToDoubleEvolutionTest::runFloatToDoubleScenario(
    const FloatToDoubleSpec& spec) {
  ASSERT_EQ(spec.values.size(), spec.ids.size());
  const vector_size_t numRows = spec.ids.size();

  auto floatVector = makeNullableFlatVector<float>(spec.values);
  auto idVector =
      makeFlatVector<int64_t>(numRows, [&](auto row) { return spec.ids[row]; });

  RowVectorPtr writeData = makeRowVector({floatVector, idVector});
  RowTypePtr writeSchema = ROW({"float_col", "id"}, {REAL(), BIGINT()});

  auto sink = std::make_unique<MemorySink>(
      1024 * 1024, dwio::common::FileSink::Options{.pool = leafPool_.get()});
  auto sinkPtr = sink.get();

  bytedance::bolt::parquet::WriterOptions writerOptions;
  writerOptions.memoryPool = rootPool_.get();
  writerOptions.enableDictionary = spec.enableDictionary;

  auto writer = std::make_unique<bytedance::bolt::parquet::Writer>(
      std::move(sink), writerOptions, writeSchema);
  writer->write(writeData);
  writer->close();

  RowTypePtr readSchema = ROW({"float_col", "id"}, {DOUBLE(), BIGINT()});

  dwio::common::ReaderOptions readerOptions{leafPool_.get()};
  readerOptions.setFileSchema(readSchema);

  std::string dataBuf(sinkPtr->data(), sinkPtr->size());
  auto file = std::make_shared<InMemoryReadFile>(std::move(dataBuf));
  auto buffer = std::make_unique<dwio::common::BufferedInput>(file, *leafPool_);
  auto reader =
      std::make_unique<ParquetReader>(std::move(buffer), readerOptions);

  RowReaderOptions rowReaderOpts;
  rowReaderOpts.select(
      std::make_shared<bytedance::bolt::dwio::common::ColumnSelector>(
          readSchema, readSchema->names()));
  auto scanSpec = makeScanSpec(readSchema);

  // Apply IsNull or IsNotNull filter if specified
  switch (spec.filter) {
    case FloatToDoubleFilter::kNone:
      break;
    case FloatToDoubleFilter::kIsNull: {
      auto* floatChild =
          scanSpec->getOrCreateChild(common::Subfield("float_col"));
      floatChild->setFilter(exec::isNull());
      break;
    }
    case FloatToDoubleFilter::kIsNotNull: {
      auto* floatChild =
          scanSpec->getOrCreateChild(common::Subfield("float_col"));
      floatChild->setFilter(exec::isNotNull());
      break;
    }
    case FloatToDoubleFilter::kGreaterThanOrEqual: {
      ASSERT_TRUE(spec.filterValue.has_value());
      auto* floatChild =
          scanSpec->getOrCreateChild(common::Subfield("float_col"));
      floatChild->setFilter(
          exec::greaterThanOrEqualDouble(spec.filterValue.value()));
      break;
    }
    case FloatToDoubleFilter::kMultiRange: {
      ASSERT_TRUE(spec.filterLowerValue.has_value());
      ASSERT_TRUE(spec.filterUpperValue.has_value());
      auto* floatChild =
          scanSpec->getOrCreateChild(common::Subfield("float_col"));
      // Create a MultiRange filter: a < lower OR a > upper
      floatChild->setFilter(exec::orFilter(
          exec::lessThanDouble(spec.filterLowerValue.value()),
          exec::greaterThanDouble(spec.filterUpperValue.value())));
      break;
    }
  }

  rowReaderOpts.setScanSpec(scanSpec);
  auto rowReader = reader->createRowReader(rowReaderOpts);

  std::vector<bool> deletedFlags(numRows, false);
  for (auto index : spec.deletedRows) {
    ASSERT_LT(index, numRows);
    deletedFlags[index] = true;
  }

  std::vector<vector_size_t> expectedIndices;
  expectedIndices.reserve(numRows);
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (deletedFlags[row]) {
      continue;
    }

    bool passes = false;
    switch (spec.filter) {
      case FloatToDoubleFilter::kNone:
        passes = true;
        break;
      case FloatToDoubleFilter::kIsNull:
        passes = !spec.values[row].has_value();
        break;
      case FloatToDoubleFilter::kIsNotNull:
        passes = spec.values[row].has_value();
        break;
      case FloatToDoubleFilter::kGreaterThanOrEqual:
        passes = spec.values[row].has_value() &&
            static_cast<double>(*spec.values[row]) >= spec.filterValue.value();
        break;
      case FloatToDoubleFilter::kMultiRange:
        passes = spec.values[row].has_value() &&
            (static_cast<double>(*spec.values[row]) <
                 spec.filterLowerValue.value() ||
             static_cast<double>(*spec.values[row]) >
                 spec.filterUpperValue.value());
        break;
    }

    if (passes) {
      expectedIndices.push_back(row);
    }
  }

  std::vector<std::optional<double>> expectedDoubles(expectedIndices.size());
  for (size_t i = 0; i < expectedIndices.size(); ++i) {
    const auto originalIndex = expectedIndices[i];
    if (!spec.values[originalIndex].has_value()) {
      expectedDoubles[i] = std::nullopt;
    } else {
      expectedDoubles[i] = static_cast<double>(*spec.values[originalIndex]);
    }
  }

  auto expectedFloat = makeNullableFlatVector<double>(expectedDoubles);
  auto expectedId = makeFlatVector<int64_t>(
      expectedIndices.size(),
      [&](auto row) { return spec.ids[expectedIndices[row]]; });
  RowVectorPtr expected = makeRowVector({expectedFloat, expectedId});

  if (spec.deletedRows.empty() && spec.filter != FloatToDoubleFilter::kIsNull &&
      spec.filter != FloatToDoubleFilter::kIsNotNull &&
      spec.filter != FloatToDoubleFilter::kGreaterThanOrEqual &&
      spec.filter != FloatToDoubleFilter::kMultiRange) {
    assertReadWithReaderAndExpected(
        readSchema, *rowReader, expected, *leafPool_);
    return;
  }

  VectorPtr result = BaseVector::create(readSchema, 0, leafPool_.get());
  vector_size_t scanned = 0;
  std::vector<uint64_t> deleted(bits::nwords(numRows), 0);
  if (spec.deletedRows.empty()) {
    scanned = rowReader->next(numRows, result);
  } else {
    for (auto index : spec.deletedRows) {
      bits::setBit(deleted.data(), index);
    }
    dwio::common::Mutation mutation;
    mutation.deletedRows = deleted.data();
    scanned = rowReader->next(numRows, result, &mutation);
  }

  EXPECT_GT(scanned, 0);
  EXPECT_GE(scanned, expected->size());
  ASSERT_TRUE(result != nullptr);
  auto rowVector = result->as<RowVector>();
  ASSERT_TRUE(rowVector != nullptr);
  ASSERT_EQ(rowVector->size(), expected->size());
  assertEqualVectorPart(expected, result, 0);
}

TEST_P(FloatToDoubleEvolutionTest, readFloatToDouble) {
  const auto& param = GetParam();
  FloatToDoubleSpec spec;
  constexpr vector_size_t kSize = 200;
  spec.enableDictionary = param.enableDictionary;
  spec.values.resize(kSize);
  spec.ids.resize(kSize);

  for (vector_size_t row = 0; row < kSize; ++row) {
    if (param.hasNulls && row % 5 == 0) {
      spec.values[row] = std::nullopt;
    } else {
      // Use a value pattern that works for both dictionary and direct encoding
      float val =
          static_cast<float>(row % 10) * 1.1f + static_cast<float>(row) * 0.01f;
      spec.values[row] = val;
    }
    spec.ids[row] = row;
  }

  spec.filter = param.filter;

  // Set filter value for value-based filters
  if (param.filter == FloatToDoubleFilter::kGreaterThanOrEqual) {
    // Filter values greater than or equal to 5.0 (this should match
    // approximately half the rows)
    spec.filterValue = 5.0;
  } else if (param.filter == FloatToDoubleFilter::kMultiRange) {
    // Filter values < 3.0 OR > 7.0
    spec.filterLowerValue = 3.0;
    spec.filterUpperValue = 7.0;
  }

  if (!param.isDense) {
    // Add some deleted rows scattered throughout
    spec.deletedRows = {5, 20, 55, 99, 150, 199};
  }

  runFloatToDoubleScenario(spec);
}

INSTANTIATE_TEST_SUITE_P(
    FloatToDoubleEvolution,
    FloatToDoubleEvolutionTest,
    testing::ValuesIn(FloatToDoubleEvolutionTest::getTestParams()),
    [](const testing::TestParamInfo<FloatToDoubleTestParam>& info) {
      return info.param.toString();
    });

TEST_F(ParquetReaderTest, lazyRepDefSanitizedCustomTagRepro) {
  const std::string kFilePath =
      getExampleFilePath("bolt_lazy_repdef_sanitized_custom_tag.parquet");
  constexpr int32_t kBatchRows = 4096;

  if (!std::filesystem::exists(kFilePath)) {
    GTEST_SKIP() << "Sanitized repro parquet file is not available: "
                 << kFilePath;
  }

  auto rowType =
      ROW({"filter_col", "map_col"}, {INTEGER(), MAP(VARCHAR(), VARCHAR())});

  auto scanSpec = makeScanSpec(rowType);
  scanSpec->getOrCreateChild("filter_col")->setFilter(exec::between(3, 4));

  auto* mapSpec = scanSpec->getOrCreateChild("map_col");
  mapSpec->setExtractValues(true);
  for (auto& child : mapSpec->children()) {
    child->setExtractValues(true);
  }

  bytedance::bolt::dwio::common::ReaderOptions readerOpts{leafPool_.get()};
  auto reader = createReader(kFilePath, readerOpts);
  auto rowReaderOpts = getReaderOpts(rowType);
  rowReaderOpts.setScanSpec(scanSpec);
  rowReaderOpts.setDecodeRepDefPageCount(10);
  rowReaderOpts.setParquetRepDefMemoryLimit(16UL << 20);

  auto rowReader = reader->createRowReader(rowReaderOpts);
  VectorPtr result = BaseVector::create(rowType, 0, leafPool_.get());
  uint64_t totalRows = 0;
  uint64_t totalCustomTagEntries = 0;
  uint64_t totalNullMaps = 0;
  uint64_t totalEmptyMaps = 0;
  for (;;) {
    const auto got = rowReader->next(kBatchRows, result);
    if (got == 0) {
      break;
    }

    auto* row = result->as<RowVector>();
    ASSERT_NE(row, nullptr);
    ASSERT_EQ(row->childrenSize(), 2);
    auto customTag = row->childAt(1)->loadedVector();
    ASSERT_NE(customTag, nullptr);
    auto* map = customTag->as<MapVector>();
    ASSERT_NE(map, nullptr);
    for (vector_size_t i = 0; i < map->size(); ++i) {
      if (map->isNullAt(i)) {
        ++totalNullMaps;
      } else {
        const auto size = map->sizeAt(i);
        totalCustomTagEntries += size;
        totalEmptyMaps += size == 0;
      }
    }
    totalRows += result->size();
  }

  EXPECT_EQ(totalRows, 248'349);
  EXPECT_EQ(totalCustomTagEntries, 199'598);
  EXPECT_EQ(totalNullMaps, 144'426);
  EXPECT_EQ(totalEmptyMaps, 28'521);
}
