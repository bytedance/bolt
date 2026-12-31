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

#include <bolt/vector/tests/utils/VectorTestBase.h>
#include <gmock/gmock.h>
#include <cstdio>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/dwio/common/ScanSpec.h"
#include "bolt/dwio/common/tests/utils/BatchMaker.h"
#include "bolt/dwio/dwrf/reader/DwrfReader.h"
#include "bolt/dwio/orc/test/OrcTestUtils.h"
#include "bolt/dwio/orc/writer/OrcWriter.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/type/fbhive/HiveTypeParser.h"
using namespace bytedance::bolt;
using namespace bytedance::bolt::common;
using namespace bytedance::bolt::dwio::common;
using bytedance::bolt::orc::test::bloomFilterColumns;
using bytedance::bolt::orc::test::firstStripeFooter;
using namespace bytedance::bolt::orc::writer;
using namespace bytedance::bolt::dwrf;

class OrcWriterTest : public testing::Test, public test::VectorTestBase {
 public:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    dwio::common::LocalFileSink::registerFactory();
    rootPool_ = memory::memoryManager()->addRootPool("ParquetTests");
    leafPool_ = rootPool_->addLeafChild("ParquetTests");
    tempPath_ = exec::test::TempDirectoryPath::create();
  }

 protected:
  void assertEqualVectorPart(
      const VectorPtr& expected,
      const VectorPtr& actual,
      vector_size_t offset) {
    ASSERT_GE(expected->size(), actual->size() + offset);
    ASSERT_EQ(expected->typeKind(), actual->typeKind());
    for (vector_size_t i = 0; i < actual->size(); i++) {
      ASSERT_TRUE(expected->equalValueAt(actual.get(), i + offset, i))
          << "at " << (i + offset) << ": expected "
          << expected->toString(i + offset) << ", but got "
          << actual->toString(i);
    }
  }

  void assertReadWithReaderAndExpected(
      std::shared_ptr<const RowType> outputType,
      dwio::common::RowReader& reader,
      RowVectorPtr expected,
      memory::MemoryPool& memoryPool) {
    uint64_t total = 0;
    while (total < expected->size()) {
      VectorPtr result = BaseVector::create(outputType, 0, &memoryPool);
      auto part = reader.next(10000, result);
      if (part != 0) {
        assertEqualVectorPart(expected, result, total);
        total += result->size();
      } else {
        break;
      }
    }
    EXPECT_EQ(total, expected->size());
  }

  std::unique_ptr<ArrowOrcWriter> createLocalWriter(
      const std::string& parquetPath,
      RowTypePtr schema,
      BoltOrcWriteOption& writerOptions) {
    writerOptions.enableFlushBasedOnBlockSize = true;
    auto sink =
        dwio::common::FileSink::create(parquetPath, {.pool = pool_.get()});
    auto sinkPtr = sink.get();

    return std::make_unique<ArrowOrcWriter>(
        std::move(sink),
        writerOptions,
        rootPool_,
        ::arrow::default_memory_pool(),
        schema);
  }

  std::unique_ptr<DwrfReader> createLocalReader(
      const std::string& orcFilePath) {
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    readerOptions.setFileFormat(dwio::common::FileFormat::ORC);
    readerOptions.setMemoryPool(*leafPool_);
    auto reader = DwrfReader::create(
        std::make_unique<dwio::common::BufferedInput>(
            std::make_shared<LocalReadFile>(orcFilePath),
            readerOptions.getMemoryPool()),
        readerOptions);
    return reader;
  }

  std::unique_ptr<DwrfReader> writeWithOptions(
      const RowVectorPtr& data,
      const std::map<std::string, std::string>& parameters) {
    const auto path =
        tempPath_->path + "/" + std::to_string(fileNumber_++) + ".orc";
    dwio::common::WriterOptions options;
    options.schema = data->type();
    options.memoryPool = rootPool_.get();
    options.compressionKind = CompressionKind_ZSTD;
    options.serdeParameters = parameters;
    auto writer = OrcWriterFactory().createWriter(
        FileSink::create(path, {.pool = leafPool_.get()}), options);
    writer->write(data);
    writer->close();
    return createLocalReader(path);
  }

  int fileNumber_{0};
  std::shared_ptr<memory::MemoryPool> rootPool_;
  std::shared_ptr<memory::MemoryPool> leafPool_;
  std::shared_ptr<exec::test::TempDirectoryPath> tempPath_;
};

std::map<CompressionKind, CompressionKind> compressionKindMap = {
    {CompressionKind::CompressionKind_NONE,
     CompressionKind::CompressionKind_NONE},
    {CompressionKind::CompressionKind_SNAPPY,
     CompressionKind::CompressionKind_SNAPPY},
    {CompressionKind::CompressionKind_ZSTD,
     CompressionKind::CompressionKind_ZSTD},
    {CompressionKind::CompressionKind_LZ4,
     CompressionKind::CompressionKind_LZ4},
    // gzip and zlib compression are similar, and zlib is used in orc only.
    // ref: https://orc.apache.org/specification/ORCv1/
    {CompressionKind::CompressionKind_GZIP,
     CompressionKind::CompressionKind_ZLIB},
    {CompressionKind::CompressionKind_ZLIB,
     CompressionKind::CompressionKind_ZLIB}};

TEST_F(OrcWriterTest, compression) {
  auto schema =
      ROW({"c0", "c1", "c2", "c3", "c4", "c5", "c6"},
          {INTEGER(),
           DOUBLE(),
           BIGINT(),
           INTEGER(),
           BIGINT(),
           INTEGER(),
           DOUBLE()});
  const int64_t kRows = 10'000;
  VectorPtr data = bytedance::bolt::test::BatchMaker::createBatch(
      schema, kRows, *leafPool_, [](auto row) { return row % 10 == 0; });

  for (const auto& [inputCompression, actualCompression] : compressionKindMap) {
    std::string orcTestPath = tempPath_->path + "/" +
        common::compressionKindToString(actualCompression) + "_comparison.orc";
    BoltOrcWriteOption writerOptions;
    writerOptions.compression = inputCompression;
    auto writer = createLocalWriter(orcTestPath, schema, writerOptions);
    writer->write(data);
    writer->close();

    auto reader = createLocalReader(orcTestPath);
    ASSERT_EQ(reader->numberOfRows(), kRows);
    ASSERT_EQ(*reader->rowType(), *schema);
    EXPECT_EQ(reader->getCompression(), actualCompression);

    RowReaderOptions rowReaderOptions;
    auto rowReader = reader->createRowReader(rowReaderOptions);
    assertReadWithReaderAndExpected(
        schema,
        *rowReader,
        std::static_pointer_cast<RowVector>(data),
        *leafPool_);
  }
};

TEST_F(OrcWriterTest, stripeAndCompressionSizes) {
  const auto data = makeRowVector(
      {makeFlatVector<int64_t>(65'536, [](int64_t i) { return i * i; })});
  auto reader = writeWithOptions(data, {});
  EXPECT_EQ(reader->getNumberOfStripes(), 1);
  EXPECT_EQ(reader->getCompressionBlockSize(), 64 * 1024);
  reader = writeWithOptions(data, {{"orc.stripe.size", "32768"}});
  EXPECT_GT(reader->getNumberOfStripes(), 1);
  reader = writeWithOptions(
      data,
      {{"orc.compress.size", "131072"}, {"orc.row.index.stride", "2048"}});
  EXPECT_EQ(reader->getCompressionBlockSize(), 128 * 1024);
  EXPECT_EQ(reader->strideSize(), 2048);
  auto rows = reader->createRowReader(RowReaderOptions{});
  assertReadWithReaderAndExpected(
      asRowType(data->type()), *rows, data, *leafPool_);
}

TEST_F(OrcWriterTest, zeroRowIndexStride) {
  const auto data = makeRowVector(
      {"id", "info", "name"},
      {makeFlatVector<int64_t>(2048, [](auto i) { return i; }),
       makeRowVector(
           {"code"},
           {makeFlatVector<int64_t>(2048, [](auto i) { return i * 3; })}),
       makeFlatVector<std::string>(
           2048, [](auto i) { return i % 2 ? "cat" : "dog"; })});
  auto reader = writeWithOptions(
      data,
      {{"orc.row.index.stride", "0"}, {"orc.dictionary.key.threshold", "0.8"}});
  EXPECT_EQ(reader->strideSize(), 0);
  const auto schema = asRowType(data->type());
  auto rows = reader->createRowReader(RowReaderOptions{});
  assertReadWithReaderAndExpected(schema, *rows, data, *leafPool_);

  {
    auto spec = std::make_shared<ScanSpec>("<root>");
    spec->addAllChildFields(*schema);
    RowReaderOptions selectiveOptions;
    selectiveOptions.setScanSpec(spec);
    auto selectiveReader = reader->createRowReader(selectiveOptions);
    assertReadWithReaderAndExpected(schema, *selectiveReader, data, *leafPool_);
  }
  {
    // A filter forces eager child reads through advanceFieldReader().
    auto spec = std::make_shared<ScanSpec>("<root>");
    spec->addAllChildFields(*schema);
    spec->childByName("id")->setFilter(
        std::make_unique<BigintRange>(0, 2047, false));
    RowReaderOptions selectiveOptions;
    selectiveOptions.setScanSpec(spec);
    auto selectiveReader = reader->createRowReader(selectiveOptions);
    assertReadWithReaderAndExpected(schema, *selectiveReader, data, *leafPool_);
  }
}

TEST_F(OrcWriterTest, dictionaryAndBloomFilters) {
  // The nested field takes ID 2, so name has ORC ID 3.
  const auto code = makeFlatVector<int64_t>(10'001, [](auto i) { return i; });
  const auto names = makeFlatVector<std::string>(
      code->size(), [](auto i) { return i % 2 ? "cat" : "dog"; });
  const auto data =
      makeRowVector({"info", "name"}, {makeRowVector({"code"}, {code}), names});
  auto reader = writeWithOptions(data, {{"orc.dictionary.key.threshold", "0"}});
  EXPECT_EQ(
      firstStripeFooter(*reader)->columns(3).kind(),
      proto::orc::ColumnEncoding::DIRECT_V2);

  reader = writeWithOptions(
      data,
      {{"orc.dictionary.key.threshold", "0.8"},
       {"orc.bloom.filter.columns", "info.code, missing, NAME"},
       {"orc.bloom.filter.fpp", "0.01"}});
  const auto footer = firstStripeFooter(*reader);
  EXPECT_EQ(
      footer->columns(3).kind(), proto::orc::ColumnEncoding::DICTIONARY_V2);
  EXPECT_THAT(bloomFilterColumns(*footer), testing::UnorderedElementsAre(2, 3));
  auto rows = reader->createRowReader(RowReaderOptions{});
  assertReadWithReaderAndExpected(
      asRowType(data->type()), *rows, data, *leafPool_);
}

TEST_F(OrcWriterTest, bloomFilterColumnSelection) {
  const auto data = makeRowVector(
      {"info", "name"},
      {makeRowVector({"code"}, {makeFlatVector<int64_t>({42})}),
       makeFlatVector<std::string>({"dog"})});
  // Match Java ORC, including root (0) and struct (1) streams.
  const std::map<std::string, std::vector<uint32_t>> cases{
      {"*", {0, 1, 2, 3}},
      {" * ", {}},
      {"name, *", {3}},
      {"info", {1, 2}},
      {"info.", {1, 2}},
      {"info, info.code", {1, 2}},
      {"name, NAME", {3}}};
  for (const auto& [columns, expected] : cases) {
    SCOPED_TRACE(columns);
    auto reader =
        writeWithOptions(data, {{"orc.bloom.filter.columns", columns}});
    EXPECT_THAT(
        bloomFilterColumns(*firstStripeFooter(*reader)),
        testing::UnorderedElementsAreArray(expected));
  }
}

TEST_F(OrcWriterTest, bloomFilterSizing) {
  const auto data = makeRowVector({"id"}, {makeFlatVector<int64_t>({42})});
  std::map<std::string, std::string> options{
      {"orc.bloom.filter.columns", "id"},
      {"orc.row.index.stride", "100000000"},
      {"orc.bloom.filter.fpp", "1e-5"}};
  BOLT_ASSERT_USER_THROW(
      writeWithOptions(data, options), "ORC Bloom filter too large");

  options["orc.bloom.filter.columns"] = "missing";
  auto reader = writeWithOptions(data, options);
  EXPECT_TRUE(bloomFilterColumns(*firstStripeFooter(*reader)).empty());

  options["orc.bloom.filter.columns"] = "id";
  options["orc.row.index.stride"] = "0";
  reader = writeWithOptions(data, options);
  EXPECT_EQ(reader->strideSize(), 0);
  EXPECT_TRUE(bloomFilterColumns(*firstStripeFooter(*reader)).empty());

  options["orc.row.index.stride"] = "1000";
  reader = writeWithOptions(data, options);
  EXPECT_EQ(reader->strideSize(), 1000);
  EXPECT_THAT(
      bloomFilterColumns(*firstStripeFooter(*reader)), testing::ElementsAre(1));
}

TEST_F(OrcWriterTest, emptyFile) {
  const auto schema = ROW({"id", "name"}, {BIGINT(), VARCHAR()});
  for (bool writeEmptyBatch : {false, true}) {
    const auto path =
        tempPath_->path + (writeEmptyBatch ? "/empty.orc" : "/no-input.orc");
    BoltOrcWriteOption options;
    auto writer = createLocalWriter(path, schema, options);
    if (writeEmptyBatch) {
      writer->write(BaseVector::create(schema, 0, pool()));
    }
    writer->close();
    EXPECT_NO_THROW(writer->close());
    auto reader = createLocalReader(path);
    EXPECT_EQ(reader->numberOfRows(), 0);
    EXPECT_EQ(*reader->rowType(), *schema);
  }
}

TEST_F(OrcWriterTest, invalidWriterOptions) {
  const auto data = makeRowVector({makeFlatVector<int64_t>({42})});
  const std::vector<std::pair<std::string, std::string>> invalid{
      {"orc.stripe.size", "0"},
      {"orc.compress.size", "8388608"},
      {"orc.row.index.stride", "-1"},
      {"orc.row.index.stride", "999"},
      {"orc.row.index.stride", "4294967296"},
      {"orc.dictionary.key.threshold", "1.5"},
      {"orc.bloom.filter.fpp", "bad"}};
  for (const auto& entry : invalid) {
    BOLT_ASSERT_USER_THROW(writeWithOptions(data, {entry}), entry.first);
  }
}

TEST_F(OrcWriterTest, base) {
  const size_t kRows = 1100;

  bytedance::bolt::type::fbhive::HiveTypeParser parser;
  auto type = parser.parse(
      "struct<"
      "bool_val:boolean,"
      "byte_val:tinyint,"
      "short_val:smallint,"
      "int_val:int,"
      "long_val:bigint,"
      "float_val:float,"
      "double_val:double,"
      "string_val:string,"
      "binary_val:binary,"
      "timestamp_val:timestamp,"
      "date_val:date,"
      "array_val1:array<float>,"
      "array_val2:array<array<int>>,"
      "array_val3:array<map<int,string>>,"
      "map_val1:map<int,double>,"
      "map_val2:map<bigint,array<string>>,"
      "map_val3:map<bigint,map<string, int>>,"
      "struct_val:struct<a:float,b:double>"
      ">");
  auto schema = std::static_pointer_cast<const RowType>(type);
  VectorPtr data = bytedance::bolt::test::BatchMaker::createBatch(
      type, kRows, *leafPool_, [](auto row) { return row % 10 == 0; });

  std::string orcTestPath = tempPath_->path + "/OrcWriterTestBase.orc";
  BoltOrcWriteOption writerOptions;
  auto writer = createLocalWriter(orcTestPath, schema, writerOptions);
  writer->write(data);
  writer->close();
  EXPECT_NO_THROW(writer->close());

  auto reader = createLocalReader(orcTestPath);
  ASSERT_EQ(reader->numberOfRows(), kRows);
  ASSERT_EQ(*reader->rowType(), *schema);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);
  assertReadWithReaderAndExpected(
      schema,
      *rowReader,
      std::static_pointer_cast<RowVector>(data),
      *leafPool_);
};

TEST_F(OrcWriterTest, readWithoutFooterStatistics) {
  const auto path = tempPath_->path + "/stats.orc";
  const auto data = makeRowVector(
      {"payload"},
      {makeNullableFlatVector<std::string>(
          {"ab", std::nullopt, "xyz"}, VARBINARY())});
  BoltOrcWriteOption options;
  options.compression = CompressionKind_NONE;
  auto writer = createLocalWriter(path, asRowType(data->type()), options);
  writer->write(data);
  writer->close();

  // Retain the uncompressed stripes and rewrite only the footer and postscript.
  auto original = createLocalReader(path);
  const auto stats = original->columnStatistics(1);
  const auto* binary = dynamic_cast<const BinaryColumnStatistics*>(stats.get());
  ASSERT_NE(binary, nullptr);
  EXPECT_EQ(binary->hasNull(), true);
  EXPECT_EQ(binary->getTotalLength(), 5);
  EXPECT_EQ(binary->getRawSize(), std::nullopt);
  EXPECT_EQ(binary->getSize(), std::nullopt);

  auto footer = *original->getFooter().getOrcPtr();
  auto ps = *original->getPostscript().getOrcPtr();
  const auto prefixSize =
      original->getFileLength() - ps.ByteSizeLong() - 1 - ps.footerlength();
  std::shared_ptr<ReadFile> file = std::make_shared<LocalReadFile>(path);
  const auto prefix = file->pread(0, prefixSize);

  for (int count : {1, 0}) {
    SCOPED_TRACE(count);
    footer.mutable_statistics()->DeleteSubrange(
        count, footer.statistics_size() - count);
    ps.set_footerlength(footer.ByteSizeLong());
    auto bytes = prefix + footer.SerializeAsString() + ps.SerializeAsString() +
        static_cast<char>(ps.ByteSizeLong());
    dwio::common::ReaderOptions readerOptions{leafPool_.get()};
    readerOptions.setFileFormat(FileFormat::ORC);
    auto reader = DwrfReader::create(
        std::make_unique<BufferedInput>(
            std::make_shared<bytedance::bolt::InMemoryReadFile>(
                std::move(bytes)),
            *leafPool_),
        readerOptions);
    EXPECT_EQ(reader->columnStatistics(1), nullptr);
    auto rows = reader->createRowReader();
    EXPECT_EQ(rows->estimatedRowSize(), std::nullopt);
    assertReadWithReaderAndExpected(
        asRowType(data->type()), *rows, data, *leafPool_);
  }
}

TEST_F(OrcWriterTest, multipleBatchesReuseArrowSchema) {
  const auto schema =
      ROW({"id", "tag", "arr", "mp", "st"},
          {BIGINT(),
           VARCHAR(),
           ARRAY(BIGINT()),
           MAP(VARCHAR(), BIGINT()),
           ROW({"a", "b"}, {BIGINT(), VARCHAR()})});
  using Arr = std::vector<std::optional<int64_t>>;
  using OptionalArr = std::optional<Arr>;
  using MapEntries =
      std::vector<std::pair<std::string, std::optional<int64_t>>>;
  using OptionalMap = std::optional<MapEntries>;

  // Batch 0: constant, dictionary (with null), all-null nested array, and a
  // nullable map.
  auto tagValues = makeFlatVector<std::string>({"x", "y"});
  auto tagNulls = makeNulls(std::vector<bool>{false, true, false, false});
  auto tagIndices = makeIndices(std::vector<vector_size_t>{0, 1, 0, 1});
  auto tag0 = BaseVector::wrapInDictionary(tagNulls, tagIndices, 4, tagValues);
  auto batch0 = makeRowVector(
      {"id", "tag", "arr", "mp", "st"},
      {makeConstant<int64_t>(7, 4),
       tag0,
       makeAllNullArrayVector(4, BIGINT()),
       makeNullableMapVector<std::string, int64_t>(std::vector<OptionalMap>{
           std::nullopt,
           MapEntries{{"a", 1}},
           MapEntries{},
           MapEntries{{"b", 2}}}),
       makeRowVector(
           {"a", "b"},
           {makeFlatVector<int64_t>({10, 20, 30, 40}),
            makeFlatVector<std::string>({"p", "q", "r", "s"})})});

  // Batch 1: flat, non-null values to exercise schema reuse with a different
  // encoding and null distribution.
  auto batch1 = makeRowVector(
      {"id", "tag", "arr", "mp", "st"},
      {makeFlatVector<int64_t>({100, 200, 300}),
       makeFlatVector<std::string>({"m", "n", "o"}),
       makeNullableArrayVector<int64_t>(
           std::vector<OptionalArr>{Arr{7}, Arr{8, 9}, Arr{}}),
       makeMapVector<std::string, int64_t>(std::vector<MapEntries>{
           MapEntries{{"c", 3}}, MapEntries{{"d", 4}, {"e", 5}}, MapEntries{}}),
       makeRowVector(
           {"a", "b"},
           {makeFlatVector<int64_t>({50, 60, 70}),
            makeFlatVector<std::string>({"u", "v", "w"})})});

  const auto path = tempPath_->path + "/multi-batch.orc";
  BoltOrcWriteOption options;
  auto writer = createLocalWriter(path, schema, options);
  writer->write(batch0);
  writer->write(batch1);
  writer->close();

  auto expected = makeRowVector(
      {"id", "tag", "arr", "mp", "st"},
      {makeFlatVector<int64_t>({7, 7, 7, 7, 100, 200, 300}),
       makeNullableFlatVector<std::string>(
           std::vector<std::optional<std::string>>{
               "x", std::nullopt, "x", "y", "m", "n", "o"}),
       makeNullableArrayVector<int64_t>(std::vector<OptionalArr>{
           std::nullopt,
           std::nullopt,
           std::nullopt,
           std::nullopt,
           Arr{7},
           Arr{8, 9},
           Arr{}}),
       makeNullableMapVector<std::string, int64_t>(std::vector<OptionalMap>{
           std::nullopt,
           MapEntries{{"a", 1}},
           MapEntries{},
           MapEntries{{"b", 2}},
           MapEntries{{"c", 3}},
           MapEntries{{"d", 4}, {"e", 5}},
           MapEntries{}}),
       makeRowVector(
           {"a", "b"},
           {makeFlatVector<int64_t>({10, 20, 30, 40, 50, 60, 70}),
            makeFlatVector<std::string>(
                {"p", "q", "r", "s", "u", "v", "w"})})});

  auto reader = createLocalReader(path);
  ASSERT_EQ(reader->numberOfRows(), 7);
  ASSERT_EQ(*reader->rowType(), *schema);
  auto rowReader = reader->createRowReader(RowReaderOptions{});
  assertReadWithReaderAndExpected(schema, *rowReader, expected, *leafPool_);
}

TEST_F(OrcWriterTest, emptyFileWithNestedSchema) {
  const auto schema =
      ROW({"id", "info", "arr", "mp"},
          {BIGINT(),
           ROW({"code"}, {BIGINT()}),
           ARRAY(VARCHAR()),
           MAP(VARCHAR(), BIGINT())});
  for (bool writeEmptyBatch : {false, true}) {
    const auto path = tempPath_->path +
        (writeEmptyBatch ? "/empty-nested-batch.orc"
                         : "/empty-nested-no-input.orc");
    BoltOrcWriteOption options;
    auto writer = createLocalWriter(path, schema, options);
    if (writeEmptyBatch) {
      writer->write(BaseVector::create(schema, 0, pool()));
    }
    writer->close();
    auto reader = createLocalReader(path);
    EXPECT_EQ(reader->numberOfRows(), 0);
    EXPECT_EQ(*reader->rowType(), *schema);
  }
}
