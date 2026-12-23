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

#include <gtest/gtest.h>

#include <atomic>

#include "bolt/common/caching/ScanTracker.h"
#include "bolt/common/io/IoStatistics.h"
#include "bolt/dwio/common/DirectBufferedInput.h"
#include "bolt/dwio/dwrf/common/Common.h"
#include "bolt/dwio/dwrf/reader/DwrfReader.h"
#include "bolt/dwio/dwrf/test/OrcTest.h"
#include "bolt/type/fbhive/HiveTypeParser.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"
using namespace bytedance::bolt::dwio::common;
using namespace bytedance::bolt::type::fbhive;
using namespace bytedance::bolt;
using namespace bytedance::bolt::dwrf;
using namespace bytedance::bolt::test;

namespace {
class CountingReadFile final : public ReadFile {
 public:
  explicit CountingReadFile(std::string path) : file_(path) {}

  std::string_view pread(
      uint64_t offset,
      uint64_t length,
      void* FOLLY_NONNULL buf) const override {
    ++ioCount_;
    return file_.pread(offset, length, buf);
  }

  uint64_t preadv(
      uint64_t offset,
      const std::vector<folly::Range<char*>>& buffers) const override {
    ++ioCount_;
    return file_.preadv(offset, buffers);
  }

  bool shouldCoalesce() const override {
    return false;
  }

  uint64_t size() const override {
    return file_.size();
  }

  uint64_t memoryUsage() const override {
    return file_.memoryUsage();
  }

  std::string getName() const override {
    return file_.getName();
  }

  uint64_t getNaturalReadSize() const override {
    return file_.getNaturalReadSize();
  }

  uint64_t ioCount() const {
    return ioCount_.load();
  }

 private:
  LocalReadFile file_;
  mutable std::atomic<uint64_t> ioCount_{0};
};

std::unique_ptr<DwrfReader> createDirectOrcReader(
    const std::shared_ptr<CountingReadFile>& readFile,
    memory::MemoryPool* pool,
    uint64_t filePreloadThreshold) {
  dwio::common::ReaderOptions readerOpts{pool};
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  readerOpts.setFilePreloadThreshold(filePreloadThreshold);
  auto ioStats = std::make_shared<io::IoStatistics>();
  auto tracker = std::make_shared<cache::ScanTracker>(
      "", nullptr, readerOpts.loadQuantum());
  auto input = std::make_unique<dwio::common::DirectBufferedInput>(
      readFile,
      dwio::common::MetricsLog::voidLog(),
      1,
      tracker,
      2,
      ioStats,
      nullptr,
      readerOpts,
      nullptr);
  return DwrfReader::create(std::move(input), readerOpts);
}

void checkStringDictionaryRows(DwrfReader& reader) {
  RowReaderOptions rowReaderOptions;
  auto rowReader = reader.createRowReader(rowReaderOptions);
  VectorPtr batch;
  size_t rowNumber = 0;
  while (rowReader->next(500, batch)) {
    auto rowVector = batch->as<RowVector>();
    auto strings = rowVector->childAt(0)->as<SimpleVector<StringView>>();
    for (size_t i = 0; i < rowVector->size(); ++i) {
      std::stringstream stream;
      stream << std::setfill('0') << std::setw(6) << rowNumber;
      EXPECT_EQ("row " + stream.str(), strings->valueAt(i).str());
      ++rowNumber;
    }
  }
  EXPECT_EQ(rowNumber, 32768);
}

class OrcReaderTest : public testing::Test, public VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance({});
  }
};

inline std::string getExamplesFilePath(const std::string& fileName) {
  return test::getDataFilePath("examples/" + fileName);
}

} // namespace

TEST_F(OrcReaderTest, testOrcReaderSimple) {
  const std::string simpleTest(
      getExamplesFilePath("TestStringDictionary.testRowIndex.orc"));
  dwio::common::ReaderOptions readerOpts{pool()};
  // To make DwrfReader reads ORC file, setFileFormat to FileFormat::ORC
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  auto reader = DwrfReader::create(
      createFileBufferedInput(simpleTest, readerOpts.getMemoryPool()),
      readerOpts);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);

  VectorPtr batch;
  const std::string stringPrefix{"row "};
  size_t rowNumber = 0;
  while (rowReader->next(500, batch)) {
    auto rowVector = batch->as<RowVector>();
    auto strings = rowVector->childAt(0)->as<SimpleVector<StringView>>();
    for (size_t i = 0; i < rowVector->size(); ++i) {
      std::stringstream stream;
      stream << std::setfill('0') << std::setw(6) << rowNumber;
      EXPECT_EQ(stringPrefix + stream.str(), strings->valueAt(i).str());
      rowNumber++;
    }
  }
  EXPECT_EQ(rowNumber, 32768);
  const auto stats = reader->columnStatistics(1);
  ASSERT_NE(stats, nullptr);
  EXPECT_EQ(stats->hasNull(), false);
  EXPECT_EQ(stats->getRawSize(), std::nullopt);
  EXPECT_EQ(stats->getSize(), std::nullopt);
}
TEST_F(OrcReaderTest, testOrcReaderComplexTypes) {
  const std::string icebergOrc(getExamplesFilePath("complextypes_iceberg.orc"));
  const std::shared_ptr<const RowType> expectedType =
      std::dynamic_pointer_cast<const RowType>(HiveTypeParser().parse("struct<\
     id:bigint,int_array:array<int>,int_array_array:array<array<int>>,\
     int_map:map<string,int>,int_map_array:array<map<string,int>>,\
     nested_struct:struct<\
       a:int,b:array<int>,c:struct<\
         d:array<array<struct<\
           e:int,f:string>>>>,\
         g:map<string,struct<\
           h:struct<\
             i:array<double>>>>>>"));
  dwio::common::ReaderOptions readerOpts{pool()};
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  auto reader = DwrfReader::create(
      createFileBufferedInput(icebergOrc, readerOpts.getMemoryPool()),
      readerOpts);
  auto rowType = reader->rowType();
  EXPECT_TRUE(rowType->equivalent(*expectedType));
}

TEST_F(OrcReaderTest, testOrcReaderVarchar) {
  const std::string varcharOrc(getExamplesFilePath("orc_index_int_string.orc"));
  dwio::common::ReaderOptions readerOpts{pool()};
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  auto reader = DwrfReader::create(
      createFileBufferedInput(varcharOrc, readerOpts.getMemoryPool()),
      readerOpts);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);

  VectorPtr batch;
  int counter = 0;
  while (rowReader->next(500, batch)) {
    auto rowVector = batch->as<RowVector>();
    auto ints = rowVector->childAt(0)->as<SimpleVector<int32_t>>();
    auto strings = rowVector->childAt(1)->as<SimpleVector<StringView>>();
    for (size_t i = 0; i < rowVector->size(); ++i) {
      counter++;
      EXPECT_EQ(counter, ints->valueAt(i));
      std::stringstream stream;
      stream << counter;
      if (counter < 1000) {
        stream << "a";
      }
      EXPECT_EQ(stream.str(), strings->valueAt(i).str());
    }
  }
  EXPECT_EQ(counter, 6000);

  const auto stats = reader->columnStatistics(1);
  const auto* ints = dynamic_cast<const IntegerColumnStatistics*>(stats.get());
  ASSERT_NE(ints, nullptr);
  EXPECT_EQ(ints->getMinimum(), 1);
  EXPECT_EQ(ints->getMaximum(), counter);
  EXPECT_EQ(ints->getNumberOfValues(), counter);
  EXPECT_EQ(ints->hasNull(), std::nullopt);
  auto all = reader->getStatistics();
  EXPECT_EQ(all->getColumnStatistics(1).getNumberOfValues(), counter);

  // This file uses HIVE-8732 (writer version 1), which records UTF-8 bounds.
  const auto strings = reader->columnStatistics(2);
  const auto* str = dynamic_cast<const StringColumnStatistics*>(strings.get());
  ASSERT_NE(str, nullptr);
  EXPECT_EQ(str->getMinimum(), "1000");
  EXPECT_EQ(str->getMaximum(), "9a");
  EXPECT_EQ(str->getTotalLength(), 23892);
  const auto* bulk =
      dynamic_cast<const StringColumnStatistics*>(&all->getColumnStatistics(2));
  ASSERT_NE(bulk, nullptr);
  EXPECT_EQ(bulk->getTotalLength(), str->getTotalLength());
  EXPECT_TRUE(rowReader->estimatedRowSize().has_value());
}

TEST_F(OrcReaderTest, legacyOrcStringStatistics) {
  proto::orc::ColumnStatistics column;
  auto* strings = column.mutable_stringstatistics();
  strings->set_minimum("a");
  strings->set_maximum("xyz");
  strings->set_sum(4);

  // An omitted writer version defaults to the original ORC writer (0).
  proto::orc::PostScript ps;
  auto stats = buildColumnStatisticsFromProto(column, ps.writerversion());
  const auto* str = dynamic_cast<const StringColumnStatistics*>(stats.get());
  ASSERT_NE(str, nullptr);
  EXPECT_EQ(str->getMinimum(), std::nullopt);
  EXPECT_EQ(str->getMaximum(), std::nullopt);
  EXPECT_EQ(str->getTotalLength(), 4);
}

TEST_F(OrcReaderTest, testOrcReaderDate) {
  const std::string dateOrc(
      getExamplesFilePath("TestOrcFile.testDate1900.orc"));
  dwio::common::ReaderOptions readerOpts{pool()};
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  auto reader = DwrfReader::create(
      createFileBufferedInput(dateOrc, readerOpts.getMemoryPool()), readerOpts);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);

  VectorPtr batch;
  int year = 1900;
  while (rowReader->next(1000, batch)) {
    auto rowVector = batch->as<RowVector>();
    auto dates = rowVector->childAt(1)->as<SimpleVector<int32_t>>();

    std::stringstream stream;
    stream << year << "-12-25";
    EXPECT_EQ(stream.str(), DATE()->toString(dates->valueAt(0)));

    for (size_t i = 1; i < rowVector->size(); ++i) {
      EXPECT_EQ(dates->valueAt(0), dates->valueAt(i));
    }

    year++;
  }
}

// create table orc_types_test (
//    "a" integer,
//    "b" bigint,
//    "c" tinyint,
//    "d" smallint,
//    "e" real,
//    "f" double,
//    "g" varchar,
//    "h" boolean,
//    "i" decimal(38,6),
//    "j" decimal(9,2),
//    "k" date,
//    "l" timestamp,
//    "m" array(varchar(100)),
//    "n" map(varchar(20), bigint),
//    "o" ROW(x BIGINT, y DOUBLE)
// ) with (format = 'ORC');
TEST_F(OrcReaderTest, testOrcReadAllType) {
  const std::string dateOrc(getExamplesFilePath("orc_all_type.orc"));
  dwio::common::ReaderOptions readerOpts{pool()};
  readerOpts.setFileFormat(dwio::common::FileFormat::ORC);
  auto reader = DwrfReader::create(
      createFileBufferedInput(dateOrc, readerOpts.getMemoryPool()), readerOpts);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);

  VectorPtr batch;
  while (rowReader->next(500, batch)) {
    auto rowVector = batch->as<RowVector>();
    auto integerCol = rowVector->childAt(0)->as<SimpleVector<int32_t>>();
    auto bigintCol = rowVector->childAt(1)->as<SimpleVector<int64_t>>();
    auto tinyintCol = rowVector->childAt(2)->as<SimpleVector<int8_t>>();
    auto smallintCol = rowVector->childAt(3)->as<SimpleVector<int16_t>>();
    auto realCol = rowVector->childAt(4)->as<SimpleVector<float>>();
    auto doubleCol = rowVector->childAt(5)->as<SimpleVector<double>>();
    auto varcharCol = rowVector->childAt(6)->as<SimpleVector<StringView>>();
    auto booleanCol = rowVector->childAt(7)->as<SimpleVector<bool>>();
    auto longDecimalCol = rowVector->childAt(8)->as<SimpleVector<int128_t>>();
    auto shortDecimalCol = rowVector->childAt(9)->as<SimpleVector<int64_t>>();
    auto dateCol = rowVector->childAt(10)->as<SimpleVector<int32_t>>();
    auto timestampCol = rowVector->childAt(11)->as<SimpleVector<Timestamp>>();
    auto arrayCol = rowVector->childAt(12)->as<ArrayVector>();
    auto mapCol = rowVector->childAt(13)->as<MapVector>();
    auto structCol = rowVector->childAt(14)->as<RowVector>();

    EXPECT_EQ(1, rowVector->size());
    EXPECT_EQ(integerCol->valueAt(0), 111);
    EXPECT_EQ(bigintCol->valueAt(0), 1111);
    EXPECT_EQ(tinyintCol->valueAt(0), 127);
    EXPECT_EQ(smallintCol->valueAt(0), 11);
    EXPECT_EQ(realCol->valueAt(0), static_cast<float>(1.1));
    EXPECT_EQ(doubleCol->valueAt(0), static_cast<double>(1.12));
    EXPECT_EQ(booleanCol->valueAt(0), false);

    auto longDecimalType = rowVector->type()->childAt(8);
    auto shortDecimalType = rowVector->type()->childAt(9);
    EXPECT_EQ(
        DecimalUtil::toString(longDecimalCol->valueAt(0), longDecimalType),
        "1242141234.123456");
    EXPECT_EQ(
        DecimalUtil::toString(shortDecimalCol->valueAt(0), shortDecimalType),
        "321423.21");

    EXPECT_EQ(dateCol->valueAt(0), DATE()->toDays("2023-08-18"));
    EXPECT_EQ(
        timestampCol->valueAt(0),
        util::fromTimestampString("2023-08-18 00:12:23.000", nullptr));

    auto arrayElements = arrayCol->elements()->as<SimpleVector<StringView>>();
    EXPECT_EQ(arrayElements->size(), 3);

    auto mapKeys = mapCol->mapKeys()->as<SimpleVector<StringView>>();
    auto mapValues = mapCol->mapValues()->as<SimpleVector<int64_t>>();
    EXPECT_EQ(mapKeys->size(), 2);
    EXPECT_EQ(mapKeys->size(), mapValues->size());
    EXPECT_EQ(
        mapCol->toString(0, 2, ",", false),
        "2 elements starting at 0 {foo => 1, bar => 2}");

    EXPECT_EQ(structCol->size(), 1);
    EXPECT_EQ(structCol->type()->toString(), "ROW<\"\":BIGINT,\"\":DOUBLE>");
    EXPECT_EQ(structCol->toString(0, 2, ",", false), "{1, 2}");
  }
}

TEST_F(OrcReaderTest, directBufferedInputPreloadsSmallFile) {
  const std::string orcFile(
      getExamplesFilePath("TestStringDictionary.testRowIndex.orc"));
  auto readFile = std::make_shared<CountingReadFile>(orcFile);
  auto reader = createDirectOrcReader(readFile, pool(), 1UL << 20);
  EXPECT_EQ(readFile->ioCount(), 1);

  checkStringDictionaryRows(*reader);
  EXPECT_EQ(readFile->ioCount(), 1);
}

TEST_F(OrcReaderTest, directBufferedInputDoesNotPreloadWhenThresholdZero) {
  const std::string orcFile(
      getExamplesFilePath("TestStringDictionary.testRowIndex.orc"));
  auto readFile = std::make_shared<CountingReadFile>(orcFile);
  auto reader = createDirectOrcReader(readFile, pool(), 0);
  EXPECT_GT(readFile->ioCount(), 1);

  checkStringDictionaryRows(*reader);
  EXPECT_GT(readFile->ioCount(), 1);
}

TEST_F(OrcReaderTest, directBufferedInputPreloadsTinyFile) {
  const std::string orcFile(getExamplesFilePath("orc_all_type.orc"));
  {
    LocalReadFile file(orcFile);
    ASSERT_LE(file.size(), dwio::common::DirectBufferedInput::kTinySize);
  }
  auto readFile = std::make_shared<CountingReadFile>(orcFile);
  auto reader = createDirectOrcReader(readFile, pool(), 1UL << 20);
  EXPECT_EQ(readFile->ioCount(), 1);

  RowReaderOptions rowReaderOptions;
  auto rowReader = reader->createRowReader(rowReaderOptions);
  VectorPtr batch;
  ASSERT_TRUE(rowReader->next(500, batch));
  auto rowVector = batch->as<RowVector>();
  ASSERT_EQ(rowVector->size(), 1);
  auto integerCol = rowVector->childAt(0)->as<SimpleVector<int32_t>>();
  auto bigintCol = rowVector->childAt(1)->as<SimpleVector<int64_t>>();
  EXPECT_EQ(integerCol->valueAt(0), 111);
  EXPECT_EQ(bigintCol->valueAt(0), 1111);
  EXPECT_FALSE(rowReader->next(500, batch));
  EXPECT_EQ(readFile->ioCount(), 1);
}
