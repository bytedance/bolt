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

#include "bolt/dwio/parquet/reader/ParquetData.h"

#include <parquet/metadata.h>
#include "bolt/common/base/BloomFilter.h"
#include "bolt/dwio/common/BufferedInput.h"
#include "bolt/dwio/common/ScanSpec.h"
#include "bolt/dwio/parquet/reader/DictionaryFilter.h"
#include "bolt/dwio/parquet/reader/Statistics.h"
#include "bolt/type/filter/MapSubscriptFilter.h"
namespace bytedance::bolt::parquet {

std::unique_ptr<dwio::common::FormatData> ParquetParams::toFormatData(
    const std::shared_ptr<const dwio::common::TypeWithId>& type,
    const common::ScanSpec& scanSpec) {
  // Older parquet-cpp writers compressed V2 values despite a false page flag.
  const auto writerVersion =
      ::parquet::ApplicationVersion(metaData_.created_by);
  const bool alwaysCompressed = writerVersion.VersionLt(
      ::parquet::ApplicationVersion::PARQUET_CPP_10353_FIXED_VERSION());
  return std::make_unique<ParquetData>(
      type,
      metaData_.row_groups,
      pool(),
      fileDecryptor_,
      scanSpec.getRuntimeStatistics(),
      schemaHelper_,
      enableMetadataFilter_,
      enableDictionaryFilter_,
      decodeRepDefPageCount_,
      parquetRepDefMemoryLimit_,
      parquetRepDefStreamingWindowSize_,
      alwaysCompressed);
}

void ParquetData::filterRowGroups(
    const common::ScanSpec& scanSpec,
    uint64_t /*rowsPerRowGroup*/,
    const dwio::common::StatsContext& /*writerContext*/,
    FilterRowGroupsResult& result,
    dwio::common::BufferedInput& input) {
  result.totalCount = std::max<int>(result.totalCount, rowGroups_.size());
  auto nwords = bits::nwords(result.totalCount);
  if (result.filterResult.size() < nwords) {
    result.filterResult.resize(nwords);
  }
  auto metadataFiltersStartIndex = result.metadataFilterResults.size();
  const auto numScanSpecMetadataFilters =
      enableMetadataFilter_ ? scanSpec.numMetadataFilters() : 0;
  std::vector<int> metadataFilterIndices;
  if (typeDependentMetadataFiltersEnabled_) {
    for (int i = 0; i < numScanSpecMetadataFilters; ++i) {
      result.metadataFilterResults.emplace_back(
          scanSpec.metadataFilterNodeAt(i), std::vector<uint64_t>(nwords));
    }
  } else {
    metadataFilterIndices.reserve(numScanSpecMetadataFilters);
    for (int i = 0; i < numScanSpecMetadataFilters; ++i) {
      auto* filter = scanSpec.metadataFilterAt(i);
      if (!filter->isValueIndependent()) {
        continue;
      }
      metadataFilterIndices.push_back(i);
      result.metadataFilterResults.emplace_back(
          scanSpec.metadataFilterNodeAt(i), std::vector<uint64_t>(nwords));
    }
  }
  const auto numMetadataFilters = typeDependentMetadataFiltersEnabled_
      ? numScanSpecMetadataFilters
      : metadataFilterIndices.size();
  auto isVarchar = type_->type()->isVarchar();
  auto lt = scanSpec.logicalTypeName();
  auto ct = scanSpec.convertedTypeName();
  if (ct.empty() && isVarchar && (lt.empty() || lt != "STRING")) {
    VLOG(1)
        << "Skipping row group filter for VARCHAR column without logical type";
    return;
  }
  if (scanSpec.filter() || numMetadataFilters > 0) {
    for (auto i = 0; i < rowGroups_.size(); ++i) {
      if (scanSpec.filter() && !rowGroupMatches(i, scanSpec.filter(), input)) {
        bits::setBit(result.filterResult.data(), i);
        continue;
      }
      for (int j = 0; j < numMetadataFilters; ++j) {
        const auto filterIndex =
            typeDependentMetadataFiltersEnabled_ ? j : metadataFilterIndices[j];
        if (!rowGroupMatches(
                i, scanSpec.metadataFilterAt(filterIndex), input)) {
          bits::setBit(
              result.metadataFilterResults[metadataFiltersStartIndex + j]
                  .second.data(),
              i);
        }
      }
    }
  }
}

std::unique_ptr<BlockSplitBloomFilter> ParquetData::loadBlockBloomFilter(
    uint32_t rowGroupId,
    uint32_t columnId,
    dwio::common::BufferedInput& input) {
  constexpr uint64_t guessHeaderLen = 128;
  uint64_t readSize = 0;
  std::vector<char> copy(readSize);
  const char* bufferStart = nullptr;
  const char* bufferEnd = nullptr;
  auto fileLength = input.getReadFile()->size();

  auto& columnMetaData = rowGroups_[rowGroupId].columns[columnId].meta_data;
  if (columnMetaData.__isset.bloom_filter_offset &&
      columnMetaData.bloom_filter_offset > 0) {
    auto offset = columnMetaData.bloom_filter_offset;
    readSize = std::min(guessHeaderLen, fileLength - offset);
    auto filterStream =
        input.read(offset, readSize, dwio::common::LogType::HEADER);
    copy.resize(readSize);
    bufferStart = nullptr;
    bufferEnd = nullptr;
    dwio::common::readBytes(
        readSize, filterStream.get(), copy.data(), bufferStart, bufferEnd);
    auto thriftTransport = std::make_shared<thrift::ThriftBufferedTransport>(
        copy.data(), readSize);
    auto thriftProtocol =
        std::make_unique<apache::thrift::protocol::TCompactProtocolT<
            thrift::ThriftBufferedTransport>>(thriftTransport);
    thrift::BloomFilterHeader filterHeader;
    offset += filterHeader.read(thriftProtocol.get());
    if (filterHeader.numBytes > 0) {
      auto numBytes = filterHeader.numBytes;
      BOLT_CHECK_LE(numBytes, fileLength - offset);
      auto bloomFilter = std::make_unique<BlockSplitBloomFilter>(numBytes);
      auto bitmapStream =
          input.read(offset, numBytes, dwio::common::LogType::HEADER);
      bufferStart = nullptr;
      bufferEnd = nullptr;
      dwio::common::readBytes(
          numBytes,
          bitmapStream.get(),
          bloomFilter->getFilter().data(),
          bufferStart,
          bufferEnd);
      return bloomFilter;
    }
  }

  return nullptr;
}

std::vector<std::pair<
    std::unique_ptr<struct NgramTokenExtractor>,
    std::unique_ptr<NGramBloomFilter>>>
ParquetData::loadNGramBloomFilter(
    uint32_t rowGroupId,
    uint32_t columnId,
    dwio::common::BufferedInput& input) {
  constexpr uint64_t guessHeaderLen = 128;
  std::vector<char> copy(0);
  const char* bufferStart = nullptr;
  const char* bufferEnd = nullptr;
  std::vector<std::pair<
      std::unique_ptr<struct NgramTokenExtractor>,
      std::unique_ptr<NGramBloomFilter>>>
      tokenBloomFilters;
  auto fileLength = input.getReadFile()->size();

  auto& columnMetaData = rowGroups_[rowGroupId].columns[columnId].meta_data;
  if (columnMetaData.__isset.token_bloom_filter_offset &&
      columnMetaData.token_bloom_filter_offset.size() > 0 &&
      columnMetaData.__isset.token_bloom_filter_length &&
      columnMetaData.token_bloom_filter_length.size() > 0) {
    for (int i = 0; i < columnMetaData.token_bloom_filter_offset.size(); ++i) {
      auto offset = columnMetaData.token_bloom_filter_offset[i];
      auto readSize = columnMetaData.token_bloom_filter_length[i];
      BOLT_CHECK_LE(readSize, fileLength - offset);
      auto filterStream =
          input.read(offset, readSize, dwio::common::LogType::HEADER);
      copy.resize(readSize);
      bufferStart = nullptr;
      bufferEnd = nullptr;
      dwio::common::readBytes(
          readSize, filterStream.get(), copy.data(), bufferStart, bufferEnd);
      auto thriftTransport = std::make_shared<thrift::ThriftBufferedTransport>(
          copy.data(), readSize);
      auto thriftProtocol =
          std::make_unique<apache::thrift::protocol::TCompactProtocolT<
              thrift::ThriftBufferedTransport>>(thriftTransport);
      thrift::TokenBloomFilterHeader filterHeader;
      auto headerSize = filterHeader.read(thriftProtocol.get());
      if (filterHeader.numBits > 0) {
        auto numBytes = (filterHeader.numBits + 7) / 8;
        BOLT_CHECK_LE(numBytes, fileLength - offset);
        auto extractor = std::make_unique<struct NgramTokenExtractor>(
            filterHeader.algorithm.NGRAM.nGram);
        BOLT_CHECK_EQ(headerSize + numBytes, readSize);
        auto bloomFilter = std::make_unique<NGramBloomFilter>(
            numBytes,
            filterHeader.algorithm.NGRAM.hashes,
            filterHeader.algorithm.NGRAM.seed,
            copy.data() + headerSize);
        tokenBloomFilters.push_back(
            std::make_pair(std::move(extractor), std::move(bloomFilter)));
      }
    }
  }

  return tokenBloomFilters;
}

bool ParquetData::rowGroupMatches(
    uint32_t rowGroupId,
    common::Filter* FOLLY_NULLABLE filter,
    dwio::common::BufferedInput& input) {
  if (!filter) {
    return true;
  }

  auto column = type_->column();
  auto type = type_->type();

  // Handle MapSubscriptFilter filters specially for Map types
  if (type->isMap()) {
    // Get key and value columns and types
    auto keyColumn = type_->childAt(0)->column();
    auto keyType = type_->childAt(0)->type();
    auto valueColumn = type_->childAt(1)->column();
    auto valueType = type_->childAt(1)->type();

    // Get the key column chunk
    const auto& keyColumnChunk = rowGroups_[rowGroupId].columns[keyColumn];
    // Get the value column chunk
    const auto& valueColumnChunk = rowGroups_[rowGroupId].columns[valueColumn];
    if (filter->kind() == common::FilterKind::kMapSubscript) {
      // For Map types, we need to check both key and value columns separately
      // Map has two children: key and value

      // Check if it's a MapSubscriptFilter to get the key value
      auto mapSubscriptFilter =
          dynamic_cast<const common::MapSubscriptFilter*>(filter);
      if (mapSubscriptFilter) {
        BOLT_CHECK_EQ(type_->size(), 2);
        // Get the key and value filter from the MapSubscriptFilter filter
        // Remove const qualifier as testFilter expects non-const Filter*
        auto valueFilter =
            const_cast<common::Filter*>(mapSubscriptFilter->valueFilter());
        auto keyFilter =
            const_cast<common::Filter*>(mapSubscriptFilter->keyFilter());

        // Check if key column has statistics
        if (!checkColumnFilter(
                keyColumnChunk, keyFilter, keyType, rowGroupId)) {
          return false;
        }

        if (!checkColumnFilter(
                valueColumnChunk, valueFilter, valueType, rowGroupId)) {
          return false;
        }
      }
    } else if (
        filter->kind() == common::FilterKind::kIsNull ||
        filter->kind() == common::FilterKind::kIsNotNull) {
      if (!checkColumnFilter(keyColumnChunk, filter, keyType, rowGroupId)) {
        return false;
      }
    }
    return true;
  }

  // Map columns are handled differently. Instead of a single column index,
  // the map's keys and values are stored as separate columns, each with their
  // own index. This check distinguishes map columns from other data types.
  const auto& rowGroup = rowGroups_[rowGroupId];
  const auto& columnChunk = rowGroup.columns[column];

  // Filter out rowgroup if there is statistics.
  if (columnChunk.__isset.meta_data &&
      columnChunk.meta_data.__isset.statistics) {
    // Prepare bloom filters
    std::unique_ptr<BlockSplitBloomFilter> blockBloomFilter;
    std::vector<std::pair<
        std::unique_ptr<struct NgramTokenExtractor>,
        std::unique_ptr<NGramBloomFilter>>>
        tokenBloomFilters;

    auto realFilterKind = filter->kind();
    switch (realFilterKind) {
      case common::FilterKind::kBytesValues:
      case common::FilterKind::kBigintValuesUsingHashTable:
      case common::FilterKind::kBigintRange:
        blockBloomFilter = loadBlockBloomFilter(rowGroupId, column, input);
        break;
      case common::FilterKind::kBytesLike:
        tokenBloomFilters = loadNGramBloomFilter(rowGroupId, column, input);
        break;
      default:
        break;
    }

    // Build column statistics
    auto columnStats = buildColumnStatisticsFromThrift(
        columnChunk.meta_data.statistics,
        std::move(blockBloomFilter),
        std::move(tokenBloomFilters),
        *type,
        rowGroup.num_rows);

    // Handle regular filter
    if (!testFilter(filter, columnStats.get(), rowGroup.num_rows, type)) {
      // We only need to check the first row group.
      return false;
    }
  }

  // Try dictionary filtering first - pass the whole columnChunk
  if (enableDictionaryFilter_) {
    DictionaryFilter dictFilter(
        columnChunk,
        schemaHelper_.getElementByLeafIndex(column),
        type_,
        input,
        pool_,
        filter,
        rowGroupId,
        rowGroup.num_rows);

    auto matchResult = dictFilter.tryMatch();
    return matchResult != DictionaryFilter::MatchResult::Drop;
  }

  return true;
}

void ParquetData::enqueueRowGroup(
    uint32_t index,
    dwio::common::BufferedInput& input) {
  auto& chunk = rowGroups_[index].columns[type_->column()];
  streams_.resize(rowGroups_.size());
  repDefStreams_.resize(rowGroups_.size());
  BOLT_CHECK(
      chunk.__isset.meta_data,
      "ColumnMetaData does not exist for schema Id ",
      type_->column());
  auto& metaData = chunk.meta_data;

  uint64_t chunkReadOffset = metaData.data_page_offset;
  if (metaData.__isset.dictionary_page_offset &&
      metaData.dictionary_page_offset >= 4) {
    // this assumes the data pages follow the dict pages directly.
    chunkReadOffset = metaData.dictionary_page_offset;
  }
  BOLT_CHECK_GE(chunkReadOffset, 0);

  uint64_t readSize = (metaData.codec == thrift::CompressionCodec::UNCOMPRESSED)
      ? metaData.total_uncompressed_size
      : metaData.total_compressed_size;

  auto id = dwio::common::StreamIdentifier(type_->column());
  const auto region = common::Region{chunkReadOffset, readSize};
  const bool useStreamingRepDefs = parquetRepDefStreamingWindowSize_ != 0 &&
      maxRepeat_ > 0 && maxDefine_ > 0 && !chunk.__isset.crypto_metadata;
  if (useStreamingRepDefs) {
    auto [dataStream, repDefStream] = input.enqueuePair(region, &id);
    streams_[index] = std::move(dataStream);
    repDefStreams_[index] = std::move(repDefStream);
  } else {
    streams_[index] = input.enqueue(region, &id);
  }
}

dwio::common::PositionProvider ParquetData::seekToRowGroup(int64_t index) {
  static std::vector<uint64_t> empty;
  BOLT_CHECK_LT(index, streams_.size());
  BOLT_CHECK(streams_[index], "Stream not enqueued for column");
  auto& metadata = rowGroups_[index].columns[type_->column()].meta_data;

  auto& columnChunkMeta = rowGroups_[index].columns[type_->column()];

  reader_ = std::make_unique<PageReader>(
      std::move(streams_[index]),
      pool_,
      type_,
      metadata.codec,
      metadata.total_compressed_size,
      statis_,
      std::move(repDefStreams_[index]),
      alwaysCompressed_);
  reader_->setDecodeRepDefPageCount(decodeRepDefPageCount_);
  reader_->setParquetRepDefMemoryLimit(parquetRepDefMemoryLimit_);
  reader_->setParquetRepDefStreamingWindowSize(
      parquetRepDefStreamingWindowSize_);

  if (columnChunkMeta.__isset.crypto_metadata) {
    std::shared_ptr<Decryptor> metaDecryptor;
    std::shared_ptr<Decryptor> dataDecryptor;
    auto& cryptoMetadata = columnChunkMeta.crypto_metadata;
    if (cryptoMetadata.__isset.ENCRYPTION_WITH_FOOTER_KEY) {
      metaDecryptor = fileDecryptor_->GetFooterDecryptorForColumnMeta();
      dataDecryptor = fileDecryptor_->GetFooterDecryptorForColumnData();
    } else {
      auto toDotString = [&](const std::vector<std::string>& path) {
        std::stringstream ss;
        for (auto it = path.cbegin(); it != path.cend(); ++it) {
          if (it != path.cbegin()) {
            ss << ".";
          }
          ss << *it;
        }
        return ss.str();
      };
      const std::string& columnKeyMetadata =
          cryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY.key_metadata;
      const std::string columnPath =
          toDotString(cryptoMetadata.ENCRYPTION_WITH_COLUMN_KEY.path_in_schema);
      metaDecryptor =
          fileDecryptor_->GetColumnMetaDecryptor(columnPath, columnKeyMetadata);
      dataDecryptor =
          fileDecryptor_->GetColumnDataDecryptor(columnPath, columnKeyMetadata);
    }
    auto& ctx = reader_->getCryptoContext();
    ctx.startDecryptWithDictionaryPage =
        metadata.__isset.dictionary_page_offset;
    ctx.rowGroupOrdinal = index;
    ctx.columnOrdinal = type_->column();
    ctx.metaDecryptor = std::move(metaDecryptor);
    ctx.dataDecryptor = std::move(dataDecryptor);
    reader_->initDecryption();
  }

  return dwio::common::PositionProvider(empty);
}

void ParquetData::releaseRowGroupReader() {
  reader_.reset();
}

std::pair<int64_t, int64_t> ParquetData::getRowGroupRegion(
    uint32_t index) const {
  const auto& rowGroup = rowGroups_[index];
  BOLT_CHECK_GT(rowGroup.columns.size(), 0);

  int64_t begin = std::numeric_limits<int64_t>::max();
  int64_t end = 0;
  for (const auto& column : rowGroup.columns) {
    BOLT_CHECK(column.__isset.meta_data);
    const auto& metadata = column.meta_data;
    const auto offset = metadata.__isset.dictionary_page_offset
        ? metadata.dictionary_page_offset
        : metadata.data_page_offset;
    BOLT_CHECK_GE(offset, 0);
    BOLT_CHECK_GE(metadata.total_compressed_size, 0);
    BOLT_CHECK_LE(
        offset,
        std::numeric_limits<int64_t>::max() - metadata.total_compressed_size,
        "Column chunk region overflows int64_t");
    begin = std::min(begin, offset);
    end = std::max(end, offset + metadata.total_compressed_size);
  }
  BOLT_CHECK_GT(end, begin);
  return {begin, end - begin};
}

bool ParquetData::checkColumnFilter(
    const thrift::ColumnChunk& columnChunk,
    common::Filter* filter,
    const TypePtr& type,
    size_t rowGroupId) {
  if (columnChunk.__isset.meta_data &&
      columnChunk.meta_data.__isset.statistics) {
    // Create empty vectors for token bloom filters
    std::vector<std::pair<
        std::unique_ptr<struct NgramTokenExtractor>,
        std::unique_ptr<NGramBloomFilter>>>
        emptyTokenFilters;

    auto columnStats = buildColumnStatisticsFromThrift(
        columnChunk.meta_data.statistics,
        nullptr, // No bloom filter for key
        std::move(emptyTokenFilters), // No token bloom filters for key
        *type,
        rowGroups_[rowGroupId].num_rows);

    return testFilter(
        filter, columnStats.get(), rowGroups_[rowGroupId].num_rows, type);
  } else {
    // If no statistics available, conservatively pass through
    return true;
  }
}

} // namespace bytedance::bolt::parquet
