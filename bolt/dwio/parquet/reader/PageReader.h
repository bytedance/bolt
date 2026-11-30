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

#pragma once

#include <folly/lang/Bits.h>
#include <deque>

#include "bolt/common/compression/Compression.h"
#include "bolt/dwio/common/BitConcatenation.h"
#include "bolt/dwio/common/DirectDecoder.h"
#include "bolt/dwio/common/SelectiveColumnReader.h"
#include "bolt/dwio/common/compression/Compression.h"
#include "bolt/dwio/parquet/reader/BooleanDecoder.h"
#include "bolt/dwio/parquet/reader/DeltaBpDecoder.h"
#include "bolt/dwio/parquet/reader/DeltaByteArrayDecoder.h"
#include "bolt/dwio/parquet/reader/ParquetTypeWithId.h"
#include "bolt/dwio/parquet/reader/RleBpDataDecoder.h"
#include "bolt/dwio/parquet/reader/StringDecoder.h"

#include "bolt/dwio/parquet/encryption/EncryptionInternal.h"
#include "bolt/dwio/parquet/encryption/InternalFileDecryptor.h"

#include <arrow/util/rle_encoding.h>

namespace bytedance::bolt::dwio::common {
class SelectiveByteRleColumnReader;
template <typename TReader>
struct ExtractToReader;
} // namespace bytedance::bolt::dwio::common

namespace bytedance::bolt::parquet {
constexpr int16_t kNonPageOrdinal = static_cast<int16_t>(-1);
constexpr uint32_t kDefaultMaxPageHeaderSize = 16 * 1024 * 1024;
struct PageReaderTestPeer;

struct CryptoContext {
  CryptoContext(
      bool startWithDictionaryPage,
      int16_t rowGroupOrdinal,
      int16_t columnOrdinal,
      std::shared_ptr<Decryptor> meta,
      std::shared_ptr<Decryptor> data)
      : startDecryptWithDictionaryPage(startWithDictionaryPage),
        rowGroupOrdinal(rowGroupOrdinal),
        columnOrdinal(columnOrdinal),
        metaDecryptor(std::move(meta)),
        dataDecryptor(std::move(data)) {}
  CryptoContext() {}
  bool startDecryptWithDictionaryPage = false;
  int16_t rowGroupOrdinal = -1;
  int16_t columnOrdinal = -1;
  std::shared_ptr<Decryptor> metaDecryptor;
  std::shared_ptr<Decryptor> dataDecryptor;
};

/// Manages access to pages inside a ColumnChunk. Interprets page headers and
/// encodings and presents the combination of pages and encoded values as a
/// continuous stream accessible via readWithVisitor().
class PageReader {
 public:
  ~PageReader();

  PageReader(
      std::unique_ptr<dwio::common::SeekableInputStream> stream,
      memory::MemoryPool& pool,
      ParquetTypeWithIdPtr fileType,
      thrift::CompressionCodec::type codec,
      int64_t chunkSize,
      dwio::common::RuntimeStatistics* statis,
      std::unique_ptr<dwio::common::SeekableInputStream> repDefStream = nullptr,
      bool alwaysCompressed = false)
      : pool_(pool),
        inputStream_(std::move(stream)),
        repDefInputStream_(std::move(repDefStream)),
        type_(std::move(fileType)),
        maxRepeat_(type_->maxRepeat_),
        maxDefine_(type_->maxDefine_),
        isTopLevel_(maxRepeat_ == 0 && maxDefine_ <= 1),
        codec_(codec),
        chunkSize_(chunkSize),
        alwaysCompressed_(alwaysCompressed),
        definitionLevels_(&pool_),
        repetitionLevels_(&pool_),
        nullConcatenation_(pool_),
        statis_(statis) {
    type_->makeLevelInfo(leafInfo_);
    pageOrdinal_ = 0;
  }

  // This PageReader constructor is for unit test only.
  PageReader(
      std::unique_ptr<dwio::common::SeekableInputStream> stream,
      memory::MemoryPool& pool,
      thrift::CompressionCodec::type codec,
      int64_t chunkSize)
      : pool_(pool),
        inputStream_(std::move(stream)),
        maxRepeat_(0),
        maxDefine_(1),
        isTopLevel_(maxRepeat_ == 0 && maxDefine_ <= 1),
        codec_(codec),
        chunkSize_(chunkSize),
        definitionLevels_(&pool_),
        repetitionLevels_(&pool_),
        nullConcatenation_(pool_) {
    pageOrdinal_ = 0;
  }

  /// Advances 'numRows' top level rows.
  void skip(int64_t numRows);

  /// Decodes repdefs for 'numTopLevelRows'. Use getLengthsAndNulls()
  /// to access the lengths and nulls for the different nesting
  /// levels.
  void decodeRepDefs(int32_t numTopLevelRows);

  /// Returns lengths and/or nulls from 'begin' to 'end' for the level of
  /// 'info' using 'mode'. 'maxItems' is the maximum number of nulls and lengths
  /// to produce. 'lengths' is only filled for mode kList. 'nulls' is filled
  /// from bit position 'nullsStartIndex'. Returns the number of lengths/nulls
  /// filled.
  int32_t getLengthsAndNulls(
      LevelMode mode,
      const arrow::LevelInfo& info,
      int32_t begin,
      int32_t end,
      int32_t maxItems,
      int32_t* FOLLY_NULLABLE lengths,
      uint64_t* FOLLY_NULLABLE nulls,
      int64_t nullsStartIndex) const;

  bool getListLengthsAndStructNulls(
      const arrow::LevelInfo& listInfo,
      const arrow::LevelInfo& structInfo,
      int32_t begin,
      int32_t end,
      arrow::ValidityBitmapInputOutput* listBits,
      int32_t* FOLLY_NONNULL lengths,
      arrow::ValidityBitmapInputOutput* structBits) const;

  /// Applies 'visitor' to values in the ColumnChunk of 'this'. The
  /// operation to perform and The operand rows are given by
  /// 'visitor'. The rows are relative to the current position. The
  /// current position after readWithVisitor is immediately after the
  /// last accessed row.
  template <typename Visitor>
  void readWithVisitor(Visitor& visitor);

  // skips 'numValues' top level rows, touching null flags only. Non-null values
  // are not prepared for reading.
  void skipNullsOnly(int64_t numValues);

  /// Reads 'numValues' null flags into 'nulls' and advances the
  /// decoders by as much. The read may span several pages. If there
  /// are no nulls, buffer may be set to nullptr.
  void readNullsOnly(int64_t numValues, BufferPtr& buffer);

  // Returns the current string dictionary as a FlatVector<StringView>.
  const VectorPtr& dictionaryValues(const TypePtr& type);

  // True if the current page holds dictionary indices.
  bool isDictionary() const {
    return encoding_ == thrift::Encoding::PLAIN_DICTIONARY ||
        encoding_ == thrift::Encoding::RLE_DICTIONARY;
  }

  void clearDictionary() {
    dictionary_.clear();
    dictionaryValues_.reset();
  }

  bool isDeltaBinaryPacked() const {
    return encoding_ == thrift::Encoding::DELTA_BINARY_PACKED;
  }

  bool isDeltaByteArray() const {
    return encoding_ == thrift::Encoding::DELTA_BYTE_ARRAY;
  }

  /// Returns the range of repdefs for the top level rows covered by the last
  /// decoderepDefs().
  std::pair<int32_t, int32_t> repDefRange() const {
    return {repDefBegin_, repDefEnd_};
  }

  int32_t repDefOutputSize(LevelMode mode, const arrow::LevelInfo& info) const;

  // Parses the PageHeader at 'inputStream_', and move the bufferStart_ and
  // bufferEnd_ to the corresponding positions.
  thrift::PageHeader readPageHeader();

  CryptoContext& getCryptoContext() {
    return cryptoCtx_;
  }
  void initDecryption() {
    if (cryptoCtx_.dataDecryptor != nullptr) {
      dataPageAad_ = encryption::createModuleAad(
          cryptoCtx_.dataDecryptor->fileAad(),
          encryption::kDataPage,
          cryptoCtx_.rowGroupOrdinal,
          cryptoCtx_.columnOrdinal,
          kNonPageOrdinal);
    }
    if (cryptoCtx_.metaDecryptor != nullptr) {
      dataPageHeaderAad_ = encryption::createModuleAad(
          cryptoCtx_.metaDecryptor->fileAad(),
          encryption::kDataPageHeader,
          cryptoCtx_.rowGroupOrdinal,
          cryptoCtx_.columnOrdinal,
          kNonPageOrdinal);
    }
  }
  void updateDecryption(
      const std::shared_ptr<Decryptor>& decryptor,
      int8_t moduleType,
      std::string* pageAad) {
    if (cryptoCtx_.startDecryptWithDictionaryPage) {
      std::string aad = encryption::createModuleAad(
          decryptor->fileAad(),
          moduleType,
          cryptoCtx_.rowGroupOrdinal,
          cryptoCtx_.columnOrdinal,
          kNonPageOrdinal);
      decryptor->UpdateAad(aad);
    } else {
      encryption::quickUpdatePageAad(pageOrdinal_, pageAad);
      decryptor->UpdateAad(*pageAad);
    }
  }

  void prepareDictionary(const thrift::PageHeader& pageHeader);

  const dwio::common::DictionaryValues& getDictionary() const {
    return dictionary_;
  }

  // Reads and skips pages until finding a data page that contains
  // 'row'. Reads and sets 'rowOfPage_' and 'numRowsInPage_' and
  // initializes a decoder for the found page. row kRepDefOnly means
  // getting repdefs for the next page. If non-top level column, 'row'
  // is interpreted in terms of leaf rows, including leaf
  // nulls. Seeking ahead of pages covered by decodeRepDefs is not
  // allowed for non-top level columns.
  void seekToPage(int64_t row, bool keepRepDefRawData = false);

  void setDecodeRepDefPageCount(int32_t count) {
    decodeRepDefPageCount_ = count;
  }

  void setParquetRepDefMemoryLimit(int32_t memlimit) {
    repDefMemoryLimit_ = memlimit;
  }

  void setParquetRepDefStreamingWindowSize(int32_t size) {
    repDefStreamingWindowSize_ = size == 0 ? 0 : std::max(size, 1);
  }

 private:
  // Indicates that we only want the repdefs for the next page. Used when
  // prereading repdefs with seekToPage.
  static constexpr int64_t kRepDefOnly = -1;

  // In 'numRowsInPage_', indicates that the page's def levels must be
  // consulted to determine number of leaf values.
  static constexpr int32_t kRowsUnknown = -1;

  // If the current page has nulls, returns a nulls bitmap owned by 'this'. This
  // is filled for 'numRows' bits.
  const uint64_t* FOLLY_NULLABLE readNulls(int32_t numRows, BufferPtr& buffer);

  // Skips the define decoder, if any, for 'numValues' top level
  // rows. Returns the number of non-nulls skipped. The range is the
  // current page.
  int32_t skipNulls(int32_t numRows);

  // Initializes a filter result cache for the dictionary in 'state'.
  void makeFilterCache(dwio::common::ScanState& state);

  // Makes a decoder based on 'encoding_' for bytes from ''pageData_' to
  // 'pageData_' + 'encodedDataSize_'.
  void makedecoder();

  // Preloads the repdefs for the column chunk. To avoid preloading,
  // would need a way too clone the input stream so that one stream
  // reads ahead for repdefs and the other tracks the data. This is
  // supported by CacheInputStream but not the other
  // SeekableInputStreams.
  void preloadRepDefs();

  // Sets row number info after reading a page header. If 'forRepDef',
  // does not set non-top level row numbers by repdefs. This is on
  // when seeking a non-top level page for the first time, i.e. for
  // getting the repdefs.
  void setPageRowInfo(bool forRepDef);

  // Updates row position / rep defs consumed info to refer to the first of the
  // next page.
  void updateRowInfoAfterPageSkipped();

  void prepareDataPageV1(
      const thrift::PageHeader& pageHeader,
      int64_t row,
      const bool keepRepDefRawData);
  bool tryPrepareDataPageV1RepDefOnly(
      const thrift::PageHeader& pageHeader,
      int32_t compressedLen,
      const bool keepRepDefRawData);
  bool tryDecompressDataPageV1RepDefPrefix(
      const char* FOLLY_NONNULL compressedData,
      uint32_t compressedSize,
      uint32_t uncompressedSize,
      BufferPtr& decompressedData,
      const char* FOLLY_NONNULL& pageData);
  void prepareDataPageV2(
      const thrift::PageHeader& pageHeader,
      int64_t row,
      const bool keepRepDefRawData);
  void makeDecoder();
  BufferPtr takeOwnedPageBuffer(const char* FOLLY_NULLABLE data, size_t size);

  // For a non-top level leaf, reads the defs and sets 'leafNulls_' and
  // 'numRowsInPage_' accordingly. This is used for non-top level leaves when
  // 'hasChunkRepDefs_' is false.
  void readPageDefLevels();

  int32_t appendLeafNullsFromLevels(int32_t begin, int32_t end);

  // Returns a pointer to contiguous space for the next 'size' bytes
  // from current position. Copies data into 'copy' if the range
  // straddles buffers. Allocates or resizes 'copy' as needed.
  const char* FOLLY_NONNULL readBytes(int32_t size, BufferPtr& copy);

  // Decompresses data starting at 'pageData_', consuming 'compressedsize' and
  // producing up to 'uncompressedSize' bytes. The start of the decoding
  // result is returned. an intermediate copy may be made in 'decompresseddata_'
  const char* FOLLY_NONNULL decompressData(
      const char* FOLLY_NONNULL pageData,
      uint32_t compressedSize,
      uint32_t uncompressedSize);

  template <typename T>
  T readField(const char* FOLLY_NONNULL& ptr) {
    T data = folly::loadUnaligned<T>(ptr);
    ptr += sizeof(T);
    return data;
  }

  // Starts iterating over 'rows', which may span multiple pages. 'rows' are
  // relative to current position, with 0 meaning the first
  // unprocessed value in the current page, i.e. the row after the
  // last row touched on a previous call to skip() or
  // readWithVisitor(). This is the first row of the first data page
  // if first call.
  void startVisit(folly::Range<const vector_size_t*> rows);

  // Seeks to the next page in a range given by startVisit().  Returns
  // true if there are unprocessed rows in the set given to
  // startVisit(). Seeks 'this' to the appropriate page and sets
  // 'rowsForPage' to refer to the subset of 'rows' that are on the
  // current page. The numbers in rowsForPage are relative to the
  // first unprocessed value on the page, for a new page 0 means the
  // first value. Reads possible nulls and sets 'reader's
  // nullsInReadRange_' to that or to nullptr if no null
  // flags. Returns the data of nullsInReadRange in 'nulls'. Copies
  // dictionary information into 'reader'. If 'hasFilter' is true,
  // sets up dictionary hit cache. If the new page is direct and
  // previous pages are dictionary, converts any accumulated results
  // into flat. 'mayProduceNulls' should be true if nulls may occur in
  // the result if they occur in the data.
  bool rowsForPage(
      dwio::common::SelectiveColumnReader& reader,
      bool hasFilter,
      bool mayProduceNulls,
      folly::Range<const vector_size_t*>& rows,
      const uint64_t* FOLLY_NULLABLE& nulls);

  // Calls the visitor, specialized on the data type since not all visitors
  // apply to all types.
  template <
      typename Visitor,
      typename std::enable_if<
          !std::is_same_v<typename Visitor::DataType, folly::StringPiece> &&
              !std::is_same_v<typename Visitor::DataType, int8_t>,
          int>::type = 0>
  void callDecoder(
      const uint64_t* FOLLY_NULLABLE nulls,
      bool& nullsFromFastPath,
      Visitor visitor) {
    if (nulls) {
      nullsFromFastPath = dwio::common::useFastPath<Visitor, true>(visitor) &&
          (!this->type_->type()->isLongDecimal()) &&
          (this->type_->type()->isShortDecimal() ? isDictionary() : true);

      if (isDictionary()) {
        auto dictVisitor = visitor.toDictionaryColumnVisitor();
        dictionaryIdDecoder_->readWithVisitor<true>(nulls, dictVisitor);
      } else if (encoding_ == thrift::Encoding::DELTA_BINARY_PACKED) {
        nullsFromFastPath = false;
        deltaBpDecoder_->readWithVisitor<true>(nulls, visitor);
      } else {
        directDecoder_->readWithVisitor<true>(
            nulls,
            visitor,
            nullsFromFastPath,
            this->type_->type()->isDecimal());
      }
    } else {
      if (isDictionary()) {
        auto dictVisitor = visitor.toDictionaryColumnVisitor();
        dictionaryIdDecoder_->readWithVisitor<false>(nullptr, dictVisitor);
      } else if (encoding_ == thrift::Encoding::DELTA_BINARY_PACKED) {
        deltaBpDecoder_->readWithVisitor<false>(nulls, visitor);
      } else {
        directDecoder_->readWithVisitor<false>(
            nulls,
            visitor,
            !this->type_->type()->isShortDecimal(),
            this->type_->type()->isDecimal());
      }
    }
  }

  template <
      typename Visitor,
      typename std::enable_if<
          std::is_same_v<typename Visitor::DataType, folly::StringPiece>,
          int>::type = 0>
  void callDecoder(
      const uint64_t* FOLLY_NULLABLE nulls,
      bool& nullsFromFastPath,
      Visitor visitor) {
    if (nulls) {
      if (isDictionary()) {
        nullsFromFastPath = dwio::common::useFastPath<Visitor, true>(visitor);
        auto dictVisitor = visitor.toStringDictionaryColumnVisitor();
        dictionaryIdDecoder_->readWithVisitor<true>(nulls, dictVisitor);
      } else if (isDeltaByteArray()) {
        nullsFromFastPath = false;
        deltaByteArrDecoder_->readWithVisitor<true>(nulls, visitor);
      } else {
        nullsFromFastPath = false;
        stringDecoder_->readWithVisitor<true>(nulls, visitor);
      }
    } else {
      if (isDictionary()) {
        auto dictVisitor = visitor.toStringDictionaryColumnVisitor();
        dictionaryIdDecoder_->readWithVisitor<false>(nullptr, dictVisitor);
      } else if (isDeltaByteArray()) {
        deltaByteArrDecoder_->readWithVisitor<false>(nulls, visitor);
      } else {
        stringDecoder_->readWithVisitor<false>(nulls, visitor);
      }
    }
  }

  template <
      typename Visitor,
      typename std::enable_if<
          std::is_same_v<typename Visitor::DataType, int8_t>,
          int>::type = 0>
  void callDecoder(
      const uint64_t* FOLLY_NULLABLE nulls,
      bool& nullsFromFastPath,
      Visitor visitor) {
    BOLT_CHECK(!isDictionary(), "BOOLEAN types are never dictionary-encoded")
    if (nulls) {
      nullsFromFastPath = false;
      booleanDecoder_->readWithVisitor<true>(nulls, visitor);
      return;
    }
    if constexpr (
        Visitor::dense && !Visitor::kHasFilter &&
        std::is_same_v<
            typename Visitor::Extract,
            dwio::common::ExtractToReader<
                dwio::common::SelectiveByteRleColumnReader>>) {
      const auto numValues = visitor.numRows();
      // Keep short runs on the visitor path to avoid bulk call overhead.
      if (numValues >= BooleanDecoder::kDenseBlockSize) {
        booleanDecoder_->readDense(numValues, visitor.rawValues(numValues));
        visitor.setNumValues(numValues);
        return;
      }
    }
    booleanDecoder_->readWithVisitor<false>(nullptr, visitor);
  }

  // Returns the number of passed rows/values gathered by
  // 'reader'. Only numRows() is set for a filter-only case, only
  // numValues() is set for a non-filtered case.
  template <bool hasFilter, bool hasHook>
  static int32_t numValuesRead(
      const dwio::common::SelectiveColumnReader& reader,
      int32_t numPageRowsRead) {
    if (hasHook) {
      return numPageRowsRead;
    }
    if (hasFilter) {
      return reader.numRows();
    }
    return reader.numValues();
  }

  void preloadPageRepDefs(const bool keepRepDefRawData);
  void loadMoreRepDefs();
  void decodeStreamingRepDefs(int32_t numTopLevelRows);
  bool loadNextStreamingRepDefPage();
  bool consumeStreamingRepDefScratch(
      int32_t topLevelRowsNeeded,
      int32_t& topLevelRowsSeen);
  thrift::PageHeader readStreamingPageHeader();
  const char* FOLLY_NONNULL readStreamingBytes(int32_t size, BufferPtr& copy);
  void skipStreamingBytes(uint64_t size);
  void initializeStreamingOutputs();
  void resetStreamingOutputs();
  void appendStreamingLevels(
      const int16_t* FOLLY_NONNULL definitionLevels,
      const int16_t* FOLLY_NONNULL repetitionLevels,
      int32_t numLevels);
  void finishStreamingOutputs();
  bool usesStreamingRepDefs() const {
    return repDefStreamingWindowSize_ > 0 && repDefInputStream_ != nullptr;
  }
  int32_t streamingOutputIndex(LevelMode mode, const arrow::LevelInfo& info)
      const;
  int32_t countLeavesInDefinitionLevels(
      const uint8_t* FOLLY_NONNULL definitionLevels,
      int32_t definitionLevelsSize,
      int32_t numLevels) const;
  void compactConsumedLeafNulls();
  void decodeRepDefsFromBuffer();
  int32_t appendLeafNulls(
      const int16_t* FOLLY_NONNULL definitionLevels,
      int32_t numLevels);

  struct StreamingRepDefState;
  struct StreamingRepDefStateDeleter {
    void operator()(StreamingRepDefState* state) const;
  };

  memory::MemoryPool& pool_;

  std::unique_ptr<dwio::common::SeekableInputStream> inputStream_;
  std::unique_ptr<dwio::common::SeekableInputStream> repDefInputStream_;
  ParquetTypeWithIdPtr type_;
  const int32_t maxRepeat_;
  const int32_t maxDefine_;
  const bool isTopLevel_;

  const thrift::CompressionCodec::type codec_;
  const int64_t chunkSize_;
  const bool alwaysCompressed_{false};
  const char* FOLLY_NULLABLE bufferStart_{nullptr};
  const char* FOLLY_NULLABLE bufferEnd_{nullptr};
  BufferPtr tempNulls_;
  BufferPtr nullsInReadRange_;
  BufferPtr multiPageNulls_;
  // Decoder for single bit definition levels. the arrow decoders are used for
  // multibit levels pending fixing RleBpDecoder for the case.
  std::unique_ptr<RleBpDecoder> defineDecoder_;
  std::unique_ptr<::arrow::util::RleDecoder> repeatDecoder_;
  std::unique_ptr<::arrow::util::RleDecoder> wideDefineDecoder_;

  // True for a leaf column for which repdefs are loaded for the whole column
  // chunk. This is typically the leaftmost leaf of a list. Other leaves under
  // the list can read repdefs as they go since the list lengths are already
  // known.
  bool hasChunkRepDefs_{false};

  // index of current page in 'numLeavesInPage_' -1 means before first page.
  int32_t pageIndex_{-1};

  // Number of leaf values in each data page of column chunk.
  std::deque<int32_t> numLeavesInPage_;
  int32_t numLeavesInPageBase_{0};

  // First position in '*levels_' for the range of last decodeRepDefs().
  int32_t repDefBegin_{0};

  // First position in '*levels_' after the range covered in last
  // decodeRepDefs().
  int32_t repDefEnd_{0};

  // Definition levels for the column chunk.
  raw_vector<int16_t> definitionLevels_;

  // Repetition levels for the column chunk.
  raw_vector<int16_t> repetitionLevels_;

  // Number of valid bits in 'leafNulls_'
  int64_t leafNullsSize_{0};

  bool leafNullsAllValidPrefix_{true};

  // Number of leaf nulls read.
  int64_t numLeafNullsConsumed_{0};

  int64_t erasedLeafNullWords_{0};

  // Leaf nulls extracted from 'repetitionLevels_/definitionLevels_'
  raw_vector<uint64_t> leafNulls_;

  // Encoding of current page.
  thrift::Encoding::type encoding_;

  // Row number of first value in current page from start of ColumnChunk.
  int64_t rowOfPage_{0};

  // Number of rows in current page.
  int32_t numRowsInPage_{0};

  // Number of repdefs in page. Not the same as number of rows for a non-top
  // level column.
  int32_t numRepDefsInPage_{0};

  // Copy of data if data straddles buffer boundary.
  BufferPtr pageBuffer_;

  // decompressed data for the page. Rep-def-data in V1, data alone in V2.
  BufferPtr decompressedData_;

  // First byte of decompressed encoded data. Contains the encoded data as a
  // contiguous run of bytes.
  const char* FOLLY_NULLABLE pageData_{nullptr};

  // Dictionary contents.
  dwio::common::DictionaryValues dictionary_;
  thrift::Encoding::type dictionaryEncoding_;

  // Offset of current page's header from start of ColumnChunk.
  uint64_t pageStart_{0};

  // Offset of first byte after current page' header.
  uint64_t pageDataStart_{0};

  // Number of bytes starting at pageData_ for current encoded data.
  int32_t encodedDataSize_{0};

  // Below members Keep state between calls to readWithVisitor().

  // Original rows in Visitor.
  const vector_size_t* FOLLY_NULLABLE visitorRows_{nullptr};
  int32_t numVisitorRows_{0};

  // 'rowOfPage_' at the start of readWithVisitor().
  int64_t initialRowOfPage_{0};

  // Index in 'visitorRows_' for the first row that is beyond the
  // current page. Equals 'numVisitorRows_' if all are on current page.
  int32_t currentVisitorRow_{0};

  // Row relative to ColumnChunk for first unvisited row. 0 if nothing
  // visited.  The rows passed to readWithVisitor from rowsForPage()
  // are relative to this.
  int64_t firstUnvisited_{0};

  // Offset of 'visitorRows_[0]' relative too start of ColumnChunk.
  int64_t visitBase_{0};

  //  Temporary for rewriting rows to access in readWithVisitor when moving
  //  between pages. Initialized from the visitor.
  raw_vector<vector_size_t>* FOLLY_NULLABLE rowsCopy_{nullptr};

  // If 'rowsCopy_' is used, this is the difference between the rows in
  // 'rowsCopy_' and the row numbers in 'rows' given to readWithVisitor().
  int32_t rowNumberBias_{0};

  // Manages concatenating null flags read from multiple pages. If a
  // readWithVisitor is continued in one page, the visitor places the
  // nulls in the reader. If many pages are covered, some with and
  // some without nulls, we must make a a concatenated null flags to
  // return to the caller.
  dwio::common::BitConcatenation nullConcatenation_;

  // LevelInfo for reading nulls for the leaf column 'this' represents.
  arrow::LevelInfo leafInfo_;

  // Base values of dictionary when reading a string dictionary.
  VectorPtr dictionaryValues_;

  // Decoders. Only one will be set at a time.
  std::unique_ptr<dwio::common::DirectDecoder<true>> directDecoder_;
  std::unique_ptr<RleBpDataDecoder> dictionaryIdDecoder_;
  std::unique_ptr<StringDecoder> stringDecoder_;
  std::unique_ptr<BooleanDecoder> booleanDecoder_;
  std::unique_ptr<DeltaBpDecoder> deltaBpDecoder_;
  std::unique_ptr<DeltaByteArrayDecoder> deltaByteArrDecoder_;
  bool decoderSet_{false};
  // Add decoders for other encodings here.

  // decryptor
  void decryptPageData(int32_t& compressedLen);
  CryptoContext cryptoCtx_;
  std::string dataPageAad_;
  std::string dataPageHeaderAad_;
  BufferPtr decryptionBuffer_;
  int32_t pageOrdinal_;

  std::list<raw_vector<char>> preloadedRepDefs_;
  int32_t repDefMemoryLimit_{16L << 20};
  int64_t totalRefDefBytes_{0};
  int32_t decodeRepDefPageCount_{10};
  int32_t repDefStreamingWindowSize_{2 * 1024};
  std::unique_ptr<StreamingRepDefState, StreamingRepDefStateDeleter>
      streamingRepDef_;

  dwio::common::RuntimeStatistics* statis_{nullptr};
  // Tracks output count for the current physical page. -1 means there is no
  // active page being accounted.
  int32_t currentPageNumValues_{-1};

  friend struct PageReaderTestPeer;
};

FOLLY_ALWAYS_INLINE dwio::common::compression::CompressionOptions
getParquetDecompressionOptions(common::CompressionKind kind) {
  dwio::common::compression::CompressionOptions options;

  if (kind == common::CompressionKind_ZLIB ||
      kind == common::CompressionKind_GZIP) {
    options.format.zlib.windowBits =
        dwio::common::compression::Compressor::PARQUET_ZLIB_WINDOW_BITS;
  } else if (
      kind == common::CompressionKind_LZ4 ||
      kind == common::CompressionKind_LZO) {
    options.format.lz4_lzo.isHadoopFrameFormat = true;
  }
  return options;
}

template <typename Visitor>
void PageReader::readWithVisitor(Visitor& visitor) {
  constexpr bool hasFilter =
      !std::is_same_v<typename Visitor::FilterType, common::AlwaysTrue>;
  constexpr bool filterOnly =
      std::is_same_v<typename Visitor::Extract, dwio::common::DropValues>;
  constexpr bool hasHook = Visitor::kHasHook;
  static_assert(
      !(hasFilter && hasHook), "hasFilter and hasHook cannot both be true");
  bool mayProduceNulls = !filterOnly && visitor.allowNulls();
  auto rows = visitor.rows();
  auto numRows = visitor.numRows();
  auto& reader = visitor.reader();
  startVisit(folly::Range<const vector_size_t*>(rows, numRows));
  rowsCopy_ = &visitor.rowsCopy();
  folly::Range<const vector_size_t*> pageRows;
  int32_t numPageRowsRead = 0;
  const uint64_t* nulls = nullptr;
  bool isMultiPage = false;
  while (rowsForPage(reader, hasFilter, mayProduceNulls, pageRows, nulls)) {
    bool nullsFromFastPath = false;
    const int32_t numValuesBeforePage =
        numValuesRead<hasFilter, hasHook>(reader, numPageRowsRead);
    visitor.setNumValuesBias(numValuesBeforePage);
    visitor.setRows(pageRows);
    {
      NanosecondTimer timer(
          FOLLY_LIKELY(statis_ != nullptr) ? &statis_->decodeTimeNs : nullptr);
      callDecoder(nulls, nullsFromFastPath, visitor);
    }
    const auto numValuesFromPage =
        numValuesRead<hasFilter, hasHook>(reader, numPageRowsRead) -
        numValuesBeforePage;
    const auto processedPageValues =
        hasHook ? static_cast<int32_t>(pageRows.size()) : numValuesFromPage;
    if (currentPageNumValues_ >= 0) {
      currentPageNumValues_ += processedPageValues;
    }
    if (encoding_ == thrift::Encoding::DELTA_BINARY_PACKED &&
        deltaBpDecoder_->validValuesCount() == 0) {
      BOLT_DCHECK(
          deltaBpDecoder_->bufferStart() == pageData_ + encodedDataSize_,
          "Once all data in the delta binary packed decoder has been read, "
          "its buffer ptr should be moved to the end of the page.");
    }
    if (currentVisitorRow_ < numVisitorRows_ || isMultiPage) {
      if (mayProduceNulls) {
        if (!isMultiPage) {
          // Do not reuse nulls concatenation buffer if previous
          // results are hanging on to it.
          if (multiPageNulls_ && !multiPageNulls_->unique()) {
            multiPageNulls_ = nullptr;
          }
          nullConcatenation_.reset(multiPageNulls_);
        }
        if (!nulls) {
          nullConcatenation_.appendOnes(numValuesFromPage);
        } else if (reader.returnReaderNulls()) {
          // Nulls from decoding go directly to result.
          nullConcatenation_.append(
              reader.nullsInReadRange()->template as<uint64_t>(),
              0,
              numValuesFromPage);
        } else {
          // Add the nulls produced from the decoder to the result.
          auto firstNullIndex = nullsFromFastPath ? 0 : numValuesBeforePage;
          nullConcatenation_.append(
              reader.mutableNulls(0),
              firstNullIndex,
              firstNullIndex + numValuesFromPage);
        }
      }
      isMultiPage = true;
    }
    // The passing rows on non-first pages are relative to the start
    // of the page, adjust them to be relative to start of this
    // read. This can happen on the first processed page as well if
    // the first page of scan did not contain any of the rows to
    // visit.
    if (hasFilter && rowNumberBias_) {
      reader.offsetOutputRows(numValuesBeforePage, rowNumberBias_);
    }
    numPageRowsRead += pageRows.size();
    if (currentPageNumValues_ >= 0 &&
        firstUnvisited_ == rowOfPage_ + numRowsInPage_) {
      if (currentPageNumValues_ == 0 && FOLLY_LIKELY(statis_ != nullptr)) {
        ++statis_->filteredOutPages;
      }
      currentPageNumValues_ = -1;
    }
  }
  if (isMultiPage) {
    reader.setNulls(mayProduceNulls ? nullConcatenation_.buffer() : nullptr);
  }
}

} // namespace bytedance::bolt::parquet
