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

// Adapted from Apache Arrow.

#include "bolt/dwio/parquet/arrow/ColumnWriter.h"

#include <glog/logging.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/buffer_builder.h"
#include "arrow/compute/api.h"
#include "arrow/io/memory.h"
#include "arrow/memory_pool.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "arrow/type_traits.h"
#include "arrow/util/bit_stream_utils.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/endian.h"
#include "arrow/util/logging.h"
#include "arrow/util/rle_encoding.h"
#include "arrow/util/type_traits.h"

#include "bolt/dwio/parquet/arrow/ColumnPage.h"
#include "bolt/dwio/parquet/arrow/Encoding.h"
#include "bolt/dwio/parquet/arrow/EncodingInternal.h"
#include "bolt/dwio/parquet/arrow/Encryption.h"
#include "bolt/dwio/parquet/arrow/EncryptionInternal.h"
#include "bolt/dwio/parquet/arrow/FileEncryptorInternal.h"
#include "bolt/dwio/parquet/arrow/LevelConversion.h"
#include "bolt/dwio/parquet/arrow/Metadata.h"
#include "bolt/dwio/parquet/arrow/PageBufferArena.h"
#include "bolt/dwio/parquet/arrow/PageIndex.h"
#include "bolt/dwio/parquet/arrow/PathInternal.h"
#include "bolt/dwio/parquet/arrow/Platform.h"
#include "bolt/dwio/parquet/arrow/Properties.h"
#include "bolt/dwio/parquet/arrow/Schema.h"
#include "bolt/dwio/parquet/arrow/Statistics.h"
#include "bolt/dwio/parquet/arrow/ThriftInternal.h"
#include "bolt/dwio/parquet/arrow/Types.h"
#include "bolt/dwio/parquet/arrow/util/Compression.h"
#include "bolt/dwio/parquet/arrow/util/Crc32.h"
#include "bolt/dwio/parquet/arrow/util/VisitArrayInline.h"
#include "folly/ScopeGuard.h"

using arrow::Array;
using arrow::ArrayData;
using arrow::Datum;
using arrow::ResizableBuffer;
using arrow::Result;
using arrow::Status;
using arrow::bit_util::BitWriter;
using arrow::internal::checked_cast;
using arrow::internal::checked_pointer_cast;
using arrow::util::RleEncoder;

namespace bit_util = arrow::bit_util;
namespace bytedance::bolt::parquet::arrow {

using util::CodecOptions;

namespace {

constexpr int64_t kMaxPageHeaderSize = std::numeric_limits<int32_t>::max();
constexpr int64_t kDataPageValueCountFlushThreshold =
    std::numeric_limits<int32_t>::max() / 2;

int32_t checkPageHeaderSize(std::string_view size_name, int64_t size) {
  if (size < 0 || size > kMaxPageHeaderSize) {
    throw ParquetException(
        std::string(size_name),
        " page size cannot be represented in a Parquet PageHeader int32 "
        "field: ",
        size);
  }
  return static_cast<int32_t>(size);
}

int32_t checkPageHeaderCount(std::string_view count_name, int64_t count) {
  if (count < 0 || count > std::numeric_limits<int32_t>::max()) {
    throw ParquetException(
        std::string(count_name),
        " cannot be represented in a Parquet page header int32 field: ",
        count);
  }
  return static_cast<int32_t>(count);
}

int64_t bufferAllocatedBytes(const std::shared_ptr<Buffer>& buffer) {
  return buffer != nullptr ? buffer->capacity() : 0;
}

int64_t resizableBufferAllocatedBytes(
    const std::shared_ptr<ResizableBuffer>& buffer) {
  return buffer != nullptr ? buffer->capacity() : 0;
}

template <typename PagePtr>
int64_t pageBufferAllocatedBytes(const PagePtr& page) {
  if (page == nullptr) {
    return 0;
  }
  return bufferAllocatedBytes(page->buffer());
}

template <typename PagePtr>
int64_t pageBufferFallbackAllocatedBytes(
    const PagePtr& page,
    const std::shared_ptr<PageBufferArena>& page_buffer_arena) {
  if (page == nullptr) {
    return 0;
  }
  const auto& buffer = page->buffer();
  if (buffer == nullptr) {
    return 0;
  }
  if (page_buffer_arena != nullptr &&
      page_buffer_arena->Contains(buffer.get())) {
    return 0;
  }
  return bufferAllocatedBytes(buffer);
}

// Visitor that extracts the value buffer from a FlatArray at a given offset.
struct ValueBufferSlicer {
  template <typename T>
  ::arrow::enable_if_base_binary<typename T::TypeClass, Status> Visit(
      const T& array,
      std::shared_ptr<Buffer>* buffer) {
    auto data = array.data();
    *buffer = SliceBuffer(
        data->buffers[1],
        data->offset * sizeof(typename T::offset_type),
        data->length * sizeof(typename T::offset_type));
    return Status::OK();
  }

  template <typename T>
  ::arrow::enable_if_fixed_size_binary<typename T::TypeClass, Status> Visit(
      const T& array,
      std::shared_ptr<Buffer>* buffer) {
    auto data = array.data();
    *buffer = SliceBuffer(
        data->buffers[1],
        data->offset * array.byte_width(),
        data->length * array.byte_width());
    return Status::OK();
  }

  template <typename T>
  ::arrow::enable_if_t<
      ::arrow::has_c_type<typename T::TypeClass>::value &&
          !std::is_same<BooleanType, typename T::TypeClass>::value,
      Status>
  Visit(const T& array, std::shared_ptr<Buffer>* buffer) {
    auto data = array.data();
    *buffer = SliceBuffer(
        data->buffers[1],
        ::arrow::TypeTraits<typename T::TypeClass>::bytes_required(
            data->offset),
        ::arrow::TypeTraits<typename T::TypeClass>::bytes_required(
            data->length));
    return Status::OK();
  }

  Status Visit(
      const ::arrow::BooleanArray& array,
      std::shared_ptr<Buffer>* buffer) {
    auto data = array.data();
    if (bit_util::IsMultipleOf8(data->offset)) {
      *buffer = SliceBuffer(
          data->buffers[1],
          bit_util::BytesForBits(data->offset),
          bit_util::BytesForBits(data->length));
      return Status::OK();
    }
    PARQUET_ASSIGN_OR_THROW(
        *buffer,
        ::arrow::internal::CopyBitmap(
            pool_, data->buffers[1]->data(), data->offset, data->length));
    return Status::OK();
  }
#define NOT_IMPLEMENTED_VISIT(ArrowTypePrefix)            \
  Status Visit(                                           \
      const ::arrow::ArrowTypePrefix##Array& array,       \
      std::shared_ptr<Buffer>* buffer) {                  \
    return Status::NotImplemented(                        \
        "Slicing not implemented for " #ArrowTypePrefix); \
  }

  NOT_IMPLEMENTED_VISIT(Null);
  NOT_IMPLEMENTED_VISIT(Union);
  NOT_IMPLEMENTED_VISIT(List);
  NOT_IMPLEMENTED_VISIT(LargeList);
  NOT_IMPLEMENTED_VISIT(ListView);
  NOT_IMPLEMENTED_VISIT(LargeListView);
  NOT_IMPLEMENTED_VISIT(Struct);
  NOT_IMPLEMENTED_VISIT(FixedSizeList);
  NOT_IMPLEMENTED_VISIT(Dictionary);
  NOT_IMPLEMENTED_VISIT(RunEndEncoded);
  NOT_IMPLEMENTED_VISIT(Extension);
  NOT_IMPLEMENTED_VISIT(BinaryView);
  NOT_IMPLEMENTED_VISIT(StringView);

#undef NOT_IMPLEMENTED_VISIT

  MemoryPool* pool_;
};

LevelInfo ComputeLevelInfo(const ColumnDescriptor* descr) {
  LevelInfo level_info;
  level_info.def_level = descr->max_definition_level();
  level_info.rep_level = descr->max_repetition_level();

  int16_t min_spaced_def_level = descr->max_definition_level();
  const schema::Node* node = descr->schema_node().get();
  while (node != nullptr && !node->is_repeated()) {
    if (node->is_optional()) {
      min_spaced_def_level--;
    }
    node = node->parent();
  }
  level_info.repeated_ancestor_def_level = min_spaced_def_level;
  return level_info;
}

template <class T>
inline const T* AddIfNotNull(const T* base, int64_t offset) {
  if (base != nullptr) {
    return base + offset;
  }
  return nullptr;
}

} // namespace

BufferedColumnWriterResources::BufferedColumnWriterResources(
    MemoryPool* allocator,
    std::shared_ptr<PageBufferArena> page_buffer_arena)
    : allocator_(allocator), page_buffer_arena_(std::move(page_buffer_arena)) {}

const std::shared_ptr<PageBufferArena>&
BufferedColumnWriterResources::page_buffer_arena() const {
  return page_buffer_arena_;
}

void BufferedColumnWriterResources::ResetPageBufferArena() {
  if (page_buffer_arena_ != nullptr) {
    page_buffer_arena_->Reset();
  }
}

std::shared_ptr<ResizableBuffer>
BufferedColumnWriterResources::GetUncompressedDataBuffer() {
  if (uncompressed_data_ == nullptr) {
    uncompressed_data_ = std::static_pointer_cast<ResizableBuffer>(
        AllocateBuffer(allocator_, 0));
  }
  return uncompressed_data_;
}

std::shared_ptr<ResizableBuffer>
BufferedColumnWriterResources::GetCompressorTempBuffer() {
  if (compressor_temp_buffer_ == nullptr) {
    compressor_temp_buffer_ = std::static_pointer_cast<ResizableBuffer>(
        AllocateBuffer(allocator_, 0));
  }
  return compressor_temp_buffer_;
}

int64_t BufferedColumnWriterResources::shared_scratch_allocated_bytes() const {
  return resizableBufferAllocatedBytes(uncompressed_data_) +
      resizableBufferAllocatedBytes(compressor_temp_buffer_);
}

LevelEncoder::LevelEncoder() {}
LevelEncoder::~LevelEncoder() {}

void LevelEncoder::Init(
    Encoding::type encoding,
    int16_t max_level,
    int num_buffered_values,
    uint8_t* data,
    int data_size) {
  bit_width_ = bit_util::Log2(max_level + 1);
  encoding_ = encoding;
  switch (encoding) {
    case Encoding::RLE: {
      rle_encoder_ = std::make_unique<RleEncoder>(data, data_size, bit_width_);
      break;
    }
    case Encoding::BIT_PACKED: {
      int num_bytes = static_cast<int>(
          bit_util::BytesForBits(num_buffered_values * bit_width_));
      bit_packed_encoder_ = std::make_unique<BitWriter>(data, num_bytes);
      break;
    }
    default:
      throw ParquetException("Unknown encoding type for levels.");
  }
}

int LevelEncoder::MaxBufferSize(
    Encoding::type encoding,
    int16_t max_level,
    int num_buffered_values) {
  int bit_width = bit_util::Log2(max_level + 1);
  int num_bytes = 0;
  switch (encoding) {
    case Encoding::RLE: {
      // TODO: Due to the way we currently check if the buffer is full enough,
      // we need to have MinBufferSize as head room.
      num_bytes = RleEncoder::MaxBufferSize(bit_width, num_buffered_values) +
          RleEncoder::MinBufferSize(bit_width);
      break;
    }
    case Encoding::BIT_PACKED: {
      num_bytes = static_cast<int>(
          bit_util::BytesForBits(num_buffered_values * bit_width));
      break;
    }
    default:
      throw ParquetException("Unknown encoding type for levels.");
  }
  return num_bytes;
}

int LevelEncoder::Encode(int batch_size, const int16_t* levels) {
  int num_encoded = 0;
  if (!rle_encoder_ && !bit_packed_encoder_) {
    throw ParquetException("Level encoders are not initialized.");
  }

  if (encoding_ == Encoding::RLE) {
    for (int i = 0; i < batch_size; ++i) {
      if (!rle_encoder_->Put(*(levels + i))) {
        break;
      }
      ++num_encoded;
    }
    rle_encoder_->Flush();
    rle_length_ = rle_encoder_->len();
  } else {
    for (int i = 0; i < batch_size; ++i) {
      if (!bit_packed_encoder_->PutValue(*(levels + i), bit_width_)) {
        break;
      }
      ++num_encoded;
    }
    bit_packed_encoder_->Flush();
  }
  return num_encoded;
}

// ----------------------------------------------------------------------
// PageWriter implementation

// This subclass delimits pages appearing in a serialized stream, each preceded
// by a serialized Thrift format::PageHeader indicating the type of each page
// and the page metadata.
class SerializedPageWriter : public PageWriter {
 public:
  SerializedPageWriter(
      std::shared_ptr<ArrowOutputStream> sink,
      Compression::type codec,
      ColumnChunkMetaDataBuilder* metadata,
      int16_t row_group_ordinal,
      int16_t column_chunk_ordinal,
      bool use_page_checksum_verification,
      MemoryPool* pool = ::arrow::default_memory_pool(),
      std::shared_ptr<Encryptor> meta_encryptor = nullptr,
      std::shared_ptr<Encryptor> data_encryptor = nullptr,
      ColumnIndexBuilder* column_index_builder = nullptr,
      OffsetIndexBuilder* offset_index_builder = nullptr,
      const CodecOptions& codec_options = CodecOptions{},
      std::shared_ptr<WriterMetricsCollector> writerMetrics = nullptr)
      : sink_(std::move(sink)),
        metadata_(metadata),
        pool_(pool),
        num_values_(0),
        dictionary_page_offset_(0),
        data_page_offset_(sink_->Tell().ValueOr(0)),
        total_uncompressed_size_(0),
        total_compressed_size_(0),
        page_ordinal_(0),
        row_group_ordinal_(row_group_ordinal),
        column_ordinal_(column_chunk_ordinal),
        page_checksum_verification_(use_page_checksum_verification),
        meta_encryptor_(std::move(meta_encryptor)),
        data_encryptor_(std::move(data_encryptor)),
        encryption_buffer_(AllocateBuffer(pool, 0)),
        column_index_builder_(column_index_builder),
        offset_index_builder_(offset_index_builder),
        writerMetrics_(std::move(writerMetrics)) {
    if (data_encryptor_ != nullptr || meta_encryptor_ != nullptr) {
      InitEncryption();
    }
    compressor_ = GetCodec(codec, codec_options);
    thrift_serializer_ = std::make_unique<ThriftSerializer>();
  }

  int64_t WriteDictionaryPage(
      std::unique_ptr<DictionaryPage> pagePtr) override {
    const auto& page = *pagePtr;
    const int64_t uncompressed_size = page.buffer()->size();
    const int32_t uncompressed_page_size =
        checkPageHeaderSize("Uncompressed dictionary", uncompressed_size);
    std::shared_ptr<Buffer> compressed_data;
    if (has_compressor()) {
      auto buffer = std::static_pointer_cast<ResizableBuffer>(
          AllocateBuffer(pool_, uncompressed_size));
      Compress(*(page.buffer().get()), buffer.get());
      compressed_data = std::static_pointer_cast<Buffer>(buffer);
    } else {
      compressed_data = page.buffer();
    }

    format::DictionaryPageHeader dict_page_header;
    dict_page_header.__set_num_values(page.num_values());
    dict_page_header.__set_encoding(ToThrift(page.encoding()));
    dict_page_header.__set_is_sorted(page.is_sorted());

    const uint8_t* output_data_buffer = compressed_data->data();
    int64_t output_data_len = compressed_data->size();
    int32_t compressed_page_size =
        checkPageHeaderSize("Compressed dictionary", output_data_len);

    if (data_encryptor_.get()) {
      UpdateEncryption(encryption::kDictionaryPage);
      const int32_t encrypted_buffer_size = checkPageHeaderSize(
          "Encrypted dictionary",
          static_cast<int64_t>(data_encryptor_->CiphertextSizeDelta()) +
              compressed_page_size);
      PARQUET_THROW_NOT_OK(
          encryption_buffer_->Resize(encrypted_buffer_size, false));
      output_data_len = data_encryptor_->Encrypt(
          compressed_data->data(),
          compressed_page_size,
          encryption_buffer_->mutable_data());
      output_data_buffer = encryption_buffer_->data();
      compressed_page_size =
          checkPageHeaderSize("Encrypted dictionary", output_data_len);
    }

    format::PageHeader page_header;
    page_header.__set_type(format::PageType::DICTIONARY_PAGE);
    page_header.__set_uncompressed_page_size(uncompressed_page_size);
    page_header.__set_compressed_page_size(compressed_page_size);
    page_header.__set_dictionary_page_header(dict_page_header);
    if (page_checksum_verification_) {
      uint32_t crc32 =
          internal::crc32(/* prev */ 0, output_data_buffer, output_data_len);
      page_header.__set_crc(static_cast<int32_t>(crc32));
    }

    PARQUET_ASSIGN_OR_THROW(int64_t start_pos, sink_->Tell());
    if (dictionary_page_offset_ == 0) {
      dictionary_page_offset_ = start_pos;
    }

    if (meta_encryptor_) {
      UpdateEncryption(encryption::kDictionaryPageHeader);
    }
    const int64_t header_size = thrift_serializer_->Serialize(
        &page_header, sink_.get(), meta_encryptor_);

    PARQUET_THROW_NOT_OK(sink_->Write(output_data_buffer, output_data_len));

    total_uncompressed_size_ += uncompressed_size + header_size;
    total_compressed_size_ += output_data_len + header_size;
    ++dict_encoding_stats_[page.encoding()];
    return uncompressed_size + header_size;
  }

  int64_t Close(bool has_dictionary, bool fallback) override {
    if (meta_encryptor_ != nullptr) {
      UpdateEncryption(encryption::kColumnMetaData);
    }

    // Serialized page writer does not need to adjust page offsets.
    FinishPageIndexes(/*final_position=*/0);

    // index_page_offset = -1 since they are not supported
    metadata_->Finish(
        num_values_,
        dictionary_page_offset_,
        -1,
        data_page_offset_,
        total_compressed_size_,
        total_uncompressed_size_,
        has_dictionary,
        fallback,
        dict_encoding_stats_,
        data_encoding_stats_,
        meta_encryptor_);
    return total_uncompressed_size_;
  }

  /**
   * Compress a buffer.
   */
  void Compress(const Buffer& src_buffer, ResizableBuffer* dest_buffer)
      override {
    DCHECK(compressor_ != nullptr);

    // Compress the data
    const int64_t max_compressed_size = MaxCompressedLen(src_buffer);

    // Use Arrow::Buffer::shrink_to_fit = false
    // underlying buffer only keeps growing. Resize to a smaller size does not
    // reallocate.
    PARQUET_THROW_NOT_OK(dest_buffer->Resize(max_compressed_size, false));

    int64_t compressed_size;
    {
      WriterMetricTimer timer(
          writerMetrics_ ? &writerMetrics_->writeCompressionWallNanos : nullptr,
          true);
      PARQUET_ASSIGN_OR_THROW(
          compressed_size,
          compressor_->Compress(
              src_buffer.size(),
              src_buffer.data(),
              max_compressed_size,
              dest_buffer->mutable_data()));
    }
    PARQUET_THROW_NOT_OK(dest_buffer->Resize(compressed_size, false));
  }

  int64_t MaxCompressedLen(const Buffer& src_buffer) const override {
    DCHECK(compressor_ != nullptr);
    return compressor_->MaxCompressedLen(src_buffer.size(), src_buffer.data());
  }

  int64_t WriteDataPage(std::unique_ptr<DataPage> pagePtr) override {
    const DataPage& page = *pagePtr;
    const int64_t uncompressed_size = page.uncompressed_size();
    const int32_t uncompressed_page_size =
        checkPageHeaderSize("Uncompressed data", uncompressed_size);
    std::shared_ptr<Buffer> compressed_data = page.buffer();
    const uint8_t* output_data_buffer = compressed_data->data();
    int64_t output_data_len = compressed_data->size();
    int32_t compressed_page_size =
        checkPageHeaderSize("Compressed data", output_data_len);

    if (data_encryptor_.get()) {
      const int32_t encrypted_buffer_size = checkPageHeaderSize(
          "Encrypted data",
          static_cast<int64_t>(data_encryptor_->CiphertextSizeDelta()) +
              compressed_page_size);
      PARQUET_THROW_NOT_OK(
          encryption_buffer_->Resize(encrypted_buffer_size, false));
      UpdateEncryption(encryption::kDataPage);
      output_data_len = data_encryptor_->Encrypt(
          compressed_data->data(),
          compressed_page_size,
          encryption_buffer_->mutable_data());
      output_data_buffer = encryption_buffer_->data();
      compressed_page_size =
          checkPageHeaderSize("Encrypted data", output_data_len);
    }

    format::PageHeader page_header;
    page_header.__set_uncompressed_page_size(uncompressed_page_size);
    page_header.__set_compressed_page_size(compressed_page_size);

    if (page_checksum_verification_) {
      uint32_t crc32 =
          internal::crc32(/* prev */ 0, output_data_buffer, output_data_len);
      page_header.__set_crc(static_cast<int32_t>(crc32));
    }

    if (page.type() == PageType::DATA_PAGE) {
      const DataPageV1& v1_page = checked_cast<const DataPageV1&>(page);
      SetDataPageHeader(page_header, v1_page);
    } else if (page.type() == PageType::DATA_PAGE_V2) {
      const DataPageV2& v2_page = checked_cast<const DataPageV2&>(page);
      SetDataPageV2Header(page_header, v2_page);
    } else {
      throw ParquetException("Unexpected page type");
    }

    PARQUET_ASSIGN_OR_THROW(int64_t start_pos, sink_->Tell());
    if (page_ordinal_ == 0) {
      data_page_offset_ = start_pos;
    }

    if (meta_encryptor_) {
      UpdateEncryption(encryption::kDataPageHeader);
    }
    const int64_t header_size = thrift_serializer_->Serialize(
        &page_header, sink_.get(), meta_encryptor_);
    PARQUET_THROW_NOT_OK(sink_->Write(output_data_buffer, output_data_len));

    /// Collect page index
    if (column_index_builder_ != nullptr) {
      column_index_builder_->AddPage(page.statistics());
    }
    if (offset_index_builder_ != nullptr) {
      const int64_t compressed_size = output_data_len + header_size;
      if (compressed_size > std::numeric_limits<int32_t>::max()) {
        throw ParquetException("Compressed page size overflows to INT32_MAX.");
      }
      if (!page.first_row_index().has_value()) {
        throw ParquetException("First row index is not set in data page.");
      }
      // Both page writers serialize pages to the final sink, so start_pos is
      // already an absolute file offset.
      offset_index_builder_->AddPage(
          start_pos,
          static_cast<int32_t>(compressed_size),
          *page.first_row_index());
    }

    total_uncompressed_size_ += uncompressed_size + header_size;
    total_compressed_size_ += output_data_len + header_size;
    num_values_ += page.num_values();
    ++data_encoding_stats_[page.encoding()];
    ++page_ordinal_;
    return uncompressed_size + header_size;
  }

  void SetDataPageHeader(
      format::PageHeader& page_header,
      const DataPageV1& page) {
    format::DataPageHeader data_page_header;
    data_page_header.__set_num_values(page.num_values());
    data_page_header.__set_encoding(ToThrift(page.encoding()));
    data_page_header.__set_definition_level_encoding(
        ToThrift(page.definition_level_encoding()));
    data_page_header.__set_repetition_level_encoding(
        ToThrift(page.repetition_level_encoding()));

    // Write page statistics only when page index is not enabled.
    if (column_index_builder_ == nullptr) {
      data_page_header.__set_statistics(ToThrift(page.statistics()));
    }

    page_header.__set_type(format::PageType::DATA_PAGE);
    page_header.__set_data_page_header(data_page_header);
  }

  void SetDataPageV2Header(
      format::PageHeader& page_header,
      const DataPageV2& page) {
    format::DataPageHeaderV2 data_page_header;
    data_page_header.__set_num_values(page.num_values());
    data_page_header.__set_num_nulls(page.num_nulls());
    data_page_header.__set_num_rows(page.num_rows());
    data_page_header.__set_encoding(ToThrift(page.encoding()));

    data_page_header.__set_definition_levels_byte_length(
        page.definition_levels_byte_length());
    data_page_header.__set_repetition_levels_byte_length(
        page.repetition_levels_byte_length());

    data_page_header.__set_is_compressed(page.is_compressed());

    // Write page statistics only when page index is not enabled.
    if (column_index_builder_ == nullptr) {
      data_page_header.__set_statistics(ToThrift(page.statistics()));
    }

    page_header.__set_type(format::PageType::DATA_PAGE_V2);
    page_header.__set_data_page_header_v2(data_page_header);
  }

  /// \brief Finish page index builders and update the stream offset to adjust
  /// page offsets.
  void FinishPageIndexes(int64_t final_position) {
    if (column_index_builder_ != nullptr) {
      column_index_builder_->Finish();
    }
    if (offset_index_builder_ != nullptr) {
      offset_index_builder_->Finish(final_position);
    }
  }

  bool has_compressor() override {
    return (compressor_ != nullptr);
  }

  int64_t num_values() {
    return num_values_;
  }

  int64_t dictionary_page_offset() {
    return dictionary_page_offset_;
  }

  int64_t data_page_offset() {
    return data_page_offset_;
  }

  int64_t total_compressed_size() {
    return total_compressed_size_;
  }

  int64_t total_uncompressed_size() {
    return total_uncompressed_size_;
  }

  int64_t total_compressed_bytes_written() const override {
    return total_compressed_size_;
  }

  bool page_checksum_verification() {
    return page_checksum_verification_;
  }

 private:
  // To allow UpdateEncryption on Close
  friend class BufferedPageWriter;

  void InitEncryption() {
    // Prepare the AAD for quick update later.
    if (data_encryptor_ != nullptr) {
      data_page_aad_ = encryption::CreateModuleAad(
          data_encryptor_->file_aad(),
          encryption::kDataPage,
          row_group_ordinal_,
          column_ordinal_,
          kNonPageOrdinal);
    }
    if (meta_encryptor_ != nullptr) {
      data_page_header_aad_ = encryption::CreateModuleAad(
          meta_encryptor_->file_aad(),
          encryption::kDataPageHeader,
          row_group_ordinal_,
          column_ordinal_,
          kNonPageOrdinal);
    }
  }

  void UpdateEncryption(int8_t module_type) {
    switch (module_type) {
      case encryption::kColumnMetaData: {
        meta_encryptor_->UpdateAad(encryption::CreateModuleAad(
            meta_encryptor_->file_aad(),
            module_type,
            row_group_ordinal_,
            column_ordinal_,
            kNonPageOrdinal));
        break;
      }
      case encryption::kDataPage: {
        encryption::QuickUpdatePageAad(page_ordinal_, &data_page_aad_);
        data_encryptor_->UpdateAad(data_page_aad_);
        break;
      }
      case encryption::kDataPageHeader: {
        encryption::QuickUpdatePageAad(page_ordinal_, &data_page_header_aad_);
        meta_encryptor_->UpdateAad(data_page_header_aad_);
        break;
      }
      case encryption::kDictionaryPageHeader: {
        meta_encryptor_->UpdateAad(encryption::CreateModuleAad(
            meta_encryptor_->file_aad(),
            module_type,
            row_group_ordinal_,
            column_ordinal_,
            kNonPageOrdinal));
        break;
      }
      case encryption::kDictionaryPage: {
        data_encryptor_->UpdateAad(encryption::CreateModuleAad(
            data_encryptor_->file_aad(),
            module_type,
            row_group_ordinal_,
            column_ordinal_,
            kNonPageOrdinal));
        break;
      }
      default:
        throw ParquetException("Unknown module type in UpdateEncryption");
    }
  }

  std::shared_ptr<ArrowOutputStream> sink_;
  ColumnChunkMetaDataBuilder* metadata_;
  MemoryPool* pool_;
  int64_t num_values_;
  int64_t dictionary_page_offset_;
  int64_t data_page_offset_;
  // The uncompressed page size the page writer has already
  //  written.
  int64_t total_uncompressed_size_;
  // The compressed page size the page writer has already
  //  written.
  // If the column is UNCOMPRESSED, the size would be
  //  equal to `total_uncompressed_size_`.
  int64_t total_compressed_size_;
  int32_t page_ordinal_;
  int16_t row_group_ordinal_;
  int16_t column_ordinal_;
  bool page_checksum_verification_;

  std::unique_ptr<ThriftSerializer> thrift_serializer_;

  // Compression codec to use.
  std::unique_ptr<util::Codec> compressor_;

  std::string data_page_aad_;
  std::string data_page_header_aad_;

  std::shared_ptr<Encryptor> meta_encryptor_;
  std::shared_ptr<Encryptor> data_encryptor_;

  std::shared_ptr<ResizableBuffer> encryption_buffer_;

  std::map<Encoding::type, int32_t> dict_encoding_stats_;
  std::map<Encoding::type, int32_t> data_encoding_stats_;

  ColumnIndexBuilder* column_index_builder_;
  OffsetIndexBuilder* offset_index_builder_;
  const std::shared_ptr<WriterMetricsCollector> writerMetrics_;
};

// This implementation of the PageWriter writes to the final sink on Close .
class BufferedPageWriter : public PageWriter {
 public:
  BufferedPageWriter(
      std::shared_ptr<ArrowOutputStream> sink,
      Compression::type codec,
      ColumnChunkMetaDataBuilder* metadata,
      int16_t row_group_ordinal,
      int16_t current_column_ordinal,
      bool use_page_checksum_verification,
      MemoryPool* pool = ::arrow::default_memory_pool(),
      std::shared_ptr<PageBufferArena> page_buffer_arena = nullptr,
      std::shared_ptr<Encryptor> meta_encryptor = nullptr,
      std::shared_ptr<Encryptor> data_encryptor = nullptr,
      ColumnIndexBuilder* column_index_builder = nullptr,
      OffsetIndexBuilder* offset_index_builder = nullptr,
      const CodecOptions& codec_options = CodecOptions{},
      std::shared_ptr<WriterMetricsCollector> writerMetrics = nullptr)
      : final_sink_(std::move(sink)),
        metadata_(metadata),
        has_dictionary_pages_(false),
        page_buffer_arena_(std::move(page_buffer_arena)) {
    pager_ = std::make_unique<SerializedPageWriter>(
        final_sink_,
        codec,
        metadata,
        row_group_ordinal,
        current_column_ordinal,
        use_page_checksum_verification,
        pool,
        std::move(meta_encryptor),
        std::move(data_encryptor),
        column_index_builder,
        offset_index_builder,
        codec_options,
        std::move(writerMetrics));
  }

  int64_t WriteDictionaryPage(std::unique_ptr<DictionaryPage> page) override {
    ARROW_CHECK(!has_dictionary_pages_);
    has_dictionary_pages_ = true;
    int64_t uncompressedBytes = page->size() + sizeof(format::PageHeader);
    total_compressed_bytes_written_ += uncompressedBytes;
    dictionary_page_ = std::move(page);
    return uncompressedBytes;
  }

  int64_t Close(bool has_dictionary, bool fallback) override {
    int64_t uncompressedBytes = 0;
    if (has_dictionary_pages_) {
      uncompressedBytes +=
          pager_->WriteDictionaryPage(std::move(dictionary_page_));
    }
    for (auto& dataPage : data_pages_) {
      uncompressedBytes += pager_->WriteDataPage(std::move(dataPage));
    }
    // Before that, the value of `total_compressed_bytes_written_` was
    // inaccurate
    total_compressed_bytes_written_ = pager_->total_compressed_bytes_written();
    if (pager_->meta_encryptor_ != nullptr) {
      pager_->UpdateEncryption(encryption::kColumnMetaData);
    }
    // index_page_offset = -1 since they are not supported
    // dictionary page offset should be 0 iff there are no dictionary pages
    auto dictionary_page_offset =
        has_dictionary_pages_ ? pager_->dictionary_page_offset() : 0;
    metadata_->Finish(
        pager_->num_values(),
        dictionary_page_offset,
        -1,
        pager_->data_page_offset(),
        pager_->total_compressed_size(),
        pager_->total_uncompressed_size(),
        has_dictionary,
        fallback,
        pager_->dict_encoding_stats_,
        pager_->data_encoding_stats_,
        pager_->meta_encryptor_);

    // The pager writes directly to the final sink and records absolute offsets.
    pager_->FinishPageIndexes(/*final_position=*/0);
    return uncompressedBytes;
  }

  int64_t WriteDataPage(std::unique_ptr<DataPage> page) override {
    total_compressed_bytes_written_ +=
        page->buffer()->size() + sizeof(format::PageHeader);
    data_pages_.push_back(std::move(page));
    return data_pages_.back()->uncompressed_size() + sizeof(format::PageHeader);
  }

  int64_t buffered_data_page_allocated_bytes() const {
    int64_t total_buffered_data_page_allocated_bytes = 0;
    for (const auto& page : data_pages_) {
      total_buffered_data_page_allocated_bytes +=
          pageBufferAllocatedBytes(page);
    }
    return total_buffered_data_page_allocated_bytes;
  }

  int64_t buffered_data_page_fallback_allocated_bytes() const {
    int64_t total_buffered_data_page_fallback_allocated_bytes = 0;
    for (const auto& page : data_pages_) {
      total_buffered_data_page_fallback_allocated_bytes +=
          pageBufferFallbackAllocatedBytes(page, page_buffer_arena_);
    }
    return total_buffered_data_page_fallback_allocated_bytes;
  }

  int64_t buffered_data_page_count() const {
    return data_pages_.size();
  }

  int64_t buffered_dictionary_page_allocated_bytes() const {
    return pageBufferAllocatedBytes(dictionary_page_);
  }

  int64_t buffered_dictionary_page_fallback_allocated_bytes() const {
    return pageBufferFallbackAllocatedBytes(
        dictionary_page_, page_buffer_arena_);
  }

  int64_t buffered_dictionary_page_count() const {
    return dictionary_page_ != nullptr ? 1 : 0;
  }

  void Compress(const Buffer& src_buffer, ResizableBuffer* dest_buffer)
      override {
    pager_->Compress(src_buffer, dest_buffer);
  }

  int64_t MaxCompressedLen(const Buffer& src_buffer) const override {
    return pager_->MaxCompressedLen(src_buffer);
  }

  bool has_compressor() override {
    return pager_->has_compressor();
  }

  int64_t total_compressed_bytes_written() const override {
    return total_compressed_bytes_written_;
  }

 private:
  std::shared_ptr<ArrowOutputStream> final_sink_;
  ColumnChunkMetaDataBuilder* metadata_;
  std::unique_ptr<SerializedPageWriter> pager_;
  bool has_dictionary_pages_;
  std::shared_ptr<PageBufferArena> page_buffer_arena_;
  std::unique_ptr<DictionaryPage> dictionary_page_;
  std::vector<std::unique_ptr<DataPage>> data_pages_;
  int64_t total_compressed_bytes_written_{0};
};

std::unique_ptr<PageWriter> PageWriter::Open(
    std::shared_ptr<ArrowOutputStream> sink,
    Compression::type codec,
    ColumnChunkMetaDataBuilder* metadata,
    int16_t row_group_ordinal,
    int16_t column_chunk_ordinal,
    MemoryPool* pool,
    bool buffered_row_group,
    std::shared_ptr<Encryptor> meta_encryptor,
    std::shared_ptr<Encryptor> data_encryptor,
    bool page_write_checksum_enabled,
    ColumnIndexBuilder* column_index_builder,
    OffsetIndexBuilder* offset_index_builder,
    const CodecOptions& codec_options,
    std::shared_ptr<PageBufferArena> page_buffer_arena,
    std::shared_ptr<WriterMetricsCollector> writer_metrics) {
  if (buffered_row_group) {
    return std::unique_ptr<PageWriter>(new BufferedPageWriter(
        std::move(sink),
        codec,
        metadata,
        row_group_ordinal,
        column_chunk_ordinal,
        page_write_checksum_enabled,
        pool,
        std::move(page_buffer_arena),
        std::move(meta_encryptor),
        std::move(data_encryptor),
        column_index_builder,
        offset_index_builder,
        codec_options,
        std::move(writer_metrics)));
  } else {
    return std::unique_ptr<PageWriter>(new SerializedPageWriter(
        std::move(sink),
        codec,
        metadata,
        row_group_ordinal,
        column_chunk_ordinal,
        page_write_checksum_enabled,
        pool,
        std::move(meta_encryptor),
        std::move(data_encryptor),
        column_index_builder,
        offset_index_builder,
        codec_options,
        std::move(writer_metrics)));
  }
}

std::unique_ptr<PageWriter> PageWriter::Open(
    std::shared_ptr<ArrowOutputStream> sink,
    Compression::type codec,
    int compression_level,
    ColumnChunkMetaDataBuilder* metadata,
    int16_t row_group_ordinal,
    int16_t column_chunk_ordinal,
    MemoryPool* pool,
    bool buffered_row_group,
    std::shared_ptr<Encryptor> meta_encryptor,
    std::shared_ptr<Encryptor> data_encryptor,
    bool page_write_checksum_enabled,
    ColumnIndexBuilder* column_index_builder,
    OffsetIndexBuilder* offset_index_builder,
    std::shared_ptr<PageBufferArena> page_buffer_arena,
    std::shared_ptr<WriterMetricsCollector> writer_metrics) {
  return PageWriter::Open(
      sink,
      codec,
      metadata,
      row_group_ordinal,
      column_chunk_ordinal,
      pool,
      buffered_row_group,
      meta_encryptor,
      data_encryptor,
      page_write_checksum_enabled,
      column_index_builder,
      offset_index_builder,
      CodecOptions{compression_level},
      std::move(page_buffer_arena),
      std::move(writer_metrics));
}
// ----------------------------------------------------------------------
// ColumnWriter

const std::shared_ptr<WriterProperties>& default_writer_properties() {
  static std::shared_ptr<WriterProperties> default_writer_properties =
      WriterProperties::Builder().build();
  return default_writer_properties;
}

namespace {
struct LeafLevelRuns {
  LevelRunCursor definition;
  LevelRunCursor repetition;
  const int16_t* def_levels;
  const int16_t* rep_levels;
};

class ColumnWriterImpl {
 public:
  // Borrowed for a single WriteArrow call, including all of its page splits.
  LeafLevelRuns* level_runs = nullptr;

  ColumnWriterImpl(
      ColumnChunkMetaDataBuilder* metadata,
      std::unique_ptr<PageWriter> pager,
      const bool use_dictionary,
      Encoding::type encoding,
      const WriterProperties* properties,
      std::shared_ptr<BufferedColumnWriterResources> buffered_resources,
      int64_t byte_array_page_size_limit)
      : metadata_(metadata),
        descr_(metadata->descr()),
        level_info_(ComputeLevelInfo(metadata->descr())),
        pager_(std::move(pager)),
        has_dictionary_(use_dictionary),
        adaptive_dictionary_fallback_(
            use_dictionary &&
            properties->adaptive_dictionary_fallback_enabled() &&
            (descr_->physical_type() == Type::INT32 ||
             descr_->physical_type() == Type::INT64)),
        encoding_(encoding),
        properties_(properties),
        page_buffer_arena_(
            buffered_resources != nullptr
                ? buffered_resources->page_buffer_arena()
                : nullptr),
        allocator_(properties->memory_pool()),
        dictionary_pagesize_limit_(
            properties->dictionary_pagesize_limit(descr_->path())),
        data_pagesize_(properties->data_pagesize(descr_->path())),
        byte_array_page_size_limit_(std::clamp<int64_t>(
            byte_array_page_size_limit,
            0,
            kMaxPageHeaderSize)),
        num_buffered_values_(0),
        num_buffered_encoded_values_(0),
        num_buffered_nulls_(0),
        num_buffered_rows_(0),
        rows_written_(0),
        total_bytes_written_(0),
        total_compressed_bytes_(0),
        closed_(false),
        fallback_(false),
        definition_levels_encoder_(nullptr),
        repetition_levels_encoder_(nullptr) {
    definition_levels_rle_ = std::static_pointer_cast<ResizableBuffer>(
        AllocateBuffer(allocator_, 0));
    repetition_levels_rle_ = std::static_pointer_cast<ResizableBuffer>(
        AllocateBuffer(allocator_, 0));
    if (buffered_resources != nullptr) {
      uncompressed_data_ = buffered_resources->GetUncompressedDataBuffer();
      uses_shared_uncompressed_data_ = true;
    } else {
      uncompressed_data_ = std::static_pointer_cast<ResizableBuffer>(
          AllocateBuffer(allocator_, 0));
    }
    definition_levels_encoder_ =
        IncrementalLevelRleEncoder(definition_levels_rle_.get());
    repetition_levels_encoder_ =
        IncrementalLevelRleEncoder(repetition_levels_rle_.get());

    if (pager_->has_compressor()) {
      if (buffered_resources != nullptr) {
        compressor_temp_buffer_ = buffered_resources->GetCompressorTempBuffer();
        uses_shared_compressor_temp_buffer_ = true;
      } else {
        compressor_temp_buffer_ = std::static_pointer_cast<ResizableBuffer>(
            AllocateBuffer(allocator_, 0));
      }
    }
    InitSinks();
  }

  virtual ~ColumnWriterImpl() = default;

  int64_t Close();

 protected:
  virtual std::shared_ptr<Buffer> GetValuesBuffer(int64_t levels_size) = 0;

  // Serializes Dictionary Page if enabled
  virtual void WriteDictionaryPage() = 0;

  // Plain-encoded statistics of the current page
  virtual EncodedStatistics GetPageStatistics() = 0;

  // Plain-encoded statistics of the whole chunk
  virtual EncodedStatistics GetChunkStatistics() = 0;

  // Merges page statistics into chunk statistics, then resets the values
  virtual void ResetPageStatistics() = 0;

  virtual int64_t EncoderMemoryBytes() const = 0;

  virtual int64_t EncoderPeakMemoryBytes() const = 0;

  virtual int64_t EncoderEstimatedDataEncodedSize() const = 0;

  // Adds Data Pages to an in memory buffer in dictionary encoding mode
  // Serializes the Data Pages in other encoding modes
  void AddDataPage();

  void BuildDataPageV1(
      int64_t definition_levels_rle_size,
      int64_t repetition_levels_rle_size,
      int64_t uncompressed_size,
      const std::shared_ptr<Buffer>& values);

  void BuildDataPageV2(
      int64_t definition_levels_rle_size,
      int64_t repetition_levels_rle_size,
      int64_t uncompressed_size,
      const std::shared_ptr<Buffer>& values);

  // Serializes Data Pages
  void WriteDataPage(std::unique_ptr<DataPage> page) {
    total_bytes_written_ += pager_->WriteDataPage(std::move(page));
  }

  // Write multiple definition levels
  void WriteDefinitionLevels(int64_t num_levels, const int16_t* levels) {
    DCHECK(!closed_);
    if (level_runs && num_levels > 0) {
      level_runs->definition.Put(
          definition_levels_encoder_,
          levels,
          levels - level_runs->def_levels,
          num_levels);
    } else {
      definition_levels_encoder_.Put(levels, num_levels);
    }
  }

  // Write multiple repetition levels
  void WriteRepetitionLevels(int64_t num_levels, const int16_t* levels) {
    DCHECK(!closed_);
    if (level_runs && num_levels > 0) {
      level_runs->repetition.Put(
          repetition_levels_encoder_,
          levels,
          levels - level_runs->rep_levels,
          num_levels);
    } else {
      repetition_levels_encoder_.Put(levels, num_levels);
    }
  }

  // Serialize the buffered Data Pages
  void FlushBufferedDataPages();

  ColumnChunkMetaDataBuilder* metadata_;
  const ColumnDescriptor* descr_;
  // scratch buffer if validity bits need to be recalculated.
  std::shared_ptr<ResizableBuffer> bits_buffer_;
  const LevelInfo level_info_;

  std::unique_ptr<PageWriter> pager_;

  bool has_dictionary_;
  const bool adaptive_dictionary_fallback_;
  Encoding::type encoding_;
  const WriterProperties* properties_;
  std::shared_ptr<PageBufferArena> page_buffer_arena_;

  MemoryPool* allocator_;

  const int64_t dictionary_pagesize_limit_;

  const int64_t data_pagesize_;

  const int64_t byte_array_page_size_limit_;

  // The total number of values stored in the data page. This is the maximum of
  // the number of encoded definition levels or encoded values. For
  // non-repeated, required columns, this is equal to the number of encoded
  // values. For repeated or optional values, there may be fewer data values
  // than levels, and this tells you how many encoded levels there are in that
  // case.
  int64_t num_buffered_values_;

  // The total number of stored values in the data page. For repeated or
  // optional values, this number may be lower than num_buffered_values_.
  int64_t num_buffered_encoded_values_;

  // The total number of nulls stored in the data page.
  int64_t num_buffered_nulls_;

  // Total number of rows buffered in the data page.
  int64_t num_buffered_rows_;

  // Total number of rows written with this ColumnWriter
  int64_t rows_written_;

  // Records the total number of uncompressed bytes written by the serializer
  int64_t total_bytes_written_;

  // Records the current number of compressed bytes in a column
  // These bytes are unwritten to `pager_` yet
  int64_t total_compressed_bytes_;

  // Flag to check if the Writer has been closed
  bool closed_;

  // Flag to infer if dictionary encoding has fallen back to PLAIN
  bool fallback_;

  std::shared_ptr<ResizableBuffer> definition_levels_rle_;
  std::shared_ptr<ResizableBuffer> repetition_levels_rle_;
  IncrementalLevelRleEncoder definition_levels_encoder_;
  IncrementalLevelRleEncoder repetition_levels_encoder_;

  std::shared_ptr<ResizableBuffer> uncompressed_data_;
  std::shared_ptr<ResizableBuffer> compressor_temp_buffer_;
  bool uses_shared_uncompressed_data_{false};
  bool uses_shared_compressor_temp_buffer_{false};

  std::vector<std::unique_ptr<DataPage>> data_pages_;

 protected:
  std::shared_ptr<ResizableBuffer> AllocateArenaOrFallbackBuffer(
      int64_t size,
      int64_t capacity) {
    if (page_buffer_arena_ != nullptr) {
      auto buffer = page_buffer_arena_->TryAllocate(size, capacity);
      if (buffer != nullptr) {
        return buffer;
      }
    }
    return AllocateBuffer(allocator_, size);
  }

 private:
  std::shared_ptr<ResizableBuffer> AllocatePageBuffer(int64_t size) {
    return AllocateArenaOrFallbackBuffer(size, size);
  }

  std::shared_ptr<Buffer> CopyToPageBuffer(
      const std::shared_ptr<Buffer>& source_buffer) {
    auto page_buffer = AllocatePageBuffer(source_buffer->size());
    if (source_buffer->size() > 0) {
      memcpy(
          page_buffer->mutable_data(),
          source_buffer->data(),
          source_buffer->size());
    }
    return page_buffer;
  }

  // Choose the smallest practical page buffer for compressed output:
  // compress directly into the arena when it can hold MaxCompressedLen(),
  // otherwise compress into shared scratch and copy into an exact-sized page
  // buffer so fallback allocations track the real compressed size.
  std::shared_ptr<Buffer> CompressToPageBuffer(
      const Buffer& uncompressed_buffer) {
    const int64_t max_compressed_size =
        pager_->MaxCompressedLen(uncompressed_buffer);
    if (page_buffer_arena_ != nullptr &&
        page_buffer_arena_->available_bytes() >= max_compressed_size) {
      auto compressed_buffer =
          page_buffer_arena_->TryAllocate(/*size=*/0, max_compressed_size);
      DCHECK_NE(compressed_buffer, nullptr);
      pager_->Compress(uncompressed_buffer, compressed_buffer.get());
      PARQUET_THROW_NOT_OK(
          page_buffer_arena_->CommitLastAllocation(compressed_buffer));
      return compressed_buffer;
    }
    DCHECK(compressor_temp_buffer_ != nullptr);
    pager_->Compress(uncompressed_buffer, compressor_temp_buffer_.get());
    return CopyToPageBuffer(compressor_temp_buffer_);
  }

  void InitSinks() {
    const int prefix_size =
        properties_->data_page_version() == ParquetDataPageVersion::V1
        ? static_cast<int>(sizeof(int32_t))
        : 0;

    if (descr_->max_definition_level() > 0) {
      definition_levels_encoder_.Reset(
          descr_->max_definition_level(), prefix_size);
    } else {
      PARQUET_THROW_NOT_OK(
          definition_levels_rle_->Resize(0, /*shrink_to_fit=*/false));
    }

    if (descr_->max_repetition_level() > 0) {
      repetition_levels_encoder_.Reset(
          descr_->max_repetition_level(), prefix_size);
    } else {
      PARQUET_THROW_NOT_OK(
          repetition_levels_rle_->Resize(0, /*shrink_to_fit=*/false));
    }
  }

  // Concatenate the encoded levels and values into one buffer
  void ConcatenateBuffers(
      int64_t definition_levels_rle_size,
      int64_t repetition_levels_rle_size,
      const std::shared_ptr<Buffer>& values,
      uint8_t* combined) {
    memcpy(
        combined, repetition_levels_rle_->data(), repetition_levels_rle_size);
    combined += repetition_levels_rle_size;
    memcpy(
        combined, definition_levels_rle_->data(), definition_levels_rle_size);
    combined += definition_levels_rle_size;
    memcpy(combined, values->data(), values->size());
  }
};
} // namespace

Status arrow::WriteArrowLeaf(
    ColumnWriter& writer,
    const MultipathLevelBuilderResult& leaf,
    const ::arrow::Array& values,
    ArrowWriteContext* context) {
  auto write = [&] {
    return writer.WriteArrow(
        leaf.def_levels,
        leaf.rep_levels,
        leaf.def_rep_level_count,
        values,
        context,
        leaf.leaf_is_nullable);
  };
  if (!leaf.level_runs.definition.size && !leaf.level_runs.repetition.size) {
    return write();
  }
  auto* impl = dynamic_cast<ColumnWriterImpl*>(&writer);
  if (!impl) {
    return write();
  }
  LeafLevelRuns runs{
      .definition = LevelRunCursor(leaf.level_runs.definition),
      .repetition = LevelRunCursor(leaf.level_runs.repetition),
      .def_levels = leaf.def_levels,
      .rep_levels = leaf.rep_levels};
  auto* previous = std::exchange(impl->level_runs, &runs);
  auto restore = folly::makeGuard([&] { impl->level_runs = previous; });
  return write();
}

void ColumnWriterImpl::AddDataPage() {
  int64_t definition_levels_rle_size = 0;
  int64_t repetition_levels_rle_size = 0;

  bool is_v1_data_page =
      properties_->data_page_version() == ParquetDataPageVersion::V1;

  if (descr_->max_definition_level() > 0) {
    definition_levels_rle_size = definition_levels_encoder_.Flush();
  }

  if (descr_->max_repetition_level() > 0) {
    repetition_levels_rle_size = repetition_levels_encoder_.Flush();
  }

  const int64_t levels_size =
      definition_levels_rle_size + repetition_levels_rle_size;
  auto values = GetValuesBuffer(levels_size);
  const int64_t uncompressed_size = levels_size + values->size();

  if (is_v1_data_page) {
    BuildDataPageV1(
        definition_levels_rle_size,
        repetition_levels_rle_size,
        uncompressed_size,
        values);
  } else {
    BuildDataPageV2(
        definition_levels_rle_size,
        repetition_levels_rle_size,
        uncompressed_size,
        values);
  }

  // Re-initialize the sinks for next Page.
  InitSinks();
  num_buffered_values_ = 0;
  num_buffered_encoded_values_ = 0;
  num_buffered_rows_ = 0;
  num_buffered_nulls_ = 0;
}

void ColumnWriterImpl::BuildDataPageV1(
    int64_t definition_levels_rle_size,
    int64_t repetition_levels_rle_size,
    int64_t uncompressed_size,
    const std::shared_ptr<Buffer>& values) {
  EncodedStatistics page_stats = GetPageStatistics();
  page_stats.ApplyStatSizeLimits(
      properties_->max_statistics_size(descr_->path()));
  page_stats.set_is_signed(SortOrder::SIGNED == descr_->sort_order());
  ResetPageStatistics();

  std::shared_ptr<Buffer> compressed_data;
  if (pager_->has_compressor()) {
    // Use Arrow::Buffer::shrink_to_fit = false
    // underlying buffer only keeps growing. Resize to a smaller size does not
    // reallocate.
    PARQUET_THROW_NOT_OK(uncompressed_data_->Resize(uncompressed_size, false));
    ConcatenateBuffers(
        definition_levels_rle_size,
        repetition_levels_rle_size,
        values,
        uncompressed_data_->mutable_data());
    compressed_data = CompressToPageBuffer(*uncompressed_data_);
  } else {
    std::shared_ptr<ResizableBuffer> combined =
        AllocatePageBuffer(uncompressed_size);
    ConcatenateBuffers(
        definition_levels_rle_size,
        repetition_levels_rle_size,
        values,
        combined->mutable_data());
    compressed_data = std::move(combined);
  }

  const int32_t num_values =
      checkPageHeaderCount("DataPageV1 num_values", num_buffered_values_);
  int64_t first_row_index = rows_written_ - num_buffered_rows_;

  // Write the page to OutputStream eagerly if there is no dictionary or
  // if dictionary encoding has fallen back to PLAIN
  if (has_dictionary_ &&
      !fallback_) { // Save pages until end of dictionary encoding
    std::unique_ptr<DataPage> page_ptr = std::make_unique<DataPageV1>(
        compressed_data,
        num_values,
        encoding_,
        Encoding::RLE,
        Encoding::RLE,
        uncompressed_size,
        page_stats,
        first_row_index);
    total_compressed_bytes_ += page_ptr->size() + sizeof(format::PageHeader);

    data_pages_.push_back(std::move(page_ptr));
  } else { // Eagerly write pages
    auto page = std::make_unique<DataPageV1>(
        compressed_data,
        num_values,
        encoding_,
        Encoding::RLE,
        Encoding::RLE,
        uncompressed_size,
        page_stats,
        first_row_index);
    WriteDataPage(std::move(page));
  }
}

void ColumnWriterImpl::BuildDataPageV2(
    int64_t definition_levels_rle_size,
    int64_t repetition_levels_rle_size,
    int64_t uncompressed_size,
    const std::shared_ptr<Buffer>& values) {
  // Compress the values if needed. Repetition and definition levels are
  // uncompressed in V2.
  std::shared_ptr<Buffer> compressed_values;
  if (pager_->has_compressor()) {
    pager_->Compress(*values, compressor_temp_buffer_.get());
    compressed_values = compressor_temp_buffer_;
  } else {
    compressed_values = values;
  }

  // Concatenate uncompressed levels and the possibly compressed values
  int64_t combined_size = definition_levels_rle_size +
      repetition_levels_rle_size + compressed_values->size();
  std::shared_ptr<ResizableBuffer> combined = AllocatePageBuffer(combined_size);

  ConcatenateBuffers(
      definition_levels_rle_size,
      repetition_levels_rle_size,
      compressed_values,
      combined->mutable_data());

  EncodedStatistics page_stats = GetPageStatistics();
  page_stats.ApplyStatSizeLimits(
      properties_->max_statistics_size(descr_->path()));
  page_stats.set_is_signed(SortOrder::SIGNED == descr_->sort_order());
  ResetPageStatistics();

  const int32_t num_values =
      checkPageHeaderCount("DataPageV2 num_values", num_buffered_values_);
  const int32_t null_count =
      checkPageHeaderCount("DataPageV2 null_count", num_buffered_nulls_);
  const int32_t num_rows =
      checkPageHeaderCount("DataPageV2 num_rows", num_buffered_rows_);
  const int32_t def_levels_byte_length =
      checkPageHeaderSize("Definition levels", definition_levels_rle_size);
  const int32_t rep_levels_byte_length =
      checkPageHeaderSize("Repetition levels", repetition_levels_rle_size);
  int64_t first_row_index = rows_written_ - num_buffered_rows_;

  // page_stats.null_count is not set when page_statistics_ is nullptr. It is
  // only used here for safety check.
  DCHECK(!page_stats.has_null_count || page_stats.null_count == null_count);

  // Write the page to OutputStream eagerly if there is no dictionary or
  // if dictionary encoding has fallen back to PLAIN
  if (has_dictionary_ &&
      !fallback_) { // Save pages until end of dictionary encoding
    std::unique_ptr<DataPage> page_ptr = std::make_unique<DataPageV2>(
        combined,
        num_values,
        null_count,
        num_rows,
        encoding_,
        def_levels_byte_length,
        rep_levels_byte_length,
        uncompressed_size,
        pager_->has_compressor(),
        page_stats,
        first_row_index);
    total_compressed_bytes_ += page_ptr->size() + sizeof(format::PageHeader);
    data_pages_.push_back(std::move(page_ptr));
  } else {
    auto page = std::make_unique<DataPageV2>(
        combined,
        num_values,
        null_count,
        num_rows,
        encoding_,
        def_levels_byte_length,
        rep_levels_byte_length,
        uncompressed_size,
        pager_->has_compressor(),
        page_stats,
        first_row_index);
    WriteDataPage(std::move(page));
  }
}

int64_t ColumnWriterImpl::Close() {
  if (!closed_) {
    const auto& writerMetrics = properties_->writer_metrics();
    WriterEncodeMetricTimer timer(
        writerMetrics ? &writerMetrics->writeEncodeWallNanos : nullptr);
    closed_ = true;
    if (adaptive_dictionary_fallback_ && has_dictionary_ && !fallback_ &&
        data_pages_.empty() && num_buffered_values_ > 0) {
      AddDataPage();
    }
    if (has_dictionary_ && !fallback_) {
      WriteDictionaryPage();
    }

    FlushBufferedDataPages();

    EncodedStatistics chunk_statistics = GetChunkStatistics();
    chunk_statistics.ApplyStatSizeLimits(
        properties_->max_statistics_size(descr_->path()));
    chunk_statistics.set_is_signed(SortOrder::SIGNED == descr_->sort_order());

    // Write stats only if the column has at least one row written
    if (rows_written_ > 0 && chunk_statistics.is_set()) {
      metadata_->SetStatistics(chunk_statistics);
    }
    total_bytes_written_ = pager_->Close(has_dictionary_, fallback_);
  }

  return total_bytes_written_;
}

void ColumnWriterImpl::FlushBufferedDataPages() {
  // Write all outstanding data to a new page
  if (num_buffered_values_ > 0) {
    AddDataPage();
  }
  for (auto& page_ptr : data_pages_) {
    WriteDataPage(std::move(page_ptr));
  }
  data_pages_.clear();
  total_compressed_bytes_ = 0;
}

// ----------------------------------------------------------------------
// TypedColumnWriter

template <typename Action, typename GetBufferedRows>
inline void DoInBatchesNonRepeated(
    int64_t num_levels,
    int64_t batch_size,
    int64_t max_rows_per_page,
    Action&& action,
    GetBufferedRows&& current_page_buffered_rows) {
  int64_t offset = 0;
  while (offset < num_levels) {
    const int64_t page_buffered_rows = current_page_buffered_rows();
    DCHECK_LE(page_buffered_rows, max_rows_per_page);

    int64_t max_batch_size = std::min(batch_size, num_levels - offset);
    max_batch_size =
        std::min(max_batch_size, max_rows_per_page - page_buffered_rows);
    if (max_batch_size <= 0) {
      throw ParquetException(
          "Non-repeated column batching cannot make progress: batch size ",
          batch_size,
          ", buffered rows ",
          page_buffered_rows,
          ", maximum rows per page ",
          max_rows_per_page);
    }
    const int64_t end_offset = offset + max_batch_size;

    DCHECK_LE(offset, end_offset);
    DCHECK_LE(end_offset, num_levels);
    action(offset, end_offset - offset, /*check_page_limit=*/true);
    offset = end_offset;
  }
}

template <typename Action, typename GetBufferedRows>
inline void DoInBatchesRepeated(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    int64_t batch_size,
    int64_t max_rows_per_page,
    bool pages_change_on_record_boundaries,
    Action&& action,
    GetBufferedRows&& current_page_buffered_rows) {
  int64_t offset = 0;
  while (offset < num_levels) {
    const int64_t max_batch_size = std::min(batch_size, num_levels - offset);
    if (max_batch_size <= 0) {
      throw ParquetException(
          "Repeated column batching cannot make progress: batch size ",
          batch_size);
    }
    int64_t end_offset = num_levels;
    int64_t check_page_limit_end_offset = -1;
    int64_t page_buffered_rows = current_page_buffered_rows();
    DCHECK_LE(page_buffered_rows, max_rows_per_page);

    // Find a batch ending at a record boundary. A single repeated record may
    // exceed the row limit in values, but it must not be split across pages
    // when page indexes or DataPageV2 require record-aligned pages.
    for (int64_t i = offset; i < num_levels; ++i) {
      if (rep_levels[i] == 0) {
        check_page_limit_end_offset = i;
        if (i - offset >= max_batch_size ||
            page_buffered_rows >= max_rows_per_page) {
          end_offset = i;
          break;
        }
        ++page_buffered_rows;
      }
    }

    DCHECK_LE(offset, end_offset);
    DCHECK_LE(check_page_limit_end_offset, end_offset);

    if (check_page_limit_end_offset >= 0) {
      action(
          offset,
          check_page_limit_end_offset - offset,
          /*check_page_limit=*/true);
      offset = check_page_limit_end_offset;
    }
    if (end_offset > offset) {
      DCHECK_EQ(end_offset, num_levels);
      action(
          offset,
          end_offset - offset,
          /*check_page_limit=*/!pages_change_on_record_boundaries);
    }
    offset = end_offset;
  }
}

template <typename Action, typename GetBufferedRows>
inline void DoInBatches(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    int64_t batch_size,
    int64_t max_rows_per_page,
    bool pages_change_on_record_boundaries,
    Action&& action,
    GetBufferedRows&& current_page_buffered_rows) {
  if (rep_levels == nullptr) {
    DoInBatchesNonRepeated(
        num_levels,
        batch_size,
        max_rows_per_page,
        std::forward<Action>(action),
        std::forward<GetBufferedRows>(current_page_buffered_rows));
  } else {
    DoInBatchesRepeated(
        def_levels,
        rep_levels,
        num_levels,
        batch_size,
        max_rows_per_page,
        pages_change_on_record_boundaries,
        std::forward<Action>(action),
        std::forward<GetBufferedRows>(current_page_buffered_rows));
  }
}

bool DictionaryDirectWriteSupported(const ::arrow::Array& array) {
  DCHECK_EQ(array.type_id(), ::arrow::Type::DICTIONARY);
  const ::arrow::DictionaryType& dict_type =
      static_cast<const ::arrow::DictionaryType&>(*array.type());
  return ::arrow::is_base_binary_like(dict_type.value_type()->id());
}

Status ConvertDictionaryToDense(
    const ::arrow::Array& array,
    MemoryPool* pool,
    std::shared_ptr<::arrow::Array>* out) {
  const ::arrow::DictionaryType& dict_type =
      static_cast<const ::arrow::DictionaryType&>(*array.type());

  ::arrow::compute::ExecContext ctx(pool);
  ARROW_ASSIGN_OR_RAISE(
      Datum cast_output,
      ::arrow::compute::Cast(
          array.data(),
          dict_type.value_type(),
          ::arrow::compute::CastOptions(),
          &ctx));
  *out = cast_output.make_array();
  return Status::OK();
}

static inline bool IsDictionaryEncoding(Encoding::type encoding) {
  return encoding == Encoding::PLAIN_DICTIONARY;
}

template <typename DType>
class TypedColumnWriterImpl : public ColumnWriterImpl,
                              public TypedColumnWriter<DType> {
 public:
  using T = typename DType::c_type;

  TypedColumnWriterImpl(
      ColumnChunkMetaDataBuilder* metadata,
      std::unique_ptr<PageWriter> pager,
      const bool use_dictionary,
      Encoding::type encoding,
      const WriterProperties* properties,
      std::shared_ptr<BufferedColumnWriterResources> buffered_resources,
      int64_t byte_array_page_size_limit)
      : ColumnWriterImpl(
            metadata,
            std::move(pager),
            use_dictionary,
            encoding,
            properties,
            std::move(buffered_resources),
            byte_array_page_size_limit),
        encoder_pool_(std::make_unique<::arrow::ProxyMemoryPool>(
            properties->memory_pool())) {
    current_encoder_ = MakeEncoder(
        DType::type_num, encoding, use_dictionary, descr_, encoder_pool_.get());

    // We have to dynamic_cast as some compilers don't want to static_cast
    // through virtual inheritance.
    current_value_encoder_ =
        dynamic_cast<TypedEncoder<DType>*>(current_encoder_.get());

    // Will be null if not using dictionary, but that's ok
    current_dict_encoder_ =
        dynamic_cast<DictEncoder<DType>*>(current_encoder_.get());

    if (properties->statistics_enabled(descr_->path()) &&
        (SortOrder::UNKNOWN != descr_->sort_order())) {
      page_statistics_ = MakeStatistics<DType>(descr_, allocator_);
      chunk_statistics_ = MakeStatistics<DType>(descr_, allocator_);
    }
    pages_change_on_record_boundaries_ =
        properties->data_page_version() == ParquetDataPageVersion::V2 ||
        properties->page_index_enabled(descr_->path());
  }

  int64_t Close() override {
    return ColumnWriterImpl::Close();
  }

  int64_t WriteBatch(
      int64_t num_values,
      const int16_t* def_levels,
      const int16_t* rep_levels,
      const T* values) override {
    // We check for DataPage limits only after we have inserted the values. If a
    // user writes a large number of values, the DataPage size can be much above
    // the limit. The purpose of this chunking is to bound this. Even if a user
    // writes large number of values, the chunking will ensure the AddDataPage()
    // is called at a reasonable pagesize limit
    int64_t value_offset = 0;

    auto WriteChunk = [&](int64_t offset, int64_t batch_size, bool check_page) {
      int64_t values_to_write = WriteLevels(
          batch_size,
          AddIfNotNull(def_levels, offset),
          AddIfNotNull(rep_levels, offset));

      // PARQUET-780
      if (values_to_write > 0) {
        DCHECK_NE(nullptr, values);
      }
      const int64_t num_nulls = batch_size - values_to_write;
      WriteValues(
          AddIfNotNull(values, value_offset), values_to_write, num_nulls);
      CommitWriteAndCheckPageLimit(
          batch_size, values_to_write, num_nulls, check_page);
      value_offset += values_to_write;

      if (!adaptive_dictionary_fallback_) {
        CheckDictionarySizeLimit();
      }
    };
    DoInBatches(
        def_levels,
        rep_levels,
        num_values,
        properties_->write_batch_size(),
        properties_->max_rows_per_page(),
        pages_change_on_record_boundaries(),
        WriteChunk,
        [this]() { return num_buffered_rows_; });
    return value_offset;
  }

  void WriteBatchSpaced(
      int64_t num_values,
      const int16_t* def_levels,
      const int16_t* rep_levels,
      const uint8_t* valid_bits,
      int64_t valid_bits_offset,
      const T* values) override {
    // Like WriteBatch, but for spaced values
    int64_t value_offset = 0;
    auto WriteChunk = [&](int64_t offset, int64_t batch_size, bool check_page) {
      int64_t batch_num_values = 0;
      int64_t batch_num_spaced_values = 0;
      int64_t null_count;
      MaybeCalculateValidityBits(
          AddIfNotNull(def_levels, offset),
          batch_size,
          &batch_num_values,
          &batch_num_spaced_values,
          &null_count);

      WriteLevelsSpaced(
          batch_size,
          AddIfNotNull(def_levels, offset),
          AddIfNotNull(rep_levels, offset));
      if (bits_buffer_ != nullptr) {
        WriteValuesSpaced(
            AddIfNotNull(values, value_offset),
            batch_num_values,
            batch_num_spaced_values,
            bits_buffer_->data(),
            /*offset=*/0,
            /*num_levels=*/batch_size,
            null_count);
      } else {
        WriteValuesSpaced(
            AddIfNotNull(values, value_offset),
            batch_num_values,
            batch_num_spaced_values,
            valid_bits,
            valid_bits_offset + value_offset,
            /*num_levels=*/batch_size,
            null_count);
      }
      CommitWriteAndCheckPageLimit(
          batch_size, batch_num_spaced_values, null_count, check_page);
      value_offset += batch_num_spaced_values;

      if (!adaptive_dictionary_fallback_) {
        CheckDictionarySizeLimit();
      }
    };
    DoInBatches(
        def_levels,
        rep_levels,
        num_values,
        properties_->write_batch_size(),
        properties_->max_rows_per_page(),
        pages_change_on_record_boundaries(),
        WriteChunk,
        [this]() { return num_buffered_rows_; });
  }

  Status WriteArrow(
      const int16_t* def_levels,
      const int16_t* rep_levels,
      int64_t num_levels,
      const ::arrow::Array& leaf_array,
      ArrowWriteContext* ctx,
      bool leaf_field_nullable) override {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    // Leaf nulls are canonical when there is only a single null element after a
    // list and it is at the leaf.
    bool single_nullable_element =
        (level_info_.def_level ==
         level_info_.repeated_ancestor_def_level + 1) &&
        leaf_field_nullable;
    bool maybe_parent_nulls =
        level_info_.HasNullableValues() && !single_nullable_element;
    if (maybe_parent_nulls) {
      ARROW_ASSIGN_OR_RAISE(
          bits_buffer_,
          ::arrow::AllocateResizableBuffer(
              bit_util::BytesForBits(properties_->write_batch_size()),
              ctx->memory_pool));
      bits_buffer_->ZeroPadding();
    }

    if (leaf_array.type()->id() == ::arrow::Type::DICTIONARY) {
      return WriteArrowDictionary(
          def_levels,
          rep_levels,
          num_levels,
          leaf_array,
          ctx,
          maybe_parent_nulls);
    } else {
      return WriteArrowDense(
          def_levels,
          rep_levels,
          num_levels,
          leaf_array,
          ctx,
          maybe_parent_nulls);
    }
    END_PARQUET_CATCH_EXCEPTIONS
  }

  int64_t EstimatedBufferedValueBytes() const override {
    return current_encoder_->EstimatedDataEncodedSize();
  }

 protected:
  std::shared_ptr<Buffer> GetValuesBuffer(int64_t levels_size) override {
    if (!adaptive_dictionary_fallback_ || !current_dict_encoder_ ||
        !data_pages_.empty()) {
      return current_encoder_->FlushValues();
    }

    constexpr int64_t kValueWidth = sizeof(T);
    const int64_t plain_size =
        current_dict_encoder_->num_buffered_indices() * kValueWidth;
    // Like normal page buffering, allow up to one regular batch beyond the
    // target. A repeated record can contain more values than that batch.
    const int64_t batch_bytes =
        std::min(
            properties_->write_batch_size(), kMaxPageHeaderSize / kValueWidth) *
        kValueWidth;
    if (plain_size > kMaxPageHeaderSize - levels_size ||
        plain_size >
            std::min(data_pagesize_, kMaxPageHeaderSize) + batch_bytes) {
      return current_encoder_->FlushValues();
    }

    if (auto values = current_dict_encoder_->FlushIndicesIfSmaller(
            plain_size - current_dict_encoder_->dict_encoded_size())) {
      return values;
    }
    SwitchToPlainEncoding(/*replay_current_page=*/true);
    has_dictionary_ = false;
    return current_encoder_->FlushValues();
  }

  // Internal function to handle direct writing of ::arrow::DictionaryArray,
  // since the standard logic concerning dictionary size limits and fallback to
  // plain encoding is circumvented
  Status WriteArrowDictionary(
      const int16_t* def_levels,
      const int16_t* rep_levels,
      int64_t num_levels,
      const ::arrow::Array& array,
      ArrowWriteContext* context,
      bool maybe_parent_nulls);

  Status WriteArrowDense(
      const int16_t* def_levels,
      const int16_t* rep_levels,
      int64_t num_levels,
      const ::arrow::Array& array,
      ArrowWriteContext* context,
      bool maybe_parent_nulls);

  void WriteDictionaryPage() override {
    DCHECK(current_dict_encoder_);
    const auto dict_encoded_size = current_dict_encoder_->dict_encoded_size();
    std::shared_ptr<ResizableBuffer> buffer =
        AllocateArenaOrFallbackBuffer(dict_encoded_size, dict_encoded_size);
    current_dict_encoder_->WriteDict(buffer->mutable_data());

    auto page = std::make_unique<DictionaryPage>(
        buffer,
        current_dict_encoder_->num_entries(),
        properties_->dictionary_page_encoding());
    total_bytes_written_ += pager_->WriteDictionaryPage(std::move(page));
  }

  EncodedStatistics GetPageStatistics() override {
    EncodedStatistics result;
    if (page_statistics_)
      result = page_statistics_->Encode();
    return result;
  }

  EncodedStatistics GetChunkStatistics() override {
    EncodedStatistics result;
    if (chunk_statistics_)
      result = chunk_statistics_->Encode();
    return result;
  }

  void ResetPageStatistics() override {
    if (chunk_statistics_ != nullptr) {
      chunk_statistics_->Merge(*page_statistics_);
      page_statistics_->Reset();
    }
  }

  Type::type type() const override {
    return descr_->physical_type();
  }

  const ColumnDescriptor* descr() const override {
    return descr_;
  }

  int64_t rows_written() const override {
    return rows_written_;
  }

  int64_t total_compressed_bytes() const override {
    return total_compressed_bytes_;
  }

  int64_t total_bytes_written() const override {
    return total_bytes_written_;
  }

  int64_t total_compressed_bytes_written() const override {
    return pager_->total_compressed_bytes_written();
  }

  int64_t total_compressed_bytes_all() const override {
    // Note that EstimatedBufferedValueBytes is the size before compression, but
    // this has no effect
    auto total_bytes = total_compressed_bytes() +
        total_compressed_bytes_written() + EstimatedBufferedValueBytes();
    if (current_dict_encoder_) {
      total_bytes += current_dict_encoder_->dict_encoded_size();
    }
    return total_bytes;
  }

  WriterMemoryStats memory_stats() const override {
    WriterMemoryStats stats;
    stats.encoderCurrentBytes = EncoderMemoryBytes();
    stats.encoderEstimatedDataEncodedBytes = EncoderEstimatedDataEncodedSize();
    if (current_dict_encoder_) {
      stats.dictEncoderCurrentBytes = EncoderMemoryBytes();
      stats.dictEncoderEstimatedDataEncodedBytes =
          current_dict_encoder_->dict_encoded_size();
    }
    for (const auto& page : data_pages_) {
      stats.bufferedPageAllocatedBytes += pageBufferAllocatedBytes(page);
      stats.bufferedPageFallbackAllocatedBytes +=
          pageBufferFallbackAllocatedBytes(page, page_buffer_arena_);
    }
    const auto* buffered_pager =
        dynamic_cast<const BufferedPageWriter*>(pager_.get());
    if (buffered_pager != nullptr) {
      stats.bufferedPageWriterDataPageAllocatedBytes =
          buffered_pager->buffered_data_page_allocated_bytes();
      stats.bufferedPageWriterDataPageFallbackAllocatedBytes =
          buffered_pager->buffered_data_page_fallback_allocated_bytes();
      stats.bufferedPageWriterDataPageCount =
          buffered_pager->buffered_data_page_count();
      stats.bufferedPageWriterDictionaryPageAllocatedBytes =
          buffered_pager->buffered_dictionary_page_allocated_bytes();
      stats.bufferedPageWriterDictionaryPageFallbackAllocatedBytes =
          buffered_pager->buffered_dictionary_page_fallback_allocated_bytes();
      stats.bufferedPageWriterDictionaryPageCount =
          buffered_pager->buffered_dictionary_page_count();
      stats.bufferedPageAllocatedBytes +=
          stats.bufferedPageWriterDataPageAllocatedBytes +
          stats.bufferedPageWriterDictionaryPageAllocatedBytes;
      stats.bufferedPageFallbackAllocatedBytes +=
          stats.bufferedPageWriterDataPageFallbackAllocatedBytes +
          stats.bufferedPageWriterDictionaryPageFallbackAllocatedBytes;
    }
    stats.columnScratchAllocatedBytes =
        resizableBufferAllocatedBytes(bits_buffer_) +
        resizableBufferAllocatedBytes(definition_levels_rle_) +
        resizableBufferAllocatedBytes(repetition_levels_rle_) +
        (uses_shared_uncompressed_data_
             ? 0
             : resizableBufferAllocatedBytes(uncompressed_data_)) +
        (uses_shared_compressor_temp_buffer_
             ? 0
             : resizableBufferAllocatedBytes(compressor_temp_buffer_));
    return stats;
  }

  const WriterProperties* properties() override {
    return properties_;
  }

  int64_t EncoderMemoryBytes() const override {
    return encoder_pool_->bytes_allocated();
  }

  int64_t EncoderPeakMemoryBytes() const override {
    return encoder_pool_->max_memory();
  }

  int64_t EncoderEstimatedDataEncodedSize() const override {
    return current_encoder_->EstimatedDataEncodedSize();
  }

  bool pages_change_on_record_boundaries() const {
    return pages_change_on_record_boundaries_;
  }

 private:
  using ValueEncoderType = typename EncodingTraits<DType>::Encoder;
  using TypedStats = TypedStatistics<DType>;
  std::unique_ptr<::arrow::MemoryPool> encoder_pool_;
  std::unique_ptr<Encoder> current_encoder_;
  // Downcasted observers of current_encoder_.
  // The downcast is performed once as opposed to at every use since
  // dynamic_cast is so expensive, and static_cast is not available due
  // to virtual inheritance.
  ValueEncoderType* current_value_encoder_;
  DictEncoder<DType>* current_dict_encoder_;
  std::shared_ptr<TypedStats> page_statistics_;
  std::shared_ptr<TypedStats> chunk_statistics_;
  bool pages_change_on_record_boundaries_;

  // If writing a sequence of ::arrow::DictionaryArray to the writer, we keep
  // the dictionary passed to DictEncoder<T>::PutDictionary so we can check
  // subsequent array chunks to see either if materialization is required (in
  // which case we call back to the dense write path)
  std::shared_ptr<::arrow::Array> preserved_dictionary_;

  int64_t WriteLevels(
      int64_t num_values,
      const int16_t* def_levels,
      const int16_t* rep_levels) {
    CheckPageValueCountCanBeBuffered(num_values);
    int64_t values_to_write = 0;
    // If the field is required and non-repeated, there are no definition levels
    if (descr_->max_definition_level() > 0) {
      for (int64_t i = 0; i < num_values; ++i) {
        if (def_levels[i] == descr_->max_definition_level()) {
          ++values_to_write;
        }
      }

      WriteDefinitionLevels(num_values, def_levels);
    } else {
      // Required field, write all values
      values_to_write = num_values;
    }

    // Not present for non-repeated fields
    if (descr_->max_repetition_level() > 0) {
      // A row could include more than one value
      // Count the occasions where we start a new row
      for (int64_t i = 0; i < num_values; ++i) {
        if (rep_levels[i] == 0) {
          rows_written_++;
          num_buffered_rows_++;
        }
      }

      WriteRepetitionLevels(num_values, rep_levels);
    } else {
      // Each value is exactly one row
      rows_written_ += num_values;
      num_buffered_rows_ += num_values;
    }
    return values_to_write;
  }

  // This method will always update the three output parameters,
  // out_values_to_write, out_spaced_values_to_write and null_count.
  // Additionally it will update the validity bitmap if required (i.e. if at
  // least one level of nullable structs directly precede the leaf node).
  void MaybeCalculateValidityBits(
      const int16_t* def_levels,
      int64_t batch_size,
      int64_t* out_values_to_write,
      int64_t* out_spaced_values_to_write,
      int64_t* null_count) {
    if (bits_buffer_ == nullptr) {
      if (level_info_.def_level == 0) {
        // In this case def levels should be null and we only
        // need to output counts which will always be equal to
        // the batch size passed in (max def_level == 0 indicates
        // there cannot be repeated or null fields).
        DCHECK_EQ(def_levels, nullptr);
        *out_values_to_write = batch_size;
        *out_spaced_values_to_write = batch_size;
        *null_count = 0;
      } else {
        for (int x = 0; x < batch_size; x++) {
          *out_values_to_write +=
              def_levels[x] == level_info_.def_level ? 1 : 0;
          *out_spaced_values_to_write +=
              def_levels[x] >= level_info_.repeated_ancestor_def_level ? 1 : 0;
        }
        *null_count = batch_size - *out_values_to_write;
      }
      return;
    }
    // Shrink to fit possible causes another allocation, and would only be
    // necessary on the last batch.
    int64_t new_bitmap_size = bit_util::BytesForBits(batch_size);
    if (new_bitmap_size != bits_buffer_->size()) {
      PARQUET_THROW_NOT_OK(
          bits_buffer_->Resize(new_bitmap_size, /*shrink_to_fit=*/false));
      bits_buffer_->ZeroPadding();
    }
    ValidityBitmapInputOutput io;
    io.valid_bits = bits_buffer_->mutable_data();
    io.values_read_upper_bound = batch_size;
    DefLevelsToBitmap(def_levels, batch_size, level_info_, &io);
    *out_values_to_write = io.values_read - io.null_count;
    *out_spaced_values_to_write = io.values_read;
    *null_count = io.null_count;
  }

  Result<std::shared_ptr<Array>> MaybeReplaceValidity(
      std::shared_ptr<Array> array,
      int64_t new_null_count,
      ::arrow::MemoryPool* memory_pool) {
    if (bits_buffer_ == nullptr) {
      return array;
    }
    std::vector<std::shared_ptr<Buffer>> buffers = array->data()->buffers;
    if (buffers.empty()) {
      return array;
    }
    buffers[0] = bits_buffer_;
    // Should be a leaf array.
    DCHECK_GT(buffers.size(), 1);
    ValueBufferSlicer slicer{memory_pool};
    if (array->data()->offset > 0) {
      RETURN_NOT_OK(util::VisitArrayInline(*array, &slicer, &buffers[1]));
    }
    return ::arrow::MakeArray(std::make_shared<ArrayData>(
        array->type(), array->length(), std::move(buffers), new_null_count));
  }

  void WriteLevelsSpaced(
      int64_t num_levels,
      const int16_t* def_levels,
      const int16_t* rep_levels) {
    CheckPageValueCountCanBeBuffered(num_levels);
    // If the field is required and non-repeated, there are no definition levels
    if (descr_->max_definition_level() > 0) {
      WriteDefinitionLevels(num_levels, def_levels);
    }
    // Not present for non-repeated fields
    if (descr_->max_repetition_level() > 0) {
      // A row could include more than one value
      // Count the occasions where we start a new row
      for (int64_t i = 0; i < num_levels; ++i) {
        if (rep_levels[i] == 0) {
          rows_written_++;
          num_buffered_rows_++;
        }
      }
      WriteRepetitionLevels(num_levels, rep_levels);
    } else {
      // Each value is exactly one row
      rows_written_ += num_levels;
      num_buffered_rows_ += num_levels;
    }
  }

  void CommitWriteAndCheckPageLimit(
      int64_t num_levels,
      int64_t num_values,
      int64_t num_nulls,
      bool check_page_limit) {
    num_buffered_values_ += num_levels;
    num_buffered_encoded_values_ += num_values;
    num_buffered_nulls_ += num_nulls;

    if (num_buffered_values_ == 0 || !check_page_limit) {
      return;
    }
    const int64_t encoded_size = current_encoder_->EstimatedDataEncodedSize();
    const bool adaptive_dictionary =
        adaptive_dictionary_fallback_ && current_dict_encoder_;
    bool dictionary_limit_reached = false;
    bool check_first_page = false;
    if (adaptive_dictionary) {
      const int64_t dictionary_size =
          current_dict_encoder_->dict_encoded_size();
      dictionary_limit_reached =
          dictionary_size >=
          std::clamp<int64_t>(
              dictionary_pagesize_limit_, 0, kMaxPageHeaderSize);
      if (data_pages_.empty()) {
        const int64_t plain_size =
            current_dict_encoder_->num_buffered_indices() *
            static_cast<int64_t>(sizeof(T));
        check_first_page = plain_size >= data_pagesize_ &&
            dictionary_size + encoded_size >= plain_size;
      }
    }
    if (dictionary_limit_reached || check_first_page ||
        encoded_size >= data_pagesize_ ||
        num_buffered_rows_ >= properties_->max_rows_per_page() ||
        num_buffered_values_ >= kDataPageValueCountFlushThreshold) {
      AddDataPage();
    }
    if (dictionary_limit_reached) {
      FallbackToPlainEncoding();
    }
  }

  void CheckPageValueCountCanBeBuffered(int64_t num_levels) const {
    if (num_levels < 0 ||
        num_levels > kMaxPageHeaderSize - num_buffered_values_) {
      throw ParquetException(
          "DataPage num_values cannot be represented in a Parquet page "
          "header int32 field: buffered ",
          num_buffered_values_,
          ", incoming ",
          num_levels);
    }
  }

  void FallbackToPlainEncoding() {
    if (IsDictionaryEncoding(current_encoder_->encoding())) {
      WriteDictionaryPage();
      // Serialize the buffered Dictionary Indices
      FlushBufferedDataPages();
      SwitchToPlainEncoding(/*replay_current_page=*/false);
    }
  }

  void SwitchToPlainEncoding(bool replay_current_page) {
    auto encoder = MakeEncoder(
        DType::type_num, Encoding::PLAIN, false, descr_, encoder_pool_.get());
    auto* value_encoder = dynamic_cast<ValueEncoderType*>(encoder.get());
    if (replay_current_page) {
      current_dict_encoder_->ReplayValues(*value_encoder);
    }
    current_encoder_ = std::move(encoder);
    current_value_encoder_ = value_encoder;
    current_dict_encoder_ = nullptr;
    encoding_ = Encoding::PLAIN;
    fallback_ = true;
  }

  // Checks if the Dictionary Page size limit is reached
  // If the limit is reached, the Dictionary and Data Pages are serialized
  // The encoding is switched to PLAIN
  //
  // Only one Dictionary Page is written.
  // Fallback to PLAIN if dictionary page limit is reached.
  void CheckDictionarySizeLimit() {
    if (!has_dictionary_ || fallback_) {
      // Either not using dictionary encoding, or we have already fallen back
      // to PLAIN encoding because the size threshold was reached
      return;
    }

    const int64_t dictionary_page_byte_limit = std::clamp<int64_t>(
        dictionary_pagesize_limit_, 0, byte_array_page_size_limit_);
    if (current_dict_encoder_->dict_encoded_size() >=
        dictionary_page_byte_limit) {
      FallbackToPlainEncoding();
    }
  }

  void WriteValues(const T* values, int64_t num_values, int64_t num_nulls) {
    current_value_encoder_->Put(values, static_cast<int>(num_values));
    if (page_statistics_ != nullptr) {
      page_statistics_->Update(values, num_values, num_nulls);
    }
  }

  /// \brief Write values with spaces and update page statistics accordingly.
  ///
  /// \param values input buffer of values to write, including spaces.
  /// \param num_values number of non-null values in the values buffer.
  /// \param num_spaced_values length of values buffer, including spaces and
  /// does not
  ///   count some nulls from ancestor (e.g. empty lists).
  /// \param valid_bits validity bitmap of values buffer, which does not include
  /// some
  ///   nulls from ancestor (e.g. empty lists).
  /// \param valid_bits_offset offset to valid_bits bitmap.
  /// \param num_levels number of levels to write, including nulls from values
  /// buffer
  ///   and nulls from ancestor (e.g. empty lists).
  /// \param num_nulls number of nulls in the values buffer as well as nulls
  /// from the
  ///   ancestor (e.g. empty lists).
  void WriteValuesSpaced(
      const T* values,
      int64_t num_values,
      int64_t num_spaced_values,
      const uint8_t* valid_bits,
      int64_t valid_bits_offset,
      int64_t num_levels,
      int64_t num_nulls) {
    if (num_values != num_spaced_values) {
      current_value_encoder_->PutSpaced(
          values,
          static_cast<int>(num_spaced_values),
          valid_bits,
          valid_bits_offset);
    } else {
      current_value_encoder_->Put(values, static_cast<int>(num_values));
    }
    if (page_statistics_ != nullptr) {
      page_statistics_->UpdateSpaced(
          values,
          valid_bits,
          valid_bits_offset,
          num_spaced_values,
          num_values,
          num_nulls);
    }
  }
};

template <typename DType>
Status TypedColumnWriterImpl<DType>::WriteArrowDictionary(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  // If this is the first time writing a DictionaryArray, then there's
  // a few possible paths to take:
  //
  // - If dictionary encoding is not enabled, convert to densely
  //   encoded and call WriteArrow
  // - Dictionary encoding enabled
  //   - If this is the first time this is called, then we call
  //     PutDictionary into the encoder and then PutIndices on each
  //     chunk. We store the dictionary that was written in
  //     preserved_dictionary_ so that subsequent calls to this method
  //     can make sure the dictionary has not changed
  //   - On subsequent calls, we have to check whether the dictionary
  //     has changed. If it has, then we trigger the varying
  //     dictionary path and materialize each chunk and then call
  //     WriteArrow with that
  auto WriteDense = [&] {
    std::shared_ptr<::arrow::Array> dense_array;
    RETURN_NOT_OK(ConvertDictionaryToDense(
        array, properties_->memory_pool(), &dense_array));
    return WriteArrowDense(
        def_levels,
        rep_levels,
        num_levels,
        *dense_array,
        ctx,
        maybe_parent_nulls);
  };

  if (!IsDictionaryEncoding(current_encoder_->encoding()) ||
      !DictionaryDirectWriteSupported(array)) {
    // No longer dictionary-encoding for whatever reason, maybe we never were
    // or we decided to stop. Note that WriteArrow can be invoked multiple
    // times with both dense and dictionary-encoded versions of the same data
    // without a problem. Any dense data will be hashed to indices until the
    // dictionary page limit is reached, at which everything (dictionary and
    // dense) will fall back to plain encoding
    return WriteDense();
  }

  auto dict_encoder = dynamic_cast<DictEncoder<DType>*>(current_encoder_.get());
  const auto& data = checked_cast<const ::arrow::DictionaryArray&>(array);
  std::shared_ptr<::arrow::Array> dictionary = data.dictionary();
  std::shared_ptr<::arrow::Array> indices = data.indices();

  auto update_stats = [&](int64_t num_chunk_levels,
                          const std::shared_ptr<Array>& chunk_indices) {
    // TODO(PARQUET-2068) This approach may make two copies.  First, a copy of
    // the indices array to a (hopefully smaller) referenced indices array.
    // Second, a copy of the values array to a (probably not smaller) referenced
    // values array.
    //
    // Once the MinMax kernel supports all data types we should use that kernel
    // instead as it does not make any copies.
    ::arrow::compute::ExecContext exec_ctx(ctx->memory_pool);
    exec_ctx.set_use_threads(false);

    std::shared_ptr<::arrow::Array> referenced_dictionary;
    PARQUET_ASSIGN_OR_THROW(
        ::arrow::Datum referenced_indices,
        ::arrow::compute::Unique(*chunk_indices, &exec_ctx));

    // On first run, we might be able to reuse the existing dictionary
    if (referenced_indices.length() == dictionary->length()) {
      referenced_dictionary = dictionary;
    } else {
      PARQUET_ASSIGN_OR_THROW(
          ::arrow::Datum referenced_dictionary_datum,
          ::arrow::compute::Take(
              dictionary,
              referenced_indices,
              ::arrow::compute::TakeOptions(/*boundscheck=*/false),
              &exec_ctx));
      referenced_dictionary = referenced_dictionary_datum.make_array();
    }

    int64_t non_null_count =
        chunk_indices->length() - chunk_indices->null_count();
    page_statistics_->IncrementNullCount(num_chunk_levels - non_null_count);
    page_statistics_->IncrementNumValues(non_null_count);
    page_statistics_->Update(*referenced_dictionary, /*update_counts=*/false);
  };

  int64_t value_offset = 0;
  auto WriteIndicesChunk = [&](int64_t offset,
                               int64_t batch_size,
                               bool check_page) {
    int64_t batch_num_values = 0;
    int64_t batch_num_spaced_values = 0;
    int64_t null_count = ::arrow::kUnknownNullCount;
    // Bits is not null for nullable values.  At this point in the code we
    // can't determine if the leaf array has the same null values as any
    // parents it might have had so we need to recompute it from def levels.
    MaybeCalculateValidityBits(
        AddIfNotNull(def_levels, offset),
        batch_size,
        &batch_num_values,
        &batch_num_spaced_values,
        &null_count);
    WriteLevelsSpaced(
        batch_size,
        AddIfNotNull(def_levels, offset),
        AddIfNotNull(rep_levels, offset));
    std::shared_ptr<Array> writeable_indices =
        indices->Slice(value_offset, batch_num_spaced_values);
    if (page_statistics_) {
      update_stats(/*num_chunk_levels=*/batch_size, writeable_indices);
    }
    PARQUET_ASSIGN_OR_THROW(
        writeable_indices,
        MaybeReplaceValidity(writeable_indices, null_count, ctx->memory_pool));
    dict_encoder->PutIndices(*writeable_indices);
    CommitWriteAndCheckPageLimit(
        batch_size, batch_num_values, null_count, check_page);
    value_offset += batch_num_spaced_values;
  };

  // Handle seeing dictionary for the first time
  if (!preserved_dictionary_) {
    // It's a new dictionary. Call PutDictionary and keep track of it
    PARQUET_CATCH_NOT_OK(dict_encoder->PutDictionary(*dictionary));

    // If there were duplicate value in the dictionary, the encoder's memo table
    // will be out of sync with the indices in the Arrow array.
    // The easiest solution for this uncommon case is to fallback to plain
    // encoding.
    if (dict_encoder->num_entries() != dictionary->length()) {
      PARQUET_CATCH_NOT_OK(FallbackToPlainEncoding());
      return WriteDense();
    }

    preserved_dictionary_ = dictionary;
  } else if (!dictionary->Equals(*preserved_dictionary_)) {
    // Dictionary has changed
    PARQUET_CATCH_NOT_OK(FallbackToPlainEncoding());
    return WriteDense();
  }

  PARQUET_CATCH_NOT_OK(DoInBatches(
      def_levels,
      rep_levels,
      num_levels,
      properties_->write_batch_size(),
      properties_->max_rows_per_page(),
      pages_change_on_record_boundaries(),
      WriteIndicesChunk,
      [this]() { return num_buffered_rows_; }));
  return Status::OK();
}

// ----------------------------------------------------------------------
// Direct Arrow write path

template <typename ParquetType, typename ArrowType, typename Enable = void>
struct SerializeFunctor {
  using ArrowCType = typename ArrowType::c_type;
  using ArrayType = typename ::arrow::TypeTraits<ArrowType>::ArrayType;
  using ParquetCType = typename ParquetType::c_type;
  Status
  Serialize(const ArrayType& array, ArrowWriteContext*, ParquetCType* out) {
    const ArrowCType* input = array.raw_values();
    if (array.null_count() > 0) {
      for (int i = 0; i < array.length(); i++) {
        out[i] = static_cast<ParquetCType>(input[i]);
      }
    } else {
      std::copy(input, input + array.length(), out);
    }
    return Status::OK();
  }
};

template <typename ParquetType, typename ArrowType>
Status WriteArrowSerialize(
    const ::arrow::Array& array,
    int64_t num_levels,
    const int16_t* def_levels,
    const int16_t* rep_levels,
    ArrowWriteContext* ctx,
    TypedColumnWriter<ParquetType>* writer,
    bool maybe_parent_nulls) {
  using ParquetCType = typename ParquetType::c_type;
  using ArrayType = typename ::arrow::TypeTraits<ArrowType>::ArrayType;

  ParquetCType* buffer = nullptr;
  PARQUET_THROW_NOT_OK(
      ctx->GetScratchData<ParquetCType>(array.length(), &buffer));

  SerializeFunctor<ParquetType, ArrowType> functor;
  RETURN_NOT_OK(
      functor.Serialize(checked_cast<const ArrayType&>(array), ctx, buffer));
  bool no_nulls = writer->descr()->schema_node()->is_required() ||
      (array.null_count() == 0);
  if (!maybe_parent_nulls && no_nulls) {
    PARQUET_CATCH_NOT_OK(
        writer->WriteBatch(num_levels, def_levels, rep_levels, buffer));
  } else {
    PARQUET_CATCH_NOT_OK(writer->WriteBatchSpaced(
        num_levels,
        def_levels,
        rep_levels,
        array.null_bitmap_data(),
        array.offset(),
        buffer));
  }
  return Status::OK();
}

template <typename ParquetType>
Status WriteArrowZeroCopy(
    const ::arrow::Array& array,
    int64_t num_levels,
    const int16_t* def_levels,
    const int16_t* rep_levels,
    ArrowWriteContext* ctx,
    TypedColumnWriter<ParquetType>* writer,
    bool maybe_parent_nulls) {
  using T = typename ParquetType::c_type;
  const auto& data = static_cast<const ::arrow::PrimitiveArray&>(array);
  const T* values = nullptr;
  // The values buffer may be null if the array is empty (ARROW-2744)
  if (data.values() != nullptr) {
    values = reinterpret_cast<const T*>(data.values()->data()) + data.offset();
  } else {
    DCHECK_EQ(data.length(), 0);
  }
  bool no_nulls = writer->descr()->schema_node()->is_required() ||
      (array.null_count() == 0);

  if (!maybe_parent_nulls && no_nulls) {
    PARQUET_CATCH_NOT_OK(
        writer->WriteBatch(num_levels, def_levels, rep_levels, values));
  } else {
    PARQUET_CATCH_NOT_OK(writer->WriteBatchSpaced(
        num_levels,
        def_levels,
        rep_levels,
        data.null_bitmap_data(),
        data.offset(),
        values));
  }
  return Status::OK();
}

#define WRITE_SERIALIZE_CASE(ArrowEnum, ArrowType, ParquetType)  \
  case ::arrow::Type::ArrowEnum:                                 \
    return WriteArrowSerialize<ParquetType, ::arrow::ArrowType>( \
        array,                                                   \
        num_levels,                                              \
        def_levels,                                              \
        rep_levels,                                              \
        ctx,                                                     \
        this,                                                    \
        maybe_parent_nulls);

#define WRITE_ZERO_COPY_CASE(ArrowEnum, ArrowType, ParquetType) \
  case ::arrow::Type::ArrowEnum:                                \
    return WriteArrowZeroCopy<ParquetType>(                     \
        array,                                                  \
        num_levels,                                             \
        def_levels,                                             \
        rep_levels,                                             \
        ctx,                                                    \
        this,                                                   \
        maybe_parent_nulls);

#define ARROW_UNSUPPORTED()                                          \
  std::stringstream ss;                                              \
  ss << "Arrow type " << array.type()->ToString()                    \
     << " cannot be written to Parquet type " << descr_->ToString(); \
  return Status::Invalid(ss.str());

// ----------------------------------------------------------------------
// Write Arrow to BooleanType

template <>
struct SerializeFunctor<BooleanType, ::arrow::BooleanType> {
  Status
  Serialize(const ::arrow::BooleanArray& data, ArrowWriteContext*, bool* out) {
    for (int i = 0; i < data.length(); i++) {
      *out++ = data.Value(i);
    }
    return Status::OK();
  }
};

template <>
Status TypedColumnWriterImpl<BooleanType>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  if (array.type_id() != ::arrow::Type::BOOL) {
    ARROW_UNSUPPORTED();
  }
  return WriteArrowSerialize<BooleanType, ::arrow::BooleanType>(
      array, num_levels, def_levels, rep_levels, ctx, this, maybe_parent_nulls);
}

// ----------------------------------------------------------------------
// Write Arrow types to INT32

template <>
struct SerializeFunctor<Int32Type, ::arrow::Date64Type> {
  Status Serialize(
      const ::arrow::Date64Array& array,
      ArrowWriteContext*,
      int32_t* out) {
    const int64_t* input = array.raw_values();
    for (int i = 0; i < array.length(); i++) {
      *out++ = static_cast<int32_t>(*input++ / 86400000);
    }
    return Status::OK();
  }
};

template <typename ParquetType, typename ArrowType>
struct SerializeFunctor<
    ParquetType,
    ArrowType,
    ::arrow::enable_if_t<
        ::arrow::is_decimal_type<ArrowType>::value&& ::arrow::internal::
            IsOneOf<ParquetType, Int32Type, Int64Type>::value>> {
  using value_type = typename ParquetType::c_type;

  Status Serialize(
      const typename ::arrow::TypeTraits<ArrowType>::ArrayType& array,
      ArrowWriteContext* ctx,
      value_type* out) {
    if (array.null_count() == 0) {
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = TransferValue<ArrowType::kByteWidth>(array.Value(i));
      }
    } else {
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = array.IsValid(i)
            ? TransferValue<ArrowType::kByteWidth>(array.Value(i))
            : 0;
      }
    }

    return Status::OK();
  }

  template <int byte_width>
  value_type TransferValue(const uint8_t* in) const {
    static_assert(
        byte_width == 16 || byte_width == 32,
        "only 16 and 32 byte Decimals supported");
    value_type value = 0;
    if constexpr (byte_width == 16) {
      ::arrow::Decimal128 decimal_value(in);
      PARQUET_THROW_NOT_OK(decimal_value.ToInteger(&value));
    } else {
      ::arrow::Decimal256 decimal_value(in);
      // Decimal256 does not provide ToInteger, but we are sure it fits in the
      // target integer type.
      value = static_cast<value_type>(decimal_value.low_bits());
    }
    return value;
  }
};

template <>
struct SerializeFunctor<Int32Type, ::arrow::Time32Type> {
  Status Serialize(
      const ::arrow::Time32Array& array,
      ArrowWriteContext*,
      int32_t* out) {
    const int32_t* input = array.raw_values();
    const auto& type = static_cast<const ::arrow::Time32Type&>(*array.type());
    if (type.unit() == ::arrow::TimeUnit::SECOND) {
      for (int i = 0; i < array.length(); i++) {
        out[i] = input[i] * 1000;
      }
    } else {
      std::copy(input, input + array.length(), out);
    }
    return Status::OK();
  }
};

template <>
Status TypedColumnWriterImpl<Int32Type>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  switch (array.type()->id()) {
    case ::arrow::Type::NA: {
      PARQUET_CATCH_NOT_OK(
          WriteBatch(num_levels, def_levels, rep_levels, nullptr));
    } break;
      WRITE_SERIALIZE_CASE(INT8, Int8Type, Int32Type)
      WRITE_SERIALIZE_CASE(UINT8, UInt8Type, Int32Type)
      WRITE_SERIALIZE_CASE(INT16, Int16Type, Int32Type)
      WRITE_SERIALIZE_CASE(UINT16, UInt16Type, Int32Type)
      WRITE_SERIALIZE_CASE(UINT32, UInt32Type, Int32Type)
      WRITE_ZERO_COPY_CASE(INT32, Int32Type, Int32Type)
      WRITE_ZERO_COPY_CASE(DATE32, Date32Type, Int32Type)
      WRITE_SERIALIZE_CASE(DATE64, Date64Type, Int32Type)
      WRITE_SERIALIZE_CASE(TIME32, Time32Type, Int32Type)
      WRITE_SERIALIZE_CASE(DECIMAL128, Decimal128Type, Int32Type)
      WRITE_SERIALIZE_CASE(DECIMAL256, Decimal256Type, Int32Type)
    default:
      ARROW_UNSUPPORTED()
  }
  return Status::OK();
}

// ----------------------------------------------------------------------
// Write Arrow to Int64 and Int96

#define INT96_CONVERT_LOOP(ConversionFunction) \
  for (int64_t i = 0; i < array.length(); i++) \
    ConversionFunction(input[i], &out[i]);

template <>
struct SerializeFunctor<Int96Type, ::arrow::TimestampType> {
  Status Serialize(
      const ::arrow::TimestampArray& array,
      ArrowWriteContext*,
      Int96* out) {
    const int64_t* input = array.raw_values();
    const auto& type =
        static_cast<const ::arrow::TimestampType&>(*array.type());
    switch (type.unit()) {
      case ::arrow::TimeUnit::NANO:
        INT96_CONVERT_LOOP(internal::NanosecondsToImpalaTimestamp);
        break;
      case ::arrow::TimeUnit::MICRO:
        INT96_CONVERT_LOOP(internal::MicrosecondsToImpalaTimestamp);
        break;
      case ::arrow::TimeUnit::MILLI:
        INT96_CONVERT_LOOP(internal::MillisecondsToImpalaTimestamp);
        break;
      case ::arrow::TimeUnit::SECOND:
        INT96_CONVERT_LOOP(internal::SecondsToImpalaTimestamp);
        break;
    }
    return Status::OK();
  }
};

#define COERCE_DIVIDE -1
#define COERCE_INVALID 0
#define COERCE_MULTIPLY +1

static std::pair<int, int64_t> kTimestampCoercionFactors[4][4] = {
    // from seconds ...
    {{COERCE_INVALID, 0}, // ... to seconds
     {COERCE_MULTIPLY, 1000}, // ... to millis
     {COERCE_MULTIPLY, 1000000}, // ... to micros
     {COERCE_MULTIPLY, INT64_C(1000000000)}}, // ... to nanos
    // from millis ...
    {{COERCE_INVALID, 0},
     {COERCE_MULTIPLY, 1},
     {COERCE_MULTIPLY, 1000},
     {COERCE_MULTIPLY, 1000000}},
    // from micros ...
    {{COERCE_INVALID, 0},
     {COERCE_DIVIDE, 1000},
     {COERCE_MULTIPLY, 1},
     {COERCE_MULTIPLY, 1000}},
    // from nanos ...
    {{COERCE_INVALID, 0},
     {COERCE_DIVIDE, 1000000},
     {COERCE_DIVIDE, 1000},
     {COERCE_MULTIPLY, 1}}};

template <>
struct SerializeFunctor<Int64Type, ::arrow::TimestampType> {
  Status Serialize(
      const ::arrow::TimestampArray& array,
      ArrowWriteContext* ctx,
      int64_t* out) {
    const auto& source_type =
        static_cast<const ::arrow::TimestampType&>(*array.type());
    auto source_unit = source_type.unit();
    const int64_t* values = array.raw_values();

    ::arrow::TimeUnit::type target_unit =
        ctx->properties->coerce_timestamps_unit();
    auto target_type = ::arrow::timestamp(target_unit);
    bool truncation_allowed = ctx->properties->truncated_timestamps_allowed();

    auto DivideBy = [&](const int64_t factor) {
      for (int64_t i = 0; i < array.length(); i++) {
        if (!truncation_allowed && array.IsValid(i) &&
            (values[i] % factor != 0)) {
          return Status::Invalid(
              "Casting from ",
              source_type.ToString(),
              " to ",
              target_type->ToString(),
              " would lose data: ",
              values[i]);
        }
        out[i] = values[i] / factor;
      }
      return Status::OK();
    };

    auto MultiplyBy = [&](const int64_t factor) {
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = values[i] * factor;
      }
      return Status::OK();
    };

    const auto& coercion =
        kTimestampCoercionFactors[static_cast<int>(source_unit)]
                                 [static_cast<int>(target_unit)];

    // .first -> coercion operation; .second -> scale factor
    DCHECK_NE(coercion.first, COERCE_INVALID);
    return coercion.first == COERCE_DIVIDE ? DivideBy(coercion.second)
                                           : MultiplyBy(coercion.second);
  }
};

#undef COERCE_DIVIDE
#undef COERCE_INVALID
#undef COERCE_MULTIPLY

Status WriteTimestamps(
    const ::arrow::Array& values,
    int64_t num_levels,
    const int16_t* def_levels,
    const int16_t* rep_levels,
    ArrowWriteContext* ctx,
    TypedColumnWriter<Int64Type>* writer,
    bool maybe_parent_nulls) {
  const auto& source_type =
      static_cast<const ::arrow::TimestampType&>(*values.type());

  auto WriteCoerce = [&](const ArrowWriterProperties* properties) {
    ArrowWriteContext temp_ctx = *ctx;
    temp_ctx.properties = properties;
    return WriteArrowSerialize<Int64Type, ::arrow::TimestampType>(
        values,
        num_levels,
        def_levels,
        rep_levels,
        &temp_ctx,
        writer,
        maybe_parent_nulls);
  };

  const ParquetVersion::type version = writer->properties()->version();

  if (ctx->properties->coerce_timestamps_enabled()) {
    // User explicitly requested coercion to specific unit
    if (source_type.unit() == ctx->properties->coerce_timestamps_unit()) {
      // No data conversion necessary
      return WriteArrowZeroCopy<Int64Type>(
          values,
          num_levels,
          def_levels,
          rep_levels,
          ctx,
          writer,
          maybe_parent_nulls);
    } else {
      return WriteCoerce(ctx->properties);
    }
  } else if (
      (version == ParquetVersion::PARQUET_1_0 ||
       version == ParquetVersion::PARQUET_2_4) &&
      source_type.unit() == ::arrow::TimeUnit::NANO) {
    // Absent superseding user instructions, when writing Parquet version <= 2.4
    // files, timestamps in nanoseconds are coerced to microseconds
    std::shared_ptr<ArrowWriterProperties> properties =
        (ArrowWriterProperties::Builder())
            .coerce_timestamps(::arrow::TimeUnit::MICRO)
            ->disallow_truncated_timestamps()
            ->build();
    return WriteCoerce(properties.get());
  } else if (source_type.unit() == ::arrow::TimeUnit::SECOND) {
    // Absent superseding user instructions, timestamps in seconds are coerced
    // to milliseconds
    std::shared_ptr<ArrowWriterProperties> properties =
        (ArrowWriterProperties::Builder())
            .coerce_timestamps(::arrow::TimeUnit::MILLI)
            ->build();
    return WriteCoerce(properties.get());
  } else {
    // No data conversion necessary
    return WriteArrowZeroCopy<Int64Type>(
        values,
        num_levels,
        def_levels,
        rep_levels,
        ctx,
        writer,
        maybe_parent_nulls);
  }
}

template <>
Status TypedColumnWriterImpl<Int64Type>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  switch (array.type()->id()) {
    case ::arrow::Type::TIMESTAMP:
      return WriteTimestamps(
          array,
          num_levels,
          def_levels,
          rep_levels,
          ctx,
          this,
          maybe_parent_nulls);
      WRITE_ZERO_COPY_CASE(INT64, Int64Type, Int64Type)
      WRITE_SERIALIZE_CASE(UINT32, UInt32Type, Int64Type)
      WRITE_SERIALIZE_CASE(UINT64, UInt64Type, Int64Type)
      WRITE_ZERO_COPY_CASE(TIME64, Time64Type, Int64Type)
      WRITE_ZERO_COPY_CASE(DURATION, DurationType, Int64Type)
      WRITE_SERIALIZE_CASE(DECIMAL128, Decimal128Type, Int64Type)
      WRITE_SERIALIZE_CASE(DECIMAL256, Decimal256Type, Int64Type)
    default:
      ARROW_UNSUPPORTED();
  }
}

template <>
Status TypedColumnWriterImpl<Int96Type>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  if (array.type_id() != ::arrow::Type::TIMESTAMP) {
    ARROW_UNSUPPORTED();
  }
  return WriteArrowSerialize<Int96Type, ::arrow::TimestampType>(
      array, num_levels, def_levels, rep_levels, ctx, this, maybe_parent_nulls);
}

// ----------------------------------------------------------------------
// Floating point types

template <>
Status TypedColumnWriterImpl<FloatType>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  if (array.type_id() != ::arrow::Type::FLOAT) {
    ARROW_UNSUPPORTED();
  }
  return WriteArrowZeroCopy<FloatType>(
      array, num_levels, def_levels, rep_levels, ctx, this, maybe_parent_nulls);
}

template <>
Status TypedColumnWriterImpl<DoubleType>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  if (array.type_id() != ::arrow::Type::DOUBLE) {
    ARROW_UNSUPPORTED();
  }
  return WriteArrowZeroCopy<DoubleType>(
      array, num_levels, def_levels, rep_levels, ctx, this, maybe_parent_nulls);
}

// ----------------------------------------------------------------------
// Write Arrow to BYTE_ARRAY

template <>
Status TypedColumnWriterImpl<ByteArrayType>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  if (!::arrow::is_base_binary_like(array.type()->id())) {
    ARROW_UNSUPPORTED();
  }

  // The configured page sizes are soft flush targets. PageHeader fields are
  // the hard format boundary, so cap byte-budget arithmetic at INT32_MAX and
  // leave the final encoded/compressed size checks to PageWriter.
  auto PageByteLimit = [&](int64_t configured_limit) {
    return std::clamp<int64_t>(
        configured_limit, 0, byte_array_page_size_limit_);
  };
  const int64_t data_page_byte_limit = PageByteLimit(data_pagesize_);
  const int64_t dictionary_page_byte_limit =
      PageByteLimit(dictionary_pagesize_limit_);

  // We only need to know whether an encoded byte count fits in a given budget.
  // Saturating at limit + 1 avoids overflowing int64_t for malformed or
  // exceptionally large LargeBinary offsets.
  auto CappedPageBytes = [](int64_t first, int64_t second, int64_t limit) {
    if (first < 0 || second < 0) {
      throw ParquetException("Invalid negative BYTE_ARRAY encoded size");
    }
    if (first > limit || second > limit - first) {
      return limit + 1;
    }
    return first + second;
  };

  auto ValueLength = [&](int64_t index) {
    if (::arrow::is_binary_like(array.type_id())) {
      return static_cast<int64_t>(
          checked_cast<const ::arrow::BinaryArray&>(array).value_length(index));
    }
    DCHECK(::arrow::is_large_binary_like(array.type_id()));
    return static_cast<int64_t>(
        checked_cast<const ::arrow::LargeBinaryArray&>(array).value_length(
            index));
  };

  auto ValueRangeByteLength = [&](int64_t start, int64_t count) {
    if (::arrow::is_binary_like(array.type_id())) {
      const auto& binary_array =
          checked_cast<const ::arrow::BinaryArray&>(array);
      return static_cast<int64_t>(
          binary_array.value_offset(start + count) -
          binary_array.value_offset(start));
    }
    DCHECK(::arrow::is_large_binary_like(array.type_id()));
    const auto& large_binary_array =
        checked_cast<const ::arrow::LargeBinaryArray&>(array);
    return static_cast<int64_t>(
        large_binary_array.value_offset(start + count) -
        large_binary_array.value_offset(start));
  };

  auto HasSpacedValue = [&](int64_t level_index) {
    if (def_levels == nullptr || level_info_.def_level == 0) {
      return true;
    }
    return def_levels[level_index] >= level_info_.repeated_ancestor_def_level;
  };

  auto HasNonNullValue = [&](int64_t level_index, int64_t value_index) {
    if (def_levels != nullptr &&
        def_levels[level_index] != level_info_.def_level) {
      return false;
    }
    return array.IsValid(value_index);
  };

  auto PlainEncodedRangeSize = [&](int64_t start,
                                   int64_t spaced_values,
                                   int64_t non_null_values,
                                   int64_t byte_limit) {
    const int64_t length_prefix_bytes =
        non_null_values > byte_limit / sizeof(uint32_t)
        ? byte_limit + 1
        : non_null_values * static_cast<int64_t>(sizeof(uint32_t));
    return CappedPageBytes(
        ValueRangeByteLength(start, spaced_values),
        length_prefix_bytes,
        byte_limit);
  };

  auto IsCurrentDictionaryEncoding = [&]() {
    return IsDictionaryEncoding(current_encoder_->encoding());
  };

  auto CurrentPageByteLimit = [&]() {
    return IsCurrentDictionaryEncoding() ? dictionary_page_byte_limit
                                         : data_page_byte_limit;
  };

  auto CurrentPageBytes = [&]() {
    if (IsCurrentDictionaryEncoding()) {
      DCHECK_NE(current_dict_encoder_, nullptr);
      return current_dict_encoder_->dict_encoded_size();
    }
    return current_encoder_->EstimatedDataEncodedSize();
  };

  int64_t value_offset = 0;
  auto WritePreparedChunk = [&](int64_t offset,
                                int64_t batch_size,
                                int64_t batch_num_values,
                                int64_t batch_num_spaced_values,
                                int64_t null_count,
                                bool check_page) {
    WriteLevelsSpaced(
        batch_size,
        AddIfNotNull(def_levels, offset),
        AddIfNotNull(rep_levels, offset));
    std::shared_ptr<Array> data_slice =
        array.Slice(value_offset, batch_num_spaced_values);
    PARQUET_ASSIGN_OR_THROW(
        data_slice,
        MaybeReplaceValidity(data_slice, null_count, ctx->memory_pool));

    current_encoder_->Put(*data_slice);
    // Null values in ancestors count as nulls.
    const int64_t non_null = data_slice->length() - data_slice->null_count();
    if (page_statistics_ != nullptr) {
      page_statistics_->Update(*data_slice, /*update_counts=*/false);
      page_statistics_->IncrementNullCount(batch_size - non_null);
      page_statistics_->IncrementNumValues(non_null);
    }
    CommitWriteAndCheckPageLimit(
        batch_size, batch_num_values, batch_size - non_null, check_page);
    CheckDictionarySizeLimit();
    value_offset += batch_num_spaced_values;
  };

  auto PrepareAndWriteChunk =
      [&](int64_t offset, int64_t batch_size, bool check_page) {
        int64_t batch_num_values = 0;
        int64_t batch_num_spaced_values = 0;
        int64_t null_count = 0;
        MaybeCalculateValidityBits(
            AddIfNotNull(def_levels, offset),
            batch_size,
            &batch_num_values,
            &batch_num_spaced_values,
            &null_count);
        WritePreparedChunk(
            offset,
            batch_size,
            batch_num_values,
            batch_num_spaced_values,
            null_count,
            check_page);
      };

  auto WriteChunk = [&](int64_t offset, int64_t batch_size, bool check_page) {
    // Calculate the metadata that the old write path needs before deciding
    // whether this chunk requires splitting. This makes the no-split path use
    // the same single level scan as before, including for nullable and nested
    // columns.
    int64_t batch_num_values = 0;
    int64_t batch_num_spaced_values = 0;
    int64_t null_count = 0;
    MaybeCalculateValidityBits(
        AddIfNotNull(def_levels, offset),
        batch_size,
        &batch_num_values,
        &batch_num_spaced_values,
        &null_count);

    // For PLAIN encoding this is the data-page value size. For dictionary and
    // DELTA encodings it bounds the raw bytes passed to one encoder Put().
    const int64_t page_byte_limit = CurrentPageByteLimit();
    const int64_t batch_plain_bytes = PlainEncodedRangeSize(
        value_offset,
        batch_num_spaced_values,
        batch_num_values,
        page_byte_limit);

    const bool dictionary_encoding = IsCurrentDictionaryEncoding();
    const bool plain_encoding = current_encoder_->encoding() == Encoding::PLAIN;

    // The final nested chunk may end inside a record. Flush before writing it
    // when the conservative bound cannot fit because it cannot be split later.
    if (!dictionary_encoding && !check_page && num_buffered_values_ > 0 &&
        CappedPageBytes(
            CurrentPageBytes(), batch_plain_bytes, page_byte_limit) >
            page_byte_limit) {
      AddDataPage();
      WritePreparedChunk(
          offset,
          batch_size,
          batch_num_values,
          batch_num_spaced_values,
          null_count,
          check_page);
      return;
    }

    // PLAIN uses the exact remaining page budget, and dictionary uses a
    // conservative remaining budget. DELTA raw bytes only bound one Put().
    const bool batch_fits = dictionary_encoding || plain_encoding
        ? CappedPageBytes(
              CurrentPageBytes(), batch_plain_bytes, page_byte_limit) <=
            page_byte_limit
        : batch_plain_bytes <= page_byte_limit;
    if (batch_fits) {
      WritePreparedChunk(
          offset,
          batch_size,
          batch_num_values,
          batch_num_spaced_values,
          null_count,
          check_page);
      return;
    }

    // A false check_page means this chunk is the final, potentially partial
    // nested record. It cannot be split or flushed after writing, but its
    // beginning is a known record boundary, so flush an existing page before
    // appending an oversized record to it.
    if (!dictionary_encoding && !check_page) {
      if (num_buffered_values_ > 0) {
        AddDataPage();
      }
      WritePreparedChunk(
          offset,
          batch_size,
          batch_num_values,
          batch_num_spaced_values,
          null_count,
          check_page);
      return;
    }

    // Prefer starting a new page over scanning levels merely to fill the
    // remainder of the current page. If the whole chunk fits on an empty page,
    // this preserves the old one-pass path for nullable and nested columns.
    if (plain_encoding && num_buffered_values_ > 0 &&
        batch_plain_bytes <= data_page_byte_limit) {
      AddDataPage();
      WritePreparedChunk(
          offset,
          batch_size,
          batch_num_values,
          batch_num_spaced_values,
          null_count,
          check_page);
      return;
    }

    // The chunk itself is larger than a page. Only this actual split path
    // inspects individual levels. The PrepareAndWriteChunk lambda recalculates
    // validity for each output segment because bits_buffer_ must start at that
    // segment's offset.
    int64_t local_offset = offset;
    int64_t remaining = batch_size;
    while (remaining > 0) {
      const bool current_dictionary_encoding = IsCurrentDictionaryEncoding();
      const bool current_plain_encoding =
          current_encoder_->encoding() == Encoding::PLAIN;
      const int64_t current_page_byte_limit = CurrentPageByteLimit();
      const bool use_current_page_bytes =
          current_dictionary_encoding || current_plain_encoding;
      int64_t current_page_bytes =
          use_current_page_bytes ? CurrentPageBytes() : 0;
      int64_t subchunk_levels = 0;
      int64_t subchunk_spaced_values = 0;
      int64_t subchunk_plain_bytes = 0;

      while (subchunk_levels < remaining) {
        const int64_t level_index = local_offset + subchunk_levels;
        const bool can_break_before_level =
            !pages_change_on_record_boundaries() || rep_levels == nullptr ||
            rep_levels[level_index] == 0;
        int64_t value_bytes = 0;
        if (HasSpacedValue(level_index)) {
          const int64_t value_index = value_offset + subchunk_spaced_values;
          if (HasNonNullValue(level_index, value_index)) {
            value_bytes = CappedPageBytes(
                static_cast<int64_t>(sizeof(uint32_t)),
                ValueLength(value_index),
                current_page_byte_limit);
          }
        }

        if (can_break_before_level &&
            CappedPageBytes(
                CappedPageBytes(
                    current_page_bytes,
                    subchunk_plain_bytes,
                    current_page_byte_limit),
                value_bytes,
                current_page_byte_limit) > current_page_byte_limit) {
          if (subchunk_levels == 0) {
            if (current_plain_encoding && num_buffered_values_ > 0) {
              AddDataPage();
              current_page_bytes = 0;
            }
          } else {
            break;
          }
        }

        if (HasSpacedValue(level_index)) {
          ++subchunk_spaced_values;
        }
        subchunk_plain_bytes = CappedPageBytes(
            subchunk_plain_bytes, value_bytes, current_page_byte_limit);
        ++subchunk_levels;
      }

      if (subchunk_levels == 0) {
        throw ParquetException("Unable to split BYTE_ARRAY write chunk");
      }
      PrepareAndWriteChunk(local_offset, subchunk_levels, check_page);
      local_offset += subchunk_levels;
      remaining -= subchunk_levels;
    }
  };

  PARQUET_CATCH_NOT_OK(DoInBatches(
      def_levels,
      rep_levels,
      num_levels,
      properties_->write_batch_size(),
      properties_->max_rows_per_page(),
      pages_change_on_record_boundaries(),
      WriteChunk,
      [this]() { return num_buffered_rows_; }));
  return Status::OK();
}

// ----------------------------------------------------------------------
// Write Arrow to FIXED_LEN_BYTE_ARRAY

template <typename ParquetType, typename ArrowType>
struct SerializeFunctor<
    ParquetType,
    ArrowType,
    ::arrow::enable_if_t<
        ::arrow::is_fixed_size_binary_type<ArrowType>::value &&
        !::arrow::is_decimal_type<ArrowType>::value>> {
  Status Serialize(
      const ::arrow::FixedSizeBinaryArray& array,
      ArrowWriteContext*,
      FLBA* out) {
    if (array.null_count() == 0) {
      // no nulls, just dump the data
      // todo(advancedxy): use a writeBatch to avoid this step
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = FixedLenByteArray(array.GetValue(i));
      }
    } else {
      for (int64_t i = 0; i < array.length(); i++) {
        if (array.IsValid(i)) {
          out[i] = FixedLenByteArray(array.GetValue(i));
        }
      }
    }
    return Status::OK();
  }
};

// ----------------------------------------------------------------------
// Write Arrow to Decimal128

// Requires a custom serializer because decimal in parquet are in big-endian
// format. Thus, a temporary local buffer is required.
template <typename ParquetType, typename ArrowType>
struct SerializeFunctor<
    ParquetType,
    ArrowType,
    ::arrow::enable_if_t<
        ::arrow::is_decimal_type<ArrowType>::value &&
        !::arrow::internal::IsOneOf<ParquetType, Int32Type, Int64Type>::
            value>> {
  Status Serialize(
      const typename ::arrow::TypeTraits<ArrowType>::ArrayType& array,
      ArrowWriteContext* ctx,
      FLBA* out) {
    AllocateScratch(array, ctx);
    auto offset = Offset(array);

    if (array.null_count() == 0) {
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = FixDecimalEndianess<ArrowType::kByteWidth>(
            array.GetValue(i), offset);
      }
    } else {
      for (int64_t i = 0; i < array.length(); i++) {
        out[i] = array.IsValid(i) ? FixDecimalEndianess<ArrowType::kByteWidth>(
                                        array.GetValue(i), offset)
                                  : FixedLenByteArray();
      }
    }

    return Status::OK();
  }

  // Parquet's Decimal are stored with FixedLength values where the length is
  // proportional to the precision. Arrow's Decimal are always stored with 16/32
  // bytes. Thus the internal FLBA pointer must be adjusted by the offset
  // calculated here.
  int32_t Offset(const Array& array) {
    auto decimal_type =
        checked_pointer_cast<::arrow::DecimalType>(array.type());
    return decimal_type->byte_width() -
        ::arrow::DecimalType::DecimalSize(decimal_type->precision());
  }

  void AllocateScratch(
      const typename ::arrow::TypeTraits<ArrowType>::ArrayType& array,
      ArrowWriteContext* ctx) {
    int64_t non_null_count = array.length() - array.null_count();
    int64_t size = non_null_count * ArrowType::kByteWidth;
    scratch_buffer = AllocateBuffer(ctx->memory_pool, size);
    scratch = reinterpret_cast<int64_t*>(scratch_buffer->mutable_data());
  }

  template <int byte_width>
  FixedLenByteArray FixDecimalEndianess(const uint8_t* in, int64_t offset) {
    const auto* u64_in = reinterpret_cast<const int64_t*>(in);
    auto out = reinterpret_cast<const uint8_t*>(scratch) + offset;
    static_assert(
        byte_width == 16 || byte_width == 32,
        "only 16 and 32 byte Decimals supported");
    if (byte_width == 32) {
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[3]);
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[2]);
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[1]);
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[0]);
    } else {
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[1]);
      *scratch++ = ::arrow::bit_util::ToBigEndian(u64_in[0]);
    }
    return FixedLenByteArray(out);
  }

  std::shared_ptr<ResizableBuffer> scratch_buffer;
  int64_t* scratch;
};

template <>
Status TypedColumnWriterImpl<FLBAType>::WriteArrowDense(
    const int16_t* def_levels,
    const int16_t* rep_levels,
    int64_t num_levels,
    const ::arrow::Array& array,
    ArrowWriteContext* ctx,
    bool maybe_parent_nulls) {
  switch (array.type()->id()) {
    WRITE_SERIALIZE_CASE(FIXED_SIZE_BINARY, FixedSizeBinaryType, FLBAType)
    WRITE_SERIALIZE_CASE(DECIMAL128, Decimal128Type, FLBAType)
    WRITE_SERIALIZE_CASE(DECIMAL256, Decimal256Type, FLBAType)
    default:
      break;
  }
  return Status::OK();
}

// ----------------------------------------------------------------------
// Dynamic column writer constructor

namespace {

std::shared_ptr<ColumnWriter> MakeColumnWriter(
    ColumnChunkMetaDataBuilder* metadata,
    std::unique_ptr<PageWriter> pager,
    const WriterProperties* properties,
    std::shared_ptr<BufferedColumnWriterResources> buffered_resources,
    int64_t byte_array_page_size_limit) {
  const ColumnDescriptor* descr = metadata->descr();
  const bool use_dictionary = properties->dictionary_enabled(descr->path()) &&
      descr->physical_type() != Type::BOOLEAN;
  Encoding::type encoding = properties->encoding(descr->path());

  if (encoding == Encoding::UNKNOWN) {
    // TODO: Arrow uses RLE by default for boolean columns. Since Bolt can't
    // read RLEs yet, we disable this check. Re-enable once Bolt's native
    // reader supports RLE.
    // encoding = (descr->physical_type() == Type::BOOLEAN &&
    //            properties->version() != ParquetVersion::PARQUET_1_0)
    //               ? Encoding::RLE
    //               : Encoding::PLAIN;
    encoding = Encoding::PLAIN;
  }
  if (use_dictionary) {
    encoding = properties->dictionary_index_encoding();
  }
  switch (descr->physical_type()) {
    case Type::BOOLEAN:
      return std::make_shared<TypedColumnWriterImpl<BooleanType>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::INT32:
      return std::make_shared<TypedColumnWriterImpl<Int32Type>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::INT64:
      return std::make_shared<TypedColumnWriterImpl<Int64Type>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::INT96:
      return std::make_shared<TypedColumnWriterImpl<Int96Type>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::FLOAT:
      return std::make_shared<TypedColumnWriterImpl<FloatType>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::DOUBLE:
      return std::make_shared<TypedColumnWriterImpl<DoubleType>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::BYTE_ARRAY:
      return std::make_shared<TypedColumnWriterImpl<ByteArrayType>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    case Type::FIXED_LEN_BYTE_ARRAY:
      return std::make_shared<TypedColumnWriterImpl<FLBAType>>(
          metadata,
          std::move(pager),
          use_dictionary,
          encoding,
          properties,
          std::move(buffered_resources),
          byte_array_page_size_limit);
    default:
      ParquetException::NYI("type reader not implemented");
  }
  // Unreachable code, but suppress compiler warning
  return std::shared_ptr<ColumnWriter>(nullptr);
}

} // namespace

std::shared_ptr<ColumnWriter> ColumnWriter::Make(
    ColumnChunkMetaDataBuilder* metadata,
    std::unique_ptr<PageWriter> pager,
    const WriterProperties* properties,
    std::shared_ptr<BufferedColumnWriterResources> buffered_resources) {
  return MakeColumnWriter(
      metadata,
      std::move(pager),
      properties,
      std::move(buffered_resources),
      kMaxPageHeaderSize);
}

std::shared_ptr<ColumnWriter> ColumnWriter::MakeForTest(
    ColumnChunkMetaDataBuilder* metadata,
    std::unique_ptr<PageWriter> pager,
    const WriterProperties* properties,
    int64_t byte_array_page_size_limit) {
  return MakeColumnWriter(
      metadata,
      std::move(pager),
      properties,
      nullptr,
      byte_array_page_size_limit);
}

} // namespace bytedance::bolt::parquet::arrow
