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

#include <folly/Range.h>
#include "bolt/buffer/Buffer.h"
#include "bolt/common/compression/Compression.h"
#include "bolt/common/memory/ByteStream.h"
#include "bolt/common/memory/Memory.h"
#include "bolt/common/memory/MemoryAllocator.h"
#include "bolt/common/memory/Scratch.h"
#include "bolt/common/memory/StreamArena.h"
#include "bolt/vector/ComplexVector.h"
namespace bytedance::bolt {

class ByteInputStream;

struct IndexRange {
  vector_size_t begin;
  vector_size_t size;
};

namespace row {
class CompactRow;
class UnsafeRowFast;
} // namespace row

/// Serializer that can iteratively build up a buffer of serialized rows from
/// one or more RowVectors.
///
/// Uses successive calls to `append` to add more rows to the serialization
/// buffer.  Then call `flush` to write the aggregate serialized data to an
/// OutputStream.
class VectorSerializer {
 public:
  virtual ~VectorSerializer() = default;

  /// Serialize a subset of rows in a vector.
  virtual void append(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges,
      Scratch& scratch) = 0;

  virtual void append(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges) {
    Scratch scratch;
    append(vector, ranges, scratch);
  }

  virtual void append(
      const RowVectorPtr& vector,
      const folly::Range<const vector_size_t*>& rows,
      Scratch& scratch) {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }

  virtual void append(
      const row::CompactRow& compactRow,
      const folly::Range<const vector_size_t*>& rows,
      const std::vector<vector_size_t>& sizes) {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }

  virtual void append(
      const row::UnsafeRowFast& unsafeRow,
      const folly::Range<const vector_size_t*>& rows,
      const std::vector<vector_size_t>& sizes) {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }

  /// Serialize all rows in a vector.
  void append(const RowVectorPtr& vector);

  // True if supports append with folly::Range<vector_size_t*>.
  virtual bool supportsAppendRows() const {
    return false;
  }

  /// Returns the maximum serialized size of the data previously added via
  /// 'append' methods. Can be used to allocate buffer of exact or maximum size
  /// before calling 'flush'.
  /// Returns the exact serialized size when data is not compressed.
  /// Returns the maximum serialized size when data is compressed.
  ///
  /// Usage
  /// append(vector, ranges);
  /// size_t size = maxSerializedSize();
  /// OutputStream* stream = allocateBuffer(size);
  /// flush(stream);
  virtual size_t maxSerializedSize() const = 0;

  /// Write serialized data to 'stream'.
  virtual void flush(OutputStream* stream) = 0;

  /// Resets 'this' to post construction state.
  virtual void clear() {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }
};

/// Serializer that writes a subset of rows from a single RowVector to the
/// OutputStream.
///
/// Each serialize() call serializes the specified range(s) of `vector` and
/// write them to the output stream.
class BatchVectorSerializer {
 public:
  virtual ~BatchVectorSerializer() = default;

  /// Serializes a subset of rows in a vector.
  virtual void serialize(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges,
      Scratch& scratch,
      OutputStream* stream) = 0;

  virtual void serialize(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges,
      OutputStream* stream) {
    Scratch scratch;
    serialize(vector, ranges, scratch, stream);
  }

  /// Serializes all rows in a vector.
  void serialize(const RowVectorPtr& vector, OutputStream* stream);
};

class VectorSerde {
 public:
  enum class Kind {
    kPresto,
    kCompactRow,
    kUnsafeRow,
    kArrow,
  };

  static std::string kindName(Kind type);

  static Kind kindByName(const std::string& name);

  virtual ~VectorSerde() = default;

  // Lets the caller pass options to the Serde. This can be extended to add
  // custom options by each of its extended classes.
  struct Options {
    Options() = default;
    Options(
        bool _useLosslessTimestamp,
        bytedance::bolt::common::CompressionKind _compressionKind)
        : useLosslessTimestamp(_useLosslessTimestamp),
          compressionKind(_compressionKind) {}

    // Currently presto only supports microsecond precision and the serializer
    // converts bolt native timestamp to that resulting in loss of precision.
    // This option allows it to serialize with nanosecond precision and is
    // currently used for spilling. Is false by default.
    bool useLosslessTimestamp{false};
    bytedance::bolt::common::CompressionKind compressionKind{
        bytedance::bolt::common::CompressionKind::CompressionKind_NONE};
    virtual ~Options() {}
  };

  Kind kind() const {
    return kind_;
  }
  /// Adds the serialized size of vector at 'rows[i]' to '*sizes[i]'.
  virtual void estimateSerializedSize(
      VectorPtr vector,
      folly::Range<const vector_size_t*> rows,
      vector_size_t** sizes,
      Scratch& scratch) {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }

  /// Adds the serialized sizes of the rows of 'vector' in 'ranges[i]' to
  /// '*sizes[i]'.
  virtual void estimateSerializedSize(
      VectorPtr vector,
      const folly::Range<const IndexRange*>& ranges,
      vector_size_t** sizes,
      Scratch& scratch) {
    BOLT_UNSUPPORTED("{}", __FUNCTION__);
  }

  virtual void estimateSerializedSize(
      VectorPtr vector,
      const folly::Range<const IndexRange*>& ranges,
      vector_size_t** sizes) {
    Scratch scratch;
    estimateSerializedSize(vector, ranges, sizes, scratch);
  }

  /// Creates a Vector Serializer that iteratively builds up a buffer of
  /// serialized rows from one or more RowVectors via append, and then writes to
  /// an OutputSteam via flush.
  ///
  /// This is more appropriate if the use case involves many small writes, e.g.
  /// partitioning a RowVector across multiple destinations.
  virtual std::unique_ptr<VectorSerializer> createSerializer(
      RowTypePtr type,
      int32_t numRows,
      StreamArena* streamArena,
      const Options* options = nullptr) = 0;

  /// Creates a Vector Serializer that writes a subset of rows from a single
  /// RowVector to the OutputStream via a single serialize API.
  ///
  /// This is more appropriate if the use case involves large writes, e.g.
  /// sending an entire RowVector to a particular destination.
  virtual std::unique_ptr<BatchVectorSerializer> createBatchSerializer(
      memory::MemoryPool* pool,
      const Options* options = nullptr);

  virtual void deserialize(
      ByteInputStream* source,
      bolt::memory::MemoryPool* pool,
      RowTypePtr type,
      RowVectorPtr* result,
      const Options* options = nullptr) = 0;

  /// Returns true if implements 'deserialize' API with 'resultOffset' to allow
  /// for appending deserialized data to an existing vector.
  virtual bool supportsAppendInDeserialize() const {
    return false;
  }

  /// Deserializes data from 'source' and appends to 'result' vector starting at
  /// 'resultOffset'.
  /// @param result Result vector to append new data to. Can be null only if
  /// 'resultOffset' is zero.
  /// @param resultOffset Must be greater than or equal to zero. If > 0, must be
  /// less than or equal to the size of 'result'.
  virtual void deserialize(
      ByteInputStream* source,
      bolt::memory::MemoryPool* pool,
      RowTypePtr type,
      RowVectorPtr* result,
      vector_size_t resultOffset,
      const Options* options = nullptr) {
    if (resultOffset == 0) {
      deserialize(source, pool, type, result, options);
      return;
    }
    BOLT_UNSUPPORTED();
  }

 protected:
  explicit VectorSerde(Kind kind) : kind_(kind) {}

  const Kind kind_;
};

std::ostream& operator<<(std::ostream& out, VectorSerde::Kind kind);

/// Register/deregister the "default" vector serde.
void registerVectorSerde(std::unique_ptr<VectorSerde> serdeToRegister);
void deregisterVectorSerde();

/// Check if a "default" vector serde has been registered.
bool isRegisteredVectorSerde();

/// Get the "default" vector serde, if one has been registered.
VectorSerde* getVectorSerde();

/// Register/deregister a named vector serde. `serdeName` is a handle that
/// allows users to register multiple serde formats.
void registerNamedVectorSerde(
    VectorSerde::Kind kind,
    std::unique_ptr<VectorSerde> serdeToRegister);
void deregisterNamedVectorSerde(VectorSerde::Kind kind);

/// Check if a named vector serde has been registered with `serdeName` as a
/// handle.
bool isRegisteredNamedVectorSerde(VectorSerde::Kind kind);

/// Get the vector serde identified by `serdeName`. Throws if not found.
VectorSerde* getNamedVectorSerde(VectorSerde::Kind kind);

class VectorStreamGroup : public StreamArena {
 public:
  /// If `serde` is not specified, fallback to the default registered.
  explicit VectorStreamGroup(
      memory::MemoryPool* FOLLY_NONNULL pool,
      VectorSerde* serde = nullptr)
      : StreamArena(pool),
        serde_(serde != nullptr ? serde : getVectorSerde()) {}

  void createStreamTree(
      RowTypePtr type,
      int32_t numRows,
      const VectorSerde::Options* options = nullptr);

  /// Increments sizes[i] for each ith row in 'rows' in 'vector'.
  static void estimateSerializedSize(
      VectorPtr vector,
      folly::Range<const vector_size_t*> rows,
      vector_size_t** sizes,
      Scratch& scratch);

  static void estimateSerializedSize(
      VectorPtr vector,
      const folly::Range<const IndexRange*>& ranges,
      vector_size_t** sizes,
      Scratch& scratch);

  static inline void estimateSerializedSize(
      VectorPtr vector,
      const folly::Range<const IndexRange*>& ranges,
      vector_size_t** sizes) {
    Scratch scratch;
    estimateSerializedSize(vector, ranges, sizes, scratch);
  }

  void append(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges,
      Scratch& scratch);

  void append(
      const RowVectorPtr& vector,
      const folly::Range<const IndexRange*>& ranges) {
    Scratch scratch;
    append(vector, ranges, scratch);
  }

  void append(
      const RowVectorPtr& vector,
      const folly::Range<const vector_size_t*>& rows,
      Scratch& scratch);

  void append(const RowVectorPtr& vector);

  // Writes the contents to 'stream' in wire format.
  void flush(OutputStream* stream);

  // Reads data in wire format. Returns the RowVector in 'result'.
  static void read(
      ByteInputStream* source,
      bolt::memory::MemoryPool* pool,
      RowTypePtr type,
      RowVectorPtr* result,
      const VectorSerde::Options* options = nullptr);

  // Reads data in wire format and appends it to 'result' starting at
  // 'resultOffset'. The serde must support append in deserialize.
  static void read(
      ByteInputStream* source,
      bolt::memory::MemoryPool* pool,
      RowTypePtr type,
      RowVectorPtr* result,
      vector_size_t resultOffset,
      const VectorSerde::Options* options = nullptr);

  void clear() override {
    StreamArena::clear();
    serializer_->clear();
  }

 private:
  std::unique_ptr<VectorSerializer> serializer_;
  VectorSerde* serde_{nullptr};
};

/// Convenience function to serialize a single rowVector into an IOBuf using the
/// registered serde object.
folly::IOBuf rowVectorToIOBuf(
    const RowVectorPtr& rowVector,
    memory::MemoryPool& pool,
    VectorSerde* serde = nullptr,
    const VectorSerde::Options* options = nullptr);

/// Same as above but serializes up until row `rangeEnd`.
folly::IOBuf rowVectorToIOBuf(
    const RowVectorPtr& rowVector,
    vector_size_t rangeEnd,
    memory::MemoryPool& pool,
    VectorSerde* serde = nullptr,
    const VectorSerde::Options* options = nullptr);

/// Convenience function to deserialize an IOBuf into a rowVector. If `serde` is
/// nullptr, use the default installed serializer.
RowVectorPtr IOBufToRowVector(
    const folly::IOBuf& ioBuf,
    const RowTypePtr& outputType,
    memory::MemoryPool& pool,
    VectorSerde* serde = nullptr,
    const VectorSerde::Options* options = nullptr);

} // namespace bytedance::bolt

template <>
struct fmt::formatter<bytedance::bolt::VectorSerde::Kind>
    : formatter<std::string> {
  auto format(bytedance::bolt::VectorSerde::Kind s, format_context& ctx) const {
    return formatter<std::string>::format(
        bytedance::bolt::VectorSerde::kindName(s), ctx);
  }
};
