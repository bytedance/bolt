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

#include <arrow/io/memory.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/shuffle/sparksql/base/ShuffleBlockReader.h"
#include "bolt/shuffle/sparksql/cell/CellEncoding.h"
#include "bolt/shuffle/sparksql/cell/CellFormat.h"
#include "bolt/shuffle/sparksql/cell/CellNestedLayout.h"
#include "bolt/shuffle/sparksql/cell/CellPayload.h"
#include "bolt/shuffle/sparksql/tests/CellTestUtils.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"

/// What CellShuffleReader makes of bytes no writer wrote: each malformed
/// case fails the read with an error naming its defect, at any batch size,
/// and the edge cases that are well formed read back. The bytes are a
/// writer's output with one edit where the writer makes such a payload,
/// else written field by field as CellFormat.h lays the format out.
namespace bytedance::bolt::shuffle::sparksql::cell {
namespace {

/// Where the fields of a payload's header lie, its kind byte first.
constexpr size_t kRowCountAt = 1;
constexpr size_t kRunCountAt = 5;
constexpr size_t kVariableBytesAt = 9;
constexpr size_t kNullStoredSizeAt = 17;
constexpr size_t kNullBodyAt = 1 + kPayloadFixedHeaderBytes;

constexpr auto kStored = RunLayout::kCombinedUncompressed;

template <typename T>
void put(std::string& out, T value) {
  out.append(reinterpret_cast<const char*>(&value), sizeof(value));
}

/// `bytes` with `value` written at `at`.
template <typename T>
std::string with(std::string bytes, size_t at, T value) {
  memory::storeUnaligned<T>(bytes.data() + at, value);
  return bytes;
}

/// The bytes of `values`, as a raw stream or a block's body holds them.
template <typename T>
std::string bytesOf(const std::vector<T>& values) {
  return std::string(
      reinterpret_cast<const char*>(values.data()), values.size() * sizeof(T));
}

/// `values` as an encoded stream, as the writer encodes them.
template <typename T>
std::string encoded(const std::vector<T>& values) {
  constexpr uint32_t kValuesPerBlock = kCacheLineBytes / sizeof(T);
  uint8_t block[kMaxBlockBytes];
  std::string out;
  size_t i = 0;
  for (; i + kValuesPerBlock <= values.size(); i += kValuesPerBlock) {
    const uint32_t bytes =
        encodeBlock(values.data() + i, kValuesPerBlock, block);
    out.append(reinterpret_cast<const char*>(block), bytes);
  }
  if (i < values.size()) {
    const uint32_t bytes = encodeBlock(
        values.data() + i, static_cast<uint32_t>(values.size() - i), block);
    out.append(reinterpret_cast<const char*>(block), bytes);
  }
  return out;
}

/// One Encoding Block: its EncodingByte, then `body`.
std::string block(EncodingKind kind, uint32_t param, const std::string& body) {
  return std::string(1, static_cast<char>(makeEncodingByte(kind, param))) +
      body;
}

/// A null body: one tag per wire column, then `records`.
std::string nullBody(
    const std::vector<NullTag>& tags,
    const std::string& records = {}) {
  std::string out(nullTagBytes(tags.size()), '\0');
  for (uint32_t col = 0; col < tags.size(); ++col) {
    setNullTag(reinterpret_cast<uint8_t*>(out.data()), col, tags[col]);
  }
  return out + records;
}

/// A null record: a run of `run` rows, plus kNullRecordRunNull when they
/// are null, then `fill` rows of `bitmap`.
struct NullRecord {
  uint32_t run;
  uint32_t fill;
  uint64_t bitmap;
};

/// A kRawNull column's `records` behind their count, `count`.
std::string records(uint32_t count, const std::vector<NullRecord>& records) {
  std::string out;
  put(out, count);
  for (const auto& record : records) {
    put(out, static_cast<uint16_t>(record.run));
    put(out, static_cast<uint8_t>(record.fill));
    std::string bitmap(kNullRecordBitmapBytes, '\0');
    ::memcpy(bitmap.data(), &record.bitmap, sizeof(record.bitmap));
    out += bitmap;
  }
  return out;
}

/// A dictionary of a string column's data stream: each entry its length
/// byte and its bytes, then `marker` and the count of rows it matches.
std::string dictionary(
    const std::vector<std::string>& entries,
    uint8_t marker,
    uint32_t matched) {
  std::string out;
  for (const auto& entry : entries) {
    out += static_cast<char>(entry.size());
    out += entry;
  }
  out += static_cast<char>(marker);
  put(out, matched);
  return out;
}

/// One run of `layout`: its stored sizes, decoded sizes and body.
std::string run(
    RunLayout layout,
    const std::vector<uint64_t>& stored,
    const std::vector<uint64_t>& decoded,
    const std::string& body) {
  std::string out(1, static_cast<char>(layout));
  for (const auto size : stored) {
    put(out, size);
  }
  for (const auto size : decoded) {
    put(out, size);
  }
  return out + body;
}

/// `streams` in one run stored as they are.
std::string storedRun(const std::vector<std::string>& streams) {
  std::vector<uint64_t> sizes;
  std::string body;
  for (const auto& stream : streams) {
    sizes.push_back(stream.size());
    body += stream;
  }
  return run(kStored, {body.size()}, sizes, body);
}

/// `bytes` as one LZ4 frame.
std::string lz4(const std::string& bytes) {
  const auto codec = test::lz4Codec();
  std::string out(codec->maxCompressedLen(bytes.size()), '\0');
  out.resize(codec->compress(
      reinterpret_cast<const uint8_t*>(bytes.data()),
      bytes.size(),
      reinterpret_cast<uint8_t*>(out.data()),
      out.size()));
  return out;
}

/// `streams` in one run compressed whole, which the reader views in place,
/// back to back; the last stream's decoded size is `extra` bytes longer
/// than it is.
std::string compressedRun(
    const std::vector<std::string>& streams,
    uint64_t extra = 0) {
  std::vector<uint64_t> sizes;
  std::string body;
  for (const auto& stream : streams) {
    sizes.push_back(stream.size());
    body += stream;
  }
  sizes.back() += extra;
  const auto stored = lz4(body);
  return run(RunLayout::kCombined, {stored.size()}, sizes, stored);
}

/// One payload, its kind byte first: `rows` rows, `nullBody` and
/// `encodingTags` as they are, then `runs`. A compressed null body
/// declares `nullDecodedSize`.
std::string payload(
    uint32_t rows,
    const std::string& nullBody,
    const std::string& encodingTags,
    const std::vector<std::string>& runs,
    uint32_t nullDecodedSize = 0) {
  std::string out(1, static_cast<char>(ShuffleBlockKind::kCellPayload));
  put(out, rows);
  put(out, static_cast<uint32_t>(runs.size()));
  put(out, uint64_t{0});
  put(out, static_cast<uint32_t>(nullBody.size()));
  put(out, nullDecodedSize);
  out += nullBody + encodingTags;
  for (const auto& bytes : runs) {
    out += bytes;
  }
  return out;
}

template <typename T>
class CellStreamCursorTest : public testing::Test {
 protected:
  static constexpr uint32_t kBlockValues = kCacheLineBytes / sizeof(T);

  static std::vector<T> inputValues() {
    std::vector<T> values(kBlockValues, T{7});
    for (uint32_t i = 0; i < kBlockValues + 3; ++i) {
      values.push_back(static_cast<T>(static_cast<int32_t>(i) * 17 - 500));
    }
    return values;
  }
};

using CellStreamCursorTypes = testing::Types<int16_t, int32_t, int64_t>;
TYPED_TEST_SUITE(CellStreamCursorTest, CellStreamCursorTypes);

TYPED_TEST(CellStreamCursorTest, fullBlocksKeepGenericEncoding) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  alignas(kCacheLineBytes) std::array<T, kBlockValues> values{};
  const auto check = [&]() {
    uint8_t full[kMaxBlockBytes];
    uint8_t generic[kMaxBlockBytes];
    const auto fullBytes = encodeBlockFull(values.data(), full);
    // Runtime Count retains the generic selection and extrema reduction.
    const auto genericBytes = encodeBlock(values.data(), kBlockValues, generic);
    ASSERT_EQ(fullBytes, genericBytes);
    EXPECT_EQ(::memcmp(full, generic, fullBytes), 0);
    std::array<T, kBlockValues> decoded{};
    ASSERT_EQ(
        decodeBlock(full, fullBytes, kBlockValues, decoded.data()), fullBytes);
    EXPECT_EQ(decoded, values);
  };

  for (const T value :
       {std::numeric_limits<T>::min(),
        std::numeric_limits<T>::max(),
        T{0},
        T{-1},
        T{1}}) {
    SCOPED_TRACE(value);
    values.fill(value);
    check();
  }

  // Both sides of every signed-width transition, including the wide pack
  // and plain thresholds. Also mix each boundary value with zero.
  for (uint32_t bit = 0; bit < sizeof(T) * 8 - 1; ++bit) {
    const int64_t boundary = int64_t{1} << bit;
    for (const int64_t value :
         {-boundary - 1, -boundary, boundary - 1, boundary}) {
      SCOPED_TRACE(value);
      values.fill(static_cast<T>(value));
      check();
      values.back() = 0;
      check();
    }
  }

  // Every pair of extrema positions exercises all branches of the tree.
  for (uint32_t minLane = 0; minLane < kBlockValues; ++minLane) {
    for (uint32_t maxLane = 0; maxLane < kBlockValues; ++maxLane) {
      if (minLane == maxLane) {
        continue;
      }
      SCOPED_TRACE(fmt::format("minLane={}, maxLane={}", minLane, maxLane));
      values.fill(0);
      values[minLane] = std::numeric_limits<T>::min();
      values[maxLane] = std::numeric_limits<T>::max();
      check();
      values.fill(T{4099});
      values[minLane] = T{4096};
      values[maxLane] = T{4103};
      check();
    }
  }
}

TYPED_TEST(CellStreamCursorTest, constantBlocksKeepWireEncodingForEveryCount) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  // Explicit signed-byte boundaries, independent of the encoder's width
  // selection. The full-width singleton must retain the plain encoding.
  const std::pair<int64_t, uint32_t> cases[] = {
      {0, 1},
      {-1, 1},
      {0x7f, 1},
      {-0x80, 1},
      {0x80, 2},
      {-0x81, 2},
      {0x7fff, 2},
      {-0x8000, 2},
      {0x8000, 3},
      {-0x8001, 3},
      {0x7fffff, 3},
      {-0x800000, 3},
      {0x800000, 4},
      {-0x800001, 4},
      {0x7fffffff, 4},
      {-0x80000000LL, 4},
      {0x80000000LL, 5},
      {-0x80000001LL, 5},
      {0x7fffffffffLL, 5},
      {-0x8000000000LL, 5},
      {0x8000000000LL, 6},
      {-0x8000000001LL, 6},
      {0x7fffffffffffLL, 6},
      {-0x800000000000LL, 6},
      {0x800000000000LL, 7},
      {-0x800000000001LL, 7},
      {0x7fffffffffffffLL, 7},
      {-0x80000000000000LL, 7},
      {0x80000000000000LL, 8},
      {-0x80000000000001LL, 8},
      {std::numeric_limits<int64_t>::min(), 8},
      {std::numeric_limits<int64_t>::max(), 8}};
  for (const auto& [value, width] : cases) {
    if (value < std::numeric_limits<T>::min() ||
        value > std::numeric_limits<T>::max()) {
      continue;
    }
    for (uint32_t count = 1; count <= kBlockValues; ++count) {
      SCOPED_TRACE(fmt::format("value={}, count={}", value, count));
      alignas(kCacheLineBytes) std::array<T, kBlockValues> values;
      values.fill(static_cast<T>(value));
      if (count < kBlockValues) {
        values[count] = value == 0 ? T{1} : T{0};
      }
      const auto body = bytesOf<T>({static_cast<T>(value)}).substr(0, width);
      const auto expected = count == 1 && width == sizeof(T)
          ? block(EncodingKind::kPlain, 0, body)
          : block(EncodingKind::kConstNarrow, width, body);
      uint8_t encoded[kMaxBlockBytes];
      const auto bytes = encodeBlock(values.data(), count, encoded);
      ASSERT_EQ(bytes, expected.size());
      EXPECT_EQ(::memcmp(encoded, expected.data(), bytes), 0);
      std::array<T, kBlockValues> decoded;
      ASSERT_EQ(decodeBlock(encoded, bytes, count, decoded.data()), bytes);
      EXPECT_EQ(
          std::vector<T>(decoded.begin(), decoded.begin() + count),
          std::vector<T>(count, static_cast<T>(value)));
      if (count == kBlockValues) {
        const auto fullBytes = encodeBlockFull(values.data(), encoded);
        ASSERT_EQ(fullBytes, expected.size());
        EXPECT_EQ(::memcmp(encoded, expected.data(), fullBytes), 0);
      }
    }
  }
}

TEST(CellEncodingTest, narrowBigintBlocksMatchScalar) {
  constexpr uint32_t kCount = 8;
  constexpr int64_t kSentinel = 0x123456789abcdef;
  for (uint32_t bits = 1; bits <= 16; ++bits) {
    const uint64_t mask = (uint64_t{1} << bits) - 1;
    const uint64_t sign = uint64_t{1} << (bits - 1);
    const std::array<uint64_t, kCount> fields{
        0, mask, 1, sign, sign - 1, mask - 1, 0x5555 & mask, 0xaaaa & mask};
    for (const int64_t base :
         {int64_t{0},
          int64_t{-1700000000000},
          std::numeric_limits<int64_t>::max() - 65535}) {
      const bool isFor = base != 0;
      const auto kind =
          isFor ? EncodingKind::kForBitPack : EncodingKind::kBitPack;
      const uint32_t headerBytes = 1 + (isFor ? sizeof(int64_t) : 0);
      const uint32_t encodedBytes = headerBytes + bits;
      const uint32_t paddedBytes = headerBytes + ((7 * bits) >> 3) + 8;
      for (uint32_t rotation = 0; rotation < kCount; ++rotation) {
        SCOPED_TRACE(
            fmt::format("bits={}, base={}, rotation={}", bits, base, rotation));
        std::array<uint8_t, kMaxBlockBytes + kCount> storage;
        storage.fill(0xa5);
        auto* input = storage.data() + rotation;
        input[0] = makeEncodingByte(kind, bits);
        if (isFor) {
          memory::storeUnaligned<int64_t>(input + 1, base);
        }
        std::fill_n(input + headerBytes, bits, 0);
        std::array<int64_t, kCount> expected;
        for (uint32_t i = 0; i < kCount; ++i) {
          const uint64_t raw = fields[(i + rotation) % kCount];
          expected[i] = isFor ? base + static_cast<int64_t>(raw)
                              : static_cast<int64_t>(raw) -
                  ((raw & sign) != 0 ? int64_t{1} << bits : 0);
          // Write individual wire bits independently of the encoder.
          for (uint32_t bit = 0; bit < bits; ++bit) {
            const uint32_t at = i * bits + bit;
            input[headerBytes + at / 8] |= ((raw >> bit) & 1) << (at % 8);
          }
        }
        std::array<int64_t, kCount> decoded;
        ASSERT_EQ(
            decodeBlock(input, encodedBytes, kCount, decoded.data()),
            encodedBytes);
        EXPECT_EQ(decoded, expected);
        ASSERT_EQ(
            decodeBlockFull(input, paddedBytes, decoded.data()), encodedBytes);
        EXPECT_EQ(decoded, expected);
#if defined(__AVX2__)
        ASSERT_EQ(
            detail::decodeFullBlockAvx2(input, paddedBytes, decoded.data()),
            encodedBytes);
        EXPECT_EQ(decoded, expected);
        // The existing gather-reach guard remains conservative for the
        // two word loads. Refusal must not write even a partial result.
        decoded.fill(kSentinel);
        EXPECT_EQ(
            detail::decodeFullBlockAvx2(input, paddedBytes - 1, decoded.data()),
            0);
        EXPECT_TRUE(std::all_of(decoded.begin(), decoded.end(), [](auto value) {
          return value == kSentinel;
        }));
#endif
        ASSERT_EQ(
            decodeBlockFull(input, encodedBytes, decoded.data()), encodedBytes);
        EXPECT_EQ(decoded, expected);
        for (uint32_t available = 0; available < encodedBytes; ++available) {
          decoded.fill(kSentinel);
          EXPECT_EQ(decodeBlockFull(input, available, decoded.data()), 0);
          EXPECT_TRUE(
              std::all_of(decoded.begin(), decoded.end(), [](auto value) {
                return value == kSentinel;
              }));
        }
      }
    }
  }
}

TYPED_TEST(CellStreamCursorTest, blockReadsKeepNaturalBoundaries) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  const auto input = TestFixture::inputValues();
  const auto bytes = encoded(input);
  StreamCursor<T> cursor;
  const T* values = nullptr;
  const auto take = [&](uint32_t limit, uint32_t count, uint32_t at) {
    ASSERT_EQ(cursor.nextBlock(limit, values), count);
    ASSERT_NE(values, nullptr);
    for (uint32_t i = 0; i < count; ++i) {
      EXPECT_EQ(values[i], input[at + i]);
    }
  };

  // A caller may finish one append in the middle of a block. Even if the
  // next append has room, it must receive that remainder on its own.
  for (uint32_t limit = 1; limit <= kBlockValues + 1; ++limit) {
    SCOPED_TRACE(limit);
    cursor.reset(
        reinterpret_cast<const uint8_t*>(bytes.data()),
        bytes.size(),
        input.size());
    EXPECT_EQ(cursor.nextBlock(0, values), 0);
    EXPECT_EQ(values, nullptr);
    EXPECT_FALSE(cursor.finished());
    const uint32_t first = std::min(limit, kBlockValues);
    take(limit, first, 0);
    EXPECT_EQ(cursor.nextBlock(0, values), 0);
    EXPECT_EQ(values, nullptr);
    if (first < kBlockValues) {
      take(kBlockValues, kBlockValues - first, first);
    }
    take(std::numeric_limits<uint32_t>::max(), kBlockValues, kBlockValues);
    EXPECT_FALSE(cursor.finished());
    take(kBlockValues, 3, 2 * kBlockValues);
    EXPECT_TRUE(cursor.finished());
    EXPECT_EQ(cursor.nextBlock(1, values), 0);
    EXPECT_EQ(values, nullptr);
    EXPECT_TRUE(cursor.finished());
  }
}

TYPED_TEST(CellStreamCursorTest, blockReadsMixWithCopiesAndReset) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  const auto input = TestFixture::inputValues();
  const auto bytes = encoded(input);
  StreamCursor<T> cursor;
  cursor.reset(
      reinterpret_cast<const uint8_t*>(bytes.data()),
      bytes.size(),
      input.size());
  std::vector<T> copied(kBlockValues);
  ASSERT_TRUE(cursor.next(3, copied.data()));
  EXPECT_EQ(
      std::vector<T>(copied.begin(), copied.begin() + 3),
      std::vector<T>(input.begin(), input.begin() + 3));
  const T* values = nullptr;
  ASSERT_EQ(cursor.nextBlock(kBlockValues, values), kBlockValues - 3);
  EXPECT_EQ(
      std::vector<T>(values, values + kBlockValues - 3),
      std::vector<T>(input.begin() + 3, input.begin() + kBlockValues));
  ASSERT_EQ(cursor.nextBlock(2, values), 2);
  EXPECT_EQ(values[0], input[kBlockValues]);
  EXPECT_EQ(values[1], input[kBlockValues + 1]);
  // next() consumes the second block's remainder and two tail values.
  ASSERT_TRUE(cursor.next(kBlockValues, copied.data()));
  EXPECT_EQ(
      copied,
      std::vector<T>(input.begin() + kBlockValues + 2, input.end() - 1));
  EXPECT_FALSE(cursor.finished());
  ASSERT_EQ(cursor.nextBlock(kBlockValues, values), 1);
  EXPECT_EQ(values[0], input.back());
  EXPECT_TRUE(cursor.finished());

  // Reset discards a partially delivered block.
  cursor.reset(
      reinterpret_cast<const uint8_t*>(bytes.data()),
      bytes.size(),
      input.size());
  ASSERT_EQ(cursor.nextBlock(1, values), 1);
  cursor.reset(nullptr, 0, 0);
  EXPECT_EQ(cursor.nextBlock(1, values), 0);
  EXPECT_EQ(values, nullptr);
  EXPECT_TRUE(cursor.finished());
}

TYPED_TEST(CellStreamCursorTest, constantBlocksSignExtendEveryByteWidth) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  for (uint32_t width = 1; width <= sizeof(T); ++width) {
    SCOPED_TRACE(width);
    const uint64_t signBit = uint64_t{1} << (width * 8 - 1);
    const int64_t minimum = width == sizeof(int64_t)
        ? std::numeric_limits<int64_t>::min()
        : -static_cast<int64_t>(signBit);
    for (const int64_t value :
         {int64_t{0},
          int64_t{1},
          int64_t{-1},
          minimum,
          static_cast<int64_t>(signBit - 1)}) {
      SCOPED_TRACE(value);
      // Construct the wire width explicitly, including non-minimal widths.
      // A writer may choose kPlain for a single full-width value.
      const auto bytes = block(
          EncodingKind::kConstNarrow,
          width,
          bytesOf<T>({static_cast<T>(value)}).substr(0, width));
      for (const uint32_t count : {1u, kBlockValues - 1, kBlockValues}) {
        SCOPED_TRACE(count);
        StreamCursor<T> cursor;
        cursor.reset(
            reinterpret_cast<const uint8_t*>(bytes.data()),
            bytes.size(),
            count);
        const T* values = nullptr;
        ASSERT_EQ(cursor.nextBlock(count, values), count);
        ASSERT_NE(values, nullptr);
        for (uint32_t i = 0; i < count; ++i) {
          EXPECT_EQ(values[i], static_cast<T>(value));
        }
        EXPECT_TRUE(cursor.finished());
      }
    }
  }
}

TYPED_TEST(CellStreamCursorTest, malformedBlocksDoNotExposeValues) {
  using T = TypeParam;
  constexpr uint32_t kBlockValues = TestFixture::kBlockValues;
  const auto first = encoded(std::vector<T>(kBlockValues, T{7}));
  std::vector<std::string> malformed{
      "",
      block(EncodingKind::kConstNarrow, 0, ""),
      block(EncodingKind::kConstNarrow, sizeof(T) + 1, std::string(9, '\0')),
      block(EncodingKind::kBitPack, 0, std::string(kCacheLineBytes, '\0')),
      block(EncodingKind::kPlain, 1, std::string(kCacheLineBytes, '\0')),
      block(EncodingKind::kPlain, 0, std::string(kCacheLineBytes - 1, '\0')),
      block(EncodingKind::kForBitPack, 0, std::string(sizeof(T) - 1, '\0'))};
  // Each specialized load and the odd-width fallback must check its whole
  // body before loading any bytes.
  for (uint32_t width = 1; width <= sizeof(T); ++width) {
    for (uint32_t available = 0; available < width; ++available) {
      malformed.push_back(block(
          EncodingKind::kConstNarrow, width, std::string(available, '\0')));
    }
  }
  for (size_t i = 0; i < malformed.size(); ++i) {
    SCOPED_TRACE(i);
    const auto bytes = first + malformed[i];
    StreamCursor<T> cursor;
    cursor.reset(
        reinterpret_cast<const uint8_t*>(bytes.data()),
        bytes.size(),
        2 * kBlockValues);
    const T* values = nullptr;
    ASSERT_EQ(cursor.nextBlock(1, values), 1);
    EXPECT_EQ(values[0], 7);
    ASSERT_EQ(cursor.nextBlock(2 * kBlockValues, values), kBlockValues - 1);
    for (uint32_t row = 0; row < kBlockValues - 1; ++row) {
      EXPECT_EQ(values[row], 7);
    }
    EXPECT_EQ(cursor.nextBlock(kBlockValues, values), 0);
    EXPECT_EQ(values, nullptr);
    EXPECT_FALSE(cursor.finished());
    EXPECT_EQ(cursor.nextBlock(1, values), 0);
    EXPECT_EQ(values, nullptr);
  }

  // Exhausting the declared values does not hide bytes after the last block.
  const auto trailing = first + '\0';
  StreamCursor<T> cursor;
  cursor.reset(
      reinterpret_cast<const uint8_t*>(trailing.data()),
      trailing.size(),
      kBlockValues);
  const T* values = nullptr;
  ASSERT_EQ(cursor.nextBlock(kBlockValues, values), kBlockValues);
  EXPECT_FALSE(cursor.finished());
  EXPECT_EQ(cursor.nextBlock(1, values), 0);
  EXPECT_EQ(values, nullptr);
  EXPECT_FALSE(cursor.finished());
}

/// One case: a partition's bytes, read as `type`, and the error they fail
/// with.
struct Case {
  const char* name;
  RowTypePtr type;
  std::string bytes;
  const char* error;
  /// The bytes hold LZ4 frames.
  bool lz4{false};
  /// The writer's nativeNestedTypes.
  bool nativeNestedTypes{true};
};

class CellMalformedInputTest : public testing::Test,
                               public bolt::test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    char pathTemplate[] = "/tmp/bolt_cell_malformed_test_XXXXXX";
    ASSERT_NE(::mkdtemp(pathTemplate), nullptr);
    dir_ = pathTemplate;
  }

  void TearDown() override {
    std::filesystem::remove_all(dir_);
  }

  /// The one partition of `data` as an uncompressed writer writes it.
  std::string written(const RowVectorPtr& data) {
    const auto dataFile = dir_ + "/data";
    test::removeShuffleFiles(dataFile);
    return test::writeShuffle(
               test::shuffleOptions(
                   dataFile, 1, arrow::Compression::UNCOMPRESSED, false),
               test::roundRobin({data}, 1),
               pool())
        .partitions[0];
  }

  /// Every batch `bytes` read as `type` holds, `batchSize` rows a batch.
  std::vector<RowVectorPtr> read(
      const std::string& bytes,
      const RowTypePtr& type,
      bool lz4,
      int32_t batchSize,
      bool nativeNestedTypes = true) {
    const auto codec = lz4 ? test::lz4Codec() : nullptr;
    const auto reader = test::makeReader(
        bytes,
        type,
        codec.get(),
        pool(),
        batchSize,
        1 << 20,
        nativeNestedTypes);
    std::vector<RowVectorPtr> batches;
    while (auto batch = reader->next()) {
      batches.push_back(std::move(batch));
    }
    return batches;
  }

  std::string dir_;
};

TEST_F(CellMalformedInputTest, completeProjectionPreservesRetainedVectors) {
  constexpr vector_size_t kChunkRows = 64 << 10;
  const auto makeInput = [&](int32_t version) {
    const auto rows = kChunkRows + (version == 3 ? 7 : 133);
    const auto isNull = [=](auto row) {
      return (version == 2 && row < kChunkRows) || (row + version) % 5 == 0;
    };
    return makeRowVector(
        {BaseVector::createNullConstant(BIGINT(), rows, pool()),
         makeFlatVector<int32_t>(
             rows, [=](auto row) { return 1000 * version + row; }, isNull),
         makeFlatVector<std::string>(
             rows,
             [=](auto row) {
               return std::string(32 + row % 11, 'a' + version);
             },
             isNull),
         makeFlatVector<Timestamp>(
             rows,
             [=](auto row) { return Timestamp(1000 * version + row, row); },
             isNull),
         makeFlatVector<bool>(
             rows,
             [=](auto row) { return (row + version) % 2 == 0; },
             isNull)});
  };
  const auto first = makeInput(0);
  const auto type = asRowType(first->type());
  CellPayloadDecoder source(CellLayout::create(type), nullptr, pool());
  const std::array<uint32_t, 5> columns{0, 1, 2, 3, 4};
  CellPayloadDecoder projection(source, columns);
  const auto decode = [&](const RowVectorPtr& input) {
    // readPayloadStreams starts immediately after the block kind byte.
    StreamByteSource in(std::make_shared<arrow::io::BufferReader>(
        arrow::Buffer::FromString(written(input).substr(1))));
    const auto rows = source.readPayloadStreams(in);
    projection.openProjectedColumns(rows);
    auto result = projection.finishBatch(/*appendRemainingRows=*/true);
    EXPECT_TRUE(result->childAt(0)->isConstantEncoding());
    EXPECT_EQ(result->childAt(0)->getNullCount(), input->size());
    bolt::test::assertEqualVectors(input, result);
    return result;
  };

  const auto retained = decode(first);
  const auto second = makeInput(1);
  // A word-aligned slice shares the source null bitmap as well as its values.
  const auto retainedSlice = decode(second)->slice(kChunkRows - 64, 65);
  {
    const auto batch = decode(makeInput(2));
    const auto rows = batch->size();
    batch->childAt(0) = makeConstant<int64_t>(17, rows);
    batch->childAt(1) = std::make_shared<FlatVector<int32_t>>(
        pool(),
        INTEGER(),
        allocateNulls(rows, pool(), bits::kNull),
        rows,
        nullptr,
        std::vector<BufferPtr>{});
  }
  // Reuse the released batch after the caller replaced two children.
  decode(makeInput(3));
  bolt::test::assertEqualVectors(first, retained);
  bolt::test::assertEqualVectors(
      second->slice(kChunkRows - 64, 65), retainedSlice);
}

TEST_F(CellMalformedInputTest, malformedPayloadsAreRejected) {
  const auto bigint = ROW({"a"}, {BIGINT()});
  const auto integer = ROW({"a"}, {INTEGER()});
  const auto twoBigints = ROW({"a", "b"}, {BIGINT(), BIGINT()});
  const auto varchar = ROW({"a"}, {VARCHAR()});
  const auto timestamp = ROW({"a"}, {TIMESTAMP()});
  // Lengths alone on the wire: the elements are UNKNOWN.
  const auto lengthsOnly = ROW({"a"}, {ARRAY(UNKNOWN())});
  const auto arrays = ROW({"a"}, {ARRAY(BIGINT())});
  const std::string noTags(1, '\0');
  const auto noNulls = nullBody({NullTag::kNoNull});
  const auto twoNoNulls = nullBody({NullTag::kNoNull, NullTag::kNoNull});
  const auto threeBigints = encoded<int64_t>({1, 2, 3});

  // A writer's payload of 100 BIGINT rows, nothing null: header, a tag
  // byte, an encoding tags byte and one stored run.
  const auto bigints = written(makeRowVector(
      {makeFlatVector<int64_t>(100, [](auto row) { return row * 7; })}));
  ASSERT_EQ(bigints[0], static_cast<char>(ShuffleBlockKind::kCellPayload));
  ASSERT_EQ(bigints.substr(kRowCountAt, 4), std::string("\x64\0\0\0", 4));
  ASSERT_EQ(bigints.substr(kRunCountAt, 4), std::string("\x01\0\0\0", 4));
  ASSERT_EQ(bigints.substr(kNullStoredSizeAt, 4), std::string("\x01\0\0\0", 4));
  ASSERT_EQ(bigints.substr(kNullBodyAt, 2), noNulls + noTags);
  // `bigints` with byte `at` set to `value`.
  const auto withByte = [&](size_t at, char value) {
    auto bytes = bigints;
    bytes[at] = value;
    return bytes;
  };
  // A null body one byte longer than its tags.
  auto longNullBody = with(bigints, kNullStoredSizeAt, uint32_t{2});
  longNullBody.insert(kNullBodyAt + 1, 1, '\0');
  // A writer's header-only payload of 10 UNKNOWN rows.
  const auto unknowns = written(
      makeRowVector({BaseVector::createNullConstant(UNKNOWN(), 10, pool())}));
  ASSERT_EQ(unknowns.size(), 1 + kPayloadFixedHeaderBytes);

  // `rows` rows of one wire column, none null, its `streams` stored.
  const auto plain = [&](uint32_t rows,
                         const std::vector<std::string>& streams) {
    return payload(rows, noNulls, noTags, {storedRun(streams)});
  };
  // 10 INTEGER rows: rows 0, 1 and 3 null, as the one record says.
  const auto someNulls = [&](const std::vector<NullRecord>& recs,
                             uint32_t count = 1) {
    return payload(
        10,
        nullBody({NullTag::kRawNull}, records(count, recs)),
        noTags,
        {storedRun({encoded<int32_t>({1, 2, 3, 4, 5, 6, 7})})});
  };
  constexpr uint32_t kNull = kNullRecordRunNull;
  // A string column's lengths cut short, its data behind them in one
  // compressed run: a decoder reading past the lengths reads the data.
  const auto cutLengths = [&](uint32_t rows, const std::string& lengths) {
    return payload(
        rows,
        noNulls,
        noTags,
        {compressedRun({lengths, std::string(5 * rows, 'z')})});
  };
  // A string column in dictionary form: `indexes` its length stream.
  const auto dictionaryForm = [&](uint32_t rows,
                                  const std::string& indexes,
                                  const std::string& data) {
    return payload(
        rows, noNulls, std::string(1, '\x01'), {storedRun({indexes, data})});
  };
  constexpr auto kMaxPositions =
      static_cast<int32_t>(CellNestedLayout::kMaxPositions);
  constexpr auto kInt32Max = std::numeric_limits<int32_t>::max();

  const std::vector<Case> cases{
      // The stream and the header.
      {"cut after the kind byte",
       bigint,
       bigints.substr(0, 1),
       "truncated payload header"},
      {"cut inside the header",
       bigint,
       bigints.substr(0, 5),
       "truncated payload header"},
      {"cut after the header",
       bigint,
       bigints.substr(0, kNullBodyAt),
       "truncated null body"},
      {"one byte short",
       bigint,
       bigints.substr(0, bigints.size() - 1),
       "truncated run buffer"},
      {"an unknown block kind",
       bigint,
       '\x07' + bigints.substr(1),
       "unknown cell shuffle block kind"},
      {"no rows, but values",
       bigint,
       with(bigints, kRowCountAt, uint32_t{0}),
       "malformed value stream"},
      {"rows past kMaxPayloadRows",
       bigint,
       with(bigints, kRowCountAt, kMaxPayloadRows + 1),
       "row count beyond the configured limit"},
      {"runs past the reader's limit",
       bigint,
       with(bigints, kRunCountAt, kMaxPayloadRuns + 1),
       "run count beyond the configured limit"},
      {"no null body",
       bigint,
       with(bigints, kNullStoredSizeAt, uint32_t{0}),
       "null stored size must be at least 1"},
      {"bytes of a payload without wire columns",
       ROW({"u"}, {UNKNOWN()}),
       with(unknowns, kVariableBytesAt, uint64_t{1}),
       "payload without wire columns must contain only its header"},
      // The null body.
      {"a null body one byte long",
       bigint,
       longNullBody,
       "null body length mismatch"},
      {"a reserved null tag",
       bigint,
       withByte(kNullBodyAt, '\x03'),
       "reserved null tag"},
      {"a set unused null tag slot",
       bigint,
       withByte(kNullBodyAt, '\x05'),
       "non-zero unused null tag bits"},
      {"a record's fill past its bitmap",
       integer,
       someNulls({{kNull | 2, kNullRecordBits + 1, 0b101}}),
       "null record fill beyond its bitmap"},
      {"a bit set past a record's fill",
       integer,
       someNulls({{kNull | 2, 3, 0b1101}}),
       "non-zero bits past a null record's fill"},
      {"an empty record", integer, someNulls({{0, 0, 0}}), "empty null record"},
      {"a record past the rows",
       integer,
       someNulls({{kNull | 11, 0, 0}}),
       "null records past the payload's rows"},
      {"more records than the body holds",
       integer,
       someNulls({{kNull | 2, 3, 0b101}}, 2),
       "truncated null records"},
      {"a compressed null body that decompresses short",
       integer,
       payload(
           3,
           lz4(noNulls),
           noTags,
           {storedRun({encoded<int32_t>({1, 2, 3})})},
           static_cast<uint32_t>(noNulls.size() + 1)),
       "null body decompression failed",
       true},
      // The encoding tags.
      {"a dictionary bit on a BIGINT column",
       bigint,
       withByte(kNullBodyAt + 1, '\x01'),
       "encoding tag on a non-string column"},
      {"a set unused encoding tag bit",
       bigint,
       withByte(kNullBodyAt + 1, '\x02'),
       "non-zero unused encoding tag bits"},
      // The runs.
      {"a run past the end of the input",
       bigint,
       payload(3, noNulls, noTags, {run(kStored, {100}, {100}, threeBigints)}),
       "truncated run buffer"},
      {"decoded sizes that overflow",
       twoBigints,
       payload(
           3,
           twoNoNulls,
           noTags,
           {run(
               kStored,
               {5},
               {uint64_t{1} << 63, (uint64_t{1} << 63) + 5},
               std::string(5, '\0'))}),
       "run decoded sizes overflow"},
      {"a stream stored empty but decoded",
       twoBigints,
       payload(
           3,
           nullBody({NullTag::kNoNull, NullTag::kAllNull}),
           noTags,
           {run(
               RunLayout::kSeparate,
               {threeBigints.size(), 0},
               {0, 5},
               threeBigints)}),
       "empty stored buffer with decoded size"},
      {"a stored run whose size is not its streams'",
       bigint,
       payload(
           3,
           noNulls,
           noTags,
           {run(
               kStored,
               {threeBigints.size() + 1},
               {threeBigints.size()},
               threeBigints)}),
       "combined-uncompressed size mismatch"},
      {"a compressed run that decompresses short",
       bigint,
       payload(3, noNulls, noTags, {compressedRun({threeBigints}, 1)}),
       "combined buffer decompression failed",
       true},
      // The streams.
      {"a raw stream one value long",
       ROW({"a"}, {DOUBLE()}),
       plain(3, {bytesOf<double>({1, 2, 3, 4})}),
       "raw stream length mismatch"},
      {"an INTEGER stream a block too long",
       integer,
       plain(
           20, {encoded(std::vector<int32_t>(20, 9)) + encoded<int32_t>({7})}),
       "malformed value stream"},
      {"a value stream without its blocks",
       integer,
       plain(3, {""}),
       "malformed value stream"},
      {"a malformed block in the middle of a stream",
       integer,
       plain(
           48,
           {encoded(std::vector<int32_t>(16, 1)) +
            block(EncodingKind::kBitPack, 0, std::string(64, '\0')) +
            encoded(std::vector<int32_t>(16, 2))}),
       "malformed value stream"},
      {"bytes after a stream's last block",
       integer,
       plain(3, {encoded<int32_t>({1, 2, 3}) + '\0'}),
       "malformed value stream"},
      {"kPlain with a parameter",
       integer,
       plain(
           16,
           {block(
               EncodingKind::kPlain, 1, bytesOf(std::vector<int32_t>(16, 3)))}),
       "malformed value stream"},
      {"kBitPack of 33 bits for an INTEGER",
       integer,
       plain(16, {block(EncodingKind::kBitPack, 33, std::string(66, '\0'))}),
       "malformed value stream"},
      {"a kBitPack block a byte short",
       varchar,
       cutLengths(3, block(EncodingKind::kBitPack, 8, "\x05\x05")),
       "malformed string length stream",
       true},
      {"a kConstNarrow block cut inside its value",
       varchar,
       cutLengths(3, block(EncodingKind::kConstNarrow, 2, "\x05")),
       "malformed string length stream",
       true},
      {"a FOR block cut inside its base",
       varchar,
       cutLengths(
           3, block(EncodingKind::kForBitPack, 0, std::string("\x05\0\0", 3))),
       "malformed string length stream",
       true},
      {"a FOR block cut inside its deltas",
       varchar,
       cutLengths(
           3,
           block(
               EncodingKind::kForBitPack,
               8,
               bytesOf<int64_t>({5}) + std::string(2, '\0'))),
       "malformed string length stream",
       true},
      {"a full FOR block cut inside its base",
       varchar,
       cutLengths(
           8, block(EncodingKind::kForBitPack, 8, std::string("\x05\0\0", 3))),
       "malformed string length stream",
       true},
      // The values.
      {"a boolean byte of 2 at the end of an append",
       ROW({"a"}, {BOOLEAN()}),
       plain(7, {std::string("\x01\x00\x01\x00\x01\x00\x02", 7)}),
       "invalid boolean byte"},
      {"timestamp nanos of 1e9",
       timestamp,
       plain(1, {encoded<int64_t>({0}), encoded<int64_t>({1'000'000'000})}),
       "timestamp out of range"},
      {"timestamp nanos of -1",
       timestamp,
       plain(1, {encoded<int64_t>({0}), encoded<int64_t>({-1})}),
       "timestamp out of range"},
      {"timestamp seconds past kMaxSeconds",
       timestamp,
       plain(
           1,
           {encoded<int64_t>({Timestamp::kMaxSeconds + 1}),
            encoded<int64_t>({0})}),
       "timestamp out of range"},
      {"string data a byte long",
       varchar,
       plain(3, {encoded<int64_t>({2, 2, 2}), "aabbccd"}),
       "string data length mismatch"},
      {"a negative string length in the last lane of a full block",
       varchar,
       plain(8, {encoded<int64_t>({0, 0, 0, 0, 0, 0, 0, -1}), ""}),
       "string length out of range"},
      {"an oversized string length in the last lane of a full block",
       varchar,
       plain(
           8,
           {encoded<int64_t>({0, 0, 0, 0, 0, 0, 0, int64_t{kInt32Max} + 1}),
            ""}),
       "string length out of range"},
      {"a negative fallback length in the last lane of a full block",
       varchar,
       dictionaryForm(
           8,
           encoded<int64_t>({0, 0, 0, 0, 0, 0, 0, -1}),
           dictionary({}, kDictLastMarker, 0)),
       "fallback length out of range"},
      {"an all-null string column with lengths",
       varchar,
       payload(
           3,
           nullBody({NullTag::kAllNull}),
           noTags,
           {storedRun({encoded<int64_t>({1}), ""})}),
       "streams of an all-null column are not empty"},
      {"a dictionary index past its dictionary",
       varchar,
       dictionaryForm(
           3,
           std::string("\x00\x02\x01", 3),
           dictionary({"a", "b"}, kDictMoreMarker, 2) +
               dictionary({"c", "d", "e"}, kDictLastMarker, 1)),
       "dictionary index out of range"},
      {"a full inline dictionary block ending in index 255",
       varchar,
       dictionaryForm(
           8,
           std::string(7, '\0') + '\xFF',
           dictionary({"a", "b"}, kDictLastMarker, 8)),
       "dictionary index out of range"},
      {"a full mixed dictionary block ending in index 255",
       varchar,
       dictionaryForm(
           8,
           std::string(7, '\0') + '\xFF',
           dictionary({"a", std::string(13, 'b')}, kDictLastMarker, 8)),
       "dictionary index out of range"},
      {"a dictionary of 64 bytes",
       varchar,
       dictionaryForm(
           1,
           std::string(1, '\0'),
           dictionary(
               {std::string(kDictEntryMaxLen, 'w')}, kDictLastMarker, 1)),
       "dictionary over its serialized budget"},
      // Nested layouts, and the adapter's binary column.
      {"a negative container length",
       lengthsOnly,
       plain(3, {encoded<int32_t>({2, -1, 1})}),
       "negative container length"},
      {"container lengths past kMaxPositions",
       lengthsOnly,
       plain(1, {encoded<int32_t>({kMaxPositions + 1})}),
       "container lengths beyond the position limit"},
      {"container lengths past 32 bits",
       lengthsOnly,
       plain(3, {encoded<int32_t>({kInt32Max, kInt32Max, 2})}),
       "container lengths beyond the position limit"},
      {"a length stream past its lengths",
       lengthsOnly,
       plain(3, {encoded<int32_t>({1, 2, 3}) + encoded<int32_t>({4})}),
       "malformed value stream"},
      {"empty containers whose elements have values",
       arrays,
       payload(
           2,
           twoNoNulls,
           noTags,
           {storedRun({encoded<int32_t>({0, 0}), encoded<int64_t>({10})})}),
       "malformed value stream"},
      {"a null binary of the adapter",
       arrays,
       payload(1, nullBody({NullTag::kAllNull}), noTags, {storedRun({"", ""})}),
       "Cell complex payload must be non-null",
       false,
       false},
      {"a truncated binary of the adapter",
       arrays,
       plain(1, {encoded<int64_t>({1}), std::string(1, '\x02')}),
       "DenseRow: array cardinality 1 exceeds remaining bytes",
       false,
       false},
      {"an empty binary of the adapter",
       arrays,
       plain(1, {encoded<int64_t>({0}), ""}),
       "DenseRow: malformed array cardinality",
       false,
       false},
      {"a binary of the adapter with trailing bytes",
       arrays,
       plain(1, {encoded<int64_t>({2}), std::string("\x00\x00", 2)}),
       "DenseRow: row 0 not fully consumed",
       false,
       false},
  };
  for (const auto& c : cases) {
    for (const int32_t batchSize : {4096, 7}) {
      SCOPED_TRACE(fmt::format("{}, batches of {}", c.name, batchSize));
      try {
        read(c.bytes, c.type, c.lz4, batchSize, c.nativeNestedTypes);
        ADD_FAILURE() << "read without an error";
      } catch (const BoltException& e) {
        EXPECT_NE(e.message().find(c.error), std::string::npos) << e.message();
      }
    }
  }
}

TEST_F(CellMalformedInputTest, shortContainerLengthStreamWithManyRows) {
  const auto bytes = payload(
      4 << 20,
      nullBody({NullTag::kNoNull}),
      std::string(1, '\0'),
      {storedRun({encoded<int32_t>({0})})});
  // The declared rows would require a 16 MiB length vector. The reader can
  // detect the short stream within this pool's 8 MiB limit.
  auto root =
      memory::memoryManager()->addRootPool("shortContainerLengths", 8 << 20);
  auto leaf = root->addLeafChild("reader");
  const auto reader = test::makeReader(
      bytes, ROW({"a"}, {ARRAY(UNKNOWN())}), nullptr, leaf.get(), 7, 1 << 20);
  BOLT_ASSERT_THROW(reader->next(), "malformed value stream");
}

TEST_F(CellMalformedInputTest, malformedBlocksKeepBasicErrors) {
  const auto errorOf = [&](const std::vector<std::string>& streams,
                           const RowTypePtr& type,
                           Codec* codec = nullptr) -> std::string {
    try {
      const auto reader =
          test::makeReader(streams, type, codec, pool(), 4096, 1 << 20);
      while (reader->next() != nullptr) {
      }
    } catch (const BoltException& e) {
      return e.message();
    }
    ADD_FAILURE() << "read without an error";
    return "";
  };
  // Reject a malformed block after a valid payload, retaining its cause.
  std::string tooManyRuns(1, static_cast<char>(ShuffleBlockKind::kCellPayload));
  put(tooManyRuns, uint32_t{5});
  put(tooManyRuns, kMaxPayloadRuns + 1);
  put(tooManyRuns, uint64_t{0});
  put(tooManyRuns, uint32_t{1});
  put(tooManyRuns, uint32_t{0});
  const std::string tail = "trailing bytes";

  const auto bigint = ROW({"a"}, {BIGINT()});
  const auto bigints = written(makeRowVector(
      {makeFlatVector<int64_t>(100, [](auto row) { return row * 7; })}));
  EXPECT_EQ(
      errorOf({bigints + tooManyRuns + tail}, bigint),
      "malformed cell shuffle payload: run count beyond the configured limit");

  const auto arrays = ROW({"a"}, {ARRAY(BIGINT())});
  const auto nested = written(makeRowVector({makeArrayVector<int64_t>(
      50,
      [](auto row) { return row % 3; },
      [](auto index) { return index; })}));
  EXPECT_EQ(
      errorOf({nested + tooManyRuns + tail}, arrays),
      "malformed cell shuffle payload: run count beyond the configured limit");

  const auto cut = tooManyRuns.substr(0, 11);
  EXPECT_EQ(
      errorOf({bigints + cut}, bigint),
      "malformed cell shuffle payload: truncated payload header");

  const auto composite =
      std::string(1, static_cast<char>(ShuffleBlockKind::kCompositeRows)) +
      bytesOf<uint32_t>({3});
  EXPECT_EQ(
      errorOf({bigints + composite}, bigint),
      "malformed composite shuffle block: truncated composite block header");

  // A compressed composite block with stored == 0 must fail cleanly instead
  // of dereferencing a null buffer.
  auto lz4 = createCodec(arrow::Compression::LZ4_FRAME, CodecOptions{});
  const auto emptyCompressedComposite =
      std::string(1, static_cast<char>(ShuffleBlockKind::kCompositeRows)) +
      bytesOf<uint32_t>({1}) + bytesOf<uint64_t>({4, 0}) +
      std::string(1, static_cast<char>(RunLayout::kCombined));
  EXPECT_EQ(
      errorOf({emptyCompressedComposite}, bigint, lz4.get()),
      "malformed composite shuffle block: composite block decompression failed");

  // The next stream's first block still reports an invalid kind.
  EXPECT_EQ(
      errorOf({bigints, '\x07' + tail}, bigint),
      fmt::format(
          "(7 vs. {}) unknown cell shuffle block kind",
          static_cast<int>(ShuffleBlockKind::kCellPayload)));
}

TEST_F(CellMalformedInputTest, edgesOfTheFormatAreRead) {
  // A FOR block of delta width 0 is its base, at every value, though the
  // writer never chooses one.
  constexpr int32_t kBase = -123'456;
  const auto integer = ROW({"a"}, {INTEGER()});
  const auto forZero = payload(
      16,
      nullBody({NullTag::kNoNull}),
      std::string(1, '\0'),
      {storedRun({block(
          EncodingKind::kForBitPack,
          0,
          bytesOf(std::vector<int32_t>{kBase}))})});
  for (const int32_t batchSize : {4096, 7}) {
    SCOPED_TRACE(batchSize);
    test::expectPartitionRows(
        test::rowsIn({makeRowVector(
            {makeFlatVector<int32_t>(std::vector<int32_t>(16, kBase))})}),
        read(forZero, integer, false, batchSize),
        0,
        batchSize);
  }

  // Zero-matched dictionaries, including empty ones, consume no indexes.
  // The non-empty segments cross full blocks and batch boundaries before
  // the same row cursor continues into the fallback lengths.
  std::string indexes;
  std::string data;
  std::vector<std::string> strings;
  const auto addDictionary = [&](const std::vector<std::string>& entries,
                                 uint32_t matched) {
    data += dictionary(entries, kDictMoreMarker, matched);
    for (uint32_t i = 0; i < matched; ++i) {
      const auto index = i % entries.size();
      indexes += static_cast<char>(index);
      strings.push_back(entries[index]);
    }
  };
  addDictionary({}, 0);
  addDictionary({"unused"}, 0);
  addDictionary({"", "abcdefgh", std::string("a\0b", 3)}, 9);
  addDictionary({}, 0);
  addDictionary({"", std::string(13, 'x')}, 11);
  data += dictionary({}, kDictLastMarker, 0);
  const std::vector<std::string> fallback{"", std::string(12, 'y'), "z"};
  std::vector<int64_t> lengths;
  for (const auto& value : fallback) {
    lengths.push_back(value.size());
    data += value;
    strings.push_back(value);
  }
  const auto dictionarySequence = payload(
      strings.size(),
      nullBody({NullTag::kNoNull}),
      std::string(1, '\x01'),
      {storedRun({indexes + encoded(lengths), data})});
  const auto expectedStrings =
      makeRowVector({makeFlatVector<std::string>(strings)});
  for (const int32_t batchSize : {4096, 7, 8, 9}) {
    SCOPED_TRACE(batchSize);
    test::expectPartitionRows(
        test::rowsIn({expectedStrings}),
        read(dictionarySequence, ROW({"a"}, {VARCHAR()}), false, batchSize),
        0,
        batchSize);
  }

  // A payload of kMaxPayloadRows rows, the most a decoder takes, every one
  // a null array: its first batch reads back.
  const auto arrays = ROW({"a"}, {ARRAY(BIGINT())});
  const auto mostRows = payload(
      kMaxPayloadRows,
      nullBody({NullTag::kAllNull, NullTag::kAllNull}),
      std::string(1, '\0'),
      {});
  const auto reader =
      test::makeReader(mostRows, arrays, nullptr, pool(), 4096, 1 << 20);
  const auto batch = reader->next();
  ASSERT_NE(batch, nullptr);
  ASSERT_EQ(batch->size(), 4096);
  for (vector_size_t row = 0; row < batch->size(); ++row) {
    ASSERT_TRUE(batch->childAt(0)->isNullAt(row));
  }
}

TEST_F(CellMalformedInputTest, payloadsOfManyRunsAreRead) {
  // A writer under memory pressure adds a run to a partition's payload for
  // every spill that writes some of its cells, however few, and a payload
  // of 66105 runs was seen, more than the 65536 a reader once took. Here
  // as many runs, one DOUBLE row each in its raw stream: every row reads
  // back, in order.
  constexpr uint32_t kRuns = 66'105;
  std::vector<double> values;
  std::vector<std::string> runs;
  for (uint32_t i = 0; i < kRuns; ++i) {
    values.push_back(i * 0.5);
    runs.push_back(storedRun({bytesOf(std::vector<double>{values.back()})}));
  }
  const auto manyRuns =
      payload(kRuns, nullBody({NullTag::kNoNull}), std::string(1, '\0'), runs);
  const auto expected = makeRowVector({makeFlatVector<double>(values)});
  for (const int32_t batchSize : {4096, 7}) {
    SCOPED_TRACE(batchSize);
    test::expectPartitionRows(
        test::rowsIn({expected}),
        read(manyRuns, ROW({"a"}, {DOUBLE()}), false, batchSize),
        0,
        batchSize);
  }
}

} // namespace
} // namespace bytedance::bolt::shuffle::sparksql::cell
