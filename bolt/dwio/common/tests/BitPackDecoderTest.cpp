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

#include "bolt/dwio/common/BitPackDecoder.h"
#include "bolt/common/base/Nulls.h"
#include "bolt/dwio/parquet/reader/RleBpDataDecoder.h"

#include <folly/Random.h>
#include <gtest/gtest.h>
using namespace bytedance::bolt::dwio::common;
using namespace bytedance::bolt;

class BitPackDecoderTest : public testing::Test {
 protected:
  void SetUp() {
    for (int32_t i = 0; i < 100003; i++) {
      auto randomInt = folly::Random::rand64();
      randomInts_.push_back(randomInt);
    }
    populateBitPackedData();
    allRowNumbers_.resize(randomInts_.size());
    std::iota(allRowNumbers_.begin(), allRowNumbers_.end(), 0);
    oddRowNumbers_.resize(randomInts_.size() / 2);
    for (auto i = 0; i < oddRowNumbers_.size(); i++) {
      oddRowNumbers_[i] = i * 2 + 1;
    }
    allRows_ = RowSet(allRowNumbers_);
    oddRows_ = RowSet(oddRowNumbers_);
  }

  void populateBitPackedData() {
    bitPackedData_.resize(33);
    for (auto bitWidth = 1; bitWidth <= 32; ++bitWidth) {
      auto numWords = bits::roundUp(randomInts_.size() * bitWidth, 64) / 64;
      bitPackedData_[bitWidth].resize(numWords);
      auto source = randomInts_.data();
      auto destination =
          reinterpret_cast<uint64_t*>(bitPackedData_[bitWidth].data());
      for (auto i = 0; i < randomInts_.size(); ++i) {
        bits::copyBits(
            source,
            i * sizeof(*source) * 8,
            destination,
            i * bitWidth,
            bitWidth);
      }
    }
  }

  template <typename T, typename U>
  void checkDecodeResult(
      const T* reference,
      RowSet rows,
      int8_t bitWidth,
      const U* result) {
    uint64_t mask = bits::lowMask(bitWidth);
    for (auto i = 0; i < rows.size(); ++i) {
      uint64_t original = reference[rows[i]] & mask;
      ASSERT_EQ(original, result[i])
          << " at " << i << " with bitWidth " << bitWidth;
    }
  }

  template <typename T>
  void testUnpack(uint8_t width, RowSet rows) {
    std::vector<T> result(rows.size());
    int32_t start = 0;

    int32_t batch = 1;
    // Read the encoding in progressively larger batches, each time 3x more than
    // previous.
    auto bits = bitPackedData_[width].data();
    do {
      auto row = rows[start];
      int32_t bit = row * width;
      auto byteOffset = bit / 8;
      auto bitOffset = bit & 7;
      auto numRows = std::min<int32_t>(start + batch, rows.size()) - start;
      auto bitsPointer = reinterpret_cast<const uint64_t*>(
          reinterpret_cast<const char*>(bits) + byteOffset);

      // end is the first unaddressable address after the bit packed data. We
      // set this to be the byte of the last bit field to exercise the safe
      // path.
      auto end = reinterpret_cast<const char*>(bitsPointer) +
          (((start + rows[numRows - 1] - rows[start]) * width) / 8);
      unpack(
          bitsPointer,
          bitOffset,
          RowSet(&rows[start], numRows),
          rows[start],
          width,
          end,
          result.data() + start);
      start += batch;
      batch *= 3;
    } while (start < rows.size());
    checkDecodeResult(randomInts_.data(), rows, width, result.data());
  }

  uint32_t bytes(uint64_t numValues, uint8_t bitWidth) {
    return (numValues * bitWidth + 7) / 8;
  }

  // Tests
  template <typename T>
  void testUnpack(uint8_t bitWidth) {
    auto numValues = randomInts_.size();
    std::vector<T> result(numValues);

    const uint8_t* inputIter =
        reinterpret_cast<const uint8_t*>(bitPackedData_[bitWidth].data());
    T* outputIter = reinterpret_cast<T*>(result.data());
    bytedance::bolt::dwio::common::unpack<T>(
        inputIter, bytes(numValues, bitWidth), numValues, bitWidth, outputIter);

    checkDecodeResult(randomInts_.data(), allRows_, bitWidth, result.data());
  }

  std::vector<uint64_t> randomInts_;

  // All indices into 'randomInts_'.
  std::vector<int32_t> allRowNumbers_;

  // Indices into odd positions in 'randomInts_'.
  std::vector<int32_t> oddRowNumbers_;

  // Array of bit packed representations of randomInts_. The array at index i
  // is packed i bits wide and the values come from the low bits of
  std::vector<std::vector<uint64_t>> bitPackedData_;
  RowSet allRows_;
  RowSet oddRows_;
};

TEST_F(BitPackDecoderTest, allWidths) {
  for (auto width = 0; width < bitPackedData_.size() - 1; ++width) {
    testUnpack<int32_t>(width, allRows_);
    testUnpack<int64_t>(width, allRows_);
    testUnpack<int32_t>(width, oddRows_);
    testUnpack<int64_t>(width, oddRows_);
  }
}

TEST_F(BitPackDecoderTest, uint8AllRows) {
  for (auto width = 1; width <= 8; ++width) {
    testUnpack<uint8_t>(width);
  }
}

TEST_F(BitPackDecoderTest, uint16AllRows) {
  for (auto width = 1; width <= 16; ++width) {
    testUnpack<uint16_t>(width);
  }
}

TEST_F(BitPackDecoderTest, uint32AllRows) {
  for (auto width = 1; width <= 32; ++width) {
    testUnpack<uint32_t>(width);
  }
}

namespace {

template <typename T>
void checkRowSet(
    uint8_t width,
    int32_t offset,
    RowSet rows,
    int32_t bias,
    bool padded) {
  const auto numBits = offset + (rows.back() - bias + 1) * width;
  // Padding makes every row eligible for a full batch. An exact end forces
  // the decoder to hand the last few rows to safeLoadBits.
  std::vector<uint8_t> input((numBits + 7) / 8 + (padded ? 8 : 0));
  for (size_t i = 0; i < input.size(); ++i) {
    input[i] = static_cast<uint8_t>(0x9d + 73 * i);
  }
  constexpr T kSentinel = -1;
  std::vector<T> result(rows.size() + 2, kSentinel);
  unpack(
      reinterpret_cast<const uint64_t*>(input.data()),
      offset,
      rows,
      bias,
      width,
      reinterpret_cast<const char*>(input.data() + input.size()),
      result.data() + 1);
  ASSERT_EQ(result.front(), kSentinel);
  ASSERT_EQ(result.back(), kSentinel);
  for (size_t i = 0; i < rows.size(); ++i) {
    uint64_t expected = 0;
    const auto start = offset + (rows[i] - bias) * width;
    for (int j = 0; j < width; ++j) {
      const auto bit = start + j;
      expected |= uint64_t((input[bit / 8] >> (bit % 8)) & 1) << j;
    }
    ASSERT_EQ(result[i + 1], static_cast<T>(expected))
        << "width=" << static_cast<int>(width) << " offset=" << offset
        << " row=" << rows[i] << " count=" << rows.size()
        << " padded=" << padded;
  }
}

TEST(BitPackRowSetTest, mixedBatchesAndTail) {
  // One consecutive batch followed by a sparse batch and a single row.
  const int32_t rows[] = {
      3, 4, 5, 6, 7, 8, 9, 10, 12, 14, 15, 19, 20, 22, 24, 27, 29};
  for (int width = 0; width <= 25; ++width) {
    for (int offset = 0; offset < 8; ++offset) {
#if XSIMD_WITH_AVX2
      // The AVX2 gather assumes byte alignment for whole-byte widths.
      if (width % 8 == 0 && offset != 0) {
        continue;
      }
#endif
      for (int count : {7, 8, 9, 15, 16, 17}) {
        const RowSet batch(rows, count);
        checkRowSet<int32_t>(width, offset, batch, 3, true);
        checkRowSet<int64_t>(width, offset, batch, 3, true);
#if !XSIMD_WITH_AVX2
        checkRowSet<int16_t>(width, offset, batch, 3, true);
        checkRowSet<__int128_t>(width, offset, batch, 3, true);
#endif
      }
      if (width > 0) {
        checkRowSet<int32_t>(width, offset, RowSet(rows, 17), 3, false);
      }
    }
  }
  for (int width : {56, 57}) {
    checkRowSet<int64_t>(width, 7, RowSet(rows, 17), 3, true);
  }
}

#if !XSIMD_WITH_AVX2
TEST(BitPackRowSetTest, narrowInLaneOrder) {
  const uint16_t input[] = {1,     2, 3,  4,  5,  6,  7, 8, 32767, 32768,
                            65535, 9, 10, 11, 12, 13, 0, 0, 0,     0};
  int32_t rows[16];
  std::iota(rows, rows + 16, 0);
  int16_t result[16];
  unpack(
      reinterpret_cast<const uint64_t*>(input),
      0,
      RowSet(rows, 16),
      0,
      16,
      reinterpret_cast<const char*>(input) + sizeof(input),
      result);
  for (int i = 0; i < 16; ++i) {
    ASSERT_EQ(static_cast<uint16_t>(result[i]), input[i]) << "lane=" << i;
  }
}

TEST(BitPackRowSetTest, largeRowBias) {
  constexpr int32_t kBias = 1 << 29;
  int32_t rows[17];
  for (int i = 0; i < 17; ++i) {
    rows[i] = kBias + 2 * i;
  }
  for (bool padded : {true, false}) {
    checkRowSet<int32_t>(24, 5, RowSet(rows, 17), kBias, padded);
  }
}
#endif

} // namespace
