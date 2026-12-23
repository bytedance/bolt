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

TEST_F(BitPackDecoderTest, wideAndMixedRowsWithBiasAndTail) {
  constexpr int32_t kNumValues = 257;
  std::vector<uint64_t> src(kNumValues);
  for (int32_t i = 0; i < kNumValues; ++i) {
    src[i] = folly::Random::rand64();
  }

  // Mix contiguous runs (>=8), short contiguous runs (4..7), and sparse gaps.
  std::vector<int32_t> mixedRows;
  for (int32_t i = 0; i < 32; ++i) {
    mixedRows.push_back(i);
  }
  for (int32_t i = 34; i < 96; i += 3) {
    mixedRows.push_back(i);
  }
  for (int32_t i = 100; i < 141; ++i) {
    mixedRows.push_back(i);
  }
  for (int32_t i = 143; i < 190; i += 2) {
    mixedRows.push_back(i);
  }
  for (int32_t i = 192; i < kNumValues; ++i) {
    mixedRows.push_back(i);
  }

  // Test all bit widths 0..56 and all starting bit offsets 0..7 with exact tail
  // bufferEnd and non-zero rowBias.
  for (uint8_t width = 0; width <= 56; ++width) {
    const uint64_t mask = bits::lowMask(width);
    for (int32_t startBitOffset = 0; startBitOffset < 8; ++startBitOffset) {
      const size_t totalBits =
          static_cast<size_t>(startBitOffset) + static_cast<size_t>(kNumValues) * width;
      const size_t totalBytes = std::max<size_t>(1, (totalBits + 7) / 8);
      // Exact buffer size (no trailing padding) to stress numSafeRows redzone.
      std::vector<uint8_t> packed(totalBytes, 0);
      if (width > 0) {
        std::vector<uint64_t> tmpWords((totalBytes + 7) / 8, 0);
        for (int32_t i = 0; i < kNumValues; ++i) {
          bits::copyBits(
              src.data(),
              static_cast<uint64_t>(i) * 64,
              tmpWords.data(),
              static_cast<uint64_t>(startBitOffset) + static_cast<uint64_t>(i) * width,
              width);
        }
        std::memcpy(packed.data(), tmpWords.data(), totalBytes);
      }

      const char* bufEnd =
          reinterpret_cast<const char*>(packed.data()) + packed.size();

      // Test full mixedRows with rowBias = 0 and sliced sub-ranges with non-zero rowBias.
      for (int32_t biasIdx : {0, 7, 37, 103}) {
        if (biasIdx >= static_cast<int32_t>(mixedRows.size())) {
          continue;
        }
        const int32_t rowBias = mixedRows[biasIdx];
        const int64_t sliceStartBit =
            static_cast<int64_t>(startBitOffset) + static_cast<int64_t>(rowBias) * width;
        const auto* slicePtr = reinterpret_cast<const uint64_t*>(
            packed.data() + (sliceStartBit >> 3));
        const int32_t sliceBitOffset = static_cast<int32_t>(sliceStartBit & 7);
        RowSet subRows(mixedRows.data() + biasIdx, mixedRows.size() - biasIdx);

        std::vector<int64_t> out64(subRows.size(), -1);
        unpack<int64_t>(
            slicePtr, sliceBitOffset, subRows, rowBias, width, bufEnd, out64.data());
        for (size_t j = 0; j < subRows.size(); ++j) {
          const uint64_t expected = width == 0 ? 0ULL : (src[subRows[j]] & mask);
          ASSERT_EQ(static_cast<int64_t>(expected), out64[j])
              << "int64 width=" << int(width) << " startBit=" << startBitOffset
              << " rowBias=" << rowBias << " j=" << j;
        }

        if (width <= 31) {
          std::vector<int32_t> out32(subRows.size(), -1);
          unpack<int32_t>(
              slicePtr, sliceBitOffset, subRows, rowBias, width, bufEnd, out32.data());
          for (size_t j = 0; j < subRows.size(); ++j) {
            const uint64_t expected = width == 0 ? 0ULL : (src[subRows[j]] & mask);
            ASSERT_EQ(static_cast<int32_t>(expected), out32[j])
                << "int32 width=" << int(width) << " startBit=" << startBitOffset
                << " rowBias=" << rowBias << " j=" << j;
          }
        }
        if (width <= 15) {
          std::vector<int16_t> out16(subRows.size(), -1);
          unpack<int16_t>(
              slicePtr, sliceBitOffset, subRows, rowBias, width, bufEnd, out16.data());
          for (size_t j = 0; j < subRows.size(); ++j) {
            const uint64_t expected = width == 0 ? 0ULL : (src[subRows[j]] & mask);
            ASSERT_EQ(static_cast<int16_t>(expected), out16[j])
                << "int16 width=" << int(width) << " startBit=" << startBitOffset
                << " rowBias=" << rowBias << " j=" << j;
          }
        }
        {
          std::vector<__int128_t> out128(subRows.size(), -1);
          unpack<__int128_t>(
              slicePtr, sliceBitOffset, subRows, rowBias, width, bufEnd, out128.data());
          for (size_t j = 0; j < subRows.size(); ++j) {
            const uint64_t expected = width == 0 ? 0ULL : (src[subRows[j]] & mask);
            ASSERT_EQ(expected, static_cast<uint64_t>(out128[j]))
                << "int128 lo width=" << int(width) << " startBit=" << startBitOffset
                << " rowBias=" << rowBias << " j=" << j;
            ASSERT_EQ(0ULL, static_cast<uint64_t>(static_cast<unsigned __int128>(out128[j]) >> 64))
                << "int128 hi width=" << int(width) << " startBit=" << startBitOffset
                << " rowBias=" << rowBias << " j=" << j;
          }
        }
      }
    }
  }

  // Short (< 8 byte) exact buffers exercising safeLoadBitsFromEnd without end-8 UB.
  for (uint8_t width = 1; width <= 7; ++width) {
    const uint64_t mask = bits::lowMask(width);
    for (int32_t startBitOffset = 0; startBitOffset < 8; ++startBitOffset) {
      constexpr int32_t kShortCount = 5;
      const size_t totalBytes = (startBitOffset + kShortCount * width + 7) / 8;
      ASSERT_LT(totalBytes, sizeof(uint64_t));
      std::vector<uint64_t> tmpWords(2, 0);
      for (int32_t i = 0; i < kShortCount; ++i) {
        bits::copyBits(
            src.data(),
            static_cast<uint64_t>(i) * 64,
            tmpWords.data(),
            static_cast<uint64_t>(startBitOffset) + static_cast<uint64_t>(i) * width,
            width);
      }
      std::vector<uint8_t> shortBuf(totalBytes);
      std::memcpy(shortBuf.data(), tmpWords.data(), totalBytes);
      std::vector<int32_t> shortRows = {0, 1, 2, 4};
      std::vector<int32_t> out32(shortRows.size(), -1);
      unpack<int32_t>(
          reinterpret_cast<const uint64_t*>(shortBuf.data()),
          startBitOffset,
          RowSet(shortRows),
          0,
          width,
          reinterpret_cast<const char*>(shortBuf.data()) + shortBuf.size(),
          out32.data());
      for (size_t j = 0; j < shortRows.size(); ++j) {
        ASSERT_EQ(static_cast<int32_t>(src[shortRows[j]] & mask), out32[j]);
      }
    }
  }
}

TEST_F(BitPackDecoderTest, emptyRowSetGiantBiasAndWideWidths57To63) {
  // 1. Empty RowSet must return cleanly without touching bits or result.
  {
    std::vector<int32_t> emptyRows;
    int16_t out16[1] = {42};
    int32_t out32[1] = {42};
    int64_t out64[1] = {42};
    __int128_t out128[1] = {42};
    for (uint8_t width : {uint8_t(0), uint8_t(1), uint8_t(8), uint8_t(16), uint8_t(56), uint8_t(60)}) {
      unpack<int16_t>(nullptr, 0, RowSet(emptyRows), 0, width, nullptr, out16);
      unpack<int32_t>(nullptr, 0, RowSet(emptyRows), 0, width, nullptr, out32);
      unpack<int64_t>(nullptr, 0, RowSet(emptyRows), 0, width, nullptr, out64);
      unpack<__int128_t>(nullptr, 0, RowSet(emptyRows), 0, width, nullptr, out128);
    }
    EXPECT_EQ(out16[0], 42);
    EXPECT_EQ(out32[0], 42);
    EXPECT_EQ(out64[0], 42);
    EXPECT_EQ(out128[0], 42);
  }

  // 2. Giant logical rowBias (up to 100,000,000 where rowBias * bitWidth > INT32_MAX)
  //    on a short exact buffer (as occurs in RleBpDataDecoder after a huge RLE run).
  for (int32_t rowBias : {1000000, 100000000}) {
    for (uint8_t width : {uint8_t(3), uint8_t(8), uint8_t(13), uint8_t(16), uint8_t(24), uint8_t(31), uint8_t(56), uint8_t(60)}) {
      const uint64_t mask = bits::lowMask(width);
      constexpr int32_t kLocalCount = 24;
      for (int32_t startBitOffset : {0, 3, 7}) {
        const size_t totalBytes =
            (static_cast<size_t>(startBitOffset) + static_cast<size_t>(kLocalCount) * width + 7) / 8;
        std::vector<uint64_t> tmpWords((totalBytes + 7) / 8 + 1, 0);
        for (int32_t i = 0; i < kLocalCount; ++i) {
          bits::copyBits(
              randomInts_.data(),
              static_cast<uint64_t>(i) * 64,
              tmpWords.data(),
              static_cast<uint64_t>(startBitOffset) + static_cast<uint64_t>(i) * width,
              width);
        }
        std::vector<uint8_t> exactBuf(totalBytes);
        std::memcpy(exactBuf.data(), tmpWords.data(), totalBytes);
        const char* bufEnd =
            reinterpret_cast<const char*>(exactBuf.data()) + exactBuf.size();

        // Both contiguous 8+ and sparse rows shifted by giant rowBias.
        std::vector<int32_t> biasedRows = {
            rowBias + 0, rowBias + 1, rowBias + 2, rowBias + 3,
            rowBias + 4, rowBias + 5, rowBias + 6, rowBias + 7,
            rowBias + 8, rowBias + 10, rowBias + 13, rowBias + 15,
            rowBias + 16, rowBias + 17, rowBias + 18, rowBias + 19,
            rowBias + 20, rowBias + 21, rowBias + 22, rowBias + 23};

        std::vector<int64_t> out64(biasedRows.size(), -1);
        unpack<int64_t>(
            reinterpret_cast<const uint64_t*>(exactBuf.data()),
            startBitOffset,
            RowSet(biasedRows),
            rowBias,
            width,
            bufEnd,
            out64.data());
        for (size_t j = 0; j < biasedRows.size(); ++j) {
          const int32_t rel = biasedRows[j] - rowBias;
          ASSERT_EQ(static_cast<int64_t>(randomInts_[rel] & mask), out64[j])
              << "rowBias=" << rowBias << " width=" << int(width)
              << " bitOff=" << startBitOffset << " j=" << j;
        }
        if (width <= 31) {
          std::vector<int32_t> out32(biasedRows.size(), -1);
          unpack<int32_t>(
              reinterpret_cast<const uint64_t*>(exactBuf.data()),
              startBitOffset,
              RowSet(biasedRows),
              rowBias,
              width,
              bufEnd,
              out32.data());
          for (size_t j = 0; j < biasedRows.size(); ++j) {
            const int32_t rel = biasedRows[j] - rowBias;
            ASSERT_EQ(static_cast<int32_t>(randomInts_[rel] & mask), out32[j]);
          }
        }
      }
    }
  }

  // 3. Wide widths 57..63 with all bit offsets 0..7 and exact bufferEnd.
  constexpr int32_t kWideCount = 35;
  std::vector<int32_t> wideRows = {0, 1, 2, 3, 5, 8, 12, 13, 14, 15, 20, 27, 33, 34};
  for (uint8_t width = 57; width <= 63; ++width) {
    const uint64_t mask = bits::lowMask(width);
    for (int32_t startBitOffset = 0; startBitOffset < 8; ++startBitOffset) {
      const size_t totalBytes =
          (static_cast<size_t>(startBitOffset) + static_cast<size_t>(kWideCount) * width + 7) / 8;
      std::vector<uint64_t> tmpWords((totalBytes + 7) / 8 + 1, 0);
      for (int32_t i = 0; i < kWideCount; ++i) {
        bits::copyBits(
            randomInts_.data(),
            static_cast<uint64_t>(i) * 64,
            tmpWords.data(),
            static_cast<uint64_t>(startBitOffset) + static_cast<uint64_t>(i) * width,
            width);
      }
      std::vector<uint8_t> exactBuf(totalBytes);
      std::memcpy(exactBuf.data(), tmpWords.data(), totalBytes);
      const char* bufEnd =
          reinterpret_cast<const char*>(exactBuf.data()) + exactBuf.size();

      std::vector<int64_t> out64(wideRows.size(), -1);
      unpack<int64_t>(
          reinterpret_cast<const uint64_t*>(exactBuf.data()),
          startBitOffset,
          RowSet(wideRows),
          0,
          width,
          bufEnd,
          out64.data());
      std::vector<__int128_t> out128(wideRows.size(), -1);
      unpack<__int128_t>(
          reinterpret_cast<const uint64_t*>(exactBuf.data()),
          startBitOffset,
          RowSet(wideRows),
          0,
          width,
          bufEnd,
          out128.data());
      for (size_t j = 0; j < wideRows.size(); ++j) {
        const uint64_t exp = randomInts_[wideRows[j]] & mask;
        ASSERT_EQ(static_cast<int64_t>(exp), out64[j])
            << "wide int64 width=" << int(width) << " bitOff=" << startBitOffset << " j=" << j;
        ASSERT_EQ(exp, static_cast<uint64_t>(out128[j]));
        ASSERT_EQ(0ULL, static_cast<uint64_t>(static_cast<unsigned __int128>(out128[j]) >> 64));
      }
    }
  }

  // 4. Sequential unpack<uint8_t/uint16_t/uint32_t> must advance BOTH inputBits
  //    and result pointers accurately on exact-sized buffers.
  auto checkSequentialUnpack = [&](auto tag, uint8_t maxWidth) {
    using U = decltype(tag);
    constexpr uint64_t kCount = 24; // 3 groups of 8
    for (uint8_t width = 1; width <= maxWidth; ++width) {
      const uint64_t mask = (width == 32) ? 0xFFFFFFFFULL : bits::lowMask(width);
      const size_t totalBytes = (kCount * width + 7) / 8;
      std::vector<uint64_t> tmpWords((totalBytes + 7) / 8 + 1, 0);
      for (uint64_t i = 0; i < kCount; ++i) {
        bits::copyBits(
            randomInts_.data(), i * 64, tmpWords.data(), i * width, width);
      }
      std::vector<uint8_t> exactBuf(totalBytes);
      std::memcpy(exactBuf.data(), tmpWords.data(), totalBytes);
      std::vector<U> out(kCount, 0);
      const uint8_t* inPtr = exactBuf.data();
      U* outPtr = out.data();
      bytedance::bolt::dwio::common::unpack<U>(
          inPtr, exactBuf.size(), kCount, width, outPtr);
      ASSERT_EQ(inPtr, exactBuf.data() + totalBytes)
          << "inputBits cursor mismatch width=" << int(width);
      ASSERT_EQ(outPtr, out.data() + kCount)
          << "result cursor mismatch width=" << int(width);
      for (uint64_t i = 0; i < kCount; ++i) {
        ASSERT_EQ(static_cast<U>(randomInts_[i] & mask), out[i])
            << "value mismatch width=" << int(width) << " i=" << i;
      }
    }
  };
  checkSequentialUnpack(uint8_t{0}, 8);
  checkSequentialUnpack(uint16_t{0}, 16);
  checkSequentialUnpack(uint32_t{0}, 32);
}

TEST_F(BitPackDecoderTest, rowLessThanBiasWithCompensatingBitOffsetAndUint64Widths0To64) {
  // 1. Legacy public contract: row < rowBias compensated by positive bitOffset
  //    so finalBit = bitOffset + (row - rowBias) * width >= 0 and fits inside buffer.
  for (uint8_t width : {uint8_t(1), uint8_t(3), uint8_t(8), uint8_t(12), uint8_t(16), uint8_t(24), uint8_t(31), uint8_t(56), uint8_t(60), uint8_t(63)}) {
    const uint64_t mask = bits::lowMask(width);
    constexpr int32_t kNumLocal = 32;
    constexpr int32_t kRowBias = 7;
    for (int32_t extraBitOffset : {0, 3, 7}) {
      // Positive bitOffset = kRowBias * width + extraBitOffset so row=0 maps to extraBitOffset >= 0.
      const int32_t bitOffset = kRowBias * static_cast<int32_t>(width) + extraBitOffset;
      const size_t totalBytes =
          (static_cast<size_t>(extraBitOffset) + static_cast<size_t>(kNumLocal) * width + 7) / 8;
      std::vector<uint64_t> tmpWords((totalBytes + 7) / 8 + 1, 0);
      for (int32_t i = 0; i < kNumLocal; ++i) {
        bits::copyBits(
            randomInts_.data(),
            static_cast<uint64_t>(i) * 64,
            tmpWords.data(),
            static_cast<uint64_t>(extraBitOffset) + static_cast<uint64_t>(i) * width,
            width);
      }
      std::vector<uint8_t> exactBuf(totalBytes);
      std::memcpy(exactBuf.data(), tmpWords.data(), totalBytes);
      const char* bufEnd =
          reinterpret_cast<const char*>(exactBuf.data()) + exactBuf.size();

      // Mix rows < rowBias (0..6) AND rows >= rowBias (7..31), contiguous + sparse.
      std::vector<int32_t> rows = {
          0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15, 16, 17, 18, 19, 20, 21, 22, 23, 25, 31};
      std::vector<int64_t> out64(rows.size(), -1);
      unpack<int64_t>(
          reinterpret_cast<const uint64_t*>(exactBuf.data()),
          bitOffset,
          RowSet(rows),
          kRowBias,
          width,
          bufEnd,
          out64.data());
      for (size_t j = 0; j < rows.size(); ++j) {
        ASSERT_EQ(static_cast<int64_t>(randomInts_[rows[j]] & mask), out64[j])
            << "row<bias int64 width=" << int(width) << " extra=" << extraBitOffset << " j=" << j;
      }
      if (width <= 31) {
        std::vector<int32_t> out32(rows.size(), -1);
        unpack<int32_t>(
            reinterpret_cast<const uint64_t*>(exactBuf.data()),
            bitOffset,
            RowSet(rows),
            kRowBias,
            width,
            bufEnd,
            out32.data());
        for (size_t j = 0; j < rows.size(); ++j) {
          ASSERT_EQ(static_cast<int32_t>(randomInts_[rows[j]] & mask), out32[j]);
        }
      }
      if (width <= 15) {
        std::vector<int16_t> out16(rows.size(), -1);
        unpack<int16_t>(
            reinterpret_cast<const uint64_t*>(exactBuf.data()),
            bitOffset,
            RowSet(rows),
            kRowBias,
            width,
            bufEnd,
            out16.data());
        for (size_t j = 0; j < rows.size(); ++j) {
          ASSERT_EQ(static_cast<int16_t>(randomInts_[rows[j]] & mask), out16[j]);
        }
      }
    }
  }

  // 2. Sequential unpack<uint64_t> across ALL widths 0..64 (including 0 and 33..64,
  //    covering 9-byte-spanning fields) and unpack<uint8_t/16/32> at width == 0.
  {
    constexpr uint64_t kCount = 24;
    for (uint8_t width = 0; width <= 64; ++width) {
      const uint64_t mask = (width == 64) ? ~0ULL : bits::lowMask(width);
      const size_t totalBytes = (kCount * width + 7) / 8;
      std::vector<uint8_t> exactBuf(totalBytes, 0);
      if (width > 0) {
        uint64_t bitPos = 0;
        for (uint64_t i = 0; i < kCount; ++i) {
          const uint64_t v = randomInts_[i] & mask;
          for (uint8_t b = 0; b < width; ++b) {
            if ((v >> b) & 1ULL) {
              exactBuf[bitPos >> 3] |= static_cast<uint8_t>(1U << (bitPos & 7));
            }
            ++bitPos;
          }
        }
      }
      std::vector<uint64_t> out(kCount, 0xDEADBEEFULL);
      const uint8_t* inPtr = exactBuf.data();
      uint64_t* outPtr = out.data();
      bytedance::bolt::dwio::common::unpack<uint64_t>(
          inPtr, exactBuf.size(), kCount, width, outPtr);
      ASSERT_EQ(inPtr, exactBuf.data() + totalBytes) << "width=" << int(width);
      ASSERT_EQ(outPtr, out.data() + kCount) << "width=" << int(width);
      for (uint64_t i = 0; i < kCount; ++i) {
        const uint64_t exp = width == 0 ? 0ULL : (randomInts_[i] & mask);
        ASSERT_EQ(exp, out[i]) << "uint64 width=" << int(width) << " i=" << i;
      }
    }

    // Zero bitWidth for uint8_t / uint16_t / uint32_t
    auto checkZero = [](auto tag) {
      using U = decltype(tag);
      uint8_t dummy = 0;
      const uint8_t* inPtr = &dummy;
      std::vector<U> out(16, static_cast<U>(7));
      U* outPtr = out.data();
      bytedance::bolt::dwio::common::unpack<U>(inPtr, 0, 16, 0, outPtr);
      ASSERT_EQ(inPtr, &dummy);
      ASSERT_EQ(outPtr, out.data() + 16);
      for (U v : out) {
        ASSERT_EQ(v, static_cast<U>(0));
      }
    };
    checkZero(uint8_t{0});
    checkZero(uint16_t{0});
    checkZero(uint32_t{0});
  }
}
