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
#include "bolt/dwio/common/SelectiveColumnReader.h"
#include "bolt/dwio/parquet/reader/RleBpDecoder.h"
#include "bolt/dwio/parquet/reader/RleBpDataDecoder.h"
#include "bolt/type/filter/FilterBase.h"

#include <arrow/util/rle_encoding.h> // @manual
#include <gtest/gtest.h>

#include <array>
#include <numeric>
#include <random>
using namespace bytedance::bolt;
using namespace bytedance::bolt::dwio::common;

template <typename T>
class RleBpDecoderTest {
 public:
  RleBpDecoderTest() {
    inputValues_.resize(numValues_, 0);
    outputValues_.resize(numValues_, 0);
    encodedValues_.resize(numValues_ * 4, 0);
  }

  RleBpDecoderTest(uint32_t numValues) : numValues_(numValues) {
    BOLT_CHECK(numValues % 8 == 0);

    inputValues_.resize(numValues_, 0);
    outputValues_.resize(numValues_, 0);
    encodedValues_.resize(numValues_ * 4, 0);
  }

  void testDecodeRandomData(uint8_t bitWidth) {
    bitWidth_ = bitWidth;

    populateInputValues();

    testDecode();
  }

  void testDecodeSuppliedData(std::vector<T> inputValues, uint8_t bitWidth) {
    numValues_ = inputValues.size();
    inputValues_ = inputValues;
    bitWidth_ = bitWidth;

    encodeInputValues();
    testDecode();
  }

 private:
  void testDecode() {
    const uint8_t* inputIter = encodedValues_.data();
    T* output = outputValues_.data();
    bytedance::bolt::dwio::common::unpack<T>(
        inputIter, bytes(bitWidth_), numValues_, bitWidth_, output);
    inputIter = encodedValues_.data();
    output = outputValues_.data();
    T* expectedOutput = inputValues_.data();
    for (int i = 0; i < numValues_; i++) {
      ASSERT_EQ(output[i], expectedOutput[i]);
    }
  }

  void populateInputValues() {
    auto maxValue = (1L << bitWidth_) - 1;

    for (auto j = 0; j < numValues_; j++) {
      inputValues_[j] = rand() % maxValue;
    }

    encodeInputValues();
  }

  void encodeInputValues() {
    arrow::util::RleEncoder arrowEncoder(
        reinterpret_cast<uint8_t*>(inputValues_.data()),
        bytes(bitWidth_),
        bitWidth_);

    for (auto i = 0; i < numValues_; i++) {
      arrowEncoder.Put(inputValues_[i]);
    }
    arrowEncoder.Flush();
  }

  uint32_t bytes(uint8_t bitWidth) {
    return (numValues_ * bitWidth + 7) / 8;
  }

  // multiple of 8
  uint32_t numValues_ = 1024;
  std::vector<T> inputValues_;
  std::vector<T> outputValues_;
  std::vector<uint8_t> encodedValues_;
  uint8_t bitWidth_;
};

TEST(RleBpDecoderTest, DISABLED_uint8) {
  RleBpDecoderTest<uint8_t> test(1024);

  test.testDecodeRandomData(1);
  test.testDecodeRandomData(2);
  test.testDecodeRandomData(3);
  test.testDecodeRandomData(4);
  test.testDecodeRandomData(5);
  test.testDecodeRandomData(6);
  test.testDecodeRandomData(7);
  test.testDecodeRandomData(8);
}

TEST(RleBpDecoderTest, DISABLED_uint16) {
  RleBpDecoderTest<uint16_t> test(1024);

  for (uint8_t i = 1; i <= 16; i++) {
    test.testDecodeRandomData(i);
  }
}

TEST(RleBpDecoderTest, DISABLED_uint32) {
  RleBpDecoderTest<uint32_t> test(1024);

  for (uint8_t i = 1; i <= 32; i++) {
    test.testDecodeRandomData(i);
  }
}

TEST(RleBpDecoderTest, DISABLED_allOnes) {
  std::vector<uint8_t> allOnesVector(1024, 1);
  RleBpDecoderTest<uint8_t> test;
  test.testDecodeSuppliedData(allOnesVector, 1);
}

namespace {
class TestableRleBpDecoder : public bytedance::bolt::parquet::RleBpDecoder {
 public:
  using RleBpDecoder::RleBpDecoder;

  void callReadHeader() {
    readHeader();
  }

  bool isRepeating() const {
    return repeating_;
  }
  uint64_t remaining() const {
    return remainingValues_;
  }
  int64_t value() const {
    return value_;
  }
  const char* pos() const {
    return bufferStart_;
  }
};

class TestableRleBpDataDecoder
    : public bytedance::bolt::parquet::RleBpDataDecoder {
 public:
  using RleBpDataDecoder::RleBpDataDecoder;

  int64_t nextValue() {
    if (!remainingValues_) {
      readHeader();
    }
    int64_t v = repeating_ ? value_ : readBitField();
    --remainingValues_;
    return v;
  }

  template <bool hasNulls, typename Visitor>
  void callFastPath(const uint64_t* nulls, Visitor& visitor) {
    fastPath<hasNulls>(nulls, visitor);
  }
};

constexpr int32_t kTestNullSentinel = -999999;

template <bool kDense, bool kBulk = true>
class TestRleVisitor {
 public:
  using DataType = int32_t;
  using FilterType = bytedance::bolt::common::AlwaysTrue;
  using HookType = bytedance::bolt::dwio::common::NoHook;
  static constexpr bool dense = kDense;
  static constexpr bool kHasBulkPath = kBulk;

  TestRleVisitor(
      const std::vector<int32_t>& targetRows,
      std::vector<int32_t>& outValues,
      raw_vector<int32_t>& outerRows,
      raw_vector<int32_t>* innerRows = nullptr,
      std::vector<uint64_t>* outNulls = nullptr,
      bool allowNullsFlag = false)
      : targetRows_(&targetRows),
        activeRows_(targetRows.data(), targetRows.size()),
        outValues_(&outValues),
        outerRows_(&outerRows),
        innerRows_(innerRows ? innerRows : &outerRows),
        outNulls_(outNulls),
        allowNulls_(allowNullsFlag) {}

  // Slow readWithVisitor() interface
  int32_t start() const {
    return (*targetRows_)[0];
  }
  bool allowNulls() const {
    return allowNulls_;
  }
  int32_t processNull(bool& atEndFlag) {
    outValues_->push_back(kTestNullSentinel);
    ++slowIdx_;
    if (slowIdx_ >= targetRows_->size()) {
      atEndFlag = true;
      return 0;
    }
    atEndFlag = false;
    return (*targetRows_)[slowIdx_] - (*targetRows_)[slowIdx_ - 1] - 1;
  }
  int32_t checkAndSkipNulls(const uint64_t*, int32_t, bool&) {
    return 0;
  }
  int32_t process(int64_t value, bool& atEndFlag) {
    outValues_->push_back(static_cast<int32_t>(value));
    ++slowIdx_;
    if (slowIdx_ >= targetRows_->size()) {
      atEndFlag = true;
      return 0;
    }
    atEndFlag = false;
    return (*targetRows_)[slowIdx_] - (*targetRows_)[slowIdx_ - 1] - 1;
  }

  // Fast / bulkScan() interface
  const int32_t* rows() const {
    return activeRows_.data();
  }
  int32_t numRows() const {
    return static_cast<int32_t>(activeRows_.size());
  }
  void setRows(folly::Range<const int32_t*> r) {
    activeRows_ = r;
  }
  int32_t* rawValues(int32_t n) {
    outValues_->resize(static_cast<size_t>(n));
    return outValues_->data();
  }
  int32_t* outputRows(int32_t) {
    return nullptr;
  }
  raw_vector<int32_t>& outerNonNullRows() {
    return *outerRows_;
  }
  raw_vector<int32_t>& innerNonNullRows() {
    return *innerRows_;
  }
  uint64_t* rawNulls(int32_t n) {
    if (!outNulls_) {
      return nullptr;
    }
    outNulls_->assign(static_cast<size_t>((n + 63) / 64), ~0ULL);
    return outNulls_->data();
  }
  void setHasNulls() {}
  void setAllNull(int32_t n) {
    outValues_->assign(static_cast<size_t>(n), kTestNullSentinel);
    if (outNulls_) {
      outNulls_->assign(static_cast<size_t>((n + 63) / 64), 0ULL);
    }
  }
  int32_t numValuesBias() const {
    return 0;
  }
  template <bool, bool, bool scatter>
  void processRle(
      int64_t value,
      int64_t delta,
      int32_t numRowsInRun,
      int32_t,
      const int32_t* scatterRows,
      int32_t*,
      int32_t* values,
      int32_t& numValues) {
    for (int32_t k = 0; k < numRowsInRun; ++k) {
      values[numValues + k] = static_cast<int32_t>(value + delta * k);
    }
    if constexpr (scatter) {
      usedScatter_ = (scatterRows != nullptr);
    }
    numValues += numRowsInRun;
    bulkSeen_ += numRowsInRun;
  }
  template <bool, bool, bool scatter>
  void processRun(
      const int32_t*,
      int32_t numRowsInRun,
      const int32_t* scatterRows,
      int32_t*,
      int32_t*,
      int32_t& numValues) {
    if constexpr (scatter) {
      usedScatter_ = (scatterRows != nullptr);
    }
    numValues += numRowsInRun;
    bulkSeen_ += numRowsInRun;
  }
  bool atEnd() const {
    return bulkSeen_ >= static_cast<int32_t>(activeRows_.size());
  }
  void setNumValues(int32_t n) {
    finalNumValues_ = n;
    if (usedScatter_) {
      std::vector<int32_t> scattered(
          targetRows_->size(), kTestNullSentinel);
      for (size_t k = 0; k < outerRows_->size(); ++k) {
        scattered[static_cast<size_t>((*outerRows_)[k])] = (*outValues_)[k];
      }
      *outValues_ = std::move(scattered);
    }
  }

 private:
  const std::vector<int32_t>* targetRows_;
  folly::Range<const int32_t*> activeRows_;
  std::vector<int32_t>* outValues_;
  raw_vector<int32_t>* outerRows_;
  raw_vector<int32_t>* innerRows_;
  std::vector<uint64_t>* outNulls_;
  bool allowNulls_{false};
  bool usedScatter_{false};
  size_t slowIdx_{0};
  int32_t bulkSeen_{0};
  int32_t finalNumValues_{0};
};

std::vector<uint8_t> encodeVarint(uint64_t v);

void appendRepeatingRun(
    std::vector<uint8_t>& buf,
    uint64_t count,
    uint64_t value,
    uint8_t bitWidth) {
  auto hdr = encodeVarint(count << 1);
  buf.insert(buf.end(), hdr.begin(), hdr.end());
  const size_t byteWidth = (static_cast<size_t>(bitWidth) + 7) / 8;
  for (size_t b = 0; b < byteWidth; ++b) {
    buf.push_back(static_cast<uint8_t>((value >> (b * 8)) & 0xFF));
  }
}

void appendBitPackedRun(
    std::vector<uint8_t>& buf,
    const std::vector<uint64_t>& vals,
    uint8_t bitWidth) {
  ASSERT_EQ(vals.size() % 8, 0U);
  const uint64_t numGroups = vals.size() / 8;
  auto hdr = encodeVarint((numGroups << 1) | 1ULL);
  buf.insert(buf.end(), hdr.begin(), hdr.end());
  const size_t payloadBytes = (vals.size() * bitWidth + 7) / 8;
  const size_t startOff = buf.size();
  buf.resize(startOff + payloadBytes, 0);
  uint64_t bitPos = 0;
  for (uint64_t v : vals) {
    for (uint8_t b = 0; b < bitWidth; ++b) {
      if ((v >> b) & 1ULL) {
        const size_t byteIdx = startOff + static_cast<size_t>(bitPos >> 3);
        buf[byteIdx] |= static_cast<uint8_t>(1U << (bitPos & 7));
      }
      ++bitPos;
    }
  }
}

std::vector<uint8_t> encodeVarint(uint64_t v) {
  std::vector<uint8_t> out;
  while (v >= 0x80) {
    out.push_back(static_cast<uint8_t>((v & 0x7f) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<uint8_t>(v));
  return out;
}
} // namespace

TEST(RleBpDecoderTest, readHeaderFastPathsAndBounds) {
  // 1. 1-byte varint repeating run at exact buffer tail (payloadAvail < 8) with
  //    dirty upper bits in payload byte (bitWidth = 3, bitMask = 0x7).
  {
    std::vector<uint8_t> buf = {static_cast<uint8_t>(10 << 1), 0xFD};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        3);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), 10ULL);
    EXPECT_EQ(dec.value(), 5); // 0xFD & 0x7 == 5
    EXPECT_EQ(dec.pos(), reinterpret_cast<const char*>(buf.data() + buf.size()));
  }

  // 2. 1-byte varint repeating run with >= 8 bytes payloadAvail (memcpy path).
  {
    std::vector<uint8_t> buf = {
        static_cast<uint8_t>(25 << 1), 0xFD, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF, 0x11};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        3);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), 25ULL);
    EXPECT_EQ(dec.value(), 5);
    EXPECT_EQ(dec.pos(), reinterpret_cast<const char*>(buf.data() + 2));
  }

  // 3. 2-byte varint repeating run + 2-byte varint bit-packed run WITH full payload.
  {
    auto buf = encodeVarint(500ULL << 1); // 1000 -> 2-byte varint
    ASSERT_EQ(buf.size(), 2U);
    buf.push_back(0x34);
    buf.push_back(0x12);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        12);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), 500ULL);
    EXPECT_EQ(dec.value(), 0x234);
  }
  {
    // 70 groups (560 values) at bitWidth=1 => 70 payload bytes (2-byte varint header: 141)
    auto buf = encodeVarint((70ULL << 1) | 1ULL);
    ASSERT_EQ(buf.size(), 2U);
    for (int i = 0; i < 70; ++i) {
      buf.push_back(i == 69 ? 0xA5 : 0xFF);
    }
    bytedance::bolt::parquet::RleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    dec.skip(552);
    uint64_t outWord = 0;
    dec.readBits(8, &outWord);
    EXPECT_EQ(outWord & 0xFFULL, 0xA5ULL);
  }

  // 4. 3-byte varint fallback to folly::decodeVarint.
  {
    auto buf = encodeVarint(100000ULL << 1);
    ASSERT_EQ(buf.size(), 3U);
    buf.push_back(0x7F);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        7);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), 100000ULL);
    EXPECT_EQ(dec.value(), 0x7F);
  }

  // 5. bitWidth == 0 (byteWidth == 0) repeating run at exact 1-byte buffer.
  {
    std::vector<uint8_t> buf = {static_cast<uint8_t>(16 << 1)};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        0);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), 16ULL);
    EXPECT_EQ(dec.value(), 0);
  }

  // 6. Empty buffer (start == end) must throw without end-8 or past-the-end UB.
  {
    char dummy = 0;
    TestableRleBpDecoder dec(&dummy, &dummy, 8);
    EXPECT_THROW(dec.callReadHeader(), std::invalid_argument);
  }

  // 7. 1-byte truncated varint (continuation bit set, no second byte).
  {
    std::vector<uint8_t> buf = {0x80};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        8);
    EXPECT_THROW(dec.callReadHeader(), std::invalid_argument);
  }

  // 8. Truncated repeating-run payload (payloadAvail < byteWidth_).
  {
    std::vector<uint8_t> buf = {static_cast<uint8_t>(4 << 1), 0x11};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        16);
    EXPECT_THROW(dec.callReadHeader(), bytedance::bolt::BoltException);
  }

  // 9. Parquet spec repeating-run bounds: 0 rejected, INT32_MAX accepted, INT32_MAX+1 rejected.
  {
    std::vector<uint8_t> buf = {0x00, 0x01};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        8);
    EXPECT_THROW(dec.callReadHeader(), bytedance::bolt::BoltException);
  }
  {
    constexpr uint64_t kMaxI32 = std::numeric_limits<int32_t>::max();
    auto buf = encodeVarint(kMaxI32 << 1);
    buf.push_back(0x2A);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        8);
    dec.callReadHeader();
    EXPECT_TRUE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), kMaxI32);
    EXPECT_EQ(dec.value(), 0x2A);
  }
  {
    constexpr uint64_t kOverI32 =
        static_cast<uint64_t>(std::numeric_limits<int32_t>::max()) + 1ULL;
    auto buf = encodeVarint(kOverI32 << 1);
    buf.push_back(0x01);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        8);
    EXPECT_THROW(dec.callReadHeader(), bytedance::bolt::BoltException);
  }

  // 10. Bit-packed group bounds: 0 rejected, INT32_MAX/8 accepted, INT32_MAX/8 + 1 rejected.
  {
    std::vector<uint8_t> buf = {0x01};
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        8);
    EXPECT_THROW(dec.callReadHeader(), bytedance::bolt::BoltException);
  }
  {
    constexpr uint64_t kMaxGroups =
        static_cast<uint64_t>(std::numeric_limits<int32_t>::max() / 8);
    auto buf = encodeVarint((kMaxGroups << 1) | 1ULL);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    dec.callReadHeader();
    EXPECT_FALSE(dec.isRepeating());
    EXPECT_EQ(dec.remaining(), kMaxGroups * 8);
  }
  {
    constexpr uint64_t kOverGroups =
        static_cast<uint64_t>(std::numeric_limits<int32_t>::max() / 8) + 1ULL;
    auto buf = encodeVarint((kOverGroups << 1) | 1ULL);
    TestableRleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    EXPECT_THROW(dec.callReadHeader(), bytedance::bolt::BoltException);
  }
}

TEST(RleBpDecoderTest, consumerBoundsWideSkipAndDataDecoder) {
  // 1. End-to-end readBits() + skip() across 1-byte and 2-byte headers.
  {
    std::vector<uint8_t> buf;
    auto h1 = encodeVarint(200ULL << 1);
    buf.insert(buf.end(), h1.begin(), h1.end());
    buf.push_back(0x01);
    buf.push_back((1U << 1) | 1U);
    buf.push_back(0xA5);
    buf.push_back(10U << 1);
    buf.push_back(0x00);

    bytedance::bolt::parquet::RleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    dec.skip(196);
    uint64_t outWord = 0;
    dec.readBits(22, &outWord);
    EXPECT_EQ(outWord & ((1ULL << 22) - 1), 0x00000A5FULL);
  }

  // 2. Wide skip(uint64_t) exceeding INT32_MAX across two repeating runs.
  {
    constexpr uint64_t kMaxI32 = std::numeric_limits<int32_t>::max();
    std::vector<uint8_t> buf;
    auto h1 = encodeVarint(kMaxI32 << 1);
    buf.insert(buf.end(), h1.begin(), h1.end());
    buf.push_back(0x00);
    auto h2 = encodeVarint(12ULL << 1);
    buf.insert(buf.end(), h2.begin(), h2.end());
    buf.push_back(0x01);

    bytedance::bolt::parquet::RleBpDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    dec.skip(kMaxI32 + 5ULL);
    uint64_t outWord = 0;
    bool allOnes = false;
    dec.readBits(7, &outWord, &allOnes);
    EXPECT_TRUE(allOnes);
  }

  // 3. Truncated bit-packed payload rejected before readBits() and skip().
  {
    // Claims 2 groups = 16 bits (2 bytes needed), provides only 1 byte.
    std::vector<uint8_t> buf = {static_cast<uint8_t>((2U << 1) | 1U), 0xFF};
    bytedance::bolt::parquet::RleBpDecoder decRead(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    uint64_t outWord = 0;
    EXPECT_THROW(decRead.readBits(16, &outWord), bytedance::bolt::BoltException);

    bytedance::bolt::parquet::RleBpDecoder decSkip(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        1);
    EXPECT_THROW(decSkip.skip(16), bytedance::bolt::BoltException);
  }

  // 4. RleBpDataDecoder short-buffer (<8B) readBitField + truncated bit-packed failure.
  {
    // 1 bit-packed group of 8 x 3-bit values = 3 bytes total (short buffer: 4 bytes!)
    std::vector<uint8_t> buf = {static_cast<uint8_t>((1U << 1) | 1U), 0, 0, 0};
    uint32_t packed = 0;
    const std::array<int64_t, 8> expected = {5, 3, 7, 1, 6, 0, 4, 2};
    for (int i = 0; i < 8; ++i) {
      packed |= static_cast<uint32_t>(expected[i]) << (i * 3);
    }
    buf[1] = static_cast<uint8_t>(packed & 0xFF);
    buf[2] = static_cast<uint8_t>((packed >> 8) & 0xFF);
    buf[3] = static_cast<uint8_t>((packed >> 16) & 0xFF);

    TestableRleBpDataDecoder dec(
        reinterpret_cast<const char*>(buf.data()),
        reinterpret_cast<const char*>(buf.data() + buf.size()),
        3);
    for (int i = 0; i < 8; ++i) {
      EXPECT_EQ(dec.nextValue(), expected[i]) << "at i=" << i;
    }

    // Truncated 3-bit group (only 2 bytes instead of 3): reading 6th value must throw.
    std::vector<uint8_t> truncBuf = {static_cast<uint8_t>((1U << 1) | 1U), buf[1], buf[2]};
    TestableRleBpDataDecoder decTrunc(
        reinterpret_cast<const char*>(truncBuf.data()),
        reinterpret_cast<const char*>(truncBuf.data() + truncBuf.size()),
        3);
    for (int i = 0; i < 5; ++i) {
      EXPECT_EQ(decTrunc.nextValue(), expected[i]);
    }
    EXPECT_THROW(decTrunc.nextValue(), bytedance::bolt::BoltException);
  }
}

TEST(RleBpDecoderTest, nextBatchedWideTypesAndNonMixingContract) {
  // 1. Batched next<uint8_t/uint16_t/uint32_t>() with non-multiple-of-8 batch
  //    sizes across mixed repeating + bit-packed runs (verifies fixed
  //    copyRemainingUnpackedValues byte count and unpackNaive/AVX2 cursors).
  auto runBatchedNext = [](auto tag, const std::vector<uint8_t>& widths) {
    using U = decltype(tag);
    std::mt19937_64 rng(0x123456789ABCDEFULL ^ sizeof(U));
    for (uint8_t width : widths) {
      const uint64_t mask = (width == 32) ? 0xFFFFFFFFULL : bits::lowMask(width);
      std::vector<uint8_t> stream;
      std::vector<U> expected;

      // Run 1: repeating 11 values
      const uint64_t r1Val = rng() & mask;
      appendRepeatingRun(stream, 11, r1Val, width);
      for (int i = 0; i < 11; ++i) {
        expected.push_back(static_cast<U>(r1Val));
      }

      // Run 2: bit-packed 24 values (3 groups of 8)
      std::vector<uint64_t> bp1(24);
      for (auto& v : bp1) {
        v = rng() & mask;
        expected.push_back(static_cast<U>(v));
      }
      appendBitPackedRun(stream, bp1, width);

      // Run 3: repeating 7 values
      const uint64_t r2Val = rng() & mask;
      appendRepeatingRun(stream, 7, r2Val, width);
      for (int i = 0; i < 7; ++i) {
        expected.push_back(static_cast<U>(r2Val));
      }

      // Run 4: bit-packed 16 values (2 groups of 8)
      std::vector<uint64_t> bp2(16);
      for (auto& v : bp2) {
        v = rng() & mask;
        expected.push_back(static_cast<U>(v));
      }
      appendBitPackedRun(stream, bp2, width);

      // Decode in irregular batches forcing partial-cache reuse across runs.
      bytedance::bolt::parquet::RleBpDecoder dec(
          reinterpret_cast<const char*>(stream.data()),
          reinterpret_cast<const char*>(stream.data() + stream.size()),
          width);
      std::vector<U> actual(expected.size(), 0);
      U* outPtr = actual.data();
      const std::array<uint64_t, 9> batches = {3, 10, 5, 1, 13, 6, 7, 9, 4};
      uint64_t totalRead = 0;
      for (uint64_t b : batches) {
        dec.next<U>(outPtr, b);
        totalRead += b;
      }
      ASSERT_EQ(totalRead, expected.size());
      ASSERT_EQ(outPtr, actual.data() + actual.size());
      for (size_t i = 0; i < expected.size(); ++i) {
        ASSERT_EQ(actual[i], expected[i])
            << "sizeof(U)=" << sizeof(U) << " width=" << int(width) << " i=" << i;
      }
    }
  };

  runBatchedNext(uint8_t{0}, {1, 3, 5, 8});
  runBatchedNext(uint16_t{0}, {3, 8, 10, 13, 16});
  runBatchedNext(uint32_t{0}, {5, 11, 16, 20, 27, 32});

  // 2. Non-mixing contract enforcement:
  //    (a) Partial next() leaves cached values => skip() and readBits() throw.
  {
    std::vector<uint8_t> stream;
    appendBitPackedRun(stream, {1, 0, 1, 1, 0, 1, 0, 0}, 1);

    bytedance::bolt::parquet::RleBpDecoder dec1(
        reinterpret_cast<const char*>(stream.data()),
        reinterpret_cast<const char*>(stream.data() + stream.size()),
        1);
    uint8_t tmp[3] = {};
    uint8_t* p = tmp;
    dec1.next<uint8_t>(p, 3);
    EXPECT_THROW(dec1.skip(1), bytedance::bolt::BoltException);

    bytedance::bolt::parquet::RleBpDecoder dec2(
        reinterpret_cast<const char*>(stream.data()),
        reinterpret_cast<const char*>(stream.data() + stream.size()),
        1);
    p = tmp;
    dec2.next<uint8_t>(p, 3);
    uint64_t outWord = 0;
    EXPECT_THROW(dec2.readBits(1, &outWord), bytedance::bolt::BoltException);
  }
  //    (b) Sub-group skip() => next() throws (both non-zero bitOffset_ and
  //        zero bitOffset_ with non-multiple-of-8 remainingValues_ at width=8).
  {
    std::vector<uint8_t> stream3;
    appendBitPackedRun(stream3, {1, 2, 3, 4, 5, 6, 7, 0}, 3);
    bytedance::bolt::parquet::RleBpDecoder dec3(
        reinterpret_cast<const char*>(stream3.data()),
        reinterpret_cast<const char*>(stream3.data() + stream3.size()),
        3);
    dec3.skip(3); // bitOffset_ == 1 != 0
    uint8_t out[5] = {};
    uint8_t* p = out;
    EXPECT_THROW(dec3.next<uint8_t>(p, 5), bytedance::bolt::BoltException);

    std::vector<uint8_t> stream8;
    appendBitPackedRun(stream8, {10, 20, 30, 40, 50, 60, 70, 80}, 8);
    bytedance::bolt::parquet::RleBpDecoder dec8(
        reinterpret_cast<const char*>(stream8.data()),
        reinterpret_cast<const char*>(stream8.data() + stream8.size()),
        8);
    dec8.skip(3); // bitOffset_ == 0, remainingValues_ == 5 (not multiple of 8)
    p = out;
    EXPECT_THROW(dec8.next<uint8_t>(p, 5), bytedance::bolt::BoltException);
  }
}

TEST(RleBpDecoderTest, unalignedReadBits16_32_64_135AndSubByteSkip) {
  // Construct 192 bits of deterministic pattern encoded as 24 groups of 8
  // inside a buffer with explicit odd byte padding (+1, +3) so bufferStart_
  // is deliberately unaligned for uint16/uint32/uint64.
  std::mt19937_64 rng(0xFEEDFACE01020304ULL);
  constexpr int32_t kTotalBits = 192;
  std::vector<uint64_t> bitVals(kTotalBits);
  for (int32_t i = 0; i < kTotalBits; ++i) {
    bitVals[i] = (rng() & 1ULL);
  }

  for (size_t padOffset : {size_t(1), size_t(3)}) {
    std::vector<uint8_t> raw(padOffset, 0xCC);
    appendBitPackedRun(raw, bitVals, 1);

    // 1. Read lengths 16, 32, 64, and 80 (total 192) across aligned/unaligned dst offsets.
    {
      bytedance::bolt::parquet::RleBpDecoder dec(
          reinterpret_cast<const char*>(raw.data() + padOffset),
          reinterpret_cast<const char*>(raw.data() + raw.size()),
          1);
      int32_t cursor = 0;
      for (int32_t len : {16, 32, 64, 80}) {
        std::vector<uint64_t> out((len + 63) / 64, 0xAAAAAAAAAAAAAAAAULL);
        dec.readBits(len, out.data());
        for (int32_t b = 0; b < len; ++b) {
          const uint64_t got = (out[b >> 6] >> (b & 63)) & 1ULL;
          ASSERT_EQ(got, bitVals[cursor + b])
              << "pad=" << padOffset << " len=" << len << " b=" << b;
        }
        cursor += len;
      }
    }

    // 2. Sub-byte skip(5) followed by single 135-bit readBits (crosses 64-bit
    //    word boundaries with non-zero srcBitOffset=5 on unaligned payload).
    {
      bytedance::bolt::parquet::RleBpDecoder dec(
          reinterpret_cast<const char*>(raw.data() + padOffset),
          reinterpret_cast<const char*>(raw.data() + raw.size()),
          1);
      dec.skip(5);
      std::vector<uint64_t> out(3, 0);
      dec.readBits(135, out.data());
      for (int32_t b = 0; b < 135; ++b) {
        const uint64_t got = (out[b >> 6] >> (b & 63)) & 1ULL;
        ASSERT_EQ(got, bitVals[5 + b])
            << "pad=" << padOffset << " sub-byte b=" << b;
      }
    }
  }
}

TEST(RleBpDecoderTest, realDataDecoderReadWithVisitorAndBulkScanMixedRuns) {
  std::mt19937_64 rng(0xCAFEBABE99887766ULL);
  for (uint8_t width : {uint8_t(3), uint8_t(8), uint8_t(13), uint8_t(16), uint8_t(24)}) {
    const uint64_t mask = bits::lowMask(width);

    // Part A: Dense + Sparse mixed stream with moderate repeating + bit-packed runs.
    {
      std::vector<uint8_t> stream;
      std::vector<int32_t> expectedAll;

      const uint64_t rep1 = rng() & mask;
      appendRepeatingRun(stream, 10, rep1, width);
      for (int i = 0; i < 10; ++i) {
        expectedAll.push_back(static_cast<int32_t>(rep1));
      }

      std::vector<uint64_t> bp1(24);
      for (auto& v : bp1) {
        v = rng() & mask;
        expectedAll.push_back(static_cast<int32_t>(v));
      }
      appendBitPackedRun(stream, bp1, width);

      const uint64_t rep2 = rng() & mask;
      appendRepeatingRun(stream, 17, rep2, width);
      for (int i = 0; i < 17; ++i) {
        expectedAll.push_back(static_cast<int32_t>(rep2));
      }

      std::vector<uint64_t> bp2(16);
      for (auto& v : bp2) {
        v = rng() & mask;
        expectedAll.push_back(static_cast<int32_t>(v));
      }
      appendBitPackedRun(stream, bp2, width);

      // 1. Dense read (all 67 rows): public readWithVisitor AND direct fastPath/bulkScan.
      std::vector<int32_t> denseRows(expectedAll.size());
      std::iota(denseRows.begin(), denseRows.end(), 0);
      {
        bytedance::bolt::parquet::RleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<true, true> visitor(denseRows, out, dummy);
        dec.readWithVisitor<false>(nullptr, visitor);
        ASSERT_EQ(out, expectedAll)
            << "dense readWithVisitor width=" << int(width);
      }
      {
        TestableRleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<true, true> visitor(denseRows, out, dummy);
        dec.callFastPath<false>(nullptr, visitor);
        ASSERT_EQ(out, expectedAll)
            << "dense fastPath/bulkScan width=" << int(width);
      }

      // 2. Sparse read crossing all 4 runs: public readWithVisitor (bulk on AVX2),
      //    direct fastPath/bulkScan (bulk on ALL archs), and slow path (kBulk=false).
      std::vector<int32_t> sparseRows = {
          0, 3, 9, 10, 11, 12, 13, 14, 15, 16, 17, 21, 33, 34, 45, 51, 52, 55, 60, 66};
      std::vector<int32_t> expectedSparse;
      for (int32_t r : sparseRows) {
        expectedSparse.push_back(expectedAll[r]);
      }
      {
        bytedance::bolt::parquet::RleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<false, true> visitor(sparseRows, out, dummy);
        dec.readWithVisitor<false>(nullptr, visitor);
        ASSERT_EQ(out, expectedSparse)
            << "sparse readWithVisitor width=" << int(width);
      }
      {
        TestableRleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<false, true> visitor(sparseRows, out, dummy);
        dec.callFastPath<false>(nullptr, visitor);
        ASSERT_EQ(out, expectedSparse)
            << "sparse fastPath/bulkScan width=" << int(width);
      }
      {
        bytedance::bolt::parquet::RleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<false, false> visitor(sparseRows, out, dummy);
        dec.readWithVisitor<false>(nullptr, visitor);
        ASSERT_EQ(out, expectedSparse)
            << "sparse slow readWithVisitor width=" << int(width);
      }
    }

    // Part B: Giant 1,000,000-row repeating run followed by a tiny 16-value
    //         bit-packed run (logical currentRow bias == 1,000,000 >> physical
    //         buffer bytes!). Directly exercises processRun -> BitPackDecoder::unpack
    //         without bits-pointer rewind UB.
    {
      constexpr int32_t kGiantRle = 1000000;
      std::vector<uint8_t> stream;
      const uint64_t repVal = rng() & mask;
      appendRepeatingRun(stream, kGiantRle, repVal, width);

      std::vector<uint64_t> bpTail(16);
      for (auto& v : bpTail) {
        v = rng() & mask;
      }
      appendBitPackedRun(stream, bpTail, width);

      std::vector<int32_t> targetRows = {
          0, 500000, kGiantRle - 1,
          kGiantRle + 0, kGiantRle + 1, kGiantRle + 2, kGiantRle + 3,
          kGiantRle + 4, kGiantRle + 5, kGiantRle + 6, kGiantRle + 7,
          kGiantRle + 9, kGiantRle + 12, kGiantRle + 15};
      std::vector<int32_t> expected;
      for (int32_t r : targetRows) {
        expected.push_back(
            r < kGiantRle ? static_cast<int32_t>(repVal)
                          : static_cast<int32_t>(bpTail[r - kGiantRle]));
      }

      {
        TestableRleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<false, true> visitor(targetRows, out, dummy);
        dec.callFastPath<false>(nullptr, visitor);
        ASSERT_EQ(out, expected)
            << "giant RLE + BP fastPath/bulkScan width=" << int(width);
      }
      {
        bytedance::bolt::parquet::RleBpDataDecoder dec(
            reinterpret_cast<const char*>(stream.data()),
            reinterpret_cast<const char*>(stream.data() + stream.size()),
            width);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<false, true> visitor(targetRows, out, dummy);
        dec.readWithVisitor<false>(nullptr, visitor);
        ASSERT_EQ(out, expected)
            << "giant RLE + BP readWithVisitor width=" << int(width);
      }
    }
  }
}

TEST(RleBpDecoderTest, nextUint64WideWidths0To64AndValidation) {
  std::mt19937_64 rng(0x9876543210FEDCBAULL);

  // 1. next<uint64_t>() across widths 0, 1, 17, 32, 33, 45, 57, 63, 64 in both
  //    aligned and irregular non-multiple-of-8 batches across mixed runs.
  for (uint8_t width : {uint8_t(0), uint8_t(1), uint8_t(17), uint8_t(32), uint8_t(33), uint8_t(45), uint8_t(57), uint8_t(63), uint8_t(64)}) {
    const uint64_t mask = (width == 64) ? ~0ULL : bits::lowMask(width);
    std::vector<uint8_t> stream;
    std::vector<uint64_t> expected;

    // Run 1: repeating 9 values
    const uint64_t r1 = width == 0 ? 0ULL : (rng() & mask);
    appendRepeatingRun(stream, 9, r1, width);
    for (int i = 0; i < 9; ++i) {
      expected.push_back(r1);
    }

    // Run 2: bit-packed 24 values (3 groups of 8)
    std::vector<uint64_t> bp1(24);
    for (auto& v : bp1) {
      v = width == 0 ? 0ULL : (rng() & mask);
      expected.push_back(v);
    }
    appendBitPackedRun(stream, bp1, width);

    // Run 3: repeating 5 values
    const uint64_t r2 = width == 0 ? 0ULL : (rng() & mask);
    appendRepeatingRun(stream, 5, r2, width);
    for (int i = 0; i < 5; ++i) {
      expected.push_back(r2);
    }

    // Run 4: bit-packed 16 values (2 groups of 8)
    std::vector<uint64_t> bp2(16);
    for (auto& v : bp2) {
      v = width == 0 ? 0ULL : (rng() & mask);
      expected.push_back(v);
    }
    appendBitPackedRun(stream, bp2, width);

    bytedance::bolt::parquet::RleBpDecoder dec(
        reinterpret_cast<const char*>(stream.data()),
        reinterpret_cast<const char*>(stream.data() + stream.size()),
        width);
    std::vector<uint64_t> actual(expected.size(), 0x5555555555555555ULL);
    uint64_t* outPtr = actual.data();
    for (uint64_t b : {3ULL, 11ULL, 5ULL, 1ULL, 13ULL, 9ULL, 8ULL, 4ULL}) {
      dec.next<uint64_t>(outPtr, b);
    }
    ASSERT_EQ(outPtr, actual.data() + actual.size());
    for (size_t i = 0; i < expected.size(); ++i) {
      ASSERT_EQ(actual[i], expected[i])
          << "next<uint64_t> width=" << int(width) << " i=" << i;
    }
  }

  // 2. Zero-width repeating + bit-packed runs for uint8_t / uint16_t / uint32_t.
  auto checkZeroWidthNext = [](auto tag) {
    using U = decltype(tag);
    std::vector<uint8_t> stream;
    appendRepeatingRun(stream, 6, 0, 0);
    appendBitPackedRun(stream, std::vector<uint64_t>(16, 0), 0);
    bytedance::bolt::parquet::RleBpDecoder dec(
        reinterpret_cast<const char*>(stream.data()),
        reinterpret_cast<const char*>(stream.data() + stream.size()),
        0);
    std::vector<U> out(22, static_cast<U>(9));
    U* p = out.data();
    dec.next<U>(p, 5);
    dec.next<U>(p, 7);
    dec.next<U>(p, 10);
    ASSERT_EQ(p, out.data() + 22);
    for (U v : out) {
      ASSERT_EQ(v, static_cast<U>(0));
    }
  };
  checkZeroWidthNext(uint8_t{0});
  checkZeroWidthNext(uint16_t{0});
  checkZeroWidthNext(uint32_t{0});

  // 3. Runtime rejection: bitWidth > 64 in ctor, next<uint8_t> on width > 8,
  //    and switching T size while unpack cache is non-empty.
  {
    uint8_t dummy[8] = {};
    EXPECT_THROW(
        bytedance::bolt::parquet::RleBpDecoder(
            reinterpret_cast<const char*>(dummy),
            reinterpret_cast<const char*>(dummy + sizeof(dummy)),
            65),
        bytedance::bolt::BoltException);

    std::vector<uint8_t> stream12;
    appendRepeatingRun(stream12, 8, 0xABC, 12);
    bytedance::bolt::parquet::RleBpDecoder dec12(
        reinterpret_cast<const char*>(stream12.data()),
        reinterpret_cast<const char*>(stream12.data() + stream12.size()),
        12);
    uint8_t out8[4] = {};
    uint8_t* p8 = out8;
    EXPECT_THROW(dec12.next<uint8_t>(p8, 4), bytedance::bolt::BoltException);

    // Same-width cross-representation (uint32_t -> float) while cache is non-empty:
    // packed integer 1 must yield 1.0f (0x1p+0), NOT raw-byte punned 0x1p-149!
    {
      std::vector<uint8_t> streamOnes;
      appendBitPackedRun(streamOnes, {1, 1, 1, 1, 1, 1, 1, 1}, 5);
      bytedance::bolt::parquet::RleBpDecoder decMixed(
          reinterpret_cast<const char*>(streamOnes.data()),
          reinterpret_cast<const char*>(streamOnes.data() + streamOnes.size()),
          5);
      uint32_t firstU32[3] = {};
      uint32_t* pu = firstU32;
      decMixed.next<uint32_t>(pu, 3);
      float restF[5] = {};
      float* pf = restF;
      decMixed.next<float>(pf, 5);

      bytedance::bolt::parquet::RleBpDecoder decAllFloat(
          reinterpret_cast<const char*>(streamOnes.data()),
          reinterpret_cast<const char*>(streamOnes.data() + streamOnes.size()),
          5);
      float allF[8] = {};
      float* paf = allF;
      decAllFloat.next<float>(paf, 8);

      for (int k = 0; k < 3; ++k) {
        EXPECT_EQ(firstU32[k], 1U);
      }
      for (int k = 0; k < 5; ++k) {
        EXPECT_EQ(restF[k], 1.0f);
        EXPECT_EQ(restF[k], allF[3 + k]);
      }
    }

    // Cross-width (uint16_t -> uint32_t) and signed/float switches mid-cache
    // on distinct values {1..8} plus bitWidth=64 uint64_t -> double across
    // repeating + bit-packed runs (including UINT64_MAX).
    {
      std::vector<uint8_t> stream5;
      appendBitPackedRun(stream5, {1, 2, 3, 4, 5, 6, 7, 8}, 5);
      bytedance::bolt::parquet::RleBpDecoder dec5(
          reinterpret_cast<const char*>(stream5.data()),
          reinterpret_cast<const char*>(stream5.data() + stream5.size()),
          5);
      uint16_t out16[2] = {};
      uint16_t* p16 = out16;
      dec5.next<uint16_t>(p16, 2);
      int32_t outI32[3] = {};
      int32_t* pi32 = outI32;
      dec5.next<int32_t>(pi32, 3);
      float outF[3] = {};
      float* pf = outF;
      dec5.next<float>(pf, 3);
      EXPECT_EQ(out16[0], 1U);
      EXPECT_EQ(out16[1], 2U);
      EXPECT_EQ(outI32[0], 3);
      EXPECT_EQ(outI32[1], 4);
      EXPECT_EQ(outI32[2], 5);
      EXPECT_EQ(outF[0], 6.0f);
      EXPECT_EQ(outF[1], 7.0f);
      EXPECT_EQ(outF[2], 8.0f);
    }
    {
      constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
      std::vector<uint8_t> stream64;
      appendRepeatingRun(stream64, 3, kMaxU64, 64);
      appendBitPackedRun(
          stream64, {kMaxU64, 1ULL, 42ULL, kMaxU64, 0ULL, 7ULL, 9ULL, 11ULL}, 64);
      bytedance::bolt::parquet::RleBpDecoder dec64(
          reinterpret_cast<const char*>(stream64.data()),
          reinterpret_cast<const char*>(stream64.data() + stream64.size()),
          64);
      double repD[3] = {};
      double* prd = repD;
      dec64.next<double>(prd, 3);
      uint64_t bpU[2] = {};
      uint64_t* pbu = bpU;
      dec64.next<uint64_t>(pbu, 2);
      double bpD[6] = {};
      double* pbd = bpD;
      dec64.next<double>(pbd, 6);
      EXPECT_EQ(repD[0], static_cast<double>(kMaxU64));
      EXPECT_EQ(repD[2], static_cast<double>(kMaxU64));
      EXPECT_EQ(bpU[0], kMaxU64);
      EXPECT_EQ(bpU[1], 1ULL);
      EXPECT_EQ(bpD[0], 42.0);
      EXPECT_EQ(bpD[1], static_cast<double>(kMaxU64));
      EXPECT_EQ(bpD[2], 0.0);
      EXPECT_EQ(bpD[5], 11.0);
    }
  }
}

TEST(RleBpDecoderTest, dataDecoderMultiBatchResumeAcrossRuns) {
  // Part 1: Dense non-null multi-batch resume on the SAME RleBpDataDecoder
  // instance across repeating + bit-packed run boundaries.
  std::mt19937_64 rng(0x55AA33CC11223344ULL);
  for (uint8_t width : {uint8_t(3), uint8_t(11), uint8_t(16)}) {
    const uint64_t mask = bits::lowMask(width);
    std::vector<uint8_t> stream;
    std::vector<int32_t> expected;
    const uint64_t r1 = rng() & mask;
    appendRepeatingRun(stream, 12, r1, width);
    for (int i = 0; i < 12; ++i) expected.push_back(static_cast<int32_t>(r1));
    std::vector<uint64_t> bp1(24);
    for (auto& v : bp1) { v = rng() & mask; expected.push_back(static_cast<int32_t>(v)); }
    appendBitPackedRun(stream, bp1, width);
    const uint64_t r2 = rng() & mask;
    appendRepeatingRun(stream, 10, r2, width);
    for (int i = 0; i < 10; ++i) expected.push_back(static_cast<int32_t>(r2));
    std::vector<uint64_t> bp2(16);
    for (auto& v : bp2) { v = rng() & mask; expected.push_back(static_cast<int32_t>(v)); }
    appendBitPackedRun(stream, bp2, width);

    // Resume across 4 sequential batches on ONE decoder (both readWithVisitor and fastPath).
    const std::array<int32_t, 4> batchSizes = {7, 13, 19, 23}; // sum = 62
    {
      bytedance::bolt::parquet::RleBpDataDecoder dec(
          reinterpret_cast<const char*>(stream.data()),
          reinterpret_cast<const char*>(stream.data() + stream.size()),
          width);
      int32_t base = 0;
      for (int32_t bsz : batchSizes) {
        std::vector<int32_t> rows(bsz);
        std::iota(rows.begin(), rows.end(), 0);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<true, true> v(rows, out, dummy);
        dec.readWithVisitor<false>(nullptr, v);
        std::vector<int32_t> expSlice(
            expected.begin() + base, expected.begin() + base + bsz);
        ASSERT_EQ(out, expSlice) << "resume readWithVisitor width=" << int(width) << " base=" << base;
        base += bsz;
      }
    }
    {
      TestableRleBpDataDecoder dec(
          reinterpret_cast<const char*>(stream.data()),
          reinterpret_cast<const char*>(stream.data() + stream.size()),
          width);
      int32_t base = 0;
      for (int32_t bsz : batchSizes) {
        std::vector<int32_t> rows(bsz);
        std::iota(rows.begin(), rows.end(), 0);
        std::vector<int32_t> out;
        raw_vector<int32_t> dummy;
        TestRleVisitor<true, true> v(rows, out, dummy);
        dec.callFastPath<false>(nullptr, v);
        std::vector<int32_t> expSlice(
            expected.begin() + base, expected.begin() + base + bsz);
        ASSERT_EQ(out, expSlice) << "resume fastPath width=" << int(width) << " base=" << base;
        base += bsz;
      }
    }
  }

  // Part 2: Sparse non-null AND nullable (dense + sparse, including an all-null
  // batch) multi-batch incremental resume on ONE RleBpDataDecoder across mixed
  // repeating + bit-packed runs (both readWithVisitor and fastPath/bulkScan).
  for (uint8_t width : {uint8_t(3), uint8_t(11), uint8_t(16)}) {
    const uint64_t mask = bits::lowMask(width);
    std::vector<uint8_t> stream;
    std::vector<int32_t> encodedNonNulls;
    const uint64_t r1 = rng() & mask;
    appendRepeatingRun(stream, 12, r1, width);
    for (int i = 0; i < 12; ++i) encodedNonNulls.push_back(static_cast<int32_t>(r1));
    std::vector<uint64_t> bp1(24);
    for (auto& v : bp1) { v = rng() & mask; encodedNonNulls.push_back(static_cast<int32_t>(v)); }
    appendBitPackedRun(stream, bp1, width);
    const uint64_t r2 = rng() & mask;
    appendRepeatingRun(stream, 10, r2, width);
    for (int i = 0; i < 10; ++i) encodedNonNulls.push_back(static_cast<int32_t>(r2));
    std::vector<uint64_t> bp2(16);
    for (auto& v : bp2) { v = rng() & mask; encodedNonNulls.push_back(static_cast<int32_t>(v)); }
    appendBitPackedRun(stream, bp2, width);

    // 2A. Sparse non-null multi-batch resume (3 sparse batches across all 4 runs)
    struct SparseBatch {
      int32_t totalRows;
      std::vector<int32_t> selected;
    };
    const std::vector<SparseBatch> sparseBatches = {
        {18, {0, 2, 11, 12, 15, 17}},
        {22, {1, 4, 8, 12, 17, 21}},
        {22, {0, 3, 7, 13, 18, 21}},
    };
    for (bool useDirectFastPath : {false, true}) {
      TestableRleBpDataDecoder dec(
          reinterpret_cast<const char*>(stream.data()),
          reinterpret_cast<const char*>(stream.data() + stream.size()),
          width);
      int32_t encCursor = 0;
      for (const auto& b : sparseBatches) {
        std::vector<int32_t> out;
        raw_vector<int32_t> outerRows;
        TestRleVisitor<false, true> v(b.selected, out, outerRows);
        if (useDirectFastPath) {
          dec.callFastPath<false>(nullptr, v);
        } else {
          dec.readWithVisitor<false>(nullptr, v);
        }
        // Advance past any unselected tail rows of this batch (here last selected == totalRows-1).
        const int32_t trailing = b.totalRows - (b.selected.back() + 1);
        if (trailing > 0) {
          dec.skip<false>(trailing, 0, nullptr);
        }
        std::vector<int32_t> expected;
        for (int32_t r : b.selected) {
          expected.push_back(encodedNonNulls[static_cast<size_t>(encCursor + r)]);
        }
        ASSERT_EQ(out, expected)
            << "sparse resume width=" << int(width) << " fast=" << useDirectFastPath;
        encCursor += b.totalRows;
      }
    }

    // 2B. Nullable (hasNulls=true) multi-batch resume: dense-nullable + all-null + sparse-nullable
    struct NullableBatch {
      int32_t totalRows;
      std::vector<bool> isNonNull; // size == totalRows
      std::vector<int32_t> selected;
      bool dense;
    };
    const std::vector<NullableBatch> nullBatches = {
        // Batch 0 (dense, 16 rows, 10 non-nulls, 6 nulls)
        {16,
         {true, false, true, true, false, true, true, false,
          true, true, false, false, true, true, false, true},
         {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
         true},
        // Batch 1 (all-null, 8 rows, 0 non-nulls)
        {8,
         {false, false, false, false, false, false, false, false},
         {0, 1, 2, 3, 4, 5, 6, 7},
         true},
        // Batch 2 (sparse, 20 rows, 13 non-nulls, 7 nulls, selected mixes null & non-null)
        {20,
         {false, true, true, false, true, true, true, false, true, false,
          true, true, false, true, true, false, true, true, false, true},
         {0, 1, 3, 4, 6, 7, 10, 12, 13, 16, 18, 19},
         false},
        // Batch 3 (sparse, 24 rows, 16 non-nulls, crosses remaining bit-packed runs)
        {24,
         {true, true, false, true, false, true, true, true, false, true, true, false,
          true, false, true, true, false, true, true, false, true, true, false, true},
         {0, 2, 3, 5, 8, 10, 12, 14, 17, 19, 21, 23},
         false},
    };
    for (bool useDirectFastPath : {false, true}) {
      TestableRleBpDataDecoder dec(
          reinterpret_cast<const char*>(stream.data()),
          reinterpret_cast<const char*>(stream.data() + stream.size()),
          width);
      int32_t encCursor = 0;
      for (size_t bi = 0; bi < nullBatches.size(); ++bi) {
        const auto& b = nullBatches[bi];
        std::vector<uint64_t> nulls((b.totalRows + 63) / 64, 0ULL);
        std::vector<int32_t> batchOuterVal(static_cast<size_t>(b.totalRows), kTestNullSentinel);
        for (int32_t r = 0; r < b.totalRows; ++r) {
          if (b.isNonNull[static_cast<size_t>(r)]) {
            bits::setBit(nulls.data(), r, bits::kNotNull);
            batchOuterVal[static_cast<size_t>(r)] =
                encodedNonNulls[static_cast<size_t>(encCursor++)];
          } else {
            bits::setBit(nulls.data(), r, bits::kNull);
          }
        }
        std::vector<int32_t> expected;
        for (int32_t r : b.selected) {
          expected.push_back(batchOuterVal[static_cast<size_t>(r)]);
        }

        std::vector<int32_t> out;
        raw_vector<int32_t> outerRows;
        raw_vector<int32_t> innerRows;
        std::vector<uint64_t> outNulls;
        if (b.dense) {
          TestRleVisitor<true, true> v(
              b.selected, out, outerRows, &innerRows, &outNulls, /*allowNulls=*/true);
          if (useDirectFastPath) {
            dec.callFastPath<true>(nulls.data(), v);
          } else {
            dec.readWithVisitor<true>(nulls.data(), v);
          }
        } else {
          TestRleVisitor<false, true> v(
              b.selected, out, outerRows, &innerRows, &outNulls, /*allowNulls=*/true);
          if (useDirectFastPath) {
            dec.callFastPath<true>(nulls.data(), v);
          } else {
            dec.readWithVisitor<true>(nulls.data(), v);
          }
        }
        ASSERT_EQ(out, expected)
            << "nullable resume width=" << int(width) << " batch=" << bi
            << " fast=" << useDirectFastPath;
      }
    }
  }
}
