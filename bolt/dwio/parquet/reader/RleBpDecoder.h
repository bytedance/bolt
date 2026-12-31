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

#include "bolt/common/base/BitUtil.h"
#include "bolt/dwio/common/BitPackDecoder.h"
#include "bolt/dwio/common/DecoderUtil.h"
#include <algorithm>
#include <cstring>
#include <limits>
#include <type_traits>
#include <folly/Varint.h>
namespace bytedance::bolt::parquet {

class RleBpDecoder {
 public:
  RleBpDecoder(
      const char* FOLLY_NONNULL start,
      const char* FOLLY_NONNULL end,
      uint8_t bitWidth)
      : bufferStart_(start),
        bufferEnd_(end),
        bitWidth_(bitWidth),
        byteWidth_(bits::roundUp(bitWidth, 8) / 8),
        bitMask_(
            bitWidth == 64 ? ~0ULL
                           : (bitWidth < 64 ? bits::lowMask(bitWidth) : 0ULL)),
        lastSafeWord_(
            (end >= start &&
             static_cast<size_t>(end - start) >= sizeof(uint64_t))
                ? (end - sizeof(uint64_t))
                : nullptr) {
    BOLT_CHECK_LE(
        bitWidth, 64, "RleBpDecoder supports bitWidth in [0, 64]");
  }

  void skip(uint64_t numValues);

  /// Decode @param numValues unsigned bitWidth_-bit integer values
  /// (bitWidth_ in [0, sizeof(T)*8]) and convert each value via static_cast<T>
  /// into @param outputBuffer. Supports non-bool arithmetic types up to 64 bits.
  ///
  /// State compatibility rules (enforced at runtime):
  /// 1. next<T>() maintains an internal 8-value canonical uint64_t unpack cache
  ///    and requires bit-packed runs to start on 8-value group boundaries
  ///    (bitOffset_ == 0 and remainingValues_ % 8 == 0).
  /// 2. skip(), readBits(), and RleBpDataDecoder::readWithVisitor() require an
  ///    empty unpack cache (numRemainingUnpackedValues_ == 0).
  /// 3. Because cached values are stored canonically as uint64_t and converted
  ///    via static_cast<T> on drain, switching output type T across calls
  ///    (subject to bitWidth_ <= sizeof(T)*8) preserves consistent numeric
  ///    conversion semantics across repeating, aligned, and cached paths.
  template <typename T>
  void next(T* FOLLY_NONNULL& outputBuffer, uint64_t numValues) {
    static_assert(
        std::is_arithmetic_v<T> &&
            !std::is_same_v<std::remove_cv_t<T>, bool> &&
            sizeof(T) <= sizeof(uint64_t),
        "RleBpDecoder::next supports non-bool arithmetic types up to 64 bits");
    BOLT_CHECK_LE(
        static_cast<size_t>(bitWidth_),
        sizeof(T) * 8,
        "RleBpDecoder::next<T>() bitWidth exceeds output element width");
    BOLT_CHECK_EQ(
        bitOffset_,
        0,
        "RleBpDecoder::next() cannot be interleaved with sub-group skip()/readBits()");
    while (numValues > 0) {
      if (numRemainingUnpackedValues_ > 0) {
        const auto numValuesToRead = std::min<uint64_t>(
            numValues, static_cast<uint64_t>(numRemainingUnpackedValues_));
        copyRemainingUnpackedValues(
            outputBuffer, static_cast<int8_t>(numValuesToRead));

        numValues -= numValuesToRead;
      } else {
        if (remainingValues_ == 0) {
          readHeader();
        }

        const uint64_t numValuesToRead64 =
            std::min<uint64_t>(numValues, remainingValues_);
        if (repeating_) {
          const T repeatedVal =
              static_cast<T>(static_cast<uint64_t>(value_));
          std::fill(
              outputBuffer, outputBuffer + numValuesToRead64, repeatedVal);
          outputBuffer += numValuesToRead64;
          remainingValues_ -= numValuesToRead64;
        } else {
          BOLT_CHECK_EQ(
              remainingValues_ & 7ULL,
              0ULL,
              "RleBpDecoder::next() requires group-aligned bit-packed state");
          remainingUnpackedValuesOffset_ = 0;
          // The parquet standard requires the bit packed values are always a
          // multiple of 8. So we read a multiple of 8 values each time.
          const uint64_t alignedValues = numValuesToRead64 & ~7ULL;
          if (alignedValues > 0) {
            checkBitPackedBytesAvailable(
                alignedValues * static_cast<uint64_t>(bitWidth_));
            dwio::common::unpack<T>(
                reinterpret_cast<const uint8_t*&>(bufferStart_),
                remainingBytes(),
                alignedValues,
                bitWidth_,
                reinterpret_cast<T * FOLLY_NONNULL&>(outputBuffer));
            remainingValues_ -= alignedValues;
          }

          // Unpack the next 8 values canonically as uint64_t into
          // remainingUnpackedValues_ so draining to any valid T converts
          // numerically without raw-byte type punning.
          if ((numValuesToRead64 & 7) != 0) {
            BOLT_CHECK_GE(remainingValues_, 8ULL);
            checkBitPackedBytesAvailable(
                8ULL * static_cast<uint64_t>(bitWidth_));
            uint64_t* output = remainingUnpackedValues_;
            dwio::common::unpack<uint64_t>(
                reinterpret_cast<const uint8_t*&>(bufferStart_),
                remainingBytes(),
                8,
                bitWidth_,
                output);
            numRemainingUnpackedValues_ = 8;
            remainingUnpackedValuesOffset_ = 0;

            copyRemainingUnpackedValues(
                outputBuffer, static_cast<int8_t>(numValuesToRead64 & 7));
            remainingValues_ -= 8;
          }
        }

        numValues -= numValuesToRead64;
      }
    }
  }

  /// Copies 'numValues' bits from the encoding into 'outputBuffer',
  /// little-endian. 'outputBuffer' must be properly aligned for uint64_t with
  /// capacity for at least bits::nwords(numValues) 64-bit words; the final
  /// partially written word is read-modify-written (callers should initialize
  /// it if trailing bits beyond 'numValues' will be read). If 'allOnes' is
  /// non-nullptr, this function may check if all the bits are ones, as in a
  /// RLE run of all ones and not copy them into 'outputBuffer' but instead may
  /// set '*allOnes' to true. If allOnes is non-nullptr and not all bits are
  /// ones, then '*allOnes' is set to false and the bits are copied to
  /// 'outputBuffer'.
  void readBits(
      int32_t numValues,
      uint64_t* FOLLY_NONNULL outputBuffer,
      bool* FOLLY_NULLABLE allOnes = nullptr);

 protected:
  FOLLY_ALWAYS_INLINE size_t remainingBytes() const noexcept {
    return bufferStart_ < bufferEnd_
        ? static_cast<size_t>(bufferEnd_ - bufferStart_)
        : 0;
  }

  FOLLY_ALWAYS_INLINE void checkBitPackedBytesAvailable(
      uint64_t numBits) const {
    const uint64_t bytesNeeded = (numBits + 7) >> 3;
    BOLT_CHECK_GE(remainingBytes(), bytesNeeded);
  }

  FOLLY_ALWAYS_INLINE void readHeader() {
    bitOffset_ = 0;
    const size_t avail = remainingBytes();
    const auto* p = reinterpret_cast<const uint8_t*>(bufferStart_);
    uint64_t indicator;
    if (FOLLY_LIKELY(avail >= 1 && p[0] < 0x80)) {
      indicator = p[0];
      bufferStart_ += 1;
    } else if (FOLLY_LIKELY(avail >= 2 && p[1] < 0x80)) {
      indicator = static_cast<uint64_t>(p[0] & 0x7f) |
          (static_cast<uint64_t>(p[1]) << 7);
      bufferStart_ += 2;
    } else {
      auto maxVarIntLen = std::min<size_t>(
          static_cast<size_t>(folly::kMaxVarintLength64), avail);
      folly::ByteRange headerRange(p, p + maxVarIntLen);
      indicator = folly::decodeVarint(headerRange);
      bufferStart_ = reinterpret_cast<const char*>(headerRange.begin());
    }

    // 0 in low bit means repeating.
    repeating_ = (indicator & 1) == 0;
    const uint64_t count64 = indicator >> 1;
    if (repeating_) {
      // Parquet RLE/BP spec restricts repeating run length to [1, INT32_MAX].
      BOLT_CHECK_GT(count64, 0ULL);
      BOLT_CHECK_LE(
          count64, static_cast<uint64_t>(std::numeric_limits<int32_t>::max()));
      const size_t payloadAvail = remainingBytes();
      BOLT_CHECK_GE(payloadAvail, static_cast<size_t>(byteWidth_));
      remainingValues_ = count64;
      // Do not load past buffer end. Use memcpy to avoid unaligned UB.
      if (FOLLY_LIKELY(payloadAvail >= sizeof(uint64_t))) {
        uint64_t raw;
        std::memcpy(&raw, bufferStart_, sizeof(raw));
        value_ = static_cast<int64_t>(raw & bitMask_);
      } else {
        uint64_t raw = 0;
        if (byteWidth_ > 0) {
          std::memcpy(&raw, bufferStart_, static_cast<size_t>(byteWidth_));
        }
        value_ = static_cast<int64_t>(raw & bitMask_);
      }
      bufferStart_ += byteWidth_;
    } else {
      // Bit-packed group count in [1, INT32_MAX / 8] => values <= INT32_MAX.
      BOLT_CHECK_GT(count64, 0ULL);
      BOLT_CHECK_LE(
          count64,
          static_cast<uint64_t>(std::numeric_limits<int32_t>::max() / 8));
      remainingValues_ = count64 * 8;
    }
  }

  template <typename T>
  inline void copyRemainingUnpackedValues(
      T* FOLLY_NONNULL& outputBuffer,
      int8_t numValues) {
    BOLT_CHECK_GE(numValues, 0);
    BOLT_CHECK_LE(numValues, numRemainingUnpackedValues_);

    for (int8_t k = 0; k < numValues; ++k) {
      outputBuffer[k] = static_cast<T>(
          remainingUnpackedValues_[remainingUnpackedValuesOffset_ + k]);
    }

    outputBuffer += numValues;
    numRemainingUnpackedValues_ -= numValues;
    remainingUnpackedValuesOffset_ += numValues;
  }

  const char* FOLLY_NULLABLE bufferStart_;
  const char* FOLLY_NULLABLE bufferEnd_;
  const int8_t bitWidth_;
  const int8_t byteWidth_;
  const uint64_t bitMask_;
  const char* FOLLY_NULLABLE const lastSafeWord_;
  uint64_t remainingValues_{0};
  int64_t value_;
  int8_t bitOffset_{0};
  bool repeating_;

  uint64_t remainingUnpackedValues_[8];
  int8_t remainingUnpackedValuesOffset_{0};
  int8_t numRemainingUnpackedValues_{0};
};

} // namespace bytedance::bolt::parquet
