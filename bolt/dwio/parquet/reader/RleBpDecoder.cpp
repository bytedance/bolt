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

#include "bolt/dwio/parquet/reader/RleBpDecoder.h"

#include <algorithm>
#include <cstring>
#include <folly/Varint.h>

namespace bytedance::bolt::parquet {

namespace {

// Copies 'numBits' little-endian bits from arbitrarily aligned byte buffer
// 'src' (starting at 'srcBitOffset' in [0, 7]) into aligned 64-bit word array
// 'dst' (starting at 'dstBitOffset'). Never performs unaligned integer pointer
// dereferences and never reads past src + ((srcBitOffset + numBits + 7) >> 3).
void copyBitsByteSafe(
    const char* FOLLY_NONNULL src,
    int32_t srcBitOffset,
    uint64_t* FOLLY_NONNULL dst,
    int32_t dstBitOffset,
    int32_t numBits) {
  BOLT_DCHECK_GE(srcBitOffset, 0);
  BOLT_DCHECK_LT(srcBitOffset, 8);
  BOLT_DCHECK_GE(dstBitOffset, 0);
  BOLT_DCHECK_GE(numBits, 0);

  int32_t remaining = numBits;
  const char* curSrc = src;
  int32_t curSrcBit = srcBitOffset;
  int32_t curDstBit = dstBitOffset;

  while (remaining > 0) {
    const int32_t maxChunk = (curSrcBit == 0) ? 64 : 56;
    const int32_t chunkBits = std::min(remaining, maxChunk);
    const size_t bytesToCopy =
        static_cast<size_t>((curSrcBit + chunkBits + 7) >> 3);
    uint64_t raw = 0;
    std::memcpy(&raw, curSrc, bytesToCopy);
    uint64_t chunk = raw >> curSrcBit;
    if (chunkBits < 64) {
      chunk &= (1ULL << chunkBits) - 1ULL;
    }

    const int32_t wordIdx = curDstBit >> 6;
    const int32_t bitInWord = curDstBit & 63;
    const int32_t lowBits = std::min(chunkBits, 64 - bitInWord);
    const uint64_t lowMask =
        (lowBits == 64) ? ~0ULL : (((1ULL << lowBits) - 1ULL) << bitInWord);
    dst[wordIdx] = (dst[wordIdx] & ~lowMask) | ((chunk << bitInWord) & lowMask);

    if (chunkBits > lowBits) {
      const int32_t highBits = chunkBits - lowBits;
      const uint64_t highMask = (1ULL << highBits) - 1ULL;
      dst[wordIdx + 1] =
          (dst[wordIdx + 1] & ~highMask) | ((chunk >> lowBits) & highMask);
    }

    const int32_t nextSrcBit = curSrcBit + chunkBits;
    curSrc += nextSrcBit >> 3;
    curSrcBit = nextSrcBit & 7;
    curDstBit += chunkBits;
    remaining -= chunkBits;
  }
}

} // namespace

void RleBpDecoder::skip(uint64_t numValues) {
  BOLT_CHECK_EQ(
      numRemainingUnpackedValues_,
      0,
      "RleBpDecoder::skip() cannot be interleaved with buffered next() state");
  while (numValues > 0) {
    if (!remainingValues_) {
      readHeader();
    }
    const uint64_t count = std::min<uint64_t>(numValues, remainingValues_);
    if (!repeating_) {
      const uint64_t numBits =
          static_cast<uint64_t>(bitWidth_) * count +
          static_cast<uint64_t>(bitOffset_);
      checkBitPackedBytesAvailable(numBits);
      bufferStart_ += numBits >> 3;
      bitOffset_ = static_cast<int8_t>(numBits & 7);
    }
    remainingValues_ -= count;
    numValues -= count;
  }
}

void RleBpDecoder::readBits(
    int32_t numValues,
    uint64_t* FOLLY_NONNULL outputBuffer,
    bool* FOLLY_NULLABLE allOnes) {
  BOLT_CHECK_EQ(1, bitWidth_);
  BOLT_CHECK_GE(numValues, 0);
  BOLT_CHECK_EQ(
      numRemainingUnpackedValues_,
      0,
      "RleBpDecoder::readBits() cannot be interleaved with buffered next() state");
  int32_t toRead = numValues;
  int32_t numWritten = 0;
  if (allOnes) {
    // initialize the all ones indicator to false for safety.
    *allOnes = false;
  }
  while (toRead > 0) {
    if (!remainingValues_) {
      readHeader();
    }
    const uint64_t consumed64 =
        std::min<uint64_t>(static_cast<uint64_t>(toRead), remainingValues_);
    const int32_t consumed = static_cast<int32_t>(consumed64);

    if (repeating_) {
      if (allOnes && value_ && toRead == numValues &&
          remainingValues_ >= static_cast<uint64_t>(numValues)) {
        // The whole read is covered by a RLE of ones and 'allOnes' is
        // provided, so we can shortcut the read.
        remainingValues_ -= static_cast<uint64_t>(toRead);
        *allOnes = true;
        return;
      }

      bits::fillBits(
          outputBuffer, numWritten, numWritten + consumed, value_ != 0);
    } else {
      const uint64_t offset =
          static_cast<uint64_t>(bitOffset_) + consumed64;
      checkBitPackedBytesAvailable(offset);
      copyBitsByteSafe(
          bufferStart_, bitOffset_, outputBuffer, numWritten, consumed);
      bufferStart_ += offset >> 3;
      bitOffset_ = static_cast<int8_t>(offset & 7);
    }
    numWritten += consumed;
    toRead -= consumed;
    remainingValues_ -= consumed64;
  }
}

// readHeader() is now inlined in RleBpDecoder.h.

} // namespace bytedance::bolt::parquet
