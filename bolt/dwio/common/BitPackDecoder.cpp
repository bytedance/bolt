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

#include <algorithm>
#include <cstring>
#include <limits>
#if defined(__ARM_FEATURE_SVE) && defined(__aarch64__)
#include <arm_sve.h>
#endif

namespace bytedance::bolt::dwio::common {

using int128_t = __int128_t;

namespace {

FOLLY_ALWAYS_INLINE uint64_t loadU64Unaligned(const char* p) noexcept {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

// Loads 64 little-endian bits starting at bit position 'bitPos' from
// 'baseBytes' without unaligned pointer dereferences. Caller guarantees
// 8 readable bytes at baseBytes + (bitPos >> 3), and 9 if (bitPos & 7) != 0.
FOLLY_ALWAYS_INLINE uint64_t
load64BitsUnaligned(const char* baseBytes, uint64_t bitPos) noexcept {
  const uint64_t byte = bitPos >> 3;
  const uint32_t shift = static_cast<uint32_t>(bitPos & 7);
  const uint64_t lo = loadU64Unaligned(baseBytes + byte);
  if (FOLLY_LIKELY(shift == 0)) {
    return lo;
  }
  const uint8_t hi = static_cast<uint8_t>(baseBytes[byte + sizeof(uint64_t)]);
  return (lo >> shift) | (static_cast<uint64_t>(hi) << (64 - shift));
}

// Loads 'bitWidth' (1..64) little-endian bits starting at bit position 'bitPos'
// reading strictly the minimum bytes spanned by [bitPos, bitPos + bitWidth),
// respecting exact buffer ends with zero over-read and zero unaligned loads.
FOLLY_ALWAYS_INLINE uint64_t loadExactWideBits(
    const char* baseBytes,
    uint64_t bitPos,
    uint8_t bitWidth,
    uint64_t mask) noexcept {
  const uint64_t byte = bitPos >> 3;
  const uint32_t shift = static_cast<uint32_t>(bitPos & 7);
  const size_t totalBytes =
      static_cast<size_t>((shift + static_cast<uint32_t>(bitWidth) + 7U) >> 3);
  uint64_t lo = 0;
  std::memcpy(
      &lo, baseBytes + byte, std::min<size_t>(sizeof(uint64_t), totalBytes));
  uint64_t val = lo >> shift;
  if (totalBytes > sizeof(uint64_t)) {
    const uint8_t hi = static_cast<uint8_t>(baseBytes[byte + sizeof(uint64_t)]);
    val |= static_cast<uint64_t>(hi) << (64 - shift);
  }
  return val & mask;
}

} // namespace

#if XSIMD_WITH_AVX2

namespace {

template <int8_t i>
auto as4x64(__m256i x) {
  return _mm256_cvtepu32_epi64(_mm256_extracti128_si256(x, i));
}

template <typename T>
void store8Ints(__m256i eightInts, int32_t i, T* FOLLY_NONNULL result) {
  static_assert(
      sizeof(T) == 4 || sizeof(T) == 8,
      "AVX2 store8Ints only supports 32-bit and 64-bit output elements");
  if constexpr (sizeof(T) == 4) {
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(result + i), eightInts);
  } else {
    _mm256_storeu_si256(
        reinterpret_cast<__m256i*>(result + i), as4x64<0>(eightInts));
    _mm256_storeu_si256(
        reinterpret_cast<__m256i*>(result + i + 4), as4x64<1>(eightInts));
  }
}

template <uint8_t width>
FOLLY_ALWAYS_INLINE __m256i gather8Sparse(
    const char* baseBytes,
    int32_t bitOffset,
    int32_t rowBias,
    const int32_t* rows,
    int32_t i,
    __m256i masks) {
  const __m256i kMultipliers = _mm256_setr_epi32(256, 128, 64, 32, 16, 8, 4, 2);
  const __m256i rowsVec =
      _mm256_loadu_si256(reinterpret_cast<const __m256i*>(rows + i));
  const __m256i relRows = _mm256_sub_epi32(rowsVec, _mm256_set1_epi32(rowBias));
  const __m256i indices = _mm256_add_epi32(
      _mm256_mullo_epi32(relRows, _mm256_set1_epi32(width)),
      _mm256_set1_epi32(bitOffset));
  __m256i multipliers;
  if constexpr (width % 8 != 0) {
    multipliers = _mm256_permutevar8x32_epi32(
        kMultipliers, _mm256_and_si256(indices, _mm256_set1_epi32(7)));
  }
  const __m256i byteIndices = _mm256_srli_epi32(indices, 3);
  __m256i data = _mm256_i32gather_epi32(
      reinterpret_cast<const int*>(baseBytes), byteIndices, 1);
  if constexpr (width % 8 != 0) {
    data = _mm256_srli_epi32(_mm256_mullo_epi32(data, multipliers), 8);
  } else if ((bitOffset & 7) != 0) {
    // When width is 8/16/24, all 8 lanes share the same intra-byte bit shift.
    data = _mm256_srli_epi32(data, bitOffset & 7);
  }
  return _mm256_and_si256(data, masks);
}

template <uint8_t width, typename T>
int32_t decode1To24(
    const char* baseBytes,
    int32_t bitOffset,
    int32_t rowBias,
    const int* rows,
    int32_t numRows,
    T* result) {
  constexpr uint64_t kMask = bits::lowMask(width);
  constexpr uint64_t kMask2 = kMask | (kMask << 8);
  constexpr uint64_t kMask4 = kMask2 | (kMask2 << 16);
  constexpr uint64_t kDepMask8 = kMask4 | (kMask4 << 32);
  constexpr uint64_t kMask16 = kMask | (kMask << 16);
  constexpr uint64_t kDepMask16 = kMask16 | (kMask16 << 32);
  int32_t i = 0;
  const __m256i masks = _mm256_set1_epi32(static_cast<int32_t>(kMask));
  for (; i + 8 <= numRows; i += 8) {
    const int32_t row = rows[i];
    const int32_t endRow = rows[i + 7];
    __m256i eightInts;
    if (width <= 16 && endRow >= row &&
        static_cast<uint32_t>(endRow) - static_cast<uint32_t>(row) == 7U) {
#ifndef NDEBUG
      for (int32_t k = 1; k < 8; ++k) {
        BOLT_DCHECK_EQ(
            rows[i + k],
            row + k,
            "BitPackDecoder::unpack requires strictly increasing RowSet");
      }
#endif
      const uint64_t relRow =
          static_cast<uint64_t>(static_cast<int64_t>(row) - rowBias);
      // Special cases for 8 contiguous values with <= 16 bits.
      if constexpr (width <= 8) {
        uint64_t eightBytes;
        if constexpr (width == 8) {
          if (!bitOffset) {
            eightBytes = loadU64Unaligned(baseBytes + relRow);
          } else {
            eightBytes = load64BitsUnaligned(
                baseBytes, static_cast<uint64_t>(bitOffset) + (relRow << 3));
          }
        } else {
          const uint64_t bit =
              static_cast<uint64_t>(bitOffset) + relRow * width;
          const uint64_t byte = bit >> 3;
          const uint32_t shift = static_cast<uint32_t>(bit & 7);
          const uint64_t word = loadU64Unaligned(baseBytes + byte) >> shift;
          eightBytes = _pdep_u64(word, kDepMask8);
        }
        eightInts = _mm256_cvtepu8_epi32(
            _mm_loadl_epi64(reinterpret_cast<const __m128i*>(&eightBytes)));
      } else {
        // Use pdep to shift 2 words of bit packed data with width
        // 9-16. For widths <= 14 four bit packed fields can always be
        // loaded with a single uint64_t load. For 15 and 16 bits this
        // depends on the start bit position. For either case we fill
        // an array of 2x64 bits and widen that to an 8x32 word.
        alignas(16) uint64_t words[2];
        if constexpr (width <= 14) {
          uint64_t bit = static_cast<uint64_t>(bitOffset) + relRow * width;
          uint64_t word = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          words[0] = _pdep_u64(word, kDepMask16);
          bit += 4ULL * width;
          word = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          words[1] = _pdep_u64(word, kDepMask16);
        } else {
          const uint64_t bit0 =
              static_cast<uint64_t>(bitOffset) + relRow * width;
          words[0] = load64BitsUnaligned(baseBytes, bit0);
          words[1] = load64BitsUnaligned(baseBytes, bit0 + 4ULL * width);
          if constexpr (width == 15) {
            words[0] = _pdep_u64(words[0], kDepMask16);
            words[1] = _pdep_u64(words[1], kDepMask16);
          }
        }
        eightInts = _mm256_cvtepu16_epi32(
            _mm_load_si128(reinterpret_cast<const __m128i*>(words)));
      }
    } else {
      eightInts =
          gather8Sparse<width>(baseBytes, bitOffset, rowBias, rows, i, masks);
    }
    store8Ints(eightInts, i, result);
  }
  return i;
}

#define WIDTH_CASE(width)                                              \
  case width:                                                          \
    i = decode1To24<width>(                                            \
        simdBase, simdBitOffset, simdRowBias, rows.data(), numSafeRows,\
        result);                                                       \
    break;

} // namespace

#endif

#if defined(__ARM_FEATURE_SVE) && defined(__ARM_FEATURE_SVE2_BITPERM) && defined(__aarch64__) && SVE_BITS == 256

namespace {

template <typename T>
void store8Ints_sve(svint32_t eightInts_sve, int32_t i, T* result) {
  static_assert(
      sizeof(T) == 4 || sizeof(T) == 8,
      "SVE store8Ints_sve only supports 32-bit and 64-bit output elements");
  if constexpr (sizeof(T) == 4) {
    svst1_s32(svwhilelt_b32(0, 8), &result[i], eightInts_sve);
  } else {
    svint64_t eightInts_s64_lo = svunpklo_s64(eightInts_sve);
    svint64_t eightInts_s64_hi = svunpkhi_s64(eightInts_sve);
    svst1_s64(svwhilelt_b64(0, 4), &result[i], eightInts_s64_lo);
    svst1_s64(svwhilelt_b64(0, 4), &result[i + 4], eightInts_s64_hi);
  }
}

template <uint8_t width>
void gather8Sparse_sve(
    const char* baseBytes,
    int32_t bitOffset,
    int32_t rowBias,
    const int32_t* rows,
    int32_t i,
    uint32_t eightInts[8]) {
  svbool_t pg8 = svwhilelt_b32(0, 8);

  svint32_t row_vec_s32 = svld1_s32(pg8, rows + i);
  svuint32_t rel_rows =
      svreinterpret_u32_s32(svsub_n_s32_z(pg8, row_vec_s32, rowBias));
  svuint32_t indices = svmla_u32_z(
      pg8,
      svdup_u32(static_cast<uint32_t>(bitOffset)),
      rel_rows,
      svdup_n_u32(width));
  svuint32_t byte_indices =
      svlsr_u32_z(pg8, indices, svdup_n_u32(static_cast<uint32_t>(3)));

  svuint32_t data = svld1_gather_u32offset_u32(
      pg8, reinterpret_cast<const uint32_t*>(baseBytes), byte_indices);

  if constexpr (width % 8 != 0) {
    constexpr static uint32_t kMultipliers_arr[8] = {
        256, 128, 64, 32, 16, 8, 4, 2};
    svuint32_t kMultipliers_vec = svld1_u32(pg8, kMultipliers_arr);
    svuint32_t bit_in_byte =
        svand_u32_z(pg8, indices, svdup_n_u32(static_cast<uint32_t>(7)));
    svuint32_t multipliers = svtbl_u32(kMultipliers_vec, bit_in_byte);
    data = svlsr_n_u32_z(pg8, svmul_u32_z(pg8, data, multipliers), 8);
  } else if ((bitOffset & 7) != 0) {
    data = svlsr_n_u32_z(pg8, data, static_cast<uint32_t>(bitOffset & 7));
  }

  uint32_t mask_val = (width == 0) ? 0 : (1U << width) - 1;
  svuint32_t result_vec = svand_n_u32_z(pg8, data, mask_val);
  svst1_u32(pg8, eightInts, result_vec);
}

template <uint8_t width, typename T>
int32_t decode1To24_sve(
    const char* baseBytes,
    int32_t bitOffset,
    int32_t rowBias,
    const int* rows,
    int32_t numRows,
    T* result) {
  constexpr uint64_t kMask = bits::lowMask(width);
  constexpr uint64_t kMask2 = kMask | (kMask << 8);
  constexpr uint64_t kMask4 = kMask2 | (kMask2 << 16);
  constexpr uint64_t kDepMask8 = kMask4 | (kMask4 << 32);
  constexpr uint64_t kMask16 = kMask | (kMask << 16);
  constexpr uint64_t kDepMask16 = kMask16 | (kMask16 << 32);
  svuint64_t kBdepMask8 = svdup_u64(kDepMask8);
  svuint64_t kBdepMask16 = svdup_u64(kDepMask16);
  svbool_t pg1 = svwhilelt_b64(0, 1);
  svbool_t pg8 = svwhilelt_b32(0, 8);
  int32_t i = 0;

  for (; i + 8 <= numRows; i += 8) {
    const int32_t row = rows[i];
    const int32_t endRow = rows[i + 7];
    uint32_t eightInts[8];
    if (width <= 16 && endRow >= row &&
        static_cast<uint32_t>(endRow) - static_cast<uint32_t>(row) == 7U) {
#ifndef NDEBUG
      for (int32_t k = 1; k < 8; ++k) {
        BOLT_DCHECK_EQ(
            rows[i + k],
            row + k,
            "BitPackDecoder::unpack requires strictly increasing RowSet");
      }
#endif
      const uint64_t relRow =
          static_cast<uint64_t>(static_cast<int64_t>(row) - rowBias);
      // Special cases for 8 contiguous values with <= 16 bits.
      if constexpr (width <= 8) {
        uint64_t eightBytes;
        if constexpr (width == 8) {
          if (!bitOffset) {
            eightBytes = loadU64Unaligned(baseBytes + relRow);
          } else {
            eightBytes = load64BitsUnaligned(
                baseBytes, static_cast<uint64_t>(bitOffset) + (relRow << 3));
          }
        } else {
          const uint64_t bit =
              static_cast<uint64_t>(bitOffset) + relRow * width;
          const uint64_t byte = bit >> 3;
          const uint32_t shift = static_cast<uint32_t>(bit & 7);
          const uint64_t word = loadU64Unaligned(baseBytes + byte) >> shift;
          svuint64_t word_vec = svdup_u64(word);
          svuint64_t result_vec = svbdep_u64(word_vec, kBdepMask8);
          eightBytes = svlastb_u64(pg1, result_vec);
        }
        svst1_u32(
            pg8,
            eightInts,
            svld1ub_u32(svwhilelt_b32(0, 8), (uint8_t*)&eightBytes));
      } else {
        uint64_t words[2];
        if constexpr (width <= 14) {
          uint64_t bit = static_cast<uint64_t>(bitOffset) + relRow * width;
          uint64_t word = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          svuint64_t word_vec = svdup_u64(word);
          svuint64_t result_vec = svbdep_u64(word_vec, kBdepMask16);
          words[0] = svlastb_u64(pg1, result_vec);
          bit += 4ULL * width;
          word = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          word_vec = svdup_u64(word);
          result_vec = svbdep_u64(word_vec, kBdepMask16);
          words[1] = svlastb_u64(pg1, result_vec);
        } else {
          const uint64_t bit0 =
              static_cast<uint64_t>(bitOffset) + relRow * width;
          words[0] = load64BitsUnaligned(baseBytes, bit0);
          words[1] = load64BitsUnaligned(baseBytes, bit0 + 4ULL * width);
          if constexpr (width == 15) {
            svuint64_t word_vec = svdup_u64(words[0]);
            svuint64_t result_vec = svbdep_u64(word_vec, kBdepMask16);
            words[0] = svlastb_u64(pg1, result_vec);
            word_vec = svdup_u64(words[1]);
            result_vec = svbdep_u64(word_vec, kBdepMask16);
            words[1] = svlastb_u64(pg1, result_vec);
          }
        }
        eightInts[0] = (words[0] >> 0) & 0xFFFF;
        eightInts[1] = (words[0] >> 16) & 0xFFFF;
        eightInts[2] = (words[0] >> 32) & 0xFFFF;
        eightInts[3] = (words[0] >> 48) & 0xFFFF;
        eightInts[4] = (words[1] >> 0) & 0xFFFF;
        eightInts[5] = (words[1] >> 16) & 0xFFFF;
        eightInts[6] = (words[1] >> 32) & 0xFFFF;
        eightInts[7] = (words[1] >> 48) & 0xFFFF;
      }
    } else {
      gather8Sparse_sve<width>(
          baseBytes, bitOffset, rowBias, rows, i, eightInts);
    }
    svint32_t eightInts_sve = svreinterpret_s32_u32(svld1_u32(pg8, eightInts));
    store8Ints_sve(eightInts_sve, i, result);
  }
  return i;
}

#define WIDTH_CASE_SVE(width)                                         \
  case width:                                                         \
    i = decode1To24_sve<width>(                                       \
        simdBase, simdBitOffset, simdRowBias, rows.data(), numSafeRows,\
        result);                                                      \
    break;

} // namespace

#endif

template <typename T>
void unpack(
    const uint64_t* bits,
    int32_t bitOffset,
    RowSet rows,
    int32_t rowBias,
    uint8_t bitWidth,
    const char* bufferEnd,
    T* result) {
  if (rows.empty()) {
    return;
  }

  BOLT_CHECK_LE(
      bitWidth, 64, "BitPackDecoder::unpack supports bitWidth in [0, 64]");
  const uint64_t mask = (bitWidth == 64) ? ~0ULL : bits::lowMask(bitWidth);
  if (bitWidth == 0) {
    // A column of dictionary indices can be 0 bits wide if all indices are 0.
    std::memset(result, 0, rows.size() * sizeof(T));
    return;
  }
  BOLT_DCHECK_NOT_NULL(bits);

  // Keep the original supplied buffer base untouched and compute every row's
  // final bit position in 64-bit signed arithmetic:
  //   finalBit = bitOffset + (row - rowBias) * bitWidth.
  // This preserves the full public contract (including row < rowBias when
  // compensated by positive bitOffset so finalBit >= 0), while avoiding both
  // 32-bit multiplication overflow and out-of-bounds 'bits - bytes' rewinds
  // when logical rowBias exceeds physical buffer size.
  const char* const baseBytes = reinterpret_cast<const char*>(bits);
  const int64_t baseBitOffset = static_cast<int64_t>(bitOffset);
  const int32_t numRows = static_cast<int32_t>(rows.size());

  auto rowFinalBit = [baseBitOffset, rowBias, bitWidth](int32_t row) -> int64_t {
    const int64_t relRow =
        static_cast<int64_t>(row) - static_cast<int64_t>(rowBias);
    return baseBitOffset + relRow * static_cast<int64_t>(bitWidth);
  };
  auto rowBitPos = [&rowFinalBit](int32_t row) -> uint64_t {
    const int64_t bit = rowFinalBit(row);
    BOLT_DCHECK_GE(bit, 0);
    return static_cast<uint64_t>(bit);
  };

  if (bitWidth > 56) {
    for (int32_t idx = 0; idx < numRows; ++idx) {
      const uint64_t ubit = rowBitPos(rows[idx]);
      result[idx] =
          static_cast<T>(loadExactWideBits(baseBytes, ubit, bitWidth, mask));
    }
    return;
  }

  int32_t numSafeRows = numRows;
  bool anyUnsafe = false;
  if (bufferEnd) {
    const int64_t availBytes = bufferEnd > baseBytes
        ? static_cast<int64_t>(bufferEnd - baseBytes)
        : 0;
    auto rowIsSafe = [&rowFinalBit, availBytes](int32_t row) -> bool {
      const int64_t finalBit = rowFinalBit(row);
      if (FOLLY_UNLIKELY(finalBit < 0)) {
        return false;
      }
      const int64_t byteOff = finalBit >> 3;
      return byteOff + static_cast<int64_t>(sizeof(uint64_t)) <= availBytes;
    };
    if (!rowIsSafe(rows.back())) {
      anyUnsafe = true;
      auto it = std::partition_point(rows.begin(), rows.end(), rowIsSafe);
      numSafeRows = static_cast<int32_t>(it - rows.begin());
    }
  }
  int32_t i = 0;

#if XSIMD_WITH_AVX2 ||                                                         \
    (defined(__ARM_FEATURE_SVE) && defined(__ARM_FEATURE_SVE2_BITPERM) &&      \
     defined(__aarch64__) && SVE_BITS == 256)
  // Re-anchor SIMD base forward (never before baseBytes) at rows[0]'s byte so
  // relative row deltas (rows[k] - rows[0]) are non-negative even when
  // rows[0] < rowBias with a compensating positive bitOffset, and verify the
  // entire safe span fits within 32-bit signed bit indices.
  const int64_t firstFinalBit = numSafeRows > 0 ? rowFinalBit(rows[0]) : -1;
  const int64_t lastSafeFinalBit =
      numSafeRows > 0 ? rowFinalBit(rows[numSafeRows - 1]) : -1;
  const bool canUseSimd = numSafeRows >= 8 && rows[0] >= 0 &&
      rows[numSafeRows - 1] >= rows[0] && firstFinalBit >= 0 &&
      (lastSafeFinalBit - (firstFinalBit & ~7LL)) <=
          std::numeric_limits<int32_t>::max();
  const char* const simdBase =
      canUseSimd ? (baseBytes + (firstFinalBit >> 3)) : baseBytes;
  const int32_t simdBitOffset =
      canUseSimd ? static_cast<int32_t>(firstFinalBit & 7) : 0;
  const int32_t simdRowBias = canUseSimd ? rows[0] : 0;
#endif

#if XSIMD_WITH_AVX2
  // AVX2 store8Ints only supports 32-bit and 64-bit output elements.
  if constexpr (sizeof(T) == 4 || sizeof(T) == 8) {
    if (canUseSimd) {
      // Use AVX2 for specific widths.
      switch (bitWidth) {
        WIDTH_CASE(1);
        WIDTH_CASE(2);
        WIDTH_CASE(3);
        WIDTH_CASE(4);
        WIDTH_CASE(5);
        WIDTH_CASE(6);
        WIDTH_CASE(7);
        WIDTH_CASE(8);
        WIDTH_CASE(9);
        WIDTH_CASE(10);
        WIDTH_CASE(11);
        WIDTH_CASE(12);
        WIDTH_CASE(13);
        WIDTH_CASE(14);
        WIDTH_CASE(15);
        WIDTH_CASE(16);
        WIDTH_CASE(17);
        WIDTH_CASE(18);
        WIDTH_CASE(19);
        WIDTH_CASE(20);
        WIDTH_CASE(21);
        WIDTH_CASE(22);
        WIDTH_CASE(23);
        WIDTH_CASE(24);
        default:
          break;
      }
    }
  }
#endif

#if defined(__ARM_FEATURE_SVE) && defined(__ARM_FEATURE_SVE2_BITPERM) &&       \
    defined(__aarch64__) && SVE_BITS == 256
  // SVE store8Ints_sve only supports 32-bit and 64-bit output elements;
  // int16_t and int128_t fall back to the portable 64-bit SWAR path below.
  if constexpr (sizeof(T) == 4 || sizeof(T) == 8) {
    if (canUseSimd) {
      // Use SVE for specific widths.
      switch (bitWidth) {
        WIDTH_CASE_SVE(1);
        WIDTH_CASE_SVE(2);
        WIDTH_CASE_SVE(3);
        WIDTH_CASE_SVE(4);
        WIDTH_CASE_SVE(5);
        WIDTH_CASE_SVE(6);
        WIDTH_CASE_SVE(7);
        WIDTH_CASE_SVE(8);
        WIDTH_CASE_SVE(9);
        WIDTH_CASE_SVE(10);
        WIDTH_CASE_SVE(11);
        WIDTH_CASE_SVE(12);
        WIDTH_CASE_SVE(13);
        WIDTH_CASE_SVE(14);
        WIDTH_CASE_SVE(15);
        WIDTH_CASE_SVE(16);
        WIDTH_CASE_SVE(17);
        WIDTH_CASE_SVE(18);
        WIDTH_CASE_SVE(19);
        WIDTH_CASE_SVE(20);
        WIDTH_CASE_SVE(21);
        WIDTH_CASE_SVE(22);
        WIDTH_CASE_SVE(23);
        WIDTH_CASE_SVE(24);
        default:
          break;
      }
    }
  }
#endif

  if (i + 4 <= numSafeRows) {
    const auto* rowData = rows.data();
    auto isContiguous = [rowData, &rowFinalBit](
                            int32_t start, int32_t len) -> bool {
      const int32_t r0 = rowData[start];
      const int32_t rLast = rowData[start + len - 1];
      if (FOLLY_UNLIKELY(
              rLast < r0 ||
              static_cast<uint32_t>(rLast) - static_cast<uint32_t>(r0) !=
                  static_cast<uint32_t>(len - 1) ||
              rowFinalBit(r0) < 0)) {
        return false;
      }
#ifndef NDEBUG
      for (int32_t k = 1; k < len; ++k) {
        BOLT_DCHECK_EQ(
            rowData[start + k],
            r0 + k,
            "BitPackDecoder::unpack requires strictly increasing RowSet");
      }
#endif
      return true;
    };
    auto loadRow = [&](int32_t row) -> uint64_t {
      const uint64_t ubit = rowBitPos(row);
      return (loadU64Unaligned(baseBytes + (ubit >> 3)) >> (ubit & 7)) & mask;
    };
    if (bitWidth <= 7) {
      for (; i + 8 <= numSafeRows; i += 8) {
        if (FOLLY_LIKELY(isContiguous(i, 8))) {
          const uint64_t bit = rowBitPos(rowData[i]);
          uint64_t w = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          result[i + 0] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 1] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 2] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 3] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 4] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 5] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 6] = static_cast<T>(w & mask);
          w >>= bitWidth;
          result[i + 7] = static_cast<T>(w & mask);
        } else {
          for (int32_t k = 0; k < 8; ++k) {
            result[i + k] = static_cast<T>(loadRow(rowData[i + k]));
          }
        }
      }
    } else if (bitWidth == 8) {
      for (; i + 8 <= numSafeRows; i += 8) {
        if (FOLLY_LIKELY(isContiguous(i, 8))) {
          const uint64_t bit = rowBitPos(rowData[i]);
          const uint32_t shift = static_cast<uint32_t>(bit & 7);
          if (FOLLY_LIKELY(shift == 0)) {
            uint64_t w = loadU64Unaligned(baseBytes + (bit >> 3));
            result[i + 0] = static_cast<T>(w & 0xffULL);
            result[i + 1] = static_cast<T>((w >> 8) & 0xffULL);
            result[i + 2] = static_cast<T>((w >> 16) & 0xffULL);
            result[i + 3] = static_cast<T>((w >> 24) & 0xffULL);
            result[i + 4] = static_cast<T>((w >> 32) & 0xffULL);
            result[i + 5] = static_cast<T>((w >> 40) & 0xffULL);
            result[i + 6] = static_cast<T>((w >> 48) & 0xffULL);
            result[i + 7] = static_cast<T>((w >> 56) & 0xffULL);
          } else {
            uint64_t w0 = loadU64Unaligned(baseBytes + (bit >> 3)) >> shift;
            result[i + 0] = static_cast<T>(w0 & 0xffULL);
            result[i + 1] = static_cast<T>((w0 >> 8) & 0xffULL);
            result[i + 2] = static_cast<T>((w0 >> 16) & 0xffULL);
            result[i + 3] = static_cast<T>((w0 >> 24) & 0xffULL);
            uint64_t w1 = loadU64Unaligned(baseBytes + (bit >> 3) + 4) >> shift;
            result[i + 4] = static_cast<T>(w1 & 0xffULL);
            result[i + 5] = static_cast<T>((w1 >> 8) & 0xffULL);
            result[i + 6] = static_cast<T>((w1 >> 16) & 0xffULL);
            result[i + 7] = static_cast<T>((w1 >> 24) & 0xffULL);
          }
        } else {
          for (int32_t k = 0; k < 8; ++k) {
            result[i + k] = static_cast<T>(loadRow(rowData[i + k]));
          }
        }
      }
    } else if (bitWidth <= 14) {
      const uint64_t step4 = static_cast<uint64_t>(bitWidth) * 4;
      for (; i + 8 <= numSafeRows; i += 8) {
        if (FOLLY_LIKELY(isContiguous(i, 8))) {
          uint64_t bit = rowBitPos(rowData[i]);
          uint64_t w0 = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          result[i + 0] = static_cast<T>(w0 & mask);
          w0 >>= bitWidth;
          result[i + 1] = static_cast<T>(w0 & mask);
          w0 >>= bitWidth;
          result[i + 2] = static_cast<T>(w0 & mask);
          w0 >>= bitWidth;
          result[i + 3] = static_cast<T>(w0 & mask);
          bit += step4;
          uint64_t w1 = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          result[i + 4] = static_cast<T>(w1 & mask);
          w1 >>= bitWidth;
          result[i + 5] = static_cast<T>(w1 & mask);
          w1 >>= bitWidth;
          result[i + 6] = static_cast<T>(w1 & mask);
          w1 >>= bitWidth;
          result[i + 7] = static_cast<T>(w1 & mask);
        } else {
          for (int32_t k = 0; k < 8; ++k) {
            result[i + k] = static_cast<T>(loadRow(rowData[i + k]));
          }
        }
      }
    } else if (bitWidth <= 28) {
      const uint64_t step2 = static_cast<uint64_t>(bitWidth) * 2;
      for (; i + 4 <= numSafeRows; i += 4) {
        if (FOLLY_LIKELY(isContiguous(i, 4))) {
          uint64_t bit = rowBitPos(rowData[i]);
          uint64_t w0 = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          result[i + 0] = static_cast<T>(w0 & mask);
          result[i + 1] = static_cast<T>((w0 >> bitWidth) & mask);
          bit += step2;
          uint64_t w1 = loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7);
          result[i + 2] = static_cast<T>(w1 & mask);
          result[i + 3] = static_cast<T>((w1 >> bitWidth) & mask);
        } else {
          for (int32_t k = 0; k < 4; ++k) {
            result[i + k] = static_cast<T>(loadRow(rowData[i + k]));
          }
        }
      }
    } else {
      for (; i + 4 <= numSafeRows; i += 4) {
        if (FOLLY_LIKELY(isContiguous(i, 4))) {
          uint64_t bit = rowBitPos(rowData[i]);
          result[i + 0] = static_cast<T>(
              (loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7)) & mask);
          bit += bitWidth;
          result[i + 1] = static_cast<T>(
              (loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7)) & mask);
          bit += bitWidth;
          result[i + 2] = static_cast<T>(
              (loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7)) & mask);
          bit += bitWidth;
          result[i + 3] = static_cast<T>(
              (loadU64Unaligned(baseBytes + (bit >> 3)) >> (bit & 7)) & mask);
        } else {
          for (int32_t k = 0; k < 4; ++k) {
            result[i + k] = static_cast<T>(loadRow(rowData[i + k]));
          }
        }
      }
    }
  }
  for (; i < numSafeRows; ++i) {
    const uint64_t ubit = rowBitPos(rows[i]);
    const uint64_t word = loadU64Unaligned(baseBytes + (ubit >> 3));
    result[i] = static_cast<T>((word >> (ubit & 7)) & mask);
  }
  if (anyUnsafe) {
    BOLT_DCHECK_NOT_NULL(bufferEnd);
    for (int32_t i_2 = numSafeRows; i_2 < numRows; ++i_2) {
      const uint64_t ubit = rowBitPos(rows[i_2]);
      result[i_2] = static_cast<T>(
          safeLoadBitsFromEnd(
              baseBytes + (ubit >> 3),
              static_cast<int32_t>(ubit & 7),
              bitWidth,
              bufferEnd) &
          mask);
    }
  }
}

template void unpack(
    const uint64_t* bits,
    int32_t bitOffset,
    RowSet rows,
    int32_t rowBias,
    uint8_t bitWidth,
    const char* bufferEnd,
    int32_t* result);

template void unpack(
    const uint64_t* bits,
    int32_t bitOffset,
    RowSet rows,
    int32_t rowBias,
    uint8_t bitWidth,
    const char* bufferEnd,
    int64_t* result);

template void unpack(
    const uint64_t* bits,
    int32_t bitOffset,
    RowSet rows,
    int32_t rowBias,
    uint8_t bitWidth,
    const char* bufferEnd,
    int128_t* result);

template void unpack(
    const uint64_t* bits,
    int32_t bitOffset,
    RowSet rows,
    int32_t rowBias,
    uint8_t bitWidth,
    const char* bufferEnd,
    int16_t* result);

} // namespace bytedance::bolt::dwio::common
