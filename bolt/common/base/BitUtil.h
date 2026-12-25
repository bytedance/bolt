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

#include "bolt/common/base/Exceptions.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <type_traits>

#ifdef __AVX2__
#include <immintrin.h>
#endif

#ifdef __ARM_FEATURE_SVE
#include <arm_sve.h>
#endif

#ifdef __riscv_vector
#include <riscv_vector.h>
#endif

#ifdef __BMI2__
#include <x86intrin.h>
#endif
#if defined(__ARM_FEATURE_SVE) && defined(__aarch64__)
#include <arm_sve.h>
#endif
namespace bytedance {
namespace bolt {
namespace bits {

template <typename T>
inline bool isBitSet(const T* bits, int32_t idx) {
  const uint32_t width = sizeof(T) << 3;
  return bits[idx / width] & (T(1) << (idx & (width - 1)));
}

/// Return the binary representation of bits in the range specified.
std::string toString(const void* bits, int offset, int size);

void toString(const void* bits, int offset, int size, char* out);

// The reason we do this is that it's slightly faster for
// setNthBit<Value> in benchmarks compared to doing the calculation
// inline (see D37623774). We do it only for clearBit because the
// shift version requires 1 extra `not` instruction; for setBit, the
// shift is faster.
static constexpr uint8_t kZeroBitmasks[] = {
    static_cast<uint8_t>(~(1 << 0)),
    static_cast<uint8_t>(~(1 << 1)),
    static_cast<uint8_t>(~(1 << 2)),
    static_cast<uint8_t>(~(1 << 3)),
    static_cast<uint8_t>(~(1 << 4)),
    static_cast<uint8_t>(~(1 << 5)),
    static_cast<uint8_t>(~(1 << 6)),
    static_cast<uint8_t>(~(1 << 7)),
};

template <typename T>
inline void setBit(T* bits, uint32_t idx) {
  auto bitsAs8Bit = reinterpret_cast<uint8_t*>(bits);
  bitsAs8Bit[idx >> 3] |= (1 << (idx & 7));
}

template <typename T>
inline void clearBit(T* bits, uint32_t idx) {
  auto bitsAs8Bit = reinterpret_cast<uint8_t*>(bits);
  bitsAs8Bit[idx >> 3] &= kZeroBitmasks[idx & 7];
}

template <typename T>
inline void setBit(T* bits, uint32_t idx, bool value) {
  value ? setBit(bits, idx) : clearBit(bits, idx);
}

inline void negate(char* bits, int32_t size) {
  int32_t i = 0;
  for (; i + 64 <= size; i += 64) {
    auto wordPtr = reinterpret_cast<uint64_t*>(bits + (i / 8));
    *wordPtr = ~*wordPtr;
  }
  for (; i + 8 <= size; i += 8) {
    bits[i / 8] = ~bits[i / 8];
  }
  for (; i < size; ++i) {
    bits::setBit(bits, i, !bits::isBitSet(bits, i));
  }
}

template <typename T, typename U>
constexpr inline T roundUp(T value, U factor) {
  return (value + (factor - 1)) / factor * factor;
}

template <typename T, typename U>
constexpr inline T divRoundUp(T value, U factor) {
  return (value + (factor - 1)) / factor;
}

constexpr inline uint64_t lowMask(int32_t bits) {
  return (1UL << bits) - 1;
}

constexpr inline uint64_t highMask(int32_t bits) {
  return lowMask(bits) << (64 - bits);
}

constexpr inline uint64_t nbytes(int32_t bits) {
  return roundUp(bits, 8) / 8;
}

constexpr inline uint64_t nwords(int32_t bits) {
  return roundUp(bits, 64) / 64;
}

constexpr inline uint64_t nwords(uint32_t bits) {
  return bits / 64 + (bits % 64 != 0);
}

constexpr inline uint64_t nwords(int64_t bits) {
  return bits <= 0 ? 0
                   : roundUp<uint64_t>(static_cast<uint64_t>(bits), 64) / 64;
}

constexpr inline uint64_t nwords(uint64_t bits) {
  return bits / 64 + (bits % 64 != 0);
}

inline int32_t getAndClearLastSetBit(uint16_t& bits) {
  int32_t trailingZeros = __builtin_ctz(bits);
  // erase last non-zero bit
  bits &= bits - 1;
  return trailingZeros;
}

/**
 * Invokes a function for each batch of bits (partial or full words)
 * in a given range.
 *
 * @param begin first bit to check (inclusive)
 * @param end last bit to check (exclusive)
 * @param partialWordFunc function to invoke for a partial word;
 *  takes index of the word and mask; returns a boolean which terminates
 *  the loop if false
 * @param fullWordFunc function to invoke for a full word;
 *  takes index of the word; returns a boolean which terminates
 *  the loop if false
 * @return true if completed full loop, false if terminated early
 */
template <typename PartialWordFunc, typename FullWordFunc>
inline bool testWords(
    int32_t begin,
    int32_t end,
    PartialWordFunc partialWordFunc,
    FullWordFunc fullWordFunc) {
  if (begin >= end) {
    return true;
  }
  int32_t firstWord = roundUp(begin, 64);
  int32_t lastWord = end & ~63L;
  if (lastWord < firstWord) {
    return partialWordFunc(
        lastWord / 64, lowMask(end - lastWord) & highMask(firstWord - begin));
  }
  if (begin != firstWord) {
    if (!partialWordFunc(begin / 64, highMask(firstWord - begin))) {
      return false;
    }
  }
  for (int32_t i = firstWord; i + 64 <= lastWord; i += 64) {
    if (!fullWordFunc(i / 64)) {
      return false;
    }
  }
  if (end != lastWord) {
    return partialWordFunc(lastWord / 64, lowMask(end - lastWord));
  }
  return true;
}

/**
 * Invokes a function for each batch of bits (partial or full words)
 * in a given range.
 *
 * @param begin first bit to check (inclusive)
 * @param end last bit to check (exclusive)
 * @param partialWordFunc function to invoke for a partial word;
 *  takes index of the word and mask
 * @param fullWordFunc function to invoke for a full word;
 *  takes index of the word
 */
template <typename PartialWordFunc, typename FullWordFunc>
inline void forEachWord(
    int32_t begin,
    int32_t end,
    PartialWordFunc partialWordFunc,
    FullWordFunc fullWordFunc) {
  if (begin >= end) {
    return;
  }
  int32_t firstWord = roundUp(begin, 64);
  int32_t lastWord = end & ~63L;
  if (lastWord < firstWord) {
    partialWordFunc(
        lastWord >> 6, lowMask(end - lastWord) & highMask(firstWord - begin));
    return;
  }
  if (begin != firstWord) {
    partialWordFunc(begin >> 6, highMask(firstWord - begin));
  }
  for (int32_t i = firstWord; i + 64 <= lastWord; i += 64) {
    fullWordFunc(i >> 6);
  }
  if (end != lastWord) {
    partialWordFunc(lastWord >> 6, lowMask(end - lastWord));
  }
}

/// Variant of forEachWord with a single callable for more concise
/// invocation for cases with a long callable.
template <typename PartialWordFunc>
inline void
forEachWord(int32_t begin, int32_t end, PartialWordFunc partialWordFunc) {
  if (begin >= end) {
    return;
  }
  int32_t firstIndex = (begin >> 6);
  int32_t lastIndex = (roundUp(end, 64) - 64) >> 6;
  for (auto index = firstIndex; index <= lastIndex; ++index) {
    uint64_t mask = ~0UL;
    if (index == firstIndex && begin != (firstIndex << 6)) {
      // We do not start at 64 bit boundary, and off the bits below start.
      mask = highMask(((firstIndex + 1) << 6) - begin);
    }
    if (index == lastIndex && (lastIndex << 6) + 64 != end) {
      // The last word is partial, and off the bits at and above 'end'.
      mask &= lowMask(end - (lastIndex << 6));
    }
    partialWordFunc(index, mask);
  }
}

// Applies callable to each group of 'kWidth' values where at least
// one bit of 'bits' is set. The callable is called with a bit
// number and a mask of active values, where bit 0 corresponds to
// the bit at index. The index ranges over multiples of kWidth,
// skipping kWidth bit runs where no bit is set. This can be used
// for invoking a SIMD operation kWidth wide over a selected rows
// bitmap. The first and last invocation of the callable may be
// outside of begin ... end by up to kWidth - 1 bits but using the
// mask for example for load with mask will scope the operation to
// valid values only.
template <int8_t kWidth, typename Callable>
void forBatches(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    Callable func) {
  constexpr int64_t unitMask = kWidth == 64 ? ~0UL : lowMask(kWidth);
  static_assert(kWidth <= 64 && 64 % kWidth == 0);
  bits::forEachWord(begin, end, [&](auto index, uint64_t mask) {
    uint64_t active = bits[index] & mask;
    int32_t first = 0;
    while (active) {
      int32_t skip = (__builtin_ctzll(active) / kWidth) * kWidth;
      active >>= skip;
      first += skip;
      auto selected = active & unitMask;
      if (selected) {
        func(index * 64 + first, selected);
        first += kWidth;
        active = kWidth == 64 ? 0 : active >> kWidth;
      }
    }
  });
}

/// Invokes a function for each batch of bits (partial or full words)
/// in a given range in descending order of address.
///
/// @param begin first bit to check (inclusive)
/// @param end last bit to check (exclusive)
/// @param partialWordFunc function to invoke for a partial word;
///  takes index of the word and mask; returns a boolean which terminates
///  the loop if false
/// @param fullWordFunc function to invoke for a full word;
///  takes index of the word; returns a boolean which terminates
///  the loop if false
/// @return true if completed full loop, false if terminated early
template <typename PartialWordFunc, typename FullWordFunc>
inline bool testWordsReverse(
    int32_t begin,
    int32_t end,
    PartialWordFunc partialWordFunc,
    FullWordFunc fullWordFunc) {
  if (begin >= end) {
    return true;
  }
  int32_t firstWord = roundUp(begin, 64);
  int32_t lastWord = end & ~63L;
  if (lastWord < firstWord) {
    return partialWordFunc(
        lastWord / 64, lowMask(end - lastWord) & highMask(firstWord - begin));
  }
  if (end != lastWord) {
    if (!partialWordFunc(lastWord / 64, lowMask(end - lastWord))) {
      return false;
    }
  }
  for (int32_t i = lastWord - 64; i >= firstWord; i -= 64) {
    if (!fullWordFunc(i / 64)) {
      return false;
    }
  }
  if (begin != firstWord) {
    return partialWordFunc(begin / 64, highMask(firstWord - begin));
  }
  return true;
}

inline void fillBits(uint64_t* bits, int32_t begin, int32_t end, bool value) {
  forEachWord(
      begin,
      end,
      [bits, value](int32_t idx, uint64_t mask) {
        if (value) {
          bits[idx] |= static_cast<uint64_t>(-1) & mask;
        } else {
          bits[idx] &= ~mask;
        }
      },
      [bits, value](int32_t idx) { bits[idx] = value ? -1 : 0; });
}

inline int32_t countBits(const uint64_t* bits, int32_t begin, int32_t end) {
  int32_t count = 0;
  forEachWord(
      begin,
      end,
      [&count, bits](int32_t idx, uint64_t mask) {
        count += __builtin_popcountll(bits[idx] & mask);
      },
      [&count, bits](int32_t idx) {
        count += __builtin_popcountll(bits[idx]);
      });
  return count;
}

/**
 * Reverses the order of bits for every byte in an array of bytes. The Presto
 * wire format represents null flags with bits in reverse order, i.e. the bit
 * for the first value is the high bit.
 * @param bytes The byte array to be reversed
 * @param numBytes The number of bytes of the byte array
 */
inline void reverseBits(uint8_t* bytes, int numBytes) {
  for (int i = 0; i < numBytes; ++i) {
    auto byte = bytes[i];
    bytes[i] = ((byte & 0x01) << 7) | ((byte & 0x02) << 5) |
        ((byte & 0x4) << 3) | ((byte & 0x08) << 1) | ((byte & 0x10) >> 1) |
        ((byte & 0x20) >> 3) | ((byte & 0x40) >> 5) | ((byte & 0x80) >> 7);
  }
}

inline bool
isAllSet(const uint64_t* bits, int32_t begin, int32_t end, bool value = true) {
  if (begin >= end) {
    return true;
  }
  const uint64_t expected = value ? ~uint64_t{0} : 0;
  auto wordIndex = begin >> 6;
  const auto beginOffset = begin & 63;
  if (beginOffset != 0) {
    auto mask = ~uint64_t{0} << beginOffset;
    const bool isLastWord = (wordIndex << 6) + 64 > end;
    if (isLastWord) {
      mask &= lowMask(end - (wordIndex << 6));
    }
    if ((bits[wordIndex] & mask) != (expected & mask)) {
      return false;
    }
    if (isLastWord) {
      return true;
    }
    ++wordIndex;
  }

  const auto fullWordEnd = end >> 6;
#ifdef __AVX2__
  const auto expectedWords = _mm256_set1_epi64x(expected);
  for (; wordIndex + 4 <= fullWordEnd; wordIndex += 4) {
    const auto words =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(bits + wordIndex));
    const auto matches = _mm256_cmpeq_epi64(words, expectedWords);
    if (_mm256_movemask_pd(_mm256_castsi256_pd(matches)) != 0xf) {
      return false;
    }
  }
#elif defined(__ARM_FEATURE_SVE)
  while (wordIndex < fullWordEnd) {
    const auto active = svwhilelt_b64(wordIndex, fullWordEnd);
    const auto words = svld1_u64(active, bits + wordIndex);
    const auto matches = svcmpeq_n_u64(active, words, expected);
    if (svptest_any(active, svnot_b_z(active, matches))) {
      return false;
    }
    wordIndex += svcntd();
  }
  // A predicated final vector may advance past the partial word.
  wordIndex = fullWordEnd;
#elif defined(__riscv_vector)
  while (wordIndex < fullWordEnd) {
    const auto vl = __riscv_vsetvl_e64m1(fullWordEnd - wordIndex);
    const auto words = __riscv_vle64_v_u64m1(bits + wordIndex, vl);
    const auto matches = __riscv_vmseq_vx_u64m1_b64(words, expected, vl);
    if (__riscv_vcpop_m_b64(matches, vl) != vl) {
      return false;
    }
    wordIndex += vl;
  }
#endif
  for (; wordIndex < fullWordEnd; ++wordIndex) {
    if (bits[wordIndex] != expected) {
      return false;
    }
  }
  if ((end & 63) != 0) {
    const auto mask = lowMask(end & 63);
    return (bits[wordIndex] & mask) == (expected & mask);
  }
  return true;
}

inline int32_t findFirstBit(const uint64_t* bits, int32_t begin, int32_t end) {
  if (begin >= end) {
    return -1;
  }

  auto wordIndex = begin >> 6;
  const auto beginOffset = begin & 63;
  if (beginOffset != 0) {
    auto word = bits[wordIndex] & (~uint64_t{0} << beginOffset);
    const bool isLastWord = (wordIndex << 6) + 64 > end;
    if (isLastWord) {
      word &= lowMask(end - (wordIndex << 6));
    }
    if (word != 0) {
      return (wordIndex << 6) + __builtin_ctzll(word);
    }
    if (isLastWord) {
      return -1;
    }
    ++wordIndex;
  }

  // Only words wholly contained in [begin, end) are handled by SIMD. This
  // keeps the loads in bounds and leaves the final partial word to the scalar
  // path below.
  const auto fullWordEnd = end >> 6;

#ifdef __AVX2__
  const auto zero = _mm256_setzero_si256();
  for (; wordIndex + 4 <= fullWordEnd; wordIndex += 4) {
    const auto words =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(bits + wordIndex));
    const auto isZero = _mm256_cmpeq_epi64(words, zero);
    const auto nonZeroLanes =
        (~_mm256_movemask_pd(_mm256_castsi256_pd(isZero))) & 0xf;
    if (nonZeroLanes != 0) {
      const auto lane = __builtin_ctz(nonZeroLanes);
      const auto word = bits[wordIndex + lane];
      return ((wordIndex + lane) << 6) + __builtin_ctzll(word);
    }
  }
#elif defined(__ARM_FEATURE_SVE)
  while (wordIndex < fullWordEnd) {
    const auto active = svwhilelt_b64(wordIndex, fullWordEnd);
    const auto words = svld1_u64(active, bits + wordIndex);
    const auto nonZero = svcmpne_n_u64(active, words, 0);
    if (svptest_any(active, nonZero)) {
      const auto beforeFirst = svbrkb_z(active, nonZero);
      const auto lane = svcntp_b64(active, beforeFirst);
      const auto word = bits[wordIndex + lane];
      return ((wordIndex + lane) << 6) + __builtin_ctzll(word);
    }
    wordIndex += svcntd();
  }
  // A predicated final vector may advance past the partial word.
  wordIndex = fullWordEnd;
#elif defined(__riscv_vector)
  while (wordIndex < fullWordEnd) {
    const auto vl = __riscv_vsetvl_e64m1(fullWordEnd - wordIndex);
    const auto words = __riscv_vle64_v_u64m1(bits + wordIndex, vl);
    const auto nonZero = __riscv_vmsne_vx_u64m1_b64(words, 0, vl);
    const auto lane = __riscv_vfirst_m_b64(nonZero, vl);
    if (lane >= 0) {
      const auto word = bits[wordIndex + lane];
      return ((wordIndex + lane) << 6) + __builtin_ctzll(word);
    }
    wordIndex += vl;
  }
#endif

  for (; wordIndex < fullWordEnd; ++wordIndex) {
    const auto word = bits[wordIndex];
    if (word != 0) {
      return (wordIndex << 6) + __builtin_ctzll(word);
    }
  }

  if ((end & 63) != 0) {
    const auto word = bits[wordIndex] & lowMask(end & 63);
    if (word != 0) {
      return (wordIndex << 6) + __builtin_ctzll(word);
    }
  }
  return -1;
}

/**
 * Invokes a function for each set or unset bit.
 *
 * @param begin first bit to process (inclusive)
 * @param end last bit to process (exclusive)
 * @param isSet determines whether the function is called for each
 *        set or unset bit
 * @param func function to call; takes the index of the bit
 */
template <typename Callable>
void forEachBit(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    bool isSet,
    Callable func,
    const uint64_t* const nulls = nullptr) {
  static constexpr uint64_t kAllSet = -1ULL;
  if (nulls == nullptr) {
    forEachWord(
        begin,
        end,
        [isSet, bits, func](int32_t idx, uint64_t mask) {
          auto word = (isSet ? bits[idx] : ~bits[idx]) & mask;
          if (!word) {
            return;
          }
          while (word) {
            func((idx << 6) + __builtin_ctzll(word));
            word &= word - 1;
          }
        },
        [isSet, bits, func](int32_t idx) {
          auto word = (isSet ? bits[idx] : ~bits[idx]);
          if (kAllSet == word) {
            const size_t start = (idx << 6);
            const size_t end = (start + 64);
            for (size_t row = start; row < end; ++row) {
              func(row);
            }
          } else {
            while (word) {
              func((idx << 6) + __builtin_ctzll(word));
              word &= word - 1;
            }
          }
        });
  } else {
    forEachWord(
        begin,
        end,
        [isSet, bits, func, nulls](int32_t idx, uint64_t mask) {
          auto word = (isSet ? bits[idx] : ~bits[idx]) & mask & nulls[idx];
          if (!word) {
            return;
          }
          while (word) {
            func((idx << 6) + __builtin_ctzll(word));
            word &= word - 1;
          }
        },
        [isSet, bits, func, nulls](int32_t idx) {
          auto word = (isSet ? bits[idx] : ~bits[idx]) & nulls[idx];
          if (kAllSet == word) {
            const size_t start = (idx << 6);
            const size_t end = (start + 64);
            for (size_t row = start; row < end; ++row) {
              func(row);
            }
          } else {
            while (word) {
              func((idx << 6) + __builtin_ctzll(word));
              word &= word - 1;
            }
          }
        });
  }
}

/// Invokes a function for each set bit.
template <typename Callable>
inline void forEachSetBit(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    Callable func,
    const uint64_t* const nulls = nullptr) {
  forEachBit(bits, begin, end, true, func, nulls);
}

/// Invokes a function for each unset bit.
template <typename Callable>
inline void forEachUnsetBit(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    Callable func) {
  forEachBit(bits, begin, end, false, func);
}

/**
 * Invokes a function for each set or unset bit.
 *
 * @param begin first bit to check (inclusive)
 * @param end last bit to check (exclusive)
 * @param isSet determines whether the function is called for each
 *        set or unset bit
 * @param func function to call; takes the index of the bit and
 *        returns a boolean which terminates the loop if false
 * @return true if completed full loop, false if terminated early
 */
template <typename Callable>
bool testBits(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    bool isSet,
    Callable func) {
  return testWords(
      begin,
      end,
      [isSet, bits, func](int32_t idx, uint64_t mask) {
        auto word = (isSet ? bits[idx] : ~bits[idx]) & mask;
        if (!word) {
          return true;
        }
        while (word) {
          if (!func(idx * 64 + __builtin_ctzll(word))) {
            return false;
          }
          word &= word - 1;
        }
        return true;
      },
      [isSet, bits, func](int32_t idx) {
        auto word = (isSet ? bits[idx] : ~bits[idx]);
        if (!word) {
          return true;
        }
        while (word) {
          if (!func(idx * 64 + __builtin_ctzll(word))) {
            return false;
          }
          word &= word - 1;
        }
        return true;
      });
}

/// Invokes a function for each set bit.
template <typename Callable>
inline bool
testSetBits(const uint64_t* bits, int32_t begin, int32_t end, Callable func) {
  return testBits(bits, begin, end, true, func);
}

/// Invokes a function for each unset bit.
template <typename Callable>
inline bool
testUnsetBits(const uint64_t* bits, int32_t begin, int32_t end, Callable func) {
  return testBits(bits, begin, end, false, func);
}

inline int32_t findLastBit(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    bool value = true) {
  if (begin >= end) {
    return -1;
  }
  const auto select = [value](uint64_t word) { return value ? word : ~word; };
  auto wordIndex = end >> 6;
  const auto endOffset = end & 63;
  const auto beginWord = begin >> 6;
  const auto beginOffset = begin & 63;
  if (endOffset != 0) {
    auto mask = lowMask(endOffset);
    if (wordIndex == beginWord) {
      mask &= ~uint64_t{0} << beginOffset;
    }
    const auto word = select(bits[wordIndex]) & mask;
    if (word != 0) {
      return (wordIndex << 6) + 63 - __builtin_clzll(word);
    }
    if (wordIndex == beginWord) {
      return -1;
    }
  }

  const auto fullWordBegin = (begin + 63) >> 6;
#ifdef __AVX2__
  const auto invert = _mm256_set1_epi64x(value ? 0 : -1);
  while (wordIndex >= fullWordBegin + 4) {
    wordIndex -= 4;
    auto words =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(bits + wordIndex));
    words = _mm256_xor_si256(words, invert);
    const auto isZero = _mm256_cmpeq_epi64(words, _mm256_setzero_si256());
    const auto nonZeroLanes =
        (~_mm256_movemask_pd(_mm256_castsi256_pd(isZero))) & 0xf;
    if (nonZeroLanes != 0) {
      const auto lane = 31 - __builtin_clz(nonZeroLanes);
      const auto word = select(bits[wordIndex + lane]);
      return ((wordIndex + lane) << 6) + 63 - __builtin_clzll(word);
    }
  }
#elif defined(__ARM_FEATURE_SVE)
  while (wordIndex > fullWordBegin) {
    const auto numWords =
        std::min<int32_t>(svcntd(), wordIndex - fullWordBegin);
    wordIndex -= numWords;
    const auto active = svwhilelt_b64(int32_t{0}, numWords);
    auto words = svld1_u64(active, bits + wordIndex);
    if (!value) {
      words = svnot_u64_z(active, words);
    }
    const auto nonZero = svcmpne_n_u64(active, words, 0);
    if (svptest_any(active, nonZero)) {
      const auto lane = svlastb_u64(nonZero, svindex_u64(0, 1));
      const auto word = select(bits[wordIndex + lane]);
      return ((wordIndex + lane) << 6) + 63 - __builtin_clzll(word);
    }
  }
#elif defined(__riscv_vector)
  while (wordIndex > fullWordBegin) {
    const auto vl = __riscv_vsetvl_e64m1(wordIndex - fullWordBegin);
    wordIndex -= vl;
    auto words = __riscv_vle64_v_u64m1(bits + wordIndex, vl);
    if (!value) {
      words = __riscv_vnot_v_u64m1(words, vl);
    }
    const auto indices = __riscv_vid_v_u64m1(vl);
    const auto reverseIndices = __riscv_vrsub_vx_u64m1(indices, vl - 1, vl);
    const auto reversed = __riscv_vrgather_vv_u64m1(words, reverseIndices, vl);
    const auto nonZero = __riscv_vmsne_vx_u64m1_b64(reversed, 0, vl);
    const auto reverseLane = __riscv_vfirst_m_b64(nonZero, vl);
    if (reverseLane >= 0) {
      const auto lane = vl - 1 - reverseLane;
      const auto word = select(bits[wordIndex + lane]);
      return ((wordIndex + lane) << 6) + 63 - __builtin_clzll(word);
    }
  }
#endif
  while (wordIndex > fullWordBegin) {
    const auto word = select(bits[--wordIndex]);
    if (word != 0) {
      return (wordIndex << 6) + 63 - __builtin_clzll(word);
    }
  }
  if (beginOffset != 0) {
    const auto word = select(bits[beginWord]) & (~uint64_t{0} << beginOffset);
    if (word != 0) {
      return (beginWord << 6) + 63 - __builtin_clzll(word);
    }
  }
  return -1;
}

inline int32_t
findLastUnsetBit(const uint64_t* bits, int32_t begin, int32_t end) {
  return findLastBit(bits, begin, end, false);
}

template <bool negate>
inline void andRange(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  forEachWord(
      begin,
      end,
      [target, left, right](int32_t idx, uint64_t mask) {
        target[idx] = (target[idx] & ~mask) |
            (mask & left[idx] & (negate ? ~right[idx] : right[idx]));
      },
      [target, left, right](int32_t idx) {
        target[idx] = left[idx] & (negate ? ~right[idx] : right[idx]);
      });
}

template <bool negate>
inline void orRange(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  forEachWord(
      begin,
      end,
      [target, left, right](int32_t idx, uint64_t mask) {
        target[idx] = (target[idx] & ~mask) |
            (mask & (left[idx] | (negate ? ~right[idx] : right[idx])));
      },
      [target, left, right](int32_t idx) {
        target[idx] = left[idx] | (negate ? ~right[idx] : right[idx]);
      });
}

// Bit-wise AND: target = left AND right
inline void andBits(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  andRange<false>(target, left, right, begin, end);
}

// Bit-wise in-place AND: target = target AND right
inline void
andBits(uint64_t* target, const uint64_t* right, int32_t begin, int32_t end) {
  andRange<false>(target, target, right, begin, end);
}

// Bit-wise AND NOT: target = left AND !right
inline void andWithNegatedBits(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  andRange<true>(target, left, right, begin, end);
}

// Bit-wise in-place AND NOT: target = target AND !right
inline void andWithNegatedBits(
    uint64_t* target,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  andRange<true>(target, target, right, begin, end);
}

// Bit-wise OR: target = left OR right
inline void orBits(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  orRange<false>(target, left, right, begin, end);
}

// Bit-wise in-place OR: target = target OR right
inline void
orBits(uint64_t* target, const uint64_t* right, int32_t begin, int32_t end) {
  orRange<false>(target, target, right, begin, end);
}

// Bit-wise OR NOT: target = left OR !right
inline void orWithNegatedBits(
    uint64_t* target,
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  orRange<true>(target, left, right, begin, end);
}

// Bit-wise in-place OR NOT: target = target OR !right
inline void orWithNegatedBits(
    uint64_t* target,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  orRange<true>(target, target, right, begin, end);
}

inline bool isSubset(
    const uint64_t* sub,
    const uint64_t* super,
    int32_t begin,
    int32_t end) {
  return testWords(
      begin,
      end,
      [sub, super](int32_t idx, uint64_t mask) {
        auto subWord = sub[idx] & mask;
        return (super[idx] & subWord) == subWord;
      },
      [sub, super](int32_t idx) {
        auto subWord = sub[idx];
        return (super[idx] & subWord) == subWord;
      });
}

bool inline hasIntersection(
    const uint64_t* left,
    const uint64_t* right,
    int32_t begin,
    int32_t end) {
  if (begin >= end) {
    return false;
  }
  return !testWords(
      begin,
      end,
      [left, right](int32_t idx, uint64_t mask) {
        auto leftWord = left[idx] & mask;
        return (right[idx] & leftWord) == 0;
      },
      [left, right](int32_t idx) {
        auto leftWord = left[idx];
        return (right[idx] & leftWord) == 0;
      });
}

template <typename T = uint64_t>
inline int32_t countLeadingZeros(T word) {
  static_assert(std::is_same_v<T, uint64_t> || std::is_same_v<T, __uint128_t>);
  /// Built-in Function: int __builtin_clz (unsigned int x) returns the number
  /// of leading 0-bits in x, starting at the most significant bit position. If
  /// x is 0, the result is undefined.
  if (word == 0) {
    return sizeof(T) * 8;
  }
  if constexpr (std::is_same_v<T, uint64_t>) {
    return __builtin_clzll(word);
  } else {
    uint64_t hi = word >> 64;
    uint64_t lo = static_cast<uint64_t>(word);
    return (hi == 0) ? 64 + __builtin_clzll(lo) : __builtin_clzll(hi);
  }
}

inline uint64_t nextPowerOfTwo(uint64_t size) {
  if (size == 0) {
    return 0;
  }
  uint32_t bits = 63 - countLeadingZeros(size);
  uint64_t lower = 1ULL << bits;
  // Size is a power of 2.
  if (lower == size) {
    return size;
  }
  return 2 * lower;
}

inline bool isPowerOfTwo(uint64_t size) {
  return bits::countBits(&size, 0, sizeof(uint64_t) * 8) <= 1;
}

// Changing to specific unsigned-integer-overflow since folly adds this
// attribute when either of ASan, MSan, or TSan is enabled. This is incorrect
// because these sanitizers do not check for unsigned-integer-overflow and
// CLang and GCC now supports check for undefined behaviour sanitizer
// Should be updated in folly/CPortability.h to
// FOLLY_DISABLE_UNDEFINED_BEHAVIOR_SANITIZER
// HEADER_START
#if defined(__has_feature)
#define FOLLY_HAS_FEATURE(...) __has_feature(__VA_ARGS__)
#else
#define FOLLY_HAS_FEATURE(...) 0
#endif

#ifndef FOLLY_SANITIZE_UNDEFINED_BEHAVIOR
#if FOLLY_HAS_FEATURE(undefined_behavior_sanitizer) || \
    defined(__SANITIZER_UNDEFINED__)
#define FOLLY_SANITIZE_UNDEFINED_BEHAVIOR(...) 1
#endif
#endif

#ifdef FOLLY_SANITIZE_UNDEFINED_BEHAVIOR
#define FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR(...) \
  __attribute__((no_sanitize(__VA_ARGS__)))
#else
#define FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR(...)
#endif
// HEADER_END

// // This is the Hash128to64 function from Google's cityhash (available
// // under the MIT License).  We use it to reduce multiple 64 bit hashes
// // into a single hash.
// #if defined(FOLLY_DISABLE_UNDEFINED_BEHAVIOR_SANITIZER)
// FOLLY_DISABLE_UNDEFINED_BEHAVIOR_SANITIZER("unsigned-integer-overflow")
// #endif
/// TODO: Revert after change to folly
#if defined(FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR)
FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR("unsigned-integer-overflow")
#endif
inline uint64_t hashMix(const uint64_t upper, const uint64_t lower) noexcept {
  // Murmur-inspired hashing.
  const uint64_t kMul = 0x9ddfea08eb382d69ULL;
  uint64_t a = (lower ^ upper) * kMul;
  a ^= (a >> 47);
  uint64_t b = (upper ^ a) * kMul;
  b ^= (b >> 47);
  b *= kMul;
  return b;
}

// // Order-independent way to reduce multiple 64 bit hashes into a
// // single hash. Copied from folly/hash/Hash.h because this is not
// // defined in some versions of folly.
// #if defined(FOLLY_DISABLE_UNDEFINED_BEHAVIOR_SANITIZER)
// FOLLY_DISABLE_UNDEFINED_BEHAVIOR_SANITIZER("unsigned-integer-overflow")
// #endif
/// TODO: Revert after change to folly
#if defined(FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR)
FOLLY_DISABLE_SANITIZE_UNDEFINED_BEHAVIOR("unsigned-integer-overflow")
#endif
inline uint64_t commutativeHashMix(
    const uint64_t upper,
    const uint64_t lower) noexcept {
  // Commutative accumulator taken from this paper:
  // https://www.preprints.org/manuscript/201710.0192/v1/download
  return 3860031 + (upper + lower) * 2779 + (upper * lower * 2);
}

inline uint64_t loadPartialWord(const uint8_t* data, int32_t size) {
  // Must be declared volatile, else gcc misses aliasing in optimized mode.
  volatile uint64_t result = 0;
  auto resultPtr = reinterpret_cast<volatile uint8_t*>(&result);
  auto begin = data;
  auto toGo = size;
  if (toGo >= 4) {
    *reinterpret_cast<volatile uint32_t*>(resultPtr) =
        *reinterpret_cast<const uint32_t*>(begin);
    begin += 4;
    resultPtr += 4;
    toGo -= 4;
  }
  if (toGo >= 2) {
    *reinterpret_cast<volatile uint16_t*>(resultPtr) =
        *reinterpret_cast<const uint16_t*>(begin);
    begin += 2;
    resultPtr += 2;
    toGo -= 2;
  }
  if (toGo == 1) {
    *reinterpret_cast<volatile uint8_t*>(resultPtr) =
        *reinterpret_cast<const uint8_t*>(begin);
  }
  return result;
}

uint64_t hashBytes(uint64_t seed, const char* data, size_t size);

namespace detail {
// Returns at least 'numBits' bits of data starting at bit 'bitOffset'
// from 'source'. T must be at least 'numBits' wide. If 'numBits' bits
// from 'bitIffset' do not in T, loads the next byte to get the extra
// bits.
template <typename T>
inline T loadBits(const uint64_t* source, uint64_t bitOffset, uint8_t numBits) {
  constexpr int32_t kBitSize = 8 * sizeof(T);
  auto address = reinterpret_cast<uint64_t>(source) + bitOffset / 8;
  T word = *reinterpret_cast<const T*>(address);
  auto bit = bitOffset & 7;
  if (!bit) {
    return word;
  }
  if (numBits + bit <= kBitSize) {
    return word >> bit;
  }
  uint8_t lastByte = reinterpret_cast<const uint8_t*>(address)[sizeof(T)];
  uint64_t lastBits = static_cast<T>(lastByte) << (kBitSize - bit);
  return (word >> bit) | lastBits;
}

// Stores the 'numBits' low bits of 'word' into bits starting at the
// 'bitOffset'th bit from target. T must be at least 'numBits'
// wide. If the bit field that is stored overflows a word of T, writes
// the trailing bits in the low bits of the next byte. Preserves all
// bits below and above the written bits.
template <typename T>
inline void
storeBits(uint64_t* target, uint64_t offset, uint64_t word, uint8_t numBits) {
  constexpr int32_t kBitSize = 8 * sizeof(T);
  T* address =
      reinterpret_cast<T*>(reinterpret_cast<uint64_t>(target) + (offset / 8));
  auto bitOffset = offset & 7;
  uint64_t mask = (numBits == 64 ? ~0UL : ((1UL << numBits) - 1)) << bitOffset;
  *address = (*address & ~mask) | (mask & (word << bitOffset));
  if (numBits + bitOffset > kBitSize) {
    uint8_t* lastByteAddress = reinterpret_cast<uint8_t*>(address) + sizeof(T);
    uint8_t lastByteBits = bitOffset + numBits - kBitSize;
    uint8_t lastByteMask = (1 << lastByteBits) - 1;
    *lastByteAddress = (*lastByteAddress & ~lastByteMask) |
        (lastByteMask & (word >> (kBitSize - bitOffset)));
  }
}
} // namespace detail

// Copies a string of bits between locations in memory given by an
// address and a bit offset for source and destination.
inline void copyBits(
    const uint64_t* source,
    uint64_t sourceOffset,
    uint64_t* target,
    uint64_t targetOffset,
    uint64_t numBits) {
  uint64_t i = 0;
#if defined(__ARM_FEATURE_SVE) && defined(__aarch64__) && SVE_BITS == 256
  if ((sourceOffset & 7) == (targetOffset & 7)) {
    const uint8_t* constSrcBase =
        reinterpret_cast<const uint8_t*>(source) + (sourceOffset >> 3);
    uint8_t* srcBase = const_cast<uint8_t*>(constSrcBase);
    uint8_t* dstBase = reinterpret_cast<uint8_t*>(target) + (targetOffset >> 3);
    uint64_t bitStartOffset = 0;
    if ((sourceOffset & 7) != 0) [[unlikely]] {
      bitStartOffset = std::min<uint64_t>(8 - (sourceOffset & 7), numBits);
      auto headBits =
          detail::loadBits<uint8_t>(source, sourceOffset, bitStartOffset);
      detail::storeBits<uint8_t>(
          target, targetOffset, headBits, bitStartOffset);
      i += bitStartOffset;
      srcBase++;
      dstBase++;
    }
    svbool_t pg = svptrue_b8();
    while (i + SVE_BITS <= numBits) {
      svuint8_t curBitsCopy =
          svld1_u8(pg, srcBase + ((i - bitStartOffset) >> 3));
      svst1_u8(pg, dstBase + ((i - bitStartOffset) >> 3), curBitsCopy);
      i += SVE_BITS;
    }
  }
#endif
  for (; i + 64 <= numBits; i += 64) {
    uint64_t word = detail::loadBits<uint64_t>(source, i + sourceOffset, 64);
    detail::storeBits<uint64_t>(target, targetOffset + i, word, 64);
  }
  if (i + 32 <= numBits) {
    auto lastWord = detail::loadBits<uint32_t>(source, sourceOffset + i, 32);
    detail::storeBits<uint32_t>(target, targetOffset + i, lastWord, 32);
    i += 32;
  }
  if (i + 16 <= numBits) {
    auto lastWord = detail::loadBits<uint16_t>(source, sourceOffset + i, 16);
    detail::storeBits<uint16_t>(target, targetOffset + i, lastWord, 16);
    i += 16;
  }
  for (; i < numBits; i += 8) {
    auto copyBits = std::min<uint64_t>(numBits - i, 8);
    auto lastWord =
        detail::loadBits<uint8_t>(source, sourceOffset + i, copyBits);
    detail::storeBits<uint8_t>(target, targetOffset + i, lastWord, copyBits);
  }
}

// Copies the bits from the range starting at data + sourceOffset, to another
// range starting at data + targetOffset, where sourceOffset < targetOffset, and
// the ranges can overlap.  The bits are copied in reverse order (the last bit
// is copied first), but their relative order is preserved.
void copyBitsBackward(
    uint64_t* bits,
    uint64_t sourceOffset,
    uint64_t targetOffset,
    uint64_t numBits);

/// Copies consecutive bits from 'source' to positions in 'target' where
/// 'targetMask' has a 1. 'source' may be a prefix of 'target', so that
/// contiguous bits of source are scattered in place. The positions of 'target'
/// where 'targetMask' is 0 are 0. A sample use case is reading a column of
/// boolean with nulls. The booleans from the column get inserted into the
/// places given by ones in the present bitmap. All source, target and mask bit
/// arrays are accessed at 64 bit width and must have a minimum of 64 bits plus
/// one addressable byte after the last bit. Using std::vector as a
/// bit array without explicit padding, for example, can crash with
/// access to unmapped address if the vector happens to border on
/// unmapped memory.
void scatterBits(
    int32_t numSource,
    int32_t numTarget,
    const char* source,
    const uint64_t* targetMask,
    char* target);

/// Extract bits from integer 'a' at the corresponding bit locations specified
/// by 'mask' to contiguous low bits in return value; the remaining upper bits
/// in return value are set to zero.
template <typename T>
inline T extractBits(T a, T mask);

#ifdef __BMI2__
template <>
inline uint32_t extractBits(uint32_t a, uint32_t mask) {
  return _pext_u32(a, mask);
}
template <>
inline uint64_t extractBits(uint64_t a, uint64_t mask) {
  return _pext_u64(a, mask);
}
#else
template <typename T>
T extractBits(T a, T mask) {
#if defined(__aarch64__) || (defined(__x86_64__) && !defined(__BMI2__))
  if constexpr (std::is_same_v<T, uint32_t> || std::is_same_v<T, uint64_t>) {
    // Move selected bits into the holes below them, preserving their order.
    // Constant masks let the compiler fold the movement masks ahead of time.
    constexpr unsigned kBitsCount = 8 * sizeof(T);
    T holes = T(T(~mask) << 1);
    a &= mask;
    for (unsigned shift = 1; shift < kBitsCount; shift <<= 1) {
      T prefix = T(holes ^ T(holes << 1));
      for (unsigned distance = 2; distance < kBitsCount; distance <<= 1) {
        prefix = T(prefix ^ T(prefix << distance));
      }
      const T moving = T(prefix & mask);
      mask = T((mask ^ moving) | (moving >> shift));
      const T selected = T(a & moving);
      a = T((a ^ selected) | (selected >> shift));
      holes = T(holes & ~prefix);
    }
    return a;
  }
#endif
  constexpr int kBitsCount = 8 * sizeof(T);
  T dst = 0;
  for (int i = 0, k = 0; i < kBitsCount; ++i) {
    if (mask & 1) {
      dst |= ((a & 1) << k);
      ++k;
    }
    a >>= 1;
    mask >>= 1;
  }
  return dst;
}
#endif

// Shift the bits of unsigned 32-bit integer a left by the number of
// bits specified in shift, rotating the most-significant bit to the
// least-significant bit location, and return the unsigned result.
inline uint32_t rotateLeft(uint32_t a, int shift) {
#ifdef __BMI2__
  return _rotl(a, shift);
#else
  return (a << shift) | (a >> (32 - shift));
#endif
}

/// Shift the bits of unsigned 64-bit integer to the left by the number of
/// bits specified in shift, rotating the most-significant bit to the
/// least-significant bit location, and return the unsigned result.
inline uint64_t rotateLeft64(uint64_t a, uint32_t shift) {
  return (a << shift) | (a >> (64 - shift));
}

/// Pads bytes starting at 'pointer + padIndex' up until the next
/// offset from 'pointer' that is a multiple of 'alignment'. If
/// 'padIndex' is 5 and alignment is 16, writes 11 zero bytes to
/// [pointer + 5 ... pointer + 15 inclusive. Does not write past
/// 'pointer' + 'size' in any case. Used to initialize memory that may
/// be partly filled for use with valgring/asan.
inline void padToAlignment(
    void* pointer,
    int32_t size,
    int32_t padIndex,
    int32_t alignment) {
  auto roundEnd = std::min<int32_t>(size, bits::roundUp(padIndex, alignment));
  if (roundEnd > padIndex) {
    std::memset(
        reinterpret_cast<char*>(pointer) + padIndex, 0, roundEnd - padIndex);
  }
}

/// Returns value with the order of the bytes reversed; for example, 0xaabb
/// becomes 0xbbaa. Byte here always means exactly 8 bits.
inline __int128_t builtin_bswap128(__int128_t value) {
#if defined __has_builtin
#if __has_builtin(__builtin_bswap128)
#define BOLT_HAS_BUILTIN_BSWAP_INT128 1
  return __builtin_bswap128(value);
#endif
#endif
#if not BOLT_HAS_BUILTIN_BSWAP_INT128
  return (static_cast<__uint128_t>(__builtin_bswap64(value)) << 64) |
      __builtin_bswap64(value >> 64);
#else
#undef BOLT_HAS_BUILTIN_BSWAP_INT128
#endif
}

/// Store `bits' into the memory region pointed by `byte', at `index' (bit
/// index).  If `kSize' is 8, we store the whole byte directly; otherwise it
/// must be 4 and we store either the whole byte or the upper 4 bits only,
/// depending on the `index'.
template <int kSize>
void storeBitsToByte(uint8_t bits, uint8_t* bytes, unsigned index) {
  BOLT_DCHECK_EQ(index % kSize, 0);
  BOLT_DCHECK_EQ(bits >> kSize, 0);
  if constexpr (kSize == 8) {
    bytes[index / 8] = bits;
  } else {
    BOLT_DCHECK_EQ(kSize, 4);
    if (index % 8 == 0) {
      bytes[index / 8] = bits;
    } else {
      bytes[index / 8] |= bits << 4;
    }
  }
}

} // namespace bits
} // namespace bolt
} // namespace bytedance
