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

#include <algorithm>
#include <array>
#include <cstring>
#include <numeric>

#if XSIMD_WITH_NEON
namespace xsimd::types {
XSIMD_DECLARE_SIMD_REGISTER(
    bool,
    neon,
    detail::neon_vector_type<unsigned char>);
} // namespace xsimd::types
#endif

#if XSIMD_WITH_SVE
#include <arm_sve.h>
namespace xsimd::types {
XSIMD_DECLARE_SIMD_REGISTER(bool, sve, detail::sve_vector_type<unsigned char>);
}
#endif

namespace bytedance::bolt::simd {

namespace detail {

template <typename T, typename A>
int genericToBitMask(xsimd::batch_bool<T, A> mask) {
  static_assert(mask.size <= 32);
  return static_cast<int>(mask.mask());
}

template <typename T, typename A>
struct FromBitMask {
  FromBitMask() {
    static_assert(N <= 8);
    for (int i = 0; i < (1 << N); ++i) {
      bool tmp[N];
      for (int bit = 0; bit < N; ++bit) {
        tmp[bit] = (i & (1 << bit)) ? true : false;
      }
      memo_[i] = xsimd::batch_bool<T, A>::load_unaligned(tmp);
    }
  }

  xsimd::batch_bool<T, A> operator[](size_t i) const {
    return memo_[i];
  }

 private:
  static constexpr int N = xsimd::batch_bool<T, A>::size;
  xsimd::batch_bool<T, A> memo_[1 << N];
};

extern const FromBitMask<int32_t, xsimd::default_arch> fromBitMask32;
extern const FromBitMask<int64_t, xsimd::default_arch> fromBitMask64;

template <typename T, typename A>
struct BitMask<T, A, 1> {
  static constexpr int kAllSet = bits::lowMask(xsimd::batch_bool<T, A>::size);

#if XSIMD_WITH_AVX2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::avx2&) {
    return _mm256_movemask_epi8(mask);
  }
#endif

#if XSIMD_WITH_SSE2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sse2&) {
    return _mm_movemask_epi8(mask);
  }
#endif

#if XSIMD_WITH_NEON
  inline static int toBitMask(
      xsimd::batch_bool<T, A> mask,
      const xsimd::neon&) noexcept {
    constexpr int8x16_t kShift{
        -7, -6, -5, -4, -3, -2, -1, 0, -7, -6, -5, -4, -3, -2, -1, 0};

    uint8x16_t vmask = vshlq_u8(vandq_u8(mask, vdupq_n_u8(0x80)), kShift);
    return (vaddv_u8(vget_high_u8(vmask)) << 8) | vaddv_u8(vget_low_u8(vmask));
  }
#endif

  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericToBitMask(mask);
  }
};

template <typename T, typename A>
struct BitMask<T, A, 2> {
  static constexpr int kAllSet = bits::lowMask(xsimd::batch_bool<T, A>::size);

#if XSIMD_WITH_AVX2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::avx2&) {
    // There is no intrinsic for extracting high bits of a 16x16
    // vector.  Hence take every second bit of the high bits of a 32x1
    // vector.
    //
    // NOTE: TVL might have a more efficient implementation for this.
    return bits::extractBits<uint32_t>(_mm256_movemask_epi8(mask), 0xAAAAAAAA);
  }
#endif

#if XSIMD_WITH_SSE2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sse2&) {
    return bits::extractBits<uint32_t>(_mm_movemask_epi8(mask), 0xAAAA);
  }
#endif

#if XSIMD_WITH_NEON64
  inline static int toBitMask(
      xsimd::batch_bool<T, A> mask,
      const xsimd::neon&) noexcept {
    uint8x16_t mask_tmp = reinterpret_cast<uint8x16_t>(mask.data);

    // == _mm_movemask_epi8
    constexpr int8x16_t kShift{
        -7, -6, -5, -4, -3, -2, -1, 0, -7, -6, -5, -4, -3, -2, -1, 0};
    uint8x16_t vmask = vshlq_u8(vandq_u8(mask_tmp, vdupq_n_u8(0x80)), kShift);
    auto tmp =
        (vaddv_u8(vget_high_u8(vmask)) << 8) | vaddv_u8(vget_low_u8(vmask));

    return bits::extractBits<uint32_t>(tmp, 0xAAAA);
  }
#endif

#if XSIMD_WITH_SVE
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sve&) {
    svuint16_t onc = svdup_u16(1);
    svuint16_t inv = svindex_u16(0, 1);
    svuint16_t pow = svlsl_m(svptrue_b16(), onc, inv);
    uint32_t nullsres = svaddv(mask, pow);
    return nullsres;
  }
#endif

  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericToBitMask(mask);
  }
};

template <typename T, typename A>
struct BitMask<T, A, 4> {
  static constexpr int kAllSet = bits::lowMask(xsimd::batch_bool<T, A>::size);

#if XSIMD_WITH_AVX
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::avx&) {
    return _mm256_movemask_ps(reinterpret_cast<__m256>(mask.data));
  }
#endif

#if XSIMD_WITH_SSE2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sse2&) {
    return _mm_movemask_ps(reinterpret_cast<__m128>(mask.data));
  }
#endif

#if XSIMD_WITH_NEON64
  inline static int toBitMask(
      xsimd::batch_bool<T, A> mask,
      const xsimd::neon&) noexcept {
    // _mm_movemask_ps in ARM NEON
    // https://developer.arm.com/documentation/dui0472/m/Using-NEON-Support/NEON-intrinsics-for-shifts-by-signed-variable
    // shift sign bit: 10...00 x 4 => 00...01 x 4
    uint32x4_t tmp = vshrq_n_u32(mask.data, 31);

    // shift & reduction add
    // 0001, 0001, 0001, 0001 =>  0001, 0010, 0100, 1000
    // 0001 + 0010 + 100 + 1000
    constexpr int32x4_t shift{0, 1, 2, 3};
    return vaddvq_u32(vshlq_u32(tmp, shift));
  }
#endif

#if XSIMD_WITH_SVE
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sve&) {
    svuint32_t onc = svdup_u32(1);
    svuint32_t inv = svindex_u32(0, 1);
    svuint32_t pow = svlsl_m(svptrue_b32(), onc, inv);
    uint8_t nullsres = svaddv(mask, pow);
    return nullsres;
  }
#endif

  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericToBitMask(mask);
  }

  static xsimd::batch_bool<T, A> fromBitMask(
      int mask,
      const xsimd::default_arch&) {
    return fromBitMask32[mask];
  }
};

template <typename T, typename A>
struct BitMask<T, A, 8> {
  static constexpr int kAllSet = bits::lowMask(xsimd::batch_bool<T, A>::size);

#if XSIMD_WITH_AVX
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::avx&) {
    return _mm256_movemask_pd(reinterpret_cast<__m256d>(mask.data));
  }
#endif

#if XSIMD_WITH_SSE2
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sse2&) {
    return _mm_movemask_pd(reinterpret_cast<__m128d>(mask.data));
  }
#endif

#if XSIMD_WITH_NEON64
  inline static int toBitMask(
      xsimd::batch_bool<T, A> mask,
      const xsimd::neon&) noexcept {
    uint64x2_t input =
        vreinterpretq_u64_f64(reinterpret_cast<float64x2_t>(mask.data));
    uint64x2_t high_bits = vshrq_n_u64(input, 63);
    return (
        int)(vgetq_lane_u64(high_bits, 0) | (vgetq_lane_u64(high_bits, 1) << 1));
  }
#endif

#if XSIMD_WITH_SVE
  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::sve&) {
    svuint64_t onc = svdup_u64(1);
    svuint64_t inv = svindex_u64(0, 1);
    svuint64_t pow = svlsl_m(svptrue_b64(), onc, inv);
    uint32_t nullsres = svaddv(mask, pow);
    return nullsres;
  }
#endif

  static int toBitMask(xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericToBitMask(mask);
  }

  static xsimd::batch_bool<T, A> fromBitMask(
      int mask,
      const xsimd::default_arch&) {
    return fromBitMask64[mask];
  }
};

} // namespace detail

template <typename A>
int32_t indicesOfSetBits(
    const uint64_t* bits,
    int32_t begin,
    int32_t end,
    int32_t* result,
    const A&) {
  if (end <= begin) {
    return 0;
  }
  int32_t row = begin & ~63;
  auto originalResult = result;
  int32_t endWord = bits::roundUp(end, 64) / 64;
  auto firstWord = begin / 64;
  for (auto wordIndex = firstWord; wordIndex < endWord; ++wordIndex) {
    uint64_t word = bits[wordIndex];
    if (!word) {
      row += 64;
      continue;
    }
    if (wordIndex == firstWord && begin != firstWord * 64) {
      word &= bits::highMask(64 - (begin - firstWord * 64));
      if (!word) {
        row += 64;
        continue;
      }
    }
    if (wordIndex == endWord - 1) {
      int32_t lastBits = end - (endWord - 1) * 64;
      if (lastBits < 64) {
        word &= bits::lowMask(lastBits);
        if (!word) {
          break;
        }
      }
    }
    if (result - originalResult < (row >> 2)) {
      do {
        *result++ = __builtin_ctzll(word) + row;
        word = word & (word - 1);
      } while (word);
      row += 64;
    } else {
      for (auto byteCnt = 0; byteCnt < 8; ++byteCnt) {
        uint8_t byte = word;
        word = word >> 8;
        if (byte) {
          using Batch = xsimd::batch<int32_t, A>;
          auto indices = byteSetBits(byte);
          if constexpr (Batch::size == 8) {
            (Batch::load_aligned(indices) + row).store_unaligned(result);
            result += __builtin_popcount(byte);
          } else {
            static_assert(Batch::size == 4);
            auto lo = byte & ((1 << 4) - 1);
            auto hi = byte >> 4;
            int pop = 0;
            if (lo) {
              (Batch::load_aligned(indices) + row).store_unaligned(result);
              pop = __builtin_popcount(lo);
              result += pop;
            }
            if (hi) {
              (Batch::load_unaligned(indices + pop) + row)
                  .store_unaligned(result);
              result += __builtin_popcount(hi);
            }
          }
        }
        row += 8;
      }
    }
  }
  return result - originalResult;
}

namespace detail {

template <typename T, typename A>
struct LeadingMask {
  LeadingMask() {
    bool tmp[N]{};
    for (int i = 0; i < N; ++i) {
      memo_[i] = xsimd::batch_bool<T, A>::load_unaligned(tmp);
      tmp[i] = true;
    }
    memo_[N] = xsimd::batch_bool<T, A>::load_unaligned(tmp);
  }

  xsimd::batch_bool<T, A> operator[](size_t i) const {
    return memo_[i];
  }

 private:
  static constexpr int N = xsimd::batch_bool<T, A>::size;
  xsimd::batch_bool<T, A> memo_[N + 1];
};

extern const LeadingMask<int32_t, xsimd::default_arch> leadingMask32;
extern const LeadingMask<int64_t, xsimd::default_arch> leadingMask64;

template <typename T, typename A>
xsimd::batch_bool<T, xsimd::default_arch> leadingMask(int i, const A&);

template <>
inline xsimd::batch_bool<int32_t, xsimd::default_arch> leadingMask(
    int i,
    const xsimd::default_arch&) {
  return leadingMask32[i];
}

template <>
inline xsimd::batch_bool<float, xsimd::default_arch> leadingMask(
    int i,
    const xsimd::default_arch&) {
  return xsimd::batch_bool_cast<float>(leadingMask32[i]);
}

template <>
inline xsimd::batch_bool<int64_t, xsimd::default_arch> leadingMask(
    int i,
    const xsimd::default_arch&) {
  return leadingMask64[i];
}

template <>
inline xsimd::batch_bool<double, xsimd::default_arch> leadingMask(
    int i,
    const xsimd::default_arch&) {
  return xsimd::batch_bool_cast<double>(leadingMask64[i]);
}

} // namespace detail

template <typename T, typename A>
xsimd::batch_bool<T, A> leadingMask(int n, const A& arch) {
  constexpr int N = xsimd::batch_bool<T, A>::size;
  return detail::leadingMask<T, A>(std::min(n, N), arch);
}

namespace detail {

template <typename T, typename A>
struct CopyWord {
  static void apply(void* to, const void* from) {
    std::memcpy(to, from, sizeof(T));
  }
};

template <typename A>
struct CopyWord<xsimd::batch<int8_t, A>, A> {
  static void apply(void* to, const void* from) {
    xsimd::batch<int8_t, A>::load_unaligned(
        reinterpret_cast<const int8_t*>(from))
        .store_unaligned(reinterpret_cast<int8_t*>(to));
  }
};

// Copies one element of T and advances 'to', 'from', and 'bytes' by
// sizeof(T). Returns false if 'bytes' went to 0.
template <typename T, typename A>
inline bool copyNextWord(void*& to, const void*& from, size_t& bytes) {
  if (bytes >= sizeof(T)) {
    CopyWord<T, A>::apply(to, from);
    bytes -= sizeof(T);
    if (!bytes) {
      return false;
    }
    from = addBytes(from, sizeof(T));
    to = addBytes(to, sizeof(T));
    return true;
  }
  return true;
}
} // namespace detail

template <typename A>
inline void memcpy(void* to, const void* from, size_t bytes, const A& arch) {
  while (bytes >= batchByteSize(arch)) {
    if (!detail::copyNextWord<xsimd::batch<int8_t, A>, A>(to, from, bytes)) {
      return;
    }
  }
  while (bytes >= static_cast<int64_t>(sizeof(int64_t))) {
    if (!detail::copyNextWord<int64_t, A>(to, from, bytes)) {
      return;
    }
  }
  if (!detail::copyNextWord<int32_t, A>(to, from, bytes)) {
    return;
  }
  if (!detail::copyNextWord<int16_t, A>(to, from, bytes)) {
    return;
  }
  detail::copyNextWord<int8_t, A>(to, from, bytes);
}

namespace detail {

template <typename T, typename A>
struct SetWord {
  static void apply(void* to, T data) {
    std::memcpy(to, &data, sizeof(T));
  }
};

template <typename A>
struct SetWord<xsimd::batch<int8_t, A>, A> {
  static void apply(void* to, xsimd::batch<int8_t, A> data) {
    data.store_unaligned(reinterpret_cast<int8_t*>(to));
  }
};

template <typename T, typename A>
inline bool setNextWord(void*& to, T data, size_t& bytes, const A&) {
  if (bytes >= sizeof(T)) {
    SetWord<T, A>::apply(to, data);
    bytes -= sizeof(T);
    if (!bytes) {
      return false;
    }
    to = addBytes(to, sizeof(T));
    return true;
  }
  return true;
}

} // namespace detail

template <typename A>
void memset(void* to, char data, size_t bytes, const A& arch) {
  auto v = xsimd::batch<int8_t, A>::broadcast(data);
  while (bytes >= batchByteSize(arch)) {
    if (!detail::setNextWord(to, v, bytes, arch)) {
      return;
    }
  }
  int64_t data64;
  std::memcpy(&data64, &v, sizeof(data64));
  while (bytes >= static_cast<int64_t>(sizeof(int64_t))) {
    if (!detail::setNextWord<int64_t>(to, data64, bytes, arch)) {
      return;
    }
  }
  if (!detail::setNextWord<int32_t>(to, data64, bytes, arch)) {
    return;
  }
  if (!detail::setNextWord<int16_t>(to, data64, bytes, arch)) {
    return;
  }
  detail::setNextWord<int8_t>(to, data64, bytes, arch);
}

namespace detail {

template <typename T, typename A, int kScale, typename IndexType>
xsimd::batch<T, A> genericGather(const T* base, const IndexType* indices) {
  constexpr int N = xsimd::batch<T, A>::size;
  alignas(A::alignment()) T dst[N];
  auto bytes = reinterpret_cast<const char*>(base);
  for (int i = 0; i < N; ++i) {
    std::memcpy(&dst[i], bytes + indices[i] * kScale, sizeof(T));
  }
  return xsimd::batch<T, A>::load_aligned(dst);
}

template <typename T, typename A, int kScale, typename IndexType>
xsimd::batch<T, A> genericMaskGather(
    xsimd::batch<T, A> src,
    xsimd::batch_bool<T, A> mask,
    const T* base,
    const IndexType* indices) {
  constexpr int N = xsimd::batch<T, A>::size;
  alignas(A::alignment()) T dst[N];
  alignas(A::alignment()) T sr[N];
  alignas(A::alignment()) bool ma[N];
  src.store_aligned(sr);
  mask.store_aligned(ma);
  auto bytes = reinterpret_cast<const char*>(base);
  for (int i = 0; i < N; ++i) {
    if (ma[i]) {
      std::memcpy(&dst[i], bytes + indices[i] * kScale, sizeof(T));
    } else {
      dst[i] = sr[i];
    }
  }
  return xsimd::batch<T, A>::load_aligned(dst);
}

template <typename T, typename A>
struct Gather<T, int32_t, A, 2> {
  using VIndexType = xsimd::batch<int32_t, A>;

  // Load 8 indices only.
  static VIndexType loadIndices(const int32_t* indices, const A& arch) {
    return Gather<int32_t, int32_t, A>::loadIndices(indices, arch);
  }
};

template <typename T, typename A>
struct Gather<T, int32_t, A, 4> {
  using VIndexType = xsimd::batch<int32_t, A>;

  static VIndexType loadIndices(const int32_t* indices, const xsimd::common&) {
    return xsimd::load_unaligned<A>(indices);
  }

  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::avx2& arch) {
    return apply<kScale>(base, loadIndices(indices, arch), arch);
  }

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::sve& arch) {
    if constexpr (kScale != sizeof(T)) {
      return genericGather<T, A, kScale>(base, indices);
    }
    svint32_t hashes_vec = svld1_s32(svptrue_b32(), indices);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svld1_gather_s32index_s32(
            svptrue_b32(), reinterpret_cast<const int32_t*>(base), hashes_vec));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::common&) {
    return genericGather<T, A, kScale>(base, indices);
  }

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, VIndexType vindex, const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_i32gather_epi32(
            reinterpret_cast<const int32_t*>(base), vindex, kScale));
  }
#endif

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, VIndexType vindex, const xsimd::sve&) {
    alignas(A::alignment()) int32_t indices[vindex.size];
    vindex.store_aligned(indices);
    svint32_t hashes_vec = svld1_s32(svptrue_b32(), indices);
    return genericGather<T, A, kScale>(base, indices);
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, VIndexType vindex, const xsimd::common&) {
    alignas(A::alignment()) int32_t indices[vindex.size];
    vindex.store_aligned(indices);
    return genericGather<T, A, kScale>(base, indices);
  }

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int32_t* indices,
      const xsimd::avx2& arch) {
    return maskApply<kScale>(src, mask, base, loadIndices(indices, arch), arch);
  }

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int32_t* indices,
      const xsimd::sve& arch) {
    if constexpr (kScale != sizeof(T)) {
      return genericMaskGather<T, A, kScale>(src, mask, base, indices);
    }
    svint32_t result = svld1_gather_s32index_s32(
        mask, reinterpret_cast<const int32_t*>(base), svld1_s32(mask, indices));
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svsel_s32(mask, result, src));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int32_t* indices,
      const xsimd::common&) {
    return genericMaskGather<T, A, kScale>(src, mask, base, indices);
  }

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      VIndexType vindex,
      const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_mask_i32gather_epi32(
            reinterpret_cast<__m256i>(src.data),
            reinterpret_cast<const int32_t*>(base),
            vindex,
            reinterpret_cast<__m256i>(mask.data),
            kScale));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      VIndexType vindex,
      const xsimd::common&) {
    alignas(A::alignment()) int32_t indices[vindex.size];
    vindex.store_aligned(indices);
    return genericMaskGather<T, A, kScale>(src, mask, base, indices);
  }
};

template <typename T, typename A>
struct Gather<T, int32_t, A, 8> {
#if XSIMD_WITH_AVX
  static xsimd::batch<int32_t, xsimd::sse2> loadIndices(
      const int32_t* indices,
      const xsimd::avx&) {
    return _mm_lddqu_si128(reinterpret_cast<const __m128i*>(indices));
  }
#endif

  static Batch64<int32_t> loadIndices(
      const int32_t* indices,
      const xsimd::common&) {
    static_assert(xsimd::batch<T, A>::size == Batch64<int32_t>::size);
    return Batch64<int32_t>::load_unaligned(indices);
  }

#if (XSIMD_WITH_SVE && SVE_BITS == 256)
  static Batch128<int32_t> loadIndices(
      const int32_t* indices,
      const xsimd::sve&) {
    return Batch128<int32_t>::load_unaligned(indices);
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::avx2& arch) {
    return apply<kScale>(base, loadIndices(indices, arch), arch);
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::common&) {
    return genericGather<T, A, kScale>(base, indices);
  }

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int32_t* indices, const xsimd::sve& arch) {
    if constexpr (kScale != sizeof(T)) {
      return genericGather<T, A, kScale>(base, indices);
    }
    svint32_t hashes_vec = svld1_s32(svptrue_b32(), indices);
    svint64_t idx64_lo = svunpklo_s64(hashes_vec);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svld1_gather_s64index_s64(
            svptrue_b64(), reinterpret_cast<const int64_t*>(base), idx64_lo));
  }
#endif

#if (XSIMD_WITH_SVE && SVE_BITS == 256)
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, Batch128<int32_t> vindex, const xsimd::sve&) {
    alignas(A::alignment()) int32_t indices[vindex.size];
    vindex.store_unaligned(indices);
    if constexpr (kScale != sizeof(T)) {
      return genericGather<T, A, kScale>(base, indices);
    }
    svint32_t hashes_vec = svld1_s32(svptrue_b32(), indices);
    svint64_t idx64_lo = svunpklo_s64(hashes_vec);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svld1_gather_s64index_s64(
            svptrue_b64(), reinterpret_cast<const int64_t*>(base), idx64_lo));
  }
#endif

#if (XSIMD_WITH_SVE && SVE_BITS == 128)
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, Batch64<int32_t> vindex, const xsimd::sve&) {
    constexpr int N = xsimd::batch<T, A>::size;
    alignas(A::alignment()) T dst[N];
    auto bytes = reinterpret_cast<const char*>(base);
    for (int i = 0; i < N; ++i) {
      dst[i] = *reinterpret_cast<const T*>(bytes + vindex.data[i] * kScale);
    }
    return xsimd::load_aligned(dst);
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A> apply(
      const T* base,
      xsimd::batch<int32_t, xsimd::sse2> vindex,
      const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_i32gather_epi64(
            reinterpret_cast<const long long*>(base), vindex, kScale));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int32_t* indices,
      const xsimd::common&) {
    return genericMaskGather<T, A, kScale>(src, mask, base, indices);
  }

#if (XSIMD_WITH_SVE && SVE_BITS == 128)
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      Batch64<int32_t> vindex,
      const xsimd::sve& arch) {
    constexpr int N = Batch64<int32_t>::size;
    alignas(A::alignment()) int32_t indices[N];
    vindex.store_unaligned(indices);
    return maskApply<kScale>(src, mask, base, indices, arch);
  }
#endif

#if (XSIMD_WITH_SVE && SVE_BITS == 256)
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      Batch128<int32_t> vindex,
      const xsimd::sve& arch) {
    constexpr int N = Batch128<int32_t>::size;
    alignas(A::alignment()) int32_t indices[N];
    vindex.store_unaligned(indices);
    if constexpr (kScale != sizeof(T)) {
      return genericMaskGather<T, A, kScale>(src, mask, base, indices);
    }
    svint32_t hashes_vec = svld1_s32(svptrue_b32(), indices);
    svint64_t idx64_lo = svunpklo_s64(hashes_vec);
    svint64_t result = svld1_gather_s64index_s64(
        mask, reinterpret_cast<const int64_t*>(base), idx64_lo);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svsel_s64(mask, result, src));
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int32_t* indices,
      const xsimd::avx2& arch) {
    return maskApply<kScale>(src, mask, base, loadIndices(indices, arch), arch);
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      xsimd::batch<int32_t, xsimd::sse2> vindex,
      const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_mask_i32gather_epi64(
            reinterpret_cast<__m256i>(src.data),
            reinterpret_cast<const long long*>(base),
            vindex,
            reinterpret_cast<__m256i>(mask.data),
            kScale));
  }
#endif
};

template <typename T, typename A>
struct Gather<T, int64_t, A, 8> {
  using VIndexType = xsimd::batch<int64_t, A>;

  static VIndexType loadIndices(const int64_t* indices, const xsimd::common&) {
    return xsimd::load_unaligned<A>(indices);
  }

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int64_t* indices, const xsimd::avx2& arch) {
    return apply<kScale>(base, loadIndices(indices, arch), arch);
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, VIndexType vindex, const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_i64gather_epi64(
            reinterpret_cast<const long long*>(base), vindex, kScale));
  }
#endif

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int64_t* indices, const xsimd::sve& arch) {
    if constexpr (kScale != sizeof(T)) {
      return genericGather<T, A, kScale>(base, indices);
    }
    svint64_t hashes_vec = svld1_s64(svptrue_b64(), indices);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svld1_gather_s64index_s64(
            svptrue_b64(), reinterpret_cast<const int64_t*>(base), hashes_vec));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A>
  apply(const T* base, const int64_t* indices, const xsimd::common&) {
    return genericGather<T, A, kScale>(base, indices);
  }

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int64_t* indices,
      const xsimd::avx2& arch) {
    return maskApply<kScale>(src, mask, base, loadIndices(indices, arch), arch);
  }

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      const int64_t* indices,
      const xsimd::sve& arch) {
    if constexpr (kScale != sizeof(T)) {
      return genericMaskGather<T, A, kScale>(src, mask, base, indices);
    }
    svint64_t result = svld1_gather_s64index_s64(
        mask, reinterpret_cast<const int64_t*>(base), svld1_s64(mask, indices));
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svsel_s64(mask, result, src));
  }
#endif

#if XSIMD_WITH_AVX2
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      VIndexType vindex,
      const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_mask_i64gather_epi64(
            src,
            reinterpret_cast<const long long*>(base),
            vindex,
            mask,
            kScale));
  }
#endif

#if XSIMD_WITH_SVE
  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      VIndexType vindex,
      const xsimd::sve&) {
    alignas(A::alignment()) int64_t indices[vindex.size];
    vindex.store_aligned(indices);
    if constexpr (kScale != sizeof(T)) {
      return genericMaskGather<T, A, kScale>(src, mask, base, indices);
    }
    svint64_t result = svld1_gather_s64index_s64(
        mask, reinterpret_cast<const int64_t*>(base), svld1_s64(mask, indices));
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        svsel_s64(mask, result, src));
  }
#endif

  template <int kScale>
  static xsimd::batch<T, A> maskApply(
      xsimd::batch<T, A> src,
      xsimd::batch_bool<T, A> mask,
      const T* base,
      VIndexType vindex,
      const xsimd::common&) {
    alignas(A::alignment()) int64_t indices[vindex.size];
    vindex.store_aligned(indices);
    return genericMaskGather<T, A, kScale>(src, mask, base, indices);
  }
};

// Concatenates the low 16 bits of each lane in 'x' and 'y' and
// returns the result as 16x16 bits.
template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::common&);

#if XSIMD_WITH_SSE4_1
template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::sse4_1&) {
  return _mm_packus_epi32(x & 0xFFFF, y & 0xFFFF);
}
#endif

#if XSIMD_WITH_NEON
template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::neon&) {
  return vcombine_s16(vmovn_s32(x), vmovn_s32(y));
}
#endif

#if XSIMD_WITH_SVE
template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::sve&) {
  return svuzp1_s16(svreinterpret_s16_s32(x), svreinterpret_s16_s32(y));
}
#endif

template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::common&) {
  constexpr std::size_t size = xsimd::batch<int32_t, A>::size;
  int32_t xArr[size];
  int32_t yArr[size];
  int16_t resultArr[2 * size];

  x.store_unaligned(xArr);
  y.store_unaligned(yArr);

  for (std::size_t i = 0; i < size; ++i) {
    resultArr[i] = static_cast<int16_t>(xArr[i]);
    resultArr[i + size] = static_cast<int16_t>(yArr[i]);
  }
  return xsimd::batch<int16_t, A>::load_unaligned(resultArr);
}

#if XSIMD_WITH_AVX2
template <typename A>
xsimd::batch<int16_t, A> pack32(
    xsimd::batch<int32_t, A> x,
    xsimd::batch<int32_t, A> y,
    const xsimd::avx2&) {
  constexpr int64_t k64Low16 = 0x0000ffff0000ffff;
  auto lows = _mm256_inserti128_si256(x, _mm256_extracti128_si256(y, 0), 1);
  auto highs = _mm256_inserti128_si256(y, _mm256_extracti128_si256(x, 1), 0);
  return _mm256_packus_epi32(lows & k64Low16, highs & k64Low16);
}
#endif

template <typename T, typename A>
xsimd::batch<T, A> genericPermute(xsimd::batch<T, A> data, const int32_t* idx) {
  constexpr int N = xsimd::batch<T, A>::size;
  alignas(A::alignment()) T src[N];
  alignas(A::alignment()) T dst[N];
  data.store_aligned(src);
  for (int i = 0; i < N; ++i) {
    dst[i] = src[idx[i]];
  }
  return xsimd::load_aligned<A>(dst);
}

template <typename T, typename A>
xsimd::batch<T, A> genericPermute(
    xsimd::batch<T, A> data,
    xsimd::batch<int32_t, A> idx) {
  static_assert(data.size >= idx.size);
  alignas(A::alignment()) int32_t pos[idx.size];
  idx.store_aligned(pos);
  return genericPermute(data, pos);
}

template <typename T>
Batch64<T> genericPermute(Batch64<T> data, Batch64<int32_t> idx) {
  static_assert(data.size >= idx.size);
  Batch64<T> ans;
  for (size_t i = 0; i < idx.size; ++i) {
    ans.data[i] = data.data[idx.data[i]];
  }
  return ans;
}

template <typename T>
Batch128<T> genericPermute(Batch128<T> data, Batch128<int32_t> idx) {
  static_assert(data.size >= idx.size);
  Batch128<T> ans;
  for (int i = 0; i < idx.size; ++i) {
    ans.data[i] = data.data[idx.data[i]];
  }
  return ans;
}

template <typename T, typename A, size_t kSizeT = sizeof(T)>
struct Permute;

template <typename T, typename A>
struct Permute<T, A, 4> {
  static xsimd::batch<T, A> apply(
      xsimd::batch<T, A> data,
      xsimd::batch<int32_t, A> idx,
      const xsimd::common&) {
    return genericPermute(data, idx);
  }

  static HalfBatch<T, A>
  apply(HalfBatch<T, A> data, HalfBatch<int32_t, A> idx, const xsimd::common&) {
    return genericPermute(data, idx);
  }

#if XSIMD_WITH_AVX2
  static xsimd::batch<T, A> apply(
      xsimd::batch<T, A> data,
      xsimd::batch<int32_t, A> idx,
      const xsimd::avx2&) {
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_permutevar8x32_epi32(reinterpret_cast<__m256i>(data.data), idx));
  }
#endif

#if XSIMD_WITH_SVE
  static xsimd::batch<T, A> apply(
      xsimd::batch<T, A> data,
      xsimd::batch<int32_t, A> idx,
      const xsimd::sve&) {
    if constexpr (std::is_same_v<T, float>) {
      svfloat32_t result =
          svtbl_f32(data.data, svreinterpret_u32_s32(idx.data));
      return reinterpret_cast<decltype(data.data)>(result);
    } else {
      svint32_t result = svtbl_s32(data.data, svreinterpret_u32_s32(idx.data));
      return reinterpret_cast<decltype(data.data)>(result);
    }
  }
#endif

#if XSIMD_WITH_AVX
  static HalfBatch<T, A>
  apply(HalfBatch<T, A> data, HalfBatch<int32_t, A> idx, const xsimd::avx&) {
    return reinterpret_cast<typename HalfBatch<T, A>::register_type>(
        _mm_permutevar_ps(reinterpret_cast<__m128>(data.data), idx));
  }
#endif
};

} // namespace detail

template <int kScale, typename A>
xsimd::batch<int16_t, A> gather(
    const int16_t* base,
    const int32_t* indices,
    int numIndices,
    const A& arch) {
  auto first = maskGather<int32_t, int32_t, kScale>(
      xsimd::batch<int32_t, A>::broadcast(0),
      leadingMask<int32_t>(numIndices, arch),
      reinterpret_cast<const int32_t*>(base),
      indices,
      arch);
  xsimd::batch<int32_t, A> second;
  constexpr int kIndicesBatchSize = xsimd::batch<int32_t, A>::size;
  if (numIndices > kIndicesBatchSize) {
    second = maskGather<int32_t, int32_t, kScale>(
        xsimd::batch<int32_t, A>::broadcast(0),
        leadingMask<int32_t>(numIndices - kIndicesBatchSize, arch),
        reinterpret_cast<const int32_t*>(base),
        indices + kIndicesBatchSize,
        arch);
  } else {
    second = xsimd::batch<int32_t, A>::broadcast(0);
  }
  auto packed = detail::pack32(first, second, arch);
  return packed;
}

namespace detail {

template <typename A>
uint8_t gather8BitsImpl(
    const void* bits,
    xsimd::batch<int32_t, A> vindex,
    int32_t numIndices,
    const xsimd::common&) {
  alignas(A::alignment()) int32_t indices[vindex.size];
  vindex.store_aligned(indices);
  auto base = reinterpret_cast<const char*>(bits);
  uint8_t ans = 0;
  for (int i = 0, n = std::min<int>(vindex.size, numIndices); i < n; ++i) {
    bits::setBit(&ans, i, bits::isBitSet(base, indices[i]));
  }
  return ans;
}

#if XSIMD_WITH_AVX2
template <typename A>
uint8_t gather8BitsImpl(
    const void* bits,
    xsimd::batch<int32_t, A> vindex,
    int32_t numIndices,
    const xsimd::avx2&) {
  // Computes 8 byte addresses, and 8 bit masks.  The low bits of the
  // row select the bit mask, the rest of the bits are the byte
  // offset.  There is an AND which will be zero if the bit is not set.
  // This is finally converted to a mask with a negated SIMD
  // comparison with 0.
  static const xsimd::batch<int32_t, A> kByteBits = {
      1, 2, 4, 8, 16, 32, 64, 128};
  auto maskV = detail::Permute<int32_t, A>::apply(kByteBits, vindex & 7, A{});
  auto zero = xsimd::batch<int32_t, A>::broadcast(0);
  auto data = detail::Gather<int32_t, int32_t, A>::template maskApply<1>(
      zero,
      leadingMask<int32_t>(numIndices, A{}),
      reinterpret_cast<const int32_t*>(bits),
      vindex >> 3,
      A{});
  return allSetBitMask<int32_t>(A{}) ^ toBitMask((data & maskV) == zero, A{});
}
#endif

} // namespace detail

template <typename A>
uint8_t gather8Bits(
    const void* bits,
    xsimd::batch<int32_t, A> vindex,
    int32_t numIndices,
    const A& arch) {
  return detail::gather8BitsImpl(bits, vindex, numIndices, arch);
}

namespace detail {

template <typename T, typename A>
xsimd::batch<T, A> genericMaskLoad(
    const T* addr,
    xsimd::batch_bool<T, A> mask) {
  // A masked-off lane may be past the end of the input.
  T values[xsimd::batch<T, A>::size]{};
  static_assert(mask.size <= 16);
  uint16_t selected = toBitMask(mask);
  while (selected) {
    const auto i = bits::getAndClearLastSetBit(selected);
    values[i] = addr[i];
  }
  return xsimd::batch<T, A>::load_unaligned(values);
}

template <typename T, typename A>
struct MaskLoad<T, A, 4> {
  static xsimd::batch<T, A>
  apply(const T* addr, xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericMaskLoad(addr, mask);
  }

#if XSIMD_WITH_AVX2
  static xsimd::batch<T, A>
  apply(const T* addr, xsimd::batch_bool<T, A> mask, const xsimd::avx2&) {
    return _mm256_maskload_epi32(addr, mask);
  }
#endif
};

template <typename T, typename A>
struct MaskLoad<T, A, 8> {
  static xsimd::batch<T, A>
  apply(const T* addr, xsimd::batch_bool<T, A> mask, const xsimd::common&) {
    return genericMaskLoad(addr, mask);
  }

#if XSIMD_WITH_AVX2
  static xsimd::batch<T, A>
  apply(const T* addr, xsimd::batch_bool<T, A> mask, const xsimd::avx2&) {
    return _mm256_maskload_epi64(addr, mask);
  }
#endif
};

} // namespace detail

namespace detail {

template <typename A>
struct GetHalf<int64_t, int32_t, A> {
#if XSIMD_WITH_AVX2
  template <bool kSecond>
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::avx2&) {
    return _mm256_cvtepi32_epi64(_mm256_extracti128_si256(data, kSecond));
  }
#endif

#if XSIMD_WITH_SSE4_1
  template <bool kSecond>
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::sse4_1&) {
    return _mm_cvtepi32_epi64(
        _mm_set_epi64x(0, _mm_extract_epi64(data, kSecond)));
  }
#endif

  template <bool kSecond>
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::common&) {
    constexpr std::size_t input_size = xsimd::batch<int32_t, A>::size;
    constexpr std::size_t half_size = input_size / 2;

    alignas(A::alignment()) std::array<int32_t, input_size> input_buffer;
    data.store_aligned(input_buffer.data());

    alignas(A::alignment()) std::array<int64_t, half_size> output_buffer;
    for (std::size_t i = 0; i < half_size; ++i) {
      output_buffer[i] = static_cast<int64_t>(
          kSecond ? input_buffer[i + half_size] : input_buffer[i]);
    }

    return xsimd::load_aligned(output_buffer.data());
  }

#if XSIMD_WITH_NEON
  template <bool kSecond>
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::neon&) {
    int32x2_t half;
    if constexpr (!kSecond) {
      half = vget_low_s32(data);
    } else {
      half = vget_high_s32(data);
    }
    return vmovl_s32(half);
  }
#endif
};

template <typename A>
struct GetHalf<uint64_t, int32_t, A> {
#if XSIMD_WITH_AVX2
  template <bool kSecond>
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::avx2&) {
    return _mm256_cvtepu32_epi64(_mm256_extracti128_si256(data, kSecond));
  }
#endif

#if XSIMD_WITH_SSE4_1
  template <bool kSecond>
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::sse4_1&) {
    return _mm_cvtepu32_epi64(
        _mm_set_epi64x(0, _mm_extract_epi64(data, kSecond)));
  }
#endif

#if XSIMD_WITH_NEON
  template <bool kSecond>
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::neon&) {
    int32x2_t half;
    if constexpr (!kSecond) {
      half = vget_low_s32(data);
    } else {
      half = vget_high_s32(data);
    }
    return vmovl_u32(vreinterpret_u32_s32(half));
  }
#endif

  template <bool kSecond>
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::common&) {
    constexpr std::size_t input_size = xsimd::batch<int32_t, A>::size;
    constexpr std::size_t half_size = input_size / 2;
    alignas(A::alignment()) std::array<int32_t, input_size> input_buffer;
    data.store_aligned(input_buffer.data());
    alignas(A::alignment()) std::array<uint64_t, half_size> output_buffer;
    for (std::size_t i = 0; i < half_size; ++i) {
      output_buffer[i] = static_cast<uint64_t>(
          kSecond ? static_cast<uint32_t>(input_buffer[i + half_size])
                  : static_cast<uint32_t>(input_buffer[i]));
    }
    return xsimd::load_aligned(output_buffer.data());
  }
};

} // namespace detail

namespace detail {

// Indices to use in 8x32 bit permute for extracting words from 4x64
// bits.  The entry at 5 (bits 0 and 2 set) is {0, 1, 4, 5, 4, 5, 6,
// 7}, meaning 64 bit words at 0 and 2 are moved in front (to 0, 1).
extern int32_t permute4x64Indices[16][8];

#if XSIMD_WITH_AVX2
template <typename A, int kLane>
__m128i
filterHalf(xsimd::batch<int16_t, A> data, int mask, const xsimd::avx2&) {
  xsimd::batch<int32_t, A> data32 =
      _mm256_cvtepi16_epi32(_mm256_extracti128_si256(data, kLane));
  auto out32 = filter(data32, mask, A{});
  return _mm_packs_epi32(
      _mm256_extractf128_si256(out32, 0), _mm256_extractf128_si256(out32, 1));
}
#endif

template <typename T, typename A>
struct Filter<T, A, 2> {
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::common&) {
    return genericPermute(data, byteSetBits[mask]);
  }

#if XSIMD_WITH_AVX2
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::avx2& arch) {
    xsimd::batch<T, A> ans;
    auto mask1 = mask & 0xFF;
    *reinterpret_cast<__m128i_u*>(&ans) =
        detail::filterHalf<A, 0>(data, mask1, arch);
    *reinterpret_cast<__m128i_u*>(
        reinterpret_cast<int16_t*>(&ans) + __builtin_popcount(mask1)) =
        detail::filterHalf<A, 1>(data, mask >> 8, arch);
    return ans;
  }
#endif

#if XSIMD_WITH_SVE
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::sve& arch) {
    int lane_count = svcntb() / sizeof(T);
    T compressed[lane_count];
    int idx = 0;
    for (int i = 0; i < lane_count; i++) {
      if (mask & (1 << i)) {
        compressed[idx++] = data.get(i);
      }
    }
    return xsimd::load_unaligned(compressed);
  }
#endif
};

template <typename T, typename A>
struct Filter<T, A, 4> {
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const A& arch) {
    auto vindex = xsimd::batch<int32_t, A>::load_aligned(byteSetBits[mask]);
    return Permute<T, A>::apply(data, vindex, arch);
  }

  static HalfBatch<T, A> apply(HalfBatch<T, A> data, int mask, const A& arch) {
    auto vindex = HalfBatch<int32_t, A>::load_aligned(byteSetBits[mask]);
    return Permute<T, A>::apply(data, vindex, arch);
  }
};

template <typename T, typename A>
struct Filter<T, A, 8> {
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::common&) {
    return genericPermute(data, byteSetBits[mask]);
  }

#if XSIMD_WITH_AVX2
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::avx2&) {
    auto vindex =
        xsimd::batch<int32_t, A>::load_aligned(permute4x64Indices[mask]);
    return reinterpret_cast<typename xsimd::batch<T, A>::register_type>(
        _mm256_permutevar8x32_epi32(
            reinterpret_cast<__m256i>(data.data), vindex));
  }
#endif

#if XSIMD_WITH_SVE
  static xsimd::batch<T, A>
  apply(xsimd::batch<T, A> data, int mask, const xsimd::sve&) {
    auto vindex = xsimd::batch<int64_t, A>::load_aligned(byteSetBits[mask]);
    if constexpr (std::is_same_v<T, double>) {
      svfloat64_t result =
          svtbl_f64(data.data, svreinterpret_u64_s64(vindex.data));
      return reinterpret_cast<decltype(data.data)>(result);
    } else {
      svint64_t result =
          svtbl_s64(data.data, svreinterpret_u64_s64(vindex.data));
      return reinterpret_cast<decltype(data.data)>(result);
    }
  }
#endif
};

template <typename A>
struct Crc32<uint64_t, A> {
  static uint32_t
  apply(uint32_t checksum, uint64_t value, const xsimd::common&) {
#if defined(__riscv) && (__riscv_xlen == 64) && (defined(__riscv_zbc) || defined(__riscv_zbkc))
    // Bit-exact reflected CRC-32C (poly 0x82f63b78 => P_ref = 0x105ec76f1)
    // via 2-instruction GF(2) Barrett reduction using RISC-V Zbc/Zbkc clmul/clmulh.
    // P_ref * kInv == 1 (mod u^64) => q = clmul(x, kInv), r = clmulh(q, P_ref).
    constexpr uint64_t kPolyRef = 0x105ec76f1ULL;
    constexpr uint64_t kPolyInv = 0x4869ec38dea713f1ULL;
    uint64_t x = value ^ static_cast<uint64_t>(checksum);
    uint64_t q;
    uint64_t r;
    __asm__("clmul %0, %1, %2" : "=r"(q) : "r"(x), "r"(kPolyInv));
    __asm__("clmulh %0, %1, %2" : "=r"(r) : "r"(q), "r"(kPolyRef));
    return static_cast<uint32_t>(r);
#else
    // Match the running CRC-32C of the hardware instructions (no final XOR).
    static constexpr auto kTable = [] {
      std::array<uint32_t, 256> table{};
      constexpr uint32_t kPolynomial = 0x82f63b78;
      for (uint32_t i = 0; i < table.size(); ++i) {
        uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
          crc = (crc >> 1) ^ ((crc & 1) ? kPolynomial : 0);
        }
        table[i] = crc;
      }
      return table;
    }();
    for (size_t i = 0; i < sizeof(value); ++i) {
      checksum =
          (checksum >> 8) ^ kTable[static_cast<uint8_t>(checksum ^ value)];
      value >>= 8;
    }
    return checksum;
#endif
  }

#if XSIMD_WITH_SSE4_2
  static uint32_t
  apply(uint32_t checksum, uint64_t value, const xsimd::sse4_2&) {
    return _mm_crc32_u64(checksum, value);
  }
#endif

#if XSIMD_WITH_AVX
  static uint32_t apply(uint32_t checksum, uint64_t value, const xsimd::avx&) {
    return apply(checksum, value, xsimd::sse4_2{});
  }
#endif

#if XSIMD_WITH_SVE
  static uint32_t apply(uint32_t checksum, uint64_t value, const xsimd::sve&) {
    __asm__("crc32cx %w[c], %w[c], %x[v]"
            : [c] "+r"(checksum)
            : [v] "r"(value));
    return checksum;
  }
#endif

#if XSIMD_WITH_NEON
  static uint32_t apply(uint32_t checksum, uint64_t value, const xsimd::neon&) {
    __asm__("crc32cx %w[c], %w[c], %x[v]"
            : [c] "+r"(checksum)
            : [v] "r"(value));
    return checksum;
  }
#endif
};

} // namespace detail

template <typename T, typename A>
xsimd::batch<T, A> iota(const A&) {
  static const auto kMemo = ({
    constexpr int N = xsimd::batch<T, A>::size;
    T tmp[N];
    std::iota(tmp, tmp + N, 0);
    xsimd::load_unaligned(tmp);
  });
  return kMemo;
}

namespace detail {

#if (XSIMD_WITH_SVE && SVE_BITS == 256)
template <typename T, typename A>
struct HalfBatchImpl<T, A, std::enable_if_t<std::is_base_of_v<xsimd::sve, A>>> {
  using Type = Batch128<T>;
};
#endif

template <typename T, typename A>
struct HalfBatchImpl<T, A, std::enable_if_t<std::is_base_of_v<xsimd::avx, A>>> {
  using Type = xsimd::batch<T, xsimd::sse2>;
};

template <typename T, typename A, typename>
struct HalfBatchImpl {
  static_assert(batchByteSize(A{}) == 16);
  using Type = Batch64<T>;
};

template <typename T, typename U, typename A>
struct ReinterpretBatch {
  static xsimd::batch<T, A> apply(
      xsimd::batch<U, A> data,
      const xsimd::common&) {
    return xsimd::bitwise_cast<T>(data);
  }

#if XSIMD_WITH_SSE2
  static xsimd::batch<T, A> apply(xsimd::batch<U, A> data, const xsimd::sse2&) {
    return xsimd::batch<T, A>(data);
  }
#endif

#if XSIMD_WITH_AVX
  static xsimd::batch<T, A> apply(xsimd::batch<U, A> data, const xsimd::avx&) {
    return xsimd::batch<T, A>(data);
  }
#endif
};

template <typename T, typename A>
struct ReinterpretBatch<T, T, A> {
  static xsimd::batch<T, A> apply(xsimd::batch<T, A> data, const A&) {
    return data;
  }
};

#if XSIMD_WITH_NEON || XSIMD_WITH_NEON64 || XSIMD_WITH_SVE

template <typename A>
struct ReinterpretBatch<uint8_t, int8_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint8_t, A> apply(
      xsimd::batch<int8_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u8_s8(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint8_t, A> apply(
      xsimd::batch<int8_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u8_s8(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint8_t, A> apply(
      xsimd::batch<int8_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u8_s8(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<int8_t, uint8_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<int8_t, A> apply(
      xsimd::batch<uint8_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_s8_u8(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<int8_t, A> apply(
      xsimd::batch<uint8_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_s8_u8(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<int8_t, A> apply(
      xsimd::batch<uint8_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_s8_u8(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint16_t, int16_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint16_t, A> apply(
      xsimd::batch<int16_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u16_s16(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint16_t, A> apply(
      xsimd::batch<int16_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u16_s16(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint16_t, A> apply(
      xsimd::batch<int16_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u16_s16(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<int16_t, uint16_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<int16_t, A> apply(
      xsimd::batch<uint16_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_s16_u16(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<int16_t, A> apply(
      xsimd::batch<uint16_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_s16_u16(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<int16_t, A> apply(
      xsimd::batch<uint16_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_s16_u16(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint32_t, int32_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u32_s32(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u32_s32(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int32_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u32_s32(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<int32_t, uint32_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<int32_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_s32_u32(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<int32_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_s32_u32(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<int32_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_s32_u32(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint64_t, uint32_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u64_u32(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u64_u32(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<uint32_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u64_u32(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint64_t, int64_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u64_s64(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u64_s64(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint64_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u64_s64(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint32_t, int64_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u32_s64(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u32_s64(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<int64_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u32_s64(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<int64_t, uint64_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_s64_u64(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_s64_u64(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<int64_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_s64_u64(data.data);
  }
#endif
};

template <typename A>
struct ReinterpretBatch<uint32_t, uint64_t, A> {
#if XSIMD_WITH_SVE
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::sve&) {
    return svreinterpret_u32_u64(data.data);
  }
#endif

#if XSIMD_WITH_NEON
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::neon&) {
    return vreinterpret_u32_u64(data.data);
  }
#endif

#if XSIMD_WITH_NEON64
  static xsimd::batch<uint32_t, A> apply(
      xsimd::batch<uint64_t, A> data,
      const xsimd::neon64&) {
    return vreinterpretq_u32_u64(data.data);
  }
#endif
};

#endif

} // namespace detail

template <typename T, typename U, typename A>
xsimd::batch<T, A> reinterpretBatch(xsimd::batch<U, A> data, const A& arch) {
  return detail::ReinterpretBatch<T, U, A>::apply(data, arch);
}

template <typename A>
inline bool memEqualUnsafe(const void* x, const void* y, int32_t size) {
  constexpr int32_t kBatch = xsimd::batch<uint8_t, A>::size;

  auto left = reinterpret_cast<const uint8_t*>(x);
  auto right = reinterpret_cast<const uint8_t*>(y);
  while (size > 0) {
    auto bits = toBitMask(
        xsimd::batch<uint8_t, A>::load_unaligned(left) ==
        xsimd::batch<uint8_t, A>::load_unaligned(right));
    if (bits == allSetBitMask<uint8_t, A>()) {
      left += kBatch;
      right += kBatch;
      size -= kBatch;
      continue;
    }
    auto leading = __builtin_ctz(~bits);
    return leading >= size;
  }
  return true;
}

} // namespace bytedance::bolt::simd
