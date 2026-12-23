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

#include "bolt/dwio/dwrf/common/Statistics.h"

namespace bytedance::bolt::dwrf {

using namespace dwio::common;

namespace {

enum class StringStats { kNone, kLengthOnly, kFull };

template <typename Stats>
std::unique_ptr<ColumnStatistics> buildColumnStatistics(
    const Stats& s,
    StringStats stringStats,
    std::optional<uint64_t> rawSize,
    std::optional<uint64_t> size) {
  ColumnStatistics colStats(
      s.has_numberofvalues() ? std::optional(s.numberofvalues()) : std::nullopt,
      s.has_hasnull() ? std::optional(s.hasnull()) : std::nullopt,
      rawSize,
      size);

  // detailed stats is only defined when has non-null value
  if (!s.has_numberofvalues() || s.numberofvalues() > 0) {
    if (s.has_intstatistics()) {
      const auto& intStats = s.intstatistics();
      return std::make_unique<IntegerColumnStatistics>(
          colStats,
          intStats.has_minimum() ? std::optional(intStats.minimum())
                                 : std::nullopt,
          intStats.has_maximum() ? std::optional(intStats.maximum())
                                 : std::nullopt,
          intStats.has_sum() ? std::optional(intStats.sum()) : std::nullopt);
    } else if (s.has_doublestatistics()) {
      const auto& dStats = s.doublestatistics();
      // Comparing against NaN doesn't make sense, and to prevent downstream
      // from incorrectly using it, need to make sure min/max/sum doesn't have
      // NaN.
      auto hasNan = (dStats.has_minimum() && std::isnan(dStats.minimum())) ||
          (dStats.has_maximum() && std::isnan(dStats.maximum())) ||
          (dStats.has_sum() && std::isnan(dStats.sum()));
      if (!hasNan) {
        return std::make_unique<DoubleColumnStatistics>(
            colStats,
            dStats.has_minimum() ? std::optional(dStats.minimum())
                                 : std::nullopt,
            dStats.has_maximum() ? std::optional(dStats.maximum())
                                 : std::nullopt,
            dStats.has_sum() ? std::optional(dStats.sum()) : std::nullopt);
      }
    } else if (s.has_stringstatistics() && stringStats != StringStats::kNone) {
      const auto& str = s.stringstatistics();
      const bool useBounds = stringStats == StringStats::kFull;
      return std::make_unique<StringColumnStatistics>(
          colStats,
          useBounds && str.has_minimum() ? std::optional(str.minimum())
                                         : std::nullopt,
          useBounds && str.has_maximum() ? std::optional(str.maximum())
                                         : std::nullopt,
          str.has_sum() && str.sum() >= 0 ? std::optional(str.sum())
                                          : std::nullopt);
    } else if (s.has_bucketstatistics()) {
      const auto& bucketStats = s.bucketstatistics();
      // Need to make sure there is at least one bucket. True count is saved in
      // bucket 0
      if (bucketStats.count_size() > 0) {
        return std::make_unique<BooleanColumnStatistics>(
            colStats, bucketStats.count(0));
      }
    } else if (s.has_binarystatistics()) {
      const auto& binStats = s.binarystatistics();
      // In proto, length(sum) is defined as sint. We need to make sure length
      // is not negative
      if (binStats.has_sum() && binStats.sum() >= 0) {
        return std::make_unique<BinaryColumnStatistics>(
            colStats, static_cast<uint64_t>(binStats.sum()));
      }
    }
  }

  // for all other case, return only basic stats
  return std::make_unique<ColumnStatistics>(colStats);
}

} // namespace

std::unique_ptr<ColumnStatistics> buildColumnStatisticsFromProto(
    const proto::ColumnStatistics& s,
    const StatsContext& statsContext) {
  const bool utf8 = statsContext.writerVersion >= WriterVersion::DWRF_5_0 ||
      statsContext.writerName == kPrestoWriter ||
      statsContext.writerName == kDwioWriter;
  return buildColumnStatistics(
      s,
      utf8 ? StringStats::kFull : StringStats::kNone,
      s.has_rawsize() ? std::optional(s.rawsize()) : std::nullopt,
      s.has_size() ? std::optional(s.size()) : std::nullopt);
}

std::unique_ptr<ColumnStatistics> buildColumnStatisticsFromProto(
    const proto::orc::ColumnStatistics& s,
    uint32_t writerVersion) {
  // HIVE-8732 (ORC writer version 1) introduced UTF-8 string bounds.
  // Earlier writers still record the total length in bytes.
  return buildColumnStatistics(
      s,
      writerVersion >= 1 ? StringStats::kFull : StringStats::kLengthOnly,
      std::nullopt,
      std::nullopt);
}

} // namespace bytedance::bolt::dwrf
