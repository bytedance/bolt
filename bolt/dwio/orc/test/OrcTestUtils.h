/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates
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

#pragma once

#include <memory>
#include <vector>

#include "bolt/dwio/dwrf/reader/DwrfReader.h"
#include "bolt/dwio/dwrf/utils/ProtoUtils.h"

namespace bytedance::bolt::orc::test {

inline std::unique_ptr<dwrf::proto::orc::StripeFooter> firstStripeFooter(
    const dwrf::DwrfReader& reader) {
  auto* base = reader.testingReaderBase();
  const auto stripe = reader.getFooter().stripes(0);
  auto stream = base->getBufferedInput().read(
      stripe.offset() + stripe.indexLength() + stripe.dataLength(),
      stripe.footerLength(),
      dwio::common::LogType::STRIPE_FOOTER);
  return dwrf::ProtoUtils::readProto<dwrf::proto::orc::StripeFooter>(
      base->createDecompressedStream(std::move(stream), "Stripe footer"));
}

inline std::vector<uint32_t> bloomFilterColumns(
    const dwrf::proto::orc::StripeFooter& footer) {
  std::vector<uint32_t> columns;
  for (const auto& stream : footer.streams()) {
    if (stream.kind() == dwrf::proto::orc::Stream::BLOOM_FILTER_UTF8) {
      columns.push_back(stream.column());
    }
  }
  return columns;
}

} // namespace bytedance::bolt::orc::test
