/*
 * Copyright (c) ByteDance Ltd. and/or its affiliates.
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

#include "bolt/connectors/paimon/PaimonConnector.h"
#include <new>
#include "bolt/common/memory/Memory.h"

#include <algorithm>
#include <mutex>

#include <paimon/factories/factory.h>
#include <paimon/factories/factory_creator.h>
#include <paimon/format/file_format_factory.h>
#include "bolt/connectors/paimon/PaimonBoltFileSystem.h"
#include "bolt/connectors/paimon/PaimonConfig.h"
#include "bolt/connectors/paimon/PaimonDataSource.h"
#include "bolt/connectors/paimon/PaimonParquetReader.h"

// Forward declarations for paimon factories whose headers are not publicly
// exposed by their respective conan components. Explicit registration here
// avoids linker stripping of REGISTER_PAIMON_FACTORY's static constructors.
namespace paimon::avro {
class AvroFileFormatFactory : public ::paimon::FileFormatFactory {
 public:
  static const char IDENTIFIER[];

  const char* Identifier() const override;

  ::paimon::Result<std::unique_ptr<::paimon::FileFormat>> Create(
      const std::map<std::string, std::string>& options) const override;
};
} // namespace paimon::avro

namespace bytedance::bolt::connector::paimon {

namespace {

void ensureAvroFormatFactoryRegistered() {
  static std::once_flag flag;
  std::call_once(flag, []() {
    auto* factory = new ::paimon::avro::AvroFileFormatFactory;
    const auto& items =
        ::paimon::FactoryCreator::GetInstance()->GetRegisteredType();
    if (std::find(items.begin(), items.end(), factory->Identifier()) ==
        items.end()) {
      ::paimon::FactoryCreator::GetInstance()->Register(
          factory->Identifier(), factory);
    }
    LOG(INFO) << "[PAIMON] AvroFileFormatFactory registration complete";
  });
}

} // namespace

std::unique_ptr<DataSource> PaimonConnector::createDataSource(
    const std::shared_ptr<const RowType>& outputType,
    const std::shared_ptr<ConnectorTableHandle>& tableHandle,
    const std::unordered_map<std::string, std::shared_ptr<ColumnHandle>>&
        columnHandles,
    std::shared_ptr<ConnectorQueryCtx> queryCtx,
    const core::QueryConfig& queryConfig) {
  const char* stage = "copy/merge connector and session configuration";
  try {
    auto configs = config_ == nullptr
        ? std::unordered_map<std::string, std::string>{}
        : config_->rawConfigsCopy();
    for (const auto& [key, value] :
         queryCtx->sessionProperties()->rawConfigsCopy()) {
      configs[key] = value;
    }
    auto mergedConfig =
        std::make_shared<config::ConfigBase>(std::move(configs));
    auto paimonConfig = std::make_shared<PaimonConfig>(mergedConfig);
    stage = "allocate/construct PaimonDataSource";
    return std::make_unique<PaimonDataSource>(
        outputType,
        tableHandle,
        columnHandles,
        queryCtx,
        queryConfig,
        paimonConfig);
  } catch (const std::bad_alloc& e) {
    BOLT_MEM_ALLOC_ERROR(
        fmt::format(
            "Paimon createDataSource allocation failed: stage={}, error={}",
            stage,
            e.what()));
  }
}

PaimonConnectorFactory::PaimonConnectorFactory() try
    : ConnectorFactory(kPaimonConnectorName) {
  LOG(INFO)
      << "[PAIMON] PaimonConnectorFactory constructed, registering factories [alloc-diag-v2-20260923]";
  // Register paimon factories (parquet format, avro format, Bolt filesystem)
  // so they are available when paimon-cpp resolves format identifiers. Using
  // explicit calls avoids linker stripping of REGISTER_PAIMON_FACTORY's static
  // constructors from paimon's format libraries.
  EnsurePaimonParquetFormatRegistered();
  ensureAvroFormatFactoryRegistered();
  EnsurePaimonBoltFileSystemRegistered();
} catch (const std::bad_alloc& e) {
  BOLT_MEM_ALLOC_ERROR(
      fmt::format(
          "Paimon factory construction/registration allocation failed: error={}",
          e.what()));
}

} // namespace bytedance::bolt::connector::paimon
