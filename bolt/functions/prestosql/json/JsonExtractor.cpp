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

#include "bolt/functions/prestosql/json/JsonExtractor.h"

#include <xsimd/xsimd.hpp>
#include <algorithm>
#include <cctype>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_map>
#include "folly/String.h"
#include "type/StringView.h"

#define SONIC_EXPONENT_ALWAYS_DOT 1
#define SONIC_EXPONENT_UPPERCASE 1
#define SONIC_EXPONENT_ALWAYS_SIGN 0
#define SONIC_UES_EXPONENT 1
#define SONIC_SPARK_FORMAT 1

#include "bolt/common/base/Exceptions.h"
#include "bolt/functions/prestosql/json/JsonEscape.h"
#include "bolt/functions/prestosql/json/JsonPathTokenizer.h"
#include "bolt/functions/prestosql/json/JsonUtil.h"
#include "sonic/error.h"
#include "sonic/sonic.h"
namespace bytedance::bolt::functions {

using JsonEscape::escape;
using JsonUtil::boltToJsonString;
using JsonUtil::domElement;
using JsonUtil::ondemandElement;
using JsonUtil::traversingByTokens;

static constexpr double EXPAND_FACTOR{1.5};

namespace detail {

// Normalizes the JSON path to be Spark-compatible.
//
// Rules applied:
// 1. Preserves quoted bracket keys for JsonPathTokenizer.
// 2. Removes spaces after dots outside bracket keys (e.g., "$. a" -> "$.a").
// 3. Removes trailing spaces after root symbol (e.g., "$ " -> "$").
std::string normalizeJsonPath(StringView jsonPath) {
  std::string path(jsonPath.data(), jsonPath.size());
  if (path.empty() || path[0] != '$') {
    return path;
  }

  auto isWhitespace = [](char c) {
    return std::isspace(static_cast<unsigned char>(c)) != 0;
  };

  if (std::all_of(path.begin() + 1, path.end(), isWhitespace)) {
    return "$";
  }

  std::string normalized{"$"};
  normalized.reserve(path.size());
  bool afterDot = false;
  bool inBrackets = false;
  bool escaped = false;
  char quote = '\0';

  for (size_t i = 1; i < path.size(); ++i) {
    const char c = path[i];

    if (inBrackets) {
      normalized.push_back(c);
      if (quote != '\0') {
        if (escaped) {
          escaped = false;
        } else if (c == '\\') {
          escaped = true;
        } else if (c == quote) {
          quote = '\0';
        }
      } else if (c == '\'' || c == '"') {
        quote = c;
      } else if (c == ']') {
        inBrackets = false;
      }
      continue;
    }

    if (afterDot) {
      if (isWhitespace(c)) {
        // Removes whitespace after dot
        continue;
      }
      afterDot = false;
    }

    if (c == '[') {
      inBrackets = true;
    } else if (c == '.') {
      afterDot = true;
    }
    normalized.push_back(c);
  }

  return normalized;
}

} // namespace detail

namespace {

using SimdJsonVector = std::vector<simdjson::ondemand::value>;
// can't escape whole json, such as {\n "name": "xxx"} can't be parsed
static void escapeControlCharInJsonStr(
    folly::StringPiece::const_iterator it,
    folly::StringPiece::const_iterator end,
    std::string& ans) {
  while (it != end) {
    while (it != end && *it != '"') {
      ans.push_back(*it++);
    }

    if (it == end) {
      return;
    }
    // append left "
    ans.push_back(*it++);

    if (it == end) {
      return;
    }

    char beforeChar = ' ';
    // stop: beforeChar != '\\' && *it == '"'
    while (it != end && (beforeChar == '\\' || *it != '"')) {
      // deal with corner case like "abc\\"
      beforeChar = (beforeChar == '\\' && *it == '\\') ? ' ' : *it;
      if (*it >= 0 && *it <= 31) {
        ans += escape(it, it + 1, true);
      } else {
        ans.push_back(*it);
      }
      it++;
    }

    if (it == end) {
      return;
    }
    // append right "
    ans.push_back(*it++);

    if (it == end) {
      return;
    }
  }
}

bool hasJsonControlByte(std::string_view json) {
  using Batch = xsimd::batch<uint8_t>;
  constexpr uint8_t kFirstPrintableByte = 0x20;
  const auto* bytes = reinterpret_cast<const uint8_t*>(json.data());
  size_t i = 0;
  for (; i + Batch::size <= json.size(); i += Batch::size) {
    if (xsimd::any(
            Batch::load_unaligned(bytes + i) < Batch(kFirstPrintableByte))) {
      return true;
    }
  }
  for (; i < json.size(); ++i) {
    if (bytes[i] < kFirstPrintableByte) {
      return true;
    }
  }
  return false;
}

inline void simdJsonPaddingJson(std::string& buffer, folly::StringPiece json) {
  // We can not assume that json is padded with SIMDJSON_PADDING, so
  if (UNLIKELY(json.size() + simdjson::SIMDJSON_PADDING > buffer.capacity())) {
    buffer.reserve(EXPAND_FACTOR * json.size() + simdjson::SIMDJSON_PADDING);
  }

  // Only raw control bytes can change during escaping. Leave their handling
  // to the original scanner, which distinguishes strings from whitespace.
  if (!hasJsonControlByte(std::string_view(json.data(), json.size()))) {
    if (json.empty()) {
      buffer.clear();
    } else {
      buffer.assign(json.data(), json.size());
    }
    return;
  }

  buffer.clear();
  escapeControlCharInJsonStr(json.begin(), json.end(), buffer);
  // Escaping can increase the logical size past the initial padding budget.
  if (buffer.size() + simdjson::SIMDJSON_PADDING > buffer.capacity()) {
    buffer.reserve(buffer.size() + simdjson::SIMDJSON_PADDING);
  }
}

bool canUseSonicJson(
    bool throwExceptionWhenEncounterBadJson,
    bool useDOMParserInGetJsonObject,
    bool getJsonObjectEscapeEmoji,
    bool useSonicJson) {
  return !throwExceptionWhenEncounterBadJson && !useDOMParserInGetJsonObject &&
      getJsonObjectEscapeEmoji && useSonicJson;
}

// The packaged Sonic entry point accepts only path text. Use the same scanner
// and generator with the already parsed path until Sonic exposes an overload.
folly::Optional<std::string_view> extractWithCompiledSonicPath(
    sonic_json::StringView json,
    const sonic_json::internal::JsonPath& path,
    std::optional<sonic_json::WriteBuffer>& scratch) {
  using Scanner = sonic_json::internal::SkipScanner2;
  using Generator = sonic_json::JsonGenerator<kSerializeJavaStyleFlag>;
  // Keep ordinary results in reusable storage. Release oversized allocations
  // on the next invocation, after the previous result view has been consumed.
  constexpr size_t kMaxRetainedOutputCapacity = 4096;
  if (!scratch || scratch->Capacity() > kMaxRetainedOutputCapacity) {
    scratch.emplace();
  } else {
    scratch->Clear();
  }
  Scanner scanner;
  scanner.data_ = reinterpret_cast<const uint8_t*>(json.data());
  scanner.len_ = json.size();
  sonic_json::Document document;
  auto& output = *scratch;
  Generator generator(document, output);
  const Scanner::JsonGeneratorFactory<kSerializeJavaStyleFlag> factory =
      [&](sonic_json::WriteBuffer& buffer) {
        return std::make_shared<Generator>(document, buffer);
      };
  const bool matched =
      scanner.getJsonPath<Scanner::RAW, kSerializeJavaStyleFlag>(
          path, 1, &generator, factory);
  if (!matched) {
    return folly::none;
  }
  const auto view = output.ToStringView();
  return std::string_view(view.data(), view.size());
}
struct SimdJsonScratch {
  simdjson::ondemand::parser parser;
  simdjson::dom::parser domParser;
  std::string input;
  std::string output;
};

} // namespace

class JsonExtractor {
 public:
  // Use this method to get an instance of JsonExtractor given a json path.
  static JsonExtractor& getInstance(
      folly::StringPiece path,
      bool parsePath = true) {
    // Pre-process
    // Spark does not trim the path passed in, so remove trim to be compatible
    // with Spark
    // auto trimedPath = folly::trimWhitespace(path).str();
    std::string selectedPath;
    if (parsePath) {
      selectedPath = detail::normalizeJsonPath(StringView(path));
    } else {
      selectedPath.assign(path.data(), path.size());
    }
    std::string cacheKey = fmt::format("{}:{}", selectedPath, parsePath);
    std::shared_ptr<JsonExtractor> op;
    if (kExtractorCache.contains(cacheKey)) {
      op = kExtractorCache.at(cacheKey);
    } else {
      if (kExtractorCache.size() == kMaxCacheNum) {
        // TODO: Blindly evict the first one, use better policy
        kExtractorCache.erase(kExtractorCache.begin());
      }
      op = std::make_shared<JsonExtractor>(selectedPath, parsePath);
      kExtractorCache[cacheKey] = op;
    }
    return *op;
  }

  [[nodiscard]] size_t tokensSize() {
    return this->tokens_.size();
  }

  void compileSonicPath() {
    // Parse owns the writable padded text referenced by the path nodes.
    if (!hasAsterisk_ && isJsonPathValid_ &&
        !sonicPath_.emplace().Parse(path_)) {
      sonicPath_.reset();
    }
  }

  bool hasAsterisk() const {
    return hasAsterisk_;
  }

  folly::Optional<std::string_view> extractSonicScalar(
      folly::StringPiece json,
      std::optional<sonic_json::WriteBuffer>& scratch) {
    if (!sonicPath_ || json.empty()) {
      return folly::none;
    }
    return extractWithCompiledSonicPath(
        sonic_json::StringView(json.data(), json.size()), *sonicPath_, scratch);
  }

  std::optional<std::string_view> validatedPath() const {
    if (isJsonPathValid_) {
      return std::string_view{path_};
    }
    return std::nullopt;
  }

  [[nodiscard]] folly::Optional<std::string_view> extractSimdjsonScalar(
      const folly::StringPiece json,
      SimdJsonScratch& scratch,
      const bool throwExceptionWhenEncounterBadJson,
      const bool useDOMParserInGetJsonObject,
      const bool getJsonObjectEscapeEmoji) {
    if (!isJsonPathValid_ || json.empty()) {
      return folly::none;
    }

    auto& input = scratch.input;
    auto& output = scratch.output;
    simdJsonPaddingJson(input, json);

    if (useDOMParserInGetJsonObject) {
      domElement root;
      simdjson::error_code simdErr = scratch.domParser
                                         .parse(
                                             input.c_str(),
                                             input.size(),
                                             /*realloc_if_needed=*/false)
                                         .get(root);
      output.clear();

      if (simdErr) {
        if (throwExceptionWhenEncounterBadJson) {
          std::stringstream ss;
          ss << "Parse json error, detail=" << simdErr;
          BOLT_USER_FAIL(ss.str());
        }
        return folly::none;
      }

      if (root.is_null() && path_ == "$") {
        return std::string_view{"null"};
      }

      // The kGetJsonObjectEscapeEmoji option has no effect on
      // the domElement scene, and regardless of the option, the domElement
      // scene will still escape emoji and unescape ascii
      if (!traversingByTokens(
              root,
              tokens_,
              /*tokenIdx=*/0,
              output,
              boltToJsonString<true, domElement>,
              /*wildcardCount=*/0)) {
        return folly::none;
      }

      return std::string_view{output};

    } else {
      simdjson::ondemand::document doc;
      auto simdErr = scratch.parser
                         .iterate(
                             input.c_str(),
                             input.size(),
                             input.size() + simdjson::SIMDJSON_PADDING)
                         .get(doc);

      if (UNLIKELY(simdErr)) {
        if (throwExceptionWhenEncounterBadJson) {
          std::stringstream ss;
          ss << "Parse json error, detail=" << simdErr;
          BOLT_USER_FAIL(ss.str());
        }
        return folly::none;
      }

      output.clear();
      ondemandElement value;
      auto error = doc.get(value);

      if (error) {
        if (error == simdjson::SCALAR_DOCUMENT_AS_VALUE && path_ == "$") {
          return simdExtractScale(doc);
        }
        return folly::none;
      }

      if (!traversingByTokens(
              value,
              tokens_,
              /*tokenIdx=*/0,
              output,
              getJsonObjectEscapeEmoji
                  ? boltToJsonString<true, ondemandElement>
                  : boltToJsonString<false, ondemandElement>,
              /*wildcardCount=*/0)) {
        return folly::none;
      }
      return std::string_view{output};
    }
  }

  SimdJsonScratch& legacyScratch() {
    if (!legacyScratch_) {
      legacyScratch_ = std::make_unique<SimdJsonScratch>();
      legacyScratch_->input.reserve(1024);
    }
    return *legacyScratch_;
  }

  template <bool isOnlyForArrayLen>
  [[nodiscard]] folly::Optional<size_t> simdJsonSize(
      const folly::StringPiece json) {
    auto& scratch = legacyScratch();
    simdJsonPaddingJson(scratch.input, json);

    simdjson::ondemand::document doc;
    auto simdErr = scratch.parser.iterate(scratch.input).get(doc);
    if (UNLIKELY(simdErr)) {
      return folly::none;
    }

    simdjson::simdjson_result<simdjson::ondemand::value> queryRes =
        doc.at_pointer(queryPointer_);

    simdjson::ondemand::value val;
    simdErr = queryRes.get(val);

    if (LIKELY(simdErr == simdjson::SUCCESS)) {
      if constexpr (isOnlyForArrayLen) {
        if (val.type() == simdjson::ondemand::json_type::array) {
          return val.count_elements().value();
        }
      } else {
        switch (val.type()) {
          case simdjson::ondemand::json_type::object:
            return val.count_fields().value();
          case simdjson::ondemand::json_type::array:
            return val.count_elements().value();
            break;
          default:
            return 0;
        }
      }
    }
    return folly::none;
  }

  template <typename T>
  [[nodiscard]] folly::Optional<bool> simdJsonArrayContains(
      const folly::StringPiece json,
      const T& t) {
    return false; // TODO
  }

  // The path must already be normalized when parsePath is true.
  explicit JsonExtractor(folly::StringPiece path, bool parsePath = true) {
    path_ = path;
    if (parsePath) {
      isJsonPathValid_ = tokenize(path);
    } else {
      isJsonPathValid_ = true;
      queryPointer_ = path;
      tokens_.emplace_back(JsonPathToken::Token(path.str()));
    }
  }

 private:
  bool tokenize(folly::StringPiece path) {
    if (path.empty()) {
      return false;
    }
    if (path == "$") {
      return true;
    }
    if (!kTokenizer.reset(path)) {
      return false;
    }
    hasAsterisk_ = path.contains('*');
    queryPointer_.clear();
    tokens_.clear();
    while (kTokenizer.hasNext()) {
      if (auto token = kTokenizer.getNext()) {
        tokens_.emplace_back(token.value());
      } else {
        tokens_.clear();
        return false;
      }
    }
    queryPointer_ = kTokenizer.getSimdjsonPathPointer();
    return true;
  }

  [[nodiscard]] static folly::Optional<std::string_view> simdExtractScale(
      simdjson::ondemand::document& value) {
    switch (value.type()) {
      case simdjson::ondemand::json_type::number:
      case simdjson::ondemand::json_type::boolean: {
        std::string_view res;
        auto r = simdjson::to_json_string(value);
        if (simdjson::to_json_string(value).get(res) == simdjson::SUCCESS) {
          return res;
        }
      } break;
      case simdjson::ondemand::json_type::string: {
        std::string_view res;
        if (value.get_string(true).get(res) == simdjson::SUCCESS) {
          return res;
        }
      } break;
      case simdjson::ondemand::json_type::null: {
        return std::string_view{"null"};
      } break;
      default:
        break;
    } // ~switch

    return folly::none;
  }

  // Cache tokenize operations in JsonExtractor across invocations in the same
  // thread for the same JsonPath.
  thread_local static std::
      unordered_map<std::string, std::shared_ptr<JsonExtractor>>
          kExtractorCache;
  thread_local static JsonPathTokenizer kTokenizer;

  // Max extractor number in extractor cache
  static constexpr uint32_t kMaxCacheNum{32};

  JsonPathTokens tokens_;
  bool hasAsterisk_{false};

  // query path for simdjson
  std::string queryPointer_;

  bool isJsonPathValid_;

  std::string path_;
  std::optional<sonic_json::internal::JsonPath> sonicPath_;
  std::unique_ptr<SimdJsonScratch> legacyScratch_;
};

thread_local std::unordered_map<std::string, std::shared_ptr<JsonExtractor>>
    JsonExtractor::kExtractorCache;
thread_local JsonPathTokenizer JsonExtractor::kTokenizer(true);

class JsonScalarExtractor {
 public:
  JsonScalarExtractor(
      std::optional<folly::StringPiece> constantPath,
      bool throwExceptionWhenEncounterBadJson,
      bool useDOMParserInGetJsonObject,
      bool getJsonObjectEscapeEmoji,
      bool useSonicJson)
      : throwExceptionWhenEncounterBadJson_(throwExceptionWhenEncounterBadJson),
        useDOMParserInGetJsonObject_(useDOMParserInGetJsonObject),
        getJsonObjectEscapeEmoji_(getJsonObjectEscapeEmoji),
        useSonicJson_(canUseSonicJson(
            throwExceptionWhenEncounterBadJson,
            useDOMParserInGetJsonObject,
            getJsonObjectEscapeEmoji,
            useSonicJson)),
        constantPath_(constantPath ? compile(*constantPath) : nullptr) {}

  folly::Optional<std::string_view> extract(
      folly::StringPiece json,
      folly::StringPiece path) {
    auto& extractor = constantPath_ ? *constantPath_ : findOrCompile(path);
    if (useSonicJson_ && !extractor.hasAsterisk()) {
      return extractor.extractSonicScalar(json, sonicOutput_);
    }
    try {
      return extractor.extractSimdjsonScalar(
          json,
          simdScratch_,
          throwExceptionWhenEncounterBadJson_,
          useDOMParserInGetJsonObject_,
          getJsonObjectEscapeEmoji_);
    } catch (const simdjson::simdjson_error& e) {
      VLOG(100) << "simdjson error: " << e.what();
      return folly::none;
    }
  }

 private:
  std::unique_ptr<JsonExtractor> compile(folly::StringPiece path) const {
    auto normalizedPath = detail::normalizeJsonPath(StringView(path));
    auto extractor = std::make_unique<JsonExtractor>(normalizedPath);
    if (useSonicJson_) {
      extractor->compileSonicPath();
    }
    return extractor;
  }

  JsonExtractor& findOrCompile(folly::StringPiece path) {
    const std::string_view key(path.data(), path.size());
    if (auto it = paths_.find(key); it != paths_.end()) {
      return *it->second;
    }

    auto extractor = compile(path);
    if (paths_.size() == kMaxPaths) {
      paths_.erase(paths_.begin());
    }
    return *paths_.emplace(std::string(key), std::move(extractor))
                .first->second;
  }

  struct PathHash {
    using is_transparent = void;
    size_t operator()(std::string_view path) const {
      return std::hash<std::string_view>{}(path);
    }
  };

  const bool throwExceptionWhenEncounterBadJson_;
  const bool useDOMParserInGetJsonObject_;
  const bool getJsonObjectEscapeEmoji_;
  const bool useSonicJson_;
  const std::unique_ptr<JsonExtractor> constantPath_;
  static constexpr size_t kMaxPaths{32};
  std::unordered_map<
      std::string,
      std::unique_ptr<JsonExtractor>,
      PathHash,
      std::equal_to<>>
      paths_;
  // Scratch space belongs to the expression, not to each cached path.
  std::optional<sonic_json::WriteBuffer> sonicOutput_;
  SimdJsonScratch simdScratch_;
};

std::shared_ptr<JsonScalarExtractor> makeJsonScalarExtractor(
    std::optional<folly::StringPiece> constantPath,
    bool throwExceptionWhenEncounterBadJson,
    bool useDOMParserInGetJsonObject,
    bool getJsonObjectEscapeEmoji,
    bool useSonicJson) {
  return std::make_shared<JsonScalarExtractor>(
      constantPath,
      throwExceptionWhenEncounterBadJson,
      useDOMParserInGetJsonObject,
      getJsonObjectEscapeEmoji,
      useSonicJson);
}

// Spark and Presto get_json_object use this overload to reuse expression state.
folly::Optional<std::string_view> jsonExtractScalar(
    folly::StringPiece json,
    folly::StringPiece path,
    JsonScalarExtractor& extractor) {
  return extractor.extract(json, path);
}

// Used by get_json_object_detect_bad_json after its JSON precheck. This
// overload uses the thread-local extractor cache instead of expression state.
folly::Optional<std::string_view> jsonExtractScalar(
    folly::StringPiece json,
    folly::StringPiece path,
    const bool throwExceptionWhenEncounterBadJson,
    const bool useDOMParserInGetJsonObject,
    const bool getJsonObjectEscapeEmoji,
    const bool parsePath,
    const bool useSonicPath) {
  auto& extractor = JsonExtractor::getInstance(path, parsePath);
  auto& scratch = extractor.legacyScratch();
  if (!extractor.hasAsterisk() &&
      canUseSonicJson(
          throwExceptionWhenEncounterBadJson,
          useDOMParserInGetJsonObject,
          getJsonObjectEscapeEmoji,
          useSonicPath)) {
    const auto path = extractor.validatedPath();
    if (!path || json.empty()) {
      return folly::none;
    }
    const auto [result, error] =
        sonic_json::GetByJsonPathOnDemand<kSerializeJavaStyleFlag>(
            sonic_json::StringView(json.data(), json.size()),
            sonic_json::StringView(path->data(), path->size()));
    // A parse error can accompany a partial result.
    if (error != sonic_json::kErrorNone) {
      return folly::none;
    }
    scratch.output.assign(result);
    return std::string_view{scratch.output};
  }
  try {
    return extractor.extractSimdjsonScalar(
        json,
        scratch,
        throwExceptionWhenEncounterBadJson,
        useDOMParserInGetJsonObject,
        getJsonObjectEscapeEmoji);
  } catch (const simdjson::simdjson_error& e) {
    VLOG(100) << "simdjson error: " << e.what();
    return folly::none;
  }
}

// Convenience overload used by JsonExtractorTest. Forwards to the StringPiece
// overload without copying the input strings.
folly::Optional<std::string_view> jsonExtractScalar(
    const std::string& json,
    const std::string& path,
    const bool throwExceptionWhenEncounterBadJson,
    const bool useDOMParserInGetJsonObject,
    const bool getJsonObjectEscapeEmoji,
    const bool parsePath,
    const bool useSonicJson) {
  folly::StringPiece jsonPiece{json};
  folly::StringPiece pathPiece{path};

  return jsonExtractScalar(
      jsonPiece,
      pathPiece,
      throwExceptionWhenEncounterBadJson,
      useDOMParserInGetJsonObject,
      getJsonObjectEscapeEmoji,
      parsePath,
      useSonicJson);
}

folly::Optional<size_t> jsonExtractSize(
    folly::StringPiece json,
    folly::StringPiece path) {
  // If extractor fails to parse the path, this will throw a BoltUserError,
  // and we want to let this exception bubble up to the client. We only catch
  // json parsing failures (in which cases we return folly::none instead of
  // throw).
  auto& extractor = JsonExtractor::getInstance(path);

  try {
    return extractor.simdJsonSize<false>(json);
  } catch (simdjson::simdjson_error& e) {
    // e.error()
    // simdjson might throw a conversion error while parsing the input json. In
    // this case, let it return null.
  }

  return folly::none;
}

folly::Optional<size_t> jsonExtractSize(
    const std::string& json,
    const std::string& path) {
  folly::StringPiece jsonPiece{json};
  folly::StringPiece pathPiece{path};

  return jsonExtractSize(jsonPiece, pathPiece);
}

folly::Optional<size_t> jsonArrayLength(folly::StringPiece json) {
  // If extractor fails to parse the path, this will throw a BoltUserError,
  // and we want to let this exception bubble up to the client. We only catch
  // json parsing failures (in which cases we return folly::none instead of
  // throw).
  auto& extractor = JsonExtractor::getInstance("$");
  try {
    return extractor.simdJsonSize<true>(json);
  } catch (simdjson::simdjson_error& e) {
    // e.error()
    // simdjson might throw a conversion error while parsing the input json. In
    // this case, let it return null.
  }

  return folly::none;
}

// For JsonArrayContainsFunction
template <typename T>
folly::Optional<bool> jsonArrayContains(folly::StringPiece json, const T& t) {
  // If extractor fails to parse the path, this will throw a BoltUserError,
  // and we want to let this exception bubble up to the client. We only catch
  // json parsing failures (in which cases we return folly::none instead of
  // throw).
  auto& extractor = JsonExtractor::getInstance("$");
  try {
    auto& extractor = JsonExtractor::getInstance("$");
    return extractor.simdJsonArrayContains<T>(json);
  } catch (simdjson::simdjson_error& e) {
    // e.error()
    // simdjson might throw a conversion error while parsing the input json. In
    // this case, let it return null.
  }

  return folly::none;
}

std::vector<folly::Optional<std::string>> jsonExtractTupleSonic(
    folly::StringPiece json,
    std::vector<folly::Optional<folly::StringPiece>> paths,
    bool legacy) {
  std::vector<std::string_view> paths_string_view{};
  std::vector<size_t> non_null_index{};
  for (int i = 0; i < paths.size(); i++) {
    if (paths[i].has_value()) {
      non_null_index.push_back(i);
      paths_string_view.push_back(paths[i].value());
    }
  }
  auto result = sonic_json::JsonTupleWithCodeGen<
      SerializeFlags::kSerializeFloatFormatJava>(
      json, paths_string_view, legacy);
  std::vector<folly::Optional<std::string>> ret(paths.size(), folly::none);
  for (int i = 0; i < paths_string_view.size(); i++) {
    if (result[i].has_value()) {
      ret[non_null_index[i]] = std::move(result[i].value());
    }
  }
  return ret;
}

std::vector<folly::Optional<std::string>> jsonExtractTuple(
    folly::StringPiece json,
    std::vector<folly::Optional<folly::StringPiece>> paths,
    bool legacy,
    const bool useSonicLibrary) {
  if (LIKELY(useSonicLibrary)) {
    return jsonExtractTupleSonic(std::move(json), std::move(paths), legacy);
  }
  std::vector<folly::Optional<std::string>> ret{paths.size(), folly::none};
  std::string json_str;
  simdJsonPaddingJson(json_str, json);
  simdjson::ondemand::document doc;
  simdjson::ondemand::parser parser;
  auto error = parser.iterate(json_str).get(doc);

  if (UNLIKELY(error)) {
    VLOG(100) << "simdjson error: " << error << " json is: " << json;
    return ret;
  }
  simdjson::ondemand::value value;
  error = doc.get(value);
  if (UNLIKELY(error)) {
    VLOG(100) << "simdjson error: " << error << " json is: " << json;
    return ret;
  }
  std::map<std::string_view, std::vector<size_t>> pathIndex;
  for (size_t i = 0; i < paths.size(); i++) {
    if (paths[i].has_value()) {
      pathIndex[paths[i].value()].push_back(i);
    }
  }
  for (auto&& pair : value.get_object()) {
    if (UNLIKELY(pair.error())) {
      VLOG(100) << "simdjson error: " << pair.error() << " json is: " << json;
      if (legacy) {
        continue;
      } else {
        for (size_t i = 0; i < paths.size(); i++) {
          ret[i] = folly::none;
        }
        return ret;
      }
    }
    auto it = pathIndex.find(pair.unescaped_key(true));
    if (it != pathIndex.end()) {
      simdjson::ondemand::value child;
      error = pair.value().get(child);
      if (error) {
        if (legacy) {
          continue;
        } else {
          for (size_t i = 0; i < paths.size(); i++) {
            ret[i] = folly::none;
          }
          return ret;
        }
      }
      std::string resultValue;
      bool resultIsNull = false;
      bool hasError = boltToJsonString<true, simdjson::ondemand::value>(
          child, resultValue, true, 0, resultIsNull);
      if (hasError && !legacy) {
        for (size_t i = 0; i < paths.size(); i++) {
          ret[i] = folly::none;
        }
        return ret;
      }
      if (!resultIsNull) {
        for (auto i : it->second) {
          ret[i] = folly::make_optional<std::string>(std::move(resultValue));
        }
      } else {
        for (auto i : it->second) {
          ret[i] = folly::none;
        }
      }
    }
  }
  return ret;
}

} // namespace bytedance::bolt::functions
