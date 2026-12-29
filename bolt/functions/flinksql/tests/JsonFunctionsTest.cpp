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

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/expression/RegisterSpecialForm.h"
#include "bolt/functions/flinksql/tests/FlinkFunctionBaseTest.h"
#include "bolt/functions/lib/IsNull.h"

using bytedance::bolt::test::emptyArray;

namespace bytedance::bolt::functions::flinksql::test {

namespace {
class JsonFunctionsTest : public FlinkFunctionBaseTest {
 protected:
  static void SetUpTestCase() {
    FlinkFunctionBaseTest::SetUpTestCase();
    exec::registerFunctionCallToSpecialForms();
    registerIsNullFunction("is_null");
  }

  void setFlinkCompatible(bool value) {
    auto config = queryCtx_->queryConfig().rawConfigsCopy();
    config[core::QueryConfig::kEnableFlinkCompatible] = std::to_string(value);
    queryCtx_->testingOverrideConfigUnsafe(std::move(config));
  }
};

TEST_F(JsonFunctionsTest, flinkCompatibleConfigEnabled) {
  setFlinkCompatible(true);
  EXPECT_TRUE(queryCtx_->queryConfig().enableFlinkCompatible());
}

TEST_F(JsonFunctionsTest, jsonStrToMap) {
  auto evaluateExpr = [&](std::optional<StringView> json,
                          std::optional<bool> logFailuresOnly = std::nullopt) {
    VectorPtr jsonVector = makeNullableFlatVector<StringView>({json});
    auto expr = logFailuresOnly.has_value()
        ? fmt::format("json_str_to_map(c0, {})", logFailuresOnly.value())
        : "json_str_to_map(c0)";
    return evaluate<MapVector>(
        expr,
        makeRowVector({jsonVector}),
        SelectivityVector{jsonVector->size()},
        MAP(VARCHAR(), VARCHAR()));
  };

  using T = std::optional<
      std::vector<std::pair<StringView, std::optional<StringView>>>>;
  auto testJsonStrToMap = [&](const VectorPtr& result, T expectedVec = {}) {
    auto expected = makeNullableMapVector(std::vector<T>{expectedVec});
    ::bytedance::bolt::test::assertEqualVectors(expected, result);
  };

  setFlinkCompatible(true);
  testJsonStrToMap(evaluateExpr("{\"a\": \"1\"}"), {{{"a", "1"}}});
  testJsonStrToMap(
      evaluateExpr(
          "{\"a\": \"1\", \"b\": {\"c\" : \"2\"}, \"d\": [\"3\", \"4\"]}"),
      {{{"a", "1"}, {"b", "{\"c\":\"2\"}"}, {"d", "[\"3\",\"4\"]"}}});
  testJsonStrToMap(evaluateExpr("{}"), emptyArray);
  testJsonStrToMap(evaluateExpr("{\"a\": null}"), {{{"a", std::nullopt}}});
  testJsonStrToMap(evaluateExpr("44"), emptyArray);
  testJsonStrToMap(evaluateExpr("0"), emptyArray);
  testJsonStrToMap(evaluateExpr("9223372036854775808"), emptyArray);
  testJsonStrToMap(evaluateExpr("1e400"), emptyArray);
  testJsonStrToMap(evaluateExpr("true"), emptyArray);
  testJsonStrToMap(evaluateExpr("null"), emptyArray);
  testJsonStrToMap(evaluateExpr("[]"), emptyArray);
  testJsonStrToMap(evaluateExpr("[1e400, {\"a\": \"b\"}]"), emptyArray);
  BOLT_ASSERT_THROW(evaluateExpr("[{\"bad\\q\": 1}]"), "STRING_ERROR");
  BOLT_ASSERT_THROW(evaluateExpr("[1e, {\"a\": \"b\"}]"), "NUMBER_ERROR");
  testJsonStrToMap(evaluateExpr("\"abc\""), emptyArray);
  BOLT_ASSERT_THROW(
      evaluateExpr("{\"a\": \"1}"), "A string is opened, but never closed");
  BOLT_ASSERT_THROW(evaluateExpr("[1,"), "INCOMPLETE_ARRAY_OR_OBJECT");
  BOLT_ASSERT_THROW(evaluateExpr("abc"), "improper structure");
  testJsonStrToMap(evaluateExpr("  "), std::nullopt);
  BOLT_ASSERT_THROW(evaluateExpr(std::nullopt), "input is null");

  testJsonStrToMap(evaluateExpr("{\"a\": \"1\"}", true), {{{"a", "1"}}});
  testJsonStrToMap(
      evaluateExpr(
          "{\"a\": \"1\", \"b\": {\"c\" : \"2\"}, \"d\": [\"3\", \"4\"]}",
          false),
      {{{"a", "1"}, {"b", "{\"c\":\"2\"}"}, {"d", "[\"3\",\"4\"]"}}});
  testJsonStrToMap(evaluateExpr("{}", true), emptyArray);
  testJsonStrToMap(
      evaluateExpr("{\"a\": null}", true), {{{"a", std::nullopt}}});
  testJsonStrToMap(evaluateExpr("44", true), emptyArray);
  testJsonStrToMap(evaluateExpr("0", true), emptyArray);
  testJsonStrToMap(evaluateExpr("9223372036854775808", true), emptyArray);
  testJsonStrToMap(evaluateExpr("1e400", true), emptyArray);
  testJsonStrToMap(evaluateExpr("true", true), emptyArray);
  testJsonStrToMap(evaluateExpr("null", true), emptyArray);
  testJsonStrToMap(evaluateExpr("[]", true), emptyArray);
  testJsonStrToMap(evaluateExpr("[1e400, {\"a\": \"b\"}]", true), emptyArray);
  testJsonStrToMap(evaluateExpr("[{\"bad\\q\": 1}]", true), std::nullopt);
  testJsonStrToMap(evaluateExpr("[1e, {\"a\": \"b\"}]", true), std::nullopt);
  testJsonStrToMap(evaluateExpr("\"abc\"", true), emptyArray);
  testJsonStrToMap(evaluateExpr("{\"a\": \"1}", true), std::nullopt);
  testJsonStrToMap(evaluateExpr("[1,", true), std::nullopt);
  BOLT_ASSERT_THROW(evaluateExpr("abc", false), "improper structure");
  testJsonStrToMap(evaluateExpr("abc", true), std::nullopt);
  testJsonStrToMap(evaluateExpr("  ", false), std::nullopt);
  testJsonStrToMap(evaluateExpr("  ", true), std::nullopt);
  testJsonStrToMap(evaluateExpr("", false), std::nullopt);
  BOLT_ASSERT_THROW(evaluateExpr(std::nullopt, false), "input is null");
  testJsonStrToMap(evaluateExpr(std::nullopt, true), std::nullopt);
}

TEST_F(JsonFunctionsTest, jsonStrToMapNonObjectDoesNotReusePreviousValue) {
  setFlinkCompatible(true);
  auto jsonVector = makeNullableFlatVector<StringView>(
      {"{\"a\": \"1\"}", "44", "[]", "{\"b\": \"2\"}"});
  auto actual = evaluate<MapVector>(
      "json_str_to_map(c0)",
      makeRowVector({jsonVector}),
      SelectivityVector{jsonVector->size()},
      MAP(VARCHAR(), VARCHAR()));
  auto expected = makeNullableMapVector(
      std::vector<std::optional<
          std::vector<std::pair<StringView, std::optional<StringView>>>>>(
          {{{{"a", "1"}}}, emptyArray, emptyArray, {{{"b", "2"}}}}));
  ::bytedance::bolt::test::assertEqualVectors(expected, actual);
}

TEST_F(JsonFunctionsTest, jsonStrToMapParseExceptions) {
  setFlinkCompatible(true);
  auto json = makeFlatVector<StringView>(
      {R"({"a":"1"})", R"({"ok":"x","nested":{"n":-}})", R"({"b":"2"})"});
  auto flags = makeFlatVector<bool>({true, true, false});
  auto input = makeRowVector({json, flags});
  using T = std::optional<
      std::vector<std::pair<StringView, std::optional<StringView>>>>;
  auto expected = makeNullableMapVector(
      std::vector<T>{{{{"a", "1"}}}, std::nullopt, {{{"b", "2"}}}});
  ::bytedance::bolt::test::assertEqualVectors(
      expected, evaluate("json_str_to_map(c0, c1)", input));

  flags->set(1, false);
  BOLT_ASSERT_THROW(evaluate("json_str_to_map(c0, c1)", input), "NUMBER_ERROR");

  auto config = queryCtx_->queryConfig().rawConfigsCopy();
  config[core::QueryConfig::kAdaptiveFilterReorderingEnabled] = "false";
  queryCtx_->testingOverrideConfigUnsafe(std::move(config));
  constexpr auto expression = "json_str_to_map(c0, c1) is null and c1";
  BOLT_ASSERT_THROW(evaluate(expression, input), "NUMBER_ERROR");

  // An unclosed string returns an error code that the false conjunct can mask.
  json->set(1, R"({"a":"1})");
  BOLT_ASSERT_THROW(
      evaluate("json_str_to_map(c0, c1)", input),
      "A string is opened, but never closed");
  ::bytedance::bolt::test::assertEqualVectors(
      makeFlatVector<bool>({false, false, false}), evaluate(expression, input));
}

TEST_F(JsonFunctionsTest, jsonStrToMapNullLogFailuresOnly) {
  setFlinkCompatible(true);
  const std::vector<std::pair<std::optional<StringView>, const char*>> cases{
      {R"({"nested":{"n":-}})", "NUMBER_ERROR"},
      {"[1e]", "NUMBER_ERROR"},
      {std::nullopt, "input is null"}};
  auto flags = makeFlatVector<bool>({true, false});
  flags->setNull(0, true);
  ASSERT_TRUE(flags->valueAt(0));
  for (const auto& [json, expectedError] : cases) {
    SCOPED_TRACE(json ? json->str() : "NULL");
    auto input = makeRowVector(
        {makeNullableFlatVector<StringView>({json, R"({"valid":"entry"})"}),
         flags});
    BOLT_ASSERT_THROW(
        evaluate("json_str_to_map(c0, c1)", input), expectedError);
  }
}

TEST_F(JsonFunctionsTest, jsonStrToMapNestedEncoding) {
  auto testJsonStrToMap =
      [&](StringView json,
          std::vector<std::pair<StringView, std::optional<StringView>>>
              expectedVec) {
        auto jsonVector = makeNullableFlatVector<StringView>({json});
        auto jsonDictVector = wrapInDictionary(makeIndices({0}), jsonVector);
        auto logFailuresOnlyVector = makeConstant<bool>(true, 1);
        auto logFailuresOnlyDictVector = wrapInDictionary(
            makeIndices({0}), std::move(logFailuresOnlyVector));

        auto actual = evaluate<MapVector>(
            "json_str_to_map(c0, c1)",
            makeRowVector(
                {std::move(jsonDictVector),
                 std::move(logFailuresOnlyDictVector)}),
            SelectivityVector{jsonVector->size()},
            MAP(VARCHAR(), VARCHAR()));
        auto expected = makeMapVector<StringView, StringView>({expectedVec});
        ::bytedance::bolt::test::assertEqualVectors(expected, actual);
      };

  testJsonStrToMap("{\"a\": \"1\"}", {{"a", "1"}});
  testJsonStrToMap(
      "{\"a\": \"1\", \"b\": {\"c\" : \"2\"}, \"d\": [\"3\", \"4\"]}",
      {{"a", "1"}, {"b", "{\"c\":\"2\"}"}, {"d", "[\"3\",\"4\"]"}});
  testJsonStrToMap("{\"a\": null}", {{"a", std::nullopt}});
}

TEST_F(JsonFunctionsTest, jsonStrToArray) {
  auto evaluateExpr = [&](std::optional<StringView> json,
                          std::optional<bool> logFailuresOnly = std::nullopt) {
    VectorPtr jsonVector = makeNullableFlatVector<StringView>({json});
    auto expr = logFailuresOnly.has_value()
        ? fmt::format("json_str_to_array(c0, {})", logFailuresOnly.value())
        : "json_str_to_array(c0)";
    return evaluate<ArrayVector>(
        expr,
        makeRowVector({jsonVector}),
        SelectivityVector{jsonVector->size()},
        ARRAY(VARCHAR()));
  };

  using T = std::optional<std::vector<std::optional<StringView>>>;
  auto assertResult = [&](const VectorPtr& result, T expectedVec = {}) {
    auto expected = makeNullableArrayVector(std::vector<T>{expectedVec});
    ::bytedance::bolt::test::assertEqualVectors(expected, result);
  };

  setFlinkCompatible(true);
  assertResult(
      evaluateExpr("[\"测试组1\", \"测试组2\"]"), {{{"测试组1"}, {"测试组2"}}});
  BOLT_ASSERT_THROW(
      evaluateExpr("[\"测试组1\", \"测试组2]"),
      "A string is opened, but never closed");
  assertResult(evaluateExpr("[\"测试组1\", \"测试组2]", true), std::nullopt);
  assertResult(evaluateExpr("[]", true), emptyArray);
  assertResult(evaluateExpr("", true), std::nullopt);
  assertResult(
      evaluateExpr("[{\"c\":\"2\"}, {\"f\":2}]"),
      {{{"{\"c\":\"2\"}"}, {"{\"f\":2}"}}});
  assertResult(evaluateExpr(std::nullopt), std::nullopt);
  BOLT_ASSERT_THROW(
      evaluateExpr("test"),
      "The JSON element does not have the requested type");
  BOLT_ASSERT_THROW(
      evaluateExpr("{\"test\":\"map\"}"),
      "The JSON element does not have the requested type");
  assertResult(
      evaluateExpr("[[{\"c\":\"2\"},{\"f\":2}]]"),
      {{{"[{\"c\":\"2\"},{\"f\":2}]"}}});
  assertResult(evaluateExpr("  "), std::nullopt);
  assertResult(evaluateExpr("[\"a\", null]"), {{{"a"}, std::nullopt}});
}

TEST_F(JsonFunctionsTest, jsonStrToArrayParseExceptions) {
  setFlinkCompatible(true);
  auto flags = makeFlatVector<bool>({true, true, false});
  auto input = makeRowVector(
      {makeFlatVector<StringView>({R"(["a"])", R"(["ok",[-]])", R"(["b"])"}),
       flags});
  using T = std::optional<std::vector<std::optional<StringView>>>;
  auto expected = makeNullableArrayVector<StringView>(
      std::vector<T>{{{"a"}}, std::nullopt, {{"b"}}});
  ::bytedance::bolt::test::assertEqualVectors(
      expected, evaluate("json_str_to_array(c0, c1)", input));

  flags->set(1, false);
  BOLT_ASSERT_THROW(
      evaluate("json_str_to_array(c0, c1)", input), "NUMBER_ERROR");

  auto config = queryCtx_->queryConfig().rawConfigsCopy();
  config[core::QueryConfig::kAdaptiveFilterReorderingEnabled] = "false";
  queryCtx_->testingOverrideConfigUnsafe(std::move(config));
  BOLT_ASSERT_THROW(
      evaluate("json_str_to_array(c0, c1) is null and c1", input),
      "NUMBER_ERROR");

  flags->setNull(1, true);
  ::bytedance::bolt::test::assertEqualVectors(
      expected, evaluate("json_str_to_array(c0, c1)", input));
}

} // namespace

} // namespace bytedance::bolt::functions::flinksql::test
