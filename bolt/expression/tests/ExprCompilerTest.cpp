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

#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/expression/Expr.h"
#include "bolt/expression/FieldReference.h"
#include "bolt/functions/prestosql/registration/RegistrationFunctions.h"
#include "bolt/functions/prestosql/types/JsonType.h"
#include "bolt/parse/Expressions.h"
#include "bolt/parse/ExpressionsParser.h"
#include "bolt/parse/TypeResolver.h"
#include "bolt/vector/FunctionVector.h"
#include "bolt/vector/tests/utils/VectorTestBase.h"
#include "gtest/gtest.h"
namespace bytedance::bolt::exec::test {

class ExprCompilerTest : public testing::Test,
                         public bolt::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    parse::registerTypeResolver();
    functions::prestosql::registerAllScalarFunctions();
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    functions::prestosql::registerAllScalarFunctions();
  }

  core::TypedExprPtr makeTypedExpr(
      const std::string& text,
      const RowTypePtr& rowType) {
    auto untyped = parse::parseExpr(text, {});
    return core::Expressions::inferTypes(untyped, rowType, execCtx_->pool());
  }

  core::TypedExprPtr andCall(
      const core::TypedExprPtr& a,
      const core::TypedExprPtr& b) {
    return std::make_shared<core::CallTypedExpr>(
        BOOLEAN(), std::vector<core::TypedExprPtr>{a, b}, "and");
  }

  core::TypedExprPtr orCall(
      const core::TypedExprPtr& a,
      const core::TypedExprPtr& b) {
    return std::make_shared<core::CallTypedExpr>(
        BOOLEAN(), std::vector<core::TypedExprPtr>{a, b}, "or");
  }

  core::TypedExprPtr concatCall(
      const std::vector<core::TypedExprPtr>& args,
      TypePtr returnType = nullptr) {
    BOLT_CHECK_GE(args.size(), 1);
    if (!returnType) {
      returnType = args[0]->type();
    }
    return std::make_shared<core::CallTypedExpr>(returnType, args, "concat");
  }

  core::TypedExprPtr call(
      const std::string& name,
      const std::vector<core::TypedExprPtr>& args) {
    std::vector<TypePtr> argTypes;
    for (auto& arg : args) {
      argTypes.push_back(arg->type());
    }
    auto returnType = parse::resolveScalarFunctionType(name, argTypes);
    return std::make_shared<core::CallTypedExpr>(returnType, args, name);
  }

  core::TypedExprPtr bigint(int64_t value) {
    return std::make_shared<core::ConstantTypedExpr>(BIGINT(), value);
  }

  core::TypedExprPtr varchar(const std::string& value) {
    return std::make_shared<core::ConstantTypedExpr>(VARCHAR(), variant(value));
  }

  std::function<core::TypedExprPtr(const std::string& name)> makeField(
      const RowTypePtr& rowType) {
    return [&](const std::string& name) -> core::TypedExprPtr {
      auto type = rowType->findChild(name);
      return std::make_shared<core::FieldAccessTypedExpr>(type, name);
    };
  }

  std::unique_ptr<ExprSet> compile(const core::TypedExprPtr& expr) {
    return std::make_unique<ExprSet>(
        std::vector<core::TypedExprPtr>{expr}, execCtx_.get());
  }

  static constexpr vector_size_t kLambdaInputSize = 32;

  RowVectorPtr makeLambdaInput() {
    return makeRowVector(
        {"a", "b"},
        {makeFlatVector<StringView>(
             kLambdaInputSize,
             [](auto row) -> StringView {
               return row % 4 == 0 ? " 0 , invalid" : " 1 , invalid";
             }),
         makeFlatVector<StringView>(
             kLambdaInputSize, [](auto row) -> StringView {
               return row % 8 == 0 ? " 2 " : "";
             })});
  }

  std::string conditionalFilteredSize(
      std::string_view column,
      std::string_view condition = "length(a) > 0") {
    return fmt::format(
        "size(filter(split({}, ','), if({}, "
        "x -> rlike(trim(x), '^[0-9]+$') AND CAST(trim(x) AS BIGINT) > 0, "
        "x -> rlike(trim(x), '^[0-9]+$') AND CAST(trim(x) AS BIGINT) > 1)), true)",
        column,
        condition);
  }

  std::vector<VectorPtr> evaluate(ExprSet& exprSet, const RowVectorPtr& input) {
    EvalCtx context(execCtx_.get(), &exprSet, input.get());
    std::vector<VectorPtr> results;
    exprSet.eval(SelectivityVector(input->size()), context, results);
    return results;
  }

  std::shared_ptr<core::QueryCtx> queryCtx_{bolt::core::QueryCtx::create()};
  std::unique_ptr<core::ExecCtx> execCtx_{
      std::make_unique<core::ExecCtx>(pool_.get(), queryCtx_.get())};
};

TEST_F(ExprCompilerTest, constantFolding) {
  auto rowType = ROW({"a"}, {BIGINT()});

  auto field = makeField(rowType);

  // a + (1 + 5) => a + 6
  auto expression =
      call("plus", {field("a"), call("plus", {bigint(1), bigint(5)})});
  ASSERT_EQ("plus(a, 6:BIGINT)", compile(expression)->toString());

  // (a + 1) + 5 is not folded.
  expression = call("plus", {call("plus", {field("a"), bigint(1)}), bigint(5)});
  ASSERT_EQ(
      "plus(plus(a, 1:BIGINT), 5:BIGINT)", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, andFlattening) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {BOOLEAN(), BOOLEAN(), BOOLEAN(), BOOLEAN()});

  auto field = makeField(rowType);

  auto expression =
      andCall(field("a"), andCall(field("b"), andCall(field("c"), field("d"))));
  ASSERT_EQ("and(a, b, c, d)", compile(expression)->toString());

  expression =
      andCall(andCall(andCall(field("a"), field("b")), field("c")), field("d"));
  ASSERT_EQ("and(a, b, c, d)", compile(expression)->toString());

  expression =
      andCall(andCall(field("a"), field("b")), andCall(field("c"), field("d")));
  ASSERT_EQ("and(a, b, c, d)", compile(expression)->toString());

  expression =
      orCall(field("a"), andCall(field("b"), andCall(field("c"), field("d"))));
  ASSERT_EQ("or(a, and(b, c, d))", compile(expression)->toString());

  // Verify no flattening happens when AND is mixed with OR.
  expression =
      andCall(field("a"), orCall(field("b"), andCall(field("c"), field("d"))));
  ASSERT_EQ("and(a, or(b, and(c, d)))", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, orFlattening) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {BOOLEAN(), BOOLEAN(), BOOLEAN(), BOOLEAN()});

  auto field = makeField(rowType);

  auto expression =
      orCall(field("a"), orCall(field("b"), orCall(field("c"), field("d"))));
  ASSERT_EQ("or(a, b, c, d)", compile(expression)->toString());

  expression =
      orCall(orCall(orCall(field("a"), field("b")), field("c")), field("d"));
  ASSERT_EQ("or(a, b, c, d)", compile(expression)->toString());

  expression =
      orCall(orCall(field("a"), field("b")), orCall(field("c"), field("d")));
  ASSERT_EQ("or(a, b, c, d)", compile(expression)->toString());

  expression =
      andCall(field("a"), orCall(field("b"), orCall(field("c"), field("d"))));
  ASSERT_EQ("and(a, or(b, c, d))", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, concatStringFlattening) {
  auto rowType =
      ROW({"a", "b", "c", "d"}, {VARCHAR(), VARCHAR(), VARCHAR(), VARCHAR()});

  auto field = makeField(rowType);

  auto expression = concatCall(
      {field("a"),
       concatCall({field("b"), concatCall({field("c"), field("d")})})});
  ASSERT_EQ("concat(a, b, c, d)", compile(expression)->toString());

  expression = concatCall(
      {concatCall({field("a"), field("b"), field("c")}),
       field("a"),
       concatCall({field("d"), field("d")})});
  ASSERT_EQ("concat(a, b, c, a, d, d)", compile(expression)->toString());

  expression = concatCall(
      {field("a"), concatCall({field("b"), field("c")}), field("d")});
  ASSERT_EQ("concat(a, b, c, d)", compile(expression)->toString());

  // Constant folding happens after flattening.
  expression = concatCall(
      {field("a"), concatCall({varchar("---"), varchar("...")}), field("b")});
  ASSERT_EQ(
      "concat(a, ---:VARCHAR, ...:VARCHAR, b)",
      compile(expression)->toString());
}

TEST_F(ExprCompilerTest, concatArrayFlattening) {
  // Verify that array concat is flattened only if all its inputs are of the
  // same type.
  auto rowType =
      ROW({"array1", "array2", "intVal"},
          {ARRAY(INTEGER()), ARRAY(INTEGER()), INTEGER()});

  auto field = makeField(rowType);

  // concat(array1, concat(array2, array2)) => concat(array1, array2, array2)
  auto expression = concatCall(
      {field("array1"), concatCall({field("array2"), field("array2")})});
  ASSERT_EQ("concat(array1, array2, array2)", compile(expression)->toString());

  // concat(array1, concat(array2, concat(array2, intVal)))
  // => concat(array1, array2, concat(array2, intVal))
  expression = concatCall(
      {field("array1"),
       concatCall(
           {field("array2"), concatCall({field("array2"), field("intVal")})})});
  ASSERT_EQ(
      "concat(array1, array2, concat(array2, intVal))",
      compile(expression)->toString());

  // concat(intVal, concat(array2, concat(array2, array1)))
  // => concat(intVal, concat(array2, array2, array1))
  expression = concatCall(
      {field("intVal"),
       concatCall(
           {field("array2"), concatCall({field("array2"), field("array1")})})},
      ARRAY(INTEGER()));
  ASSERT_EQ(
      "concat(intVal, concat(array2, array2, array1))",
      compile(expression)->toString());

  // concat(concat(array2, concat(array2, array1)), intVal)
  // => concat(concat(array2, array2, array1), intVal, )
  expression = concatCall(
      {concatCall(
           {field("array2"), concatCall({field("array2"), field("array1")})}),
       field("intVal")},
      ARRAY(INTEGER()));
  ASSERT_EQ(
      "concat(concat(array2, array2, array1), intVal)",
      compile(expression)->toString());
}

TEST_F(ExprCompilerTest, concatArrayBigIntFlattening) {
  // Verify that array concat is flattened only if all its inputs are of the
  // same type.
  auto rowType =
      ROW({"array1", "array2", "bigint"},
          {ARRAY(BIGINT()), ARRAY(BIGINT()), BIGINT()});

  auto field = makeField(rowType);

  // concat(array1, concat(array2, array2)) => concat(array1, array2, array2)
  auto expression = concatCall(
      {field("array1"), concatCall({field("array2"), field("array2")})});
  ASSERT_EQ("concat(array1, array2, array2)", compile(expression)->toString());

  // concat(array1, concat(array2, concat(array2, intVal)))
  // => concat(array1, array2, concat(array2, intVal))
  expression = concatCall(
      {field("array1"),
       concatCall(
           {field("array2"), concatCall({field("array2"), field("bigint")})})});
  ASSERT_EQ(
      "concat(array1, array2, concat(array2, bigint))",
      compile(expression)->toString());
}

TEST_F(ExprCompilerTest, concatOneArrayBigIntFlattening) {
  // Verify that array concat is flattened only if all its inputs are of the
  // same type.
  auto rowType =
      ROW({"array1", "array2", "bigint"},
          {ARRAY(BIGINT()), ARRAY(BIGINT()), BIGINT()});

  auto field = makeField(rowType);

  auto expression = concatCall({field("array1")});
  ASSERT_EQ("concat(array1)", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, functionNameNotRegistered) {
  auto expression = std::make_shared<core::CallTypedExpr>(
      VARCHAR(),
      std::vector<core::TypedExprPtr>{varchar("---"), varchar("...")},
      "not_registered_function");

  BOLT_ASSERT_THROW(
      compile(expression),
      "Scalar function name not registered: not_registered_function, "
      "called with arguments: (VARCHAR, VARCHAR).");
}

TEST_F(ExprCompilerTest, functionSignatureNotRegistered) {
  // Concat of two integers isn't supported.
  auto expression = concatCall({bigint(1), bigint(2)});

  BOLT_ASSERT_THROW(
      compile(expression),
      "Scalar function concat not registered with arguments: (BIGINT, BIGINT). "
      "Found function registered with the following signatures:\n"
      "((varchar,varchar...) -> varchar)");
}

TEST_F(ExprCompilerTest, constantFromFlatVector) {
  auto expression = std::make_shared<core::ConstantTypedExpr>(
      makeFlatVector<int64_t>({137, 23, -10}));

  ASSERT_TRUE(expression->valueVector()->isConstantEncoding());

  auto exprSet = compile(expression);
  ASSERT_EQ("137:BIGINT", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, customTypeConstant) {
  auto expression =
      std::make_shared<core::ConstantTypedExpr>(JSON(), "[1, 2, 3]");

  auto exprSet = compile(expression);
  ASSERT_EQ("[1, 2, 3]:JSON", compile(expression)->toString());
}

TEST_F(ExprCompilerTest, rewrites) {
  auto rowType = ROW({"c0", "c1"}, {ARRAY(VARCHAR()), BIGINT()});
  auto arraySortSql =
      "array_sort(c0, (x, y) -> if(length(x) < length(y), -1, if(length(x) > length(y), 1, 0)))";

  ASSERT_NO_THROW(std::make_unique<ExprSet>(
      std::vector<core::TypedExprPtr>{
          makeTypedExpr(arraySortSql, rowType),
          makeTypedExpr("c1 + 5", rowType),
      },
      execCtx_.get()));
}

TEST_F(ExprCompilerTest, eliminateUnnecessaryCast) {
  auto exprSet =
      compile(makeTypedExpr("cast(c0 as BIGINT)", ROW({{"c0", BIGINT()}})));
  ASSERT_EQ(exprSet->size(), 1);
  ASSERT_TRUE(dynamic_cast<const FieldReference*>(exprSet->expr(0).get()));
}

TEST_F(ExprCompilerTest, lambdaExpr) {
  // Ensure that metadata computation correctly pulls in distinct fields from
  // captured columns.

  // Case 1: Standalone Expression
  auto exprSet = compile(makeTypedExpr(
      "find_first_index(c0, (x) -> (x = c1))",
      ROW({"c0", "c1"}, {ARRAY(VARCHAR()), VARCHAR()})));
  ASSERT_EQ(exprSet->size(), 1);
  auto distinctFields = exprSet->expr(0)->distinctFields();
  ASSERT_EQ(distinctFields.size(), 2);

  // Case 2: Shared expression where the metadata is recomputed.
  exprSet = compile(makeTypedExpr(
      "if (find_first_index(c0, (x) -> (x = c1)) - 1 = 0, null::bigint, "
      "find_first_index(c0, (x) -> (x = c1)) - 1)",
      ROW({"c0", "c1"}, {ARRAY(VARCHAR()), VARCHAR()})));
  ASSERT_EQ(exprSet->size(), 1);
  distinctFields = exprSet->expr(0)->distinctFields();
  ASSERT_EQ(distinctFields.size(), 2);
}

TEST_F(ExprCompilerTest, identicalLambdasAtDifferentFilterCallSites) {
  // The first filter leaves every fourth row for the second filter, which
  // sees shorter arrays and must reject the rows with an empty string.
  auto input = makeLambdaInput();
  const std::string lambda =
      "x -> rlike(trim(x), '^[0-9]+$') AND CAST(trim(x) AS BIGINT) > 0";
  // SPLIT produces temporary element vectors. The two references to TRIM
  // exercise the shared subexpression cache inside each lambda.
  const auto filteredSize = [&](const char* column) {
    return fmt::format(
        "size(filter(split({}, ','), {}), true)", column, lambda);
  };
  auto exprSet = compile(makeTypedExpr(
      filteredSize("a") + " = 0 AND " + filteredSize("b") + " > 0",
      asRowType(input->type())));
  auto results = evaluate(*exprSet, input);
  bolt::test::assertEqualVectors(
      makeFlatVector<bool>(
          kLambdaInputSize, [](auto row) { return row % 8 == 0; }),
      results.at(0));
}

TEST_F(
    ExprCompilerTest,
    identicalConditionalLambdasAtDifferentFilterCallSites) {
  auto input = makeLambdaInput();
  auto exprSet = compile(makeTypedExpr(
      conditionalFilteredSize("a") + " = 0 AND " +
          conditionalFilteredSize("b") + " > 0",
      asRowType(input->type())));
  // The second filter receives a subset of the rows that ran the first one.
  auto results = evaluate(*exprSet, input);
  bolt::test::assertEqualVectors(
      makeFlatVector<bool>(
          kLambdaInputSize, [](auto row) { return row % 8 == 0; }),
      results.at(0));
}

TEST_F(ExprCompilerTest, conditionalLambdasWithBothBranches) {
  auto input = makeRowVector(
      {"a", "b", "use_positive"},
      {makeFlatVector<StringView>(
           kLambdaInputSize,
           [](auto row) -> StringView {
             return row % 4 == 0 ? " 0 , invalid" : " 1 , invalid";
           }),
       makeFlatVector<StringView>(
           kLambdaInputSize,
           [](auto row) -> StringView {
             if (row % 4 != 0) {
               return "";
             }
             return row % 16 == 8 ? " 2 " : " 1 ";
           }),
       makeFlatVector<bool>(
           kLambdaInputSize, [](auto row) { return row % 16 < 8; })});
  auto exprSet = compile(makeTypedExpr(
      conditionalFilteredSize("a", "use_positive") + " = 0 AND " +
          conditionalFilteredSize("b", "use_positive") + " > 0",
      asRowType(input->type())));
  auto results = evaluate(*exprSet, input);
  // Both branches run in the same batch. The value 1 passes only when
  // use_positive is true, while the value 2 passes the other branch.
  bolt::test::assertEqualVectors(
      makeFlatVector<bool>(
          kLambdaInputSize,
          [](auto row) {
            return row % 16 == 0 || row % 16 == 4 || row % 16 == 8;
          }),
      results.at(0));
}

TEST_F(ExprCompilerTest, identicalConditionalLambdasOnDisjointRows) {
  auto input = makeLambdaInput();
  auto rowType = asRowType(input->type());
  // Both projections use the same inner IF, but evaluate it on disjoint
  // row sets. Each projection must produce its own valid filter results.
  ExprSet exprSet(
      {makeTypedExpr(
           "if(length(b) > 0, " + conditionalFilteredSize("b") +
               ", CAST(0 AS INTEGER))",
           rowType),
       makeTypedExpr(
           "if(length(b) = 0, " + conditionalFilteredSize("a") +
               ", CAST(0 AS INTEGER))",
           rowType)},
      execCtx_.get());
  std::vector<VectorPtr> results;
  ASSERT_NO_THROW(results = evaluate(exprSet, input));
  bolt::test::assertEqualVectors(
      makeFlatVector<int32_t>(
          kLambdaInputSize, [](auto row) { return row % 8 == 0 ? 1 : 0; }),
      results.at(0));
  bolt::test::assertEqualVectors(
      makeFlatVector<int32_t>(
          kLambdaInputSize, [](auto row) { return row % 4 != 0 ? 1 : 0; }),
      results.at(1));
}

TEST_F(ExprCompilerTest, lambdaSharedSubexpressionsAcrossReduceIterations) {
  auto input = makeLambdaInput();
  auto exprSet = compile(makeTypedExpr(
      "reduce(split(concat(a, ',1,2'), ','), CAST(0 AS BIGINT), "
      "(s, x) -> s + cardinality(filter(split(concat(x, ',0,no'), ','), "
      "y -> rlike(trim(y), '^[0-9]+$') AND CAST(trim(y) AS BIGINT) > 0)), "
      "s -> s)",
      asRowType(input->type())));
  // Each iteration creates new SPLIT elements for the same inner lambda.
  // Both appended positive tokens must count on every row.
  auto results = evaluate(*exprSet, input);
  bolt::test::assertEqualVectors(
      makeFlatVector<int64_t>(
          kLambdaInputSize, [](auto row) { return row % 4 == 0 ? 2 : 3; }),
      results.at(0));
}

TEST_F(ExprCompilerTest, lambdaSharedSubexpressionsWithReusedInput) {
  for (const bool noThrow : {false, true}) {
    SCOPED_TRACE(noThrow ? "applyNoThrow" : "apply");
    auto signature = ROW({"x"}, {BIGINT()});
    auto exprSet = compile(std::make_shared<core::LambdaTypedExpr>(
        signature, makeTypedExpr("(x + 1) * (x + 1)", signature)));
    auto input = makeRowVector({makeFlatVector<int64_t>({0, 0})});
    const SelectivityVector rows(input->size());
    EvalCtx context(execCtx_.get(), exprSet.get(), input.get());
    std::vector<VectorPtr> functions;
    exprSet->eval(rows, context, functions);
    auto iterator = functions.at(0)->as<FunctionVector>()->iterator(&rows);
    const auto entry = iterator.next();
    ASSERT_TRUE(entry);

    auto values = makeFlatVector<int64_t>({1, 2});
    const std::vector<VectorPtr> args{values};
    const auto invoke = [&]() {
      VectorPtr result;
      if (noThrow) {
        ErrorVectorPtr errors;
        entry.callable->applyNoThrow(
            rows, nullptr, nullptr, &context, args, errors, &result);
        EXPECT_FALSE(errors);
      } else {
        entry.callable->apply(
            rows, nullptr, nullptr, &context, args, nullptr, &result);
      }
      return result;
    };

    bolt::test::assertEqualVectors(makeFlatVector<int64_t>({4, 9}), invoke());
    // Keep the input vector address and row selection fixed while changing
    // the value, so a stale cache entry is found unless it was reset.
    values->set(0, 3);
    bolt::test::assertEqualVectors(makeFlatVector<int64_t>({16, 9}), invoke());
  }
}

} // namespace bytedance::bolt::exec::test
