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
#include <fmt/format.h>
#include <cstdint>
#include "bolt/connectors/Connector.h"
#include "bolt/core/Expressions.h"
#include "bolt/core/QueryConfig.h"

#include "bolt/vector/arrow/Abi.h"
#include "bolt/vector/arrow/Bridge.h"

#if defined BOLT_HAS_CUDF && BOLT_HAS_CUDF == 1
#include "bolt/cudf/CudfEnable.h"
#endif
namespace bytedance::bolt::core {

/// Direct access to HashTable from HashJoinNode would introduce a dependency
/// cycle. We resolved this by defining an OpaqueHashTable interface,
/// effectively decoupling the node logic from the specific table
/// implementation.
struct OpaqueHashTable;

typedef std::string PlanNodeId;

/**
 * Generic representation of InsertTable
 */
struct InsertTableHandle {
 public:
  InsertTableHandle(
      const std::string& connectorId,
      const std::shared_ptr<connector::ConnectorInsertTableHandle>&
          connectorInsertTableHandle)
      : connectorId_(connectorId),
        connectorInsertTableHandle_(connectorInsertTableHandle) {}

  const std::string& connectorId() const {
    return connectorId_;
  }

  const std::shared_ptr<connector::ConnectorInsertTableHandle>&
  connectorInsertTableHandle() const {
    return connectorInsertTableHandle_;
  }

 private:
  // Connector ID
  const std::string connectorId_;

  // Write request to a DataSink of that connector type
  const std::shared_ptr<connector::ConnectorInsertTableHandle>
      connectorInsertTableHandle_;
};

class SortOrder {
 public:
  SortOrder(bool ascending, bool nullsFirst)
      : ascending_(ascending), nullsFirst_(nullsFirst) {}

  bool isAscending() const {
    return ascending_;
  }

  bool isNullsFirst() const {
    return nullsFirst_;
  }

  bool operator==(const SortOrder& other) const {
    return std::tie(ascending_, nullsFirst_) ==
        std::tie(other.ascending_, other.nullsFirst_);
  }

  bool operator!=(const SortOrder& other) const {
    return !(*this == other);
  }

  std::string toString() const {
    return fmt::format(
        "{} NULLS {}",
        (ascending_ ? "ASC" : "DESC"),
        (nullsFirst_ ? "FIRST" : "LAST"));
  }

  folly::dynamic serialize() const;

  static SortOrder deserialize(const folly::dynamic& obj);

 private:
  bool ascending_;
  bool nullsFirst_;
};

FOLLY_ALWAYS_INLINE std::ostream& operator<<(
    std::ostream& os,
    const SortOrder& order) {
  os << order.toString();
  return os;
}

extern const SortOrder kAscNullsFirst;
extern const SortOrder kAscNullsLast;
extern const SortOrder kDescNullsFirst;
extern const SortOrder kDescNullsLast;

class PlanNode : public ISerializable {
 public:
  explicit PlanNode(const PlanNodeId& id) : id_{id} {}

  virtual ~PlanNode() {}

  const PlanNodeId& id() const {
    return id_;
  }

  folly::dynamic serialize() const override;

  static void registerSerDe();

  virtual const RowTypePtr& outputType() const = 0;

  virtual const std::vector<std::shared_ptr<const PlanNode>>& sources()
      const = 0;

  /// Returns true if this is a leaf plan node and corresponding operator
  /// requires an ExchangeClient to retrieve data. For instance, TableScanNode
  /// is a leaf node that doesn't require an ExchangeClient. But ExchangeNode is
  /// a leaf node that requires an ExchangeClient.
  virtual bool requiresExchangeClient() const {
    return false;
  }

  /// Returns true if this is a leaf plan node and corresponding operator
  /// requires splits to make progress. ValueNode is a leaf node that doesn't
  /// require splits, but TableScanNode and ExchangeNode are leaf nodes that
  /// require splits.
  virtual bool requiresSplits() const {
    return false;
  }

  /// Returns true if this plan node operator is spillable and 'queryConfig' has
  /// enabled it.
  virtual bool canSpill(const QueryConfig& queryConfig) const {
    return false;
  }

  /// Returns a set of leaf plan node IDs.
  std::unordered_set<core::PlanNodeId> leafPlanNodeIds() const;

  /// Returns human-friendly representation of the plan. By default, returns the
  /// plan node name. Includes plan node details such as join keys and aggregate
  /// function names if 'detailed' is true. Returns the whole sub-tree if
  /// 'recursive' is true. Includes additional context for each plan node if
  /// 'addContext' is not null.
  ///
  /// @param addContext Optional lambda to add context for a given plan node.
  /// Receives plan node ID, indentation and std::stringstring where to append
  /// the context. Use indentation for second and subsequent lines of a
  /// multi-line context. Do not use indentation for single-line context. Do not
  /// add trailing new-line character for the last or only line of context.
  std::string toString(
      bool detailed = false,
      bool recursive = false,
      bool withId = false,
      const std::function<void(
          const PlanNodeId& planNodeId,
          const std::string& indentation,
          std::stringstream& stream)>& addContext = nullptr) const {
    std::stringstream stream;
    toString(stream, detailed, recursive, 0, withId, addContext);
    return stream.str();
  }

  /// The name of the plan node, used in toString.
  virtual std::string_view name() const = 0;

  /// Recursively checks the node tree for a first node that satisfy a given
  /// condition. Returns pointer to the node if found, nullptr if not.
  static const PlanNode* findFirstNode(
      const PlanNode* node,
      const std::function<bool(const PlanNode* node)>& predicate) {
    if (predicate(node)) {
      return node;
    }

    // Recursively go further through the sources.
    for (const auto& source : node->sources()) {
      const auto* ret = PlanNode::findFirstNode(source.get(), predicate);
      if (ret != nullptr) {
        return ret;
      }
    }
    return nullptr;
  }

 private:
  // The details of the plan node in textual format.
  virtual void addDetails(std::stringstream& stream) const = 0;

  // Format when detailed and recursive are enabled is:
  //  -> name[details]
  //      -> child1Name [details]
  //         ...
  //      -> child2Name [details]
  //         ...
  void toString(
      std::stringstream& stream,
      bool detailed,
      bool recursive,
      size_t indentationSize,
      bool withId,
      const std::function<void(
          const PlanNodeId& planNodeId,
          const std::string& indentation,
          std::stringstream& stream)>& addContext) const;

  const std::string id_;
};

using PlanNodePtr = std::shared_ptr<const PlanNode>;

class ValuesNode : public PlanNode {
 public:
  ValuesNode(
      const PlanNodeId& id,
      std::vector<RowVectorPtr> values,
      bool parallelizable = false,
      size_t repeatTimes = 1)
      : PlanNode(id),
        values_(std::move(values)),
        outputType_(
            values_.empty()
                ? ROW({})
                : std::dynamic_pointer_cast<const RowType>(values_[0]->type())),
        parallelizable_(parallelizable),
        repeatTimes_(repeatTimes) {}

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override;

  const std::vector<RowVectorPtr>& values() const {
    return values_;
  }

  // For testing only.
  bool isParallelizable() const {
    return parallelizable_;
  }

  // Controls how many times each input buffer will be produced as input.
  // For example, if `values_` contains 3 rowVectors {v1, v2, v3}
  // and repeatTimes = 2, the following input will be produced:
  //   v1, v2, v3, v1, v2, v3
  size_t repeatTimes() const {
    return repeatTimes_;
  }

  std::string_view name() const override {
    return "Values";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<RowVectorPtr> values_;
  const RowTypePtr outputType_;
  const bool parallelizable_;
  const size_t repeatTimes_;
};

class ArrowStreamNode : public PlanNode {
 public:
  ArrowStreamNode(
      const PlanNodeId& id,
      RowTypePtr outputType,
      std::shared_ptr<ArrowArrayStream> arrowStream)
      : PlanNode(id),
        outputType_(std::move(outputType)),
        arrowStream_(std::move(arrowStream)) {
    BOLT_USER_CHECK_NOT_NULL(arrowStream_);
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override;

  const std::shared_ptr<ArrowArrayStream>& arrowStream() const {
    return arrowStream_;
  }

  std::string_view name() const override {
    return "ArrowStream";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = PlanNode::serialize();
    obj["outputType"] = outputType_ ? outputType_->toString() : "";
    return obj;
  }

 private:
  void addDetails(std::stringstream& stream) const override;

  const RowTypePtr outputType_;
  std::shared_ptr<ArrowArrayStream> arrowStream_;
};

class TraceScanNode final : public PlanNode {
 public:
  TraceScanNode(
      const PlanNodeId& id,
      const std::string& traceDir,
      uint32_t pipelineId,
      std::vector<uint32_t> driverIds,
      const RowTypePtr& outputType)
      : PlanNode(id),
        traceDir_(traceDir),
        pipelineId_(pipelineId),
        driverIds_(std::move(driverIds)),
        outputType_(outputType) {}

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override;

  std::string_view name() const override {
    return "QueryReplayScan";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = PlanNode::serialize();
    obj["invalid"] = "TraceScanNode is not serializable";
    return obj;
  }

  std::string traceDir() const;

  uint32_t pipelineId() const {
    return pipelineId_;
  }

  std::vector<uint32_t> driverIds() const {
    return driverIds_;
  }

 private:
  void addDetails(std::stringstream& stream) const override;

  // Directory of traced data, which is $traceRoot/$taskId/$nodeId.
  const std::string traceDir_;
  const uint32_t pipelineId_;
  const std::vector<uint32_t> driverIds_;
  const RowTypePtr outputType_;
};

class FilterNode : public PlanNode {
 public:
  FilterNode(const PlanNodeId& id, TypedExprPtr filter, PlanNodePtr source)
      : PlanNode(id), sources_{std::move(source)}, filter_(std::move(filter)) {
    BOLT_USER_CHECK(
        filter_->type()->isBoolean(),
        "Filter expression must be of type BOOLEAN. Got {}.",
        filter_->type()->toString());
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const TypedExprPtr& filter() const {
    return filter_;
  }

  std::string_view name() const override {
    return "Filter";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override {
    stream << "expression: " << filter_->toString();
  }

  const std::vector<PlanNodePtr> sources_;
  const TypedExprPtr filter_;
};

class ProjectNode : public PlanNode {
 public:
  ProjectNode(
      const PlanNodeId& id,
      std::vector<std::string>&& names,
      std::vector<TypedExprPtr>&& projections,
      PlanNodePtr source)
      : PlanNode(id),
        sources_{source},
        names_(std::move(names)),
        projections_(std::move(projections)),
        outputType_(makeOutputType(names_, projections_)) {}

  ProjectNode(
      const PlanNodeId& id,
      const std::vector<std::string>& names,
      const std::vector<TypedExprPtr>& projections,
      PlanNodePtr source)
      : PlanNode(id),
        sources_{source},
        names_(names),
        projections_(projections),
        outputType_(makeOutputType(names_, projections_)) {}

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<std::string>& names() const {
    return names_;
  }

  const std::vector<TypedExprPtr>& projections() const {
    return projections_;
  }

  // This function is virtual to allow customized projections to inherit from
  // this class without re-implementing the other functions.
  virtual std::string_view name() const override {
    return "Project";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  static RowTypePtr makeOutputType(
      const std::vector<std::string>& names,
      const std::vector<TypedExprPtr>& projections) {
    std::vector<TypePtr> types;
    for (auto& projection : projections) {
      types.push_back(projection->type());
    }

    auto namesCopy = names;
    return std::make_shared<RowType>(std::move(namesCopy), std::move(types));
  }

  const std::vector<PlanNodePtr> sources_;
  const std::vector<std::string> names_;
  const std::vector<TypedExprPtr> projections_;
  const RowTypePtr outputType_;
};

class TableScanNode : public PlanNode {
 public:
  TableScanNode(
      const PlanNodeId& id,
      RowTypePtr outputType,
      const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle,
      const std::unordered_map<
          std::string,
          std::shared_ptr<connector::ColumnHandle>>& assignments)
      : PlanNode(id),
        outputType_(std::move(outputType)),
        tableHandle_(tableHandle),
        assignments_(assignments) {}

  const std::vector<PlanNodePtr>& sources() const override;

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  bool requiresSplits() const override {
    return true;
  }

  const std::shared_ptr<connector::ConnectorTableHandle>& tableHandle() const {
    return tableHandle_;
  }

  const std::
      unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>&
      assignments() const {
    return assignments_;
  }

  std::string_view name() const override {
    return "TableScan";
  }

  void setRowCount(uint64_t rowCount) {
    rowCount_ = rowCount;
  }

  int64_t getRowCount() const {
    return rowCount_;
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const RowTypePtr outputType_;
  const std::shared_ptr<connector::ConnectorTableHandle> tableHandle_;
  const std::
      unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>
          assignments_;
  int64_t rowCount_ = 0;
};

using TableScanNodePtr = std::shared_ptr<const TableScanNode>;

#if defined BOLT_HAS_CUDF && BOLT_HAS_CUDF == 1
class AggregationNode : public PlanNode, public bolt::cudf::CudfEnable {
#else
class AggregationNode : public PlanNode {
#endif
 public:
  enum class Step {
    // raw input in - partial result out
    kPartial,
    // partial result in - final result out
    kFinal,
    // partial result in - partial result out
    kIntermediate,
    // raw input in - final result out
    kSingle
  };

  static const char* stepName(Step step);

  static Step stepFromName(const std::string& name);

  /// Aggregate function call.
  struct Aggregate {
    /// Function name and input column names.
    CallTypedExprPtr call;

    /// Raw input types used to properly identify aggregate function. These
    /// might be different from the input types specified in 'call' when
    /// aggregation step is kIntermediate or kFinal.
    std::vector<TypePtr> rawInputTypes;

    /// Optional name of input column to use as a mask. Column type must be
    /// BOOLEAN.
    FieldAccessTypedExprPtr mask;

    /// Optional list of input columns to sort by before applying aggregate
    /// function.
    std::vector<FieldAccessTypedExprPtr> sortingKeys;

    /// A list of sorting orders that goes together with 'sortingKeys'.
    std::vector<SortOrder> sortingOrders;

    /// Boolean indicating whether inputs must be de-duplicated before
    /// aggregating.
    bool distinct{false};

    folly::dynamic serialize() const;

    static Aggregate deserialize(const folly::dynamic& obj, void* context);
  };

  AggregationNode(
      const PlanNodeId& id,
      Step step,
      const std::vector<FieldAccessTypedExprPtr>& groupingKeys,
      const std::vector<FieldAccessTypedExprPtr>& preGroupedKeys,
      const std::vector<std::string>& aggregateNames,
      const std::vector<Aggregate>& aggregates,
      bool ignoreNullKeys,
      PlanNodePtr source,
      const bool isSortBased = false);

  /// @param globalGroupingSets Group IDs of the global grouping sets produced
  /// by the preceding GroupId node
  /// @param groupId Group ID key produced by the preceding GroupId node. Must
  /// be set if globalGroupingSets is not empty. Must not be set otherwise. Must
  /// be one of the groupingKeys.

  /// GlobalGroupingSets and groupId trigger special handling when the input
  /// data set is empty (no rows). In that case, aggregation generates a single
  /// row with the default global aggregate value per global grouping set.
  AggregationNode(
      const PlanNodeId& id,
      Step step,
      const std::vector<FieldAccessTypedExprPtr>& groupingKeys,
      const std::vector<FieldAccessTypedExprPtr>& preGroupedKeys,
      const std::vector<std::string>& aggregateNames,
      const std::vector<Aggregate>& aggregates,
      const std::vector<vector_size_t>& globalGroupingSets,
      const std::optional<FieldAccessTypedExprPtr>& groupId,
      bool ignoreNullKeys,
      PlanNodePtr source,
      const bool isSortBased = false);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  Step step() const {
    return step_;
  }

  const std::vector<FieldAccessTypedExprPtr>& groupingKeys() const {
    return groupingKeys_;
  }

  const std::vector<FieldAccessTypedExprPtr>& preGroupedKeys() const {
    return preGroupedKeys_;
  }

  bool isPreGrouped() const {
    return !preGroupedKeys_.empty() &&
        std::equal(
            preGroupedKeys_.begin(),
            preGroupedKeys_.end(),
            groupingKeys_.begin(),
            groupingKeys_.end(),
            [](const FieldAccessTypedExprPtr& x,
               const FieldAccessTypedExprPtr& y) -> bool {
              return (*x == *y);
            });
  }

  const std::vector<std::string>& aggregateNames() const {
    return aggregateNames_;
  }

  const std::vector<Aggregate>& aggregates() const {
    return aggregates_;
  }

  bool ignoreNullKeys() const {
    return ignoreNullKeys_;
  }

  const std::vector<vector_size_t>& globalGroupingSets() const {
    return globalGroupingSets_;
  }

  std::optional<FieldAccessTypedExprPtr> groupId() const {
    return groupId_;
  }

  std::string_view name() const override {
    return "Aggregation";
  }

  bool canSpill(const QueryConfig& queryConfig) const override;

  bool isFinal() const {
    return step_ == Step::kFinal;
  }

  bool isSingle() const {
    return step_ == Step::kSingle;
  }

  bool isPartial() const {
    return step_ == Step::kPartial;
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

  bool isSortBased() const {
    return isSortBased_;
  }

 private:
  void addDetails(std::stringstream& stream) const override;

  const Step step_;
  const std::vector<FieldAccessTypedExprPtr> groupingKeys_;
  const std::vector<FieldAccessTypedExprPtr> preGroupedKeys_;
  const std::vector<std::string> aggregateNames_;
  const std::vector<Aggregate> aggregates_;
  const bool ignoreNullKeys_;

  std::optional<FieldAccessTypedExprPtr> groupId_;
  std::vector<vector_size_t> globalGroupingSets_;

  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;
  const bool isSortBased_;
};

inline std::ostream& operator<<(
    std::ostream& out,
    const AggregationNode::Step& step) {
  switch (step) {
    case AggregationNode::Step::kFinal:
      return out << "FINAL";
    case AggregationNode::Step::kIntermediate:
      return out << "INTERMEDIATE";
    case AggregationNode::Step::kPartial:
      return out << "PARTIAL";
    case AggregationNode::Step::kSingle:
      return out << "SINGLE";
  }
  BOLT_UNREACHABLE();
}

inline std::string mapAggregationStepToName(const AggregationNode::Step& step) {
  std::stringstream ss;
  ss << step;
  return ss.str();
}

class TableWriteNode : public PlanNode {
 public:
  TableWriteNode(
      const PlanNodeId& id,
      const RowTypePtr& columns,
      const std::vector<std::string>& columnNames,
      std::shared_ptr<AggregationNode> aggregationNode,
      std::shared_ptr<InsertTableHandle> insertTableHandle,
      bool hasPartitioningScheme,
      RowTypePtr outputType,
      connector::CommitStrategy commitStrategy,
      const PlanNodePtr& source)
      : PlanNode(id),
        sources_{source},
        columns_{columns},
        columnNames_{columnNames},
        aggregationNode_(std::move(aggregationNode)),
        insertTableHandle_(std::move(insertTableHandle)),
        hasPartitioningScheme_(hasPartitioningScheme),
        outputType_(std::move(outputType)),
        commitStrategy_(commitStrategy) {
    BOLT_USER_CHECK_EQ(columns->size(), columnNames.size());
    for (const auto& column : columns->names()) {
      BOLT_USER_CHECK(
          source->outputType()->containsChild(column),
          "Column {} not found in TableWriter input: {}",
          column,
          source->outputType()->toString());
    }
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  /// The subset of columns in the output of the source node, potentially in
  /// different order, to write to the table.
  const RowTypePtr& columns() const {
    return columns_;
  }

  /// Column names to use when writing the table. This vector is aligned with
  /// 'columns' vector.
  const std::vector<std::string>& columnNames() const {
    return columnNames_;
  }

  const std::shared_ptr<InsertTableHandle>& insertTableHandle() const {
    return insertTableHandle_;
  }

  /// Indicates if this table write has specified partitioning scheme. If true,
  /// the task creates a number of table write operators based on the query
  /// config 'task_partitioned_writer_count', otherwise based on
  /// 'task__writer_count'. As for now, this is only true for hive bucketed
  /// table write.
  bool hasPartitioningScheme() const {
    return hasPartitioningScheme_;
  }

  connector::CommitStrategy commitStrategy() const {
    return commitStrategy_;
  }

  /// Optional aggregation node for column statistics collection
  std::shared_ptr<AggregationNode> aggregationNode() const {
    return aggregationNode_;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return queryConfig.writerSpillEnabled();
  }

  std::string_view name() const override {
    return "TableWrite";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr columns_;
  const std::vector<std::string> columnNames_;
  const std::shared_ptr<AggregationNode> aggregationNode_;
  const std::shared_ptr<InsertTableHandle> insertTableHandle_;
  const bool hasPartitioningScheme_;
  const RowTypePtr outputType_;
  const connector::CommitStrategy commitStrategy_;
};

class TableWriteMergeNode : public PlanNode {
 public:
  /// 'outputType' specifies the type to store the metadata of table write
  /// output which contains the following columns: 'numWrittenRows', 'fragment'
  /// and 'tableCommitContext'.
  TableWriteMergeNode(
      const PlanNodeId& id,
      RowTypePtr outputType,
      std::shared_ptr<AggregationNode> aggregationNode,
      PlanNodePtr source)
      : PlanNode(id),
        aggregationNode_(std::move(aggregationNode)),
        sources_{std::move(source)},
        outputType_(std::move(outputType)) {}

  /// Optional aggregation node for column statistics collection
  std::shared_ptr<AggregationNode> aggregationNode() const {
    return aggregationNode_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  std::string_view name() const override {
    return "TableWriteMerge";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::shared_ptr<AggregationNode> aggregationNode_;
  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;
};

/// For each input row, generates N rows with M columns according to
/// specified 'projections'. 'projections' is an N x M matrix of expressions: a
/// vector of N rows each having M columns. Each expression is either a column
/// reference or a constant. Both null and non-null constants are allowed.
/// 'names' is a list of M new column names. The semantic of this operator
/// matches Spark.
class ExpandNode : public PlanNode {
 public:
  ExpandNode(
      PlanNodeId id,
      std::vector<std::vector<TypedExprPtr>> projections,
      std::vector<std::string> names,
      PlanNodePtr source);

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const RowTypePtr& inputType() const {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<std::vector<TypedExprPtr>>& projections() const {
    return projections_;
  }

  const std::vector<std::string>& names() const {
    return outputType_->names();
  }

  std::string_view name() const override {
    return "Expand";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;
  const std::vector<std::vector<TypedExprPtr>> projections_;
};

/// Plan node used to implement aggregations over grouping sets. Duplicates the
/// aggregation input for each set of grouping keys. The output contains one
/// column for each grouping key, followed by aggregation inputs, followed by a
/// column containing grouping set ID. For a given grouping set, a subset
/// of the grouping key columns present in the set are populated with values.
/// The rest of the grouping key columns are filled in with nulls.
class GroupIdNode : public PlanNode {
 public:
  struct GroupingKeyInfo {
    // The name to use in the output.
    std::string output;
    // The input field.
    FieldAccessTypedExprPtr input;

    folly::dynamic serialize() const;
  };

  /// @param id Plan node ID.
  /// @param groupingSets A list of grouping key sets. Grouping keys within the
  /// set must be unique, but grouping keys across sets may repeat.
  /// Note: groupingSets are specified using output column names.
  /// @param groupingKeyInfos The names and order of the grouping keys in the
  /// output.
  /// @param aggregationInputs Columns that contain inputs to the aggregate
  /// functions.
  /// @param groupIdName Name of the column that will contain the grouping set
  /// ID (a zero based integer).
  /// @param source Input plan node.
  GroupIdNode(
      PlanNodeId id,
      std::vector<std::vector<std::string>> groupingSets,
      std::vector<GroupingKeyInfo> groupingKeyInfos,
      std::vector<FieldAccessTypedExprPtr> aggregationInputs,
      std::string groupIdName,
      PlanNodePtr source);

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<std::vector<std::string>>& groupingSets() const {
    return groupingSets_;
  }

  const std::vector<GroupingKeyInfo>& groupingKeyInfos() const {
    return groupingKeyInfos_;
  }

  const std::vector<FieldAccessTypedExprPtr>& aggregationInputs() const {
    return aggregationInputs_;
  }

  const std::string& groupIdName() {
    return groupIdName_;
  }

  int32_t numGroupingKeys() const {
    return outputType_->size() - aggregationInputs_.size() - 1;
  }

  std::string_view name() const override {
    return "GroupId";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;

  // Specifies groupingSets with output column names.
  // This allows for the case when a single input column could map
  // to multiple output columns which are used in separate grouping sets.
  const std::vector<std::vector<std::string>> groupingSets_;

  const std::vector<GroupingKeyInfo> groupingKeyInfos_;
  const std::vector<FieldAccessTypedExprPtr> aggregationInputs_;
  const std::string groupIdName_;
};

class ExchangeNode : public PlanNode {
 public:
  ExchangeNode(const PlanNodeId& id, RowTypePtr type)
      : PlanNode(id), outputType_(type) {}

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override;

  bool requiresExchangeClient() const override {
    return true;
  }

  bool requiresSplits() const override {
    return true;
  }

  std::string_view name() const override {
    return "Exchange";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  RowTypePtr outputType_;
};

class MergeExchangeNode : public ExchangeNode {
 public:
  explicit MergeExchangeNode(
      const PlanNodeId& id,
      const RowTypePtr& type,
      const std::vector<FieldAccessTypedExprPtr>& sortingKeys,
      const std::vector<SortOrder>& sortingOrders)
      : ExchangeNode(id, type),
        sortingKeys_(sortingKeys),
        sortingOrders_(sortingOrders) {}

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  std::string_view name() const override {
    return "MergeExchange";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;
};

class LocalMergeNode : public PlanNode {
 public:
  LocalMergeNode(
      const PlanNodeId& id,
      std::vector<FieldAccessTypedExprPtr> sortingKeys,
      std::vector<SortOrder> sortingOrders,
      std::vector<PlanNodePtr> sources)
      : PlanNode(id),
        sources_{std::move(sources)},
        sortingKeys_{std::move(sortingKeys)},
        sortingOrders_{std::move(sortingOrders)} {}

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  std::string_view name() const override {
    return "LocalMerge";
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return !sortingKeys_.empty() && queryConfig.localMergeSpillEnabled();
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<PlanNodePtr> sources_;
  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;
};

/// Calculates partition number for each row of the specified vector.
class PartitionFunction {
 public:
  virtual ~PartitionFunction() = default;

  /// @param input RowVector to split into partitions.
  /// @param [out] partitions Computed partition numbers for each row in
  /// 'input'.
  /// @return Returns partition number in case all rows of 'input' are assigned
  /// to the same partition. In this case 'partitions' vector is left unchanged.
  /// Used to optimize round-robin partitioning in local exchange.
  virtual std::optional<uint32_t> partition(
      const RowVector& input,
      std::vector<uint32_t>& partitions) = 0;
};

/// Factory class for creating PartitionFunction instances.
class PartitionFunctionSpec : public ISerializable {
 public:
  virtual std::unique_ptr<PartitionFunction> create(
      int numPartitions) const = 0;

  virtual ~PartitionFunctionSpec() = default;

  virtual std::string toString() const = 0;
};

using PartitionFunctionSpecPtr = std::shared_ptr<const PartitionFunctionSpec>;

class GatherPartitionFunctionSpec : public PartitionFunctionSpec {
 public:
  std::unique_ptr<PartitionFunction> create(
      int /* numPartitions */) const override {
    BOLT_UNREACHABLE();
  }

  std::string toString() const override {
    return "gather";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "GatherPartitionFunctionSpec";
    return obj;
  }

  static PartitionFunctionSpecPtr deserialize(
      const folly::dynamic& /* obj */,
      void* /* context */) {
    return std::make_shared<GatherPartitionFunctionSpec>();
  }
};

/// Partitions data using specified partition function. The number of partitions
/// is determined by the parallelism of the upstream pipeline. Can be used to
/// gather data from multiple sources.
class LocalPartitionNode : public PlanNode {
 public:
  enum class Type {
    // N-to-1 exchange.
    kGather,
    // N-to-M shuffle.
    kRepartition,
  };

  static const char* typeName(Type type);

  static Type typeFromName(const std::string& name);

  LocalPartitionNode(
      const PlanNodeId& id,
      size_t numPartitions,
      Type type,
      PartitionFunctionSpecPtr partitionFunctionSpec,
      std::vector<PlanNodePtr> sources)
      : PlanNode(id),
        numPartitions_{numPartitions},
        type_{type},
        sources_{std::move(sources)},
        partitionFunctionSpec_{std::move(partitionFunctionSpec)} {
    BOLT_USER_CHECK_GT(
        sources_.size(),
        0,
        "Local repartitioning node requires at least one source");

    BOLT_USER_CHECK_NOT_NULL(partitionFunctionSpec_);

    for (auto i = 1; i < sources_.size(); ++i) {
      BOLT_USER_CHECK(
          *sources_[i]->outputType() == *sources_[0]->outputType(),
          "All sources of the LocalPartitionedNode must have the same output type: {} vs. {}.",
          sources_[i]->outputType()->toString(),
          sources_[0]->outputType()->toString());
    }
  }

  LocalPartitionNode(
      const PlanNodeId& id,
      Type type,
      PartitionFunctionSpecPtr partitionFunctionSpec,
      std::vector<PlanNodePtr> sources)
      : LocalPartitionNode(id, 0, type, partitionFunctionSpec, sources) {}

  static std::shared_ptr<LocalPartitionNode> gather(
      const PlanNodeId& id,
      std::vector<PlanNodePtr> sources) {
    return std::make_shared<LocalPartitionNode>(
        id,
        Type::kGather,
        std::make_shared<GatherPartitionFunctionSpec>(),
        std::move(sources));
  }

  Type type() const {
    return type_;
  }

  size_t numPartitions() const {
    return numPartitions_;
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const PartitionFunctionSpec& partitionFunctionSpec() const {
    return *partitionFunctionSpec_;
  }

  std::string_view name() const override {
    return "LocalPartition";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const size_t numPartitions_;
  const Type type_;
  const std::vector<PlanNodePtr> sources_;
  const PartitionFunctionSpecPtr partitionFunctionSpec_;
};

class PartitionedOutputNode : public PlanNode {
 public:
  enum class Kind {
    kPartitioned,
    kBroadcast,
    kArbitrary,
  };
  static std::string kindString(Kind kind);
  static Kind stringToKind(std::string str);

  PartitionedOutputNode(
      const PlanNodeId& id,
      Kind kind,
      const std::vector<TypedExprPtr>& keys,
      int numPartitions,
      bool replicateNullsAndAny,
      PartitionFunctionSpecPtr partitionFunctionSpec,
      RowTypePtr outputType,
      PlanNodePtr source)
      : PlanNode(id),
        kind_(kind),
        sources_{{std::move(source)}},
        keys_(keys),
        numPartitions_(numPartitions),
        replicateNullsAndAny_(replicateNullsAndAny),
        partitionFunctionSpec_(std::move(partitionFunctionSpec)),
        outputType_(std::move(outputType)) {
    BOLT_USER_CHECK_GT(numPartitions, 0);
    if (numPartitions == 1) {
      BOLT_USER_CHECK(
          keys_.empty(),
          "Non-empty partitioning keys require more than one partition");
    }
    if (!isPartitioned()) {
      BOLT_USER_CHECK(
          keys_.empty(),
          "{} partitioning doesn't allow for partitioning keys",
          kindString(kind_));
    }
  }

  static std::shared_ptr<PartitionedOutputNode> broadcast(
      const PlanNodeId& id,
      int numPartitions,
      RowTypePtr outputType,
      PlanNodePtr source) {
    std::vector<TypedExprPtr> noKeys;
    return std::make_shared<PartitionedOutputNode>(
        id,
        Kind::kBroadcast,
        noKeys,
        numPartitions,
        false,
        std::make_shared<GatherPartitionFunctionSpec>(),
        std::move(outputType),
        std::move(source));
  }

  static std::shared_ptr<PartitionedOutputNode>
  arbitrary(const PlanNodeId& id, RowTypePtr outputType, PlanNodePtr source) {
    std::vector<TypedExprPtr> noKeys;
    return std::make_shared<PartitionedOutputNode>(
        id,
        Kind::kArbitrary,
        noKeys,
        1,
        false,
        std::make_shared<GatherPartitionFunctionSpec>(),
        std::move(outputType),
        std::move(source));
  }

  static std::shared_ptr<PartitionedOutputNode>
  single(const PlanNodeId& id, RowTypePtr outputType, PlanNodePtr source) {
    std::vector<TypedExprPtr> noKeys;
    return std::make_shared<PartitionedOutputNode>(
        id,
        Kind::kPartitioned,
        noKeys,
        1,
        false,
        std::make_shared<GatherPartitionFunctionSpec>(),
        std::move(outputType),
        std::move(source));
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& inputType() const {
    return sources_[0]->outputType();
  }

  const std::vector<TypedExprPtr>& keys() const {
    return keys_;
  }

  int numPartitions() const {
    return numPartitions_;
  }

  bool isPartitioned() const {
    return kind_ == Kind::kPartitioned;
  }

  bool isBroadcast() const {
    return kind_ == Kind::kBroadcast;
  }

  bool isArbitrary() const {
    return kind_ == Kind::kArbitrary;
  }

  Kind kind() const {
    return kind_;
  }

  /// Returns true if an arbitrary row and all rows with null keys must be
  /// replicated to all destinations. This is used to ensure correct results for
  /// anti-join which requires all nodes to know whether combined build side is
  /// empty and whether it has any entry with null join key.
  bool isReplicateNullsAndAny() const {
    return replicateNullsAndAny_;
  }

  const PartitionFunctionSpecPtr& partitionFunctionSpecPtr() const {
    return partitionFunctionSpec_;
  }

  const PartitionFunctionSpec& partitionFunctionSpec() const {
    return *partitionFunctionSpec_;
  }

  std::string_view name() const override {
    return "PartitionedOutput";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const Kind kind_;
  const std::vector<PlanNodePtr> sources_;
  const std::vector<TypedExprPtr> keys_;
  const int numPartitions_;
  const bool replicateNullsAndAny_;
  const PartitionFunctionSpecPtr partitionFunctionSpec_;
  const RowTypePtr outputType_;
};

FOLLY_ALWAYS_INLINE std::ostream& operator<<(
    std::ostream& out,
    const PartitionedOutputNode::Kind kind) {
  return out << PartitionedOutputNode::kindString(kind);
}

enum class JoinType {
  // For each row on the left, find all matching rows on the right and return
  // all combinations.
  kInner,
  // For each row on the left, find all matching rows on the right and return
  // all combinations. In addition, return all rows from the left that have no
  // match on the right with right-side columns filled with nulls.
  kLeft,
  // Opposite of kLeft. For each row on the right, find all matching rows on the
  // left and return all combinations. In addition, return all rows from the
  // right that have no match on the left with left-side columns filled with
  // nulls.
  kRight,
  // A "union" of kLeft and kRight. For each row on the left, find all matching
  // rows on the right and return all combinations. In addition, return all rows
  // from the left that have no
  // match on the right with right-side columns filled with nulls. Also, return
  // all rows from the
  // right that have no match on the left with left-side columns filled with
  // nulls.
  kFull,
  // Return a subset of rows from the left side which have a match on the right
  // side. For this join type, cardinality of the output is less than or equal
  // to the cardinality of the left side.
  kLeftSemiFilter,
  // Return each row from the left side with a boolean flag indicating whether
  // there exists a match on the right side. For this join type, cardinality of
  // the output equals the cardinality of the left side.
  //
  // The handling of the rows with nulls in the join key depends on the
  // 'nullAware' boolean specified separately.
  //
  // Null-aware join follows IN semantic. Regular join follows EXISTS semantic.
  kLeftSemiProject,
  // Opposite of kLeftSemiFilter. Return a subset of rows from the right side
  // which have a match on the left side. For this join type, cardinality of the
  // output is less than or equal to the cardinality of the right side.
  kRightSemiFilter,
  // Opposite of kLeftSemiProject. Return each row from the right side with a
  // boolean flag indicating whether there exists a match on the left side. For
  // this join type, cardinality of the output equals the cardinality of the
  // right side.
  //
  // The handling of the rows with nulls in the join key depends on the
  // 'nullAware' boolean specified separately.
  //
  // Null-aware join follows IN semantic. Regular join follows EXISTS semantic.
  kRightSemiProject,
  // Deprecated. TODO Remove after Prestissimo is updated.
  // Return each row from the left side which has no match on the right side.
  // The handling of the rows with nulls in the join key follows NOT IN
  // semantic:
  // (1) return empty result if the right side contains a record with a null in
  // the join key;
  // (2) return left-side row with null in the join key only when
  // the right side is empty.
  kNullAwareAnti,
  // Return each row from the left side which has no match on the right side.
  // The handling of the rows with nulls in the join key depends on the
  // 'nullAware' boolean specified separately.
  //
  // Null-aware join follows NOT IN semantic:
  // (1) return empty result if the right side contains a record with a null in
  // the join key;
  // (2) return left-side row with null in the join key only when
  // the right side is empty.
  //
  // Regular anti join follows NOT EXISTS semantic:
  // (1) ignore right-side rows with nulls in the join keys;
  // (2) unconditionally return left side rows with nulls in the join keys.
  kAnti,
};

const char* joinTypeName(JoinType joinType);

JoinType joinTypeFromName(const std::string& name);

inline bool isInnerJoin(JoinType joinType) {
  return joinType == JoinType::kInner;
}

inline bool isLeftJoin(JoinType joinType) {
  return joinType == JoinType::kLeft;
}

inline bool isRightJoin(JoinType joinType) {
  return joinType == JoinType::kRight;
}

inline bool isFullJoin(JoinType joinType) {
  return joinType == JoinType::kFull;
}

inline bool isLeftSemiFilterJoin(JoinType joinType) {
  return joinType == JoinType::kLeftSemiFilter;
}

inline bool isLeftSemiProjectJoin(JoinType joinType) {
  return joinType == JoinType::kLeftSemiProject;
}

inline bool isRightSemiFilterJoin(JoinType joinType) {
  return joinType == JoinType::kRightSemiFilter;
}

inline bool isRightSemiProjectJoin(JoinType joinType) {
  return joinType == JoinType::kRightSemiProject;
}

inline bool isAntiJoin(JoinType joinType) {
  return joinType == JoinType::kAnti;
}

inline bool isNullAwareSupported(core::JoinType joinType) {
  return joinType == JoinType::kAnti ||
      joinType == JoinType::kLeftSemiProject ||
      joinType == JoinType::kRightSemiProject;
}

/// Abstract class representing inner/outer/semi/anti joins. Used as a base
/// class for specific join implementations, e.g. hash and merge joins.
class AbstractJoinNode : public PlanNode {
 public:
  AbstractJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      const std::vector<FieldAccessTypedExprPtr>& leftKeys,
      const std::vector<FieldAccessTypedExprPtr>& rightKeys,
      TypedExprPtr filter,
      PlanNodePtr left,
      PlanNodePtr right,
      RowTypePtr outputType);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  JoinType joinType() const {
    return joinType_;
  }

  bool isInnerJoin() const {
    return joinType_ == JoinType::kInner;
  }

  bool isLeftJoin() const {
    return joinType_ == JoinType::kLeft;
  }

  bool isRightJoin() const {
    return joinType_ == JoinType::kRight;
  }

  bool isFullJoin() const {
    return joinType_ == JoinType::kFull;
  }

  bool isLeftSemiFilterJoin() const {
    return joinType_ == JoinType::kLeftSemiFilter;
  }

  bool isLeftSemiProjectJoin() const {
    return joinType_ == JoinType::kLeftSemiProject;
  }

  bool isRightSemiFilterJoin() const {
    return joinType_ == JoinType::kRightSemiFilter;
  }

  bool isRightSemiProjectJoin() const {
    return joinType_ == JoinType::kRightSemiProject;
  }

  bool isAntiJoin() const {
    return joinType_ == JoinType::kAnti;
  }

  const std::vector<FieldAccessTypedExprPtr>& leftKeys() const {
    return leftKeys_;
  }

  const std::vector<FieldAccessTypedExprPtr>& rightKeys() const {
    return rightKeys_;
  }

  const TypedExprPtr& filter() const {
    return filter_;
  }

 protected:
  void addDetails(std::stringstream& stream) const override;

  folly::dynamic serializeBase() const;

  const JoinType joinType_;
  const std::vector<FieldAccessTypedExprPtr> leftKeys_;
  const std::vector<FieldAccessTypedExprPtr> rightKeys_;
  // Optional join filter, nullptr if absent. This is applied to
  // join hits and if this is false, the hit turns into a miss, which
  // has a special meaning for outer joins. For inner joins, this is
  // equivalent to a Filter above the join.
  const TypedExprPtr filter_;
  std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;
};

/// Represents inner/outer/semi/anti hash joins. Translates to an
/// exec::HashBuild and exec::HashProbe. A separate pipeline is produced for the
/// build side when generating exec::Operators.
///
/// 'nullAware' boolean applies to semi and anti joins. When true, the join
/// semantic is IN / NOT IN. When false, the join semantic is EXISTS / NOT
/// EXISTS.
class HashJoinNode : public AbstractJoinNode {
 public:
  HashJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      bool nullAware,
      const std::vector<FieldAccessTypedExprPtr>& leftKeys,
      const std::vector<FieldAccessTypedExprPtr>& rightKeys,
      TypedExprPtr filter,
      PlanNodePtr left,
      PlanNodePtr right,
      RowTypePtr outputType,
      bool useHashTableCache = false,
      bool joinHasNullKeys = false,
      std::shared_ptr<OpaqueHashTable> reusableHashTable = nullptr)
      : AbstractJoinNode(
            id,
            joinType,
            leftKeys,
            rightKeys,
            std::move(filter),
            std::move(left),
            std::move(right),
            std::move(outputType)),
        nullAware_{nullAware},
        useHashTableCache_{useHashTableCache},
        joinHasNullKeys_{joinHasNullKeys},
        reusableHashTable_(std::move(reusableHashTable)) {
    if (nullAware) {
      BOLT_USER_CHECK(
          isNullAwareSupported(joinType),
          "Null-aware flag is supported only for semi and anti joins");
      BOLT_USER_CHECK_EQ(
          1, leftKeys_.size(), "Null-aware joins allow only one join key");

      if (filter_) {
        BOLT_USER_CHECK(
            !isRightSemiProjectJoin(),
            "Null-aware right semi project join doesn't support extra filter");
      }
    }
  }

#ifdef BOLT_ENABLE_BACKWARD_COMPATIBILITY
  HashJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      const std::vector<FieldAccessTypedExprPtr>& leftKeys,
      const std::vector<FieldAccessTypedExprPtr>& rightKeys,
      TypedExprPtr filter,
      PlanNodePtr left,
      PlanNodePtr right,
      const RowTypePtr outputType)
      : HashJoinNode(
            id,
            joinType == JoinType::kNullAwareAnti ? JoinType::kAnti : joinType,
            joinType == JoinType::kNullAwareAnti ? true : false,
            leftKeys,
            rightKeys,
            filter,
            left,
            right,
            outputType) {}
#endif

  std::string_view name() const override {
    return "HashJoin";
  }

  void setSource(size_t pos, std::shared_ptr<const PlanNode> newNode) {
    sources_[pos] = newNode;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    // Cached hash tables are shared across tasks; clearing one after probe
    // would corrupt the cache for subsequent tasks.
    if (useHashTableCache_ || reusableHashTable_ != nullptr) {
      return false;
    }
    // Null-aware anti and left semi project joins with a filter require
    // evaluating null-key probe rows against all build-side rows, which is not
    // supported under spilling.
    return !((isAntiJoin() || isLeftSemiProjectJoin()) && nullAware_ &&
             filter() != nullptr) &&
        queryConfig.joinSpillEnabled();
  }

  bool isNullAware() const {
    return nullAware_;
  }

  /// Returns whether hash table caching is enabled for broadcast joins.
  /// Only used by Presto-on-Spark.
  bool useHashTableCache() const {
    return useHashTableCache_;
  }

  bool joinHasNullKeys() const {
    return joinHasNullKeys_;
  }

  std::shared_ptr<OpaqueHashTable> reusableHashTable() const {
    return reusableHashTable_;
  }

  /// For tests only.
  void setReusableHashTable(
      std::shared_ptr<OpaqueHashTable> reusableHashTable) const {
    reusableHashTable_ = std::move(reusableHashTable);
    useHashTableCache_ = true;
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const bool nullAware_;
  mutable bool useHashTableCache_;
  const bool joinHasNullKeys_;
  mutable std::shared_ptr<OpaqueHashTable> reusableHashTable_;
};

/// Represents inner/outer/semi/anti merge joins. Translates to an
/// exec::MergeJoin operator. Assumes that both left and right input data is
/// sorted on the join keys. A separate pipeline that puts its output into
/// exec::MergeJoinSource is produced for the right side when generating
/// exec::Operators.
class MergeJoinNode : public AbstractJoinNode {
 public:
  MergeJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      const std::vector<FieldAccessTypedExprPtr>& leftKeys,
      const std::vector<FieldAccessTypedExprPtr>& rightKeys,
      TypedExprPtr filter,
      PlanNodePtr left,
      PlanNodePtr right,
      RowTypePtr outputType);

  std::string_view name() const override {
    return "MergeJoin";
  }

  folly::dynamic serialize() const override;

  /// Returns true if the merge join supports this join type, otherwise false.
  static bool isSupported(JoinType joinType);

  static PlanNodePtr create(const folly::dynamic& obj, void* context);
};

/// Represents index lookup join. Translates to an exec::IndexLookupJoin
/// operator. Assumes the right input is a table scan source node that provides
/// indexed table lookup for the left input with the specified join keys and
/// conditions. The join keys must be a prefix of the index columns of the
/// lookup table. Each join condition must use columns from both sides. For the
/// right side, it can only use one index column. Each index column can either
/// be a join key or a join condition once. The table scan node of the right
/// input is translated to a connector::IndexSource within
/// exec::IndexLookupJoin. Only INNER and LEFT joins are supported.
///
/// Take the following query for example, t is left table, r is the right table
/// with indexed columns. 'sid' is the join keys. 'u.event_type in t.event_list'
/// is the join condition.
///
/// SELECT t.sid, t.day_ts, u.event_type
/// FROM t LEFT JOIN u
/// ON t.sid = u.sid
///  AND contains(t.event_list, u.event_type)
///  AND t.ds BETWEEN '2024-01-01' AND '2024-01-07'
///
/// Here,
/// - 'joinType' is JoinType::kLeft
/// - 'left' describes scan of t with a filter on 'ds':t.ds BETWEEN '2024-01-01'
///    AND '2024-01-07'
/// - 'right' describes indexed table 'u' with ndex keys sid, event_type(and
///    maybe some more)
/// - 'leftKeys' is a list of one key 't.sid'
/// - 'rightKeys' is a list of one key 'u.sid'
/// - 'joinConditions' is a list of one expression: contains(t.event_list,
///    u.event_type)
/// - 'outputType' contains 3 columns : t.sid, t.day_ts, u.event_type
///
class IndexLookupJoinNode : public AbstractJoinNode {
 public:
  /// @param joinType Specifies the lookup join type. Only INNER and LEFT joins
  /// are supported.
  IndexLookupJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      const std::vector<FieldAccessTypedExprPtr>& leftKeys,
      const std::vector<FieldAccessTypedExprPtr>& rightKeys,
      const std::vector<TypedExprPtr>& joinConditions,
      PlanNodePtr left,
      TableScanNodePtr right,
      RowTypePtr outputType)
      : AbstractJoinNode(
            id,
            joinType,
            leftKeys,
            rightKeys,
            /*filter=*/nullptr,
            std::move(left),
            right,
            outputType),
        lookupSourceNode_(std::move(right)),
        joinConditions_(joinConditions) {
    BOLT_USER_CHECK(
        !leftKeys.empty(),
        "The lookup join node requires at least one join key");
    BOLT_USER_CHECK_EQ(
        leftKeys_.size(),
        rightKeys_.size(),
        "The lookup join node requires same number of join keys on left and right sides");
    // TODO: add check that (1) 'rightKeys_' form an index prefix. each of
    // 'joinConditions_' uses columns from both sides and uses exactly one index
    // column from the right side.
    BOLT_USER_CHECK(
        lookupSourceNode_->tableHandle()->supportsIndexLookup(),
        "The lookup table handle {} from connector {} doesn't support index lookup",
        lookupSourceNode_->tableHandle()->name(),
        lookupSourceNode_->tableHandle()->connectorId());
    BOLT_USER_CHECK(
        isSupported(joinType_),
        "Unsupported index lookup join type {}",
        joinTypeName(joinType_));
  }

  const TableScanNodePtr& lookupSource() const {
    return lookupSourceNode_;
  }

  const std::vector<TypedExprPtr>& joinConditions() const {
    return joinConditions_;
  }

  std::string_view name() const override {
    return "IndexLookupJoin";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

  /// Returns true if the lookup join supports this join type, otherwise false.
  static bool isSupported(JoinType joinType);

 private:
  void addDetails(std::stringstream& stream) const override;

  const TableScanNodePtr lookupSourceNode_;

  const std::vector<TypedExprPtr> joinConditions_;
};

/// Represents inner/outer nested loop joins. Translates to an
/// exec::NestedLoopJoinProbe and exec::NestedLoopJoinBuild. A separate pipeline
/// is produced for the build side when generating exec::Operators.
///
/// Nested loop join supports both equal and non-equal joins. Expressions
/// specified in joinCondition are evaluated on every combination of left/right
/// tuple, to emit result. Results are emitted following the same input order of
/// probe rows for inner and left joins, for each thread of execution.
///
/// To create Cartesian product of the left/right's output, use the constructor
/// without `joinType` and `joinCondition` parameter.
class NestedLoopJoinNode : public PlanNode {
 public:
  NestedLoopJoinNode(
      const PlanNodeId& id,
      JoinType joinType,
      TypedExprPtr joinCondition,
      PlanNodePtr left,
      PlanNodePtr right,
      RowTypePtr outputType);

  NestedLoopJoinNode(
      const PlanNodeId& id,
      PlanNodePtr left,
      PlanNodePtr right,
      RowTypePtr outputType);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  std::string_view name() const override {
    return "NestedLoopJoin";
  }

  const TypedExprPtr& joinCondition() const {
    return joinCondition_;
  }

  JoinType joinType() const {
    return joinType_;
  }

  folly::dynamic serialize() const override;

  /// If nested loop join supports this join type.
  static bool isSupported(JoinType joinType);

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const JoinType joinType_;
  const TypedExprPtr joinCondition_;
  const std::vector<PlanNodePtr> sources_;
  const RowTypePtr outputType_;
};

// Represents the 'SortBy' node in the plan.
#if defined BOLT_HAS_CUDF && BOLT_HAS_CUDF == 1
class OrderByNode : public PlanNode, public bolt::cudf::CudfEnable {
#else
class OrderByNode : public PlanNode {
#endif
 public:
  OrderByNode(
      const PlanNodeId& id,
      const std::vector<FieldAccessTypedExprPtr>& sortingKeys,
      const std::vector<SortOrder>& sortingOrders,
      bool isPartial,
      const PlanNodePtr& source,
      const bool sorted = false)
      : PlanNode(id),
        sortingKeys_(sortingKeys),
        sortingOrders_(sortingOrders),
        isPartial_(isPartial),
        sources_{source} {
    BOLT_USER_CHECK(!sortingKeys.empty(), "OrderBy must specify sorting keys");
    BOLT_USER_CHECK_EQ(
        sortingKeys.size(),
        sortingOrders.size(),
        "Number of sorting keys and sorting orders in OrderBy must be the same");
    // Reject duplicate sorting keys.
    std::unordered_set<std::string> uniqueKeys;
    for (const auto& sortKey : sortingKeys) {
      BOLT_USER_CHECK_NOT_NULL(sortKey, "Sorting key cannot be null");
      BOLT_USER_CHECK(
          uniqueKeys.insert(sortKey->name()).second,
          "Duplicate sorting keys are not allowed: {}",
          sortKey->name());
    }
  }

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return queryConfig.orderBySpillEnabled();
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  // True if this node only sorts a portion of the final result. If it is
  // true, a local merge or merge exchange is required to merge the sorted
  // runs.
  bool isPartial() const {
    return isPartial_;
  }

  std::string_view name() const override {
    return "OrderBy";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;
  const bool isPartial_;
  const std::vector<PlanNodePtr> sources_;
};

// Represents the 'LocalShuffle' node in the plan.
class LocalShuffleNode : public PlanNode {
 public:
  LocalShuffleNode(
      const PlanNodeId& id,
      int64_t seed,
      const PlanNodePtr& source)
      : PlanNode(id), seed_(seed), sources_{source} {}

  bool canSpill(const QueryConfig& queryConfig) const override {
    return queryConfig.orderBySpillEnabled();
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  int64_t seed() const {
    return seed_;
  }

  std::string_view name() const override {
    return "LocalShuffle";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;
  const int64_t seed_;

  const std::vector<PlanNodePtr> sources_;
};

class TopNNode : public PlanNode {
 public:
  TopNNode(
      const PlanNodeId& id,
      const std::vector<FieldAccessTypedExprPtr>& sortingKeys,
      const std::vector<SortOrder>& sortingOrders,
      int32_t count,
      bool isPartial,
      const PlanNodePtr& source);

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  int32_t count() const {
    return count_;
  }

  bool isPartial() const {
    return isPartial_;
  }

  std::string_view name() const override {
    return "TopN";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;
  const int32_t count_;
  const bool isPartial_;
  const std::vector<PlanNodePtr> sources_;
};

class LimitNode : public PlanNode {
 public:
  // @param isPartial Boolean indicating whether Limit node generates partial
  // results on local workers or finalizes the partial results from `PARTIAL`
  // nodes.
  LimitNode(
      const PlanNodeId& id,
      int64_t offset,
      int64_t count,
      bool isPartial,
      const PlanNodePtr& source)
      : PlanNode(id),
        offset_(offset),
        count_(count),
        isPartial_(isPartial),
        sources_{source} {
    BOLT_CHECK_GT(
        count,
        0,
        "Limit must specify greater than zero number of rows to keep");
  }

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  int64_t offset() const {
    return offset_;
  }

  int64_t count() const {
    return count_;
  }

  bool isPartial() const {
    return isPartial_;
  }

  std::string_view name() const override {
    return "Limit";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const int64_t offset_;
  const int64_t count_;
  const bool isPartial_;
  const std::vector<PlanNodePtr> sources_;
};

/// Expands arrays and maps into separate columns. Arrays are expanded into a
/// single column, and maps are expanded into two columns (key, value). Can be
/// used to expand multiple columns. In this case will produce as many rows as
/// the highest cardinality array or map (the other columns are padded with
/// nulls). Optionally can produce an ordinality column that specifies the row
/// number starting with 1.
class UnnestNode : public PlanNode {
 public:
  /// @param replicateVariables Inputs that are projected as is
  /// @param unnestVariables Inputs that are unnested. Must be of type ARRAY or
  /// MAP.
  /// @param unnestNames Names to use for unnested outputs: one name for each
  /// array (element); two names for each map (key and value). The output names
  /// must appear in the same order as unnestVariables.
  /// @param ordinalityName Optional name for the ordinality columns. If not
  /// present, ordinality column is not produced.
  UnnestNode(
      const PlanNodeId& id,
      std::vector<FieldAccessTypedExprPtr> replicateVariables,
      std::vector<FieldAccessTypedExprPtr> unnestVariables,
      const std::vector<std::string>& unnestNames,
      const std::optional<std::string>& ordinalityName,
      const PlanNodePtr& source);

  /// The order of columns in the output is: replicated columns (in the order
  /// specified), unnested columns (in the order specified, for maps: key comes
  /// before value), optional ordinality column.
  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<FieldAccessTypedExprPtr>& replicateVariables() const {
    return replicateVariables_;
  }

  const std::vector<FieldAccessTypedExprPtr>& unnestVariables() const {
    return unnestVariables_;
  }

  bool withOrdinality() const {
    return withOrdinality_;
  }

  std::string_view name() const override {
    return "Unnest";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> replicateVariables_;
  const std::vector<FieldAccessTypedExprPtr> unnestVariables_;
  const bool withOrdinality_;
  const std::vector<PlanNodePtr> sources_;
  RowTypePtr outputType_;
};

/// Checks that input contains at most one row. Return that row as is. If input
/// is empty, returns a single row with all values set to null. If input
/// contains more than one row raises an exception.
///
/// This plan node is used in query plans that use non-correlated sub-queries.
class EnforceSingleRowNode : public PlanNode {
 public:
  EnforceSingleRowNode(const PlanNodeId& id, PlanNodePtr source)
      : PlanNode(id), sources_{std::move(source)} {}

  const RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  std::string_view name() const override {
    return "EnforceSingleRow";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<PlanNodePtr> sources_;
};

/// Adds a new column named `idName` at the end of the input columns
/// with unique int64_t value per input row.
///
/// 64-bit unique id is built in following way:
///  - first 24 bits - task unique id
///  - next 40 bits - operator counter value
///
/// The task unique id is added to ensure the generated id is unique
/// across all the nodes executing the same query stage in a distributed
/// query execution.
class AssignUniqueIdNode : public PlanNode {
 public:
  AssignUniqueIdNode(
      const PlanNodeId& id,
      const std::string& idName,
      const int32_t taskUniqueId,
      PlanNodePtr source);

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  std::string_view name() const override {
    return "AssignUniqueId";
  }

  int32_t taskUniqueId() const {
    return taskUniqueId_;
  }

  const std::shared_ptr<std::atomic_int64_t>& uniqueIdCounter() const {
    return uniqueIdCounter_;
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const int32_t taskUniqueId_;
  const std::vector<PlanNodePtr> sources_;
  RowTypePtr outputType_;
  std::shared_ptr<std::atomic_int64_t> uniqueIdCounter_;
};

/// PlanNode used for evaluating Sql window functions.
/// All window functions evaluated in the operator have the same
/// window spec (partition keys + order columns).
/// If no partition keys are specified, then all input rows
/// are considered to be in a single partition.
/// If no order by columns are specified, then the input rows order
/// is non-deterministic.
/// Each window function also has a frame which specifies the sliding
/// window over which it is computed. The frame
/// could be RANGE (based on peers which are all rows with the same
/// ORDER BY value) or ROWS (position based).
/// The frame bound types are CURRENT_ROW, (expression or UNBOUNDED)
/// ROWS_PRECEDING and (expression or UNBOUNDED) ROWS_FOLLOWING.
/// The WindowNode has one passthrough output column for each input
/// column followed by the results of the window functions.
class WindowNode : public PlanNode {
 public:
  enum class WindowType { kRange, kRows };

  static const char* windowTypeName(WindowType type);

  static WindowType windowTypeFromName(const std::string& name);

  enum class BoundType {
    kUnboundedPreceding,
    kPreceding,
    kCurrentRow,
    kFollowing,
    kUnboundedFollowing
  };

  static const char* boundTypeName(BoundType type);

  static BoundType boundTypeFromName(const std::string& name);

  /// Window frames can be ROW or RANGE type.
  /// Frame bounds can be CURRENT ROW, UNBOUNDED PRECEDING(FOLLOWING)
  /// and k PRECEDING(FOLLOWING). K could be a constant or column.
  ///
  /// k has to be of integer or bigint type.
  struct Frame {
    WindowType type;
    BoundType startType;
    TypedExprPtr startValue;
    BoundType endType;
    TypedExprPtr endValue;

    folly::dynamic serialize() const;

    static Frame deserialize(const folly::dynamic& obj);
  };

  struct Function {
    CallTypedExprPtr functionCall;
    Frame frame;
    bool ignoreNulls;

    folly::dynamic serialize() const;

    static Function deserialize(const folly::dynamic& obj);
  };

  /// @param windowColumnNames specifies the output column
  /// names for each window function column. So
  /// windowColumnNames.length() = windowFunctions.length().
  WindowNode(
      PlanNodeId id,
      std::vector<FieldAccessTypedExprPtr> partitionKeys,
      std::vector<FieldAccessTypedExprPtr> sortingKeys,
      std::vector<SortOrder> sortingOrders,
      std::vector<std::string> windowColumnNames,
      std::vector<Function> windowFunctions,
      bool inputsSorted,
      int followedTopNum,
      PlanNodePtr source);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  /// The outputType is the concatenation of the input columns
  /// with the output columns of each window function.
  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return queryConfig.windowSpillEnabled();
  }

  const RowTypePtr& inputType() const {
    return sources_[0]->outputType();
  }

  const std::vector<FieldAccessTypedExprPtr>& partitionKeys() const {
    return partitionKeys_;
  }

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  const std::vector<Function>& windowFunctions() const {
    return windowFunctions_;
  }

  bool inputsSorted() const {
    return inputsSorted_;
  }

  const int followedTopNum() const {
    return followedTopNum_;
  }

  std::string_view name() const override {
    return "Window";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> partitionKeys_;

  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;

  const std::vector<Function> windowFunctions_;

  const bool inputsSorted_;

  const int followedTopNum_;

  const std::vector<PlanNodePtr> sources_;

  const RowTypePtr outputType_;
};

/// Optimized version of a WindowNode for a single row_number function with an
/// optional limit and no sorting.
/// The output of this node contains all input columns followed by an optional
/// 'rowNumberColumnName' BIGINT column.
class RowNumberNode : public PlanNode {
 public:
  /// @param partitionKeys Partitioning keys. May be empty.
  /// @param rowNumberColumnName Optional name of the column containing row
  /// numbers. If not specified, the output doesn't include 'row number' column.
  /// This is used when computing partial results.
  /// @param limit Optional per-partition limit. If specified, the number of
  /// rows produced by this node will not exceed this value for any given
  /// partition. Extra rows will be dropped.
  RowNumberNode(
      PlanNodeId id,
      std::vector<FieldAccessTypedExprPtr> partitionKeys,
      const std::optional<std::string>& rowNumberColumnName,
      std::optional<int32_t> limit,
      PlanNodePtr source);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return !partitionKeys_.empty() && queryConfig.rowNumberSpillEnabled();
  }

  const std::vector<FieldAccessTypedExprPtr>& partitionKeys() const {
    return partitionKeys_;
  }

  std::optional<int32_t> limit() const {
    return limit_;
  }

  bool generateRowNumber() const {
    return outputType_->size() > sources_[0]->outputType()->size();
  }

  std::string_view name() const override {
    return "RowNumber";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> partitionKeys_;

  const std::optional<int32_t> limit_;

  const std::vector<PlanNodePtr> sources_;

  const RowTypePtr outputType_;
};

/// The MarkDistinct operator marks unique rows based on distinctKeys.
/// The result is put in a new markerName column alongside the original input.
/// @param markerName Name of the output mask channel.
/// @param distinctKeys Names of grouping keys.
/// column.
class MarkDistinctNode : public PlanNode {
 public:
  MarkDistinctNode(
      PlanNodeId id,
      std::string markerName,
      std::vector<FieldAccessTypedExprPtr> distinctKeys,
      PlanNodePtr source);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  /// The outputType is the concatenation of the input columns and mask column.
  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  std::string_view name() const override {
    return "MarkDistinct";
  }

  const std::string& markerName() const {
    return markerName_;
  }

  const std::vector<FieldAccessTypedExprPtr>& distinctKeys() const {
    return distinctKeys_;
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::string markerName_;

  const std::vector<FieldAccessTypedExprPtr> distinctKeys_;

  const std::vector<PlanNodePtr> sources_;

  const RowTypePtr outputType_;
};

/// Optimized version of a WindowNode for a single row_number function with a
/// limit over sorted partitions.
/// The output of this node contains all input columns followed by an optional
/// 'rowNumberColumnName' BIGINT column.
class TopNRowNumberNode : public PlanNode {
 public:
  /// @param partitionKeys Partitioning keys. May be empty.
  /// @param sortingKeys Sorting keys. May not be empty and may not intersect
  /// with 'partitionKeys'.
  /// @param sortingOrders Sorting orders, one per sorting key.
  /// @param rowNumberColumnName Optional name of the column containing row
  /// numbers. If not specified, the output doesn't include 'row number' column.
  /// This is used when computing partial results.
  /// @param limit Per-partition limit. The number of
  /// rows produced by this node will not exceed this value for any given
  /// partition. Extra rows will be dropped.
  TopNRowNumberNode(
      PlanNodeId id,
      std::vector<FieldAccessTypedExprPtr> partitionKeys,
      std::vector<FieldAccessTypedExprPtr> sortingKeys,
      std::vector<SortOrder> sortingOrders,
      const std::optional<std::string>& rowNumberColumnName,
      int32_t limit,
      PlanNodePtr source);

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  bool canSpill(const QueryConfig& queryConfig) const override {
    return !partitionKeys_.empty() && queryConfig.topNRowNumberSpillEnabled();
  }

  const RowTypePtr& inputType() const {
    return sources_[0]->outputType();
  }

  const std::vector<FieldAccessTypedExprPtr>& partitionKeys() const {
    return partitionKeys_;
  }

  const std::vector<FieldAccessTypedExprPtr>& sortingKeys() const {
    return sortingKeys_;
  }

  const std::vector<SortOrder>& sortingOrders() const {
    return sortingOrders_;
  }

  int32_t limit() const {
    return limit_;
  }

  bool generateRowNumber() const {
    return outputType_->size() > sources_[0]->outputType()->size();
  }

  std::string_view name() const override {
    return "TopNRowNumber";
  }

  folly::dynamic serialize() const override;

  static PlanNodePtr create(const folly::dynamic& obj, void* context);

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> partitionKeys_;

  const std::vector<FieldAccessTypedExprPtr> sortingKeys_;
  const std::vector<SortOrder> sortingOrders_;

  const int32_t limit_;

  const std::vector<PlanNodePtr> sources_;

  const RowTypePtr outputType_;
};

class GeneratorNode : public PlanNode {
 public:
  GeneratorNode(
      const PlanNodeId& id,
      std::vector<FieldAccessTypedExprPtr>& replicateCols,
      CallTypedExprPtr& generateFunc,
      const std::vector<std::string>& generateNames,
      const std::optional<std::string>& ordinalityName,
      const PlanNodePtr& source,
      const bool isOuter = false);

  enum GeneratorType {
    Undefined = 0,
    Explode = 1,
    JsonTuple = 2,
  };

  void setGeneratorType(const std::string& funcName) {
    if (funcName == "explode" || funcName == "posexplode") {
      genType_ = GeneratorType::Explode;
    } else if (funcName == "json_tuple") {
      genType_ = GeneratorType::JsonTuple;
    } else {
      genType_ = GeneratorType::Undefined;
    }
  }

  const RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<PlanNodePtr>& sources() const override {
    return sources_;
  }

  const std::vector<FieldAccessTypedExprPtr>& replicateCols() const {
    return replicateCols_;
  }

  const CallTypedExprPtr& generateFunction() const {
    return generateFunc_;
  }

  bool withOrdinality() const {
    return withOrdinality_;
  }

  std::string_view name() const override {
    return "Generator";
  }

  const bool isOuter() const {
    return isOuter_;
  }

  bool isExplode() const {
    return genType_ == GeneratorType::Explode;
  }
  bool isJsonTuple() const {
    return genType_ == GeneratorType::JsonTuple;
  }

 private:
  void addDetails(std::stringstream& stream) const override;

  const std::vector<FieldAccessTypedExprPtr> replicateCols_;
  CallTypedExprPtr generateFunc_;
  const bool withOrdinality_;
  const std::vector<PlanNodePtr> sources_;
  RowTypePtr outputType_;
  const bool isOuter_;
  GeneratorType genType_;
};

} // namespace bytedance::bolt::core

template <>
struct fmt::formatter<bytedance::bolt::core::PartitionedOutputNode::Kind>
    : formatter<std::string> {
  auto format(
      bytedance::bolt::core::PartitionedOutputNode::Kind s,
      format_context& ctx) {
    return formatter<std::string>::format(
        bytedance::bolt::core::PartitionedOutputNode::kindString(s), ctx);
  }
};

template <>
struct fmt::formatter<bytedance::bolt::core::JoinType> : formatter<int> {
  auto format(bytedance::bolt::core::JoinType s, format_context& ctx) {
    return formatter<int>::format(static_cast<int>(s), ctx);
  }
};
