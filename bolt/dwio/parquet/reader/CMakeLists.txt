# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.
# --------------------------------------------------------------------------
# Copyright (c) ByteDance Ltd. and/or its affiliates.
# SPDX-License-Identifier: Apache-2.0
#
# This file has been modified by ByteDance Ltd. and/or its affiliates on
# 2025-11-11.
#
# Original file was released under the Apache License 2.0,
# with the full license text available at:
#     http://www.apache.org/licenses/LICENSE-2.0
#
# This modified file is released under the same license.
# --------------------------------------------------------------------------

bolt_add_library(
  bolt_dwio_native_parquet_reader
  BooleanDecoder.cpp
  Decompression.cpp
  DictionaryFilter.cpp
  DictionaryFilterDecider.cpp
  DictionaryPageReader.cpp
  Metadata.cpp
  NestedStructureDecoder.cpp
  PageReader.cpp
  ParquetColumnReader.cpp
  ParquetData.cpp
  ParquetFooterCache.cpp
  ParquetReader.cpp
  ParquetReaderCast.cpp
  ParquetReaderUtil.cpp
  ParquetTypeWithId.cpp
  RepeatedColumnReader.cpp
  RleBpDecoder.cpp
  SchemaHelper.cpp
  Statistics.cpp
  StringColumnReader.cpp
  StructColumnReader.cpp
  VariantColumnReader.cpp
)

find_package(Arrow CONFIG REQUIRED)
target_link_libraries(
  bolt_dwio_native_parquet_reader
  bolt_dwio_parquet_thrift
  bolt_type
  bolt_dwio_common
  bolt_type
  bolt_dwio_parquet_encryption
  fmt::fmt
  arrow::arrow
  Snappy::snappy
  thrift::thrift
  zstd::libzstd_static
  protobuf::protobuf
  Folly::folly
)

if(${BOLT_BUILD_TESTING})
  add_library(bolt_dwio_native_parquet_reader_cli OBJECT ParquetReaderCli.cpp)

  target_link_libraries(
    bolt_dwio_native_parquet_reader_cli
    bolt_dwio_parquet_reader
    bolt_dwio_parquet_arrow_lib
    bolt_dwio_native_parquet_reader
    bolt_dwio_common
    bolt_hdfs
    GTest::gtest
  )
endif()
