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

#include "bolt/connectors/hive/storage_adapters/hdfs/HdfsReadFile.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <cstring>
#include <memory>
#include <string>
#include <vector>
#include "bolt/external/hdfs/ArrowHdfsInternal.h"

using namespace bytedance::bolt;
using bytedance::bolt::filesystems::arrow::io::internal::LibHdfsShim;

namespace {

struct FakeHdfsState {
  std::string data;
  hdfsFileInfo fileInfo{};
  tOffset position{0};
  tOffset lastSeekOffset{-1};
  uint64_t openCalls{0};
  uint64_t seekCalls{0};
  uint64_t readCalls{0};
  uint64_t readBytes{0};
};

hdfsFileInfo* fakeGetPathInfo(hdfsFS fs, const char* /*path*/) {
  auto* state = reinterpret_cast<FakeHdfsState*>(fs);
  return &state->fileInfo;
}

void fakeFreeFileInfo(hdfsFileInfo* /*fileInfo*/, int /*numEntries*/) {}

hdfsFile fakeOpenFile(
    hdfsFS fs,
    const char* /*path*/,
    int /*flags*/,
    int /*bufferSize*/,
    short /*replication*/,
    tSize /*blocksize*/) {
  auto* state = reinterpret_cast<FakeHdfsState*>(fs);
  ++state->openCalls;
  state->position = 0;
  return reinterpret_cast<hdfsFile>(state);
}

int fakeCloseFile(hdfsFS /*fs*/, hdfsFile /*file*/) {
  return 0;
}

int fakeSeek(hdfsFS fs, hdfsFile /*file*/, tOffset desiredPos) {
  auto* state = reinterpret_cast<FakeHdfsState*>(fs);
  ++state->seekCalls;
  state->lastSeekOffset = desiredPos;
  state->position = desiredPos;
  return 0;
}

tSize fakeRead(hdfsFS fs, hdfsFile /*file*/, void* buffer, tSize length) {
  auto* state = reinterpret_cast<FakeHdfsState*>(fs);
  const auto available =
      state->data.size() - static_cast<size_t>(state->position);
  const auto toRead = std::min<size_t>(length, available);
  if (toRead > 0) {
    std::memcpy(
        buffer,
        state->data.data() + static_cast<size_t>(state->position),
        toRead);
  }
  state->position += static_cast<tOffset>(toRead);
  ++state->readCalls;
  state->readBytes += toRead;
  return static_cast<tSize>(toRead);
}

char* fakeGetLastExceptionRootCause() {
  return const_cast<char*>("fake hdfs error");
}

LibHdfsShim& fakeShim() {
  static LibHdfsShim shim = [] {
    LibHdfsShim result;
    result.Initialize();
    result.hdfsGetPathInfo = fakeGetPathInfo;
    result.hdfsFreeFileInfo = fakeFreeFileInfo;
    result.hdfsOpenFile = fakeOpenFile;
    result.hdfsCloseFile = fakeCloseFile;
    result.hdfsSeek = fakeSeek;
    result.hdfsRead = fakeRead;
    result.hdfsGetLastExceptionRootCause = fakeGetLastExceptionRootCause;
    return result;
  }();
  return shim;
}

class HdfsReadFilePreadvTest : public testing::Test {
 protected:
  void SetUp() override {
    state_ = FakeHdfsState{};
    state_.data.resize(4096);
    for (size_t i = 0; i < state_.data.size(); ++i) {
      state_.data[i] = static_cast<char>('a' + (i % 26));
    }
    state_.fileInfo.mSize = state_.data.size();
    state_.fileInfo.mBlockSize = 4096;

    file_ = std::make_unique<HdfsReadFile>(
        &fakeShim(), reinterpret_cast<hdfsFS>(&state_), "/fake/file.parquet");
  }

  FakeHdfsState state_;
  std::unique_ptr<HdfsReadFile> file_;
};

TEST_F(HdfsReadFilePreadvTest, preadvReadsSpanOnceAndScatters) {
  char head[4];
  char middle[5];
  char tail[3];
  std::vector<folly::Range<char*>> buffers = {
      {head, sizeof(head)},
      {nullptr, 10},
      {middle, sizeof(middle)},
      {nullptr, 20},
      {tail, sizeof(tail)},
  };

  EXPECT_EQ(file_->preadv(100, buffers), 42);
  EXPECT_EQ(state_.seekCalls, 1);
  EXPECT_EQ(state_.readCalls, 1);
  EXPECT_EQ(state_.readBytes, 42);
  EXPECT_EQ(state_.lastSeekOffset, 100);
  EXPECT_EQ(std::string(head, sizeof(head)), state_.data.substr(100, 4));
  EXPECT_EQ(std::string(middle, sizeof(middle)), state_.data.substr(114, 5));
  EXPECT_EQ(std::string(tail, sizeof(tail)), state_.data.substr(139, 3));
}

TEST_F(HdfsReadFilePreadvTest, preadvSingleRangeSkipsGaps) {
  char out[9];
  std::vector<folly::Range<char*>> buffers = {
      {nullptr, 7},
      {out, sizeof(out)},
      {nullptr, 5},
  };

  EXPECT_EQ(file_->preadv(20, buffers), 21);
  EXPECT_EQ(state_.seekCalls, 1);
  EXPECT_EQ(state_.lastSeekOffset, 27);
  EXPECT_EQ(state_.readCalls, 1);
  EXPECT_EQ(state_.readBytes, 9);
  EXPECT_EQ(std::string(out, sizeof(out)), state_.data.substr(27, 9));
}

TEST_F(HdfsReadFilePreadvTest, preadvAllGapsDoesNotRead) {
  std::vector<folly::Range<char*>> buffers = {
      {nullptr, 10},
      {nullptr, 5},
  };

  EXPECT_EQ(file_->preadv(0, buffers), 15);
  EXPECT_EQ(state_.openCalls, 0);
  EXPECT_EQ(state_.seekCalls, 0);
  EXPECT_EQ(state_.readCalls, 0);
}

TEST_F(HdfsReadFilePreadvTest, preadvEmptyBuffers) {
  std::vector<folly::Range<char*>> buffers;
  EXPECT_EQ(file_->preadv(0, buffers), 0);
  EXPECT_EQ(state_.openCalls, 0);
  EXPECT_EQ(state_.readCalls, 0);
}

TEST_F(HdfsReadFilePreadvTest, preadvRegionsToIOBufs) {
  std::vector<common::Region> regions = {
      {10, 5},
      {100, 3},
      {5, 2},
  };
  std::vector<folly::IOBuf> iobufs(regions.size());

  file_->preadv(regions, {iobufs.data(), iobufs.size()});

  for (size_t i = 0; i < regions.size(); ++i) {
    ASSERT_EQ(iobufs[i].length(), regions[i].length);
    EXPECT_EQ(
        std::string(
            reinterpret_cast<const char*>(iobufs[i].data()),
            iobufs[i].length()),
        state_.data.substr(regions[i].offset, regions[i].length));
  }
  EXPECT_EQ(state_.seekCalls, regions.size());
  EXPECT_EQ(state_.readCalls, regions.size());
}

} // namespace
