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
 *
 * Tests vectored reads with a fake HDFS shim.
 */

#include "bolt/connectors/hive/storage_adapters/hdfs/HdfsReadFile.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/external/hdfs/ArrowHdfsInternal.h"

using namespace bytedance::bolt;
using bytedance::bolt::filesystems::arrow::io::internal::LibHdfsShim;

namespace {

struct FakeHdfsState {
  std::string data;
  hdfsFileInfo fileInfo{};
  tOffset actualSize{0};
  tOffset position{0};
  tOffset lastSeekOffset{-1};
  bool returnedEof{false};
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
  state->returnedEof = false;
  return 0;
}

tSize fakeRead(hdfsFS fs, hdfsFile /*file*/, void* buffer, tSize length) {
  auto* state = reinterpret_cast<FakeHdfsState*>(fs);
  ++state->readCalls;
  if (length < 0 || state->returnedEof) {
    // Fail rather than hanging the test if the caller retries after EOF.
    return -1;
  }
  if (state->position >= state->actualSize) {
    state->returnedEof = true;
    return 0;
  }
  const auto position = static_cast<size_t>(state->position);
  const auto toRead =
      std::min<tOffset>(length, state->actualSize - state->position);
  // A large logical file may have a zero-filled tail without storing it.
  if (position < state->data.size()) {
    const auto fromData =
        std::min<size_t>(toRead, state->data.size() - position);
    std::memcpy(buffer, state->data.data() + position, fromData);
    std::memset(static_cast<char*>(buffer) + fromData, 0, toRead - fromData);
  } else {
    std::memset(buffer, 0, toRead);
  }
  state->position += toRead;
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
    state_.actualSize = state_.data.size();
    state_.fileInfo.mSize = state_.actualSize;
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
      {out, size_t{0}},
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

TEST_F(HdfsReadFilePreadvTest, preadvAtAndBeyondEofDoesNotRead) {
  char out = '?';
  std::vector<folly::Range<char*>> buffers = {{&out, 1}};

  EXPECT_EQ(file_->preadv(file_->size(), buffers), 0);
  EXPECT_EQ(file_->preadv(file_->size() + 1, buffers), 0);
  EXPECT_EQ(out, '?');
  EXPECT_EQ(state_.openCalls, 0);
  EXPECT_EQ(state_.readCalls, 0);
}

TEST_F(HdfsReadFilePreadvTest, preadvClampsSingleRangeAtEof) {
  char out[2] = {'?', '?'};
  std::vector<folly::Range<char*>> buffers = {{nullptr, 1}, {out, sizeof(out)}};

  EXPECT_EQ(file_->preadv(file_->size() - 2, buffers), 2);
  EXPECT_EQ(out[0], state_.data.back());
  EXPECT_EQ(out[1], '?');
  EXPECT_EQ(state_.lastSeekOffset, file_->size() - 1);
  EXPECT_EQ(state_.readBytes, 1);
}

TEST_F(HdfsReadFilePreadvTest, preadvClampsScatteredRangesAtEof) {
  char head = '?';
  char tail[3] = {'?', '?', '?'};
  char pastEof = '?';
  std::vector<folly::Range<char*>> buffers = {
      {&head, 1}, {nullptr, 3}, {tail, sizeof(tail)}, {&pastEof, 1}};
  const auto offset = file_->size() - 6;

  EXPECT_EQ(file_->preadv(offset, buffers), 6);
  EXPECT_EQ(head, state_.data[offset]);
  EXPECT_EQ(
      std::string(tail, sizeof(tail)), state_.data.substr(offset + 4) + '?');
  EXPECT_EQ(pastEof, '?');
  EXPECT_EQ(state_.readCalls, 1);
  EXPECT_EQ(state_.readBytes, 6);
}

TEST_F(HdfsReadFilePreadvTest, preadvFailsOnUnexpectedEof) {
  --state_.actualSize;
  char out[2];
  std::vector<folly::Range<char*>> buffers = {{out, sizeof(out)}};

  BOLT_ASSERT_THROW(
      file_->preadv(file_->size() - 2, buffers),
      "Unexpected end of HDFS file at offset 4095");
  EXPECT_EQ(state_.readCalls, 2);
  EXPECT_EQ(state_.readBytes, 1);
}

TEST_F(HdfsReadFilePreadvTest, preadvLargeSpanReadsOnlyDataRanges) {
  constexpr uint64_t kMaxReadSize = std::numeric_limits<tSize>::max();
  state_.actualSize = kMaxReadSize + 1;
  state_.fileInfo.mSize = state_.actualSize;
  HdfsReadFile file(
      &fakeShim(), reinterpret_cast<hdfsFS>(&state_), "/fake/large.parquet");
  char head = '?';
  char tail = '?';
  std::vector<folly::Range<char*>> buffers = {
      {&head, 1}, {nullptr, kMaxReadSize - 1}, {&tail, 1}};

  EXPECT_EQ(file.preadv(0, buffers), kMaxReadSize + 1);
  EXPECT_EQ(head, state_.data.front());
  EXPECT_EQ(tail, '\0');
  EXPECT_EQ(state_.seekCalls, 2);
  EXPECT_EQ(state_.lastSeekOffset, kMaxReadSize);
  EXPECT_EQ(state_.readCalls, 2);
  EXPECT_EQ(state_.readBytes, 2);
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
