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

#include "HdfsReadFile.h"
#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include "bolt/external/hdfs/ArrowHdfsInternal.h"
namespace bytedance::bolt {

namespace {
constexpr uint64_t kMaxHdfsReadSize = std::numeric_limits<tSize>::max();
} // namespace

struct HdfsFile {
  filesystems::arrow::io::internal::LibHdfsShim* driver_;
  hdfsFS client_;
  hdfsFile handle_;

  HdfsFile() : driver_(nullptr), client_(nullptr), handle_(nullptr) {}
  ~HdfsFile() {
    if (handle_ && driver_->CloseFile(client_, handle_) == -1) {
      LOG(ERROR) << "Unable to close file, errno: " << errno;
    }
  }

  void open(
      filesystems::arrow::io::internal::LibHdfsShim* driver,
      hdfsFS client,
      const std::string& path,
      int bufferSize) {
    driver_ = driver;
    client_ = client;
    handle_ = driver->OpenFile(client, path.data(), O_RDONLY, bufferSize, 0, 0);
    BOLT_CHECK_NOT_NULL(
        handle_,
        "Unable to open file {}. got error: {}",
        path,
        driver_->GetLastExceptionRootCause());
  }

  void seek(uint64_t offset) const {
    BOLT_CHECK_EQ(
        driver_->Seek(client_, handle_, offset),
        0,
        "Cannot seek through HDFS file, error is : {}",
        driver_->GetLastExceptionRootCause());
  }

  tSize read(char* pos, tSize length) const {
    auto bytesRead = driver_->Read(client_, handle_, pos, length);
    BOLT_CHECK(bytesRead >= 0, "Read failure in HDFSReadFile::preadInternal.");
    return bytesRead;
  }
};

class HdfsReadFile::Impl {
 public:
  Impl(
      filesystems::arrow::io::internal::LibHdfsShim* driver,
      hdfsFS hdfs,
      const std::string_view path,
      int bufferSize,
      uint64_t fileSize)
      : driver_(driver),
        hdfsClient_(hdfs),
        filePath_(path),
        bufferSize_(bufferSize),
        fileSize_(fileSize) {
    if (fileSize_ == 0) {
      auto* fileInfo = driver_->GetPathInfo(hdfsClient_, filePath_.data());
      if (fileInfo == nullptr) {
        auto error = fmt::format(
            "FileNotFoundException: Path {} does not exist.", filePath_);
        auto errMsg = fmt::format(
            "Unable to get file path info for file: {}. got error: {}",
            filePath_,
            error);
        if (error.find("FileNotFoundException") != std::string::npos) {
          BOLT_FILE_NOT_FOUND_ERROR(errMsg);
        }
        BOLT_FAIL(errMsg);
      }
      fileSize_ = fileInfo->mSize;
      memoryUsage_ = fileInfo->mBlockSize;
      driver_->FreeFileInfo(fileInfo, 1);
    }
  }

  ~Impl() = default;

  void preadInternal(uint64_t offset, uint64_t length, char* pos) const {
    checkFileReadParameters(offset, length);
    if (!file_->handle_) {
      file_->open(driver_, hdfsClient_, filePath_, bufferSize_);
    }
    file_->seek(offset);
    uint64_t totalBytesRead = 0;
    while (totalBytesRead < length) {
      const auto readSize = std::min(length - totalBytesRead, kMaxHdfsReadSize);
      const auto bytesRead = file_->read(pos, static_cast<tSize>(readSize));
      BOLT_CHECK_GT(
          bytesRead,
          0,
          "Unexpected end of HDFS file at offset {}",
          offset + totalBytesRead);
      totalBytesRead += bytesRead;
      pos += bytesRead;
    }
  }

  std::string_view pread(uint64_t offset, uint64_t length, void* buf) const {
    preadInternal(offset, length, static_cast<char*>(buf));
    return {static_cast<char*>(buf), length};
  }

  std::string pread(uint64_t offset, uint64_t length) const {
    std::string result(length, 0);
    char* pos = result.data();
    preadInternal(offset, length, pos);
    return result;
  }

  uint64_t preadv(
      uint64_t offset,
      const std::vector<folly::Range<char*>>& buffers) const {
    if (offset >= size()) {
      return 0;
    }
    // Count gaps toward the span, but only up to the known end of the file.
    const auto available = size() - offset;
    uint64_t totalLength = 0;
    size_t numDataRanges = 0;
    char* singleRangeData = nullptr;
    uint64_t singleRangeOffset = 0;
    uint64_t singleRangeLength = 0;
    for (const auto& range : buffers) {
      const auto length =
          std::min<uint64_t>(range.size(), available - totalLength);
      if (range.data() != nullptr && length > 0) {
        ++numDataRanges;
        singleRangeData = range.data();
        singleRangeOffset = offset + totalLength;
        singleRangeLength = length;
      }
      totalLength += length;
      if (totalLength == available) {
        break;
      }
    }
    if (numDataRanges == 0) {
      return totalLength;
    }
    if (numDataRanges == 1) {
      preadInternal(singleRangeOffset, singleRangeLength, singleRangeData);
      return totalLength;
    }

    // HDFS has no scatter/gather read. For spans that fit in one HDFS request,
    // coalesce the reads; for larger spans, skip gaps and read directly
    // instead.
    std::unique_ptr<char[]> result;
    if (totalLength <= kMaxHdfsReadSize) {
      result.reset(new char[totalLength]);
      preadInternal(offset, totalLength, result.get());
    }
    uint64_t resultOffset = 0;
    for (const auto& range : buffers) {
      const auto length =
          std::min<uint64_t>(range.size(), totalLength - resultOffset);
      if (range.data() != nullptr && length > 0) {
        if (result) {
          memcpy(range.data(), result.get() + resultOffset, length);
        } else {
          preadInternal(offset + resultOffset, length, range.data());
        }
      }
      resultOffset += length;
      if (resultOffset == totalLength) {
        break;
      }
    }
    return totalLength;
  }

  uint64_t size() const {
    return fileSize_;
  }

  uint64_t memoryUsage() const {
    return memoryUsage_;
  }

  bool shouldCoalesce() const {
    return false;
  }

  std::string getName() const {
    return filePath_;
  }

  void checkFileReadParameters(uint64_t offset, uint64_t length) const {
    auto fileSize = size();
    auto endPoint = offset + length;
    BOLT_CHECK_GE(
        fileSize,
        endPoint,
        "Cannot read HDFS file beyond its size: {}, offset: {}, end point: {}",
        fileSize,
        offset,
        endPoint);
  }

 private:
  filesystems::arrow::io::internal::LibHdfsShim* driver_;
  hdfsFS hdfsClient_;
  std::string filePath_;
  int bufferSize_;
  uint64_t fileSize_;
  uint64_t memoryUsage_{0};
  folly::ThreadLocal<HdfsFile> file_;
};

HdfsReadFile::HdfsReadFile(
    filesystems::arrow::io::internal::LibHdfsShim* driver,
    hdfsFS hdfs,
    const std::string_view path,
    int bufferSize,
    uint64_t fileSize)
    : pImpl(std::make_unique<Impl>(driver, hdfs, path, bufferSize, fileSize)) {}

HdfsReadFile::~HdfsReadFile() = default;

std::string_view
HdfsReadFile::pread(uint64_t offset, uint64_t length, void* buf) const {
  return pImpl->pread(offset, length, buf);
}

std::string HdfsReadFile::pread(uint64_t offset, uint64_t length) const {
  return pImpl->pread(offset, length);
}

uint64_t HdfsReadFile::preadv(
    uint64_t offset,
    const std::vector<folly::Range<char*>>& buffers) const {
  return pImpl->preadv(offset, buffers);
}

uint64_t HdfsReadFile::size() const {
  return pImpl->size();
}

uint64_t HdfsReadFile::memoryUsage() const {
  return pImpl->memoryUsage();
}

bool HdfsReadFile::shouldCoalesce() const {
  return pImpl->shouldCoalesce();
}

std::string HdfsReadFile::getName() const {
  return pImpl->getName();
}

void HdfsReadFile::checkFileReadParameters(uint64_t offset, uint64_t length)
    const {
  pImpl->checkFileReadParameters(offset, length);
}

} // namespace bytedance::bolt
