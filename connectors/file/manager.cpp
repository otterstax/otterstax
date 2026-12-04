// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "manager.hpp"
#include "utility/logger.hpp"
#include "utility/tracy_profiler.hpp"
#include "utility/session.hpp"
#include "otterbrix/translators/input/parquet_to_chunk.hpp"
#include "otterbrix/translators/input/csv_to_chunk.hpp"
#include "otterbrix/translators/input/ndjson_to_chunk.hpp"
#include "otterbrix/translators/output/chunk_to_parquet.hpp"
#include "otterbrix/translators/output/chunk_to_csv.hpp"
#include "otterbrix/translators/output/chunk_to_ndjson.hpp"
#include "otterbrix/translators/error.hpp"

// Clash between otterbrix parser macros and Arrow headers
#undef DAY
#undef SECOND

// The stream overloads take a RandomAccessFile as the InputStream it derives
// from; that conversion needs the complete types.
#include <arrow/buffer.h>
#include <arrow/io/interfaces.h>
#include <arrow/io/compressed.h>
#include <arrow/io/file.h>
#include <arrow/util/compression.h>

#include "otterbrix/translators/arrow_memory_pool.hpp"

#include <algorithm>
#include <thread>

namespace conn::file {

namespace {

using chunk_run_t = std::pmr::vector<components::vector::data_chunk_t>;

// The compression a source's leading bytes name. Compressed bytes must never
// reach a format reader: a small gzip fed to the CSV reader crashed the server,
// and every other codec is refused rather than guessed at.
enum class compression_t : uint8_t { none, gzip, unsupported };

compression_t compression_of(const uint8_t* magic, int64_t size) {
    const auto starts = [&](std::initializer_list<uint8_t> bytes) {
        return size >= static_cast<int64_t>(bytes.size()) &&
               std::equal(bytes.begin(), bytes.end(), magic);
    };
    if (starts({0x1f, 0x8b})) {
        return compression_t::gzip;
    }
    if (starts({0x28, 0xb5, 0x2f, 0xfd}) || // zstd
        starts({0x42, 0x5a, 0x68}) ||       // bzip2 ("BZh")
        starts({0xfd, 0x37, 0x7a, 0x58, 0x5a, 0x00}) || // xz
        starts({0x04, 0x22, 0x4d, 0x18})) { // lz4 frame
        return compression_t::unsupported;
    }
    return compression_t::none;
}

// Sniff the source's first bytes without disturbing it: every load source is
// a RandomAccessFile (a local file, an S3 object's ranged-read stream). Arrow
// requires a Seek after ReadAt before any implicitly-positioned Read — the
// format readers do those — so the position is restored here.
core::result_wrapper_t<compression_t> sniff_compression(std::pmr::memory_resource* res,
                                                        const std::shared_ptr<arrow::io::RandomAccessFile>& source) {
    auto head = source->ReadAt(0, 6);
    if (!head.ok()) {
        return tsl::arrow_error(res, core::error_code_t::io_error, "FileManager::load_file: cannot read head",
                                head.status());
    }
    auto compression = compression_of((*head)->data(), (*head)->size());
    if (auto seeked = source->Seek(0); !seeked.ok()) {
        return tsl::arrow_error(res, core::error_code_t::io_error, "FileManager::load_file: cannot rewind", seeked);
    }
    return compression;
}

// Translate params.input (or, when unset, the file at params.path) into a run of
// chunks in the format resolved from params.format or, failing that, the path's
// extension. One random-access source serves every format; a gzip source is
// decompressed on the fly (CSV / NDJSON — parquet compresses internally and is
// refused), any other compression is a clean error.
core::result_wrapper_t<chunk_run_t> load_chunks(std::pmr::memory_resource* res, const FileLoadParams& params) {
    const auto format = resolve_format(params.format, params.path);
    if (format == FileFormat::Unknown) {
        return tsl::make_error(res,
                               core::error_code_t::invalid_parameter,
                               "FileManager::load_file: cannot determine format for: " + params.path);
    }

    std::shared_ptr<arrow::io::RandomAccessFile> source;
    if (params.input) {
        source = params.input.arrow();
    } else {
        auto opened = arrow::io::ReadableFile::Open(params.path, tsl::arrow_pool(res));
        if (!opened.ok()) {
            return tsl::arrow_error(res, core::error_code_t::io_error, "FileManager::load_file: cannot open file",
                                    opened.status());
        }
        source = *opened;
    }

    auto compression = sniff_compression(res, source);
    if (compression.has_error()) {
        return compression.convert_error<chunk_run_t>();
    }
    if (compression.value() == compression_t::unsupported) {
        return tsl::make_error(res,
                               core::error_code_t::bad_copy_file_format,
                               "FileManager::load_file: compressed input is not supported (only gzip): " + params.path);
    }
    if (compression.value() == compression_t::gzip) {
        if (format == FileFormat::Parquet) {
            return tsl::make_error(res,
                                   core::error_code_t::bad_copy_file_format,
                                   "FileManager::load_file: gzip-compressed parquet is not supported (parquet compresses "
                                   "internally): " + params.path);
        }
        auto codec = arrow::util::Codec::Create(arrow::Compression::GZIP);
        if (!codec.ok()) {
            return tsl::arrow_error(res, core::error_code_t::internal_error, "FileManager::load_file: gzip codec",
                                    codec.status());
        }
        auto inflated = arrow::io::CompressedInputStream::Make(codec->get(), source, tsl::arrow_pool(res));
        if (!inflated.ok()) {
            return tsl::arrow_error(res, core::error_code_t::bad_copy_file_format,
                                    "FileManager::load_file: gzip decompression failed", inflated.status());
        }
        if (format == FileFormat::CSV) {
            const char delim = params.csv_delimiter.empty() ? ',' : params.csv_delimiter[0];
            return tsl::csv_to_chunk(res, *inflated, delim, params.csv_header);
        }
        return tsl::ndjson_to_chunk(res, *inflated);
    }

    switch (format) {
        case FileFormat::Parquet:
            return tsl::parquet_to_chunk(res, source);
        case FileFormat::CSV: {
            const char delim = params.csv_delimiter.empty() ? ',' : params.csv_delimiter[0];
            return tsl::csv_to_chunk(res, source, delim, params.csv_header);
        }
        case FileFormat::NDJSON:
            return tsl::ndjson_to_chunk(res, source);
        case FileFormat::Unknown:
            break;
    }
    return tsl::make_error(res,
                           core::error_code_t::invalid_parameter,
                           "FileManager::load_file: cannot determine format for: " + params.path);
}

// Writes to `sink` when one is given (published by the caller), otherwise to a
// file at `path`, committed only on success (tsl::write_local_file).
core::result_wrapper_t<bool> write_chunks(std::pmr::memory_resource* res,
                                          FileFormat format,
                                          const chunk_run_t& chunks,
                                          const std::string& path,
                                          const tsl::output_stream_t& sink) {
    switch (format) {
        case FileFormat::Parquet:
            return sink ? tsl::chunk_to_parquet(res, chunks, sink.arrow()) : tsl::chunk_to_parquet(res, chunks, path);
        case FileFormat::CSV:
            return sink ? tsl::chunk_to_csv(res, chunks, sink.arrow()) : tsl::chunk_to_csv(res, chunks, path);
        case FileFormat::NDJSON:
            return sink ? tsl::chunk_to_ndjson(res, chunks, sink.arrow()) : tsl::chunk_to_ndjson(res, chunks, path);
        case FileFormat::Unknown:
            break;
    }
    return tsl::make_error(res, core::error_code_t::invalid_parameter, "FileManager::dump_file: unknown format");
}

} // namespace

FileManager::FileManager(std::pmr::memory_resource* res)
    : resource_(res)
    , log_(get_logger(logger_tag::FILE_MANAGER)) {
    assert(log_.is_valid());
    assert(res != nullptr);
}

std::pair<bool, actor_zeta::detail::enqueue_result>
FileManager::enqueue_impl(actor_zeta::mailbox::message_ptr msg) {
    std::lock_guard<std::mutex> guard(mutex_);
    current_behavior_ = behavior(msg.get());

    while (current_behavior_.is_busy()) {
        if (current_behavior_.is_awaited_ready()) {
            auto cont = current_behavior_.take_awaited_continuation();
            if (cont) {
                cont.resume();
            }
        } else {
            std::this_thread::yield();
        }
    }

    return {false, actor_zeta::detail::enqueue_result::success};
}

actor_zeta::behavior_t FileManager::behavior(actor_zeta::mailbox::message* msg) {
    auto cmd = msg->command();
    if (cmd == actor_zeta::msg_id<FileManager, &FileManager::load_file>) {
        co_await actor_zeta::dispatch(this, &FileManager::load_file, msg);
    } else if (cmd == actor_zeta::msg_id<FileManager, &FileManager::dump_file>) {
        co_await actor_zeta::dispatch(this, &FileManager::dump_file, msg);
    }
}

actor_zeta::unique_future<core::result_wrapper_t<std::pmr::vector<components::vector::data_chunk_t>>>
FileManager::load_file(session_hash_t id, FileLoadParams params) {
    OTX_ZONE_N("file::load_file");
    log_->trace("FileManager::load_file id {}:\n Path: {}\n Format: {}\n Stream: {}",
                id, params.path, params.format, params.input ? "set" : "none");
    auto loaded = load_chunks(resource_, params);
    if (loaded.has_error()) {
        log_->error("load_file: {}", loaded.error().what);
    }
    co_return std::move(loaded);
}

actor_zeta::unique_future<core::result_wrapper_t<bool>> FileManager::dump_file(session_hash_t id, FileMetadata file_metadata) {
    OTX_ZONE_N("file::dump_file");
    log_->trace("FileManager::dump_file id {}:\n Path: {}\n Stream: {}", id, file_metadata.path,
                file_metadata.output ? "set" : "none");
    if (file_metadata.path.empty() || !file_metadata.rows) {
        log_->error("dump_file: input arguments are invalid: Path: '{}', rows: {}",
                    file_metadata.path, file_metadata.rows ? "set" : "null");
        co_return core::error_t(
            core::error_code_t::invalid_parameter,
            std::pmr::string{("FileManager::dump_file: input arguments are invalid: Path: '" +
                              std::string{file_metadata.path} + "', rows: " +
                              (file_metadata.rows ? "set" : "null"))
                                 .c_str(),
                             resource()});
    }

    // Engine cursors return the result as a vector of <=1024-row chunks (never
    // combined into one); the writers take the whole run.
    auto written = write_chunks(resource_, file_metadata.format, file_metadata.rows->chunks(), file_metadata.path,
                                file_metadata.output);
    if (written.has_error()) {
        // The stream (if any) is let go unclosed with file_metadata: aborted.
        log_->error("dump_file: {}", written.error().what);
        co_return std::move(written);
    }
    if (file_metadata.output) {
        if (auto closed = file_metadata.output.close(); !closed.ok()) {
            log_->error("dump_file: publishing {} failed: {}", file_metadata.path, closed.ToString());
            co_return tsl::arrow_error(resource_, core::error_code_t::io_error, "FileManager::dump_file: close", closed);
        }
    }

    log_->debug("dump_file: wrote {}", file_metadata.path);
    co_return true;
}

} // namespace conn::file
