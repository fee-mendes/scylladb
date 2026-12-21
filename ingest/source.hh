/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/temporary_buffer.hh>

#include "seastarx.hh"

namespace replica {
class database;
}

namespace ingest {

struct ingest_options;

/// Tells whether two reads of a file saw the same contents.
struct source_version {
    uint64_t size = 0;
    /// The modification time of a local file, the ETag or generation of an object,
    /// and the ETag or else the Last-Modified header of a URL. Empty if the server
    /// sends neither.
    sstring tag;

    bool operator==(const source_version&) const = default;
};

/// The file can't be read, for a reason outside of it.
class source_error : public std::runtime_error {
public:
    source_error(std::string_view name, std::string_view why);
};

/// The file of a load, as one shard sees it.
class source {
public:
    static constexpr size_t alignment = 4096;

    virtual ~source() = default;

    const source_version& version() const { return _version; }

    /// Whether read() works. If not, the size in the version may be 0 for unknown.
    virtual bool has_ranges() const { return true; }

    /// Whether each read takes a round trip to a server.
    virtual bool is_remote() const { return false; }

    /// Reads exactly `len` bytes. Both `pos` and `to` must be aligned, and `to` must
    /// have room for `len` rounded up to the alignment.
    virtual future<> read(char* to, uint64_t pos, size_t len) = 0;

    /// Reads the first `len` bytes, or the whole file if it is smaller. Doesn't need ranges.
    virtual future<temporary_buffer<char>> read_start(size_t len);

    /// Copies the file to one without a name in `directory`.
    virtual future<file> copy_to(sstring directory);

    virtual future<> close() = 0;

    /// As read(), without the need for alignment.
    future<temporary_buffer<char>> read_exactly(uint64_t pos, size_t len);

protected:
    source_version _version;
};

/// Opens the local file, object (s3://bucket/key, gs://bucket/key) or URL that
/// opts.path names. Throws source_error, or std::invalid_argument if the name is wrong
/// or not allowed.
///
/// With `patient`, waits longer for a server that is overloaded or down.
future<std::unique_ptr<source>> open_source(replica::database& db, const ingest_options& opts, bool patient, abort_source& as);

/// A source for a file that is already open.
future<std::unique_ptr<source>> make_file_source(file f, sstring name);

/// Whether the name is a URL, of an object or for HTTP, and not a path.
bool is_url(std::string_view name);

/// Whether the name has *, ? or [ outside the query of a URL, or a \ that may escape one.
bool has_wildcards(std::string_view name);

/// Whether a name matches a pattern with wildcards. Neither * nor ? matches a slash,
/// or a dot at the start of a name.
bool matches(std::string_view pattern, std::string_view name);

/// The objects whose keys match the wildcards in the key of an s3:// or gs:// URL, as
/// URLs, in no particular order. Throws std::invalid_argument for a URL that can't be
/// listed, or that names more than `limit` objects, and source_error if the listing fails.
future<std::vector<sstring>> list_objects(replica::database& db, std::string_view pattern, sstring endpoint, size_t limit, abort_source& as);

/// The name without the query of an HTTP URL, which may hold a secret.
sstring printable_name(std::string_view name);

/// The name without its query, to look for the extension.
std::string_view without_query(std::string_view name);

/// Whether the URL starts with one of the prefixes, or one of them is * or "remote".
/// Whole path segments must match. An HTTP URL that only "remote" allows can still be
/// refused later, if it leads to this machine.
/// Throws std::invalid_argument if the URL or a prefix is malformed.
bool is_allowed_url(const std::vector<sstring>& prefixes, std::string_view url);

} // namespace ingest
