/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <stdexcept>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "gc_clock.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"
#include "service/session.hh"

/// What describes a load of files, and how far it has come.
namespace ingest {

struct load_options {
    char delimiter = ',';
    uint64_t max_rejected_rows = 0;
    /// A null deletes the value that the row already has, as in INSERT, instead of leaving
    /// it in place. Columns that the file lacks are never changed.
    bool delete_nulls = false;
};

struct load_progress {
    /// Pieces of the file.
    uint64_t splits = 0;
    uint64_t splits_done = 0;
    uint64_t tablets = 0;
    uint64_t tablets_done = 0;
    /// Rows read and rejected so far, by the whole load.
    uint64_t rows = 0;
    uint64_t rejected = 0;
    bool finished = false;
    /// The files of the load, and how many of them are done.
    uint64_t files = 1;
    uint64_t files_done = 0;
    /// The rows of the files that are done.
    uint64_t rows_before = 0;
    uint64_t rejected_before = 0;

    /// An attempt to load a file begins.
    void start_file() {
        splits = splits_done = tablets = tablets_done = 0;
        rows = rows_before;
        rejected = rejected_before;
    }
    void end_file() {
        ++files_done;
        rows_before = rows;
        rejected_before = rejected;
        splits = splits_done = tablets = tablets_done = 0;
    }

    /// Each file counts the same. Reading it and writing its tablets each count as half.
    double percent() const {
        auto half = [] (uint64_t done, uint64_t all) { return all ? 50.0 * done / all : 0.0; };
        return finished ? 100.0 : (100.0 * files_done + half(splits_done, splits) + half(tablets_done, tablets)) / std::max<uint64_t>(files, 1);
    }
};

/// Both ends are included.
struct token_span {
    int64_t first;
    int64_t last;
};

/// Tells whether two reads of a file saw the same contents.
struct file_version {
    uint64_t size = 0;
    /// The modification time, in nanoseconds
    sstring tag;

    bool operator==(const file_version&) const = default;
};

/// What a load needs to continue after a crash, with the same result.
struct load_checkpoint {
    /// Of the rows of the first file, 0 if the load has not written anything yet. The
    /// file at file_index has timestamp + file_index, so that later files win.
    api::timestamp_type timestamp = 0;
    gc_clock::time_point deletion_time;
    /// The file that is loaded, in the list of the load.
    uint32_t file_index = 0;
    /// Whether rows of that file may be in the table. Then `file` is its version.
    bool file_started = false;
    file_version file;
    /// All rows of the file with these tokens are in the table. Tokens stay valid
    /// if tablets are split or merged between two runs.
    std::vector<token_span> loaded;
};

class load_journal {
public:
    virtual ~load_journal() = default;
    /// An attempt of the load begins, under this session. Once the future resolves, the
    /// topology coordinator can find the leader of the session.
    virtual future<> begins(::service::session_id session) = 0;
    /// No row of the file is added to the table before the future resolves. Not called
    /// for a file whose load continues.
    virtual future<> started(load_checkpoint checkpoint) = 0;
    /// The sstables with these tokens are complete and will survive a crash.
    virtual void loaded(token_span tokens) = 0;
};

/// The load stopped because of the cluster, not because of the file: a node was lost, or
/// the topology coordinator ended the session. It can continue from its checkpoint.
class load_interrupted : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

} // namespace ingest
