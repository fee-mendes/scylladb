/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <stdexcept>
#include <string_view>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>

#include "gc_clock.hh"
#include "ingest/source.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "service/session.hh"

namespace cql3 {
class query_processor;
}

namespace gms {
class gossiper;
}

namespace netw {
class messaging_service;
}

namespace replica {
class database;
}

namespace service {
class storage_service;
}

namespace ingest {

enum class sort_strategy {
    /// Write a sorted sstable whenever the buffers of a shard fill up.
    runs,
    /// Write rows grouped by token sub-range to a local file, then sort one
    /// sub-range at a time and write a single sstable per tablet.
    spill,
};

enum class file_format {
    /// Go by the extension of the file name.
    by_name,
    csv,
    /// Objects, one per line, in an array, or one after another.
    json,
    parquet,
};

struct ingest_options {
    table_id table;
    /// Of a local file, or the URL of an object (s3://bucket/key, gs://bucket/key) or
    /// for HTTP.
    sstring path;
    /// The entry of object_storage_endpoints that has the object. Can be left out if
    /// only one has its type.
    sstring endpoint;
    file_format format = file_format::by_name;
    /// Of a CSV file. By default a tab for .tsv files, otherwise a comma.
    char delimiter = 0;
    sort_strategy strategy = sort_strategy::spill;
    /// At most, per shard, for rows that wait to be sorted. All loads of a shard share
    /// the memory that import_memory_fraction sets, which may allow less.
    size_t buffer_memory = size_t(3) << 30;
    /// Expected size of the rows of one token sub-range (spill only).
    size_t bucket_size = size_t(64) << 20;
    sstring spill_dir;
    /// Compress the spill files with LZ4.
    bool compress_spill = true;
    uint64_t max_rejected_rows = 0;
    /// A null deletes the value that the row already has, as in INSERT, instead
    /// of leaving it in place. As in INSERT JSON, a key that a JSON object lacks is
    /// null too. Columns that a CSV or Parquet file lacks are never changed.
    bool delete_nulls = false;
    /// Of the load. Rejected rows are recorded under it in system_distributed.import_rejects.
    utils::UUID task;
    /// What the request names, which may have wildcards. Once the load is accepted, all
    /// its files in the order in which they are loaded. `path` is then the one that is
    /// loaded, and before that a list of the names for people.
    std::vector<sstring> files;
    /// Of the file that is loaded, in `files` of the load
    uint32_t file_index = 0;
};

/// Parse the options that users set by name. Throw std::invalid_argument.
file_format parse_format(std::string_view s);
char parse_delimiter(std::string_view s);
bool parse_delete_nulls(std::string_view s);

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
    source_version file;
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

/// Throws std::invalid_argument if the table can't be loaded, or the start of
/// the file shows that it can't be loaded into this table. Returns the schema
/// of the table.
future<schema_ptr> check_file(sharded<replica::database>& db, ingest_options opts);

/// What the loads did on this shard since the node started, for the metrics.
struct shard_counters {
    uint64_t rows = 0;
    uint64_t rejected = 0;
    uint64_t sstables = 0;
    uint64_t sstable_bytes = 0;
    uint64_t spilled_bytes = 0;
    uint64_t sent_row_bytes = 0;
    uint64_t sent_file_bytes = 0;
};
const shard_counters& local_counters();

/// The memory of the loads on this shard, which import_memory_fraction sets.
struct memory_usage {
    size_t budget = 0;
    size_t used = 0;
    /// Since the node started
    size_t peak = 0;
};
memory_usage local_memory_usage();

/// The load stopped because of the cluster, not because of the file: a node was lost, or
/// the topology coordinator ended the session. It can continue from its checkpoint.
class load_interrupted : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct node_plan;
struct node_result;

/// Does the work of loads, as their leader or for the leader on another node.
///
/// All nodes with replicas of the table take part. Each reads a part of the file,
/// unless only the leader can, and sends every row to one replica of its tablet. That one
/// builds the sstable and copies it to the other replicas.
///
/// Tablets stay in the `ingest` transition during a load. All work is done under the
/// session of the transition, so the topology coordinator can stop it on all nodes.
class load_worker {
    sharded<replica::database>& _db;
    sharded<netw::messaging_service>& _ms;
    bool _draining = false;
    gate _background;

    future<node_result> prepare(node_plan plan);
    future<> end_with_session(::service::session_id session);
public:
    load_worker(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, cql3::query_processor& qp);
    load_worker(load_worker&&) = delete;

    /// To be called once, before any load.
    static future<> set_group(scheduling_group sg);

    /// Ends the work for all loads.
    future<> drain();
    future<> stop();

    /// Leads a load and returns its statistics as JSON. To be called on shard 0, where
    /// `progress` is updated and `journal` is called.
    ///
    /// SSTables that were added to the table before a failure or an abort stay there.
    /// Starts over unless `checkpoint` has a timestamp. All nodes must keep the
    /// tombstones of the table until the load ends for good. Throws load_interrupted if
    /// another attempt may succeed.
    future<sstring> ingest_file(sharded<::service::storage_service>& ss, gms::gossiper& gossiper, ingest_options opts, load_checkpoint checkpoint,
            load_journal& journal, load_progress& progress, abort_source& as);
};

} // namespace ingest
