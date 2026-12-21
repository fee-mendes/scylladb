/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <deque>
#include <optional>
#include <span>
#include <unordered_map>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/file.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sharded.hh>

#include "ingest/convert.hh"
#include "ingest/csv_scanner.hh"
#include "ingest/load.hh"
#include "ingest/memory_budget.hh"
#include "ingest/messages.hh"
#include "service/session.hh"
#include "ingest/rows.hh"
#include "locator/tablets.hh"
#include "service/topology_guard.hh"
#include "sstables/hyperloglog.hh"
#include "utils/phased_barrier.hh"

namespace cql3 {
class query_processor;
}

namespace netw {
class messaging_service;
}

namespace replica {
class database;
class table;
}

namespace ingest {

/// The part of a load that one shard does.
///
/// The shards of the leader read the file, in pieces, and send each row to the replica of
/// its tablet that builds the sstable. That one keeps the rows in memory until all have
/// arrived, or until they take too much of it, writes them in order, and copies the
/// sstable to the other replicas.
class ingest_job : public peering_sharded_service<ingest_job> {
    using field_span = std::span<const std::pair<uint32_t, uint32_t>>;

    struct tablet_target {
        // The replica that builds the sstable, and those that get a copy.
        locator::tablet_replica builder;
        std::vector<locator::tablet_replica> copies;
        // In _destinations
        unsigned dest;
        // By an earlier attempt
        bool loaded;
        // Of its tokens, unbiased
        uint64_t first;
        uint64_t last;
        // Maps a token to its bucket.
        unsigned __int128 scale;
    };
    // One write to the spill file: for each chunk, a spilled_chunk and then its
    // used bytes, compressed if that made them smaller.
    struct extent {
        uint64_t pos;
        uint32_t size;
        uint32_t chunks;
    };
    // The rows of one part of a tablet, by token.
    struct bucket {
        std::vector<chunk> chunks;
        // Takes the next rows.
        chunk filling;
        // Of the chunks, and of sorting their rows.
        charge memory;
        // In the chunks, and in the extents.
        uint64_t rows = 0;
        uint64_t spilled_rows = 0;
        std::vector<extent> extents;
        hll::HyperLogLog cardinality{10};
        // Held while the rows are spilled, and for good once the last ones are.
        semaphore lock{1};
        // For receive(): the room in the last chunk, and the memory to take for the rows,
        // in the call it was set by.
        uint64_t seen = 0;
        size_t room = 0;
        size_t pending = 0;

        std::vector<chunk> take_chunks();
        bool has_rows() const { return !chunks.empty() || filling.size(); }
        bool has_spilled() const { return !extents.empty(); }
    };
    // Rows that are about to be written to an sstable.
    struct loaded_rows {
        std::vector<chunk> chunks;
        charge memory;
    };

    sharded<replica::database>& _db;
    netw::messaging_service& _ms;
    cql3::query_processor& _qp;
    const scheduling_group _sg;
    const ingest_plan _plan;
    const ::service::session_id _session;
    // The topology coordinator closes the session if the leader is lost. Until then no
    // tablet moves, and nobody repairs it.
    mutable std::optional<::service::topology_guard> _guard;
    optimized_optional<abort_source::subscription> _session_closed;
    // Calls from the leader.
    gate _calls;
    lw_shared_ptr<replica::table> _table;
    schema_ptr _schema;
    // Makes a drop of the table wait for the load, which notices and gives up.
    utils::phased_barrier::operation _table_in_use;
    std::exception_ptr _abort;
    abort_source _as;
    locator::tablet_replica _me;
    // Can't change before the session is closed.
    std::optional<locator::tablet_map> _tmap;
    std::vector<tablet_target> _tablets;
    // Whose sstable this shard builds
    size_t _tablets_here = 0;
    // The shards that build sstables.
    std::vector<locator::tablet_replica> _destinations;

    memory_budget& _budget;
    // By this job, not counting _reserved.
    size_t _held = 0;
    // For the buffers that the job needs as long as it runs.
    semaphore_units<> _reserved;
    size_t _reserved_bytes = 0;

    // Which shard reads what. Only on shard 0 of the leader.
    uint64_t _next_split = 0;
    // Whether each split of the file starts inside quotes.
    std::deque<shared_promise<bool>> _split_states;
    load_progress* _progress = nullptr;

    // Parser side, only on the leader.
    file _file;
    csv_scanner _scanner;
    std::vector<column_target> _pk;
    std::vector<column_target> _ck;
    std::vector<column_target> _regular;
    unsigned _parse_fibers = 0;
    // Where the row that is parsed starts in the file.
    uint64_t _row_position = 0;
    struct rejected_row {
        int64_t position;
        sstring reason;
    };
    // Not recorded yet.
    std::vector<rejected_row> _rejects;
    uint64_t _reported_rows = 0;
    uint64_t _reported_rejected = 0;
    // The values of nested types in the row that is parsed, by field.
    std::vector<bytes> _nested;
    // The rows that are not sent yet, by destination.
    std::vector<chunk> _open;
    std::vector<std::pair<unsigned, chunk>> _outbox;
    semaphore _send_slots{0};
    gate _sends;
    std::exception_ptr _send_error;

    // Builder side.
    std::unordered_map<unsigned, bucket> _buckets;
    // In the chunks of the buckets.
    size_t _buffered = 0;
    uint64_t _receives = 0;
    condition_variable _evict;
    bool _input_done = false;
    shared_promise<> _input_finished;
    // All sstables are built.
    bool _built = false;
    // Deleted as soon as it is open, so nothing is left after a crash.
    file _spill;
    uint64_t _spill_pos = 0;
    semaphore _build_slots;
    gate _builds;
    std::exception_ptr _build_error;

    ingest_stats _stats;

    static thread_local std::unordered_map<::service::session_id, ingest_job*> _running;

    uint64_t splits() const;
    void check_abort() const;
    unsigned tablet_of(uint64_t token) const;
    unsigned bucket_of(uint64_t token) const;
    // Above it rows are spilled. Most of what the buffers leave, so that new rows rarely wait.
    size_t high_mark() const noexcept;
    future<charge> take(size_t n);
    std::optional<charge> try_take(size_t n);

    void prepare_to_parse();
    future<std::optional<uint64_t>> claim_split(bool finished);
    future<bool> resolve_state(uint64_t split, bool odd_quotes);
    void fail_splits(std::exception_ptr ex);
    future<> split_fiber();
    future<> read_range(char* to, uint64_t pos, size_t len);
    future<> parse_split(uint64_t split, char* buf);
    void add_csv_row(const char* data, field_span fields);
    // Skips the row at _row_position, or fails the load if there are too many.
    void reject(sstring reason);
    future<> flush_rejects();
    char* reserve(unsigned d, size_t n);
    future<> flush_outbox();
    future<> send(unsigned d, chunk c);

    future<> receive(const char* data, size_t used);
    future<> evictor();
    bool evictable(const bucket& b) const;
    future<> spill_bucket(bucket& b, std::vector<chunk> chunks, uint64_t rows);
    future<loaded_rows> load_bucket(unsigned id);
    future<> build_tablets();
    future<> report(finished_tablets tablets);
    void build_sstable(std::vector<unsigned> buckets);

public:
    ingest_job(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, cql3::query_processor& qp, scheduling_group sg, ingest_plan plan);
    ~ingest_job();

    /// The job of a running load on this shard. Throws if there is none.
    static ingest_job& find(::service::session_id session);

    /// To be called on all shards, before anything else.
    future<> prepare();
    /// Reads the file and sends its rows. Only on the leader, on all shards.
    future<> parse();
    /// To be called on shard 0 of the leader, before parse().
    void report_to(load_progress& progress);
    /// Rows from another node.
    future<> receive_from_peer(const temporary_buffer<char>& rows);
    /// Writes the rows. Resolves after finish_input(), when all sstables are in the table,
    /// on all replicas.
    future<> build();
    /// No more rows will come.
    void finish_input();
    /// Makes everything that runs fail soon.
    void abort(std::exception_ptr ex) noexcept;
    /// All the above must have ended.
    future<> stop();

    const ingest_stats& stats() const { return _stats; }
};

} // namespace ingest
