/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/config.hh"
#include "ingest/bulk_ingest.hh"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <deque>

#include <lz4.h>

#include <ranges>
#include <seastar/core/abort_source.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>

#include "cdc/cdc_options.hh"
#include "dht/i_partitioner.hh"
#include "encoding_stats.hh"
#include "ingest/convert.hh"
#include "ingest/csv_scanner.hh"
#include "ingest/json_parser.hh"
#include "ingest/parquet.hh"
#include "ingest/parquet_nested.hh"
#include "ingest/messages.hh"
#include "keys/keys.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"
#include "locator/token_metadata.hh"
#include "mutation/atomic_cell.hh"
#include "mutation/mutation_fragment.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "replica/global_table_ptr.hh"
#include "service/session.hh"
#include "service/storage_service.hh"
#include "service/topology_guard.hh"
#include "sstables/hyperloglog.hh"
#include "sstables/sstable_writer.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "streaming/stream_blob.hh"
#include "types/list.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/tuple.hh"
#include "types/user.hh"
#include "types/vector.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "types/json_utils.hh"
#include "types/types.hh"
#include "utils/chunked_vector.hh"
#include "utils/log.hh"
#include "utils/murmur_hash.hh"
#include "utils/utf8.hh"

#include "gms/gossiper.hh"
#include "idl/ingest.dist.hh"
#include "cql3/query_processor.hh"
#include "db/system_distributed_keyspace.hh"

namespace ingest {

static logging::logger ilog("bulk_ingest");

using clock_type = std::chrono::steady_clock;

static constexpr size_t disk_alignment = 4096;
static constexpr size_t io_size = 1 << 20;
// A request to a server takes longer to answer than one to a disk.
static constexpr size_t remote_io_size = 4 << 20;
static constexpr size_t split_size = 8 << 20;
// Per shard, between two splits. The others are counted, not recorded.
static constexpr size_t max_recorded_rejects = 100000;
static constexpr size_t split_tail = 64 << 10;
static constexpr size_t index_step = 64 << 10;
static constexpr size_t max_json_row = 64 << 20;
static constexpr uint32_t parquet_batch = 2048;
// Larger pages are decompressed in steps.
static constexpr uint32_t max_page_at_once = 256 << 10;
// What a split may use for large pages even if the budget is too small for it.
static constexpr size_t min_page_memory = 8 << 20;
static constexpr uint64_t max_small_parquet_split = 64 << 10; // rows
static constexpr uint64_t min_parquet_split_bytes = 16 << 20;
static constexpr unsigned parquet_splits_per_shard = 8;
static constexpr unsigned split_fibers = 3;
static constexpr unsigned remote_split_fibers = 6;
static constexpr unsigned build_fibers = 2;
// Spilled rows are written, and read back, in pieces of at most this size.
static constexpr size_t spill_io_size = 256 << 10;
static constexpr unsigned spill_writes = 8;
static constexpr unsigned spill_reads = 16;
static constexpr unsigned max_send_slots = 64;
static constexpr size_t rows_per_sort_group = 1024;
static constexpr size_t prefetch_distance = 8;

// A chunk holds whole rows. The first 8 bytes are the number of bytes in use,
// including those 8.
using chunk = temporary_buffer<char>;
static constexpr size_t chunk_header = 8;

static uint64_t chunk_used(const chunk& c) {
    return read_unaligned<uint64_t>(c.get());
}

static void set_chunk_used(chunk& c, uint64_t used) {
    write_unaligned<uint64_t>(c.get_write(), used);
}

// Layout of a buffered row: the header, the partition key and the clustering
// key in their compound form, then for each regular column in schema order a
// 32-bit length (or no_cell, or deleted_cell) and the serialized value. Rows are padded to
// 8 bytes.
static constexpr int32_t no_cell = -1;
static constexpr int32_t deleted_cell = -2;

struct row_header {
    uint32_t size;
    uint16_t pk_size;
    uint16_t ck_size;
    uint64_t token;
    uint64_t ck_prefix;
};
static_assert(sizeof(row_header) == 24);

struct row_ref {
    uint64_t token;
    uint64_t ck_prefix;
    const char* row;

    const row_header& header() const { return *reinterpret_cast<const row_header*>(row); }
    bytes_view pk() const { return bytes_view(reinterpret_cast<const int8_t*>(row + sizeof(row_header)), header().pk_size); }
    bytes_view ck() const { return bytes_view(reinterpret_cast<const int8_t*>(row + sizeof(row_header) + header().pk_size), header().ck_size); }
    const char* cells() const { return row + sizeof(row_header) + header().pk_size + header().ck_size; }
};

// Rows of one row group of a Parquet file.
struct parquet_split {
    uint32_t group;
    uint64_t first_row;
    uint64_t rows;
};

// Everything the shards agree on before the load starts.
struct ingest_plan {
    ingest_options opts;
    ::service::session_id session;
    // The node that coordinates the load.
    locator::host_id leader;
    table_schema_version schema_version;
    uint64_t tablets = 0;
    // Whether this node reads a part of the file.
    bool reads = true;
    // Of all nodes. The splits of a Parquet file depend on it.
    unsigned shards = this_smp_shard_count();
    source_version version;
    // Of a file that can only be read from start to end.
    std::optional<seastar::file_handle> copy;
    uint64_t file_size = 0;
    uint64_t data_start = 0;
    uint64_t splits = 0;
    // About how much memory the rows take.
    uint64_t data_size = 0;
    // JSON with an object per line. Otherwise the objects are in an array, or
    // follow each other with any white space.
    bool json_lines = false;
    bool json_array = false;
    parquet::file_metadata parquet;
    std::vector<parquet_split> parquet_splits;
    unsigned fields = 0;
    unsigned buckets_per_tablet = 1;
    size_t chunk_size = 128 << 10;
    api::timestamp_type timestamp = 0;
    gc_clock::time_point deletion_time;
    // From an earlier run of the load.
    std::vector<token_span> loaded;
    std::vector<sstring> header;
    scheduling_group parse_sg;
    scheduling_group receive_sg;
    scheduling_group build_sg;
};

// What all shards of all nodes share during a load. On shard 0 of the leader.
struct load_lead {
    load_progress& progress;
    load_journal& journal;
    const uint64_t splits;
    const uint64_t max_rejected_rows;
    // Of a file that only the leader can read.
    std::optional<seastar::file_handle> copy;
    uint64_t next_split = 0;
    // The state at the start of each split of a CSV or JSON file. CSV uses only
    // in_string, for quotes.
    std::vector<shared_promise<json::state>> split_states;
    shared_promise<> ended;
    gate calls;

    load_lead(load_progress& p, load_journal& j, uint64_t splits, uint64_t max_rejected_rows)
        : progress(p), journal(j), splits(splits), max_rejected_rows(max_rejected_rows), split_states(splits + 1)
    {
        split_states[0].set_value(json::state());
    }

    std::optional<uint64_t> claim_split(bool finished, uint64_t rows, uint64_t rejected) {
        progress.splits_done += finished;
        progress.rows += rows;
        progress.rejected += rejected;
        // max_rejected_rows is what the files before left.
        if (progress.rejected - progress.rejected_before > max_rejected_rows) {
            throw std::runtime_error(seastar::format("{} rows were rejected, more than max_rejected_rows allows", progress.rejected));
        }
        return next_split < splits ? std::optional(next_split++) : std::nullopt;
    }

    // Whether a split starts inside quotes depends on the number of quotes in all
    // splits before it. They are claimed in order and report their effect as soon
    // as they are read, so the wait is short.
    future<json::state> resolve_state(uint64_t split, json::summary change) {
        const auto start = co_await split_states.at(split).get_shared_future();
        if (!split_states[split + 1].available()) {
            split_states[split + 1].set_value(change.apply(start));
        }
        co_return start;
    }

    // Wakes up the shards that wait for a split that will never report.
    void fail_splits(sstring why) {
        next_split = splits;
        for (auto& s : split_states) {
            if (!s.available()) {
                s.set_exception(std::runtime_error(why));
            }
        }
    }

    void finished(const finished_tablets& t) {
        progress.tablets_done += t.count;
        if (t.has_rows) {
            journal.loaded({t.first_token, t.last_token});
        }
    }
};

// The loads that this node leads. Only on shard 0.
static thread_local std::unordered_map<::service::session_id, load_lead*> leads;

// Runs f on shard 0 of the leader, which must be this node.
template <typename Func>
static auto with_lead(::service::session_id session, Func f) {
    return smp::submit_to(0, [session, f = std::move(f)] () mutable {
        const auto it = leads.find(session);
        if (it == leads.end()) {
            throw load_interrupted("the load is no longer running");
        }
        auto& lead = *it->second;
        return with_gate(lead.calls, [&lead, f = std::move(f)] () mutable { return f(lead); });
    });
}

// absent: the file doesn't have the column.
enum class cell_state { value, null, absent, invalid };

// The memory of the loads on one shard: rows that wait to be sorted, and the buffers
// that read the file, send the rows and spill, sort and write them. The cache and the
// memtables have the rest of the shard and don't give any of it up to a load, so a
// load that needs more waits until it has spilled or written some of the rows it holds.
class memory_budget {
    size_t _total;
    semaphore _units;
    // Held by the loads for as long as they run.
    size_t _reserved = 0;
    // The part of it that is for large Parquet pages.
    size_t _pages = 0;
    // Only the first of the splits that wait for pages watches _room.
    semaphore _turn{1};
    condition_variable _room;
    size_t _peak = 0;
public:
    explicit memory_budget(size_t total) : _total(total), _units(total) {}
    size_t total() const noexcept { return _total; }
    size_t used() const noexcept { return size_t(std::max<ssize_t>(0, ssize_t(_total) - _units.available_units())); }
    size_t peak() const noexcept { return _peak; }
    // What a load may wait for, besides what all loads reserved.
    size_t available_to_wait_for() const noexcept { return _total > _reserved ? _total - _reserved : 0; }
    bool waited_for() const noexcept { return _units.waiters() > 0; }
    semaphore& units() noexcept { return _units; }
    void noted() noexcept { _peak = std::max(_peak, used()); }

    semaphore_units<> reserve(size_t n) {
        _reserved += n;
        auto u = consume_units(_units, n);
        noted();
        return u;
    }
    void unreserve(size_t n) noexcept { _reserved -= n; }

    size_t pages() const noexcept { return _pages; }
    // Whether a split that has `own` bytes for pages may have n more. Splits share half
    // of what the loads don't hold anyway, so that rows have room too, but one may have
    // more if it's the only one.
    bool has_room_for_pages(size_t own, size_t n) const noexcept {
        const size_t others = _reserved - _pages;
        return _pages == own || (_total > others && _pages + n <= (_total - others) / 2);
    }
    void add_pages(size_t n) noexcept {
        _pages += n;
        _reserved += n;
    }
    void remove_pages(size_t n) noexcept {
        _pages -= n;
        _reserved -= n;
        _room.broadcast();
    }
    semaphore& turn() noexcept { return _turn; }
    condition_variable& room() noexcept { return _room; }
};

static thread_local std::optional<memory_budget> budget;

memory_usage local_memory_usage() {
    return budget ? memory_usage{budget->total(), budget->used(), budget->peak()} : memory_usage{};
}

// Memory that a job holds, out of the budget of its shard. Counted in `held`, so the job
// knows whether it has anything to give back.
class charge {
    size_t* _held = nullptr;
    semaphore_units<> _units;
public:
    charge() = default;
    charge(size_t& held, semaphore_units<> units) noexcept : _held(&held), _units(std::move(units)) {
        held += _units.count();
    }
    charge(charge&& o) noexcept : _held(std::exchange(o._held, nullptr)), _units(std::move(o._units)) {}
    charge& operator=(charge&& o) noexcept {
        if (this != &o) {
            release();
            _held = std::exchange(o._held, nullptr);
            _units = std::move(o._units);
        }
        return *this;
    }
    ~charge() { release(); }
    void release() noexcept {
        if (_held) {
            *_held -= _units.count();
            _held = nullptr;
        }
        _units.return_all();
    }
    size_t bytes() const noexcept { return _units.count(); }
    // Takes over another charge of the same job.
    void add(charge&& o) noexcept {
        if (!o._held) {
            return;
        }
        if (!_held) {
            *this = std::move(o);
            return;
        }
        _units.adopt(std::move(o._units));
        o._held = nullptr;
    }
    charge split(size_t n) {
        auto u = _units.split(n);
        *_held -= n;
        return charge(*_held, std::move(u));
    }
};

using field_span = std::span<const std::pair<uint32_t, uint32_t>>;

class ingest_job : public peering_sharded_service<ingest_job> {
    struct tablet_target {
        // The replica that builds the sstable, and those that get a copy.
        locator::host_id host;
        shard_id shard;
        std::vector<streaming::node_and_shard> copies;
        uint64_t first;
        uint64_t last;
        unsigned __int128 scale;
        // By an earlier run of the load.
        bool loaded;
        // In _destinations
        unsigned dest = 0;
    };
    // One write to the spill file: for each chunk, a spilled_chunk and then its
    // used bytes, compressed if that made them smaller.
    struct extent {
        uint64_t pos;
        uint32_t size;
        uint32_t chunks;
    };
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
        // Held while the rows are spilled or written, and for good once the last ones are.
        semaphore lock{1};
        // For receive(): the room in the last chunk, and the memory to take for the rows,
        // in the call it was set by.
        uint64_t seen = 0;
        size_t room = 0;
        size_t pending = 0;

        std::vector<chunk> take_chunks() {
            if (filling.size()) {
                chunks.push_back(std::move(filling));
                filling = {};
            }
            return std::exchange(chunks, {});
        }
        size_t chunk_count() const { return chunks.size() + (filling.size() ? 1 : 0); }
    };
    // Rows that are about to be written to an sstable.
    struct loaded_rows {
        std::vector<chunk> chunks;
        charge memory;
    };

    sharded<replica::database>& _db;
    netw::messaging_service& _ms;
    const ingest_plan _plan;
    // The topology coordinator closes the session if the leader is lost, or the load
    // has to stop. Until then no tablet moves, and nobody repairs it.
    mutable std::optional<::service::topology_guard> _guard;
    optimized_optional<abort_source::subscription> _session_closed;
    // Calls from other nodes.
    gate _calls;
    lw_shared_ptr<replica::table> _table;
    schema_ptr _schema;
    // Makes a drop of the table wait for the load, which notices and gives up.
    utils::phased_barrier::operation _table_in_use;
    std::exception_ptr _abort;
    abort_source _as;
    locator::host_id _me;
    // Can't change before the session is closed.
    std::optional<locator::tablet_map> _tmap;

    // Of the row that is parsed: its byte offset in the file, or its number in a Parquet file.
    uint64_t _row_position = 0;
    struct rejected_row {
        int64_t position;
        sstring reason;
    };
    std::vector<rejected_row> _rejects;
    std::vector<column_target> _pk;
    std::vector<column_target> _ck;
    std::vector<column_target> _regular;
    std::vector<tablet_target> _tablets;
    size_t _tablets_here = 0;

    std::unique_ptr<source> _source;
    csv_scanner _scanner;
    std::optional<json::object_parser> _json;
    std::vector<json::value> _json_values;
    std::vector<column_target> _json_targets;
    std::vector<bytes> _json_nested;

    // The shards that build sstables, with the rows that are not sent to them yet.
    std::vector<std::pair<locator::host_id, shard_id>> _destinations;

    memory_budget& _budget;
    // By this job, not counting _reserved.
    size_t _held = 0;
    // For the buffers that the job needs as long as it runs.
    semaphore_units<> _reserved;
    size_t _reserved_bytes = 0;
    // The part of it for the pages that one split has at a time.
    size_t _pages_per_split = 0;
    // The most that a column chunk needed so far, by the number of its leaf. The next
    // splits set it aside before they start.
    std::vector<size_t> _leaf_memory;

    // Parser side.
    unsigned _parse_fibers = split_fibers;
    std::vector<chunk> _open;
    std::vector<std::pair<unsigned, chunk>> _outbox;
    semaphore _send_slots{0};
    gate _sends;
    std::exception_ptr _send_error;

    // Builder side.
    std::unordered_map<unsigned, bucket> _buckets;
    // In the chunks of the buckets.
    size_t _buffered = 0;
    // Above it rows are spilled or written. Most of what the buffers and the pages of
    // Parquet files leave, so that new rows rarely wait.
    size_t high_mark() const noexcept {
        const size_t others = _reserved_bytes + _budget.pages();
        return std::min<size_t>(_budget.total() > others ? _budget.total() - others : 0, _plan.opts.buffer_memory) / 10 * 6;
    }
    uint64_t _receives = 0;
    condition_variable _evict;
    bool _input_done = false;
    shared_promise<> _input_finished;
    // All sstables are built.
    bool _built = false;
    file _spill;
    uint64_t _spill_pos = 0;
    semaphore _build_slots{build_fibers};
    gate _builds;
    std::exception_ptr _build_error;

    ingest_stats _stats;
    uint64_t _reported_rows = 0;
    uint64_t _reported_rejected = 0;
    // What local_counters() has of _stats
    ingest_stats _counted;
    void count();

    void check_abort() const {
        if (_abort) {
            std::rethrow_exception(_abort);
        }
        if (_guard) {
            _guard->check();
        }
        if (!_db.local().column_family_exists(_plan.opts.table)) {
            throw std::runtime_error("the table was dropped");
        }
    }

public:
    ingest_job(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, ingest_plan plan)
        : _db(db)
        , _ms(ms.local())
        , _plan(std::move(plan))
        , _scanner(_plan.opts.delimiter)
        , _budget(*budget)
    {}

    ~ingest_job() {
        _budget.unreserve(_reserved_bytes);
    }

    static ingest_job& find(::service::session_id session);

    future<> stop() {
        co_await _calls.close();
        _running.erase(_plan.session);
        _session_closed = {};
        if (_source) {
            co_await _source->close();
        }
        if (_spill) {
            co_await _spill.close();
        }
    }

    ingest_stats stats() {
        count();
        return _stats;
    }

    void abort(std::exception_ptr ex) noexcept {
        if (_abort) {
            return;
        }
        _abort = ex;
        _as.request_abort_ex(ex);
        _evict.broadcast();
    }

    // Rows from another node.
    future<> receive_from_peer(const temporary_buffer<char>& rows);

    future<> prepare();
    future<> parse();
    future<> build();
    future<> finish_input();

private:
    static thread_local std::unordered_map<::service::session_id, ingest_job*> _running;

    bool is_here(const tablet_target& t) const { return t.host == _me && t.shard == this_shard_id(); }
    template <typename Local, typename Remote>
    auto ask_leader(Local local, Remote remote);
    future<> copy_to_replicas(sstables::shared_sstable sst, sstables::sstable_files_snapshot files, unsigned tablet);
    bool spilling() const { return _plan.opts.strategy == sort_strategy::spill; }
    unsigned tablet_of(uint64_t token) const;
    unsigned bucket_of(uint64_t token) const;
    const tablet_target& target_of_bucket(unsigned b) const { return _tablets[b / _plan.buckets_per_tablet]; }
    future<charge> take(size_t n);
    std::optional<charge> try_take(size_t n);
    void relieve_pressure();
    bool evictable(const bucket& b) const;

    // Parser side.
    future<std::optional<uint64_t>> claim_split(std::optional<uint64_t> finished);
    future<json::state> resolve_state(uint64_t split, json::summary change);
    future<> fail_splits(std::exception_ptr ex);
    future<> split_fiber();
    future<> read_range(char* to, uint64_t pos, size_t len);
    future<> parse_csv_split(uint64_t split, char* buf);
    void add_csv_row(const char* data, field_span fields);
    future<> parse_json_lines(uint64_t split, char* buf);
    future<> parse_json_objects(uint64_t split, char* buf);
    void add_json_line(std::string_view line);
    void add_json_row(std::string_view text, const char* problem);
    future<std::pair<temporary_buffer<char>, size_t>> read_at(uint64_t pos, size_t len);
    future<> parse_parquet_split(const parquet_split& split);
    template <typename Write>
    void add_row(size_t bound, Write&& write);
    // Records the row at _row_position, or fails the load if there are too many.
    void reject(sstring reason);
    future<> flush_rejects();
    sstring position_of(uint64_t position) const;
    char* reserve(unsigned b, size_t n);
    void commit(unsigned b, size_t n);
    future<> flush_outbox();
    future<> send(unsigned b, chunk c);

    class split_memory;
    struct parquet_chunk_reader;
    struct parquet_column;

    // Builder side.
    future<> receive(const char* data, size_t used, uint64_t rows_bytes);
    future<> evictor();
    future<> spill_bucket(bucket& b, std::vector<chunk> chunks, uint64_t rows);
    future<loaded_rows> load_bucket(unsigned b);
    future<> build_tablets();
    void build_sstable(std::vector<unsigned> buckets, std::vector<chunk> first);
    void write_rows(sstables::sstable_writer& wr, const std::vector<chunk>& chunks);
    void write_group(sstables::sstable_writer& wr, std::vector<row_ref>& rows);
};

thread_local std::unordered_map<::service::session_id, ingest_job*> ingest_job::_running;

ingest_job& ingest_job::find(::service::session_id session) {
    const auto it = _running.find(session);
    if (it == _running.end()) {
        throw load_interrupted("the load is no longer running");
    }
    return *it->second;
}

template <typename Local, typename Remote>
auto ingest_job::ask_leader(Local local, Remote remote) {
    return _plan.leader == _me ? with_lead(_plan.session, std::move(local)) : remote();
}

// How much is read at once of each column chunk of a row group.
static size_t parquet_read_ahead(size_t leaves) {
    return std::clamp<size_t>((32 << 20) / leaves, 64 << 10, 512 << 10);
}

future<> ingest_job::prepare() {
    _running.emplace(_plan.session, this);
    _guard.emplace(_plan.session);
    _session_closed = _guard->abort_source().subscribe([this] () noexcept {
        abort(std::make_exception_ptr(load_interrupted("the cluster ended the load, because it lost a node or its topology changed")));
    });
    check_abort();
    _table = _db.local().find_column_family(_plan.opts.table).shared_from_this();
    _table_in_use = _table->stream_in_progress();
    _schema = _table->schema();
    if (_schema->version() != _plan.schema_version) {
        throw load_interrupted("the table was altered");
    }
    {
        // Not kept, as it would hold up all topology changes.
        const auto erm = _table->get_effective_replication_map();
        _me = erm->get_topology().my_host_id();
        _tmap = co_await erm->get_token_metadata().tablets().get_tablet_map(_schema->id()).clone_gently();
    }
    if (_tmap->tablet_count() != _plan.tablets) {
        throw load_interrupted("the number of tablets changed");
    }

    auto field_of = [&] (const column_definition& c) {
        auto it = std::ranges::find(_plan.header, c.name_as_text());
        return it == _plan.header.end() ? -1 : int(it - _plan.header.begin());
    };
    auto target = [&] (const column_definition& c) {
        const auto type = c.type->is_reversed() ? c.type->underlying_type() : c.type;
        return column_target{type->get_kind(), type, c.type->is_reversed(), field_of(c), &c};
    };
    for (const auto& c : _schema->partition_key_columns()) {
        _pk.push_back(target(c));
    }
    for (const auto& c : _schema->clustering_key_columns()) {
        _ck.push_back(target(c));
    }
    for (const auto& c : _schema->regular_columns()) {
        _regular.push_back(target(c));
    }

    if (_plan.opts.format == file_format::json) {
        std::vector<std::string> names(_plan.header.begin(), _plan.header.end());
        for (const auto& name : _plan.header) {
            _json_targets.push_back(target(*_schema->get_column_definition(to_bytes(name))));
        }
        _json_values.resize(names.size());
        _json_nested.resize(names.size());
        _json.emplace(std::move(names));
    }

    std::vector<std::pair<uint64_t, uint64_t>> loaded;
    for (const auto& s : _plan.loaded) {
        loaded.emplace_back(dht::token(s.first).unbias(), dht::token(s.last).unbias());
    }
    std::ranges::sort(loaded);
    // Joins the neighbours, in case tablets were merged.
    size_t joined = 0;
    for (size_t i = 1; i < loaded.size(); ++i) {
        auto& last = loaded[joined];
        if (loaded[i].first <= last.second || loaded[i].first == last.second + 1) {
            last.second = std::max(last.second, loaded[i].second);
        } else {
            loaded[++joined] = loaded[i];
        }
    }
    loaded.resize(std::min(loaded.size(), joined + 1));
    auto is_loaded = [&] (uint64_t first, uint64_t last) {
        const auto it = std::ranges::upper_bound(loaded, first, {}, &std::pair<uint64_t, uint64_t>::first);
        return it != loaded.begin() && std::prev(it)->second >= last;
    };
    // Every shard of every node has to come to the same result.
    std::unordered_map<locator::tablet_replica, size_t> assigned;
    for (auto id = std::optional(_tmap->first_tablet()); id; id = _tmap->next_tablet(*id)) {
        const auto& replicas = _tmap->get_tablet_info(*id).replicas;
        if (replicas.empty()) {
            throw std::runtime_error("a tablet has no replicas");
        }
        const auto builder = *std::ranges::min_element(replicas, {}, [&] (const locator::tablet_replica& r) { return assigned[r]; });
        ++assigned[builder];
        std::vector<streaming::node_and_shard> copies;
        for (const auto& r : replicas) {
            if (r != builder) {
                copies.push_back({r.host, r.shard});
            }
        }
        const uint64_t first = _tmap->get_first_token(*id).unbias();
        const uint64_t last = _tmap->get_last_token(*id).unbias();
        const auto width = static_cast<unsigned __int128>(last - first) + 1;
        auto dest = std::ranges::find(_destinations, std::pair(builder.host, builder.shard));
        if (dest == _destinations.end()) {
            dest = _destinations.emplace(_destinations.end(), builder.host, builder.shard);
        }
        _tablets.push_back({builder.host, builder.shard, std::move(copies), first, last, (static_cast<unsigned __int128>(_plan.buckets_per_tablet) << 64) / width,
                is_loaded(first, last), unsigned(dest - _destinations.begin())});
    }
    _tablets_here = std::ranges::count_if(_tablets, [this] (const tablet_target& t) { return is_here(t); });
    for (unsigned b = 0; b < _tablets.size() * _plan.buckets_per_tablet; ++b) {
        if (is_here(target_of_bucket(b))) {
            _buckets.try_emplace(b);
        }
    }

    if (_plan.reads) {
        _source = _plan.copy
            ? co_await make_file_source(seastar::file_handle(*_plan.copy).to_file(), _plan.opts.path)
            : co_await open_source(_db.local(), _plan.opts, true, _as);
        if (!_plan.copy && _source->version() != _plan.version) {
            throw source_error(_plan.opts.path, "it was changed during the load");
        }
    }
    // The buffers that the job needs as long as it runs, so that what is left for the
    // rows is known. If they are more than the budget, the job runs anyway, as it
    // would wait for good otherwise.
    size_t reserve = build_fibers * (1 << 20); // for the writers of sstables
    if (spilling()) {
        reserve += build_fibers * spill_writes * spill_io_size;
    }
    if (_plan.reads) {
        size_t per_fiber = split_size + split_tail + 4 * disk_alignment;
        if (_plan.opts.format == file_format::parquet) {
            // The pages that are read ahead, and those that are decompressed. Splits with
            // larger ones ask for more, see split_memory.
            const size_t leaves = _plan.parquet.groups.empty() ? 1 : std::max<size_t>(1, _plan.parquet.groups.front().columns.size());
            per_fiber = leaves * 2 * (parquet_read_ahead(leaves) + 2 * disk_alignment);
            _pages_per_split = per_fiber;
            _leaf_memory.resize(leaves);
        }
        const unsigned most = _plan.reads && _source->is_remote() ? remote_split_fibers : split_fibers;
        _parse_fibers = std::clamp<size_t>(_budget.total() / 4 / per_fiber, 1, most);
        const unsigned slots = std::clamp<size_t>(_budget.total() / 16 / _plan.chunk_size, 4, max_send_slots);
        _send_slots.signal(slots);
        reserve += _parse_fibers * per_fiber + (_destinations.size() + slots + 2) * _plan.chunk_size;
        _open.resize(_destinations.size());
    }
    _reserved = _budget.reserve(reserve);
    _reserved_bytes = reserve;
    ilog.debug("load {}: shard has {} bytes for loads, {} reserved, {} parse fibers, spills above {}", _plan.session, _budget.total(), reserve, _parse_fibers, high_mark());
    if (spilling()) {
        const auto name = seastar::format("{}/ingest-{}-{}.tmp", _plan.opts.spill_dir, _plan.session, this_shard_id());
        _spill = co_await open_file_dma(name, open_flags::rw | open_flags::create | open_flags::truncate);
        // Nothing to clean up after a crash.
        co_await remove_file(name);
    }
}

unsigned ingest_job::tablet_of(uint64_t token) const {
    return _tmap->get_tablet_id(dht::token::bias(token)).value();
}

unsigned ingest_job::bucket_of(uint64_t token) const {
    const auto id = tablet_of(token);
    const auto& t = _tablets[id];
    const auto sub = unsigned((static_cast<unsigned __int128>(token - t.first) * t.scale) >> 64);
    return id * _plan.buckets_per_tablet + std::min(sub, _plan.buckets_per_tablet - 1);
}

static thread_local shard_counters counters;

const shard_counters& local_counters() {
    return counters;
}

void ingest_job::count() {
    auto add = [] (uint64_t& total, uint64_t now, uint64_t& counted) { total += now - std::exchange(counted, now); };
    add(counters.rows, _stats.rows, _counted.rows);
    add(counters.rejected, _stats.rejected, _counted.rejected);
    add(counters.sstables, _stats.sstables, _counted.sstables);
    add(counters.sstable_bytes, _stats.sstable_bytes, _counted.sstable_bytes);
    add(counters.spilled_bytes, _stats.spilled_bytes, _counted.spilled_bytes);
    add(counters.sent_row_bytes, _stats.sent_row_bytes, _counted.sent_row_bytes);
    add(counters.sent_file_bytes, _stats.sent_file_bytes, _counted.sent_file_bytes);
}

future<std::optional<uint64_t>> ingest_job::claim_split(std::optional<uint64_t> finished) {
    check_abort();
    count();
    // Before they are counted, so that a load which fails for them has them recorded.
    co_await flush_rejects();
    const uint64_t rows = _stats.rows - std::exchange(_reported_rows, _stats.rows);
    const uint64_t rejected = _stats.rejected - std::exchange(_reported_rejected, _stats.rejected);
    co_return co_await ask_leader([=] (load_lead& l) { return l.claim_split(finished.has_value(), rows, rejected); }, [=, this] {
        return ser::ingest_rpc_verbs::send_ingest_claim_split(&_ms, _plan.leader, _as, _plan.session.uuid(), finished.has_value(), rows, rejected);
    });
}

future<json::state> ingest_job::resolve_state(uint64_t split, json::summary change) {
    return ask_leader([=] (load_lead& l) { return l.resolve_state(split, change); }, [=, this] {
        return ser::ingest_rpc_verbs::send_ingest_resolve_state(&_ms, _plan.leader, _as, _plan.session.uuid(), split,
                split_change{change.odd_quotes, change.depth_change, change.depth_change_in_string}).then([] (split_state s) {
            return json::state{s.in_string, s.depth};
        });
    });
}

future<> ingest_job::fail_splits(std::exception_ptr ex) {
    const auto why = seastar::format("{}", ex);
    try {
        co_await ask_leader([why] (load_lead& l) { l.fail_splits(why); }, [this, &why] {
            return ser::ingest_rpc_verbs::send_ingest_fail_splits(&_ms, _plan.leader, _as, _plan.session.uuid(), why);
        });
    } catch (...) {
        // The leader is gone, or notices by itself.
        ilog.debug("could not report a failure: {}", std::current_exception());
    }
}

future<> ingest_job::parse() {
    co_await coroutine::switch_to(_plan.parse_sg);
    if (!_plan.reads) {
        co_await _sends.close();
        co_return;
    }
    co_await coroutine::parallel_for_each(std::views::iota(0u, _parse_fibers), [this] (unsigned) {
        return split_fiber();
    });
    for (unsigned d = 0; d < _open.size(); ++d) {
        // It has no rows if the first one was rejected.
        if (_open[d].size() && chunk_used(_open[d]) > chunk_header) {
            _outbox.emplace_back(d, std::move(_open[d]));
            co_await flush_outbox();
        }
    }
    co_await _sends.close();
    if (_send_error) {
        std::rethrow_exception(_send_error);
    }
}

future<> ingest_job::split_fiber() {
    std::exception_ptr ex;
    std::optional<uint64_t> split;
    try {
        if (_plan.opts.format == file_format::parquet) {
            while ((split = co_await claim_split(split))) {
                co_await parse_parquet_split(_plan.parquet_splits[*split]);
            }
            co_return;
        }
        auto buf = allocate_aligned_buffer<char>(split_size + split_tail + 4 * disk_alignment, disk_alignment);
        while ((split = co_await claim_split(split))) {
            if (_plan.opts.format == file_format::csv) {
                co_await parse_csv_split(*split, buf.get());
            } else if (_plan.json_lines) {
                co_await parse_json_lines(*split, buf.get());
            } else {
                co_await parse_json_objects(*split, buf.get());
            }
        }
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        // The rows before the one that failed the load.
        auto flushed = co_await coroutine::as_future(flush_rejects());
        flushed.ignore_ready_future();
        co_await fail_splits(ex);
        std::rethrow_exception(ex);
    }
}

// Reads less if the file ends before.
future<> ingest_job::read_range(char* to, uint64_t pos, size_t len) {
    // pos is aligned; the read past the end of the file is cut short.
    const size_t piece = _source->is_remote() ? remote_io_size : io_size;
    const size_t pieces = (len + piece - 1) / piece;
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), pieces), [&] (size_t i) {
        const size_t off = i * piece;
        return _source->read(to + off, pos + off, std::min<uint64_t>({piece, len - off, _plan.file_size - (pos + off)}));
    });
}

// A row belongs to the split that holds the newline before it.
future<> ingest_job::parse_csv_split(uint64_t split, char* buf) {
    const uint64_t start = _plan.data_start + split * split_size;
    const size_t own = std::min<uint64_t>(split_size, _plan.file_size - start);
    uint64_t pos = align_down(start, uint64_t(disk_alignment));
    size_t len = std::min<uint64_t>(own + split_tail, _plan.file_size - start);
    co_await read_range(buf, pos, len + (start - pos));

    const char* data = buf + (start - pos);
    bool in_quotes = (co_await resolve_state(split, {.odd_quotes = _scanner.odd_quotes(data, own)})).in_string;

    static thread_local std::vector<uint32_t> index(index_step);
    std::vector<std::pair<uint32_t, uint32_t>> fields;
    fields.reserve(_plan.fields + 1);
    bool skipping = split > 0;
    uint32_t field_start = 0;
    uint32_t row_start = 0;
    const char* base = data;
    bool done = false;

    // Returns true once all rows of the split are done.
    auto consume = [&] (const char* p, size_t from, size_t n) {
        const size_t count = _scanner.index(p + from, n, from, in_quotes, index.data());
        for (size_t k = 0; k < count; ++k) {
            const uint32_t at = index[k];
            const bool newline = p[at] == '\n';
            if (skipping) {
                if (!newline) {
                    continue;
                }
                skipping = false;
            } else {
                if (fields.size() <= _plan.fields) {
                    fields.emplace_back(field_start, at);
                }
                field_start = at + 1;
                if (!newline) {
                    continue;
                }
                _row_position = start + row_start;
                add_csv_row(p, fields);
                fields.clear();
            }
            field_start = row_start = at + 1;
            if (p == base && row_start > own) {
                return true;
            }
        }
        return false;
    };

    for (size_t off = 0; off < len && !done; off += index_step) {
        const auto t0 = clock_type::now();
        done = consume(data, off, std::min(index_step, len - off));
        _stats.parse_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());
        co_await flush_outbox();
        co_await coroutine::maybe_yield();
    }
    if (done || skipping) {
        co_return;
    }
    if (start + len == _plan.file_size) {
        // The last row of the file may lack its newline.
        if (row_start < len) {
            fields.emplace_back(field_start, len);
            _row_position = start + row_start;
            add_csv_row(data, fields);
            co_await flush_outbox();
        }
        co_return;
    }
    // The last row is longer than the tail that was read with the split.
    throw std::runtime_error(seastar::format("the row at offset {} is longer than {} bytes", start + row_start, split_tail));
}

// The reasons name columns and types but never hold values: anyone who may read
// system.imports or system_distributed.import_rejects would see them.
sstring ingest_job::position_of(uint64_t position) const {
    return _plan.opts.format == file_format::parquet ? seastar::format("row {}", position) : seastar::format("the row at byte {}", position);
}

void ingest_job::reject(sstring reason) {
    if (_stats.rejected >= _plan.opts.max_rejected_rows) {
        throw std::runtime_error(seastar::format("{} was rejected on node {}: {}", position_of(_row_position), _me, reason));
    }
    ++_stats.rejected;
    if (_rejects.size() < max_recorded_rejects) {
        _rejects.push_back({int64_t(_row_position), std::move(reason)});
    }
}

static thread_local cql3::query_processor* local_qp = nullptr;

future<> ingest_job::flush_rejects() {
    if (_rejects.empty() || !_plan.opts.task) {
        _rejects.clear();
        co_return;
    }
    static const sstring insert = seastar::format("INSERT INTO {}.{} (task_id, file, position, host_id, reason) VALUES (?, ?, ?, ?, ?)",
            db::system_distributed_keyspace::NAME, db::system_distributed_keyspace::IMPORT_REJECTS);
    auto rejects = std::exchange(_rejects, {});
    co_await max_concurrent_for_each(rejects, 16, [this] (const rejected_row& r) {
        return local_qp->execute_internal(insert, db::consistency_level::ONE, {_plan.opts.task, int32_t(_plan.opts.file_index), r.position, _me.uuid(), r.reason},
                cql3::query_processor::cache_internal::yes).discard_result();
    });
}

void ingest_job::add_csv_row(const char* data, field_span fields) {
    const size_t text = fields.back().second - fields.front().first;
    if (fields.size() != _plan.fields) {
        if (fields.size() == 1 && text <= 1) {
            return; // empty line
        }
        reject(seastar::format("{} fields instead of {}", fields.size(), _plan.fields));
        return;
    }

    static thread_local std::string unquoted;
    // Returns the text of a field, or nullopt for null: an empty field without quotes.
    auto text_of = [&] (int field) -> std::optional<std::string_view> {
        std::string_view s(data + fields[field].first, fields[field].second - fields[field].first);
        if (size_t(field) + 1 == fields.size() && !s.empty() && s.back() == '\r') {
            s.remove_suffix(1);
        }
        if (s.empty()) {
            return std::nullopt;
        }
        if (s.front() != '"') {
            return s;
        }
        if (s.size() < 2 || s.back() != '"') {
            return s;
        }
        s = s.substr(1, s.size() - 2);
        if (s.find('"') == s.npos) {
            return s;
        }
        unquoted.clear();
        for (size_t i = 0; i < s.size(); ++i) {
            unquoted.push_back(s[i]);
            if (s[i] == '"' && i + 1 < s.size() && s[i + 1] == '"') {
                ++i;
            }
        }
        return unquoted;
    };
    add_row(text, [&] (const column_target& c, char*& out) {
        if (c.field < 0) {
            return cell_state::absent;
        }
        const auto s = text_of(c.field);
        return !s ? cell_state::null : convert(c, *s, out) ? cell_state::value : cell_state::invalid;
    });
}

// Buffers a row. write(column, out) appends the serialized value of a column,
// in at most 16 bytes plus its share of `bound`.
template <typename Write>
void ingest_job::add_row(size_t bound, Write&& write) {
    static thread_local std::vector<char> key;
    key.resize(bound + 18 * (_pk.size() + _ck.size()) + 16);
    char* out = key.data();
    // Returns why the key can't be written.
    auto add_key = [&] (const std::vector<column_target>& cols) -> std::optional<sstring> {
        for (const auto& c : cols) {
            char* const size_at = out;
            out += 2;
            const auto state = write(c, out);
            if (state != cell_state::value) {
                return seastar::format("{} for key column {}", state == cell_state::invalid ? "not a valid " + c.type->cql3_type_name() : sstring("no value"), c.def->name_as_text());
            }
            const size_t n = out - size_at - 2;
            if (n > std::numeric_limits<uint16_t>::max()) {
                return seastar::format("key column {} is longer than 64 KiB", c.def->name_as_text());
            }
            char* p = size_at;
            write_be_int(p, uint16_t(n));
        }
        return std::nullopt;
    };

    if (auto why = add_key(_pk)) {
        reject(std::move(*why));
        return;
    }
    const size_t pk_size = out - key.data();
    const bytes_view pk(reinterpret_cast<const int8_t*>(key.data()), pk_size);
    uint64_t token;
    if (_pk.size() == 1) {
        if (pk_size == 2) {
            reject(seastar::format("empty partition key {}", _pk[0].def->name_as_text()));
            return;
        }
        // A single component is hashed without its length.
        std::array<uint64_t, 2> hash;
        utils::murmur_hash::hash3_x64_128(pk.substr(2), 0, hash);
        token = dht::token(int64_t(hash[0])).unbias();
    } else {
        token = dht::get_token(*_schema, partition_key_view::from_bytes(pk)).unbias();
    }
    char* const ck_at = out;
    if (auto why = add_key(_ck)) {
        reject(std::move(*why));
        return;
    }
    const size_t ck_size = out - ck_at;
    if (pk_size > std::numeric_limits<uint16_t>::max() || ck_size > std::numeric_limits<uint16_t>::max()) {
        reject("the key is longer than 64 KiB");
        return;
    }

    const auto& target = _tablets[tablet_of(token)];
    const unsigned dest = target.dest;
    const size_t row_bound = align_up(sizeof(row_header) + pk_size + ck_size + bound + 20 * _regular.size(), size_t(8));
    char* const row = reserve(dest, row_bound);
    char* p = row + sizeof(row_header);
    std::memcpy(p, key.data(), pk_size + ck_size);
    p += pk_size + ck_size;
    for (const auto& c : _regular) {
        char* const size_at = p;
        p += 4;
        int32_t n = no_cell;
        const auto state = write(c, p);
        if (state == cell_state::invalid) {
            reject(seastar::format("not a valid {} for column {}", c.type->cql3_type_name(), c.def->name_as_text()));
            return;
        }
        if (state == cell_state::value) {
            n = p - size_at - 4;
        } else if (state == cell_state::null && _plan.opts.delete_nulls) {
            n = deleted_cell;
        }
        write_unaligned<int32_t>(size_at, n);
    }
    const size_t size = align_up(size_t(p - row), size_t(8));
    *reinterpret_cast<row_header*>(row) = row_header{
        .size = uint32_t(size),
        .pk_size = uint16_t(pk_size),
        .ck_size = uint16_t(ck_size),
        .token = token,
        .ck_prefix = _ck.empty() ? 0 : order_prefix(_ck[0], ck_at + 2, net::ntoh(read_unaligned<uint16_t>(ck_at))),
    };
    if (!target.loaded) {
        commit(dest, size);
    }
    ++_stats.rows;
}

static bool takes_nested_json(const column_target& c) {
    using kind = abstract_type::kind;
    switch (c.kind) {
    case kind::list:
    case kind::set:
    case kind::map:
    case kind::tuple:
    case kind::user:
    case kind::vector:
        return true;
    default:
        return false;
    }
}

static cell_state convert_json(const column_target& c, const json::value& v, char*& out) {
    using kind = abstract_type::kind;
    using type = json::value::kind;
    const bool text = c.kind == kind::utf8 || c.kind == kind::ascii;
    static thread_local std::string unescaped;
    std::string_view s = v.text;
    switch (v.type) {
    case type::missing:
    case type::null:
        return cell_state::null;
    case type::string:
        if (v.escaped) {
            unescaped.clear();
            if (!json::unescape(s, unescaped)) {
                return cell_state::invalid;
            }
            s = unescaped;
        }
        if (c.kind == kind::bytes) {
            // As in INSERT JSON.
            if (!s.starts_with("0x")) {
                return cell_state::invalid;
            }
            s.remove_prefix(2);
        }
        break;
    case type::number:
        if (c.kind == kind::bytes) {
            return cell_state::invalid;
        }
        break;
    case type::boolean:
        if (c.kind != kind::boolean && !text) {
            return cell_state::invalid;
        }
        break;
    case type::nested:
        // A text column gets the JSON itself.
        if (!text || !rjson::try_parse(s)) {
            return cell_state::invalid;
        }
        break;
    }
    return convert(c, s, out) ? cell_state::value : cell_state::invalid;
}

// Adds the object that was just parsed to _json_values.
void ingest_job::add_json_row(std::string_view text, const char* problem) {
    if (problem) {
        reject(problem);
        return;
    }
    size_t bound = 0;
    for (size_t i = 0; i < _json_values.size(); ++i) {
        auto& v = _json_values[i];
        bound += v.text.size();
        if (v.type == json::value::kind::missing || v.type == json::value::kind::null || !takes_nested_json(_json_targets[i])) {
            continue;
        }
        try {
            const bool quoted = v.type == json::value::kind::string;
            const std::string_view raw(v.text.data() - quoted, v.text.size() + 2 * quoted);
            const auto& type = *_json_targets[i].type;
            _json_nested[i] = from_json_object(type, rjson::parse(raw));
            type.validate(_json_nested[i]);
        } catch (...) {
            reject(seastar::format("not a valid {} for column {}", _json_targets[i].type->cql3_type_name(), _json_targets[i].def->name_as_text()));
            return;
        }
        bound += _json_nested[i].size();
    }
    add_row(bound, [&] (const column_target& c, char*& out) {
        const auto& v = _json_values[c.field];
        if (v.type != json::value::kind::missing && v.type != json::value::kind::null && takes_nested_json(c)) {
            const auto& b = _json_nested[c.field];
            std::memcpy(out, b.data(), b.size());
            out += b.size();
            return cell_state::value;
        }
        return convert_json(c, v, out);
    });
}

void ingest_job::add_json_line(std::string_view line) {
    while (!line.empty() && json::is_space(line.back())) {
        line.remove_suffix(1);
    }
    while (!line.empty() && json::is_space(line.front())) {
        line.remove_prefix(1);
    }
    if (line.empty()) {
        return;
    }
    const char* p = line.data();
    const char* const end = p + line.size();
    const char* problem = nullptr;
    if (_json->parse(p, end, _json_values, problem) != json::object_parser::status::ok || p != end) {
        reject("malformed JSON");
        return;
    }
    add_json_row(line, problem);
}

// Returns a buffer and the offset in it of the byte at `pos`.
future<std::pair<temporary_buffer<char>, size_t>> ingest_job::read_at(uint64_t pos, size_t len) {
    const uint64_t from = align_down(pos, uint64_t(disk_alignment));
    const size_t skip = pos - from;
    auto buf = temporary_buffer<char>::aligned(disk_alignment, align_up(len + skip, disk_alignment));
    co_await read_range(buf.get_write(), from, len + skip);
    co_return std::pair(std::move(buf), skip);
}

// As in CSV, a row belongs to the split that holds the newline before it.
// JSON has no newlines inside strings, so nothing else is needed.
future<> ingest_job::parse_json_lines(uint64_t split, char* buf) {
    const uint64_t start = _plan.data_start + split * split_size;
    const size_t own = std::min<uint64_t>(split_size, _plan.file_size - start);
    const uint64_t pos = align_down(start, uint64_t(disk_alignment));
    const size_t len = std::min<uint64_t>(own + split_tail, _plan.file_size - start);
    co_await read_range(buf, pos, len + (start - pos));
    const char* const data = buf + (start - pos);
    const bool last = start + len == _plan.file_size;

    auto newline = [] (const char* p, size_t from, size_t to) {
        const auto* at = static_cast<const char*>(std::memchr(p + from, '\n', to - from));
        return at ? size_t(at - p) : to;
    };
    size_t at = 0;
    if (split) {
        at = newline(data, 0, own) + 1;
    }
    while (at <= own && at < len) {
        const auto t0 = clock_type::now();
        const size_t step = std::min(at + index_step, own + 1);
        size_t end = at;
        while (at < step && at < len) {
            end = newline(data, at, len);
            if (end == len && !last) {
                break;
            }
            _row_position = start + at;
            add_json_line({data + at, end - at});
            at = end + 1;
        }
        _stats.parse_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());
        co_await flush_outbox();
        co_await coroutine::maybe_yield();
        if (end == len && !last) {
            // The row goes on past the tail that was read with the split, so it
            // is the last one.
            for (size_t size = 4 * split_tail;; size *= 4) {
                const size_t n = std::min<uint64_t>(size, _plan.file_size - (start + at));
                auto [more, skip] = co_await read_at(start + at, n);
                end = newline(more.get() + skip, 0, n);
                if (end < n || start + at + n == _plan.file_size) {
                    _row_position = start + at;
                    add_json_line({more.get() + skip, end});
                    break;
                }
                if (size >= max_json_row) {
                    throw std::runtime_error(seastar::format("the row at offset {} is longer than {} bytes", start + at, max_json_row));
                }
            }
            co_await flush_outbox();
            break;
        }
    }
}

// Objects in an array, or that follow each other in any layout. An object
// belongs to the split that holds its first character.
future<> ingest_job::parse_json_objects(uint64_t split, char* buf) {
    const uint64_t start = _plan.data_start + split * split_size;
    const size_t own = std::min<uint64_t>(split_size, _plan.file_size - start);
    // Backslashes before the split decide whether its first character is escaped.
    const uint64_t pos = align_down(start - std::min<uint64_t>(start, disk_alignment), uint64_t(disk_alignment));
    const size_t len = std::min<uint64_t>(own + split_tail, _plan.file_size - start);
    co_await read_range(buf, pos, len + (start - pos));
    const char* const data = buf + (start - pos);
    const bool last = start + len == _plan.file_size;
    auto malformed = [&] (size_t at, const char* why) {
        return std::runtime_error(seastar::format("malformed JSON at offset {}: {}", start + at, why));
    };

    size_t backslashes = 0;
    while (backslashes < start - pos && data[-ptrdiff_t(backslashes) - 1] == '\\') {
        ++backslashes;
    }
    if (backslashes >= disk_alignment) {
        throw malformed(0, "too many backslashes in a row");
    }
    bool escaped = backslashes & 1;
    const auto change = json::summarize(data, own, escaped);
    auto state = co_await resolve_state(split, change);
    if (split + 1 == _plan.splits) {
        const auto final_state = change.apply(state);
        if (final_state.in_string || final_state.depth != (_plan.json_array ? -1 : 0)) {
            throw std::runtime_error("malformed JSON: the file ends inside a value, or its brackets don't match");
        }
    }
    // Skip the rest of the object that the split starts in.
    size_t at = 0;
    if (state.in_string && state.depth <= 0) {
        throw malformed(0, "a string where an object was expected");
    }
    for (; (state.in_string || state.depth > 0) && at < own; ++at) {
        const char c = data[at];
        if (escaped) {
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else if (c == '"') {
            state.in_string = !state.in_string;
        } else if (!state.in_string) {
            state.depth += (c == '{' || c == '[') - (c == '}' || c == ']');
        }
    }
    bool ended = state.depth < 0;

    while (at < own) {
        const auto t0 = clock_type::now();
        const size_t step = std::min(at + index_step, own);
        const char* problem = nullptr;
        bool partial = false;
        while (at < step) {
            const char c = data[at];
            if (json::is_space(c) || (c == ',' && !ended)) {
                ++at;
                continue;
            }
            if (c == ']' && _plan.json_array && !ended) {
                ended = true;
                ++at;
                continue;
            }
            if (c != '{' || ended) {
                throw malformed(at, ended ? "text after the end of the array" : "expected an object");
            }
            const char* p = data + at;
            problem = nullptr;
            const auto status = _json->parse(p, data + len, _json_values, problem);
            if (status == json::object_parser::status::incomplete && !last) {
                partial = true;
                break;
            }
            if (status != json::object_parser::status::ok) {
                throw malformed(at, "bad object");
            }
            _row_position = start + at;
            add_json_row({data + at, size_t(p - (data + at))}, problem);
            at = p - data;
        }
        _stats.parse_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());
        co_await flush_outbox();
        co_await coroutine::maybe_yield();
        if (partial) {
            // The object ends past the tail that was read, so it is the last one.
            for (size_t size = 4 * split_tail;; size *= 4) {
                const size_t n = std::min<uint64_t>(size, _plan.file_size - (start + at));
                auto [more, skip] = co_await read_at(start + at, n);
                const char* const from = more.get() + skip;
                const char* p = from;
                problem = nullptr;
                const auto status = _json->parse(p, from + n, _json_values, problem);
                if (status == json::object_parser::status::ok) {
                    _row_position = start + at;
                    add_json_row({from, size_t(p - from)}, problem);
                    break;
                }
                if (status == json::object_parser::status::malformed || start + at + n == _plan.file_size) {
                    throw malformed(at, "bad object");
                }
                if (size >= max_json_row) {
                    throw std::runtime_error(seastar::format("the row at offset {} is longer than {} bytes", start + at, max_json_row));
                }
            }
            co_await flush_outbox();
            break;
        }
    }
}

static parquet::target parquet_target(const column_target& c) {
    using kind = abstract_type::kind;
    using t = parquet::target;
    switch (c.kind) {
    case kind::byte: return t::tinyint;
    case kind::short_kind: return t::smallint;
    case kind::int32: return t::int32;
    case kind::long_kind: return t::bigint;
    case kind::varint: return t::varint;
    case kind::decimal: return t::decimal;
    case kind::float_kind: return t::float32;
    case kind::double_kind: return t::float64;
    case kind::boolean: return t::boolean;
    case kind::utf8: return t::text;
    case kind::ascii: return t::ascii;
    case kind::bytes: return t::blob;
    case kind::uuid: return t::uuid;
    case kind::timeuuid: return t::timeuuid;
    case kind::timestamp: return t::timestamp;
    case kind::simple_date: return t::date;
    case kind::time: return t::time;
    case kind::inet:
    case kind::duration:
        return t::from_text;
    default:
        return t::unsupported;
    }
}

static parquet::column_decoder::text_parser text_parser(const column_target& c) {
    return [c] (std::string_view s, char*& out) { return convert(c, s, out); };
}

static parquet::cql_shape nested_shape(data_type type) {
    using kind = abstract_type::kind;
    using k = parquet::cql_shape::kind;
    if (type->is_reversed()) {
        type = type->underlying_type();
    }
    parquet::cql_shape x;
    auto set_order = [&x] (data_type t) {
        x.compare = [t] (std::string_view a, std::string_view b) { return t->compare(to_bytes_view(a), to_bytes_view(b)); };
    };
    switch (type->get_kind()) {
    case kind::list:
        x.type = k::list;
        x.children.push_back(nested_shape(static_cast<const list_type_impl&>(*type).get_elements_type()));
        break;
    case kind::set: {
        const auto elements = static_cast<const set_type_impl&>(*type).get_elements_type();
        x.type = k::set;
        x.children.push_back(nested_shape(elements));
        set_order(elements);
        break;
    }
    case kind::map: {
        const auto& m = static_cast<const map_type_impl&>(*type);
        x.type = k::map;
        x.children.push_back(nested_shape(m.get_keys_type()));
        x.children.push_back(nested_shape(m.get_values_type()));
        set_order(m.get_keys_type());
        break;
    }
    case kind::vector: {
        const auto& v = static_cast<const vector_type_impl&>(*type);
        x.type = k::vector;
        x.children.push_back(nested_shape(v.get_elements_type()));
        x.dimension = v.get_dimension();
        x.fixed_size = v.get_elements_type()->value_length_if_fixed().value_or(0);
        break;
    }
    case kind::tuple:
    case kind::user: {
        const auto& t = static_cast<const tuple_type_impl&>(*type);
        x.type = k::tuple;
        for (const auto& field : t.all_types()) {
            x.children.push_back(nested_shape(field));
        }
        if (type->is_user_type()) {
            const auto& u = static_cast<const user_type_impl&>(*type);
            x.type = k::user;
            for (size_t i = 0; i < u.size(); ++i) {
                x.field_names.emplace_back(u.field_name_as_string(i));
            }
        }
        break;
    }
    default: {
        const column_target c{type->get_kind(), type, false, 0};
        x.to = parquet_target(c);
        x.parse_text = text_parser(c);
    }
    }
    return x;
}

static parquet::column_decoder make_decoder(const parquet::column_info& info, const column_target& c) {
    return parquet::column_decoder(info, parquet_target(c), text_parser(c));
}

// The memory for the pages of one split: a part of what the job reserved and, if its
// pages are larger, some of the budget.
//
// Splits hold pages while they wait for the shards that their rows are sent to, and
// while they wait for more pages. To not wait for each other for good, a split first
// needs to be let in (memory_budget::has_room_for_pages()), which counts what it's going
// to take. All that were let in fit in the budget together, so a split that was only
// waits for rows to be written out. One that is not let in must give up its pages.
class ingest_job::split_memory {
    ingest_job& _job;
    size_t _used = 0;
    // Of the budget
    size_t _pages = 0;
    semaphore_units<> _units;

    // The most of the budget that one split may have, which leaves some for rows.
    size_t limit() const {
        const size_t total = _job._budget.total(), others = _job._reserved_bytes + total / 8;
        return std::max(total > others ? total - others : 0, min_page_memory);
    }
    // Once it was let in
    future<> take(size_t n) {
        auto& b = _job._budget;
        const bool fits = n <= b.available_to_wait_for();
        b.add_pages(n);
        _pages += n;
        _job._evict.signal(); // there is less room for rows
        if (!fits) {
            // Other loads reserved too much, and may run for long.
            _units.adopt(consume_units(b.units(), n));
        } else if (auto u = try_get_units(b.units(), n)) {
            _units.adopt(std::move(*u));
        } else {
            ilog.debug("load {}: waits for {} bytes for pages, {} of {} used", _job._plan.session, n, b.used(), b.total());
            _job.relieve_pressure();
            _units.adopt(co_await get_units(b.units(), n, _job._as));
        }
        b.noted();
    }
public:
    // There is no room for the pages that a split needs next to those that it has.
    struct no_room : std::exception {
        const char* what() const noexcept override { return "no memory for a Parquet page"; }
    };

    explicit split_memory(ingest_job& job) : _job(job), _units(job._budget.units(), 0) {}
    split_memory(split_memory&&) = delete;
    ~split_memory() { release(); }

    // All pages must be gone.
    void release() noexcept {
        _units.return_all();
        _job._budget.remove_pages(std::exchange(_pages, 0));
        _used = 0;
    }

    // Sets aside what the pages so far suggest that the split needs. Holds nothing while
    // it waits to be let in.
    future<> prepare() {
        const size_t expected = std::ranges::fold_left(_job._leaf_memory, size_t(0), std::plus());
        if (expected <= _job._pages_per_split) {
            co_return;
        }
        // It may not need as much, if the largest pages of the columns are in different places.
        const size_t n = std::min(expected - _job._pages_per_split, limit());
        const auto turn = co_await get_units(_job._budget.turn(), 1, _job._as);
        co_await _job._budget.room().wait([&] { return _job._budget.has_room_for_pages(0, n); });
        _job.check_abort();
        co_await take(n);
    }

    // A column chunk that had `before` bytes needs `now`, at least for a moment.
    future<> resize(size_t leaf, size_t& before, size_t now) {
        static constexpr size_t step = 256 << 10;
        auto& largest = _job._leaf_memory[leaf];
        if (now > largest) {
            largest = align_up(now, step);
        }
        _used += now;
        _used -= std::exchange(before, now);
        if (_used <= _job._pages_per_split + _pages) {
            co_return;
        }
        const size_t lacks = _used - _job._pages_per_split - _pages, most = limit();
        if (_pages + lacks > most) {
            throw std::runtime_error(seastar::format("a shard needs {} MiB of memory for the pages of the Parquet file, but may use only {} MiB. "
                    "Write the file with smaller pages, or set a larger import_memory_fraction", (_used + (1 << 20) - 1) >> 20, (_job._pages_per_split + most) >> 20));
        }
        const size_t n = std::min(align_up(lacks, step), most - _pages);
        if (!_job._budget.has_room_for_pages(_pages, n) || utils::get_local_injector().enter("ingest_no_room_for_pages")) {
            throw no_room();
        }
        co_await take(n);
    }
};

// Reads the pages of one column chunk for the rows of a split.
struct ingest_job::parquet_chunk_reader {
    ingest_job& job;
    split_memory& memory;
    const size_t number; // of the leaf
    const parquet::column_chunk& chunk;
    parquet::column_decoder& decoder;
    // Set for a leaf of a nested column
    parquet::leaf_reader* const leaf;
    const size_t read_ahead;
    uint64_t skip; // rows before the split, unless `leaf` takes care of them
    uint64_t pos;
    uint64_t end;
    temporary_buffer<char> window;
    uint64_t window_pos = 0;
    temporary_buffer<char> page;
    size_t dictionary = 0; // bytes
    size_t counted = 0; // in `memory`

    parquet_chunk_reader(ingest_job& j, split_memory& m, size_t n, const parquet::column_chunk& c, parquet::column_decoder& d, parquet::leaf_reader* l, size_t ahead, uint64_t first_row)
        : job(j)
        , memory(m)
        , number(n)
        , chunk(c)
        , decoder(d)
        , leaf(l)
        , read_ahead(ahead)
        , skip(d.column().max_repetition ? 0 : first_row)
        , pos(c.start)
        , end(c.start + c.size)
    {}

    const char* data() const { return available() ? window.get() + (pos - window_pos) : ""; }
    size_t available() const { return pos < window_pos + window.size() ? std::min(end, window_pos + window.size()) - pos : 0; }

    // Makes the next `n` bytes of the chunk available, or what is left of it.
    future<> fetch(size_t n) {
        n = std::min<uint64_t>(n, end - pos);
        if (available() >= n) {
            co_return;
        }
        const uint64_t from = align_down(pos, uint64_t(disk_alignment));
        const size_t wanted = std::max(n, skip ? size_t(disk_alignment) : read_ahead);
        const size_t len = std::min<uint64_t>(pos - from + wanted, end - from);
        if (!available()) {
            window = {};
        }
        const size_t size = align_up(len, disk_alignment);
        co_await needs(size);
        auto next = temporary_buffer<char>::aligned(disk_alignment, size);
        size_t kept = 0;
        if (available()) {
            // At most what was read ahead, or the header of a page.
            kept = window_pos + window.size() - from;
            std::memcpy(next.get_write(), window.get() + (from - window_pos), kept);
        }
        window = std::move(next);
        window_pos = from;
        co_await needs(0);
        // Fills all of it, as what follows `len` is used later.
        co_await job.read_range(window.get_write() + kept, from + kept, window.size() - kept);
    }

    // Counts the memory that it has, and `more` that it's about to allocate.
    future<> needs(size_t more) {
        return memory.resize(number, counted, window.size() + page.size() + dictionary + more);
    }

    // Reads and decompresses a page, and gives it to the decoder.
    future<> load(const parquet::page_header& h) {
        const bool is_dictionary = h.type == parquet::page_header::kind::dictionary;
        co_await fetch(h.size);
        if (page.size() < h.uncompressed_size) {
            page = {};
            const size_t size = align_up(size_t(h.uncompressed_size), disk_alignment);
            co_await needs(size);
            page = temporary_buffer<char>::aligned(disk_alignment, size);
        }
        if (is_dictionary) {
            // A copy of the values, and where each is.
            dictionary = size_t(h.uncompressed_size) + size_t(h.values) * sizeof(parquet::cell);
        }
        const size_t lengths = decoded_lengths(h);
        co_await needs(lengths);
        auto decode = [&] (const parquet::pause_function& pause) {
            parquet::decompress_page(h, chunk.compression, data(), page.get_write(), pause);
            if (is_dictionary) {
                decoder.set_dictionary(h, page.get(), pause);
            } else {
                decoder.start_page(h, page.get(), pause);
            }
        };
        if (std::max(h.size, h.uncompressed_size) <= max_page_at_once) {
            decode({});
        } else {
            co_await seastar::async([&] { decode([] { seastar::thread::maybe_yield(); }); });
        }
        pos += h.size;
        if (available() < disk_alignment) {
            // It may be much larger than what is read ahead.
            window = {};
            co_await needs(lengths);
        }
    }

    // The decoder keeps the lengths of all strings of a page with these encodings.
    static size_t decoded_lengths(const parquet::page_header& h) {
        switch (h.values_encoding) {
        case parquet::encoding::delta_length_byte_array: return h.values * sizeof(int64_t);
        case parquet::encoding::delta_byte_array: return h.values * sizeof(int64_t) * 2;
        default: return 0;
        }
    }

    // Moves to the next page that has rows of the split. Returns false at the
    // end of the chunk.
    future<bool> next_page() {
        while (!decoder.remaining()) {
            if (pos == end) {
                co_return false;
            }
            std::optional<parquet::page_header> h;
            for (size_t n = 1024; !h; n *= 4) {
                co_await fetch(n);
                try {
                    h = parquet::parse_page_header(data(), available());
                } catch (const parquet::truncated_error&) {
                    if (available() == end - pos || n > (16 << 20)) {
                        throw;
                    }
                }
            }
            pos += h->header_size;
            if (h->size > end - pos) {
                throw parquet::truncated_error();
            }
            using kind = parquet::page_header::kind;
            if (h->type == kind::dictionary) {
                co_await load(*h);
            } else if (leaf && leaf->skip_page(*h)) {
                pos += h->size;
            } else if (h->type == kind::other || h->values <= skip) {
                skip -= h->type == kind::other ? 0 : h->values;
                pos += h->size;
            } else {
                co_await load(*h);
                while (skip) {
                    const auto n = std::min<uint64_t>(skip, 8192);
                    decoder.read(n, nullptr);
                    skip -= n;
                    co_await coroutine::maybe_yield();
                }
            }
            co_await coroutine::maybe_yield();
        }
        co_return true;
    }
};

// Reads one column of the table, from one chunk or, if it's nested, several.
struct ingest_job::parquet_column {
    ingest_job& job;
    std::optional<parquet::column_decoder> flat;
    std::optional<parquet::nested_reader> nested;
    std::deque<parquet_chunk_reader> chunks;
    std::vector<parquet::cell> cells;

    parquet_column(ingest_job& j, split_memory& memory, const parquet::schema_node& c, const column_target& to, const parquet::row_group& group, size_t ahead, uint64_t first_row)
        : job(j)
        , cells(parquet_batch)
    {
        if (c.nested) {
            nested.emplace(c, nested_shape(to.type), first_row);
            for (auto& leaf : nested->leaves()) {
                const auto& info = leaf.decoder().column();
                // Fields of structures without a list have one entry per row, so
                // leaving out rows is up to the chunk reader.
                chunks.emplace_back(j, memory, info.leaf, group.columns[info.leaf], leaf.decoder(), &leaf, ahead, first_row);
            }
        } else {
            flat.emplace(make_decoder(c, to));
            chunks.emplace_back(j, memory, c.leaf, group.columns[c.leaf], *flat, nullptr, ahead, first_row);
        }
    }

    uint32_t rows() const { return flat ? flat->remaining() : nested->rows(); }

    // Makes at least one row available.
    future<> prepare() {
        co_await coroutine::parallel_for_each(chunks, [this] (parquet_chunk_reader& c) -> future<> {
            if (!c.leaf) {
                if (!co_await c.next_page()) {
                    throw parquet::truncated_error();
                }
                co_return;
            }
            auto& leaf = *c.leaf;
            while (!leaf.rows()) {
                if (leaf.finished()) {
                    throw parquet::truncated_error();
                }
                if (!c.decoder.remaining()) {
                    leaf.detach();
                    if (!co_await c.next_page()) {
                        leaf.finish();
                        continue;
                    }
                }
                const auto t0 = clock_type::now();
                leaf.fill();
                job._stats.parse_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());
                co_await coroutine::maybe_yield();
            }
        });
    }

    void read(uint32_t n) {
        if (flat) {
            flat->read(n, cells.data());
        } else {
            nested->read(n, cells.data());
        }
    }
};

future<> ingest_job::parse_parquet_split(const parquet_split& split) {
    const auto& group = _plan.parquet.groups[split.group];
    const size_t n_columns = _plan.parquet.columns.size();
    std::vector<const column_target*> targets(n_columns);
    for (const auto* cols : {&_pk, &_ck, &_regular}) {
        for (const auto& c : *cols) {
            if (c.field >= 0) {
                targets[c.field] = &c;
            }
        }
    }
    split_memory memory(*this);
    std::vector<std::unique_ptr<parquet_column>> columns;

    for (uint64_t done = 0; done < split.rows;) {
        if (columns.empty()) {
            co_await memory.prepare();
            for (size_t i = 0; i < n_columns; ++i) {
                columns.push_back(std::make_unique<parquet_column>(*this, memory, _plan.parquet.columns[i], *targets[i], group,
                        parquet_read_ahead(group.columns.size()), split.first_row + done));
            }
        }
        auto prepared = co_await coroutine::as_future(parallel_for_each(columns, [] (std::unique_ptr<parquet_column>& c) { return c->prepare(); }));
        if (prepared.failed()) {
            auto ex = prepared.get_exception();
            if (!try_catch<split_memory::no_room>(ex)) {
                std::rethrow_exception(ex);
            }
            // Goes on from the same row, once there is room for all pages that it needs.
            ilog.debug("load {}: gives up its Parquet pages at row {} of the split", _plan.session, done);
            columns.clear();
            memory.release();
            check_abort();
            co_await coroutine::maybe_yield();
            continue;
        }
        const auto t0 = clock_type::now();
        check_abort();
        uint32_t n = std::min<uint64_t>(parquet_batch, split.rows - done);
        for (const auto& c : columns) {
            n = std::min(n, c->rows());
        }
        for (auto& c : columns) {
            c->read(n);
        }
        for (uint32_t i = 0; i < n; ++i) {
            size_t bound = 0;
            for (const auto& c : columns) {
                bound += std::max(c->cells[i].size, 0);
            }
            _row_position = group.first_row + split.first_row + done + i;
            add_row(bound, [&] (const column_target& c, char*& out) {
                if (c.field < 0) {
                    return cell_state::absent;
                }
                const auto& cell = columns[c.field]->cells[i];
                if (cell.size < 0) {
                    return cell.size == parquet::cell::null ? cell_state::null : cell_state::invalid;
                }
                if (cell.size) {
                    std::memcpy(out, cell.data, cell.size);
                    out += cell.size;
                }
                return cell_state::value;
            });
        }
        done += n;
        _stats.parse_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());
        co_await flush_outbox();
        co_await coroutine::maybe_yield();
    }
}

char* ingest_job::reserve(unsigned b, size_t n) {
    auto& c = _open[b];
    if (c.size() && chunk_used(c) + n > c.size()) {
        _outbox.emplace_back(b, std::move(c));
        c = {};
    }
    if (!c.size()) {
        if (n + chunk_header > _plan.chunk_size) {
            throw std::runtime_error(seastar::format("row of {} bytes is larger than a chunk", n));
        }
        c = chunk::aligned(disk_alignment, _plan.chunk_size);
        set_chunk_used(c, chunk_header);
    }
    return c.get_write() + chunk_used(c);
}

void ingest_job::commit(unsigned b, size_t n) {
    set_chunk_used(_open[b], chunk_used(_open[b]) + n);
}

future<> ingest_job::flush_outbox() {
    while (!_outbox.empty()) {
        if (_send_error) {
            std::rethrow_exception(_send_error);
        }
        auto [b, c] = std::move(_outbox.back());
        _outbox.pop_back();
        auto units = co_await get_units(_send_slots, 1);
        (void)with_gate(_sends, [this, b, c = std::move(c), units = std::move(units)] () mutable {
            return send(b, std::move(c)).handle_exception([this] (std::exception_ptr e) {
                _send_error = e;
            }).finally([units = std::move(units)] {});
        });
    }
}

future<> ingest_job::send(unsigned d, chunk c) {
    const char* data = c.get();
    const size_t used = chunk_used(c);
    const auto [host, shard] = _destinations[d];
    if (host == _me) {
        co_await container().invoke_on(shard, [data, used] (ingest_job& j) {
            return j.receive(data, used, used - chunk_header);
        });
        co_return;
    }
    _stats.sent_row_bytes += used - chunk_header;
    co_await ser::ingest_rpc_verbs::send_ingest_rows(&_ms, host, _as, _plan.session.uuid(), shard, c.share(0, used));
}

future<> ingest_job::receive_from_peer(const temporary_buffer<char>& rows) {
    const auto holder = _calls.hold();
    if (rows.size() < chunk_header || rows.size() > _plan.chunk_size) {
        throw std::runtime_error("unexpected rows from another node");
    }
    co_await receive(rows.get(), rows.size(), rows.size() - chunk_header);
}

std::optional<charge> ingest_job::try_take(size_t n) {
    if (auto u = try_get_units(_budget.units(), n)) {
        _budget.noted();
        return charge(_held, std::move(*u));
    }
    return std::nullopt;
}

// Waits until the budget has n bytes for this job.
future<charge> ingest_job::take(size_t n) {
    auto& sem = _budget.units();
    if (auto u = try_get_units(sem, n)) {
        _budget.noted();
        co_return charge(_held, std::move(*u));
    }
    // If the job holds nothing, nothing that it waits for can be its own; if it wants
    // more than all loads may ever have, it would wait for good. Either way it goes
    // over the budget for a moment rather than wait. If it's pages that take up the
    // budget, there is enough besides them, as they never wait for each other.
    if ((!_held && !_budget.pages()) || n > _budget.available_to_wait_for()) {
        ilog.debug("load {}: takes {} bytes over the budget, holding {}", _plan.session, n, _held);
        auto u = consume_units(sem, n);
        _budget.noted();
        co_return charge(_held, std::move(u));
    }
    ilog.debug("load {}: waits for {} bytes, holding {}, {} of {} used, {} buffered", _plan.session, n, _held, _budget.used(), _budget.total(), _buffered);
    relieve_pressure();
    auto u = co_await get_units(sem, n, _as);
    _budget.noted();
    co_return charge(_held, std::move(u));
}

// Makes the loads of this shard spill or write rows.
void ingest_job::relieve_pressure() {
    for (auto& [_, job] : _running) {
        job->_evict.broadcast();
    }
}

bool ingest_job::evictable(const bucket& b) const {
    return b.chunk_count() && b.lock.available_units() > 0 && (!_input_done || spilling());
}

// Copying the rows lets each shard account for its own memory, and sorts and
// reads them from local memory. Each bucket has chunks of its own.
future<> ingest_job::receive(const char* data, size_t used, uint64_t rows_bytes) {
    co_await coroutine::switch_to(_plan.receive_sg);
    if (_build_error) {
        std::rethrow_exception(_build_error);
    }
    std::vector<std::pair<bucket*, uint32_t>> rows;
    rows.reserve(used / 64);
    for (size_t off = chunk_header; off < used;) {
        const auto& h = *reinterpret_cast<const row_header*>(data + off);
        if (h.size < sizeof(row_header) || h.size > used - off) {
            throw std::runtime_error("unexpected rows from another node");
        }
        const auto it = _buckets.find(bucket_of(h.token));
        if (it == _buckets.end()) {
            throw std::runtime_error("unexpected rows from another node");
        }
        rows.emplace_back(&it->second, uint32_t(off));
        off += h.size;
    }
    // The new chunks that the rows need, and the memory to sort them. The chunks
    // of a bucket may be spilled while the job waits, so it counts again.
    auto needed = [&] {
        const uint64_t call = ++_receives;
        size_t chunks = 0;
        for (const auto [b, off] : rows) {
            if (b->seen != call) {
                b->seen = call;
                b->room = b->filling.size() ? b->filling.size() - chunk_used(b->filling) : 0;
            }
            const size_t n = reinterpret_cast<const row_header*>(data + off)->size;
            if (b->room < n) {
                ++chunks;
                b->room = _plan.chunk_size - chunk_header;
            }
            b->room -= n;
        }
        return chunks * _plan.chunk_size + rows.size() * sizeof(row_ref);
    };
    // A receive never waits while it holds part of what it needs: many of them do at
    // once, and could hold all memory between them while the buckets have none to spill.
    charge memory;
    for (size_t n; (n = needed()) > memory.bytes();) {
        memory.release();
        // With some to spare, as the state may change while it waits.
        memory = co_await take(n + n / 4);
        if (_build_error) {
            std::rethrow_exception(_build_error);
        }
    }
    // No waiting from here on, so nobody else changes the buckets.
    const uint64_t call = ++_receives;
    std::vector<bucket*> touched;
    for (const auto [b, off] : rows) {
        if (b->seen != call) {
            b->seen = call;
            touched.push_back(b);
        }
        const auto& h = *reinterpret_cast<const row_header*>(data + off);
        if (!b->filling.size() || b->filling.size() - chunk_used(b->filling) < h.size) {
            if (b->filling.size()) {
                b->chunks.push_back(std::move(b->filling));
            }
            b->filling = chunk::aligned(disk_alignment, _plan.chunk_size);
            set_chunk_used(b->filling, chunk_header);
            b->pending += _plan.chunk_size;
            _buffered += _plan.chunk_size;
        }
        std::memcpy(b->filling.get_write() + chunk_used(b->filling), data + off, h.size);
        set_chunk_used(b->filling, chunk_used(b->filling) + h.size);
        b->pending += sizeof(row_ref);
        ++b->rows;
        b->cardinality.offer_hashed(h.token);
    }
    for (auto* b : touched) {
        b->memory.add(memory.split(std::exchange(b->pending, 0)));
    }
    _stats.buffered_bytes += rows_bytes;
    if (_buffered > high_mark() || _budget.waited_for()) {
        _evict.signal();
    }
}

// Above the high mark, and while a load of the shard waits for memory, writes out the
// rows of the bucket with the most of them: to the spill file, or to an sstable of its own.
// Once all rows are in, only spilled ones can wait for their sstable.
future<> ingest_job::evictor() {
    co_await coroutine::switch_to(_plan.build_sg);
    auto wanted = [this] {
        if (_abort || _build_error) {
            return false;
        }
        const bool more = (!_input_done && _buffered > high_mark()) || (_budget.waited_for() && _buffered > 0);
        return more && std::ranges::any_of(_buckets, [this] (const auto& e) { return evictable(e.second); });
    };
    while (true) {
        co_await _evict.wait([&] { return _built || wanted(); });
        if (_built) {
            break;
        }
        auto slot = co_await get_units(_build_slots, 1);
        if (!wanted()) {
            continue;
        }
        unsigned id = 0;
        bucket* best = nullptr;
        for (auto& [b, bu] : _buckets) {
            if (evictable(bu) && (!best || bu.memory.bytes() > best->memory.bytes())) {
                id = b;
                best = &bu;
            }
        }
        auto lock = try_get_units(best->lock, 1);
        ilog.debug("load {}: evicts bucket {} with {} bytes, {} buffered, {} of {} used", _plan.session, id, best->memory.bytes(), _buffered, _budget.used(), _budget.total());
        auto chunks = best->take_chunks();
        auto memory = std::move(best->memory);
        const uint64_t rows = std::exchange(best->rows, 0);
        _buffered -= chunks.size() * _plan.chunk_size;
        (void)with_gate(_builds, [this, b = id, rows, chunks = std::move(chunks), memory = std::move(memory), lock = std::move(*lock), slot = std::move(slot)] () mutable {
            auto f = spilling() ? spill_bucket(_buckets.at(b), std::move(chunks), rows)
                                : seastar::async([this, b, chunks = std::move(chunks)] () mutable { build_sstable({b}, std::move(chunks)); });
            return std::move(f).handle_exception([this] (std::exception_ptr e) {
                _build_error = e;
                _evict.broadcast();
            }).finally([this, memory = std::move(memory), lock = std::move(lock), slot = std::move(slot)] () mutable {
                memory.release();
                lock.return_all();
                slot.return_all();
                // Somebody may wait for more, and the bucket may have rows again.
                _evict.signal();
            });
        });
    }
}

// Precedes each chunk in an extent.
struct spilled_chunk {
    uint32_t stored;
    uint32_t used;
};

future<> ingest_job::spill_bucket(bucket& b, std::vector<chunk> chunks, uint64_t rows) {
    b.spilled_rows += rows;
    const bool compress = _plan.opts.compress_spill;
    const size_t bound = sizeof(spilled_chunk) + LZ4_compressBound(_plan.chunk_size);
    semaphore writes(spill_writes);
    gate writing;
    std::exception_ptr ex;

    temporary_buffer<char> out;
    size_t pos = 0;
    uint32_t count = 0;
    auto flush = [&] () -> future<> {
        const size_t size = align_up(pos, disk_alignment);
        std::memset(out.get_write() + pos, 0, size - pos);
        const uint64_t at = _spill_pos;
        _spill_pos += size;
        b.extents.push_back({at, uint32_t(size), count});
        _stats.spilled_bytes += size;
        auto units = co_await get_units(writes, 1);
        (void)with_gate(writing, [this, &ex, at, size, buf = std::move(out), units = std::move(units)] () mutable {
            const char* data = buf.get();
            return _spill.dma_write(at, data, size).then([size] (size_t written) {
                if (written != size) {
                    throw std::runtime_error("short write to the spill file");
                }
            }).handle_exception([&ex] (std::exception_ptr e) {
                ex = e;
            }).finally([buf = std::move(buf), units = std::move(units)] {});
        });
        pos = 0;
        count = 0;
    };

    try {
        for (auto& c : chunks) {
            if (count && pos + bound > spill_io_size) {
                co_await flush();
            }
            if (!count) {
                out = temporary_buffer<char>::aligned(disk_alignment, spill_io_size);
            }
            const uint32_t used = chunk_used(c);
            char* const to = out.get_write() + pos + sizeof(spilled_chunk);
            uint32_t stored = compress ? LZ4_compress_default(c.get(), to, used, LZ4_compressBound(used)) : 0;
            if (!stored || stored >= used) {
                std::memcpy(to, c.get(), used);
                stored = used;
            }
            write_unaligned(out.get_write() + pos, spilled_chunk{stored, used});
            pos += align_up(sizeof(spilled_chunk) + stored, size_t(8));
            ++count;
            c = {};
            co_await coroutine::maybe_yield();
        }
        if (count) {
            co_await flush();
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await writing.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
}

future<ingest_job::loaded_rows> ingest_job::load_bucket(unsigned id) {
    auto& b = _buckets.at(id);
    // For good: the rows that are spilled or written by now are all there are.
    co_await b.lock.wait(1);
    auto spilled = [&] {
        size_t n = 0;
        for (const auto& e : b.extents) {
            n += e.chunks;
        }
        return n;
    };
    auto for_spilled = [&] {
        return spilled() * _plan.chunk_size + b.spilled_rows * sizeof(row_ref) + std::min<size_t>(spill_reads, b.extents.size()) * spill_io_size;
    };
    charge more;
    if (spilled()) {
        if (auto m = try_take(for_spilled())) {
            more = std::move(*m);
        } else {
            // It doesn't wait while it holds rows: those go to the spill file as well.
            if (b.chunk_count()) {
                auto chunks = b.take_chunks();
                auto memory = std::move(b.memory);
                _buffered -= chunks.size() * _plan.chunk_size;
                co_await spill_bucket(b, std::move(chunks), std::exchange(b.rows, 0));
            }
            more = co_await take(for_spilled());
        }
    }
    loaded_rows loaded{b.take_chunks(), std::move(b.memory)};
    loaded.memory.add(std::move(more));
    auto& chunks = loaded.chunks;
    _buffered -= chunks.size() * _plan.chunk_size;
    b.rows = 0;
    chunks.reserve(chunks.size() + spilled());
    co_await max_concurrent_for_each(b.extents, spill_reads, [&] (const extent& e) -> future<> {
        auto buf = temporary_buffer<char>::aligned(disk_alignment, e.size);
        if (co_await _spill.dma_read(e.pos, buf.get_write(), e.size) != e.size) {
            throw std::runtime_error("short read from the spill file");
        }
        const char* p = buf.get();
        for (uint32_t i = 0; i < e.chunks; ++i) {
            const auto h = read_unaligned<spilled_chunk>(p);
            auto c = chunk::aligned(disk_alignment, _plan.chunk_size);
            if (h.used > c.size()) {
                throw std::runtime_error("corrupt spill file");
            }
            p += sizeof(h);
            if (h.stored == h.used) {
                std::memcpy(c.get_write(), p, h.used);
            } else if (LZ4_decompress_safe(p, c.get_write(), h.stored, h.used) != int(h.used)) {
                throw std::runtime_error("corrupt spill file");
            }
            p += align_up(sizeof(h) + h.stored, size_t(8)) - sizeof(h);
            chunks.push_back(std::move(c));
            co_await coroutine::maybe_yield();
        }
    });
    co_return loaded;
}

future<> ingest_job::finish_input() {
    if (!_input_done) {
        _input_done = true;
        _input_finished.set_value();
    }
    _evict.broadcast();
    return make_ready_future<>();
}

future<> ingest_job::build() {
    co_await coroutine::switch_to(_plan.build_sg);
    auto evicting = evictor();
    auto built = co_await coroutine::as_future(_input_finished.get_shared_future().then([this] {
        if (_build_error) {
            std::rethrow_exception(_build_error);
        }
        return build_tablets();
    }));
    _built = true;
    _evict.broadcast();
    co_await std::move(evicting);
    co_await _builds.close();
    if (_build_error) {
        built.ignore_ready_future();
        std::rethrow_exception(_build_error);
    }
    co_await std::move(built);
}

future<> ingest_job::build_tablets() {
    std::vector<std::vector<unsigned>> outputs;
    for (unsigned t = 0; t < _tablets.size(); ++t) {
        if (!is_here(_tablets[t])) {
            continue;
        }
        std::vector<unsigned> ids;
        for (unsigned b = t * _plan.buckets_per_tablet; b < (t + 1) * _plan.buckets_per_tablet; ++b) {
            if (_buckets.at(b).chunk_count() || !_buckets.at(b).extents.empty()) {
                ids.push_back(b);
            }
        }
        if (!ids.empty()) {
            outputs.push_back(std::move(ids));
        }
    }
    // The tablets that get no more rows are done.
    auto report = [this] (finished_tablets f) {
        return ask_leader([f] (load_lead& l) { l.finished(f); }, [this, f] {
            return ser::ingest_rpc_verbs::send_ingest_tablets_finished(&_ms, _plan.leader, _as, _plan.session.uuid(), f);
        });
    };
    co_await report({.count = _tablets_here - outputs.size()});
    co_await max_concurrent_for_each(outputs, build_fibers, [this, &report] (std::vector<unsigned>& ids) -> future<> {
        const auto id = ids.front() / _plan.buckets_per_tablet;
        if (id % 2) {
            // The injector takes any other reason to stop for an internal error.
            abort_source stop;
            auto stopping = _as.subscribe([&stop] () noexcept { stop.request_abort(); });
            try {
                if (!stopping) {
                    stop.request_abort();
                }
                co_await utils::get_local_injector().inject("ingest_before_odd_tablet", utils::wait_for_message(std::chrono::minutes(2), &stop));
            } catch (const abort_requested_exception&) {
                std::rethrow_exception(_abort);
            }
        }
        co_await seastar::async([this, &ids] { build_sstable(std::move(ids), {}); });
        const auto& t = _tablets[id];
        co_await report({.count = 1, .has_rows = true, .first_token = dht::token::bias(t.first).raw(), .last_token = dht::token::bias(t.last).raw()});
    });
}

future<> ingest_job::copy_to_replicas(sstables::shared_sstable sst, sstables::sstable_files_snapshot files, unsigned tablet) {
    const auto ops_id = streaming::file_stream_id(_plan.session.uuid());
    _stats.sent_file_bytes += co_await streaming::stream_sstable(_ms, *_table, std::move(files), _tablets[tablet].copies, ops_id, _plan.session);
}

// Writes the rows of `buckets`, which are in token order, to one sstable and
// adds it to the table. `first`, if not empty, replaces the stored rows of the
// first bucket.
void ingest_job::build_sstable(std::vector<unsigned> buckets, std::vector<chunk> first) {
    double partitions = 0;
    for (auto b : buckets) {
        partitions += _buckets.at(b).cardinality.estimate();
    }
    auto cfg = _table->get_sstables_manager().configure_writer("ingest");
    cfg.leave_unsealed = true;
    encoding_stats enc;
    enc.min_timestamp = _plan.timestamp;
    enc.min_local_deletion_time = _plan.deletion_time;

    auto sst = _table->make_streaming_sstable_for_write();
    try {
        auto wr = sst->get_writer(*_schema, uint64_t(partitions) + 1, cfg, enc);
        auto load = [&] (size_t i) {
            return i < buckets.size() ? load_bucket(buckets[i]) : make_ready_future<loaded_rows>();
        };
        bool loading = true;
        auto next = first.empty() ? load(0) : make_ready_future<loaded_rows>(loaded_rows{std::move(first)});
        try {
            for (size_t i = 0; i < buckets.size(); ++i) {
                loading = false;
                const auto rows = next.get();
                next = load(i + 1);
                loading = true;
                write_rows(wr, rows.chunks);
            }
        } catch (...) {
            if (loading) {
                next.wait();
                next.ignore_ready_future();
            }
            throw;
        }
        next.get();
        check_abort();
        wr.consume_end_of_stream();
        sst->open_data().get();
    } catch (...) {
        auto ex = std::current_exception();
        sst->unlink().get();
        std::rethrow_exception(ex);
    }
    ++_stats.sstables;
    _stats.sstable_bytes += sst->bytes_on_disk();
    const auto tablet = buckets.front() / _plan.buckets_per_tablet;
    const bool copy = !_tablets[tablet].copies.empty();
    // Compaction may delete the sstable once it is in the table. Open files stay readable.
    sstables::sstable_files_snapshot files{.sst = sst};
    _table->add_new_sstable_and_update_cache(sst, [&] (sstables::shared_sstable s) -> future<> {
        if (s == sst) {
            co_await s->seal_sstable(cfg.backup);
            if (copy) {
                files.files = co_await s->readable_file_for_all_components();
            }
        }
    }).get();
    if (copy) {
        copy_to_replicas(sst, std::move(files), tablet).get();
    }
}

void ingest_job::write_rows(sstables::sstable_writer& wr, const std::vector<chunk>& chunks) {
    auto t0 = clock_type::now();
    auto account = [&] {
        const auto t = clock_type::now();
        _stats.sort_ns += uint64_t(1e9 * std::chrono::duration<double>(t - t0).count());
    };
    auto yield = [&] {
        account();
        thread::maybe_yield();
        t0 = clock_type::now();
    };
    auto for_each_row = [&] (auto&& f) {
        for (const auto& c : chunks) {
            const size_t used = chunk_used(c);
            for (size_t off = chunk_header; off < used;) {
                const char* row = c.get() + off;
                f(row);
                off += reinterpret_cast<const row_header*>(row)->size;
            }
            yield();
        }
    };

    // Tokens are uniform hashes, so equal token ranges split the rows into
    // groups that are small enough to sort in the CPU cache and without stalls.
    uint64_t lo = std::numeric_limits<uint64_t>::max(), hi = 0;
    size_t rows = 0;
    for_each_row([&] (const char* row) {
        const auto token = reinterpret_cast<const row_header*>(row)->token;
        lo = std::min(lo, token);
        hi = std::max(hi, token);
        ++rows;
    });
    if (!rows) {
        return;
    }
    const size_t groups = rows / rows_per_sort_group + 1;
    const auto scale = (static_cast<unsigned __int128>(groups) << 64) / (static_cast<unsigned __int128>(hi - lo) + 1);
    auto group_of = [&] (uint64_t token) {
        return std::min(size_t((static_cast<unsigned __int128>(token - lo) * scale) >> 64), groups - 1);
    };
    utils::chunked_vector<size_t> ends(groups + 1, 0);
    for_each_row([&] (const char* row) {
        ++ends[group_of(reinterpret_cast<const row_header*>(row)->token) + 1];
    });
    for (size_t g = 1; g <= groups; ++g) {
        ends[g] += ends[g - 1];
    }
    // ends[g] is now the start of group g, and its end once all are placed.
    utils::chunked_vector<row_ref> refs;
    while (refs.size() < rows) {
        refs.resize(std::min(rows, refs.size() + 32 * rows_per_sort_group));
        yield();
    }
    for_each_row([&] (const char* row) {
        const auto& h = *reinterpret_cast<const row_header*>(row);
        refs[ends[group_of(h.token)]++] = row_ref{h.token, h.ck_prefix, row};
    });
    account();

    std::vector<row_ref> group;
    size_t start = 0;
    for (size_t g = 0; g < groups; ++g) {
        group.assign(refs.begin() + start, refs.begin() + ends[g]);
        start = ends[g];
        if (!group.empty()) {
            check_abort();
            write_group(wr, group);
        }
        thread::maybe_yield();
    }
}

void ingest_job::write_group(sstables::sstable_writer& wr, std::vector<row_ref>& rows) {
    const auto t0 = clock_type::now();
    const clustering_key_prefix_view::tri_compare ck_cmp(*_schema);
    const bool has_ck = !_ck.empty();
    auto compare_ck = [&] (const row_ref& a, const row_ref& b) -> std::strong_ordering {
        if (a.ck_prefix != b.ck_prefix) {
            return a.ck_prefix <=> b.ck_prefix;
        }
        if (!has_ck) {
            return std::strong_ordering::equal;
        }
        return ck_cmp(clustering_key_prefix_view::from_bytes(a.ck()), clustering_key_prefix_view::from_bytes(b.ck()));
    };
    std::ranges::sort(rows, [&] (const row_ref& a, const row_ref& b) {
        return a.token != b.token ? a.token < b.token : compare_ck(a, b) < 0;
    });
    // Different keys with the same token are rare enough to look for afterwards.
    for (size_t i = 0; i < rows.size();) {
        size_t j = i + 1;
        bool collision = false;
        for (; j < rows.size() && rows[j].token == rows[i].token; ++j) {
            collision |= rows[j].pk() != rows[i].pk();
        }
        if (collision) {
            std::ranges::sort(rows.begin() + i, rows.begin() + j, [&] (const row_ref& a, const row_ref& b) {
                const auto r = partition_key_view::from_bytes(a.pk()).legacy_tri_compare(*_schema, partition_key_view::from_bytes(b.pk()));
                return r != 0 ? r < 0 : compare_ck(a, b) < 0;
            });
        }
        i = j;
    }
    _stats.sort_ns += uint64_t(1e9 * std::chrono::duration<double>(clock_type::now() - t0).count());

    using cell = sstables::live_row_view::cell;
    // Not shared between the sstables that the shard builds at the same time, as
    // the writer may yield in the middle of a row.
    std::vector<cell> values;
    const auto ts = _plan.timestamp;
    for (size_t i = 0; i < rows.size();) {
        const auto& first = rows[i];
        const dht::decorated_key dk(dht::token::bias(first.token), partition_key::from_bytes(first.pk()));
        wr.consume_new_partition(dk);
        while (i < rows.size() && rows[i].token == first.token && rows[i].pk() == first.pk()) {
            const auto& r = rows[i];
            // Sorted rows are scattered over the buffers.
            if (i + prefetch_distance < rows.size()) {
                const char* ahead = rows[i + prefetch_distance].row;
                for (size_t line = 0; line < 4; ++line) {
                    __builtin_prefetch(ahead + line * 64);
                }
            }
            values.assign(_regular.size(), cell());
            // All rows of the file have the same timestamp, so for each column
            // the largest value wins and a deleted cell beats any value, as in
            // compare_atomic_cell_for_merge().
            size_t j = i;
            do {
                const char* p = rows[j].cells();
                for (auto& v : values) {
                    const auto n = read_unaligned<int32_t>(p);
                    p += 4;
                    if (n >= 0) {
                        const bytes_view value(reinterpret_cast<const int8_t*>(p), n);
                        if (v.is == cell::state::missing || (v.is == cell::state::live && compare_unsigned(v.value, value) < 0)) {
                            v = {cell::state::live, value};
                        }
                        p += n;
                    } else if (n == deleted_cell) {
                        v = {cell::state::deleted, {}};
                    }
                }
                ++j;
            } while (j < rows.size() && rows[j].token == r.token && rows[j].pk() == r.pk() && compare_ck(r, rows[j]) == 0);
            _stats.merged += j - i - 1;

            wr.consume(sstables::live_row_view{r.ck(), ts, _plan.deletion_time, values});
            i = j;
        }
        wr.consume_end_of_partition();
        thread::maybe_yield();
    }
}

static void check_table(const replica::table& t) {
    const auto& s = *t.schema();
    if (!t.uses_tablets()) {
        throw std::invalid_argument("bulk ingestion needs a table that uses tablets");
    }
    if (t.uses_strong_consistency()) {
        throw std::invalid_argument("files can't be loaded into strongly consistent tables");
    }
    if (t.uses_logstor()) {
        throw std::invalid_argument("files can't be loaded into tables with the storage engine logstor");
    }
    if (s.is_counter() || s.cdc_options().enabled() || !t.views().empty() || s.static_columns_count() || s.default_time_to_live().count()) {
        throw std::invalid_argument("the prototype doesn't load tables with counters, CDC, views, static columns or a default TTL");
    }
    for (const auto& c : s.regular_columns()) {
        if (!c.is_atomic()) {
            throw std::invalid_argument("the prototype doesn't load non-frozen collections");
        }
    }
}

static void check_columns(const ingest_plan& plan, const schema& s) {
    for (size_t i = 0; i < plan.header.size(); ++i) {
        if (!s.get_column_definition(to_bytes(plan.header[i]))) {
            throw std::invalid_argument(seastar::format("the table has no column {}", plan.header[i]));
        }
        if (std::find(plan.header.begin(), plan.header.begin() + i, plan.header[i]) != plan.header.begin() + i) {
            throw std::invalid_argument(seastar::format("the file has two columns {}", plan.header[i]));
        }
    }
    for (const auto& c : s.all_columns()) {
        if (c.is_primary_key() && std::ranges::find(plan.header, c.name_as_text()) == plan.header.end()) {
            throw std::invalid_argument(seastar::format("the file has no primary key column {}", c.name_as_text()));
        }
    }
}

static void read_csv_header(ingest_plan& plan, std::string_view text) {
    const auto end = text.find('\n');
    if (end == text.npos) {
        throw std::invalid_argument("no header line in the first megabyte of the file");
    }
    plan.data_start += end + 1;
    text = text.substr(0, end);
    if (!text.empty() && text.back() == '\r') {
        text.remove_suffix(1);
    }
    for (const auto part : std::views::split(text, plan.opts.delimiter)) {
        std::string_view name(part.begin(), part.end());
        if (name.size() >= 2 && name.front() == '"' && name.back() == '"') {
            name = name.substr(1, name.size() - 2);
        }
        plan.header.emplace_back(name);
    }
    plan.fields = plan.header.size();
}

static void read_json_start(ingest_plan& plan, const schema& s, std::string_view text) {
    // Each object names its columns.
    for (const auto& c : s.all_columns()) {
        plan.header.push_back(c.name_as_text());
    }
    size_t at = 0;
    while (at < text.size() && json::is_space(text[at])) {
        ++at;
    }
    if (at == text.size()) {
        throw std::invalid_argument("no JSON in the first megabyte of the file");
    }
    if (text[at] == '[') {
        plan.json_array = true;
        plan.data_start += at + 1;
        return;
    }
    // One object per line, if the first line is one.
    json::object_parser parser({});
    const char* p = text.data() + at;
    const char* const end = p + std::min(text.substr(at).find('\n'), text.size() - at);
    const char* problem = nullptr;
    plan.json_lines = parser.parse(p, end, {}, problem) == json::object_parser::status::ok && std::all_of(p, end, json::is_space);
}

static future<> read_parquet_footer(ingest_plan& plan, const schema& s, source& f) {
    static constexpr size_t tail_size = 8;
    auto bad = [] { return std::invalid_argument("not a Parquet file"); };
    if (plan.file_size < 12) {
        throw bad();
    }
    const auto tail = co_await f.read_exactly(plan.file_size - tail_size, tail_size);
    const std::string_view magic(tail.get() + 4, 4);
    if (magic == "PARE") {
        throw std::invalid_argument("encrypted Parquet files are not supported");
    }
    const uint32_t size = read_unaligned<uint32_t>(tail.get());
    if (magic != "PAR1" || size > plan.file_size - tail_size || size > (256 << 20)) {
        throw bad();
    }
    const auto footer = co_await f.read_exactly(plan.file_size - tail_size - size, size);
    try {
        plan.parquet = parquet::parse_footer(footer.get(), footer.size(), plan.file_size);
    } catch (const parquet::error& e) {
        throw std::invalid_argument(e.what());
    }
    for (const auto& c : plan.parquet.columns) {
        plan.header.emplace_back(c.name);
    }
    check_columns(plan, s);
    uint64_t row_overhead = sizeof(row_header);
    for (const auto& c : plan.parquet.columns) {
        const auto& def = *s.get_column_definition(to_bytes(c.name));
        const auto type = def.type->is_reversed() ? def.type->underlying_type() : def.type;
        try {
            if (c.nested) {
                parquet::nested_reader(c, nested_shape(type), 0);
            } else {
                make_decoder(c, column_target{type->get_kind(), type, false, 0});
            }
        } catch (const parquet::error& e) {
            throw std::invalid_argument(e.what());
        }
        row_overhead += 12;
    }

    std::vector<parquet::column_info> leaves;
    auto add_leaves = [&leaves] (this auto&& self, const parquet::schema_node& n) -> void {
        if (n.children.empty()) {
            leaves.push_back(n);
        }
        for (const auto& c : n.children) {
            self(c);
        }
    };
    for (const auto& c : plan.parquet.columns) {
        add_leaves(c);
    }
    const bool has_lists = std::ranges::any_of(leaves, [] (const parquet::column_info& c) { return c.max_repetition > 0; });

    // Large row groups are divided so that all shards have work until the end.
    // To find a row in a column with lists, all pages before it must be
    // decompressed, so such groups are divided into fewer pieces.
    const uint64_t groups = std::max<size_t>(1, plan.parquet.groups.size());
    const uint64_t pieces = std::max<uint64_t>(1, (plan.shards * (has_lists ? 1 : parquet_splits_per_shard) + groups - 1) / groups);
    for (uint32_t g = 0; g < plan.parquet.groups.size(); ++g) {
        const auto& group = plan.parquet.groups[g];
        uint64_t size = 0;
        for (size_t i = 0; i < group.columns.size(); ++i) {
            const auto& c = group.columns[i];
            const auto type = leaves[i].type;
            size += c.uncompressed_size;
            if (type == parquet::physical_type::byte_array || type == parquet::physical_type::fixed) {
                plan.data_size += c.uncompressed_size;
            }
            if (leaves[i].max_repetition) {
                // The length and value of each element
                plan.data_size += std::min(c.values, uint64_t(1) << 40) * 8;
            }
        }
        plan.data_size += group.rows * row_overhead;
        const uint64_t min_split = std::clamp<uint64_t>(min_parquet_split_bytes / (size / std::max<uint64_t>(1, group.rows) + 1), 1, max_small_parquet_split);
        const uint64_t step = std::max(min_split, (group.rows + pieces - 1) / pieces);
        for (uint64_t row = 0; row < group.rows; row += step) {
            plan.parquet_splits.push_back({g, row, std::min(step, group.rows - row)});
        }
    }
    plan.splits = plan.parquet_splits.size();
}

static future<> read_header(ingest_plan& plan, const schema& s, source& f) {
    plan.file_size = f.version().size;
    if (plan.opts.format == file_format::parquet) {
        co_await read_parquet_footer(plan, s, f);
        co_return;
    }
    const auto buf = co_await f.read_start(1 << 20);
    std::string_view text(buf.get(), buf.size());
    if (text.starts_with("\xef\xbb\xbf")) { // byte order mark
        text.remove_prefix(3);
        plan.data_start = 3;
    }
    if (plan.opts.format == file_format::csv) {
        read_csv_header(plan, text);
    } else {
        read_json_start(plan, s, text);
    }
    check_columns(plan, s);
    plan.splits = (plan.file_size - plan.data_start + split_size - 1) / split_size;
    plan.data_size = plan.file_size;
}

static file_format format_of(std::string_view path) {
    if (path.ends_with(".csv") || path.ends_with(".tsv")) {
        return file_format::csv;
    }
    if (path.ends_with(".json") || path.ends_with(".jsonl") || path.ends_with(".ndjson")) {
        return file_format::json;
    }
    if (path.ends_with(".parquet")) {
        return file_format::parquet;
    }
    throw std::invalid_argument("the file name doesn't tell the format; set format to csv, json or parquet");
}

file_format parse_format(std::string_view s) {
    if (s == "csv") {
        return file_format::csv;
    }
    if (s == "json") {
        return file_format::json;
    }
    if (s == "parquet") {
        return file_format::parquet;
    }
    throw std::invalid_argument("format must be csv, json or parquet");
}

char parse_delimiter(std::string_view s) {
    if (s.size() != 1 || s[0] == '"' || s[0] == '\n' || s[0] == '\r') {
        throw std::invalid_argument("delimiter must be a single character, and neither a quote nor a line break");
    }
    return s[0];
}

bool parse_delete_nulls(std::string_view s) {
    if (s != "keep" && s != "delete") {
        throw std::invalid_argument("nulls must be keep or delete");
    }
    return s == "delete";
}

static void set_defaults(ingest_options& opts) {
    if (opts.format == file_format::by_name) {
        opts.format = format_of(without_query(opts.path));
    }
    if (!opts.delimiter) {
        opts.delimiter = without_query(opts.path).ends_with(".tsv") ? '\t' : ',';
    }
}

// A table can be dropped at any time before the load starts.
static lw_shared_ptr<replica::table> find_table(replica::database& db, table_id id) {
    // find_column_family() regards this as an internal error.
    if (!db.column_family_exists(id)) {
        throw std::runtime_error("the table was dropped");
    }
    return db.find_column_family(id).shared_from_this();
}

// Closes the source afterwards.
static future<> with_source(std::unique_ptr<source> s, noncopyable_function<future<>(source&)> f) {
    auto done = co_await coroutine::as_future(f(*s));
    co_await s->close();
    co_await std::move(done);
}

future<schema_ptr> check_file(sharded<replica::database>& db, ingest_options opts) {
    const auto table = find_table(db.local(), opts.table);
    auto s = table->schema();
    check_table(*table);
    set_defaults(opts);
    ingest_plan plan{.opts = std::move(opts)};
    abort_source as;
    try {
        co_await with_source(co_await open_source(db.local(), plan.opts, false, as), [&] (source& f) -> future<> {
            // Only the whole file would show whether a Parquet file fits, so that has
            // to wait for the load.
            if (f.has_ranges() || plan.opts.format != file_format::parquet) {
                co_await read_header(plan, *s, f);
            }
        });
    } catch (const source_error& e) {
        throw std::invalid_argument(e.what());
    }
    co_return s;
}

static std::exception_ptr to_exception(const node_result& r) {
    return r.interrupted ? std::make_exception_ptr(load_interrupted(r.error)) : std::make_exception_ptr(std::runtime_error(r.error));
}

// Whether the cause is the cluster and not the load.
static bool is_interruption(const std::exception_ptr& ex) {
    try {
        std::rethrow_exception(ex);
    } catch (const load_interrupted&) {
        return true;
    } catch (const rpc::closed_error&) {
        return true;
    } catch (const rpc::stream_closed&) {
        return true;
    } catch (const rpc::canceled_error&) {
        return true;
    } catch (const gate_closed_exception&) {
        return true;
    } catch (const abort_requested_exception&) {
        return true;
    } catch (...) {
        return false;
    }
}

static future<> check_version(replica::database& db, const ingest_plan& plan, abort_source& as) {
    co_await with_source(co_await open_source(db, plan.opts, true, as), [&plan] (source& f) {
        if (f.version() != plan.version) {
            throw source_error(plan.opts.path, "it was changed during the load");
        }
        return make_ready_future<>();
    });
}

// The part of a load that one node does, on its shard 0.
class node_load {
    sharded<ingest_job> _job;
    sharded<replica::database>& _db;
    sharded<netw::messaging_service>& _ms;
    const ::service::session_id _session;
    gate _calls;
    bool _started = false;
    bool _streams = false;
    std::optional<shared_future<>> _ended;

    future<> do_end() {
        // Lets all steps finish. Those that did already don't mind.
        co_await abort("the load has ended", true);
        co_await input_done();
        co_await _calls.close();
        co_await _job.stop();
        if (_streams) {
            co_await streaming::mark_tablet_stream_done(streaming::file_stream_id(_session.uuid()));
        }
    }

    future<node_result> run(noncopyable_function<future<>()> step) {
        const auto holder = _calls.hold();
        node_result result;
        auto done = co_await coroutine::as_future(futurize_invoke(step));
        if (done.failed()) {
            const auto ex = done.get_exception();
            result = {.failed = true, .interrupted = is_interruption(ex), .error = seastar::format("{}", ex)};
            co_return result;
        }
        result.stats = co_await _job.map_reduce0(std::mem_fn(&ingest_job::stats), ingest_stats(), [] (ingest_stats a, const ingest_stats& b) { return a += b; });
        co_return result;
    }

public:
    node_load(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, ::service::session_id session)
        : _db(db), _ms(ms), _session(session)
    {}

    future<node_result> prepare(ingest_plan plan) {
        return run([this, plan = std::move(plan)] () -> future<> {
            co_await streaming::mark_tablet_stream_start(streaming::file_stream_id(_session.uuid()));
            _streams = true;
            co_await _job.start(std::ref(_db), std::ref(_ms), plan);
            _started = true;
            co_await _job.invoke_on_all(&ingest_job::prepare);
        });
    }

    future<node_result> build() {
        return run([this] { return _job.invoke_on_all(&ingest_job::build); });
    }

    future<node_result> read() {
        return run([this] { return _job.invoke_on_all(&ingest_job::parse); });
    }

    future<> input_done() {
        return _started ? _job.invoke_on_all(&ingest_job::finish_input) : make_ready_future<>();
    }

    future<> abort(sstring why, bool interrupted) {
        return !_started ? make_ready_future<>() : _job.invoke_on_all([why, interrupted] (ingest_job& j) {
            j.abort(interrupted ? std::make_exception_ptr(load_interrupted(why)) : std::make_exception_ptr(std::runtime_error(why)));
        });
    }

    future<> end() {
        if (!_ended) {
            _ended.emplace(do_end());
        }
        return _ended->get_future();
    }
};

// The loads that this node takes part in. Only on shard 0.
static thread_local std::unordered_map<::service::session_id, lw_shared_ptr<node_load>> nodes;

static lw_shared_ptr<node_load> find_node(utils::UUID session) {
    const auto it = nodes.find(::service::session_id(session));
    if (it == nodes.end()) {
        throw load_interrupted("the load is no longer running");
    }
    return it->second;
}

static future<> end_node(::service::session_id session) {
    const auto it = nodes.find(session);
    if (it != nodes.end()) {
        const auto node = it->second;
        co_await node->end();
        nodes.erase(session);
    }
}

static std::array<scheduling_group, 3> groups;

load_worker::load_worker(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, cql3::query_processor& qp)
    : _db(db)
    , _ms(ms)
{
    local_qp = &qp;
    budget.emplace(size_t(memory::stats().total_memory() * std::clamp(db.local().get_config().import_memory_fraction(), 0.01, 0.5)));
    using verbs = ser::ingest_rpc_verbs;
    auto* const m = &ms.local();
    verbs::register_ingest_prepare(m, [this] (node_plan plan) {
        return smp::submit_to(0, [this, plan = std::move(plan)] () mutable { return prepare(std::move(plan)); });
    });
    verbs::register_ingest_build(m, [] (utils::UUID session) {
        return smp::submit_to(0, [session] { auto n = find_node(session); return n->build().finally([n] {}); });
    });
    verbs::register_ingest_read(m, [] (utils::UUID session) {
        return smp::submit_to(0, [session] { auto n = find_node(session); return n->read().finally([n] {}); });
    });
    verbs::register_ingest_input_done(m, [] (utils::UUID session) {
        return smp::submit_to(0, [session] { auto n = find_node(session); return n->input_done().finally([n] {}); });
    });
    verbs::register_ingest_abort(m, [] (utils::UUID session, sstring why, bool interrupted) {
        return smp::submit_to(0, [session, why = std::move(why), interrupted] { auto n = find_node(session); return n->abort(why, interrupted).finally([n] {}); });
    });
    verbs::register_ingest_end(m, [] (utils::UUID session) {
        return smp::submit_to(0, [session] { return end_node(::service::session_id(session)); });
    });
    verbs::register_ingest_rows(m, [] (utils::UUID session, uint32_t shard, temporary_buffer<char> rows) -> future<> {
        if (shard >= this_smp_shard_count()) {
            throw std::runtime_error("unexpected rows from another node");
        }
        co_await smp::submit_to(shard, [session, &rows] {
            return ingest_job::find(::service::session_id(session)).receive_from_peer(rows);
        });
    });
    verbs::register_ingest_claim_split(m, [] (utils::UUID session, bool finished, uint64_t rows, uint64_t rejected) {
        return with_lead(::service::session_id(session), [=] (load_lead& l) { return l.claim_split(finished, rows, rejected); });
    });
    verbs::register_ingest_resolve_state(m, [] (utils::UUID session, uint64_t split, split_change c) -> future<split_state> {
        const auto s = co_await with_lead(::service::session_id(session), [=] (load_lead& l) {
            if (split >= l.splits) {
                throw std::runtime_error("unexpected split");
            }
            return l.resolve_state(split, json::summary{c.odd_quotes, c.depth_change, c.depth_change_in_string});
        });
        co_return split_state{s.in_string, s.depth};
    });
    verbs::register_ingest_fail_splits(m, [] (utils::UUID session, sstring why) {
        return with_lead(::service::session_id(session), [why = std::move(why)] (load_lead& l) { l.fail_splits(why); });
    });
    verbs::register_ingest_tablets_finished(m, [] (utils::UUID session, finished_tablets t) {
        return with_lead(::service::session_id(session), [t] (load_lead& l) { l.finished(t); });
    });
    verbs::register_ingest_wait(m, [] (utils::UUID session) {
        return smp::submit_to(0, [session] {
            // The attempt may have ended before the topology coordinator asks, or the node
            // restarted. Either way the tablets can be released.
            const auto it = leads.find(::service::session_id(session));
            if (it == leads.end() || it->second->calls.is_closed()) {
                return make_ready_future<>();
            }
            auto& lead = *it->second;
            return with_gate(lead.calls, [&lead] { return lead.ended.get_shared_future(); });
        });
    });
}

// Loads run in the group of streaming, like other bulk work in the background, and
// take no scheduling group of their own: the number of groups is limited, and service
// levels need them.
future<> load_worker::set_group(scheduling_group sg) {
    return smp::invoke_on_all([sg] { groups = {sg, sg, sg}; });
}

future<> load_worker::drain() {
    _draining = true;
    if (this_shard_id() == 0) {
        // What runs may wait for the other nodes, so it has to stop first.
        for (const auto& n : nodes | std::views::values | std::ranges::to<std::vector>()) {
            co_await n->abort("a node is shutting down", true);
        }
        co_await _background.close();
        while (!nodes.empty()) {
            co_await end_node(nodes.begin()->first);
        }
    }
}

future<> load_worker::stop() {
    if (!_draining) {
        co_await drain();
    }
    co_await ser::ingest_rpc_verbs::unregister(&_ms.local());
}

future<node_result> load_worker::prepare(node_plan p) {
    if (_draining) {
        co_return node_result{.failed = true, .interrupted = true, .error = "a node is shutting down"};
    }
    const auto holder = _background.hold();
    const ::service::session_id session(p.session);
    ingest_plan plan{
        .opts = ingest_options{
            .table = table_id(p.table),
            .path = p.path,
            .endpoint = p.endpoint,
            .format = file_format(p.format),
            .delimiter = char(p.delimiter),
            .strategy = sort_strategy(p.strategy),
            .buffer_memory = p.buffer_memory,
            .bucket_size = p.bucket_size,
            .spill_dir = p.spill_dir.empty() ? _db.local().get_config().data_file_directories()[0] : p.spill_dir,
            .compress_spill = p.compress_spill,
            .max_rejected_rows = p.max_rejected_rows,
            .delete_nulls = p.delete_nulls,
            .task = p.task,
            .file_index = p.file_index,
        },
        .session = session,
        .leader = locator::host_id(p.leader),
        .schema_version = table_schema_version(p.schema_version),
        .tablets = p.tablets,
        .reads = p.reads,
        .shards = unsigned(p.shards),
        .version = {p.file_size, p.file_tag},
        .buckets_per_tablet = unsigned(p.buckets_per_tablet),
        .chunk_size = p.chunk_size,
        .timestamp = p.timestamp,
        .deletion_time = gc_clock::time_point(gc_clock::duration(p.deletion_time)),
        .parse_sg = groups[0],
        .receive_sg = groups[1],
        .build_sg = groups[2],
    };
    for (size_t i = 0; i < p.loaded_first.size(); ++i) {
        plan.loaded.push_back({p.loaded_first[i], p.loaded_last.at(i)});
    }
    const auto node = make_lw_shared<node_load>(_db, _ms, session);
    if (!nodes.emplace(session, node).second) {
        co_return node_result{.failed = true, .interrupted = true, .error = "the load is already running"};
    }
    try {
        // Fails if the cluster has ended the attempt by now.
        auto guard = ::service::topology_guard(session);
        if (const auto it = leads.find(session); it != leads.end() && it->second->copy) {
            plan.copy = seastar::file_handle(*it->second->copy);
        }
        if (plan.reads) {
            const auto table = find_table(_db.local(), plan.opts.table);
            abort_source as;
            co_await with_source(plan.copy ? co_await make_file_source(seastar::file_handle(*plan.copy).to_file(), plan.opts.path)
                                           : co_await open_source(_db.local(), plan.opts, true, as), [&] (source& f) {
                if (!plan.copy && f.version() != plan.version) {
                    throw source_error(plan.opts.path, "it was changed during the load");
                }
                return read_header(plan, *table->schema(), f);
            });
        }
    } catch (...) {
        const auto ex = std::current_exception();
        nodes.erase(session);
        co_return node_result{.failed = true, .interrupted = is_interruption(ex), .error = seastar::format("{}", ex)};
    }
    auto result = co_await node->prepare(std::move(plan));
    if (!result.failed) {
        // The leader may never call again.
        (void)with_gate(_background, [this, session] { return end_with_session(session); });
    }
    co_return result;
}

// Cleans up if the session ends before the leader says that the load did.
future<> load_worker::end_with_session(::service::session_id session) {
    while (!_draining && nodes.contains(session)) {
        bool open = true;
        try {
            ::service::topology_guard guard(session);
            guard.check();
        } catch (...) {
            open = false;
        }
        if (!open) {
            co_await end_node(session);
            co_return;
        }
        co_await seastar::sleep(std::chrono::seconds(1));
    }
}

// How long to wait for a replica that is down.
static std::chrono::milliseconds replica_timeout() {
    const auto ms = utils::get_local_injector().inject_parameter<uint32_t>("ingest_replica_timeout_ms");
    return ms ? std::chrono::milliseconds(*ms) : std::chrono::minutes(10);
}

// The nodes with replicas of the table, once all are up, and this one.
static future<std::vector<locator::host_id>> live_replicas(replica::database& db, gms::gossiper& gossiper, table_id table, abort_source& as) {
    const auto deadline = clock_type::now() + replica_timeout();
    while (true) {
        std::optional<locator::host_id> down;
        std::set<locator::host_id> hosts;
        {
            find_table(db, table);
            const auto tm = db.get_shared_token_metadata().get();
            const auto me = tm->get_topology().my_host_id();
            hosts.insert(me);
            const auto& tmap = tm->tablets().get_tablet_map(table);
            for (auto id : tmap.tablet_ids()) {
                for (const auto& r : tmap.get_tablet_info(id).replicas) {
                    if (hosts.insert(r.host).second && !gossiper.is_alive(r.host)) {
                        down = r.host;
                    }
                }
            }
        }
        if (!down) {
            co_return std::vector<locator::host_id>(hosts.begin(), hosts.end());
        }
        if (clock_type::now() > deadline) {
            throw std::runtime_error(seastar::format("node {}, which has replicas of the table, is down", *down));
        }
        co_await sleep_abortable(std::chrono::milliseconds(500), as);
    }
}

static node_plan to_message(const ingest_plan& plan, const ingest_options& opts, bool reads) {
    node_plan p{
        .session = plan.session.uuid(),
        .leader = plan.leader.uuid(),
        .table = opts.table.uuid(),
        .schema_version = plan.schema_version.uuid(),
        .tablets = plan.tablets,
        .shards = plan.shards,
        .reads = reads,
        .path = plan.opts.path,
        .endpoint = plan.opts.endpoint,
        .format = uint8_t(plan.opts.format),
        .delimiter = uint8_t(plan.opts.delimiter),
        .strategy = uint8_t(plan.opts.strategy),
        .buffer_memory = plan.opts.buffer_memory,
        .bucket_size = plan.opts.bucket_size,
        // Each node has its own default.
        .spill_dir = opts.spill_dir,
        .compress_spill = plan.opts.compress_spill,
        .max_rejected_rows = plan.opts.max_rejected_rows,
        .delete_nulls = plan.opts.delete_nulls,
        .file_size = plan.version.size,
        .file_tag = plan.version.tag,
        .timestamp = plan.timestamp,
        .deletion_time = plan.deletion_time.time_since_epoch().count(),
        .buckets_per_tablet = plan.buckets_per_tablet,
        .chunk_size = plan.chunk_size,
        .task = plan.opts.task,
        .file_index = plan.opts.file_index,
    };
    for (const auto& t : plan.loaded) {
        p.loaded_first.push_back(t.first);
        p.loaded_last.push_back(t.last);
    }
    return p;
}

// Runs the steps of a load on all its nodes. The first failure ends it on all of them.
class node_group {
    using verbs = ser::ingest_rpc_verbs;
    netw::messaging_service& _ms;
    const utils::UUID _session;
    std::vector<locator::host_id> _hosts;
    std::exception_ptr _error;
    gate _aborts;

    future<> fail(std::exception_ptr ex) {
        if (_error) {
            co_return;
        }
        _error = ex;
        const bool interrupted = is_interruption(ex);
        const auto why = seastar::format("{}", ex);
        if (const auto it = leads.find(::service::session_id(_session)); it != leads.end()) {
            it->second->fail_splits(why);
        }
        co_await coroutine::parallel_for_each(_hosts, [&] (locator::host_id h) -> future<> {
            try {
                co_await verbs::send_ingest_abort(&_ms, h, _session, why, interrupted);
            } catch (...) {
                ilog.debug("could not abort load {} on {}: {}", _session, h, std::current_exception());
            }
        });
    }

public:
    node_group(netw::messaging_service& ms, utils::UUID session, std::vector<locator::host_id> hosts)
        : _ms(ms), _session(session), _hosts(std::move(hosts))
    {}

    const std::vector<locator::host_id>& hosts() const { return _hosts; }

    void abort(std::exception_ptr ex) noexcept {
        (void)with_gate(_aborts, [this, ex] { return fail(ex); }).handle_exception([] (std::exception_ptr) {});
    }

    // Returns the sum of the statistics. Doesn't throw, see check().
    future<ingest_stats> on_all(noncopyable_function<future<node_result>(locator::host_id)> step) {
        ingest_stats sum;
        co_await coroutine::parallel_for_each(_hosts, [&] (locator::host_id h) -> future<> {
            std::exception_ptr ex;
            try {
                const auto result = co_await step(h);
                if (result.failed) {
                    ex = to_exception(result);
                } else {
                    sum += result.stats;
                }
            } catch (const rpc::closed_error&) {
                ex = std::make_exception_ptr(load_interrupted(seastar::format("lost the connection to node {}", h)));
            } catch (const rpc::remote_verb_error& e) {
                // The steps return their own failures.
                ex = std::make_exception_ptr(load_interrupted(e.what()));
            } catch (...) {
                ex = std::current_exception();
            }
            if (ex) {
                co_await fail(ex);
            }
        });
        co_return sum;
    }

    void check() const {
        if (_error) {
            std::rethrow_exception(_error);
        }
    }

    bool failed() const { return bool(_error); }
    future<> fail_with(std::exception_ptr ex) { return fail(ex); }

    future<> end() {
        co_await _aborts.close();
        co_await coroutine::parallel_for_each(_hosts, [&] (locator::host_id h) -> future<> {
            try {
                co_await verbs::send_ingest_end(&_ms, h, _session);
            } catch (...) {
                // It notices when the session is closed.
                ilog.debug("could not end load {} on {}: {}", _session, h, std::current_exception());
            }
        });
    }
};

future<sstring> load_worker::ingest_file(sharded<::service::storage_service>& ss, gms::gossiper& gossiper, ingest_options opts, load_checkpoint checkpoint,
        load_journal& journal, load_progress& progress, abort_source& as) {
    using verbs = ser::ingest_rpc_verbs;
    const auto started = clock_type::now();
    const auto since = [started] { return std::chrono::duration<double>(clock_type::now() - started).count(); };
    progress.start_file();

    // The table may be dropped at any time.
    const auto table_ptr = find_table(_db.local(), opts.table);
    auto& table = *table_ptr;
    check_table(table);
    const auto schema = table.schema();
    const auto requested = opts;
    set_defaults(opts);
    if (opts.spill_dir.empty()) {
        opts.spill_dir = _db.local().get_config().data_file_directories()[0];
    }
    ingest_plan plan{.opts = std::move(opts)};
    plan.session = ::service::session_id(utils::UUID_gen::get_time_UUID());
    plan.schema_version = schema->version();

    auto hosts = co_await live_replicas(_db.local(), gossiper, plan.opts.table, as);
    {
        const auto tm = _db.local().get_shared_token_metadata().get();
        plan.leader = tm->get_topology().my_host_id();
        plan.shards = 0;
        for (auto h : hosts) {
            plan.shards += tm->get_topology().get_node(h).get_shard_count();
        }
    }

    std::optional<file> copy;
    bool remote = false;
    auto close_copy = [&] { return copy ? std::exchange(copy, std::nullopt)->close() : make_ready_future<>(); };
    std::exception_ptr ex;
    ingest_stats stats;
    double parsed_at = 0;
    std::unique_ptr<load_lead> lead;
    std::unique_ptr<node_group> nodes_of_load;
    const auto resumed = checkpoint.loaded.size();
    try {
        co_await with_source(co_await open_source(_db.local(), plan.opts, true, as), [&] (source& f) -> future<> {
            plan.version = f.version();
            remote = f.is_remote() && f.has_ranges();
            if (checkpoint.file_started && plan.version.tag.empty()) {
                throw source_error(plan.opts.path, "the server sends neither an ETag nor a modification time, so the load can't continue safely");
            }
            if (checkpoint.file_started && plan.version != checkpoint.file) {
                throw source_error(plan.opts.path, "it was changed after the load had started");
            }
            if (f.has_ranges()) {
                co_await read_header(plan, *schema, f);
            } else {
                ilog.info("{} can't be read in parallel, because the server doesn't support ranges. Copying it to {} first", printable_name(plan.opts.path), plan.opts.spill_dir);
                copy = co_await f.copy_to(plan.opts.spill_dir);
                plan.copy = copy->dup();
                co_await with_source(co_await make_file_source(seastar::file_handle(*plan.copy).to_file(), plan.opts.path), [&] (source& c) {
                    return read_header(plan, *schema, c);
                });
            }
        });
        lead = std::make_unique<load_lead>(progress, journal, plan.splits, plan.opts.max_rejected_rows);
        lead->copy = plan.copy;
        leads.emplace(plan.session, lead.get());

        // From here on, no tablet of the table moves, splits, merges or is repaired until
        // the attempt ends.
        co_await journal.begins(plan.session);
        co_await ss.local().hold_tablets_for_ingest(plan.opts.table, plan.session, as);
        hosts = co_await live_replicas(_db.local(), gossiper, plan.opts.table, as);
        if (!checkpoint.file_started) {
            if (!checkpoint.timestamp) {
                // Writes made from now on are newer than all files of the load.
                checkpoint.timestamp = api::new_timestamp();
                checkpoint.deletion_time = gc_clock::now();
            }
            checkpoint.file = plan.version;
            checkpoint.file_started = true;
            co_await journal.started(checkpoint);
        }
        plan.timestamp = checkpoint.timestamp + checkpoint.file_index;
        plan.deletion_time = checkpoint.deletion_time;
        plan.loaded = std::move(checkpoint.loaded);
        co_await utils::get_local_injector().inject("ingest_after_timestamp", utils::wait_for_message(std::chrono::minutes(2), &as));
        // A waiter sees all messages that were sent, so each file of a load has its own.
        if (utils::get_local_injector().is_enabled(seastar::format("ingest_after_timestamp_of_file_{}", checkpoint.file_index))) {
            co_await utils::get_local_injector().inject(seastar::format("ingest_after_timestamp_of_file_{}", checkpoint.file_index),
                    utils::wait_for_message(std::chrono::minutes(2), &as));
        }
        as.check();
        find_table(_db.local(), plan.opts.table);
        {
            const auto tm = _db.local().get_shared_token_metadata().get();
            plan.tablets = tm->tablets().get_tablet_map(plan.opts.table).tablet_count();
        }
        if (plan.opts.strategy == sort_strategy::spill) {
            // Each of the fibers that build sstables holds about two buckets at a time.
            const uint64_t bucket_size = std::max<uint64_t>(1 << 20, std::min<uint64_t>(plan.opts.bucket_size, budget->total() / 8));
            plan.buckets_per_tablet = std::max<uint64_t>(1, plan.data_size / bucket_size / plan.tablets);
            plan.chunk_size = 32 << 10;
        }
        progress.splits = plan.splits;
        progress.tablets = plan.tablets;

        nodes_of_load = std::make_unique<node_group>(_ms.local(), plan.session.uuid(), std::move(hosts));
        auto& all = *nodes_of_load;
        auto* const ms = &_ms.local();
        const auto session = plan.session.uuid();
        auto on_abort = [&] () noexcept { all.abort(as.abort_requested_exception_ptr()); };
        auto subscription = as.subscribe(on_abort);
        as.check();

        co_await all.on_all([&] (locator::host_id h) {
            return verbs::send_ingest_prepare(ms, h, to_message(plan, requested, remote || h == plan.leader));
        });
        if (!all.failed()) {
            auto built = all.on_all([&] (locator::host_id h) { return verbs::send_ingest_build(ms, h, session); });
            auto read = co_await coroutine::as_future(all.on_all([&] (locator::host_id h) { return verbs::send_ingest_read(ms, h, session); }));
            read.ignore_ready_future();
            parsed_at = since();
            if (!all.failed() && !plan.copy) {
                // Parts of two versions may have been read.
                auto same = co_await coroutine::as_future(check_version(_db.local(), plan, as));
                if (same.failed()) {
                    co_await all.fail_with(same.get_exception());
                }
            }
            co_await all.on_all([&] (locator::host_id h) {
                return verbs::send_ingest_input_done(ms, h, session).then([] { return node_result(); });
            });
            // Includes what the node counted while it read.
            stats = co_await std::move(built);
        }
        subscription = {};
        as.check();
        all.check();
    } catch (...) {
        ex = std::current_exception();
    }
    if (nodes_of_load) {
        co_await nodes_of_load->end();
    }
    if (lead) {
        // The topology coordinator can free the tablets now.
        lead->fail_splits("the load has ended");
        lead->ended.set_value();
        co_await lead->calls.close();
        leads.erase(plan.session);
    }
    co_await close_copy();
    if (ex) {
        if (is_interruption(ex) && !as.abort_requested()) {
            throw load_interrupted(seastar::format("{}", ex));
        }
        std::rethrow_exception(ex);
    }
    const auto result = seastar::format(
            "{{\"seconds\": {:.3f}, \"parse_done_at\": {:.3f}, \"input_bytes\": {}, \"rows\": {}, \"rejected\": {}, \"merged\": {}, "
            "\"buffered_bytes\": {}, \"spilled_bytes\": {}, \"sstables\": {}, \"sstable_bytes\": {}, \"tablets\": {}, \"loaded_before\": {}, "
            "\"buckets_per_tablet\": {}, \"parse_cpu_s\": {:.2f}, \"sort_cpu_s\": {:.2f}, \"nodes\": {}, \"sent_row_bytes\": {}, \"sent_file_bytes\": {}}}",
            since(), parsed_at, plan.file_size, stats.rows, stats.rejected, stats.merged, stats.buffered_bytes, stats.spilled_bytes,
            stats.sstables, stats.sstable_bytes, plan.tablets, resumed, plan.buckets_per_tablet, stats.parse_ns / 1e9, stats.sort_ns / 1e9,
            nodes_of_load->hosts().size(), stats.sent_row_bytes, stats.sent_file_bytes);
    ilog.info("loaded {}: {}", printable_name(plan.opts.path), result);
    co_return result;
}

} // namespace ingest
