/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/ingest_job.hh"

#include <algorithm>
#include <ranges>

#include <lz4.h>

#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>

#include "db/config.hh"
#include "dht/i_partitioner.hh"
#include "encoding_stats.hh"
#include "idl/ingest.dist.hh"
#include "locator/abstract_replication_strategy.hh"
#include "locator/token_metadata.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "sstables/sstable_writer.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "streaming/stream_blob.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"

namespace ingest {

static logging::logger ilog("ingest");

static constexpr size_t disk_alignment = 4096;
static constexpr size_t chunk_size = 128 << 10;
static constexpr unsigned build_fibers = 2;
// Spilled rows are written, and read back, in pieces of at most this size.
static constexpr size_t spill_io_size = 256 << 10;
static constexpr unsigned spill_writes = 8;
static constexpr unsigned spill_reads = 16;

thread_local std::unordered_map<::service::session_id, ingest_job*> ingest_job::_running;

ingest_job& ingest_job::find(::service::session_id session) {
    const auto it = _running.find(session);
    if (it == _running.end()) {
        throw load_interrupted("the load is no longer running");
    }
    return *it->second;
}

std::vector<chunk> ingest_job::bucket::take_chunks() {
    if (filling.size()) {
        chunks.push_back(std::move(filling));
        filling = {};
    }
    return std::exchange(chunks, {});
}

ingest_job::ingest_job(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, scheduling_group sg, ingest_plan plan)
    : _db(db)
    , _ms(ms.local())
    , _sg(sg)
    , _plan(std::move(plan))
    , _session(_plan.session)
    , _budget(memory_budget::local())
    , _build_slots(build_fibers)
{}

ingest_job::~ingest_job() {
    _budget.unreserve(_reserved_bytes);
}

void ingest_job::check_abort() const {
    if (_abort) {
        std::rethrow_exception(_abort);
    }
    _guard->check();
    if (!_db.local().column_family_exists(_plan.table)) {
        throw std::runtime_error("the table was dropped");
    }
    if (_table && !_table->views().empty()) {
        // They would lack the rows.
        throw std::runtime_error("a view of the table was created");
    }
}

future<> ingest_job::prepare() {
    _running.emplace(_session, this);
    _guard.emplace(_session);
    _session_closed = _guard->abort_source().subscribe([this] () noexcept {
        abort(std::make_exception_ptr(load_interrupted("the cluster ended the load, because it lost a node or its topology changed")));
    });
    check_abort();
    _table = _db.local().find_column_family(_plan.table).shared_from_this();
    _table_in_use = _table->stream_in_progress();
    _schema = _table->schema();
    if (_schema->version() != _plan.schema_version) {
        throw load_interrupted("the table was altered");
    }
    {
        // Not kept, as it would hold up all topology changes.
        const auto erm = _table->get_effective_replication_map();
        _me = {erm->get_topology().my_host_id(), this_shard_id()};
        _tmap = co_await erm->get_token_metadata().tablets().get_tablet_map(_schema->id()).clone_gently();
    }
    if (_tmap->tablet_count() != _plan.tablets) {
        throw load_interrupted("the number of tablets changed");
    }

    std::vector<std::pair<uint64_t, uint64_t>> loaded;
    for (size_t i = 0; i < _plan.loaded_first.size(); ++i) {
        loaded.emplace_back(dht::token(_plan.loaded_first[i]).unbias(), dht::token(_plan.loaded_last.at(i)).unbias());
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
    auto is_loaded = [&] (locator::tablet_id id) {
        const uint64_t first = _tmap->get_first_token(id).unbias();
        const auto it = std::ranges::upper_bound(loaded, first, {}, &std::pair<uint64_t, uint64_t>::first);
        return it != loaded.begin() && std::prev(it)->second >= _tmap->get_last_token(id).unbias();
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
        auto dest = std::ranges::find(_destinations, builder);
        if (dest == _destinations.end()) {
            dest = _destinations.insert(dest, builder);
        }
        if (builder == _me) {
            ++_tablets_here;
            for (unsigned b = 0; b < _plan.buckets_per_tablet; ++b) {
                _buckets.try_emplace(_tablets.size() * _plan.buckets_per_tablet + b);
            }
        }
        auto copies = replicas | std::views::filter([&] (const locator::tablet_replica& r) { return r != builder; }) | std::ranges::to<std::vector>();
        const uint64_t first = _tmap->get_first_token(*id).unbias();
        const uint64_t last = _tmap->get_last_token(*id).unbias();
        const auto scale = (static_cast<unsigned __int128>(_plan.buckets_per_tablet) << 64) / (static_cast<unsigned __int128>(last - first) + 1);
        _tablets.push_back({builder, std::move(copies), unsigned(dest - _destinations.begin()), is_loaded(*id), first, last, scale});
        co_await coroutine::maybe_yield();
    }

    // The buffers that the job needs as long as it runs, so that what is left for the
    // rows is known. If they are more than the budget, the job runs anyway, as it
    // would wait for good otherwise.
    // For the writers of sstables, and the writes to the spill file
    const size_t reserve = build_fibers * ((1 << 20) + spill_writes * spill_io_size);
    _reserved = _budget.reserve(reserve);
    _reserved_bytes = reserve;
    ilog.debug("load {}: shard has {} bytes for loads, {} reserved, {} buckets per tablet", _plan.session, _budget.total(), reserve,
            _plan.buckets_per_tablet);
    if (!_buckets.empty()) {
        const auto name = seastar::format("{}/ingest-{}-{}.tmp", _db.local().get_config().data_file_directories()[0], _session, this_shard_id());
        _spill = co_await open_file_dma(name, open_flags::rw | open_flags::create | open_flags::truncate);
        co_await remove_file(name);
    }
}

unsigned ingest_job::tablet_of(uint64_t token) const {
    return _tmap->get_tablet_id(dht::token::bias(token)).value();
}

unsigned ingest_job::bucket_of(uint64_t token) const {
    const auto id = tablet_of(token);
    const auto& t = _tablets[id];
    const auto part = uint64_t((static_cast<unsigned __int128>(token - t.first) * t.scale) >> 64);
    return id * _plan.buckets_per_tablet + std::min<uint64_t>(part, _plan.buckets_per_tablet - 1);
}

// Builder side

size_t ingest_job::high_mark() const noexcept {
    return (_budget.total() > _reserved_bytes ? _budget.total() - _reserved_bytes : 0) / 10 * 6;
}

std::optional<charge> ingest_job::try_take(size_t n) {
    if (auto u = try_get_units(_budget.units(), n)) {
        return charge(_held, std::move(*u));
    }
    return std::nullopt;
}

// Waits until the budget has n bytes for this job.
future<charge> ingest_job::take(size_t n) {
    auto& sem = _budget.units();
    if (auto u = try_get_units(sem, n)) {
        co_return charge(_held, std::move(*u));
    }
    // If the job holds nothing, nothing that it waits for can be its own; if it wants
    // more than all loads may ever have, it would wait for good. Either way it goes
    // over the budget for a moment rather than wait.
    if (!_held || n > _budget.available_to_wait_for()) {
        ilog.debug("load {}: takes {} bytes over the budget, holding {}", _plan.session, n, _held);
        co_return charge(_held, consume_units(sem, n));
    }
    // Makes the loads of this shard spill rows.
    for (auto& [_, job] : _running) {
        job->_evict.broadcast();
    }
    co_return charge(_held, co_await get_units(sem, n, _as));
}

future<> ingest_job::receive_from_peer(const temporary_buffer<char>& rows) {
    const auto holder = _calls.hold();
    if (rows.size() < chunk_header || rows.size() > chunk_size) {
        throw std::runtime_error("unexpected rows from another node");
    }
    if (reinterpret_cast<uintptr_t>(rows.get()) % alignof(row_header)) {
        const auto aligned = rows.clone();
        co_await receive(aligned.get(), aligned.size());
        co_return;
    }
    co_await receive(rows.get(), rows.size());
}

// Copying the rows lets each shard account for its own memory, and sorts and
// reads them from local memory. Each bucket has chunks of its own.
future<> ingest_job::receive(const char* data, size_t used) {
    co_await coroutine::switch_to(_sg);
    if (_build_error) {
        std::rethrow_exception(_build_error);
    }
    std::vector<std::pair<bucket*, uint32_t>> rows;
    rows.reserve(used / 64);
    for (size_t off = chunk_header; off < used;) {
        const auto& h = *reinterpret_cast<const row_header*>(data + off);
        if (used - off < sizeof(row_header) || h.size < sizeof(row_header) || h.size > used - off) {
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
                b->room = chunk_size - chunk_header;
            }
            b->room -= n;
        }
        return chunks * chunk_size + rows.size() * sizeof(row_ref);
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
            b->filling = chunk::aligned(disk_alignment, chunk_size);
            set_chunk_used(b->filling, chunk_header);
            b->pending += chunk_size;
            _buffered += chunk_size;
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
    if (_buffered > high_mark() || _budget.waited_for()) {
        _evict.signal();
    }
}

bool ingest_job::evictable(const bucket& b) const {
    return b.has_rows() && b.lock.available_units() > 0;
}

// Above the high mark, and while a load of the shard waits for memory, spills the rows of
// the bucket with the most of them. They are sorted when the sstable of their tablet is
// written, so it is one sstable whatever the memory.
future<> ingest_job::evictor() {
    auto wanted = [this] {
        if (_abort || _build_error) {
            return false;
        }
        const bool more = (!_input_done && _buffered > high_mark()) || (_budget.waited_for() && _buffered > 0);
        return more && std::ranges::any_of(_buckets | std::views::values, [this] (const bucket& b) { return evictable(b); });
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
        bucket* best = nullptr;
        for (auto& b : _buckets | std::views::values) {
            if (evictable(b) && (!best || b.memory.bytes() > best->memory.bytes())) {
                best = &b;
            }
        }
        auto lock = try_get_units(best->lock, 1);
        ilog.debug("load {}: spills {} bytes, {} buffered, {} of {} used", _plan.session, best->memory.bytes(), _buffered, _budget.used(), _budget.total());
        auto chunks = best->take_chunks();
        auto memory = std::move(best->memory);
        const uint64_t rows = std::exchange(best->rows, 0);
        _buffered -= chunks.size() * chunk_size;
        // Waited for in build().
        (void)with_gate(_builds, [this, best, rows, chunks = std::move(chunks), memory = std::move(memory), lock = std::move(*lock), slot = std::move(slot)] () mutable {
            return spill_bucket(*best, std::move(chunks), rows).handle_exception([this] (std::exception_ptr e) {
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
    const size_t bound = sizeof(spilled_chunk) + LZ4_compressBound(chunk_size);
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
            uint32_t stored = LZ4_compress_default(c.get(), to, used, LZ4_compressBound(used));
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

// The rows of a bucket, those in memory and those that were spilled.
future<ingest_job::loaded_rows> ingest_job::load_bucket(unsigned id) {
    auto& b = _buckets.at(id);
    // For good: the rows that are spilled by now are all there are.
    co_await b.lock.wait(1);
    auto spilled = [&] {
        size_t n = 0;
        for (const auto& e : b.extents) {
            n += e.chunks;
        }
        return n;
    };
    auto for_spilled = [&] {
        return spilled() * chunk_size + b.spilled_rows * sizeof(row_ref) + std::min<size_t>(spill_reads, b.extents.size()) * spill_io_size;
    };
    charge more;
    if (b.has_spilled()) {
        if (auto m = try_take(for_spilled())) {
            more = std::move(*m);
        } else {
            // It doesn't wait while it holds rows: those go to the spill file as well.
            if (b.has_rows()) {
                auto chunks = b.take_chunks();
                auto memory = std::move(b.memory);
                _buffered -= chunks.size() * chunk_size;
                co_await spill_bucket(b, std::move(chunks), std::exchange(b.rows, 0));
            }
            more = co_await take(for_spilled());
        }
    }
    loaded_rows loaded{b.take_chunks(), std::move(b.memory)};
    loaded.memory.add(std::move(more));
    auto& chunks = loaded.chunks;
    _buffered -= chunks.size() * chunk_size;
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
            auto c = chunk::aligned(disk_alignment, chunk_size);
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

void ingest_job::finish_input() {
    if (!std::exchange(_input_done, true)) {
        _input_finished.set_value();
    }
}

future<> ingest_job::build() {
    co_await coroutine::switch_to(_sg);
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

// Writes the sstable of each tablet, from what is in memory and what was spilled.
future<> ingest_job::build_tablets() {
    check_abort();
    std::vector<std::vector<unsigned>> outputs;
    for (unsigned t = 0; t < _tablets.size(); ++t) {
        if (_tablets[t].builder != _me) {
            continue;
        }
        std::vector<unsigned> ids;
        for (unsigned b = t * _plan.buckets_per_tablet; b < (t + 1) * _plan.buckets_per_tablet; ++b) {
            const auto& bu = _buckets.at(b);
            if (bu.has_rows() || bu.has_spilled()) {
                ids.push_back(b);
            }
        }
        if (!ids.empty()) {
            outputs.push_back(std::move(ids));
        }
    }
    // The tablets that got no rows are done.
    co_await report({.count = _tablets_here - outputs.size()});
    co_await max_concurrent_for_each(outputs, build_fibers, [this] (std::vector<unsigned>& ids) -> future<> {
        const unsigned tablet = ids.front() / _plan.buckets_per_tablet;
        if (tablet % 2) {
            // The injector takes any other reason to stop for an internal error.
            abort_source stop;
            auto stopping = _as.subscribe([&stop] () noexcept { stop.request_abort(); });
            if (!stopping) {
                stop.request_abort();
            }
            try {
                co_await utils::get_local_injector().inject("ingest_before_odd_tablet", utils::wait_for_message(std::chrono::minutes(2), &stop));
            } catch (const abort_requested_exception&) {
                std::rethrow_exception(_abort);
            }
        }
        co_await seastar::async([this, &ids] { build_sstable(std::move(ids)); });
        const auto id = locator::tablet_id(tablet);
        co_await report({.count = 1, .has_rows = true, .first_token = _tmap->get_first_token(id).raw(), .last_token = _tmap->get_last_token(id).raw()});
    });
}

future<> ingest_job::report(finished_tablets tablets) {
    try {
        co_await ser::ingest_rpc_verbs::send_ingest_tablets_finished(&_ms, _plan.leader, _as, _plan.session, tablets);
    } catch (const rpc::remote_verb_error& e) {
        throw load_interrupted(seastar::format("the leader {} has ended the load: {}", _plan.leader, e.what()));
    }
}

// Writes the rows of the buckets of one tablet, which are in token order, to one sstable,
// adds it to the table, and copies it to the other replicas.
void ingest_job::build_sstable(std::vector<unsigned> buckets) {
    check_abort();
    const unsigned tablet = buckets.front() / _plan.buckets_per_tablet;
    auto cfg = _table->get_sstables_manager().configure_writer("ingest");
    cfg.leave_unsealed = true;
    const auto deletion_time = gc_clock::time_point(gc_clock::duration(_plan.deletion_time));
    encoding_stats enc;
    // The tombstones of collections are older, see write_rows().
    enc.min_timestamp = _plan.timestamp - 1;
    enc.min_local_deletion_time = deletion_time;

    auto sst = _table->make_streaming_sstable_for_write();
    try {
        double partitions = 0;
        for (const auto b : buckets) {
            partitions += _buckets.at(b).cardinality.estimate();
        }
        auto wr = sst->get_writer(*_schema, uint64_t(partitions) + 1, cfg, enc);
        // Reads the next bucket while it writes one.
        auto load = [&] (size_t i) {
            return i < buckets.size() ? load_bucket(buckets[i]) : make_ready_future<loaded_rows>();
        };
        auto next = load(0);
        bool loading = true;
        try {
            for (size_t i = 0; i < buckets.size(); ++i) {
                loading = false;
                const auto rows = next.get();
                next = load(i + 1);
                loading = true;
                write_rows(wr, *_schema, rows.chunks, _plan.timestamp, deletion_time);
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

    const auto& copies = _tablets[tablet].copies;
    // Compaction may delete the sstable once it is in the table. Open files stay readable.
    sstables::sstable_files_snapshot files{.sst = sst};
    _table->add_new_sstable_and_update_cache(sst, [&] (sstables::shared_sstable s) -> future<> {
        if (s == sst) {
            co_await s->seal_sstable(cfg.backup);
            if (!copies.empty()) {
                files.files = co_await s->readable_file_for_all_components();
            }
        }
    }).get();
    if (!copies.empty()) {
        auto targets = copies | std::views::transform([] (const locator::tablet_replica& r) {
            return streaming::node_and_shard{r.host, r.shard};
        }) | std::ranges::to<std::vector>();
        streaming::stream_sstable(_ms, *_table, std::move(files), std::move(targets), streaming::file_stream_id(_plan.session), _session).get();
    }
}

void ingest_job::abort(std::exception_ptr ex) noexcept {
    if (_abort) {
        return;
    }
    _abort = ex;
    _as.request_abort_ex(ex);
    _evict.broadcast();
}

future<> ingest_job::stop() {
    co_await _calls.close();
    _running.erase(_session);
    _session_closed = {};
    if (_spill) {
        co_await _spill.close();
    }
}

} // namespace ingest
