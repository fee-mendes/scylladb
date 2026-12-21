/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/ingest_job.hh"

#include <algorithm>
#include <limits>
#include <ranges>

#include <lz4.h>

#include <seastar/core/align.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/thread.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/switch_to.hh>

#include "cql3/query_processor.hh"
#include "db/config.hh"
#include "db/system_distributed_keyspace.hh"
#include "dht/i_partitioner.hh"
#include "encoding_stats.hh"
#include "idl/ingest.dist.hh"
#include "keys/keys.hh"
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
#include "utils/murmur_hash.hh"

namespace ingest {

static logging::logger ilog("ingest");

static constexpr size_t disk_alignment = 4096;
static constexpr size_t chunk_size = 128 << 10;
static constexpr unsigned build_fibers = 2;
// Spilled rows are written, and read back, in pieces of at most this size.
static constexpr size_t spill_io_size = 256 << 10;
static constexpr unsigned spill_writes = 8;
static constexpr unsigned spill_reads = 16;

// The file is read in pieces of this size, and a bit more to complete the last row. A row
// that doesn't fit in a chunk can't be loaded, wherever it is, see add_csv_row().
static constexpr size_t split_size = 8 << 20;
static constexpr size_t split_tail = chunk_size;
static constexpr size_t split_buffer_size = split_size + split_tail + 4 * disk_alignment;
static constexpr size_t io_size = 1 << 20;
static constexpr size_t index_step = 64 << 10;
static constexpr unsigned max_parse_fibers = 3;
static constexpr unsigned max_send_slots = 64;
// Per shard, between two pieces. The others are counted, not recorded.
static constexpr size_t max_recorded_rejects = 100000;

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

ingest_job::ingest_job(sharded<replica::database>& db, sharded<netw::messaging_service>& ms, cql3::query_processor& qp, scheduling_group sg, ingest_plan plan)
    : _db(db)
    , _ms(ms.local())
    , _qp(qp)
    , _sg(sg)
    , _plan(std::move(plan))
    , _session(_plan.session)
    , _budget(memory_budget::local())
    , _scanner(char(_plan.delimiter))
    , _build_slots(build_fibers)
{}

ingest_job::~ingest_job() {
    _budget.unreserve(_reserved_bytes);
}

uint64_t ingest_job::splits() const {
    return (_plan.file_size - _plan.data_start + split_size - 1) / split_size;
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
    size_t reserve = build_fibers * ((1 << 20) + spill_writes * spill_io_size);
    if (_plan.leader == _me.host) {
        _file = co_await open_file_dma(_plan.path, open_flags::ro);
        prepare_to_parse();
        reserve += _parse_fibers * split_buffer_size + (_destinations.size() + _send_slots.available_units() + 2) * chunk_size;
    }
    _reserved = _budget.reserve(reserve);
    _reserved_bytes = reserve;
    ilog.debug("load {}: shard has {} bytes for loads, {} reserved, {} parse fibers, {} buckets per tablet", _plan.session, _budget.total(), reserve,
            _parse_fibers, _plan.buckets_per_tablet);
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

// Parser side

void ingest_job::prepare_to_parse() {
    auto target = [&] (const column_definition& c) {
        const auto type = c.type->is_reversed() ? c.type->underlying_type() : c.type;
        const auto it = std::ranges::find(_plan.header, c.name_as_text());
        return column_target{type->get_kind(), type, c.type->is_reversed(), it == _plan.header.end() ? -1 : int(it - _plan.header.begin()), &c};
    };
    _pk = _schema->partition_key_columns() | std::views::transform(target) | std::ranges::to<std::vector>();
    _ck = _schema->clustering_key_columns() | std::views::transform(target) | std::ranges::to<std::vector>();
    _regular = _schema->regular_columns() | std::views::transform(target) | std::ranges::to<std::vector>();

    _parse_fibers = std::clamp<size_t>(_budget.total() / 4 / split_buffer_size, 1, max_parse_fibers);
    _send_slots.signal(std::clamp<size_t>(_budget.total() / 16 / chunk_size, 4, max_send_slots));
    _open.resize(_destinations.size());
    _nested.resize(_plan.header.size());
    if (this_shard_id() == 0) {
        _split_states.resize(splits() + 1);
        _split_states[0].set_value(false);
    }
}

void ingest_job::report_to(load_progress& progress) {
    _progress = &progress;
    progress.splits = splits();
}

future<std::optional<uint64_t>> ingest_job::claim_split(bool finished) {
    check_abort();
    // Before they are counted, so that a load which fails for them has them recorded.
    co_await flush_rejects();
    const uint64_t rows = _stats.rows - std::exchange(_reported_rows, _stats.rows);
    const uint64_t rejected = _stats.rejected - std::exchange(_reported_rejected, _stats.rejected);
    co_return co_await container().invoke_on(0, [finished, rows, rejected] (ingest_job& j) {
        auto& p = *j._progress;
        p.splits_done += finished;
        p.rows += rows;
        p.rejected += rejected;
        // max_rejected_rows is what the files before left.
        if (p.rejected - p.rejected_before > j._plan.max_rejected_rows) {
            throw std::runtime_error(seastar::format("{} rows were rejected, more than max_rejected_rows allows", p.rejected));
        }
        return j._next_split < j.splits() ? std::optional(j._next_split++) : std::nullopt;
    });
}

// Whether a split starts inside quotes depends on the number of quotes in all
// splits before it. They are claimed in order and report their effect as soon
// as they are read, so the wait is short.
future<bool> ingest_job::resolve_state(uint64_t split, bool odd_quotes) {
    return container().invoke_on(0, [split, odd_quotes] (ingest_job& j) -> future<bool> {
        const bool start = co_await j._split_states[split].get_shared_future();
        if (!j._split_states[split + 1].available()) {
            j._split_states[split + 1].set_value(start != odd_quotes);
        }
        co_return start;
    });
}

// Wakes up those that wait for a split that will never report.
void ingest_job::fail_splits(std::exception_ptr ex) {
    _next_split = splits();
    for (auto& s : _split_states) {
        if (!s.available()) {
            s.set_exception(ex);
        }
    }
}

future<> ingest_job::parse() {
    co_await coroutine::switch_to(_sg);
    auto parsed = co_await coroutine::as_future(parallel_for_each(std::views::iota(0u, _parse_fibers), [this] (unsigned) {
        return split_fiber();
    }));
    if (!parsed.failed()) {
        for (unsigned d = 0; d < _open.size(); ++d) {
            // It has no rows if the first one was rejected.
            if (_open[d].size() && chunk_used(_open[d]) > chunk_header) {
                _outbox.emplace_back(d, std::move(_open[d]));
            }
        }
        parsed = co_await coroutine::as_future(flush_outbox());
    }
    co_await _sends.close();
    co_await std::move(parsed);
    if (_send_error) {
        std::rethrow_exception(_send_error);
    }
}

future<> ingest_job::split_fiber() {
    std::exception_ptr ex;
    try {
        auto buf = allocate_aligned_buffer<char>(split_buffer_size, disk_alignment);
        std::optional<uint64_t> split;
        while ((split = co_await claim_split(split.has_value()))) {
            co_await parse_split(*split, buf.get());
        }
    } catch (...) {
        ex = std::current_exception();
    }
    if (ex) {
        // The rows before the one that failed the load.
        auto flushed = co_await coroutine::as_future(flush_rejects());
        flushed.ignore_ready_future();
        co_await container().invoke_on(0, [ex] (ingest_job& j) { j.fail_splits(ex); });
        std::rethrow_exception(ex);
    }
}

// pos must be aligned. `to` has room for len, rounded up to the alignment.
future<> ingest_job::read_range(char* to, uint64_t pos, size_t len) {
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), (len + io_size - 1) / io_size), [&] (size_t i) -> future<> {
        const size_t from = i * io_size;
        const size_t wanted = std::min(io_size, len - from);
        for (size_t done = 0; done < wanted;) {
            const size_t got = co_await _file.dma_read(pos + from + done, to + from + done, align_up(wanted, disk_alignment) - done);
            if (!got) {
                throw std::runtime_error("the file shrank during the load");
            }
            done += got;
        }
    });
}

// A row belongs to the split that holds the newline before it.
future<> ingest_job::parse_split(uint64_t split, char* buf) {
    const uint64_t start = _plan.data_start + split * split_size;
    const size_t own = std::min<uint64_t>(split_size, _plan.file_size - start);
    const uint64_t pos = align_down(start, uint64_t(disk_alignment));
    const size_t len = std::min<uint64_t>(own + split_tail, _plan.file_size - start);
    co_await read_range(buf, pos, len + (start - pos));

    const char* const data = buf + (start - pos);
    bool in_quotes = co_await resolve_state(split, _scanner.odd_quotes(data, own));

    static thread_local std::vector<uint32_t> index(index_step);
    std::vector<std::pair<uint32_t, uint32_t>> fields;
    fields.reserve(_plan.header.size() + 1);
    bool skipping = split > 0;
    uint32_t field_start = 0;
    uint32_t row_start = 0;
    bool done = false;

    // Returns true once all rows of the split are done.
    auto consume = [&] (size_t from, size_t n) {
        const size_t count = _scanner.index(data + from, n, from, in_quotes, index.data());
        for (size_t k = 0; k < count; ++k) {
            const uint32_t at = index[k];
            const bool newline = data[at] == '\n';
            if (skipping) {
                if (!newline) {
                    continue;
                }
                skipping = false;
            } else {
                if (fields.size() <= _plan.header.size()) {
                    fields.emplace_back(field_start, at);
                }
                field_start = at + 1;
                if (!newline) {
                    continue;
                }
                _row_position = start + row_start;
                add_csv_row(data, fields);
                fields.clear();
            }
            field_start = row_start = at + 1;
            if (row_start > own) {
                return true;
            }
        }
        return false;
    };

    for (size_t off = 0; off < len && !done; off += index_step) {
        done = consume(off, std::min(index_step, len - off));
        co_await flush_outbox();
        co_await coroutine::maybe_yield();
    }
    if (done || skipping) {
        co_return;
    }
    if (start + len < _plan.file_size) {
        // The last row is longer than the tail that was read with the split.
        throw std::runtime_error(seastar::format("the row at byte {} is longer than {} bytes", start + row_start, split_tail));
    }
    // The last row of the file may lack its newline.
    if (row_start < len) {
        fields.emplace_back(field_start, len);
        _row_position = start + row_start;
        add_csv_row(data, fields);
        co_await flush_outbox();
    }
}

// The reasons name columns and types but never hold values: anyone who may read
// system.imports or system_distributed.import_rejects would see them.
void ingest_job::reject(sstring reason) {
    if (_stats.rejected >= _plan.max_rejected_rows) {
        throw std::runtime_error(seastar::format("the row at byte {} was rejected on node {}: {}", _row_position, _me.host, reason));
    }
    ++_stats.rejected;
    if (_rejects.size() < max_recorded_rejects) {
        _rejects.push_back({int64_t(_row_position), std::move(reason)});
    }
}

future<> ingest_job::flush_rejects() {
    static const sstring insert = seastar::format("INSERT INTO {}.{} (task_id, file, position, host_id, reason) VALUES (?, ?, ?, ?, ?)",
            db::system_distributed_keyspace::NAME, db::system_distributed_keyspace::IMPORT_REJECTS);
    const auto rejects = std::exchange(_rejects, {});
    co_await max_concurrent_for_each(rejects, 16, [this] (const rejected_row& r) {
        return _qp.execute_internal(insert, db::consistency_level::ONE, {_plan.task, int32_t(_plan.file_index), r.position, _me.host.uuid(), r.reason},
                cql3::query_processor::cache_internal::yes).discard_result();
    });
}

// Buffers a row for the shard that builds the sstable.
void ingest_job::add_csv_row(const char* data, field_span fields) {
    size_t text = fields.back().second - fields.front().first;
    if (fields.size() != _plan.header.size()) {
        if (fields.size() == 1 && text <= 1) {
            return; // empty line
        }
        reject(seastar::format("{} fields instead of {}", fields.size(), _plan.header.size()));
        return;
    }

    static thread_local std::string unquoted;
    // Returns the text of a field, or nullopt for null: an empty field without quotes.
    auto text_of = [&] (int field) -> std::optional<std::string_view> {
        std::string_view s(data + fields[field].first, fields[field].second - fields[field].first);
        if (size_t(field) + 1 == fields.size() && s.ends_with('\r')) {
            s.remove_suffix(1);
        }
        if (s.empty()) {
            return std::nullopt;
        }
        if (s.size() < 2 || s.front() != '"' || s.back() != '"') {
            return s;
        }
        s = s.substr(1, s.size() - 2);
        if (!s.contains('"')) {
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

    if (text > chunk_size) {
        reject(seastar::format("it takes {} bytes, more than {}", text, chunk_size));
        return;
    }
    for (const auto* columns : {&_pk, &_ck, &_regular}) {
        for (const auto& c : *columns) {
            if (c.field < 0 || !is_nested(*c.type)) {
                continue;
            }
            if (const auto s = text_of(c.field)) {
                auto value = convert_nested(*c.type, *s);
                if (!value) {
                    reject(seastar::format("not a valid {} for column {}", c.type->cql3_type_name(), c.def->name_as_text()));
                    return;
                }
                text += value->size();
                _nested[c.field] = std::move(*value);
            }
        }
    }
    // Appends the value of a field, whose text is `s`.
    auto write = [&] (const column_target& c, std::string_view s, char*& out) {
        if (!is_nested(*c.type)) {
            return convert(c, s, out);
        }
        const auto& value = _nested[c.field];
        std::memcpy(out, value.data(), value.size());
        out += value.size();
        return true;
    };

    // A value takes at most 16 bytes plus its part of `text`.
    static thread_local std::vector<char> key;
    key.resize(text + 18 * (_pk.size() + _ck.size()));
    char* out = key.data();
    // Returns why the key can't be written.
    auto add_key = [&] (const std::vector<column_target>& columns) -> std::optional<sstring> {
        for (const auto& c : columns) {
            char* size_at = out;
            out += 2;
            const auto s = text_of(c.field);
            if (!s) {
                return seastar::format("no value for key column {}", c.def->name_as_text());
            }
            if (!write(c, *s, out)) {
                return seastar::format("not a valid {} for key column {}", c.type->cql3_type_name(), c.def->name_as_text());
            }
            const size_t n = out - size_at - 2;
            if (n > std::numeric_limits<uint16_t>::max()) {
                return seastar::format("key column {} is longer than 64 KiB", c.def->name_as_text());
            }
            write_be_int(size_at, uint16_t(n));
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
    const char* const ck = out;
    if (auto why = add_key(_ck)) {
        reject(std::move(*why));
        return;
    }
    const size_t ck_size = out - ck;
    if (pk_size > std::numeric_limits<uint16_t>::max() || ck_size > std::numeric_limits<uint16_t>::max()) {
        reject("the key is longer than 64 KiB");
        return;
    }

    const auto& target = _tablets[tablet_of(token)];
    const unsigned dest = target.dest;
    const size_t bound = align_up(sizeof(row_header) + pk_size + ck_size + text + 20 * _regular.size(), size_t(8));
    if (bound + chunk_header > chunk_size) {
        reject(seastar::format("it may take {} bytes, more than {}", bound, chunk_size - chunk_header));
        return;
    }
    char* const row = reserve(dest, bound);
    char* p = row + sizeof(row_header);
    std::memcpy(p, key.data(), pk_size + ck_size);
    p += pk_size + ck_size;
    for (const auto& c : _regular) {
        char* const size_at = p;
        p += 4;
        int32_t n = no_cell;
        if (c.field >= 0) {
            if (const auto s = text_of(c.field)) {
                if (!write(c, *s, p)) {
                    reject(seastar::format("not a valid {} for column {}", c.type->cql3_type_name(), c.def->name_as_text()));
                    return;
                }
                n = p - size_at - 4;
            } else if (_plan.delete_nulls) {
                n = deleted_cell;
            }
        }
        write_unaligned<int32_t>(size_at, n);
    }
    const size_t size = align_up(size_t(p - row), size_t(8));
    *reinterpret_cast<row_header*>(row) = row_header{
        .size = uint32_t(size),
        .pk_size = uint16_t(pk_size),
        .ck_size = uint16_t(ck_size),
        .token = token,
        .ck_prefix = _ck.empty() ? 0 : order_prefix(_ck[0], ck + 2, net::ntoh(read_unaligned<uint16_t>(ck))),
    };
    if (!target.loaded) {
        set_chunk_used(_open[dest], chunk_used(_open[dest]) + size);
    }
    ++_stats.rows;
}

// Returns where the next row for the destination goes, with room for n bytes. They must fit in a chunk.
char* ingest_job::reserve(unsigned d, size_t n) {
    auto& c = _open[d];
    if (c.size() && chunk_used(c) + n > c.size()) {
        _outbox.emplace_back(d, std::move(c));
        c = {};
    }
    if (!c.size()) {
        c = chunk::aligned(disk_alignment, chunk_size);
        set_chunk_used(c, chunk_header);
    }
    return c.get_write() + chunk_used(c);
}

future<> ingest_job::flush_outbox() {
    while (!_outbox.empty()) {
        if (_send_error) {
            std::rethrow_exception(_send_error);
        }
        auto [d, c] = std::move(_outbox.back());
        _outbox.pop_back();
        auto units = co_await get_units(_send_slots, 1);
        // Waited for in parse().
        (void)with_gate(_sends, [this, d, c = std::move(c), units = std::move(units)] () mutable {
            return send(d, std::move(c)).handle_exception([this] (std::exception_ptr e) {
                _send_error = e;
            }).finally([units = std::move(units)] {});
        });
    }
}

future<> ingest_job::send(unsigned d, chunk c) {
    const size_t used = chunk_used(c);
    const auto [host, shard] = _destinations[d];
    if (host == _me.host) {
        co_await container().invoke_on(shard, [data = c.get(), used] (ingest_job& j) {
            return j.receive(data, used);
        });
    } else {
        try {
            co_await ser::ingest_rpc_verbs::send_ingest_rows(&_ms, host, _as, _plan.session, shard, c.share(0, used));
        } catch (const rpc::remote_verb_error& e) {
            // If it is not an interruption, the node also tells the leader, in ingest_build.
            throw load_interrupted(seastar::format("node {} takes no more rows: {}", host, e.what()));
        }
    }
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
    fail_splits(ex);
    _evict.broadcast();
}

future<> ingest_job::stop() {
    co_await _calls.close();
    _running.erase(_session);
    _session_closed = {};
    if (_file) {
        co_await _file.close();
    }
    if (_spill) {
        co_await _spill.close();
    }
}

} // namespace ingest
