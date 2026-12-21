/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/rows.hh"

#include <algorithm>
#include <limits>
#include <optional>
#include <span>
#include <string_view>

#include <seastar/core/thread.hh>

#include "dht/i_partitioner.hh"
#include "keys/keys.hh"
#include "mutation/atomic_cell.hh"
#include "mutation/collection_mutation.hh"
#include "mutation/mutation_fragment.hh"
#include "schema/schema.hh"
#include "sstables/sstable_writer.hh"
#include "types/list.hh"
#include "types/listlike_partial_deserializing_iterator.hh"
#include "types/map.hh"
#include "types/set.hh"
#include "types/tuple.hh"
#include "types/user.hh"
#include "utils/UUID_gen.hh"
#include "utils/chunked_vector.hh"
#include "utils/log.hh"
#include "utils/on_internal_error.hh"

namespace ingest {

static logging::logger rlog("ingest_rows");

static constexpr size_t rows_per_sort_group = 1024;
static constexpr size_t prefetch_distance = 8;

// The ids of the elements of a list, which order them. As for lists that CQL writes in a batch, they
// come from the timestamp and the index, but not from anything random: a tablet that is written
// again after a crash must get the same ones, as otherwise it would have all elements twice.
static bytes list_element_id(api::timestamp_type timestamp, int index) {
    static constexpr std::string_view node = "import";
    const auto id = utils::UUID_gen::get_time_UUID_bytes_from_micros_and_submicros(std::chrono::microseconds(timestamp), index);
    bytes out(id.begin(), id.end());
    std::ranges::copy(node, out.end() - node.size());
    return out;
}

// What INSERT writes for a value of a non-frozen collection or user-defined type, or for null
// without a value: a tombstone for the earlier elements, and the new ones.
static collection_mutation make_collection(const abstract_type& type, std::optional<bytes_view> value, api::timestamp_type timestamp, gc_clock::time_point deletion_time) {
    using kind = abstract_type::kind;
    collection_mutation_writer out(tombstone(timestamp - 1, deletion_time));
    if (!value) {
        return std::move(out).finish();
    }
    auto live = [timestamp] (const abstract_type& t, managed_bytes_view v) {
        return atomic_cell::make_live(t, timestamp, v, atomic_cell::collection_member::yes);
    };
    if (type.get_kind() == kind::user) {
        const auto& user = static_cast<const user_type_impl&>(type);
        const managed_bytes_view fields(*value);
        tuple_deserializing_iterator field(fields);
        const auto end = tuple_deserializing_iterator::finish(fields);
        for (size_t i = 0; field != end; ++field, ++i) {
            if (const auto v = *field) {
                out.push_back(managed_bytes_view(bytes_view(serialize_field_index(i))), live(*user.type(i), *v));
            }
        }
        return std::move(out).finish();
    }
    const int size = read_collection_size(*value);
    for (int i = 0; i < size; ++i) {
        const auto key = read_collection_key(*value);
        switch (type.get_kind()) {
        case kind::list:
            out.push_back(managed_bytes_view(bytes_view(list_element_id(timestamp, i))), live(*static_cast<const list_type_impl&>(type).get_elements_type(), managed_bytes_view(key)));
            break;
        case kind::set:
            out.push_back(managed_bytes_view(key), live(*empty_type, managed_bytes_view()));
            break;
        case kind::map:
            out.push_back(managed_bytes_view(key), live(*static_cast<const map_type_impl&>(type).get_values_type(), managed_bytes_view(read_collection_value_nonnull(*value))));
            break;
        default:
            on_internal_error(rlog, seastar::format("unexpected type {} of a non-frozen column", type.name()));
        }
        thread::maybe_yield();
    }
    return std::move(out).finish();
}

// Rows with the same key, for tables with non-frozen collections or user-defined types. These are
// merged by element, so that it doesn't matter whether the rows end up in one sstable.
static clustering_row merge_rows(const schema& s, std::span<const row_ref> rows, api::timestamp_type timestamp, gc_clock::time_point deletion_time) {
    row cells;
    for (const auto& r : rows) {
        const char* p = r.cells();
        for (const auto& c : s.regular_columns()) {
            const auto n = read_unaligned<int32_t>(p);
            p += 4;
            if (n == no_cell) {
                continue;
            }
            const auto value = n >= 0 ? std::optional(bytes_view(reinterpret_cast<const int8_t*>(p), n)) : std::nullopt;
            p += std::max(n, 0);
            if (!c.is_atomic()) {
                cells.apply(c, make_collection(*c.type, value, timestamp, deletion_time));
            } else if (value) {
                cells.apply(c, atomic_cell::make_live(*c.type, timestamp, *value));
            } else {
                cells.apply(c, atomic_cell::make_dead(timestamp, deletion_time));
            }
        }
    }
    return clustering_row(clustering_key_prefix::from_bytes(rows.front().ck()), row_tombstone(), row_marker(timestamp), std::move(cells));
}

static void write_group(sstables::sstable_writer& wr, const schema& s, std::vector<row_ref>& rows, api::timestamp_type timestamp, gc_clock::time_point deletion_time) {
    const clustering_key_prefix_view::tri_compare ck_cmp(s);
    const bool has_ck = s.clustering_key_size() > 0;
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
                const auto r = partition_key_view::from_bytes(a.pk()).legacy_tri_compare(s, partition_key_view::from_bytes(b.pk()));
                return r != 0 ? r < 0 : compare_ck(a, b) < 0;
            });
        }
        i = j;
    }

    const bool atomic = std::ranges::all_of(s.regular_columns(), &column_definition::is_atomic);
    auto same_key = [&] (const row_ref& a, const row_ref& b) {
        return a.token == b.token && a.pk() == b.pk() && compare_ck(a, b) == 0;
    };

    using cell = sstables::live_row_view::cell;
    // Not shared between the sstables that the shard builds at the same time, as
    // the writer may yield in the middle of a row.
    std::vector<cell> values;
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
            if (!atomic) {
                size_t j = i + 1;
                while (j < rows.size() && same_key(r, rows[j])) {
                    ++j;
                }
                wr.consume(merge_rows(s, std::span(rows).subspan(i, j - i), timestamp, deletion_time));
                i = j;
                thread::maybe_yield();
                continue;
            }
            values.assign(s.regular_columns_count(), cell());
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
            } while (j < rows.size() && same_key(r, rows[j]));

            wr.consume(sstables::live_row_view{r.ck(), timestamp, deletion_time, values});
            i = j;
        }
        wr.consume_end_of_partition();
        thread::maybe_yield();
    }
}

void write_rows(sstables::sstable_writer& wr, const schema& s, const std::vector<chunk>& chunks,
        api::timestamp_type timestamp, gc_clock::time_point deletion_time) {
    auto for_each_row = [&] (auto&& f) {
        for (const auto& c : chunks) {
            const size_t used = chunk_used(c);
            for (size_t off = chunk_header; off < used;) {
                const char* row = c.get() + off;
                f(row);
                off += reinterpret_cast<const row_header*>(row)->size;
            }
            thread::maybe_yield();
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
        thread::maybe_yield();
    }
    for_each_row([&] (const char* row) {
        const auto& h = *reinterpret_cast<const row_header*>(row);
        refs[ends[group_of(h.token)]++] = row_ref{h.token, h.ck_prefix, row};
    });

    std::vector<row_ref> group;
    size_t start = 0;
    for (size_t g = 0; g < groups; ++g) {
        group.assign(refs.begin() + start, refs.begin() + ends[g]);
        start = ends[g];
        write_group(wr, s, group, timestamp, deletion_time);
        thread::maybe_yield();
    }
}

} // namespace ingest
