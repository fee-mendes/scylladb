/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <optional>
#include <utility>

#include <seastar/core/memory.hh>
#include <seastar/core/semaphore.hh>

#include "seastarx.hh"

namespace ingest {

/// The memory of the loads on one shard: rows that wait to be sorted, and the buffers that
/// read the file, and send and write the rows. The cache and the memtables have the rest of
/// the shard and don't give any of it up to a load, so a load that needs more waits until
/// it has written some of the rows it holds.
class memory_budget {
    size_t _total;
    semaphore _units{_total};
    // Held by the loads for as long as they run.
    size_t _reserved = 0;
    // Outlives all loads.
    static std::optional<memory_budget>& instance() {
        static thread_local std::optional<memory_budget> budget;
        return budget;
    }
public:
    explicit memory_budget(size_t total) : _total(total) {}

    /// Sets the part of the memory of this shard that loads may use. To be called before any load.
    static void set_fraction(double fraction) {
        instance().emplace(size_t(memory::stats().total_memory() * std::clamp(fraction, 0.01, 0.5)));
    }
    static memory_budget& local() { return instance().value(); }

    size_t total() const noexcept { return _total; }
    size_t used() const noexcept { return size_t(std::max<ssize_t>(0, ssize_t(_total) - _units.available_units())); }
    /// What a load may wait for, besides what all loads reserved.
    size_t available_to_wait_for() const noexcept { return _total > _reserved ? _total - _reserved : 0; }
    bool waited_for() const noexcept { return _units.waiters() > 0; }
    semaphore& units() noexcept { return _units; }

    semaphore_units<> reserve(size_t n) {
        _reserved += n;
        return consume_units(_units, n);
    }
    void unreserve(size_t n) noexcept { _reserved -= n; }
};

/// Memory that a job holds, out of the budget of its shard. Counted in `held`, so the job
/// knows whether it has anything to give back.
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

} // namespace ingest
