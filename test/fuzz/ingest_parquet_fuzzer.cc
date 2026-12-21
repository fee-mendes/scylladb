/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <cstddef>
#include <cstdint>

#include "test/lib/ingest_checks.hh"

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    ingest_checks::check_parquet({reinterpret_cast<const char*>(data), size});
    return 0;
}
