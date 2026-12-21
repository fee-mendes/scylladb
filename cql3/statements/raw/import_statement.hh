/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "cql3/statements/property_definitions.hh"
#include "cql3/statements/raw/cf_statement.hh"

namespace cql3::statements::raw {

class import_options : public property_definitions {};

class import_statement : public cf_statement {
    std::vector<sstring> _sources;
    shared_ptr<import_options> _options;
public:
    import_statement(cf_name name, std::vector<sstring> sources, shared_ptr<import_options> options);

    virtual std::unique_ptr<prepared_statement> prepare(data_dictionary::database db, cql_stats& stats, const cql_config& cfg) override;

    virtual audit::statement_category category() const override;
};

}
