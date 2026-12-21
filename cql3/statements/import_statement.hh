/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "cql3/cql_statement.hh"
#include "ingest/bulk_ingest.hh"

namespace cql3::statements {

/// IMPORT INTO <table> FROM '<file>' [WITH <options>]
///
/// Starts a task that loads a file of this node, and returns the id of the task
/// without waiting for it. The rows don't pass through CQL.
class import_statement : public cql_statement {
    schema_ptr _schema;
    const ingest::ingest_options _options;
public:
    import_statement(schema_ptr schema, ingest::ingest_options options);

    virtual uint32_t get_bound_terms() const override { return 0; }

    virtual bool depends_on(std::string_view ks_name, std::optional<std::string_view> cf_name) const override;

    // A driver never loads files on its control connection.
    bool should_reclassify_control_connection() const override { return true; }

    // The query of a URL may hold a signature.
    virtual sstring mask_secrets(sstring text) const override;

    virtual future<> check_access(query_processor& qp, const service::client_state& state) const override;

    virtual future<::shared_ptr<cql_transport::messages::result_message>>
    execute(query_processor& qp, service::query_state& state, const query_options& options, std::optional<service::group0_guard> guard) const override;
};

}
