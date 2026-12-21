/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/import_statement.hh"

#include <seastar/core/coroutine.hh>

#include "auth/permission.hh"
#include "cql3/column_identifier.hh"
#include "cql3/column_specification.hh"
#include "cql3/query_processor.hh"
#include "cql3/result_set.hh"
#include "cql3/statements/prepared_statement.hh"
#include "cql3/statements/raw/import_statement.hh"
#include "auth/authenticated_user.hh"
#include "data_dictionary/data_dictionary.hh"
#include "exceptions/exceptions.hh"
#include "ingest/journal.hh"
#include "ingest/source.hh"
#include "service/client_state.hh"
#include "service/query_state.hh"
#include "service/raft/raft_group0_client.hh"
#include "transport/messages/result_message.hh"
#include "types/types.hh"
#include "validation.hh"

#include <fmt/ranges.h>
#include <ranges>

namespace cql3::statements {

raw::import_statement::import_statement(cf_name name, std::vector<sstring> sources, shared_ptr<import_options> options)
    : cf_statement(std::move(name))
    , _sources(std::move(sources))
    , _options(std::move(options))
{}

std::unique_ptr<prepared_statement> raw::import_statement::prepare(data_dictionary::database db, cql_stats&, const cql_config&) {
    auto schema = validation::validate_column_family(db, keyspace(), column_family());
    _options->validate({"endpoint", "format", "delimiter", "nulls", "max_rejected_rows"});

    ingest::ingest_options options;
    options.table = schema->id();
    options.path = _sources.front();
    options.files = _sources;
    options.endpoint = _options->get_string("endpoint", "");
    try {
        if (_options->has_property("format")) {
            options.format = ingest::parse_format(_options->get_string("format", ""));
        }
        if (_options->has_property("delimiter")) {
            options.delimiter = ingest::parse_delimiter(_options->get_string("delimiter", ""));
        }
        if (_options->has_property("nulls")) {
            options.delete_nulls = ingest::parse_delete_nulls(_options->get_string("nulls", ""));
        }
    } catch (const std::invalid_argument& e) {
        throw exceptions::invalid_request_exception(e.what());
    }
    if (_options->has_property("max_rejected_rows")) {
        const auto n = property_definitions::to_long("max_rejected_rows", _options->get_string("max_rejected_rows", ""), 0);
        if (n < 0) {
            throw exceptions::invalid_request_exception("max_rejected_rows must not be negative");
        }
        options.max_rejected_rows = n;
    }
    return std::make_unique<prepared_statement>(audit_info(), ::make_shared<statements::import_statement>(std::move(schema), std::move(options)));
}

audit::statement_category raw::import_statement::category() const {
    // It is rare and concerns the node and other servers, unlike writes of rows. It
    // can be audited without auditing these.
    return audit::statement_category::ADMIN;
}

import_statement::import_statement(schema_ptr schema, ingest::ingest_options options)
    : cql_statement(&timeout_config::other_timeout)
    , _schema(std::move(schema))
    , _options(std::move(options))
{
    _metadata = ::make_shared<metadata>(std::vector<lw_shared_ptr<column_specification>>{
        make_lw_shared<column_specification>(_schema->ks_name(), _schema->cf_name(), ::make_shared<column_identifier>("task_id", true), uuid_type),
    });
}

bool import_statement::depends_on(std::string_view ks_name, std::optional<std::string_view> cf_name) const {
    return ks_name == _schema->ks_name() && (!cf_name || *cf_name == _schema->cf_name());
}

sstring import_statement::mask_secrets(sstring text) const {
    std::string out(text);
    bool missed = false;
    for (const auto& name : _options.files) {
        const std::string source(name);
        const std::string query = source.substr(ingest::without_query(source).size());
        if (query.empty()) {
            continue;
        }
        std::string quoted;
        for (const char c : query) {
            quoted.append(c == '\'' ? 2 : 1, c);
        }
        bool found = false;
        for (const auto& secret : {quoted, query}) {
            for (size_t at = 0; (at = out.find(secret, at)) != out.npos; at += 4) {
                out.replace(at, secret.size(), "?***");
                found = true;
            }
        }
        missed |= !found;
    }
    if (missed) {
        auto masked = _options.files | std::views::transform([] (const sstring& name) {
            const bool secret = ingest::without_query(name).size() != name.size();
            return seastar::format("'{}{}'", ingest::printable_name(name), secret ? "?***" : "");
        });
        return seastar::format("IMPORT INTO {}.{} FROM {}", _schema->ks_name(), _schema->cf_name(), fmt::join(masked, ", "));
    }
    return out;
}

future<> import_statement::check_access(query_processor&, const service::client_state& state) const {
    return state.has_column_family_access(_schema->ks_name(), _schema->cf_name(), auth::permission::MODIFY);
}

future<::shared_ptr<cql_transport::messages::result_message>>
import_statement::execute(query_processor& qp, service::query_state& state, const query_options&, std::optional<service::group0_guard>) const {
    tasks::task_id id;
    try {
        const auto& client = state.get_client_state();
        id = co_await qp.start_import(_options, ingest::requester{
            .username = client.user() && client.user()->name ? *client.user()->name : sstring(auth::anonymous_username),
            .client = client.get_client_address().addr(),
        });
    } catch (const std::invalid_argument& e) {
        throw exceptions::invalid_request_exception(e.what());
    }
    auto rows = std::make_unique<result_set>(_metadata);
    rows->add_row({uuid_type->decompose(id.uuid())});
    co_return ::make_shared<cql_transport::messages::result_message::rows>(result(std::move(rows)));
}

}
