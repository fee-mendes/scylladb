/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "ingest/source.hh"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstring>
#include <map>
#include <optional>

#include <fnmatch.h>
#include <ifaddrs.h>
#include <netinet/in.h>

#include <seastar/core/align.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/http/client.hh>
#include <seastar/http/reply.hh>
#include <seastar/http/request.hh>

#include "db/config.hh"
#include "ingest/address.hh"
#include "ingest/bulk_ingest.hh"
#include "replica/database.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstables_manager.hh"
#include "utils/UUID_gen.hh"
#include "utils/http.hh"
#include "utils/lister.hh"
#include "utils/http_client_error_processing.hh"
#include "utils/log.hh"

namespace ingest {

static logging::logger srclog("ingest_source");

source_error::source_error(std::string_view name, std::string_view why)
    : std::runtime_error(fmt::format("cannot read {}: {}", printable_name(name), why))
{}

// ---- Names

namespace {

struct url {
    std::string scheme;
    // The bucket, for an object
    std::string host;
    uint16_t port = 0;
    // Starts with a slash. The key of an object comes after it.
    std::string path;
    // With the question mark
    std::string query;

    bool is_http() const { return scheme == "http" || scheme == "https"; }
    std::string authority() const {
        const auto h = host.find(':') == std::string::npos ? host : fmt::format("[{}]", host);
        return port == (scheme == "https" ? 443 : 80) ? h : fmt::format("{}:{}", h, port);
    }
    std::string origin() const { return fmt::format("{}://{}", scheme, authority()); }
};

}

bool is_url(std::string_view name) {
    const auto at = name.find("://");
    return at != name.npos && at && std::ranges::all_of(name.substr(0, at), [] (char c) { return std::isalnum(static_cast<unsigned char>(c)); });
}

static bool is_http_url(std::string_view name) {
    return is_url(name) && std::tolower(static_cast<unsigned char>(name[0])) == 'h';
}

std::string_view without_query(std::string_view name) {
    return is_http_url(name) ? name.substr(0, name.find_first_of("?#")) : name;
}

sstring printable_name(std::string_view name) {
    return sstring(without_query(name));
}

static std::string lower(std::string_view s) {
    std::string out(s);
    std::ranges::transform(out, out.begin(), [] (unsigned char c) { return std::tolower(c); });
    return out;
}

static std::string percent_decode(std::string_view s) {
    std::string out;
    for (size_t i = 0; i < s.size(); ++i) {
        uint8_t v;
        if (s[i] == '%' && i + 2 < s.size() && std::from_chars(&s[i + 1], &s[i + 1] + 2, v, 16).ptr == &s[i + 1] + 2) {
            out.push_back(char(v));
            i += 2;
        } else {
            out.push_back(s[i]);
        }
    }
    return out;
}

// Servers may resolve such segments, and so leave a directory that is allowed.
static bool has_dot_segment(std::string_view path) {
    for (size_t at = 0; at <= path.size();) {
        const auto end = std::min(path.find_first_of("/\\", at), path.size());
        const auto segment = path.substr(at, end - at);
        if (segment == "." || segment == "..") {
            return true;
        }
        at = end + 1;
    }
    return false;
}

static url parse_url(std::string_view s) {
    auto bad = [&] (std::string_view why) {
        return std::invalid_argument(fmt::format("bad URL {}: {}", printable_name(s), why));
    };
    if (!is_url(s)) {
        throw bad("it has no scheme");
    }
    // Spaces and line breaks would end up in the request.
    if (std::ranges::any_of(s, [] (unsigned char c) { return c < 0x20 || c == 0x7f; })) {
        throw bad("it has control characters");
    }
    const auto colon = s.find("://");
    url u{.scheme = lower(s.substr(0, colon))};
    s.remove_prefix(colon + 3);
    if (!u.is_http() && u.scheme != "s3" && u.scheme != "gs") {
        throw bad("the scheme must be s3, gs, http or https");
    }

    const auto slash = std::min(s.find_first_of(u.is_http() ? "/?#" : "/"), s.size());
    auto host = s.substr(0, slash);
    auto rest = s.substr(slash);
    if (u.is_http()) {
        if (s.find(' ') != s.npos || s.find('#') != s.npos) {
            throw bad("it has a space or a #");
        }
        if (host.find('@') != host.npos) {
            throw bad("it has a user name");
        }
        const auto query = std::min(rest.find('?'), rest.size());
        u.query = rest.substr(query);
        rest = rest.substr(0, query);

        u.port = u.scheme == "https" ? 443 : 80;
        const bool ipv6 = host.starts_with('[');
        const auto host_end = ipv6 ? host.find(']') : std::min(host.find(':'), host.size());
        if (host_end == host.npos) {
            throw bad("bad address");
        }
        const auto port = host.substr(host_end + ipv6);
        if (!port.empty()) {
            const auto* end = port.data() + port.size();
            const auto [ptr, ec] = std::from_chars(port.data() + 1, end, u.port);
            if (port[0] != ':' || ec != std::errc() || ptr != end || !u.port) {
                throw bad("bad port");
            }
        }
        host = host.substr(ipv6, host_end - ipv6);
        u.host = lower(host);
        if (!std::ranges::all_of(u.host, [&] (unsigned char c) { return std::isalnum(c) || c == '.' || c == '-' || c == '_' || (ipv6 && c == ':'); })) {
            throw bad("bad host name");
        }
    } else {
        u.host = host;
        if (!std::ranges::all_of(u.host, [] (unsigned char c) { return std::isalnum(c) || c == '.' || c == '-' || c == '_'; })) {
            throw bad("bad bucket name");
        }
    }
    if (u.host.empty()) {
        throw bad(u.is_http() ? "it has no host" : "it has no bucket");
    }
    u.path = rest.empty() ? "/" : std::string(rest);
    if (has_dot_segment(u.is_http() ? percent_decode(u.path) : u.path)) {
        throw bad("it has . or .. as a path segment");
    }
    return u;
}

enum class access {
    denied,
    // By the entry "remote", which doesn't include the machine itself
    remote,
    // By the entry * or one that names it
    anywhere,
};

static access access_to(const std::vector<sstring>& prefixes, const url& u) {
    auto result = access::denied;
    for (const auto& p : prefixes) {
        if (p == "*") {
            return access::anywhere;
        }
        if (p == "remote") {
            result = access::remote;
            continue;
        }
        const auto prefix = parse_url(p);
        if (!prefix.query.empty()) {
            throw std::invalid_argument("import_url_prefixes has an entry with a query");
        }
        if (prefix.scheme == u.scheme && prefix.host == u.host && prefix.port == u.port && u.path.starts_with(prefix.path)
                && (prefix.path.ends_with('/') || u.path.size() == prefix.path.size() || u.path[prefix.path.size()] == '/')) {
            return access::anywhere;
        }
    }
    return result;
}

bool is_allowed_url(const std::vector<sstring>& prefixes, std::string_view s) {
    return access_to(prefixes, parse_url(s)) != access::denied;
}

// ---- What sources share

future<temporary_buffer<char>> source::read_exactly(uint64_t pos, size_t len) {
    const uint64_t from = align_down(pos, uint64_t(alignment));
    const size_t skip = pos - from;
    auto buf = temporary_buffer<char>::aligned(alignment, align_up(len + skip, alignment));
    co_await read(buf.get_write(), from, len + skip);
    buf.trim(len + skip);
    buf.trim_front(skip);
    co_return buf;
}

future<temporary_buffer<char>> source::read_start(size_t len) {
    return read_exactly(0, std::min<uint64_t>(len, _version.size));
}

future<file> source::copy_to(sstring) {
    throw std::logic_error("only a source without ranges has to be copied");
}

// ---- Local files

namespace {

class file_source final : public source {
    file _file;
    sstring _name;
public:
    file_source(file f, sstring name, source_version v)
        : _file(std::move(f))
        , _name(std::move(name))
    {
        _version = std::move(v);
    }

    future<> read(char* to, uint64_t pos, size_t len) override {
        const size_t room = align_up(len, alignment);
        size_t done = 0;
        while (done < len) {
            const size_t got = co_await _file.dma_read(pos + done, to + done, room - done);
            if (!got) {
                throw source_error(_name, "it shrank during the load");
            }
            done += got;
        }
    }

    future<> close() override { return _file.close(); }
};

}

future<std::unique_ptr<source>> make_file_source(file f, sstring name) {
    const auto st = co_await f.stat();
    // In nanoseconds
    const auto tag = to_sstring(int64_t(st.st_mtim.tv_sec) * 1'000'000'000 + st.st_mtim.tv_nsec);
    co_return std::make_unique<file_source>(std::move(f), std::move(name), source_version{uint64_t(st.st_size), tag});
}

static future<std::unique_ptr<source>> open_local_file(sstring path) {
    file f;
    try {
        f = co_await open_file_dma(path, open_flags::ro);
    } catch (const std::system_error& e) {
        throw source_error(path, e.code().message());
    }
    co_return co_await make_file_source(std::move(f), std::move(path));
}

// ---- Objects

// The connections that a shard has for a load. Each carries one read at a time.
static constexpr unsigned max_connections = 32;

namespace {

// Retries are up to the client.
class object_source final : public source {
    shared_ptr<sstables::object_storage_client> _client;
    sstables::object_name _object;
    sstring _name;
    abort_source& _as;
public:
    object_source(shared_ptr<sstables::object_storage_client> client, sstables::object_name object, sstring name, source_version v, abort_source& as)
        : _client(std::move(client))
        , _object(std::move(object))
        , _name(std::move(name))
        , _as(as)
    {
        _version = std::move(v);
    }

    bool is_remote() const override { return true; }

    future<> read(char* to, uint64_t pos, size_t len) override {
        if (!len) {
            co_return;
        }
        auto in = input_stream<char>(_client->make_ranged_download_source(_object, pos, len, &_as));
        std::exception_ptr ex;
        size_t done = 0;
        try {
            while (done < len) {
                const auto buf = co_await in.read_up_to(len - done);
                if (buf.empty()) {
                    throw std::runtime_error("the object ended early");
                }
                std::memcpy(to + done, buf.get(), buf.size());
                done += buf.size();
            }
        } catch (...) {
            ex = std::current_exception();
        }
        co_await in.close();
        if (ex) {
            _as.check();
            throw source_error(_name, fmt::format("{}", ex));
        }
    }

    future<> close() override { return make_ready_future<>(); }
};

}

static shared_ptr<sstables::object_storage_client> object_client(replica::database& db, const url& u, sstring endpoint) {
    auto& manager = db.get_user_sstables_manager();
    if (endpoint.empty()) {
        auto all = manager.endpoints(u.scheme);
        if (all.size() != 1) {
            throw std::invalid_argument(all.empty()
                ? fmt::format("no endpoint of type {} is configured in object_storage_endpoints", u.scheme)
                : fmt::format("several endpoints of type {} are configured, so the option endpoint must name one", u.scheme));
        }
        endpoint = all.front();
    } else if (!manager.is_known_endpoint(endpoint, u.scheme)) {
        throw std::invalid_argument(fmt::format("object_storage_endpoints has no endpoint {} of type {}", endpoint, u.scheme));
    }
    return manager.get_endpoint_client(endpoint);
}

static future<std::unique_ptr<source>> open_object(replica::database& db, sstring name, sstring endpoint, abort_source& as) {
    const auto u = parse_url(name);
    const auto key = std::string_view(u.path).substr(1);
    if (key.empty()) {
        throw std::invalid_argument(fmt::format("{} has no object name", name));
    }
    auto client = object_client(db, u, std::move(endpoint));
    sstables::object_name object(u.host, key);
    source_version version;
    try {
        auto v = co_await client->get_object_version(object, &as);
        version = {v.size, std::move(v.tag)};
    } catch (...) {
        as.check();
        throw source_error(name, fmt::format("{}", std::current_exception()));
    }
    co_return std::make_unique<object_source>(std::move(client), std::move(object), std::move(name), std::move(version), as);
}

// ---- HTTP

namespace {

using status_type = http::reply::status_type;

class http_status_error : public std::runtime_error {
public:
    status_type status;
    explicit http_status_error(status_type s)
        : std::runtime_error(fmt::format("the server answered {}", s))
        , status(s)
    {}
};

// The server sent nothing for too long.
class http_stall_error : public std::runtime_error {
public:
    http_stall_error() : std::runtime_error("the server stopped answering") {}
};

// Asks each time, as addresses come and go. Doesn't use network_interfaces() of
// Seastar, which fails if another process has a netlink socket with the same id.
static bool is_interface_address(const net::inet_address& address) {
    ifaddrs* list = nullptr;
    if (getifaddrs(&list)) {
        throw std::system_error(errno, std::system_category(), "getifaddrs");
    }
    const std::unique_ptr<ifaddrs, decltype([] (ifaddrs* p) { freeifaddrs(p); })> owner(list);
    for (const auto* i = list; i; i = i->ifa_next) {
        const auto family = i->ifa_addr ? i->ifa_addr->sa_family : AF_UNSPEC;
        if ((family == AF_INET && address == net::inet_address(reinterpret_cast<const sockaddr_in*>(i->ifa_addr)->sin_addr))
                || (family == AF_INET6 && address == net::inet_address(reinterpret_cast<const sockaddr_in6*>(i->ifa_addr)->sin6_addr))) {
            return true;
        }
    }
    return false;
}

// Refuses to connect to the machine itself. A user of the database could otherwise
// read from services that trust local connections.
class remote_connection_factory final : public utils::http::dns_connection_factory {
public:
    using dns_connection_factory::dns_connection_factory;
protected:
    // Checks the address that is used, as a name can lead to another one each time.
    future<connected_socket> connect(net::inet_address address) override {
        if (is_machine_address(address) || is_interface_address(address)) {
            throw std::invalid_argument(fmt::format("{} is an address of this machine. To load from it, add its URL to import_url_prefixes in scylla.yaml", _host));
        }
        return dns_connection_factory::connect(address);
    }
};

class http_source final : public source {
    static constexpr std::chrono::seconds stall_timeout{30};
    static constexpr unsigned max_redirects = 5;
    static constexpr unsigned max_relocations = 5;

    replica::database& _db;
    sstring _name;
    const unsigned _retries;
    abort_source& _as;
    // By origin, and whether it may be this machine. They stay open until the end, as
    // reads may still use them.
    std::map<std::pair<std::string, bool>, std::unique_ptr<http::client>> _clients;
    semaphore _connections{max_connections};
    // Where redirects led to. Such a URL can expire.
    url _location;
    unsigned _located = 0;
    semaphore _locating{1};
    bool _ranges = false;

    using handler = noncopyable_function<future<>(const http::reply&, input_stream<char>&, timer<lowres_clock>&)>;

public:
    http_source(replica::database& db, sstring name, bool patient, abort_source& as)
        : _db(db)
        , _name(std::move(name))
        , _retries(patient ? 10 : 3)
        , _as(as)
    {}

    bool is_remote() const override { return true; }
    bool has_ranges() const override { return _ranges; }

    future<> open() {
        return with_retries([this] { return locate(); });
    }

    future<> read(char* to, uint64_t pos, size_t len) override {
        const auto units = co_await get_units(_connections, 1, _as);
        size_t done = 0;
        size_t failed_at = 0;
        unsigned relocated = 0;
        unsigned failures = 0;
        while (done < len) {
            std::exception_ptr ex;
            const auto located = _located;
            try {
                co_await read_range(to, pos, len, done);
                continue;
            } catch (const http_status_error& e) {
                ex = std::current_exception();
                // The URL that a redirect led to may have expired.
                const bool moved = http::reply::classify_status(e.status) == http::reply::status_class::redirection || e.status == status_type::unauthorized
                        || e.status == status_type::forbidden || e.status == status_type::not_found || e.status == status_type::gone;
                if (moved && relocated < max_relocations) {
                    ++relocated;
                    ex = {};
                }
            } catch (...) {
                ex = std::current_exception();
            }
            if (!ex) {
                co_await relocate(located);
                continue;
            }
            if (done > failed_at) {
                failed_at = done;
                failures = 0;
            }
            co_await before_retry(std::move(ex), failures++);
        }
    }

    future<temporary_buffer<char>> read_start(size_t len) override {
        if (_ranges) {
            co_return co_await source::read_start(len);
        }
        temporary_buffer<char> out(len);
        size_t done = 0;
        co_await with_retries([&] {
            done = 0;
            return request(_location, {}, [&] (const http::reply& rep, input_stream<char>& in, timer<lowres_clock>& stall) -> future<> {
                check_whole_file(rep);
                while (done < len) {
                    const auto buf = co_await in.read_up_to(len - done);
                    if (buf.empty()) {
                        break;
                    }
                    stall.rearm(lowres_clock::now() + stall_timeout);
                    std::memcpy(out.get_write() + done, buf.get(), buf.size());
                    done += buf.size();
                }
            });
        });
        out.trim(done);
        co_return out;
    }

    future<file> copy_to(sstring directory) override {
        const auto name = seastar::format("{}/ingest-{}.tmp", directory, utils::UUID_gen::get_time_UUID());
        auto f = co_await open_file_dma(name, open_flags::wo | open_flags::create | open_flags::exclusive);
        // Other shards can only get a file that is open for nothing but reading.
        auto result = co_await coroutine::as_future(open_file_dma(name, open_flags::ro));
        // Nothing to clean up after a crash.
        co_await remove_file(name);
        std::exception_ptr ex;
        file out;
        try {
            out = co_await std::move(result);
            co_await with_retries([&] {
                return request(_location, {}, [&] (const http::reply& rep, input_stream<char>& in, timer<lowres_clock>& stall) -> future<> {
                    check_whole_file(rep);
                    co_await f.truncate(0);
                    co_await copy_body(in, f, stall);
                });
            });
        } catch (...) {
            ex = std::current_exception();
        }
        co_await f.close();
        if (ex) {
            if (out) {
                co_await out.close();
            }
            std::rethrow_exception(ex);
        }
        co_return out;
    }

    future<> close() override {
        for (auto& [origin, client] : _clients) {
            co_await client->close();
        }
    }

private:
    static bool can_retry(const std::exception_ptr& ex) {
        try {
            std::rethrow_exception(ex);
        } catch (const http_status_error& e) {
            return bool(utils::http::from_http_code(e.status));
        } catch (const http_stall_error&) {
            return true;
        } catch (const httpd::response_parsing_exception&) {
            return true; // The connection closed before the reply.
        } catch (const std::system_error& e) {
            return bool(utils::http::from_system_error(e));
        } catch (...) {
            return false;
        }
    }

    // Throws if there is no point in trying again.
    future<> before_retry(std::exception_ptr ex, unsigned failures) {
        _as.check();
        if (failures >= _retries || !can_retry(ex)) {
            try {
                std::rethrow_exception(ex);
            } catch (const source_error&) {
                throw;
            } catch (const std::invalid_argument&) {
                throw;
            } catch (...) {
                throw source_error(_name, fmt::format("{}", ex));
            }
        }
        srclog.debug("Reading {} failed, retrying: {}", printable_name(_name), ex);
        if (failures) {
            co_await sleep_abortable(std::min(std::chrono::milliseconds(100) * (1 << failures), std::chrono::milliseconds(10'000)), _as);
        }
    }

    future<> with_retries(noncopyable_function<future<>()> f) {
        for (unsigned failures = 0;; ++failures) {
            auto done = co_await coroutine::as_future(f());
            if (!done.failed()) {
                co_return;
            }
            co_await before_retry(done.get_exception(), failures);
        }
    }

    http::client& client_of(const url& u) {
        const auto access = access_to(_db.get_config().import_url_prefixes(), u);
        if (access == access::denied) {
            throw std::invalid_argument(fmt::format("import_url_prefixes in scylla.yaml doesn't allow {}", printable_name(_name)));
        }
        const bool anywhere = access == access::anywhere;
        auto& c = _clients[{u.origin(), anywhere}];
        if (!c) {
            std::unique_ptr<http::connection_factory> connections;
            if (anywhere) {
                connections = std::make_unique<utils::http::dns_connection_factory>(u.host, u.port, u.scheme == "https", srclog);
            } else {
                connections = std::make_unique<remote_connection_factory>(u.host, u.port, u.scheme == "https", srclog);
            }
            c = std::make_unique<http::client>(std::move(connections), max_connections);
        }
        return *c;
    }

    future<> request(const url& u, std::string range, handler h) {
        auto req = http::request::make("GET", u.authority(), u.path + u.query);
        req._headers["Accept-Encoding"] = "identity";
        req._headers["User-Agent"] = "ScyllaDB";
        if (!range.empty()) {
            req._headers["Range"] = range;
        }
        abort_source stop;
        bool stalled = false;
        timer<lowres_clock> stall([&] {
            stalled = true;
            stop.request_abort();
        });
        auto on_abort = [&stop] () noexcept { stop.request_abort(); };
        _as.check();
        auto subscription = _as.subscribe(on_abort);
        stall.arm(stall_timeout);
        auto result = co_await coroutine::as_future(client_of(u).make_request(std::move(req), [&] (const http::reply& rep, input_stream<char>&& body) -> future<> {
            auto in = std::move(body);
            stall.rearm(lowres_clock::now() + stall_timeout);
            co_await h(rep, in, stall);
        }, std::nullopt, &stop));
        stall.cancel();
        if (result.failed()) {
            auto ex = result.get_exception();
            _as.check();
            if (stalled) {
                throw http_stall_error();
            }
            std::rethrow_exception(std::move(ex));
        }
    }

    static sstring tag_of(const http::reply& rep) {
        const auto etag = rep.get_header("ETag");
        return etag.empty() ? rep.get_header("Last-Modified") : etag;
    }

    // Follows redirects, and finds out what the server supports.
    future<> locate() {
        auto at = parse_url(_name);
        source_version version;
        bool ranges = false;
        for (unsigned redirects = 0;; ++redirects) {
            if (access_to(_db.get_config().import_url_prefixes(), at) == access::denied) {
                throw std::invalid_argument(redirects
                    ? fmt::format("{} redirects to {}, which import_url_prefixes doesn't allow", printable_name(_name), at.origin())
                    : fmt::format("import_url_prefixes in scylla.yaml doesn't allow {}", printable_name(_name)));
            }
            std::string next;
            co_await request(at, "bytes=0-0", [&] (const http::reply& rep, input_stream<char>&, timer<lowres_clock>&) {
                version = {0, tag_of(rep)};
                if (rep._status == status_type::partial_content) {
                    const auto range = utils::http::parse_content_range(rep.get_header("Content-Range"));
                    if (!range || range->first) {
                        throw source_error(_name, "the server sent a wrong Content-Range");
                    }
                    check_encoding(rep);
                    ranges = true;
                    version.size = range->total;
                } else if (rep._status == status_type::ok) {
                    check_whole_file(rep);
                    version.size = rep.content_length;
                } else if (http::reply::classify_status(rep._status) == http::reply::status_class::redirection && !rep.get_header("Location").empty()) {
                    next = rep.get_header("Location");
                } else if (int(rep._status) == 416) {
                    throw source_error(_name, "the file is empty");
                } else {
                    throw http_status_error(rep._status);
                }
                return make_ready_future<>();
            });
            if (next.empty()) {
                break;
            }
            if (redirects == max_redirects) {
                throw source_error(_name, "too many redirects");
            }
            at = resolve(at, next);
        }
        if (_located && (version != _version || ranges != _ranges)) {
            throw changed();
        }
        _version = std::move(version);
        _ranges = ranges;
        _location = std::move(at);
        ++_located;
    }

    static url resolve(const url& base, std::string_view to) {
        if (is_url(to)) {
            auto u = parse_url(to.substr(0, to.find('#')));
            if (!u.is_http()) {
                throw std::invalid_argument("the server redirects to something other than HTTP");
            }
            return u;
        }
        std::string full;
        if (to.starts_with("//")) {
            full = fmt::format("{}:{}", base.scheme, to);
        } else if (to.starts_with('/')) {
            full = base.origin() + std::string(to);
        } else {
            full = fmt::format("{}{}{}", base.origin(), base.path.substr(0, base.path.rfind('/') + 1), to);
        }
        return parse_url(std::string_view(full).substr(0, full.find('#')));
    }

    future<> relocate(unsigned seen) {
        const auto units = co_await get_units(_locating, 1, _as);
        if (_located == seen) {
            co_await open();
        }
    }

    source_error changed() const { return source_error(_name, "it was changed during the load"); }

    void check_encoding(const http::reply& rep) const {
        const auto encoding = rep.get_header("Content-Encoding");
        if (!encoding.empty() && encoding != "identity") {
            throw source_error(_name, fmt::format("the server compresses it with {}", encoding));
        }
    }

    // Without the size of the body, there is no telling whether all of it arrived.
    void check_whole_file(const http::reply& rep) const {
        if (rep._status != status_type::ok) {
            throw http_status_error(rep._status);
        }
        check_encoding(rep);
        if (rep.get_header("Content-Length").empty() && rep.get_header("Transfer-Encoding").empty()) {
            throw source_error(_name, "the server doesn't tell its size");
        }
        if (_located && tag_of(rep) != _version.tag) {
            throw changed();
        }
    }

    // Adds to `done` what arrived, also if it fails.
    future<> read_range(char* to, uint64_t pos, size_t len, size_t& done) {
        const uint64_t first = pos + done;
        const uint64_t last = pos + len - 1;
        co_await request(_location, fmt::format("bytes={}-{}", first, last), [&] (const http::reply& rep, input_stream<char>& in, timer<lowres_clock>& stall) -> future<> {
            if (rep._status != status_type::partial_content) {
                if (rep._status == status_type::ok) {
                    throw source_error(_name, "the server ignored the range of a request");
                }
                if (int(rep._status) == 416) {
                    throw changed();
                }
                throw http_status_error(rep._status);
            }
            const auto range = utils::http::parse_content_range(rep.get_header("Content-Range"));
            if (!range || range->first != first) {
                throw source_error(_name, "the server sent a wrong Content-Range");
            }
            if (range->total != _version.size || tag_of(rep) != _version.tag) {
                throw changed();
            }
            while (done < len) {
                const auto buf = co_await in.read_up_to(len - done);
                if (buf.empty()) {
                    throw std::system_error(std::make_error_code(std::errc::connection_reset));
                }
                stall.rearm(lowres_clock::now() + stall_timeout);
                std::memcpy(to + done, buf.get(), buf.size());
                done += buf.size();
            }
        });
    }

    static future<> copy_body(input_stream<char>& in, file& f, timer<lowres_clock>& stall) {
        // The stream would close the file, which is needed later.
        static constexpr size_t step = 1 << 20;
        auto buf = temporary_buffer<char>::aligned(alignment, step);
        uint64_t written = 0;
        size_t used = 0;
        auto flush = [&] () -> future<> {
            const size_t n = align_up(used, alignment);
            std::memset(buf.get_write() + used, 0, n - used);
            for (size_t at = 0; at < n;) {
                at += co_await f.dma_write(written + at, buf.get() + at, n - at);
            }
            written += used;
            used = 0;
        };
        while (true) {
            const auto part = co_await in.read_up_to(step - used);
            if (part.empty()) {
                break;
            }
            std::memcpy(buf.get_write() + used, part.get(), part.size());
            used += part.size();
            if (used == step) {
                co_await flush();
            }
            stall.rearm(lowres_clock::now() + stall_timeout);
        }
        co_await flush();
        co_await f.truncate(written);
    }
};

}

static future<std::unique_ptr<source>> open_http(replica::database& db, sstring name, bool patient, abort_source& as) {
    auto s = std::make_unique<http_source>(db, std::move(name), patient, as);
    auto opened = co_await coroutine::as_future(s->open());
    if (opened.failed()) {
        co_await s->close();
        std::rethrow_exception(opened.get_exception());
    }
    co_return s;
}

bool has_wildcards(std::string_view name) {
    return without_query(name).find_first_of("*?[\\") != std::string_view::npos;
}

bool matches(std::string_view pattern, std::string_view name) {
    return ::fnmatch(std::string(pattern).c_str(), std::string(name).c_str(), FNM_PATHNAME | FNM_PERIOD) == 0;
}

future<std::vector<sstring>> list_objects(replica::database& db, std::string_view pattern, sstring endpoint, size_t limit, abort_source& as) {
    const auto u = parse_url(pattern);
    if (u.is_http()) {
        throw std::invalid_argument(fmt::format("{} has wildcards, but an HTTP server can't list its files. Name each file instead", printable_name(pattern)));
    }
    if (has_wildcards(u.host)) {
        throw std::invalid_argument(fmt::format("{}: the name of a bucket can't have wildcards", pattern));
    }
    const std::string key(std::string_view(u.path).substr(1));
    // Lists more than needed rather than send characters that a client may not encode,
    // like the GCS one, which puts the prefix into the URL as it is.
    auto prefix = key.substr(0, key.find_first_of("*?[\\"));
    prefix = prefix.substr(0, std::ranges::find_if(prefix, [] (char c) {
        return !std::isalnum(static_cast<unsigned char>(c)) && !std::strchr("-._~/", c);
    }) - prefix.begin());
    auto client = object_client(db, u, std::move(endpoint));
    std::vector<sstring> found;
    auto lister = client->make_object_lister(u.host, prefix, [] (const std::filesystem::path&, const directory_entry&) { return true; });
    std::exception_ptr ex;
    try {
        while (auto entry = co_await lister.get()) {
            as.check();
            const auto name = prefix + entry->name;
            if (!matches(key, name)) {
                continue;
            }
            if (found.size() == limit) {
                throw std::invalid_argument(fmt::format("{} names more than {} objects", pattern, limit));
            }
            found.push_back(seastar::format("{}://{}/{}", u.scheme, u.host, name));
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await lister.close();
    if (ex) {
        try {
            std::rethrow_exception(ex);
        } catch (const std::invalid_argument&) {
            throw;
        } catch (...) {
            as.check();
            throw source_error(sstring(pattern), fmt::format("can't list the objects: {}", std::current_exception()));
        }
    }
    co_return found;
}

future<std::unique_ptr<source>> open_source(replica::database& db, const ingest_options& opts, bool patient, abort_source& as) {
    if (!is_url(opts.path)) {
        return open_local_file(opts.path);
    }
    if (is_http_url(opts.path)) {
        return open_http(db, opts.path, patient, as);
    }
    return open_object(db, opts.path, opts.endpoint, as);
}

} // namespace ingest
