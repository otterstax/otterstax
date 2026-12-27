// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "connection_config_reader.hpp"

#include "utility/parse_port.hpp"
#include "utility/tracy_profiler.hpp"
#include "yaml_scalar.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <memory_resource>
#include <string>
#include <unordered_map>
#include <utility>

namespace config {
    namespace {
        // An invalid entry is reported as an invalid_parameter whose message names the
        // section and the entry, so the operator can find it in the file.
        core::error_t invalid_connection(const char* kind,
                                         const std::string& entry,
                                         const std::string& what,
                                         std::pmr::memory_resource* resource) {
            return core::error_t(
                core::error_code_t::invalid_parameter,
                std::pmr::string{(std::string("invalid ") + kind + " connection (" + entry + "): " + what).c_str(),
                                 resource});
        }

        // Reads the scalar fields of one connection entry. A missing key yields the
        // fallback; a key whose value is not a scalar is recorded as the entry's error
        // and every later read yields an empty string, so the first bad field is the
        // one reported. An entry that is a scalar is that error before any key is read
        // (yaml-cpp throws on a subscript of a scalar); a key outside `known` is that
        // error before any field is read (`unknown key "pool_sise" in connections.mysql[0]`).
        class entry_reader_t {
        public:
            entry_reader_t(const YAML::Node& node,
                           const char* kind,
                           std::size_t index,
                           std::initializer_list<std::string_view> known,
                           std::pmr::memory_resource* resource)
                : node_(node)
                , kind_(kind)
                , index_(index)
                , resource_(resource) {
                if (node_.IsScalar()) {
                    error_ = invalid_connection(kind_,
                                                "entry #" + std::to_string(index_ + 1),
                                                "expected a mapping of keys",
                                                resource_);
                } else if (node_.IsMap()) {
                    error_ =
                        require_known_keys(node_,
                                           "connections." + std::string{kind_} + "[" + std::to_string(index_) + "]",
                                           known,
                                           resource_);
                }
            }

            std::string str(const char* key, const std::string& fallback = "") {
                if (error_.contains_error() || !node_[key]) {
                    return fallback;
                }
                auto value = yaml_scalar<std::string>(node_[key], key, resource_);
                if (value.has_error()) {
                    error_ = invalid_connection(kind_,
                                                "entry #" + std::to_string(index_ + 1),
                                                std::string{value.error().what.data(), value.error().what.size()},
                                                resource_);
                    return "";
                }
                return std::move(value.value());
            }

            // An optional integer field: a missing key yields the fallback, a value that
            // is not an integer is the entry's error (reported like a non-scalar field).
            std::int32_t integer(const char* key, std::int32_t fallback) {
                if (error_.contains_error() || !node_[key]) {
                    return fallback;
                }
                auto value = yaml_scalar<std::int32_t>(node_[key], key, resource_);
                if (value.has_error()) {
                    error_ = invalid_connection(kind_,
                                                "entry #" + std::to_string(index_ + 1),
                                                std::string{value.error().what.data(), value.error().what.size()},
                                                resource_);
                    return fallback;
                }
                return value.value();
            }

            core::error_t take_error() { return std::move(error_); }

        private:
            const YAML::Node& node_;
            const char* kind_;
            std::size_t index_;
            std::pmr::memory_resource* resource_;
            core::error_t error_{core::error_t::no_error()};
        };

        // The keys of a legacy connection entry, per section (ClickHouse's are MySQL's).
        // Pool/driver knobs beyond `pool_size` live only in the new `backends:` format.
        const std::initializer_list<std::string_view> mysql_keys{
            "alias", "host", "port", "username", "password", "database", "table", "pool_size"};
        const std::initializer_list<std::string_view> postgresql_keys{
            "alias", "host", "port", "username", "password", "database", "schema", "table", "pool_size"};
        const std::initializer_list<std::string_view> s3_keys{
            "alias", "access_key", "secret_key", "region", "session_token", "endpoint"};
        const std::initializer_list<std::string_view> backend_keys{
            "name", "host", "port", "username", "password", "database", "pool"};
        const std::initializer_list<std::string_view> pool_keys{"max_size",
                                                                "min_size",
                                                                "idle_timeout_ms",
                                                                "check_after_idle_ms",
                                                                "checkout_timeout_ms",
                                                                "connect_timeout_ms",
                                                                "statement_timeout_ms",
                                                                "connect_backoff_ms",
                                                                "fetch_mode",
                                                                "window_size"};
        const std::initializer_list<std::string_view> alias_keys{"alias", "backend", "schema", "table"};

        // Returns an error naming the first empty required field, or nullopt. `fields`
        // pairs each required field name with its value.
        std::optional<std::string>
        first_missing(std::initializer_list<std::pair<const char*, const std::string*>> fields) {
            for (const auto& [name, value] : fields) {
                if (value->empty()) {
                    return std::string("missing required field '") + name + "'";
                }
            }
            return std::nullopt;
        }

        // The folding the federation looks a connection up by (otterstax::federation::
        // fold_identifier, otterbrix/federation/metadata.cpp: ASCII lower case): two
        // aliases equal under it name one connection. Spelled here because config links
        // nothing of the federation.
        std::string fold_alias(const std::string& alias) {
            std::string out{alias};
            std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
                return static_cast<char>(std::tolower(c));
            });
            return out;
        }

        // The names of the engine databases OtterStax keeps for itself (any case): no
        // connection may take one (reserved_connection_aliases).
        std::optional<std::string> reserved_alias_error(const std::string& alias) {
            for (const auto& [name, what] : reserved_connection_aliases) {
                if (fold_alias(alias) == fold_alias(std::string{name})) {
                    return "alias '" + alias + "' is reserved: '" + std::string{name} + "' is " + std::string{what};
                }
            }
            return std::nullopt;
        }

        // An empty port means "driver default"; anything else must satisfy the same
        // rule the connectors apply when they open the backend (decimal, 1..65535), so
        // a bad port is rejected here at startup instead of at the first open.
        std::optional<std::string> port_error(const std::string& port) {
            if (port.empty()) {
                return std::nullopt;
            }
            auto parsed = otterstax::parse_port(port, std::pmr::new_delete_resource());
            if (parsed.has_error()) {
                return std::string{parsed.error().what.data(), parsed.error().what.size()};
            }
            return std::nullopt;
        }

        // A backend alias is written unquoted in SQL (the first part of every federated
        // name), so it is an unquoted identifier: [a-z_][a-z0-9_]*.
        bool is_unquoted_identifier(const std::string& alias) {
            const auto lower_or_underscore = [](char c) { return (c >= 'a' && c <= 'z') || c == '_'; };
            const auto digit = [](char c) { return c >= '0' && c <= '9'; };
            return !alias.empty() && lower_or_underscore(alias.front()) &&
                   std::all_of(alias.begin(), alias.end(), [&](char c) { return lower_or_underscore(c) || digit(c); });
        }

        // Required fields first, then the alias (not reserved, an unquoted identifier),
        // then the port: the first failing check names the error, so an incomplete entry
        // is reported as such even if its port is bad.
        std::optional<std::string>
        backend_validation_error(std::initializer_list<std::pair<const char*, const std::string*>> required,
                                 const std::string& alias,
                                 const std::string& port) {
            if (auto missing = first_missing(required)) {
                return missing;
            }
            if (auto reserved = reserved_alias_error(alias)) {
                return reserved;
            }
            if (!is_unquoted_identifier(alias)) {
                return "alias '" + alias +
                       "': an alias is written unquoted in SQL: lower-case letters, digits and '_', "
                       "not starting with a digit";
            }
            return port_error(port);
        }

        // Legacy pool_size validation.
        template<typename Desc>
        std::optional<std::string> legacy_pool_size_error(const Desc& c) {
            if (c.pool_size < 1) {
                return "pool_size must be an integer >= 1 (got " + std::to_string(c.pool_size) + ")";
            }
            return std::nullopt;
        }

        std::string normalized_port(backend_type_t kind, const std::string& port) {
            if (port.empty()) {
                return std::to_string(default_port(kind));
            }
            auto parsed = otterstax::parse_port(port, std::pmr::new_delete_resource());
            if (parsed.has_error()) {
                return port;
            }
            return std::to_string(parsed.value());
        }

        core::error_t invalid_entry(const std::string& where,
                                    const std::string& what,
                                    std::pmr::memory_resource* resource) {
            return core::error_t(core::error_code_t::invalid_parameter,
                                 std::pmr::string{(where + ": " + what).c_str(), resource});
        }

        core::result_wrapper_t<FetchMode> parse_fetch_mode(const YAML::Node& node,
                                                           const std::string& where,
                                                           std::pmr::memory_resource* resource) {
            auto value = yaml_scalar<std::string>(node, where, resource);
            if (value.has_error()) {
                return value.error();
            }
            if (value.value() == "buffer") {
                return FetchMode::Buffer;
            }
            if (value.value() == "stream") {
                return FetchMode::Stream;
            }
            return invalid_entry(where, "must be \"buffer\" or \"stream\" (got \"" + value.value() + "\")", resource);
        }

        core::result_wrapper_t<BackendPoolConfig> parse_pool_block(const YAML::Node& pool_node,
                                                                   const std::string& where,
                                                                   std::pmr::memory_resource* resource) {
            BackendPoolConfig pool;
            if (!pool_node || pool_node.IsNull()) {
                return pool;
            }
            if (!pool_node.IsMap()) {
                return invalid_entry(where, "expected a mapping of pool settings", resource);
            }
            if (auto unknown = require_known_keys(pool_node, where, pool_keys, resource); unknown.contains_error()) {
                return unknown;
            }
            auto read_int = [&](const char* key, std::int32_t fallback) -> core::result_wrapper_t<std::int32_t> {
                if (!pool_node[key]) {
                    return fallback;
                }
                auto v = yaml_scalar<std::int32_t>(pool_node[key], where + "." + key, resource);
                if (v.has_error()) {
                    return v.error();
                }
                return v.value();
            };
            auto max_size = read_int("max_size", default_pool_size);
            if (max_size.has_error()) return max_size.error();
            pool.max_size = max_size.value();

            auto min_size = read_int("min_size", -1);
            if (min_size.has_error()) return min_size.error();
            pool.min_size = min_size.value();

            auto idle_ms = read_int("idle_timeout_ms", default_idle_timeout_ms);
            if (idle_ms.has_error()) return idle_ms.error();
            pool.idle_timeout_ms = idle_ms.value();

            auto check_ms = read_int("check_after_idle_ms", default_check_after_idle_ms);
            if (check_ms.has_error()) return check_ms.error();
            pool.check_after_idle_ms = check_ms.value();

            auto checkout_ms = read_int("checkout_timeout_ms", default_checkout_timeout_ms);
            if (checkout_ms.has_error()) return checkout_ms.error();
            pool.checkout_timeout_ms = checkout_ms.value();

            auto connect_ms = read_int("connect_timeout_ms", default_connect_timeout_ms);
            if (connect_ms.has_error()) return connect_ms.error();
            pool.connect_timeout_ms = connect_ms.value();

            auto stmt_ms = read_int("statement_timeout_ms", default_statement_timeout_ms);
            if (stmt_ms.has_error()) return stmt_ms.error();
            pool.statement_timeout_ms = stmt_ms.value();

            auto backoff_ms = read_int("connect_backoff_ms", default_connect_backoff_ms);
            if (backoff_ms.has_error()) return backoff_ms.error();
            pool.connect_backoff_ms = backoff_ms.value();

            if (pool_node["fetch_mode"]) {
                auto mode = parse_fetch_mode(pool_node["fetch_mode"], where + ".fetch_mode", resource);
                if (mode.has_error()) return mode.error();
                pool.fetch_mode = mode.value();
            }

            auto window_size = read_int("window_size", default_window_size);
            if (window_size.has_error()) return window_size.error();
            pool.window_size = window_size.value();

            return pool;
        }

        core::error_t validate_backends_and_aliases(const ConnectionsConfig& cfg,
                                                    std::pmr::memory_resource* resource) {
            std::unordered_map<std::string, backend_type_t> backend_kinds;
            for (std::size_t i = 0; i < cfg.backends.size(); ++i) {
                const auto& b = cfg.backends[i];
                const std::string where =
                    "invalid " + std::string{backend_type_name(b.kind)} + " backend (name='" + b.name + "')";
                if (auto err = validation_error(b)) {
                    return invalid_entry(where, *err, resource);
                }
                if (!backend_kinds.emplace(b.name, b.kind).second) {
                    return invalid_entry(where,
                                         "backend name '" + b.name + "' is already taken by another backend",
                                         resource);
                }
            }

            std::unordered_map<std::string, std::string> seen_aliases;
            for (std::size_t i = 0; i < cfg.aliases.size(); ++i) {
                const auto& a = cfg.aliases[i];
                const std::string where = "invalid alias (alias='" + a.alias + "')";
                if (auto missing = first_missing({{"alias", &a.alias}, {"backend", &a.backend}})) {
                    return invalid_entry(where, *missing, resource);
                }
                if (auto reserved = reserved_alias_error(a.alias)) {
                    return invalid_entry(where, *reserved, resource);
                }
                if (!is_unquoted_identifier(a.alias)) {
                    return invalid_entry(where,
                                         "alias '" + a.alias +
                                             "': an alias is written unquoted in SQL: lower-case letters, digits "
                                             "and '_', not starting with a digit",
                                         resource);
                }
                auto bk = backend_kinds.find(a.backend);
                if (bk == backend_kinds.end()) {
                    return invalid_entry(where, "unknown backend '" + a.backend + "'", resource);
                }
                if (!a.schema.empty() && bk->second != backend_type_t::PostgreSQL) {
                    return invalid_entry(where,
                                         "'schema' is only supported for postgresql backends (backend '" + a.backend +
                                             "' is " + backend_type_name(bk->second) + ")",
                                         resource);
                }
                auto [it, inserted] = seen_aliases.emplace(fold_alias(a.alias), a.alias);
                if (!inserted) {
                    return invalid_entry(where,
                                         "alias is already taken by alias='" + it->second + "'",
                                         resource);
                }
            }

            std::unordered_map<std::string, std::size_t> seen_s3;
            for (std::size_t i = 0; i < cfg.s3.size(); ++i) {
                if (auto err = validation_error(cfg.s3[i])) {
                    return invalid_connection("s3", "alias='" + cfg.s3[i].alias + "'", *err, resource);
                }
                if (!seen_s3.emplace(cfg.s3[i].alias, i).second) {
                    return invalid_connection("s3",
                                              "alias='" + cfg.s3[i].alias + "'",
                                              "alias is already taken by another s3 entry",
                                              resource);
                }
            }
            return core::error_t::no_error();
        }

        // Fail fast: an incomplete connection must abort startup, not be silently
        // skipped — a half-configured backend is a config bug the operator has to fix.
        template<typename Desc>
        core::error_t validate(const Desc& d, const char* kind, std::pmr::memory_resource* resource) {
            if (auto err = validation_error(d)) {
                return invalid_connection(kind, "alias='" + d.alias + "'", *err, resource);
            }
            return core::error_t::no_error();
        }

        template<typename Desc>
        core::error_t
        validate_all(const std::vector<Desc>& descs, const char* kind, std::pmr::memory_resource* resource) {
            for (const auto& c : descs) {
                if (auto err = validate(c, kind, resource); err.contains_error()) {
                    return err;
                }
            }
            return core::error_t::no_error();
        }

        // A backend alias is the connection every four-part name starts with, so
        // the mysql / postgresql / clickhouse aliases share one namespace (each an
        // unquoted identifier, so lower case: the federation's folding is the identity
        // on them, and the map keys them folded all the same): a second entry
        // under an alias already taken would leave one of the two backends unreachable
        // (and its remote tables registered under the other's name). s3 aliases are
        // another namespace — the `s3_alias` option of CREATE EXTERNAL TABLE / COPY ...
        // TO, looked up exactly (conn::s3::ConnectorManager), where a second entry would
        // silently replace the first.
        core::error_t duplicate_alias_error(const ConnectionsConfig& config, std::pmr::memory_resource* resource) {
            std::unordered_map<std::string, std::string> backends; // folded alias -> "section alias='...'"
            auto take = [&](const char* kind, const std::string& alias) -> core::error_t {
                auto [it, inserted] = backends.emplace(fold_alias(alias), std::string{kind} + " alias='" + alias + "'");
                if (inserted) {
                    return core::error_t::no_error();
                }
                return invalid_connection(kind,
                                          "alias='" + alias + "'",
                                          "alias is already taken by the " + it->second +
                                              " entry (backend aliases share one namespace across mysql, postgresql "
                                              "and clickhouse)",
                                          resource);
            };
            for (const auto& c : config.mysql) {
                if (auto err = take("mysql", c.alias); err.contains_error()) {
                    return err;
                }
            }
            for (const auto& c : config.postgresql) {
                if (auto err = take("postgresql", c.alias); err.contains_error()) {
                    return err;
                }
            }
            for (const auto& c : config.clickhouse) {
                if (auto err = take("clickhouse", c.alias); err.contains_error()) {
                    return err;
                }
            }
            std::unordered_map<std::string, std::size_t> s3;
            for (std::size_t i = 0; i < config.s3.size(); ++i) {
                if (!s3.emplace(config.s3[i].alias, i).second) {
                    return invalid_connection("s3",
                                              "alias='" + config.s3[i].alias + "'",
                                              "alias is already taken by another s3 entry",
                                              resource);
                }
            }
            return core::error_t::no_error();
        }
    } // namespace

    core::result_wrapper_t<ConnectionsConfig> parse_connections(const YAML::Node& connections_node,
                                                                std::pmr::memory_resource* resource) {
        OTX_ZONE_N("config::parse_connections");
        ConnectionsConfig result;

        if (!connections_node || !connections_node.IsMap()) {
            return result;
        }
        if (auto unknown = require_known_keys(connections_node,
                                              "connections",
                                              {"mysql", "postgresql", "clickhouse", "s3"},
                                              resource);
            unknown.contains_error()) {
            return unknown;
        }

        if (connections_node["mysql"] && connections_node["mysql"].IsSequence()) {
            std::size_t index = 0;
            for (const auto& node : connections_node["mysql"]) {
                entry_reader_t entry{node, "mysql", index++, mysql_keys, resource};
                MysqlConnectionDesc desc{
                    .alias = entry.str("alias"),
                    .host = entry.str("host"),
                    .port = entry.str("port"),
                    .username = entry.str("username"),
                    .password = entry.str("password"),
                    .database = entry.str("database"),
                    .table = entry.str("table"),
                    .pool_size = entry.integer("pool_size", default_pool_size),
                };
                if (auto err = entry.take_error(); err.contains_error()) {
                    return err;
                }
                result.mysql.push_back(std::move(desc));
            }
        }

        if (connections_node["postgresql"] && connections_node["postgresql"].IsSequence()) {
            std::size_t index = 0;
            for (const auto& node : connections_node["postgresql"]) {
                entry_reader_t entry{node, "postgresql", index++, postgresql_keys, resource};
                PgConnectionDesc desc{
                    .alias = entry.str("alias"),
                    .host = entry.str("host"),
                    .port = entry.str("port"),
                    .username = entry.str("username"),
                    .password = entry.str("password"),
                    .database = entry.str("database"),
                    .schema = entry.str("schema"),
                    .table = entry.str("table"),
                    .pool_size = entry.integer("pool_size", default_pool_size),
                };
                if (auto err = entry.take_error(); err.contains_error()) {
                    return err;
                }
                result.postgresql.push_back(std::move(desc));
            }
        }

        if (connections_node["clickhouse"] && connections_node["clickhouse"].IsSequence()) {
            std::size_t index = 0;
            for (const auto& node : connections_node["clickhouse"]) {
                entry_reader_t entry{node, "clickhouse", index++, mysql_keys, resource};
                ChConnectionDesc desc{
                    .alias = entry.str("alias"),
                    .host = entry.str("host"),
                    .port = entry.str("port"),
                    .username = entry.str("username"),
                    .password = entry.str("password"),
                    .database = entry.str("database"),
                    .table = entry.str("table"),
                    .pool_size = entry.integer("pool_size", default_pool_size),
                };
                if (auto err = entry.take_error(); err.contains_error()) {
                    return err;
                }
                result.clickhouse.push_back(std::move(desc));
            }
        }

        if (connections_node["s3"] && connections_node["s3"].IsSequence()) {
            std::size_t index = 0;
            for (const auto& node : connections_node["s3"]) {
                entry_reader_t entry{node, "s3", index++, s3_keys, resource};
                S3CredentialDesc desc{
                    .alias = entry.str("alias"),
                    .access_key = entry.str("access_key"),
                    .secret_key = entry.str("secret_key"),
                    .region = entry.str("region"),
                    .session_token = entry.str("session_token"),
                    .endpoint = entry.str("endpoint"),
                };
                if (auto err = entry.take_error(); err.contains_error()) {
                    return err;
                }
                result.s3.push_back(std::move(desc));
            }
        }

        // Validate every parsed entry up front: the first incomplete connection is
        // the result, so the caller (load_config → main) aborts startup
        // rather than coming up with a broken backend.
        if (auto err = validate_all(result.mysql, "mysql", resource); err.contains_error()) {
            return err;
        }
        if (auto err = validate_all(result.postgresql, "postgresql", resource); err.contains_error()) {
            return err;
        }
        if (auto err = validate_all(result.clickhouse, "clickhouse", resource); err.contains_error()) {
            return err;
        }
        if (auto err = validate_all(result.s3, "s3", resource); err.contains_error()) {
            return err;
        }
        if (auto err = duplicate_alias_error(result, resource); err.contains_error()) {
            return err;
        }

        return resolve_connections_config(result, resource);
    }

    core::result_wrapper_t<ConnectionsConfig> parse_backends_and_aliases(const YAML::Node& backends_node,
                                                                         const YAML::Node& aliases_node,
                                                                         std::pmr::memory_resource* resource) {
        ConnectionsConfig result;

        if (backends_node && !backends_node.IsNull()) {
            if (!backends_node.IsMap()) {
                return invalid_entry("backends", "expected a mapping of backend sections", resource);
            }
            if (auto unknown = require_known_keys(backends_node,
                                                  "backends",
                                                  {"mysql", "postgresql", "clickhouse", "s3"},
                                                  resource);
                unknown.contains_error()) {
                return unknown;
            }

            auto parse_sql_section = [&](const char* section, backend_type_t kind) -> core::error_t {
                const auto seq = backends_node[section];
                if (!seq || seq.IsNull()) {
                    return core::error_t::no_error();
                }
                if (!seq.IsSequence()) {
                    return invalid_entry(std::string{"backends."} + section, "expected a sequence of backends", resource);
                }
                std::size_t index = 0;
                for (const auto& node : seq) {
                    const std::string where =
                        "backends." + std::string{section} + "[" + std::to_string(index) + "]";
                    if (!node.IsMap()) {
                        return invalid_entry(where, "expected a mapping of keys", resource);
                    }
                    if (auto unknown = require_known_keys(node, where, backend_keys, resource);
                        unknown.contains_error()) {
                        return unknown;
                    }
                    auto read_str = [&](const char* key) -> core::result_wrapper_t<std::string> {
                        if (!node[key]) {
                            return std::string{};
                        }
                        auto v = yaml_scalar<std::string>(node[key], where + "." + key, resource);
                        if (v.has_error()) {
                            return v.error();
                        }
                        return std::move(v.value());
                    };
                    BackendDesc desc;
                    desc.kind = kind;
                    auto name = read_str("name");
                    if (name.has_error()) return name.error();
                    desc.name = std::move(name.value());
                    auto host = read_str("host");
                    if (host.has_error()) return host.error();
                    desc.host = std::move(host.value());
                    auto port = read_str("port");
                    if (port.has_error()) return port.error();
                    desc.port = std::move(port.value());
                    auto username = read_str("username");
                    if (username.has_error()) return username.error();
                    desc.username = std::move(username.value());
                    auto password = read_str("password");
                    if (password.has_error()) return password.error();
                    desc.password = std::move(password.value());
                    auto database = read_str("database");
                    if (database.has_error()) return database.error();
                    desc.database = std::move(database.value());

                    auto pool = parse_pool_block(node["pool"], where + ".pool", resource);
                    if (pool.has_error()) return pool.error();
                    desc.pool = pool.value();

                    result.backends.push_back(std::move(desc));
                    ++index;
                }
                return core::error_t::no_error();
            };

            if (auto err = parse_sql_section("mysql", backend_type_t::MySQL); err.contains_error()) return err;
            if (auto err = parse_sql_section("postgresql", backend_type_t::PostgreSQL); err.contains_error()) return err;
            if (auto err = parse_sql_section("clickhouse", backend_type_t::ClickHouse); err.contains_error()) return err;

            if (backends_node["s3"] && !backends_node["s3"].IsNull()) {
                if (!backends_node["s3"].IsSequence()) {
                    return invalid_entry("backends.s3", "expected a sequence of s3 credentials", resource);
                }
                std::size_t index = 0;
                for (const auto& node : backends_node["s3"]) {
                    entry_reader_t entry{node, "s3", index++, s3_keys, resource};
                    S3CredentialDesc desc{
                        .alias = entry.str("alias"),
                        .access_key = entry.str("access_key"),
                        .secret_key = entry.str("secret_key"),
                        .region = entry.str("region"),
                        .session_token = entry.str("session_token"),
                        .endpoint = entry.str("endpoint"),
                    };
                    if (auto err = entry.take_error(); err.contains_error()) {
                        return err;
                    }
                    result.s3.push_back(std::move(desc));
                }
            }
        }

        if (aliases_node && !aliases_node.IsNull()) {
            if (!aliases_node.IsSequence()) {
                return invalid_entry("aliases", "expected a sequence of alias mappings", resource);
            }
            std::size_t index = 0;
            for (const auto& node : aliases_node) {
                const std::string where = "aliases[" + std::to_string(index) + "]";
                if (!node.IsMap()) {
                    return invalid_entry(where, "expected a mapping of keys", resource);
                }
                if (auto unknown = require_known_keys(node, where, alias_keys, resource); unknown.contains_error()) {
                    return unknown;
                }
                auto read_str = [&](const char* key) -> core::result_wrapper_t<std::string> {
                    if (!node[key]) {
                        return std::string{};
                    }
                    auto v = yaml_scalar<std::string>(node[key], where + "." + key, resource);
                    if (v.has_error()) {
                        return v.error();
                    }
                    return std::move(v.value());
                };
                AliasDesc desc;
                auto alias = read_str("alias");
                if (alias.has_error()) return alias.error();
                desc.alias = std::move(alias.value());
                auto backend = read_str("backend");
                if (backend.has_error()) return backend.error();
                desc.backend = std::move(backend.value());
                auto schema = read_str("schema");
                if (schema.has_error()) return schema.error();
                desc.schema = std::move(schema.value());
                auto table = read_str("table");
                if (table.has_error()) return table.error();
                desc.table = std::move(table.value());

                result.aliases.push_back(std::move(desc));
                ++index;
            }
        }

        if (auto err = validate_backends_and_aliases(result, resource); err.contains_error()) {
            return err;
        }
        return result;
    }

    core::result_wrapper_t<ConnectionsConfig> resolve_connections_config(const ConnectionsConfig& input,
                                                                         std::pmr::memory_resource* resource) {
        ConnectionsConfig out = input;
        if (!out.backends.empty() || !out.aliases.empty()) {
            if (auto err = validate_backends_and_aliases(out, resource); err.contains_error()) {
                return err;
            }
            return out;
        }

        // Translate legacy `mysql`/`postgresql`/`clickhouse` entries into `backends` + `aliases`
        // with default BackendPoolConfig, preserving OTTERSTAX-224 sharing by
        // (kind, host, normalized_port, username, database) and password equality check.
        struct legacy_group_t {
            std::size_t backend_index{0};
            std::string first_alias;
        };
        std::unordered_map<std::string, legacy_group_t> groups;

        auto add_legacy = [&](backend_type_t kind, const auto& entries) -> core::error_t {
            for (const auto& c : entries) {
                if (auto err = port_error(c.port)) {
                    return invalid_connection(backend_type_name(kind), "alias='" + c.alias + "'", *err, resource);
                }
                if (c.pool_size < 1) {
                    return invalid_connection(backend_type_name(kind),
                                              "alias='" + c.alias + "'",
                                              "pool_size must be at least 1 (got " + std::to_string(c.pool_size) + ")",
                                              resource);
                }
                const std::string port = normalized_port(kind, c.port);
                const std::string key = std::string{backend_type_name(kind)} + '\0' + c.host + '\0' + port + '\0' +
                                        c.username + '\0' + c.database;
                auto [it, inserted] = groups.emplace(key, legacy_group_t{});
                if (inserted) {
                    BackendDesc backend;
                    backend.name = c.alias;
                    backend.kind = kind;
                    backend.host = c.host;
                    backend.port = c.port;
                    backend.username = c.username;
                    backend.password = c.password;
                    backend.database = c.database;
                    backend.pool = BackendPoolConfig{};
                    backend.pool.max_size = c.pool_size;
                    backend.pool.min_size = -1; // eager pool_size for legacy compatibility
                    it->second.backend_index = out.backends.size();
                    it->second.first_alias = c.alias;
                    out.backends.push_back(std::move(backend));
                } else {
                    auto& existing = out.backends[it->second.backend_index];
                    if (existing.password != c.password) {
                        const std::string what = "Invalid connection '" + c.alias +
                                                 "': it targets the same backend as connection '" +
                                                 it->second.first_alias + "' but with a different password";
                        return core::error_t(core::error_code_t::invalid_parameter,
                                             std::pmr::string{what.c_str(), resource});
                    }
                    existing.pool.max_size += c.pool_size;
                }
                AliasDesc alias;
                alias.alias = c.alias;
                alias.backend = out.backends[it->second.backend_index].name;
                if constexpr (requires { c.schema; }) {
                    alias.schema = c.schema;
                }
                alias.table = c.table;
                out.aliases.push_back(std::move(alias));
            }
            return core::error_t::no_error();
        };

        if (auto err = add_legacy(backend_type_t::MySQL, out.mysql); err.contains_error()) return err;
        if (auto err = add_legacy(backend_type_t::PostgreSQL, out.postgresql); err.contains_error()) return err;
        if (auto err = add_legacy(backend_type_t::ClickHouse, out.clickhouse); err.contains_error()) return err;
        return out;
    }

    std::optional<std::string> validation_error(const BackendPoolConfig& p) {
        if (p.max_size < 1) {
            return "pool.max_size must be an integer >= 1 (got " + std::to_string(p.max_size) + ")";
        }
        if (p.min_size != -1 && (p.min_size < 0 || p.min_size > p.max_size)) {
            return "pool.min_size must be between 0 and max_size (" + std::to_string(p.max_size) + "), got " +
                   std::to_string(p.min_size);
        }
        if (p.idle_timeout_ms < 0) {
            return "pool.idle_timeout_ms must be >= 0 (got " + std::to_string(p.idle_timeout_ms) + ")";
        }
        if (p.check_after_idle_ms < 0) {
            return "pool.check_after_idle_ms must be >= 0 (got " + std::to_string(p.check_after_idle_ms) + ")";
        }
        if (p.checkout_timeout_ms < 1) {
            return "pool.checkout_timeout_ms must be >= 1 (got " + std::to_string(p.checkout_timeout_ms) + ")";
        }
        if (p.connect_timeout_ms < 1) {
            return "pool.connect_timeout_ms must be >= 1 (got " + std::to_string(p.connect_timeout_ms) + ")";
        }
        if (p.statement_timeout_ms < 0) {
            return "pool.statement_timeout_ms must be >= 0 (got " + std::to_string(p.statement_timeout_ms) + ")";
        }
        if (p.connect_backoff_ms < 0) {
            return "pool.connect_backoff_ms must be >= 0 (got " + std::to_string(p.connect_backoff_ms) + ")";
        }
        if (p.window_size < 1) {
            return "pool.window_size must be an integer >= 1 (got " + std::to_string(p.window_size) + ")";
        }
        return std::nullopt;
    }

    std::optional<std::string> validation_error(const BackendDesc& b) {
        if (auto missing = first_missing(
                {{"name", &b.name}, {"host", &b.host}, {"username", &b.username}, {"database", &b.database}})) {
            return missing;
        }
        if (auto port = port_error(b.port)) {
            return port;
        }
        return validation_error(b.pool);
    }

    // port is intentionally not required: an empty port makes the connector fall
    // back to the driver's default (the connectors' connect_params). A
    // non-empty port must be a valid TCP port.
    std::optional<std::string> validation_error(const MysqlConnectionDesc& c) {
        if (auto err = backend_validation_error(
                {{"alias", &c.alias}, {"host", &c.host}, {"username", &c.username}, {"database", &c.database}},
                c.alias,
                c.port)) {
            return err;
        }
        return legacy_pool_size_error(c);
    }

    std::optional<std::string> validation_error(const PgConnectionDesc& c) {
        if (auto err = backend_validation_error(
                {{"alias", &c.alias}, {"host", &c.host}, {"username", &c.username}, {"database", &c.database}},
                c.alias,
                c.port)) {
            return err;
        }
        return legacy_pool_size_error(c);
    }

    std::optional<std::string> validation_error(const ChConnectionDesc& c) {
        if (auto err = backend_validation_error(
                {{"alias", &c.alias}, {"host", &c.host}, {"username", &c.username}, {"database", &c.database}},
                c.alias,
                c.port)) {
            return err;
        }
        return legacy_pool_size_error(c);
    }

    std::optional<std::string> validation_error(const S3CredentialDesc& c) {
        if (auto missing =
                first_missing({{"alias", &c.alias}, {"access_key", &c.access_key}, {"secret_key", &c.secret_key}})) {
            return missing;
        }
        return reserved_alias_error(c.alias);
    }
} // namespace config
