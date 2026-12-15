// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include "connection_config.hpp"
#include "otterbrix/federation/metadata.hpp"

#include <core/result_wrapper.hpp>

#include <yaml-cpp/yaml.h>

#include <array>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace config {
    // The connection alias no `connections:` entry may take, compared case-insensitively:
    // it is OtterStax's own database (federation.public.remote_names, the Kafka
    // bookkeeping in federation.kafka). An alias is the first part of a name, connection.namespace.table,
    // so a connection under it would shadow that database. (A header-only constant: config
    // links nothing of the federation.)
    inline constexpr std::string_view reserved_connection_alias = otterstax::federation::metadata_database;

    // Every alias no `connections:` entry may take (any case, any section), with what
    // the name is. (`kafka` is not among them: the Kafka objects are the schema
    // local.kafka, never the first part of a connection's name.)
    inline constexpr std::array<std::pair<std::string_view, std::string_view>, 3> reserved_connection_aliases{{
        {reserved_connection_alias,
         "OtterStax's own database (federation.public.remote_names: the backends' spelling of the remote "
         "tables; federation.kafka.*: the Kafka bookkeeping)"},
        // The engine's own database (its system catalog main.pg_catalog): a connection under it would give
        // main.pg_catalog.t a second reading.
        {"main", "the engine's own database"},
        // The clients' local tables are local.<namespace>.<table>: a connection under it would be a second
        // reading of every one of those names.
        {otterstax::federation::local_database, "the database of the local tables"},
    }};

    // Parse the `connections:` subtree of the single server config file (config.yaml)
    // into a ConnectionsConfig. Sections (mysql / postgresql / clickhouse / s3) are
    // each optional and default to an empty vector; a null/missing node yields an
    // empty config, so the server still starts with no remote backends registered.
    // Every entry is validated before the config is returned: the first incomplete
    // entry, malformed port or field that is not a scalar is an invalid_parameter
    // whose message names the section and the entry, and so is a backend alias
    // (mysql / postgresql / clickhouse) that is not an unquoted SQL identifier
    // ([a-z_][a-z0-9_]*). Then the aliases: a backend alias equal to another
    // backend alias, or an s3 alias equal to another s3 alias, is an
    // invalid_parameter naming both entries. `resource` owns the error message.
    core::result_wrapper_t<ConnectionsConfig> parse_connections(const YAML::Node& connections_node,
                                                                std::pmr::memory_resource* resource);

    // Parse the `backends:` and `aliases:` subtrees of config.yaml into ConnectionsConfig.
    // `backends` holds physical backend pools (`mysql` / `postgresql` / `clickhouse`, each with an
    // optional `pool:` block) and `s3` credentials; `aliases` binds SQL aliases to declared backends
    // by name. Every entry and reference is validated up front.
    core::result_wrapper_t<ConnectionsConfig> parse_backends_and_aliases(const YAML::Node& backends_node,
                                                                         const YAML::Node& aliases_node,
                                                                         std::pmr::memory_resource* resource);

    // Normalize a ConnectionsConfig into the unified `backends` + `aliases` form.
    // If `backends`/`aliases` are already populated, validates cross-references and returns a copy.
    // Otherwise translates legacy `mysql`/`postgresql`/`clickhouse` entries into `backends` + `aliases`
    // with default BackendPoolConfig (preserving legacy same-backend sharing & password check).
    core::result_wrapper_t<ConnectionsConfig> resolve_connections_config(const ConnectionsConfig& input,
                                                                         std::pmr::memory_resource* resource);

    // Per-descriptor validation. Returns a human-readable message naming the first
    // missing required field, the reserved alias or the malformed port, or
    // std::nullopt if the entry is complete enough to register. Parsing itself is lenient (missing keys become
    // empty strings); these checks are what parse_connections turns into its
    // invalid_parameter before any connector is touched.
    //   mysql/clickhouse : alias, host, username, database (port optional — defaults)
    //   postgresql       : alias, host, username, database (port default; schema empty: every user schema)
    //   s3               : alias, access_key, secret_key
    // In every section the alias must not be one of `reserved_connection_aliases`
    // (`federation`, `main`) in any case; a backend alias must also be an unquoted
    // SQL identifier: lower-case letters, digits and '_', not starting with a digit.
    // A non-empty backend port must be a decimal integer in 1..65535 — the same
    // rule the connectors apply when opening the backend. mysql/postgresql/clickhouse
    // take an optional integer `pool_size` (default `default_pool_size`, 4) that must be >= 1; a value
    // that is not an integer is rejected at parse time like a non-scalar field.
    std::optional<std::string> validation_error(const BackendPoolConfig& p);
    std::optional<std::string> validation_error(const BackendDesc& b);
    std::optional<std::string> validation_error(const MysqlConnectionDesc& c);
    std::optional<std::string> validation_error(const PgConnectionDesc& c);
    std::optional<std::string> validation_error(const ChConnectionDesc& c);
    std::optional<std::string> validation_error(const S3CredentialDesc& c);
} // namespace config
