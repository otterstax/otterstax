// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <cstdint>

namespace frontend::mysql {
    enum class mysql_error : uint16_t
    {
        ER_CON_COUNT_ERROR = 1040,
        ER_ACCESS_DENIED_ERROR = 1045,
        ER_UNKNOWN_COM_ERROR = 1047,
        ER_BAD_DB_ERROR = 1049,
        ER_NO_DB_ERROR = 1046, // No database selected (3D000)
        ER_NO_SUCH_THREAD = 1094,     // Unknown thread id: KILL of no connection
        ER_QUERY_INTERRUPTED = 1317, // Query execution was interrupted (70100): a KILL QUERY
        ER_HANDSHAKE_ERROR = 1043,
        ER_UNKNOWN_ERROR = 1105,
        ER_PACKET_TOO_LARGE = 1153,
        ER_OUT_OF_RESOURCES = 1041,
        ER_BAD_NULL_ERROR = 1048, // Column cannot be null (23000)
        ER_BAD_FIELD_ERROR = 1054, // Unknown column (42S22)
        ER_DUP_ENTRY = 1062,       // Duplicate entry for key (23000)
        ER_SP_DOES_NOT_EXIST = 1305, // FUNCTION does not exist (42000)
        ER_DIVISION_BY_ZERO = 1365,  // Division by 0 (22012)
        ER_DATA_OUT_OF_RANGE = 1690, // Value out of range (22003)
        ER_CHECK_CONSTRAINT_VIOLATED = 3819, // Check constraint violated (HY000)
        ER_MALFORMED_PACKET = 1835,
        // 1836 is ER_READ_ONLY_MODE in MySQL 8.4 (HY000); a packet out of
        // order is ER_NET_PACKETS_OUT_OF_ORDER (1156, 08S01) there.
        ER_SEQUENCE_ERROR = 1836,
        ER_NET_READ_ERROR = 1158,
        ER_PROTOCOL_ERROR = 2027, // a client errno (CR_MALFORMED_PACKET), never sent
        ER_PARSE_ERROR = 1064,   // SQL syntax error
        ER_NO_SUCH_TABLE = 1146, // Table doesn't exist
        ER_NOT_SUPPORTED_AUTH_MODE = 1251,
        ER_DBACCESS_DENIED_ERROR = 1044,    // Access denied for database
        ER_TABLEACCESS_DENIED_ERROR = 1142, // Access denied for table
        ER_WRONG_VALUE_COUNT_ON_ROW = 1136, // Column count doesn't match
        ER_DB_CREATE_EXISTS = 1007,         // Can't create database (exists)
        ER_DB_DROP_EXISTS = 1008,           // Can't drop database (doesn't exist)
        ER_TABLE_EXISTS_ERROR = 1050,       // Table already exists
        ER_UNKNOWN_TABLE = 1109,            // Unknown table
        ER_SYNTAX_ERROR = 1149,             // Syntax error
        // A NEWDECIMAL (246) parameter the bind refuses: the text no decimal
        // reads (1265), a value past the column's precision (1366). The names
        // are ours — MySQL's own constants of similar names sit at other
        // numbers (1265 WARN_DATA_TRUNCATED, 1292 ER_TRUNCATED_WRONG_VALUE,
        // 1366 ER_INCORRECT_VALUE, 1406 ER_DATA_TOO_LONG).
        ER_PARAM_NOT_A_DECIMAL = 1265,
        ER_PARAM_PAST_PRECISION = 1366,
        ER_EMPTY_QUERY = 1065,              // Query was empty
        ER_UNKNOWN_STMT_HANDLER = 1243,     // Unknown prepared statement handler
        ER_NOT_SUPPORTED_YET = 1235,        // A result column type the wire cannot encode
        ER_QUERY_TIMEOUT = 3024,
        ER_UNKNOWN_SYSTEM_VARIABLE = 1193, // SELECT @@<a variable the server does not have>
        ER_WRONG_TYPE_FOR_VAR = 1232,      // SET wait_timeout = 'x': Incorrect argument type to variable
        ER_COLLATION_CHARSET_MISMATCH = 1253, // COLLATION 'x' is not valid for CHARACTER SET 'y'
    };

    // The SQLSTATEs the errnos above carry, MySQL 8.4's own
    // (share/messages_to_clients.txt; an errno listed there without one is
    // HY000). build_error picks one per errno.
    struct sql_state {
        static constexpr const char* GENERAL_ERROR = "HY000";             // no SQLSTATE of its own
        static constexpr const char* ACCESS_DENIED = "28000";             // invalid authorization
        static constexpr const char* CONNECTION_REJECTED = "08004";       // the server rejected the connection
        static constexpr const char* COMMUNICATION_LINK_FAILURE = "08S01";
        static constexpr const char* SYNTAX_ERROR_OR_ACCESS_RULE = "42000";
        static constexpr const char* TABLE_EXISTS = "42S01";
        static constexpr const char* TABLE_NOT_FOUND = "42S02";
        static constexpr const char* COLUMN_NOT_FOUND = "42S22";
        static constexpr const char* VALUE_COUNT_MISMATCH = "21S01";
        static constexpr const char* INTEGRITY_CONSTRAINT_VIOLATION = "23000";
        static constexpr const char* DIVISION_BY_ZERO = "22012";
        static constexpr const char* DATA_OUT_OF_RANGE = "22003";
        static constexpr const char* INVALID_CATALOG_NAME = "3D000";
        static constexpr const char* QUERY_INTERRUPTED = "70100";
    };
} // namespace frontend::mysql