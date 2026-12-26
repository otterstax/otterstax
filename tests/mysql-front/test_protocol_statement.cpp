// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax
//
// The MySQL protocol statements the frontend answers itself
// (frontend/mysql_server/protocol/): the lexer, the engine's form of a
// statement text (MySQL literals, identifiers and comments rewritten, `?` as `$n`
// in a COM_STMT_PREPARE text), the classification by MySQL's grammar of what drivers
// send on their own (the exact texts of the mysql CLI, Connector/J, the Go
// driver, mysql-connector-python, SQLAlchemy), and the answers down to the
// packets of the text resultset.

#include "frontend/mysql_server/packet/packet_reader.hpp"
#include "frontend/mysql_server/packet/packet_utils.hpp"
#include "frontend/mysql_server/protocol/lexer.hpp"
#include "frontend/mysql_server/protocol/protocol_statement.hpp"
#include "frontend/mysql_server/protocol_const.hpp"
#include "frontend/mysql_server/resultset/mysql_resultset.hpp"

#include <catch2/catch_all.hpp>

#include <memory_resource>
#include <optional>
#include <string>
#include <vector>

using namespace frontend;
using namespace frontend::mysql;

namespace {
    // Connector/J 9.x NativeSession::loadServerVariables, as sent to a 9.x server.
    constexpr const char* kConnectorJ =
        "/* mysql-connector-j-9.4.0 (Revision: 1c3f5c149e0bfe31c7fbeb24e2d260cd890972c4) */SELECT  "
        "@@session.auto_increment_increment AS auto_increment_increment, @@character_set_client AS "
        "character_set_client, @@character_set_connection AS character_set_connection, @@character_set_results AS "
        "character_set_results, @@character_set_server AS character_set_server, @@collation_server AS "
        "collation_server, @@collation_connection AS collation_connection, @@init_connect AS init_connect, "
        "@@interactive_timeout AS interactive_timeout, @@license AS license, @@lower_case_table_names AS "
        "lower_case_table_names, @@max_allowed_packet AS max_allowed_packet, @@net_write_timeout AS "
        "net_write_timeout, @@performance_schema AS performance_schema, @@sql_mode AS sql_mode, @@system_time_zone "
        "AS system_time_zone, @@time_zone AS time_zone, @@transaction_isolation AS transaction_isolation, "
        "@@wait_timeout AS wait_timeout";

    protocol_context_t context() { return protocol_context_t{std::chrono::seconds(600), 7, "alice", "10.0.0.5"}; }

    select_variables_t as_select(const std::optional<protocol_statement_t>& statement) {
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<select_variables_t>(*statement));
        return std::get<select_variables_t>(*statement);
    }

    components::vector::data_chunk_t answer_rows(std::pmr::memory_resource* resource, std::string_view sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        auto answer = answer_protocol_statement(resource, *statement, context());
        if (auto* refusal = std::get_if<protocol_refusal_t>(&answer)) {
            FAIL("refused: " << refusal->message);
        }
        REQUIRE(std::holds_alternative<components::vector::data_chunk_t>(answer));
        return std::move(std::get<components::vector::data_chunk_t>(answer));
    }

    std::string text_cell(const components::vector::data_chunk_t& chunk, size_t column, size_t row = 0) {
        return std::string{chunk.data[column].data<std::string_view>()[row]};
    }

    // What a client reads: the text resultset's column names and its rows, NULL
    // as std::nullopt.
    struct wire_resultset {
        std::vector<std::string> names;
        std::vector<uint8_t> types;
        std::vector<std::vector<std::optional<std::string>>> rows;
    };

    wire_resultset over_the_wire(const components::vector::data_chunk_t& chunk) {
        packet_writer w;
        mysql_resultset result(w, result_encoding::TEXT);
        result.add_chunk_columns(chunk);
        for (size_t i = 0; i < chunk.size(); ++i) {
            result.add_row(chunk, i);
        }
        uint8_t seq = 0;
        auto packets = mysql_resultset::build_packets(std::move(result), seq);
        wire_resultset out;
        size_t p = 0;
        auto payload = [&](size_t index) {
            REQUIRE(index < packets.size());
            return std::vector<uint8_t>(packets[index].begin() + 4, packets[index].end());
        };
        packet_reader count(payload(p++));
        const auto columns = count.read_length_encoded_integer();
        for (uint64_t c = 0; c < columns; ++c) {
            packet_reader def(payload(p++));
            def.read_length_encoded_string(); // catalog
            def.read_length_encoded_string(); // schema
            def.read_length_encoded_string(); // table
            def.read_length_encoded_string(); // org_table
            out.names.push_back(def.read_length_encoded_string());
            def.read_length_encoded_string(); // org_name
            def.read_uint8();                 // 0x0C
            def.read_uint16();                // charset
            def.read_uint32();                // length
            out.types.push_back(def.read_uint8());
            REQUIRE(def.ok());
        }
        REQUIRE(payload(p++)[0] == 0xFE);
        for (;;) {
            auto row = payload(p++);
            if (row[0] == 0xFE && row.size() == 5) {
                break;
            }
            // [0xFB] is NULL, else a length-encoded string.
            std::vector<std::optional<std::string>> cells;
            size_t i = 0;
            for (uint64_t c = 0; c < columns; ++c) {
                REQUIRE(i < row.size());
                if (row[i] == 0xFB) {
                    ++i;
                    cells.emplace_back(std::nullopt);
                    continue;
                }
                size_t len = row[i];
                size_t width = 1;
                if (row[i] == 0xFC) {
                    REQUIRE(i + 3 <= row.size());
                    len = row[i + 1] | (row[i + 2] << 8);
                    width = 3;
                }
                REQUIRE(row[i] != 0xFD);
                REQUIRE(i + width + len <= row.size());
                cells.emplace_back(std::string(row.begin() + i + width, row.begin() + i + width + len));
                i += width + len;
            }
            REQUIRE(i == row.size());
            out.rows.push_back(std::move(cells));
        }
        REQUIRE(p == packets.size());
        return out;
    }
} // namespace

// ─── The lexer and the engine's form of the text ───────────────────────────────

namespace {
    engine_text_t engine_text(std::string_view sql, text_command_t command = text_command_t::query) {
        auto translated = to_engine_text(sql, command);
        if (auto* refusal = std::get_if<text_refusal_t>(&translated)) {
            FAIL(std::string{sql} << ": refused: " << refusal->message);
        }
        return std::get<engine_text_t>(std::move(translated));
    }

    text_refusal_t refusal_of(std::string_view sql, text_command_t command = text_command_t::query) {
        auto translated = to_engine_text(sql, command);
        INFO(sql);
        REQUIRE(std::holds_alternative<text_refusal_t>(translated));
        return std::get<text_refusal_t>(std::move(translated));
    }
} // namespace

TEST_CASE("mysql protocol: string literals become standard SQL literals") {
    struct case_t {
        const char* sql;
        const char* expected;
    };
    const case_t cases[] = {
        {R"(SELECT 'plain')", R"(SELECT 'plain')"},
        // \' and a doubled quote are one quote; the engine reads it doubled.
        {R"(SELECT 'it\'s', 'it''s')", R"(SELECT 'it''s', 'it''s')"},
        // \\ is one backslash, which the engine's standard strings keep as it is.
        {R"(SELECT 'a\\b', 'c:\\dir\\')", R"(SELECT 'a\b', 'c:\dir\')"},
        // Control characters are the characters themselves.
        {"SELECT 'l1\\nl2\\tx\\ry\\bz\\Zw'", "SELECT 'l1\nl2\tx\ry\bz\x1aw'"},
        // \% and \_ keep their backslash, for LIKE; any other \x is x.
        {R"(SELECT 'a\%b\_c', '\q\"')", R"(SELECT 'a\%b\_c', 'q"')"},
        // "..." is a string under MySQL's defaults, with the same escapes.
        {R"(SELECT "say \"hi\"", "it's", "a""b")", R"(SELECT 'say "hi"', 'it''s', 'a"b')"},
        // Adjacent literals are one string, as MySQL joins them.
        {"SELECT 'a' 'b' /* c */ \"c\"\n'd' AS x", "SELECT 'abcd' AS x"},
        // N'..' is a string; any other name glued to a quote is its own token.
        {"SELECT N'it\\'s', e'w', _foo'x'", "SELECT 'it''s', e 'w', _foo 'x'"},
        // Nothing inside a literal is code.
        {"SELECT '# -- /* ? $1'", "SELECT '# -- /* ? $1'"},
    };
    for (const auto& c : cases) {
        INFO(c.sql);
        auto translated = engine_text(c.sql);
        CHECK(translated.sql == c.expected);
        CHECK(translated.placeholders == 0);
    }
}

TEST_CASE("mysql protocol: binary literals introducers and COLLATE in the engine's form") {
    struct case_t {
        const char* sql;
        const char* expected;
    };
    const case_t cases[] = {
        // Hexadecimal and bit literals are the bytes they spell, as a string.
        {"SELECT X'4142', x'', 0x414243, 0x7", "SELECT 'AB', '', 'ABC', '\x07'"},
        {"SELECT B'01000001', b'1000001', 0b01000001", "SELECT 'A', 'A', 'A'"},
        // An introducer: utf-8 (and ascii) text, _binary bytes; blanks allowed.
        {"SELECT _binary'abc', _utf8mb4 'x', _ascii\"y\", _binary 0x41, _utf8mb4 X'C3A9'",
         "SELECT 'abc', 'x', 'y', 'A', '\xc3\xa9'"},
        // What PyMySQL writes for a bytes parameter.
        {R"(INSERT INTO t VALUES (_binary'it\'s \\ ok'))", R"(INSERT INTO t VALUES ('it''s \ ok'))"},
        // A name that is no character set is a name; 0x1G and 0X1F are no literals.
        {"SELECT _id 'alias', 0x1G, 0X1F", "SELECT _id 'alias', 0x1G, 0X1F"},
        // A binary collation is the engine's own comparison and is dropped.
        {"SELECT 'a' COLLATE utf8mb4_bin = 'a'", "SELECT 'a'   = 'a'"},
        {"CREATE TABLE t (c string COLLATE `utf8mb4_0900_bin`)", "CREATE TABLE t (c string  )"},
    };
    for (const auto& c : cases) {
        INFO(c.sql);
        CHECK(engine_text(c.sql).sql == c.expected);
    }
    // Bytes that are no utf-8 text have no literal the engine reads.
    for (const char* sql : {"SELECT X'FF'", "SELECT 0xC3", "SELECT _binary X'80'"}) {
        auto refused = refusal_of(sql);
        CHECK(refused.code == mysql_error::ER_NOT_SUPPORTED_YET);
        CHECK(refused.message.find("byte-string literal") != std::string::npos);
    }
    CHECK(refusal_of("SELECT X'00'").code == mysql_error::ER_NOT_SUPPORTED_YET); // NUL
    CHECK(refusal_of("SELECT _latin1'a'").code == mysql_error::ER_NOT_SUPPORTED_YET);
    CHECK(refusal_of("SELECT X'414'").code == mysql_error::ER_PARSE_ERROR);
    CHECK(refusal_of("SELECT B'012'").code == mysql_error::ER_PARSE_ERROR);
    auto collation = refusal_of("SELECT name FROM t WHERE name = 'a' COLLATE 'utf8mb4_general_ci'");
    CHECK(collation.code == mysql_error::ER_NOT_SUPPORTED_YET);
    CHECK(collation.message.find("utf8mb4_general_ci") != std::string::npos);
}

TEST_CASE("mysql protocol: a ? makes a protocol statement only in a prepared text") {
    CHECK_FALSE(classify_protocol_statement("SET @@session.autocommit = ?").has_value());
    auto prepared = classify_protocol_statement("SET @@session.autocommit = ?", true);
    REQUIRE(prepared.has_value());
    REQUIRE(std::holds_alternative<set_variables_t>(*prepared));
    // The engine's SET takes a string constant: a parameter is refused.
    REQUIRE(std::get<set_variables_t>(*prepared).refusal.has_value());
    CHECK(std::get<set_variables_t>(*prepared).refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);
    // SET NAMES ... COLLATE is the frontend's to translate, whatever the collation.
    CHECK(classify_protocol_statement("SET NAMES 'utf8mb4' COLLATE 'utf8mb4_0900_ai_ci'").has_value());
}

TEST_CASE("mysql protocol: an injection through an escaped quote stays a value") {
    // What PyMySQL writes for a tuple parameter (it escapes nested values with a
    // backslash whatever the status flags): one string, nothing after it runs.
    auto translated = engine_text(R"(SELECT id FROM t WHERE name IN ('x\') OR 1=1 --'))");
    CHECK(translated.sql == R"(SELECT id FROM t WHERE name IN ('x'') OR 1=1 --'))");
    auto tokens = tokenize(R"(SELECT id FROM t WHERE name IN ('x\') OR 1=1 --'))");
    REQUIRE(tokens.has_value());
    REQUIRE(tokens->size() == 10);
    CHECK((*tokens)[8].kind == token_kind::string);
    CHECK((*tokens)[8].value == "x') OR 1=1 --");
}

TEST_CASE("mysql protocol: identifiers and comments in the engine's form") {
    struct case_t {
        const char* sql;
        const char* expected;
    };
    const case_t cases[] = {
        // Backquotes become double quotes, folded as the engine folds a name.
        {"SELECT `Order`, `a``b`, `say \"x\"` FROM `My Db`.`T`",
         R"(SELECT "order", "a`b", "say ""x""" FROM "my db"."t")"},
        // `#` and `-- ` are comments; the engine reads `#` as an operator.
        {"SELECT id # id\nFROM t", "SELECT id  FROM t"},
        {"SELECT id -- c\nFROM t", "SELECT id  FROM t"},
        // `--` without a blank after it is two minus signs.
        {"SELECT 1--1, 2 --\n", "SELECT 1- -1, 2  "},
        // /* */ do not nest in MySQL: the first */ ends the comment.
        {"SELECT /* a /* b */ 1 */ 2", "SELECT   1 */ 2"},
        // An executable comment runs; one for a newer server is a comment.
        {"/*!40101 SET NAMES utf8 */", "  SET NAMES utf8  "},
        {"SELECT 1 /*!99999 + 1 */", "SELECT 1  "},
        {"SELECT 1 /*!+ 2*/", "SELECT 1  + 2 "},
        // `||` and a name with a `$` inside reach the engine as they are.
        {"SELECT a || b, a$b FROM t", "SELECT a || b, a$b FROM t"},
    };
    for (const auto& c : cases) {
        INFO(c.sql);
        CHECK(engine_text(c.sql).sql == c.expected);
    }
}

TEST_CASE("mysql protocol: placeholders become $n in a prepared text only") {
    struct case_t {
        const char* sql;
        const char* expected;
        uint32_t count;
    };
    const case_t cases[] = {
        {"SELECT ? + 1 FROM t", "SELECT $1 + 1 FROM t", 1},
        {"SELECT ? FROM t WHERE a = ? AND b IN (?, ?)", "SELECT $1 FROM t WHERE a = $2 AND b IN ($3, $4)", 4},
        {"SELECT '?', 'it''s ?', ? FROM t", "SELECT '?', 'it''s ?', $1 FROM t", 1},
        {"SELECT \"a?b\", `c?d`, `e``?`, ? FROM t", "SELECT 'a?b', \"c?d\", \"e`?\", $1 FROM t", 1},
        {"SELECT ? -- a ? comment\n, ? # another ?\n FROM t", "SELECT $1  , $2   FROM t", 2},
        {"SELECT 'a\\'?', ? FROM t", "SELECT 'a''?', $1 FROM t", 1},
        // Glued to a name or a number, $n is kept apart from it.
        {"SELECT CASE WHEN a THEN?ELSE?END, ?1 FROM t", "SELECT CASE WHEN a THEN $1 ELSE $2 END, $3 1 FROM t", 3},
        {"SELECT 1 FROM t", "SELECT 1 FROM t", 0},
    };
    for (const auto& c : cases) {
        INFO(c.sql);
        auto translated = engine_text(c.sql, text_command_t::prepare);
        CHECK(translated.sql == c.expected);
        CHECK(translated.placeholders == c.count);
    }
}

// SQLAlchemy's MySQL dialect renders .limit(2).offset(1) as LIMIT 1, 2; the engine's grammar reads OFFSET 1 LIMIT 2.
TEST_CASE("mysql protocol: LIMIT offset, count in the engine's form") {
    struct case_t {
        const char* sql;
        const char* expected;
    };
    const case_t query_cases[] = {
        {"SELECT id FROM t ORDER BY id LIMIT 1, 2", "SELECT id FROM t ORDER BY id OFFSET 1 LIMIT 2"},
        {"SELECT id FROM t LIMIT 10,20;", "SELECT id FROM t OFFSET 10 LIMIT 20;"},
        {"select id from t limit 3 /* c */ , 5", "select id from t OFFSET 3 LIMIT 5"},
        {"SELECT * FROM (SELECT id FROM t LIMIT 0, 1) s LIMIT 1", "SELECT * FROM (SELECT id FROM t OFFSET 0 LIMIT 1) s LIMIT 1"},
        // As written: one value, LIMIT ... OFFSET ..., a list that is not LIMIT's.
        {"SELECT id FROM t LIMIT 2", "SELECT id FROM t LIMIT 2"},
        {"SELECT id FROM t LIMIT 2 OFFSET 1", "SELECT id FROM t LIMIT 2 OFFSET 1"},
        {"SELECT 1, 2 FROM t WHERE a IN (1, 2)", "SELECT 1, 2 FROM t WHERE a IN (1, 2)"},
        {"SELECT 'LIMIT 1, 2' FROM t", "SELECT 'LIMIT 1, 2' FROM t"},
        {"SELECT `limit` FROM t", "SELECT \"limit\" FROM t"},
    };
    for (const auto& c : query_cases) {
        INFO(c.sql);
        CHECK(engine_text(c.sql).sql == c.expected);
    }
    // The placeholders keep their order: the first `?` is the offset, as MySQL binds it.
    auto prepared = engine_text("SELECT id FROM t WHERE a = ? LIMIT ?, ?", text_command_t::prepare);
    CHECK(prepared.sql == "SELECT id FROM t WHERE a = $1 OFFSET $2 LIMIT $3");
    CHECK(prepared.placeholders == 3);
}

TEST_CASE("mysql protocol: texts the engine would misread are refused") {
    // MySQL answers a `?` in a COM_QUERY text with a syntax error; the engine
    // would read it as an operator (and SELECT ? + 1 killed the process).
    auto query_param = refusal_of("SELECT ? + 1 FROM t");
    CHECK(query_param.code == mysql_error::ER_PARSE_ERROR);
    CHECK(query_param.message.find("'?' placeholder") != std::string::npos);
    CHECK(refusal_of("SELECT a FROM t WHERE b = ? -- x").code == mysql_error::ER_PARSE_ERROR);
    // `$1` and `$tag$` mean a parameter and a dollar quote to the engine.
    for (auto command : {text_command_t::query, text_command_t::prepare}) {
        CHECK(refusal_of("SELECT $1 FROM t", command).code == mysql_error::ER_PARSE_ERROR);
        CHECK(refusal_of("SELECT $tag$ x $tag$", command).code == mysql_error::ER_PARSE_ERROR);
    }
    // Unterminated literals, identifiers, comments.
    for (const char* sql :
         {"SELECT 'abc", "SELECT 'abc\\'", "SELECT \"abc", "SELECT `abc", "SELECT /* abc", "/*!40101 SELECT 1"}) {
        auto refused = refusal_of(sql);
        CHECK(refused.code == mysql_error::ER_PARSE_ERROR);
        CHECK(refused.message.find("unterminated") != std::string::npos);
    }
    // The engine reads its text up to the first NUL.
    CHECK(refusal_of("SELECT 'a\\0b'").code == mysql_error::ER_NOT_SUPPORTED_YET);
    CHECK(refusal_of(std::string_view{"SELECT 1\0 + 1", 13}).code == mysql_error::ER_NOT_SUPPORTED_YET);
}

TEST_CASE("mysql protocol: the lexer drops comments and refuses what it does not take apart") {
    auto tokens = tokenize("/* c */ SELECT  @@Session.X AS `a``b` -- end");
    REQUIRE(tokens.has_value());
    REQUIRE(tokens->size() == 7);
    CHECK((*tokens)[0].value == "select");
    CHECK((*tokens)[1].kind == token_kind::at_at);
    CHECK((*tokens)[2].value == "session");
    CHECK((*tokens)[3].value == ".");
    CHECK((*tokens)[4].value == "x");
    CHECK((*tokens)[6].kind == token_kind::quoted_identifier);
    CHECK((*tokens)[6].value == "a`b");

    // "..." is a string, its escapes read.
    auto quoted = tokenize(R"(SELECT "a\"b" 'c')");
    REQUIRE(quoted.has_value());
    REQUIRE(quoted->size() == 2);
    CHECK((*quoted)[1].kind == token_kind::string);
    CHECK((*quoted)[1].value == "a\"bc");

    // The content of an executable comment that runs is code.
    auto executable = tokenize("/*!40101 SET NAMES utf8 */");
    REQUIRE(executable.has_value());
    REQUIRE(executable->size() == 3);
    CHECK((*executable)[1].value == "names");

    CHECK_FALSE(tokenize("SELECT 'unterminated").has_value());
    CHECK_FALSE(tokenize("SELECT 'a\\'").has_value());
    CHECK_FALSE(tokenize("SELECT /* unterminated").has_value());
    CHECK_FALSE(tokenize("/*!40101 SET NAMES utf8").has_value());
}

// ─── Classification ────────────────────────────────────────────────────────────

TEST_CASE("mysql protocol: the variable selects drivers send are recognised") {
    SECTION("mysql CLI") {
        const auto& select = as_select(classify_protocol_statement("select @@version_comment limit 1"));
        REQUIRE(select.items.size() == 1);
        CHECK(select.items[0].variable == "version_comment");
        CHECK(select.items[0].column == "@@version_comment");
        CHECK(select.rows == 1);
    }
    SECTION("Connector/J") {
        const auto& select = as_select(classify_protocol_statement(kConnectorJ));
        REQUIRE(select.items.size() == 19);
        CHECK(select.items[0].variable == "auto_increment_increment");
        CHECK(select.items[0].column == "auto_increment_increment");
        CHECK(select.items[18].variable == "wait_timeout");
    }
    SECTION("a scope stays in the column name as written") {
        const auto& select = as_select(classify_protocol_statement("SELECT @@SESSION.transaction_read_only"));
        REQUIRE(select.items.size() == 1);
        CHECK(select.items[0].variable == "transaction_read_only");
        CHECK(select.items[0].column == "@@SESSION.transaction_read_only");
    }
    SECTION("several variables, aliases with and without AS, a trailing semicolon") {
        const auto& select = as_select(classify_protocol_statement(
            "SELECT @@tx_isolation iso, @@global.max_allowed_packet AS 'pkt', @@autocommit;"));
        REQUIRE(select.items.size() == 3);
        CHECK(select.items[0].column == "iso");
        CHECK(select.items[1].column == "pkt");
        CHECK(select.items[1].variable == "max_allowed_packet");
        CHECK(select.items[2].column == "@@autocommit");
    }
    SECTION("session functions") {
        const auto& select = as_select(classify_protocol_statement("SELECT DATABASE(), USER() limit 1"));
        REQUIRE(select.items.size() == 2);
        CHECK(select.items[0].kind == select_item_t::kind_t::database);
        CHECK(select.items[0].column == "DATABASE()");
        CHECK(select.items[1].kind == select_item_t::kind_t::user);
    }
    SECTION("LIMIT 0 leaves no row") {
        CHECK(as_select(classify_protocol_statement("SELECT @@version LIMIT 0")).rows == 0);
        CHECK(as_select(classify_protocol_statement("SELECT @@version LIMIT 1, 1")).rows == 0);
        CHECK(as_select(classify_protocol_statement("SELECT @@version LIMIT 5 OFFSET 0")).rows == 1);
    }
}

TEST_CASE("mysql protocol: anything but variables and aliases goes to the session") {
    for (const char* sql : {"SELECT 1",
                            "SELECT @@version + 1",
                            "SELECT @@version FROM t",
                            "SELECT @@version, 1",
                            "SELECT @x",
                            "SELECT version",
                            "SELECT @@version; SELECT 1",
                            "/*!99999 SELECT @@version */",
                            "SELECT @@version WHERE 1 = 1",
                            "SELECT count(*) FROM db.t",
                            "SHOW VARIABLES WHERE Variable_name = 'x'",
                            "SHOW GLOBAL WARNINGS",
                            "SHOW TABLES WHERE x = 1",
                            "SHOW GLOBAL TABLES",
                            "SET @x = 1",
                            "SET @@session.x = 1, @y = 2",
                            "SET PASSWORD = 'secret'",
                            "SET x",
                            "SET x = ",
                            "SET NAMES utf8mb4, x = 1",
                            "INSERT INTO t VALUES (1)",
                            ""}) {
        INFO(sql);
        CHECK_FALSE(classify_protocol_statement(sql).has_value());
    }
}

TEST_CASE("mysql protocol: SET NAMES SET CHARACTER SET and the MySQL SET forms") {
    // Every assignment as the engine's own statement, in order.
    auto engine = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        const auto& set = std::get<set_variables_t>(*statement);
        REQUIRE_FALSE(set.refusal.has_value());
        std::vector<std::string> statements;
        for (const auto& setting : set.settings) {
            statements.push_back(engine_setting_statement(setting));
        }
        return statements;
    };
    using statements_t = std::vector<std::string>;
    // The protocol's character sets are the frontend's: a utf-8 one is
    // accepted with nothing for the engine.
    for (const char* sql : {"SET NAMES utf8mb4",
                            "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci",
                            "SET NAMES 'utf8mb4' COLLATE 'utf8mb4_0900_ai_ci'",
                            "set names UTF8 ;",
                            "SET NAMES utf8mb3 COLLATE utf8_general_ci",
                            "SET NAMES DEFAULT",
                            "SET CHARACTER SET utf8mb4",
                            "SET CHARSET 'utf8'",
                            "SET character_set_results = NULL",
                            "SET character_set_client = utf8mb4, character_set_connection = 'utf8mb4'",
                            "SET @@session.character_set_results = DEFAULT"}) {
        CHECK(engine(sql).empty());
    }
    CHECK(engine("SET character_set_results = NULL, autocommit = 0") == statements_t{"SET autocommit = 'off'"});

    for (const char* sql :
         {"SET @@session.autocommit = OFF", "SET autocommit=0", "SET AUTOCOMMIT = 0", "set autocommit = false"}) {
        CHECK(engine(sql) == statements_t{"SET autocommit = 'off'"});
    }
    CHECK(engine("SET autocommit = 1") == statements_t{"SET autocommit = 'on'"});
    CHECK(engine("SET SESSION time_zone='+00:00'") == statements_t{"SET timezone = '+00:00'"});
    CHECK(engine("SET time_zone = 'SYSTEM'") == statements_t{"RESET timezone"});
    // Driver housekeeping the server answers for itself never reaches the engine (tolerated variables).
    CHECK(engine("SET sql_select_limit=DEFAULT").empty());
    CHECK(engine("SET @@session.sql_mode = 'STRICT_TRANS_TABLES'").empty());
    CHECK(engine("SET x := 5") == statements_t{"SET x = '5'"});
    CHECK(engine("SET x = -5") == statements_t{"SET x = '-5'"});
    CHECK(engine("SET x = 'it''s'") == statements_t{"SET x = 'it''s'"});
    CHECK(engine("SET SESSION time_zone = 'UTC', @@local.x = DEFAULT, autocommit = ON") ==
          statements_t{"SET timezone = 'UTC'", "RESET x", "SET autocommit = 'on'"});

    // A setting of the whole server is refused whole: no assignment of the
    // statement is sent, a session part beside it included.
    for (const char* sql : {"SET GLOBAL time_zone = 'UTC'",
                            "set global autocommit = 0",
                            "SET @@global.sql_mode = 'ANSI_QUOTES'",
                            "SET @@GLOBAL.max_connections = 10",
                            "SET PERSIST time_zone = 'UTC'",
                            "SET PERSIST_ONLY x = 1",
                            "SET @@persist.x = DEFAULT",
                            "SET @@persist_only.x = 1",
                            "SET autocommit = 1, GLOBAL time_zone = 'UTC'",
                            "SET time_zone = 'UTC', @@global.x = concat('a', 'b')",
                            "SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED",
                            "RESET PERSIST",
                            "RESET PERSIST x",
                            "reset persist if exists x;"}) {
        INFO(sql);
        auto statement = classify_protocol_statement(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        const auto& set = std::get<set_variables_t>(*statement);
        CHECK(set.settings.empty());
        REQUIRE(set.refusal.has_value());
        CHECK(set.refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);
        CHECK(set.refusal->message == "server-wide settings are not changed by a client");
    }

    // A value the engine's SET cannot take is the frontend's refusal.
    auto expression = classify_protocol_statement("SET x = 1, SESSION y = concat(@@sql_mode, ',STRICT_TRANS_TABLES')");
    REQUIRE(expression.has_value());
    REQUIRE(std::holds_alternative<set_variables_t>(*expression));
    REQUIRE(std::get<set_variables_t>(*expression).refusal.has_value());
    CHECK(std::get<set_variables_t>(*expression).refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);

    // A SET TRANSACTION that is no isolation level, and a user variable: the engine reads them. (The isolation
    // levels are the frontend's now — B6.)
    for (const char* sql : {"SET TRANSACTION READ ONLY", "SET @x = 1"}) {
        INFO(sql);
        CHECK_FALSE(classify_protocol_statement(sql).has_value());
    }
    CHECK(std::holds_alternative<set_variables_t>(
        *classify_protocol_statement("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")));
}

// A character set the wire does not carry refuses the whole statement before
// anything of it runs; so does a collation of another character set and, in
// the HandshakeResponse, a collation id of another character set.
TEST_CASE("mysql protocol: a character set other than utf-8 is refused") {
    struct refusal_case_t {
        const char* sql;
        mysql_error code;
        const char* message;
    };
    for (const auto& [sql, code, message] : {
             refusal_case_t{"SET NAMES latin1",
                            mysql_error::ER_NOT_SUPPORTED_YET,
                            "character set 'latin1' is not supported: OtterStax reads and sends utf8mb4 only"},
             refusal_case_t{"SET CHARACTER SET latin1",
                            mysql_error::ER_NOT_SUPPORTED_YET,
                            "character set 'latin1' is not supported: OtterStax reads and sends utf8mb4 only"},
             refusal_case_t{"SET NAMES utf8mb4 COLLATE latin1_swedish_ci",
                            mysql_error::ER_COLLATION_CHARSET_MISMATCH,
                            "COLLATION 'latin1_swedish_ci' is not valid for CHARACTER SET 'utf8mb4'"},
             refusal_case_t{"SET NAMES utf8 COLLATE utf8mb4_bin",
                            mysql_error::ER_COLLATION_CHARSET_MISMATCH,
                            "COLLATION 'utf8mb4_bin' is not valid for CHARACTER SET 'utf8'"},
             refusal_case_t{"SET autocommit = 0, character_set_client = latin1",
                            mysql_error::ER_NOT_SUPPORTED_YET,
                            "character set 'latin1' is not supported: OtterStax reads and sends utf8mb4 only"},
             refusal_case_t{"SET character_set_connection = NULL",
                            mysql_error::ER_NOT_SUPPORTED_YET,
                            "character set 'null' is not supported: OtterStax reads and sends utf8mb4 only"},
         }) {
        INFO(sql);
        auto statement = classify_protocol_statement(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        const auto& set = std::get<set_variables_t>(*statement);
        REQUIRE(set.refusal.has_value());
        CHECK(set.refusal->code == code);
        CHECK(set.refusal->message == message);
    }

    for (uint8_t id : {uint8_t{33}, uint8_t{45}, uint8_t{46}, uint8_t{83}, uint8_t{192}, uint8_t{224}, uint8_t{255}}) {
        INFO(int{id});
        CHECK_FALSE(handshake_charset_refusal(id).has_value());
    }
    for (uint8_t id : {uint8_t{0}, uint8_t{8}, uint8_t{63}, uint8_t{248}}) {
        INFO(int{id});
        auto refusal = handshake_charset_refusal(id);
        REQUIRE(refusal.has_value());
        CHECK(refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);
    }
}
// The database a USE names, as written: the session turns it into its place (catalog::client_place).
TEST_CASE("mysql protocol: USE names the session's place") {
    auto use = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<use_database_t>(*statement));
        return std::get<use_database_t>(*statement).database;
    };
    CHECK(use("USE shop") == "shop");
    CHECK(use("use `Shop`;") == "Shop");
    CHECK(use("USE pg.shop") == "pg.shop");
    CHECK(use("USE `my.bill`") == "my.bill");
    CHECK_FALSE(classify_protocol_statement("USE a.b.c").has_value());
    CHECK_FALSE(classify_protocol_statement("USE").has_value());
}

TEST_CASE("mysql protocol: SHOW VARIABLES and SHOW WARNINGS are recognised") {
    auto show = classify_protocol_statement("SHOW VARIABLES LIKE 'sql_mode'");
    REQUIRE(show.has_value());
    REQUIRE(std::holds_alternative<show_variables_t>(*show));
    CHECK(std::get<show_variables_t>(*show).like == "sql_mode");

    auto all = classify_protocol_statement("show session variables");
    REQUIRE(all.has_value());
    REQUIRE(std::holds_alternative<show_variables_t>(*all));
    CHECK_FALSE(std::get<show_variables_t>(*all).like.has_value());

    for (const char* sql : {"SHOW WARNINGS", "show warnings limit 10", "SHOW WARNINGS LIMIT 0, 5;"}) {
        INFO(sql);
        auto warnings = classify_protocol_statement(sql);
        REQUIRE(warnings.has_value());
        CHECK(std::holds_alternative<show_warnings_t>(*warnings));
    }
}

// ─── The answers ───────────────────────────────────────────────────────────────

TEST_CASE("mysql protocol: variable values agree with the handshake and the server") {
    auto* resource = std::pmr::new_delete_resource();
    auto chunk = answer_rows(resource,
                             "SELECT @@version, @@version_comment, @@character_set_client, @@collation_connection, "
                             "@@autocommit, @@max_allowed_packet, @@wait_timeout, @@character_set_results, "
                             "@@transaction_isolation, @@sql_mode");
    REQUIRE(chunk.size() == 1);
    CHECK(text_cell(chunk, 0) == SERVER_VERSION);
    CHECK(text_cell(chunk, 1) == "OtterStax");
    CHECK(text_cell(chunk, 2) == SERVER_CHARSET);
    CHECK(text_cell(chunk, 3) == SERVER_COLLATION);
    CHECK(chunk.data[4].type().type() == components::types::logical_type::BIGINT);
    CHECK(chunk.data[4].data<int64_t>()[0] == 1);
    CHECK(chunk.data[5].data<int64_t>()[0] == MAX_ALLOWED_PACKET);
    CHECK(chunk.data[6].data<int64_t>()[0] == 600); // the connection's read timeout
    CHECK(chunk.data[7].is_null(0));
    CHECK(text_cell(chunk, 8) == "REPEATABLE-READ");
    // No PIPES_AS_CONCAT: the engine has no `||` for strings.
    CHECK(text_cell(chunk, 9) == "STRICT_TRANS_TABLES");

    auto wire = over_the_wire(chunk);
    REQUIRE(wire.names.size() == 10);
    CHECK(wire.names[0] == "@@version");
    CHECK(wire.types[4] == static_cast<uint8_t>(field_type::MYSQL_TYPE_LONGLONG));
    REQUIRE(wire.rows.size() == 1);
    CHECK(wire.rows[0][0] == std::string{SERVER_VERSION});
    CHECK(wire.rows[0][4] == "1");
    CHECK(wire.rows[0][5] == std::to_string(MAX_ALLOWED_PACKET));
    CHECK_FALSE(wire.rows[0][7].has_value()); // NULL
}

TEST_CASE("mysql protocol: every variable Connector/J reads at connect is answered") {
    auto* resource = std::pmr::new_delete_resource();
    auto chunk = answer_rows(resource, kConnectorJ);
    REQUIRE(chunk.size() == 1);
    auto wire = over_the_wire(chunk);
    REQUIRE(wire.names.size() == 19);
    CHECK(wire.names[0] == "auto_increment_increment");
    CHECK(wire.names[18] == "wait_timeout");
}

TEST_CASE("mysql protocol: the session functions and LIMIT 0") {
    auto* resource = std::pmr::new_delete_resource();
    auto functions = over_the_wire(answer_rows(resource, "SELECT DATABASE(), USER(), CURRENT_USER, CONNECTION_ID()"));
    REQUIRE(functions.rows.size() == 1);
    CHECK_FALSE(functions.rows[0][0].has_value()); // no USE yet
    CHECK(functions.rows[0][1] == "alice@10.0.0.5");
    CHECK(functions.rows[0][2] == "alice@%");
    CHECK(functions.rows[0][3] == "7");

    auto none = over_the_wire(answer_rows(resource, "SELECT @@version_comment LIMIT 0"));
    CHECK(none.names == std::vector<std::string>{"@@version_comment"});
    CHECK(none.rows.empty());
}

TEST_CASE("mysql protocol: an unknown variable is ER_UNKNOWN_SYSTEM_VARIABLE") {
    auto* resource = std::pmr::new_delete_resource();
    // query_cache_size went away in MySQL 8.0, as it does on a 9.x server.
    auto statement = classify_protocol_statement("SELECT @@version, @@query_cache_size");
    REQUIRE(statement.has_value());
    auto answer = answer_protocol_statement(resource, *statement, context());
    REQUIRE(std::holds_alternative<protocol_refusal_t>(answer));
    CHECK(std::get<protocol_refusal_t>(answer).code == mysql_error::ER_UNKNOWN_SYSTEM_VARIABLE);
    CHECK(std::get<protocol_refusal_t>(answer).message == "Unknown system variable 'query_cache_size'");
}

TEST_CASE("mysql protocol: SHOW VARIABLES filters by LIKE and sorts by name") {
    auto* resource = std::pmr::new_delete_resource();
    auto charset = over_the_wire(answer_rows(resource, "SHOW VARIABLES LIKE 'character\\_set\\_%'"));
    CHECK(charset.names == std::vector<std::string>{"Variable_name", "Value"});
    REQUIRE(charset.rows.size() == 6);
    CHECK(charset.rows[0][0] == "character_set_client");
    CHECK(charset.rows[0][1] == "utf8mb4");
    CHECK(charset.rows[3][0] == "character_set_results");
    CHECK(charset.rows[3][1] == ""); // a NULL value is spelled empty
    CHECK(charset.rows[5][0] == "character_set_system");
    CHECK(charset.rows[5][1] == "utf8mb3");

    auto timeouts = over_the_wire(answer_rows(resource, "SHOW GLOBAL VARIABLES LIKE '%TIMEOUT'"));
    REQUIRE(timeouts.rows.size() == 5);
    CHECK(timeouts.rows[0][0] == "innodb_lock_wait_timeout");
    CHECK(timeouts.rows[0][1] == "50");
    CHECK(timeouts.rows[1][0] == "interactive_timeout");
    CHECK(timeouts.rows[2][0] == "net_read_timeout");
    CHECK(timeouts.rows[2][1] == "30");
    CHECK(timeouts.rows[3][0] == "net_write_timeout");
    CHECK(timeouts.rows[3][1] == "60");
    CHECK(timeouts.rows[4][0] == "wait_timeout");
    CHECK(timeouts.rows[4][1] == "600");

    auto one = over_the_wire(answer_rows(resource, "SHOW VARIABLES LIKE 'lower_case_table_names'"));
    REQUIRE(one.rows.size() == 1);
    CHECK(one.rows[0][1] == "1");

    CHECK(over_the_wire(answer_rows(resource, "SHOW VARIABLES LIKE 'no_such_%'")).rows.empty());
    CHECK(over_the_wire(answer_rows(resource, "SHOW VARIABLES")).rows.size() == 38);
}

TEST_CASE("mysql protocol: SHOW WARNINGS is the empty list") {
    auto* resource = std::pmr::new_delete_resource();
    auto warnings = over_the_wire(answer_rows(resource, "SHOW WARNINGS"));
    CHECK(warnings.names == std::vector<std::string>{"Level", "Code", "Message"});
    CHECK(warnings.rows.empty());
}

TEST_CASE("mysql protocol: @@autocommit, @@time_zone and DATABASE() answer what the engine accepted") {
    auto* resource = std::pmr::new_delete_resource();
    auto set = context();
    set.autocommit = false;
    set.time_zone = "+03:00";
    set.database = "shop";
    auto statement = classify_protocol_statement("SELECT @@autocommit, @@session.time_zone, DATABASE()");
    REQUIRE(statement.has_value());
    auto answer = answer_protocol_statement(resource, *statement, set);
    REQUIRE(std::holds_alternative<components::vector::data_chunk_t>(answer));
    auto wire = over_the_wire(std::get<components::vector::data_chunk_t>(answer));
    REQUIRE(wire.rows.size() == 1);
    CHECK(wire.rows[0][0] == "0");
    CHECK(wire.rows[0][1] == "+03:00");
    CHECK(wire.rows[0][2] == "shop");
}

// The SQLSTATE of every errno the frontend sends is MySQL 8.4's own
// (share/messages_to_clients.txt; an errno without one is HY000): a client
// that classifies by SQLSTATE (JDBC's SQLSyntaxErrorException for 42000,
// SQLNonTransientConnectionException for 08S01) reads what MySQL would make it.
TEST_CASE("mysql protocol: an ERR packet carries MySQL's SQLSTATE of its errno") {
    struct state_case_t {
        mysql_error code;
        const char* state;
    };
    for (const auto& [code, state] : {state_case_t{mysql_error::ER_CON_COUNT_ERROR, "08004"},
                                      state_case_t{mysql_error::ER_OUT_OF_RESOURCES, "HY000"},
                                      state_case_t{mysql_error::ER_HANDSHAKE_ERROR, "08S01"},
                                      state_case_t{mysql_error::ER_DBACCESS_DENIED_ERROR, "42000"},
                                      state_case_t{mysql_error::ER_ACCESS_DENIED_ERROR, "28000"},
                                      state_case_t{mysql_error::ER_UNKNOWN_COM_ERROR, "08S01"},
                                      state_case_t{mysql_error::ER_BAD_DB_ERROR, "42000"},
                                      state_case_t{mysql_error::ER_DB_CREATE_EXISTS, "HY000"},
                                      state_case_t{mysql_error::ER_DB_DROP_EXISTS, "HY000"},
                                      state_case_t{mysql_error::ER_TABLE_EXISTS_ERROR, "42S01"},
                                      state_case_t{mysql_error::ER_PARSE_ERROR, "42000"},
                                      state_case_t{mysql_error::ER_EMPTY_QUERY, "42000"},
                                      state_case_t{mysql_error::ER_UNKNOWN_ERROR, "HY000"},
                                      state_case_t{mysql_error::ER_UNKNOWN_TABLE, "42S02"},
                                      state_case_t{mysql_error::ER_WRONG_VALUE_COUNT_ON_ROW, "21S01"},
                                      state_case_t{mysql_error::ER_TABLEACCESS_DENIED_ERROR, "42000"},
                                      state_case_t{mysql_error::ER_NO_SUCH_TABLE, "42S02"},
                                      state_case_t{mysql_error::ER_SYNTAX_ERROR, "42000"},
                                      state_case_t{mysql_error::ER_PACKET_TOO_LARGE, "08S01"},
                                      state_case_t{mysql_error::ER_NET_READ_ERROR, "08S01"},
                                      state_case_t{mysql_error::ER_UNKNOWN_SYSTEM_VARIABLE, "HY000"},
                                      state_case_t{mysql_error::ER_NOT_SUPPORTED_YET, "42000"},
                                      state_case_t{mysql_error::ER_UNKNOWN_STMT_HANDLER, "HY000"},
                                      state_case_t{mysql_error::ER_NOT_SUPPORTED_AUTH_MODE, "08004"},
                                      state_case_t{mysql_error::ER_COLLATION_CHARSET_MISMATCH, "42000"},
                                      state_case_t{mysql_error::ER_MALFORMED_PACKET, "HY000"},
                                      state_case_t{mysql_error::ER_SEQUENCE_ERROR, "HY000"},
                                      state_case_t{mysql_error::ER_QUERY_TIMEOUT, "HY000"},
                                      state_case_t{mysql_error::ER_PROTOCOL_ERROR, "HY000"}}) {
        INFO(static_cast<int>(code));
        packet_writer w;
        const auto packet = build_error(w, 1, code, "m");
        packet_reader r(packet);
        r.skip_bytes(4);
        REQUIRE(r.read_uint8() == 0xFF);
        CHECK(r.read_uint16() == static_cast<uint16_t>(code));
        REQUIRE(r.read_uint8() == '#');
        std::string sqlstate;
        for (int i = 0; i < 5; ++i) {
            sqlstate.push_back(static_cast<char>(r.read_uint8()));
        }
        CHECK(sqlstate == state);
    }
}

namespace {
    std::optional<std::string> substituted(std::string_view sql) {
        auto out = substitute_session_values(sql, context());
        if (!out) {
            return std::nullopt;
        }
        if (auto* refusal = std::get_if<protocol_refusal_t>(&*out)) {
            FAIL("refused: " << refusal->message);
        }
        return std::get<std::string>(*out);
    }
} // namespace

// Django's MySQL backend, once per connection (django/db/backends/mysql/base.py, mysql_server_data).
TEST_CASE("mysql protocol: a SELECT mixing variables with engine expressions gets their values") {
    constexpr const char* django = "SELECT VERSION(), @@sql_mode, @@default_storage_engine, @@sql_auto_is_null, "
                                   "@@lower_case_table_names, CONVERT_TZ('2001-01-01 01:00:00', 'UTC', 'UTC') IS NOT "
                                   "NULL";
    // Not the frontend's to answer whole: CONVERT_TZ is the engine's.
    CHECK_FALSE(classify_protocol_statement(django).has_value());
    CHECK(substituted(django) ==
          "SELECT '9.5.0' AS `VERSION()`, 'STRICT_TRANS_TABLES' AS `@@sql_mode`, 'InnoDB' AS "
          "`@@default_storage_engine`, 0 AS `@@sql_auto_is_null`, 1 AS `@@lower_case_table_names`, "
          "CONVERT_TZ('2001-01-01 01:00:00', 'UTC', 'UTC') IS NOT NULL");

    // An alias is kept, an item inside an expression gets none, a scope is read.
    CHECK(substituted("SELECT @@session.autocommit AS ac, 1 + @@auto_increment_offset, DATABASE() FROM t LIMIT 1") ==
          "SELECT 1 AS ac, 1 + 1, NULL AS `DATABASE()` FROM t LIMIT 1");
    CHECK(substituted("SELECT id FROM t WHERE owner = USER()") == "SELECT id FROM t WHERE owner = 'alice@10.0.0.5'");
    CHECK(substituted("SELECT CONNECTION_ID(), x") == "SELECT 7 AS `CONNECTION_ID()`, x");
    // A quote and a backslash in a value are MySQL-escaped.
    protocol_context_t odd = context();
    odd.database = "it's\\db";
    const auto escaped = substitute_session_values("SELECT DATABASE(), 1", odd);
    REQUIRE(escaped.has_value());
    CHECK(std::get<std::string>(*escaped) == "SELECT 'it''s\\\\db' AS `DATABASE()`, 1");
}

TEST_CASE("mysql protocol: a text reading no variable is left alone") {
    for (const char* sql : {"SELECT 1", "SELECT id FROM t", "INSERT INTO t VALUES (1)", "UPDATE t SET x = 1",
                            "SELECT s.version() FROM t", "SELECT version FROM t", "SELECT '@@sql_mode'",
                            "SELECT `@@sql_mode` FROM t"}) {
        INFO(sql);
        CHECK_FALSE(substitute_session_values(sql, context()).has_value());
    }
}

TEST_CASE("mysql protocol: a mixed SELECT of an unknown variable is ER_UNKNOWN_SYSTEM_VARIABLE") {
    const auto out = substitute_session_values("SELECT @@no_such_variable, 1 + 1", context());
    REQUIRE(out.has_value());
    const auto* refusal = std::get_if<protocol_refusal_t>(&*out);
    REQUIRE(refusal != nullptr);
    CHECK(refusal->code == mysql_error::ER_UNKNOWN_SYSTEM_VARIABLE);
    CHECK(refusal->message == "Unknown system variable 'no_such_variable'");
}

TEST_CASE("mysql protocol: the storage engine and sql_auto_is_null are answered") {
    auto* resource = std::pmr::new_delete_resource();
    auto rows = over_the_wire(answer_rows(resource, "SELECT @@default_storage_engine, @@sql_auto_is_null"));
    REQUIRE(rows.rows.size() == 1);
    CHECK(rows.rows[0] == std::vector<std::optional<std::string>>{"InnoDB", "0"});
}

// wait_timeout is the connection's idle timeout, the frontend's: never sent to the engine, clamped as MySQL clamps
// it, applied with the rest of its SET.
TEST_CASE("mysql protocol: SET wait_timeout is the frontend's") {
    const auto set_of = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        return std::get<set_variables_t>(*statement);
    };
    for (const auto& [sql, seconds] : std::vector<std::pair<const char*, uint64_t>>{
             {"SET wait_timeout = 100", 100},
             {"SET SESSION wait_timeout = 5", 5},
             {"SET @@session.wait_timeout = 60", 60},
             {"SET @@wait_timeout := 7", 7},
             {"SET wait_timeout = DEFAULT", 0}, // the server's
             {"SET wait_timeout = 0", 1},       // clamped to 1 .. 31536000
             {"SET wait_timeout = -5", 1},
             {"SET wait_timeout = 99999999999", 31536000},
             {"SET wait_timeout = 1, wait_timeout = 2", 2}}) {
        const auto set = set_of(sql);
        INFO(sql);
        CHECK_FALSE(set.refusal.has_value());
        CHECK(set.settings.empty());
        REQUIRE(set.wait_timeout.has_value());
        CHECK(*set.wait_timeout == seconds);
    }
    // With other assignments: they go to the engine, wait_timeout does not.
    const auto mixed = set_of("SET wait_timeout = 30, autocommit = 0");
    REQUIRE(mixed.settings.size() == 1);
    CHECK(engine_setting_statement(mixed.settings[0]) == "SET autocommit = 'off'");
    CHECK(mixed.wait_timeout == uint64_t{30});
    // No integer: MySQL's 1232, nothing applied.
    for (const char* sql : {"SET wait_timeout = 'abc'", "SET wait_timeout = 1.5", "SET wait_timeout = ON"}) {
        const auto set = set_of(sql);
        INFO(sql);
        REQUIRE(set.refusal.has_value());
        CHECK(set.refusal->code == mysql_error::ER_WRONG_TYPE_FOR_VAR);
    }
    // A server-wide one is refused whole, as every SET GLOBAL.
    CHECK(set_of("SET GLOBAL wait_timeout = 10").refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);
}

TEST_CASE("mysql protocol: driver housekeeping variables are the frontend's") {
    const auto set_of = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        return std::get<set_variables_t>(*statement);
    };
    // What the server already does: accepted, nothing for the engine.
    for (const char* sql : {"SET sql_select_limit = DEFAULT",
                            "SET SQL_SELECT_LIMIT=18446744073709551615",
                            "SET sql_auto_is_null = 0",
                            "SET @@session.sql_auto_is_null = OFF",
                            "SET foreign_key_checks = 1",
                            "SET unique_checks = ON",
                            "SET net_read_timeout = 30",
                            "SET SESSION net_write_timeout = 60",
                            "SET innodb_lock_wait_timeout = 50",
                            "SET sql_mode = 'STRICT_TRANS_TABLES'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ENGINE_SUBSTITUTION'",
                            "SET sql_mode = 'strict_all_tables'",
                            "SET sql_mode = 'TRADITIONAL'",
                            "SET sql_mode = DEFAULT"}) {
        const auto set = set_of(sql);
        INFO(sql);
        CHECK_FALSE(set.refusal.has_value());
        CHECK(set.settings.empty());
    }
    // Mixed: the tolerated part is dropped, the rest is the engine's one SET.
    const auto mixed = set_of("SET net_write_timeout = 60, autocommit = 0, sql_select_limit = DEFAULT");
    CHECK_FALSE(mixed.refusal.has_value());
    REQUIRE(mixed.settings.size() == 1);
    CHECK(engine_setting_statement(mixed.settings[0]) == "SET autocommit = 'off'");
    // A value that is not what the server does: refused whole, naming the variable.
    for (const char* sql : {"SET sql_auto_is_null = 1",
                            "SET foreign_key_checks = 0",
                            "SET net_read_timeout = 600",
                            "SET net_write_timeout = 600",
                            "SET innodb_lock_wait_timeout = 60",
                            "SET sql_mode = ''",
                            "SET sql_mode = 'NO_ENGINE_SUBSTITUTION'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,ANSI_QUOTES'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,PIPES_AS_CONCAT'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO'",
                            "SET sql_mode = 'STRICT_TRANS_TABLES,NOT_A_MODE'",
                            "SET sql_mode = 'ANSI'"}) {
        const auto set = set_of(sql);
        INFO(sql);
        REQUIRE(set.refusal.has_value());
        CHECK(set.refusal->code == mysql_error::ER_NOT_SUPPORTED_YET);
    }
    CHECK(set_of("SET sql_mode = 'ANSI_QUOTES'").refusal->message.find("ANSI_QUOTES") != std::string::npos);
    CHECK(set_of("SET sql_mode = 'STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO'")
              .refusal->message.find("NO_AUTO_VALUE_ON_ZERO") != std::string::npos);
    // A timeout that is no integer: MySQL's 1232.
    CHECK(set_of("SET net_write_timeout = 'abc'").refusal->code == mysql_error::ER_WRONG_TYPE_FOR_VAR);
    // Server-wide forms stay refused whole.
    CHECK(set_of("SET GLOBAL sql_mode = 'STRICT_TRANS_TABLES'").refusal->message ==
          "server-wide settings are not changed by a client");
}

TEST_CASE("mysql protocol: tolerated variables read back the server's value") {
    auto* resource = std::pmr::new_delete_resource();
    auto ctx = context();
    auto statement = classify_protocol_statement(
        "SELECT @@net_write_timeout, @@net_read_timeout, @@innodb_lock_wait_timeout, @@foreign_key_checks, "
        "@@unique_checks, @@sql_select_limit");
    REQUIRE(statement.has_value());
    auto answer = answer_protocol_statement(resource, *statement, ctx);
    REQUIRE(std::holds_alternative<components::vector::data_chunk_t>(answer));
    auto rows = over_the_wire(std::get<components::vector::data_chunk_t>(answer));
    REQUIRE(rows.rows.size() == 1);
    CHECK(rows.rows[0] == std::vector<std::optional<std::string>>{"60", "30", "50", "1", "1",
                                                                   "18446744073709551615"});
}

TEST_CASE("mysql protocol: @@wait_timeout is the connection's and @@interactive_timeout the server's") {
    auto* resource = std::pmr::new_delete_resource();
    auto ctx = context();
    ctx.wait_timeout = std::chrono::seconds(5);
    ctx.interactive_timeout = std::chrono::seconds(28800);
    auto statement = classify_protocol_statement("SELECT @@wait_timeout, @@interactive_timeout");
    REQUIRE(statement.has_value());
    auto answer = answer_protocol_statement(resource, *statement, ctx);
    REQUIRE(std::holds_alternative<components::vector::data_chunk_t>(answer));
    auto rows = over_the_wire(std::get<components::vector::data_chunk_t>(answer));
    REQUIRE(rows.rows.size() == 1);
    CHECK(rows.rows[0] == std::vector<std::optional<std::string>>{"5", "28800"});
}

// SHOW CREATE TABLE (SQLAlchemy's MySQL reflection): one to three name parts, folded, a COM_QUERY text only.
TEST_CASE("mysql protocol: SHOW CREATE TABLE") {
    const auto name_of = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<show_create_table_t>(*statement));
        return std::get<show_create_table_t>(*statement).name;
    };
    using parts = std::vector<std::string>;
    CHECK(name_of("SHOW CREATE TABLE items") == parts{"items"});
    CHECK(name_of("show create table `Public`.`Items`;") == parts{"public", "items"});
    CHECK(name_of("SHOW CREATE TABLE my.bill.orders") == parts{"my", "bill", "orders"});
    CHECK_FALSE(classify_protocol_statement("SHOW CREATE TABLE a.b.c.d").has_value());
    CHECK_FALSE(classify_protocol_statement("SHOW CREATE TABLE").has_value());
    CHECK_FALSE(classify_protocol_statement("SHOW CREATE TABLE t", true).has_value()); // a prepare is the engine's

    using LT = components::types::logical_type;
    auto decimal = components::types::complex_logical_type::create_decimal(std::pmr::new_delete_resource(), 9, 2);
    REQUIRE_FALSE(decimal.has_error());
    CHECK(mysql_type_name(decimal.value()) == "decimal(9,2)");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::BOOLEAN}) == "tinyint(1)");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::UBIGINT}) == "bigint unsigned");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::TIMESTAMP}) == "datetime(6)");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::TIMESTAMP_TZ}) == "timestamp(6)");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::TEXT}) == "text");
    CHECK(mysql_type_name(components::types::complex_logical_type{LT::INTERVAL}) == "text");

    std::vector<create_table_column_t> columns;
    columns.push_back({"id", components::types::complex_logical_type{LT::BIGINT}, true});
    columns.push_back({"na`me", components::types::complex_logical_type{LT::TEXT}, false});
    CHECK(create_table_text("t", columns, {"id"}) ==
          "CREATE TABLE `t` (\n"
          "  `id` bigint NOT NULL,\n"
          "  `na``me` text,\n"
          "  PRIMARY KEY (`id`)\n"
          ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin");
    CHECK(create_table_text("t", {columns[1]}, {}) ==
          "CREATE TABLE `t` (\n  `na``me` text\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin");
}

// MySQL's DDL spelling in CREATE / ALTER TABLE (mysql_ddl_form, inside to_engine_text): storage and display options
// dropped, MySQL's type names written as the engine's, what the engine has nothing for refused with its reason.
TEST_CASE("mysql protocol: MySQL DDL written in the engine's spelling") {
    const auto squeezed = [](std::string text) {
        std::string out;
        for (char c : text) {
            if (c == ' ' && (out.empty() || out.back() == ' ' || out.back() == '(')) {
                continue;
            }
            if ((c == ',' || c == ')' || c == ';' || c == '\n') && !out.empty() && out.back() == ' ') {
                out.pop_back();
            }
            out.push_back(c);
        }
        while (!out.empty() && out.back() == ' ') {
            out.pop_back();
        }
        return out;
    };
    const auto ddl = [&](const char* sql) { return squeezed(engine_text(sql).sql); };
    // SQLAlchemy's create_all.
    CHECK(ddl("CREATE TABLE sa_book (\n\tid INTEGER NOT NULL, \n\ttitle LONGTEXT NOT NULL, \n\tpublished DATETIME, "
              "\n\tin_stock BOOL, \n\tPRIMARY KEY (id)\n)ENGINE=InnoDB DEFAULT CHARSET=utf8mb4") ==
          "CREATE TABLE sa_book (\n\tid INTEGER NOT NULL,\n\ttitle text NOT NULL,\n\tpublished timestamp,\n\tin_stock "
          "BOOL,\n\tPRIMARY KEY (id)\n)");
    // Django's: datetime(6), tinyint(1) as a bool, display widths, a column COMMENT and CHARACTER SET.
    CHECK(ddl("CREATE TABLE `t` (`d` datetime(6) NULL, `b` tinyint(1) NOT NULL, `n` int(11), `m` mediumint, "
              "`c` varchar(5) CHARACTER SET utf8mb4 COMMENT 'x', `comment` text) ENGINE = InnoDB COMMENT = 'tbl' "
              "COLLATE = utf8mb4_bin;") ==
          "CREATE TABLE \"t\" (\"d\" timestamp NULL, \"b\" boolean NOT NULL, \"n\" int, \"m\" integer, \"c\" "
          "varchar(5), \"comment\" text);");
    CHECK(ddl("ALTER TABLE `t` ADD COLUMN `x` longtext NULL") == "ALTER TABLE \"t\" ADD COLUMN \"x\" text NULL");
    CHECK(ddl("ALTER TABLE t MODIFY d datetime(6)") == "ALTER TABLE t MODIFY d timestamp");
    // Text that only looks like it stays: a column named datetime, a decimal's (p, s), a literal.
    CHECK(ddl("CREATE TABLE t (datetime int, p decimal(9,2) DEFAULT 'longtext')") ==
          "CREATE TABLE t (datetime int, p decimal(9,2) DEFAULT 'longtext')");
    CHECK(ddl("SELECT datetime FROM t") == "SELECT datetime FROM t");
    // Refused with the reason.
    CHECK(refusal_of("CREATE TABLE t (id bigint AUTO_INCREMENT PRIMARY KEY)").code == mysql_error::ER_NOT_SUPPORTED_YET);
    CHECK(refusal_of("CREATE TABLE t (id int) DEFAULT CHARSET=latin1").message.find("latin1") != std::string::npos);
    CHECK(refusal_of("CREATE TABLE t (id int) COLLATE=utf8mb4_general_ci").code == mysql_error::ER_NOT_SUPPORTED_YET);
    CHECK(refusal_of("CREATE TABLE t (c text CHARACTER SET latin1)").code == mysql_error::ER_NOT_SUPPORTED_YET);
}

// The catalog statements the MySQL dialects send: DESCRIBE / SHOW COLUMNS, SHOW TABLES, SHOW DATABASES.
TEST_CASE("mysql protocol: the catalog statements") {
    const auto statement = [](const char* sql) {
        auto classified = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(classified.has_value());
        return *classified;
    };
    using parts = std::vector<std::string>;
    auto describe = std::get<describe_table_t>(statement("DESCRIBE `public`.`sa_book`"));
    CHECK(describe.name == parts{"public", "sa_book"});
    CHECK_FALSE(describe.full);
    CHECK(std::get<describe_table_t>(statement("desc t")).name == parts{"t"});
    describe = std::get<describe_table_t>(statement("SHOW FULL COLUMNS FROM t FROM db"));
    CHECK(describe.name == parts{"db", "t"});
    CHECK(describe.full);
    CHECK_FALSE(classify_protocol_statement("DESCRIBE SELECT 1").has_value());
    CHECK_FALSE(classify_protocol_statement("SHOW COLUMNS FROM t LIKE 'a%'").has_value());

    auto tables = std::get<show_tables_t>(statement("SHOW FULL TABLES FROM `public`"));
    CHECK(tables.full);
    CHECK(tables.from == std::optional<std::string>{"public"});
    tables = std::get<show_tables_t>(statement("show tables like 'sa\\_%'"));
    CHECK_FALSE(tables.full);
    CHECK(tables.like == std::optional<std::string>{"sa\\_%"});
    CHECK_FALSE(classify_protocol_statement("SHOW TABLES WHERE x = 1").has_value());
    CHECK(std::holds_alternative<show_databases_t>(statement("SHOW SCHEMAS")));
    CHECK(std::get<show_databases_t>(statement("SHOW DATABASES LIKE 'p%'")).like == std::optional<std::string>{"p%"});
    CHECK(std::holds_alternative<show_variables_t>(statement("SHOW SESSION VARIABLES"))); // still the variables
    CHECK(mysql_like("Sa_Book", "sa\\_%"));
    CHECK_FALSE(mysql_like("saxbook", "sa\\_%"));

    using LT = components::types::logical_type;
    std::vector<create_table_column_t> columns;
    columns.push_back({"id", components::types::complex_logical_type{LT::BIGINT}, true});
    columns.push_back({"title", components::types::complex_logical_type{LT::TEXT}, false});
    const auto rows = describe_rows(columns, {"id"}, false);
    CHECK(rows.names == parts{"Field", "Type", "Null", "Key", "Default", "Extra"});
    using row_t = std::vector<std::optional<std::string>>;
    REQUIRE(rows.rows.size() == 2);
    CHECK(rows.rows[0] == row_t{"id", "bigint", "NO", "PRI", std::nullopt, ""});
    CHECK(rows.rows[1] == row_t{"title", "text", "YES", "", std::nullopt, ""});
    const auto full = describe_rows(columns, {}, true);
    CHECK(full.names.size() == 9);
    CHECK(full.rows[1][2] == std::optional<std::string>{"utf8mb4_bin"});
    CHECK(full.rows[0][2] == std::nullopt);
}

TEST_CASE("mysql protocol: driver compatibility — isolation levels, SQL_SELECT_LIMIT, CONCAT sql_mode") {
    const auto set_of = [](const char* sql) {
        auto statement = classify_protocol_statement(sql);
        INFO(sql);
        REQUIRE(statement.has_value());
        REQUIRE(std::holds_alternative<set_variables_t>(*statement));
        return std::get<set_variables_t>(*statement);
    };

    // Isolation levels at or below the engine's repeatable read are accepted and dropped.
    for (const char* sql : {"SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
                            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
                            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ"}) {
        const auto set = set_of(sql);
        INFO(sql);
        CHECK_FALSE(set.refusal.has_value());
        CHECK(set.settings.empty());
    }
    CHECK(set_of("SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE").refusal->code ==
          mysql_error::ER_NOT_SUPPORTED_YET);

    // SQL_SELECT_LIMIT is implemented, not merely accepted.
    CHECK(set_of("SET SQL_SELECT_LIMIT = 10").sql_select_limit == std::optional<std::optional<uint64_t>>{10});
    CHECK(set_of("SET @@session.sql_select_limit = DEFAULT").sql_select_limit ==
          std::optional<std::optional<uint64_t>>{std::in_place, std::nullopt});
    CHECK(set_of("SET sql_select_limit = 'abc'").refusal->code == mysql_error::ER_WRONG_TYPE_FOR_VAR);
    CHECK(set_of("SET SQL_SELECT_LIMIT = 000000000000000000005").sql_select_limit ==
          std::optional<std::optional<uint64_t>>{uint64_t{5}});
    CHECK(set_of("SET SQL_SELECT_LIMIT = 18446744073709551615").sql_select_limit ==
          std::optional<std::optional<uint64_t>>{std::numeric_limits<uint64_t>::max()});
    CHECK(set_of("SET SQL_SELECT_LIMIT = 18446744073709551616").sql_select_limit ==
          std::optional<std::optional<uint64_t>>{std::in_place, std::nullopt});
    CHECK(set_of("SET SQL_SELECT_LIMIT = 99999999999999999999").sql_select_limit ==
          std::optional<std::optional<uint64_t>>{std::in_place, std::nullopt});
    {
        auto* resource = std::pmr::new_delete_resource();
        auto ctx = context();
        ctx.sql_select_limit = 10;
        auto statement = classify_protocol_statement("SELECT @@sql_select_limit, @@transaction_isolation");
        REQUIRE(statement.has_value());
        auto answer = answer_protocol_statement(resource, *statement, ctx);
        REQUIRE(std::holds_alternative<components::vector::data_chunk_t>(answer));
        auto rows = over_the_wire(std::get<components::vector::data_chunk_t>(answer));
        REQUIRE(rows.rows.size() == 1);
        CHECK(rows.rows[0] == std::vector<std::optional<std::string>>{"10", "REPEATABLE-READ"});
    }

    // CONCAT(@@sql_mode, …) is evaluated in the frontend and then checked by the allowlist.
    CHECK_FALSE(set_of("SET sql_mode = concat(@@sql_mode, ',STRICT_ALL_TABLES')").refusal.has_value());
    CHECK_FALSE(set_of("SET sql_mode = CONCAT(@@sql_mode, ',NO_ZERO_DATE', ',NO_ENGINE_SUBSTITUTION')")
                    .refusal.has_value());
    const auto bad = set_of("SET sql_mode = concat(@@sql_mode, ',NO_AUTO_VALUE_ON_ZERO')");
    REQUIRE(bad.refusal.has_value());
    CHECK(bad.refusal->message.find("NO_AUTO_VALUE_ON_ZERO") != std::string::npos);
}
