# SPDX-License-Identifier: Apache-2.0
# Copyright 2025-2026  OtterStax

"""Live E2E differential test for SQL function pushdown (#898) across
PostgreSQL 15, MariaDB, and ClickHouse 23.8.

Creates identical test tables on:
  - local otterbrix engine (reference oracle),
  - PostgreSQL (products.public.fn_pushdown_t),
  - MariaDB (campaigns.db1.fn_pushdown_t),
  - ClickHouse (ch_alias.ch_db.fn_pushdown_t),

and verifies for every category of functions:
  1. Result equivalence against the local otterbrix table (exact or math.isclose).
  2. EXPLAIN confirms pushdown when the dialect supports equivalent semantics,
     and confirms fallback to the otterbrix engine when rejected with unimplemented_yet.
"""

import argparse
import datetime
from decimal import Decimal
import math
import sys

import clickhouse_driver
import psycopg2
import pymysql

import config

POSTGRES = dict(host="postgres1", port=5432, user="pguser", password="pgpassword", dbname="pgdb")
MARIADB = dict(host="mariadb1", port=3306, user="user1", password="password1", database="db1")
CLICKHOUSE = dict(
    host=config.CH_DOCKER_HOST,
    port=config.CH_PORT,
    user="chuser",
    password="chpassword",
    database=config.CH_DATABASE,
)

PG_TABLE = "products.public.fn_pushdown_t"
MY_TABLE = "campaigns.db1.fn_pushdown_t"
CH_TABLE = f"{config.CH_ALIAS}.{config.CH_DATABASE}.fn_pushdown_t"
LOCAL_TABLE = "fn_pushdown_ref"

# Columns: id, s, n, d, flag, dt (DATE), ts (TIMESTAMP without TZ), tstz (TIMESTAMPTZ),
# dec (DECIMAL(10, 2)). The new values are non-NULL in every row so the differential never
# trips on them; tstz names one UTC instant on every backend (each setup reads the naive
# strings in UTC) and dec carries the rounding ties (2.5, -2.5) and edges (0.05, 3.45).
ROWS = [
    (1, "alpha", 12, 2.5, True, "2024-01-15", "2024-01-15 10:30:00", "2024-01-15 10:30:00", "2.50"),
    (2, "  ab  ", -7, -2.5, False, "2024-02-20", "2024-02-20 08:15:45", "2024-02-20 08:15:45", "-2.50"),
    (3, "привет", 0, 3.75, True, "2024-03-25", "2024-03-25 23:59:59", "2024-03-25 23:59:59", "0.05"),
    (4, "aba", 8, 1.25, None, "2024-11-11", "2024-11-11 00:00:01", "2024-11-11 00:00:01", "3.45"),
    (5, None, 5, 4.0, False, "2024-06-30", "2024-06-30 12:00:00", "2024-06-30 12:00:00", "123.46"),
]


def setup_backends():
    with psycopg2.connect(**POSTGRES) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            # The engine and the backend agents read every temporal value in UTC: pin the
            # session zone so the naive tstz strings land on the same UTC instant everywhere.
            cur.execute("SET TimeZone = 'UTC';")
            cur.execute("DROP TABLE IF EXISTS public.fn_pushdown_t;")
            cur.execute(
                """
                CREATE TABLE public.fn_pushdown_t (
                    id BIGINT PRIMARY KEY,
                    s TEXT,
                    n BIGINT,
                    d DOUBLE PRECISION,
                    flag BOOLEAN,
                    dt DATE,
                    ts TIMESTAMP,
                    tstz TIMESTAMPTZ,
                    dec_val NUMERIC(10, 2)
                );
                """
            )
            for row in ROWS:
                cur.execute(
                    "INSERT INTO public.fn_pushdown_t (id, s, n, d, flag, dt, ts, tstz, dec_val) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);",
                    row,
                )

    conn = pymysql.connect(**MARIADB, autocommit=True)
    try:
        with conn.cursor() as cur:
            # A MariaDB TIMESTAMP stores UTC: the session reads and the backend agents
            # write the naive tstz strings in UTC, so the instants match every backend.
            cur.execute("SET time_zone = '+00:00';")
            cur.execute("DROP TABLE IF EXISTS fn_pushdown_t;")
            cur.execute(
                """
                CREATE TABLE fn_pushdown_t (
                    id BIGINT PRIMARY KEY,
                    s VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
                    n BIGINT,
                    d DOUBLE,
                    flag BOOLEAN,
                    dt DATE,
                    ts DATETIME,
                    tstz TIMESTAMP NULL DEFAULT NULL,
                    dec_val DECIMAL(10, 2)
                );
                """
            )
            for row in ROWS:
                cur.execute(
                    "INSERT INTO fn_pushdown_t (id, s, n, d, flag, dt, ts, tstz, dec_val) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);",
                    row,
                )
    finally:
        conn.close()

    ch = clickhouse_driver.Client(**CLICKHOUSE)
    ch.execute("DROP TABLE IF EXISTS fn_pushdown_t;")
    ch.execute(
        """
        CREATE TABLE fn_pushdown_t (
            id Int64,
            s Nullable(String),
            n Int64,
            d Float64,
            flag Nullable(Bool),
            dt Date,
            ts DateTime,
            tstz DateTime,
            dec_val Decimal(10, 2)
        ) ENGINE = MergeTree() ORDER BY id;
        """
    )
    ch_rows = [
        (
            r[0],
            r[1],
            r[2],
            r[3],
            r[4],
            datetime.date.fromisoformat(r[5]),
            datetime.datetime.fromisoformat(r[6]),
            datetime.datetime.fromisoformat(r[7]),
            Decimal(r[8]),
        )
        for r in ROWS
    ]
    ch.execute("INSERT INTO fn_pushdown_t (id, s, n, d, flag, dt, ts, tstz, dec_val) VALUES", ch_rows)


def setup_local(cur):
    cur.execute(f"DROP TABLE IF EXISTS {LOCAL_TABLE};")
    cur.execute(
        f"""
        CREATE TABLE {LOCAL_TABLE} (
            id BIGINT,
            s TEXT,
            n BIGINT,
            d DOUBLE,
            flag BOOLEAN,
            dt DATE,
            ts TIMESTAMP,
            tstz TIMESTAMPTZ,
            dec_val DECIMAL(10, 2)
        );
        """
    )
    for row in ROWS:
        s_sql = "NULL" if row[1] is None else f"'{row[1]}'"
        f_sql = "NULL" if row[4] is None else ("TRUE" if row[4] else "FALSE")
        # The session's place reads the naive tstz strings in UTC, the same instant the
        # backends store; dec_val goes in as text so the engine parses it exactly.
        cur.execute(
            f"INSERT INTO {LOCAL_TABLE} (id, s, n, d, flag, dt, ts, tstz, dec_val) "
            f"VALUES ({row[0]}, {s_sql}, {row[2]}, {row[3]}, {f_sql}, '{row[5]}', '{row[6]}', '{row[7]}', '{row[8]}');"
        )


def values_equal(a, b):
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return bool(a) == bool(b)
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(float(a), float(b), rel_tol=1e-6, abs_tol=1e-6)
    return str(a) == str(b)


def rows_equal(expected, actual):
    if len(expected) != len(actual):
        return False
    for r1, r2 in zip(expected, actual):
        if len(r1) != len(r2):
            return False
        for c1, c2 in zip(r1, r2):
            if not values_equal(c1, c2):
                return False
    return True


def fetch_all(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def explain_text(cur, sql):
    cur.execute("EXPLAIN " + sql)
    return "\n".join(str(r[0]) for r in cur.fetchall())


def check_differential(cur, label, expr, table_map, ordered=True):
    order_clause = " ORDER BY id" if ordered else ""
    ref_sql = f"SELECT {expr} FROM {LOCAL_TABLE}{order_clause};"
    ref_rows = fetch_all(cur, ref_sql)

    for dialect, table in table_map.items():
        sql = f"SELECT {expr} FROM {table}{order_clause};"
        got_rows = fetch_all(cur, sql)
        if not rows_equal(ref_rows, got_rows):
            raise AssertionError(
                f"[{label}] mismatch on {dialect}:\n  SQL: {sql}\n  expected (otterbrix): {ref_rows}\n  got ({dialect}): {got_rows}"
            )
    print(f"  OK: {label}")


def check_explain_contains(cur, label, sql, expected_substr, should_contain=True):
    plan = explain_text(cur, sql)
    found = (expected_substr in plan) if should_contain else (expected_substr.lower() in plan.lower())
    if found != should_contain:
        verb = "contain" if should_contain else "NOT contain"
        raise AssertionError(
            f"[EXPLAIN {label}] expected plan to {verb} {expected_substr!r}, got:\n{plan}"
        )
    print(f"  EXPLAIN OK: {label}")


def check_empty_set(cur, label, expr, table_map):
    # An aggregate over WHERE FALSE: the reference is the same one-row answer everywhere.
    ref_rows = fetch_all(cur, f"SELECT {expr} FROM {LOCAL_TABLE} WHERE FALSE;")
    for dialect, table in table_map.items():
        got_rows = fetch_all(cur, f"SELECT {expr} FROM {table} WHERE FALSE;")
        if not rows_equal(ref_rows, got_rows):
            raise AssertionError(
                f"[{label}] mismatch on {dialect}:\n  SQL: SELECT {expr} FROM {table} WHERE FALSE;\n"
                f"  expected (otterbrix): {ref_rows}\n  got ({dialect}): {got_rows}"
            )
    print(f"  OK: {label}")


def run_tests(host, port):
    setup_backends()
    conn = psycopg2.connect(host=host, port=port, user="testuser", password="testpass", dbname="local")
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            setup_local(cur)

            all_tables = {"pg": PG_TABLE, "mysql": MY_TABLE, "ch": CH_TABLE}

            # 1. String functions across all 3 dialects (pushed or fallback)
            for label, expr in [
                ("octet_length", "id, octet_length(s)"),
                ("bit_length", "id, bit_length(s)"),
                ("replace", "id, replace(s, 'a', 'z')"),
                ("reverse", "id, reverse(s)"),
                ("btrim_1arg", "id, btrim(s)"),
                ("ltrim_1arg", "id, ltrim(s)"),
                ("rtrim_1arg", "id, rtrim(s)"),
                ("btrim_2arg", "id, btrim(s, ' a')"),
                ("md5", "id, md5(s)"),
                ("concat_null_skip", "id, concat(s, NULL, '_end')"),
                ("concat_ws", "id, concat_ws('-', s, NULL, 'z')"),
                ("textcat_op", "id, s || '_x'"),
                ("repeat", "id, repeat('ab', 3)"),
                ("left_pos", "id, left(s, 2)"),
                ("right_pos", "id, right(s, 2)"),
                ("left_neg", "id, left(s, -1)"),
                ("right_neg", "id, right(s, -1)"),
                ("strpos", "id, strpos(s, 'b')"),
                ("starts_with", "id, starts_with(s, 'a')"),
                ("initcap", "id, initcap(s)"),
                ("lpad", "id, lpad(s, 8, '.')"),
                ("rpad", "id, rpad(s, 8, '.')"),
                ("translate", "id, translate(s, 'ab', 'xy')"),
                ("overlay", "id, overlay(s PLACING 'XX' FROM 2 FOR 2)"),
                ("split_part", "id, split_part('a,b,c', ',', 2)"),
                ("ascii", "id, ascii(s)"),
                ("chr", "id, chr(65)"),
                ("to_hex", "id, to_hex(n)"),
                ("to_oct_fallback", "id, to_oct(n)"),
                ("to_bin_fallback", "id, to_bin(n)"),
                ("unistr_fallback", "id, unistr('a\\0042')"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # 2. Math functions (pushed and fallback)
            for label, expr in [
                ("abs", "id, abs(n)"),
                ("power", "id, power(2.0, 3.0)"),
                ("ceil", "id, ceil(d)"),
                ("ceiling", "id, ceiling(d)"),
                ("floor", "id, floor(d)"),
                ("round_double_fallback", "id, round(d)"),
                ("trunc_1arg", "id, trunc(d)"),
                ("sign", "id, sign(n)"),
                ("mod", "id, mod(n, 3)"),
                ("div_int", "id, div(n, 2)"),
                ("exp", "id, exp(1.0)"),
                ("ln", "id, ln(2.0)"),
                ("log10", "id, log10(100.0)"),
                ("log_2arg", "id, log(2.0, 8.0)"),
                ("pi", "id, pi()"),
                ("degrees", "id, degrees(1.0)"),
                ("radians", "id, radians(90.0)"),
                ("gcd", "id, gcd(n, 8)"),
                ("lcm", "id, lcm(n, 8)"),
                ("erf", "id, erf(0.5)"),
                ("erfc", "id, erfc(0.5)"),
                ("gamma", "id, gamma(5.0)"),
                ("lgamma", "id, lgamma(5.0)"),
                ("sin_cos_tan", "id, sin(0.5), cos(0.5), tan(0.5)"),
                ("cot", "id, cot(1.0)"),
                ("sind_cosd", "id, sind(30.0), cosd(90.0)"),
                ("sinh_cosh_tanh", "id, sinh(0.5), cosh(0.5), tanh(0.5)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # 3. Comparison functions
            for label, expr in [
                ("boolean_test", "id, flag IS TRUE, flag IS NOT TRUE, flag IS FALSE, flag IS UNKNOWN"),
                ("is_distinct_from", "id, s IS DISTINCT FROM 'alpha'"),
                ("num_nonnulls_nulls", "id, num_nonnulls(s, flag), num_nulls(s, flag)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # 4. Aggregates (ordered=False)
            for label, expr in [
                ("var_pop", "var_pop(d)"),
                ("var_samp", "var_samp(d)"),
                ("variance", "variance(d)"),
                ("stddev_pop", "stddev_pop(d)"),
                ("stddev_samp", "stddev_samp(d)"),
                ("stddev", "stddev(d)"),
                ("bool_and_or", "bool_and(flag), bool_or(flag)"),
                ("bit_agg", "bit_and(n), bit_or(n), bit_xor(n)"),
                ("covar_corr_regr", "covar_pop(d, d), corr(d, d), regr_count(d, d)"),
                ("any_value_fallback", "any_value(s)"),
                ("same_output_name", "count(*), count(DISTINCT n), count(flag)"),
                ("filter_count", "count(*) FILTER (WHERE n > 0), count(DISTINCT flag) FILTER (WHERE n > 0)"),
                ("filter_null_condition", "count(*) FILTER (WHERE flag), sum(n) FILTER (WHERE flag)"),
                ("filter_avg", "avg(d) FILTER (WHERE n > 0), avg(dec_val) FILTER (WHERE n > 0)"),
                ("filter_no_match", "count(*) FILTER (WHERE n > 99), sum(n) FILTER (WHERE n > 99), min(s) FILTER (WHERE n > 99)"),
            ]:
                check_differential(cur, label, expr, all_tables, ordered=False)

            # Array functions: ClickHouse pushes its rewritten array functions; MariaDB and
            # PostgreSQL top-level LIST projections stay with the engine (pg_to_chunk does
            # not yet decode PG array OIDs as LIST).
            for label, expr in [
                ("array_append", "id, array_append(ARRAY[n, 2], n)"),
                ("array_prepend", "id, array_prepend(10, ARRAY[n, 2])"),
                ("array_cat", "id, array_cat(ARRAY[n, 2], ARRAY[n, 4])"),
                ("array_reverse", "id, array_reverse(ARRAY[n, 1, 2])"),
                ("array_construct", "id, ARRAY[1, 2, 3]"),
                ("array_remove", "id, array_remove(ARRAY[1, 2, 3, 2], 2)"),
                ("array_replace", "id, array_replace(ARRAY[1, 2, 3], 2, 9)"),
                ("trim_array", "id, trim_array(ARRAY[1, 2, 3, 4], 2)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # Scalar array answers read back from PostgreSQL as well: pg pushes
            # cardinality / array_length / array_to_string, array_reverse falls back there
            for label, expr in [
                ("cardinality", "id, cardinality(ARRAY[n, 2])"),
                ("array_length", "id, array_length(ARRAY[n, 2], 1)"),
                ("array_to_string", "id, array_to_string(ARRAY[s, 'x'], '-')"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # Datetime & formatting: PostgreSQL pushes these, MariaDB and ClickHouse stay
            # with the engine; date_part refuses a timestamptz operand even on pg
            for label, expr in [
                ("make_date", "id, make_date(2024, 1, 15)"),
                ("make_time", "id, make_time(10, 30, 0.0)"),
                ("make_timestamp", "id, make_timestamp(2024, 1, 15, 10, 30, 0.0)"),
                ("date_part_of_date", "id, date_part('year', dt)"),
                ("date_part_of_timestamptz", "id, date_part('year', tstz)"),
                ("to_char_date", "id, to_char(dt, 'YYYY-MM-DD')"),
                ("to_date", "id, to_date('2024-01-15', 'YYYY-MM-DD')"),
                ("isfinite_date", "id, isfinite(dt)"),
                ("overlaps_dates", "id, (dt, ts) OVERLAPS (dt, ts)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # FILTER per group: a group without a matching row answers NULL (count 0)
            grouped = (
                "SELECT flag, count(*) FILTER (WHERE n > 6), sum(n) FILTER (WHERE n > 6), max(d) FILTER (WHERE n > 6) "
                "FROM {} GROUP BY flag ORDER BY flag;"
            )
            expected = fetch_all(cur, grouped.format(LOCAL_TABLE))
            for dialect, table in all_tables.items():
                got = fetch_all(cur, grouped.format(table))
                if not rows_equal(expected, got):
                    raise AssertionError(f"[filter_grouped] {dialect}: expected {expected}, got {got}")
            print("  OK: filter_grouped")
            check_explain_contains(
                cur, "PG FILTER pushed", f"SELECT count(*) FILTER (WHERE n > 0) FROM {PG_TABLE};", "COUNT(*) FILTER (WHERE ", True
            )
            for dialect, table in (("MySQL", MY_TABLE), ("CH", CH_TABLE)):
                check_explain_contains(
                    cur, f"{dialect} FILTER rewritten to CASE", f"SELECT sum(n) FILTER (WHERE n > 0) FROM {table};", "SUM(CASE WHEN ", True
                )

            # DECIMAL products are exact, s1 + s2 fraction digits
            for label, expr in [
                ("decimal_product", "id, dec_val * dec_val"),
                ("decimal_product_int", "id, dec_val * 3"),
                ("decimal_product_bigint", "id, dec_val * n"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # A DECIMAL quotient is truncated at the operands' scale; a plain fraction is a DECIMAL
            for label, expr in [
                ("decimal_quotient", "id, dec_val / 3.0"),
                ("decimal_quotient_int", "id, n / 3.0"),
                ("decimal_mod", "id, dec_val % 0.7"),
                ("double_vs_fraction", "id, d * 0.30000000000000004, d > 2.4"),
            ]:
                check_differential(cur, label, expr, all_tables)
            check_differential(cur, "decimal_quotient_sum", "sum(dec_val / 0.7)", all_tables, ordered=False)

            # Catalog functions read otterbrix's catalog, so only pg_size_pretty may travel
            for label, expr in [
                ("pg_size_pretty", "id, pg_size_pretty(n * 1000000)"),
                ("pg_typeof_fallback", "id, pg_typeof(n)"),
                ("to_regclass_fallback", "id, to_regclass('no_such_relation')"),
            ]:
                check_differential(cur, label, expr, all_tables)
            check_explain_contains(
                cur, "PG pg_size_pretty pushed", f"SELECT id, pg_size_pretty(n) FROM {PG_TABLE};", "PG_SIZE_PRETTY(", True
            )
            check_explain_contains(
                cur, "MySQL pg_size_pretty fallback", f"SELECT id, pg_size_pretty(n) FROM {MY_TABLE};", "PG_SIZE_PRETTY(", False
            )

            # DECIMAL round/trunc: half away from zero on pg/mysql, trunc toward zero;
            # ClickHouse refuses round (ties to even) and takes only trunc
            for label, expr in [
                ("round_decimal", "id, round(dec_val)"),
                ("round_decimal_1", "id, round(dec_val, 1)"),
            ]:
                check_differential(cur, label, expr, {"pg": PG_TABLE, "mysql": MY_TABLE})
            for label, expr in [
                ("trunc_decimal", "id, trunc(dec_val)"),
                ("trunc_decimal_1", "id, trunc(dec_val, 1)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # RegExp: pushed to PostgreSQL only, MySQL/CH compute in the engine
            for label, expr in [
                ("regexp_like", "id, regexp_like(s, 'a')"),
                ("regexp_count", "id, regexp_count(s, 'a')"),
                ("regexp_replace", "id, regexp_replace(s, 'a', 'z')"),
                ("regexp_substr", "id, regexp_substr(s, 'a.')"),
            ]:
                check_differential(cur, label, expr, {"pg": PG_TABLE})

            # Edge cases: NULL-averse concat, the default trim set (spaces only), the
            # empty repeat; non-pg sides compute the refusals in the engine
            for label, expr in [
                ("concat_all_null", "id, concat(NULL, NULL)"),
                ("btrim_default_spares_tab", "id, btrim(chr(9) || ' x ' || chr(9))"),
                ("repeat_negative_count", "id, repeat('ab', -1)"),
            ]:
                check_differential(cur, label, expr, all_tables)

            # Aggregates over an empty set answer NULL; ClickHouse answers its own
            # defaults there (sum 0, avg nan), so it stays out
            check_empty_set(cur, "empty_aggs", "sum(n), min(n), max(n), avg(n)", {"pg": PG_TABLE, "mysql": MY_TABLE})
            # string_agg is pushed to pg only; the others compute the same NULL in the engine
            check_empty_set(cur, "empty_string_agg_pg", "string_agg(s, ',')", {"pg": PG_TABLE})

            # 5. EXPLAIN checks: verify real pushdown vs engine fallback
            check_explain_contains(
                cur, "MySQL concat -> CONCAT_WS", f"SELECT concat(s, '_x') FROM {MY_TABLE};", "CONCAT_WS(", True
            )
            check_explain_contains(
                cur, "MySQL variance -> VAR_SAMP", f"SELECT variance(d) FROM {MY_TABLE};", "VAR_SAMP(", True
            )
            check_explain_contains(
                cur, "CH md5 -> lower(hex(MD5(", f"SELECT md5(s) FROM {CH_TABLE};", "lower(hex(MD5(", True
            )
            check_explain_contains(
                cur, "PG btrim 2-arg pushed", f"SELECT btrim(s, ' a') FROM {PG_TABLE};", "BTRIM(", True
            )
            check_explain_contains(
                cur, "MySQL btrim 2-arg fallback", f"SELECT btrim(s, ' a') FROM {MY_TABLE};", "TRIM(", False
            )
            check_explain_contains(
                cur, "PG round(double) fallback", f"SELECT round(d) FROM {PG_TABLE};", "ROUND(", False
            )
            check_explain_contains(
                cur, "PG to_oct fallback", f"SELECT to_oct(n) FROM {PG_TABLE};", "TO_OCT(", False
            )
            check_explain_contains(
                cur, "PG initcap fallback", f"SELECT initcap(s) FROM {PG_TABLE};", "INITCAP(", False
            )
            check_explain_contains(
                cur, "PG sinh fallback", f"SELECT sinh(d) FROM {PG_TABLE};", "SINH(", False
            )
            check_explain_contains(
                cur, "CH btrim fallback", f"SELECT btrim(s) FROM {CH_TABLE};", "trimBoth(", False
            )
            check_explain_contains(
                cur, "CH right negative fallback", f"SELECT right(s, -1) FROM {CH_TABLE};", "rightUTF8(", False
            )
            check_explain_contains(
                cur, "CH gcd fallback", f"SELECT gcd(n, 8) FROM {CH_TABLE};", "gcd(", False
            )
            check_explain_contains(
                cur, "CH lcm fallback", f"SELECT lcm(n, 8) FROM {CH_TABLE};", "lcm(", False
            )

            # Array pushes and rewrites per sql_query_generator.cpp: PostgreSQL refuses
            # top-level LIST projections (stays with engine), while scalar array functions
            # over ARRAY[...] still push down to PostgreSQL.
            check_explain_contains(
                cur, "PG array_append fallback", f"SELECT id, array_append(ARRAY[n, 2], n) FROM {PG_TABLE};", "ARRAY_APPEND(", False
            )
            check_explain_contains(
                cur, "PG array_prepend fallback", f"SELECT id, array_prepend(10, ARRAY[n, 2]) FROM {PG_TABLE};", "ARRAY_PREPEND(", False
            )
            check_explain_contains(
                cur, "PG array literal fallback", f"SELECT id, ARRAY[1, 2, 3] FROM {PG_TABLE};", "ARRAY[1, 2, 3]", False
            )
            check_explain_contains(
                cur, "PG array_remove fallback", f"SELECT id, array_remove(ARRAY[1, 2, 3, 2], 2) FROM {PG_TABLE};", "ARRAY_REMOVE(", False
            )
            check_explain_contains(
                cur, "PG array_replace fallback", f"SELECT id, array_replace(ARRAY[1, 2, 3], 2, 9) FROM {PG_TABLE};", "ARRAY_REPLACE(", False
            )
            check_explain_contains(
                cur, "PG trim_array fallback", f"SELECT id, trim_array(ARRAY[1, 2, 3, 4], 2) FROM {PG_TABLE};", "TRIM_ARRAY(", False
            )
            check_explain_contains(
                cur, "PG cardinality pushed", f"SELECT id, cardinality(ARRAY[n, 2]) FROM {PG_TABLE};", "CARDINALITY(", True
            )
            check_explain_contains(
                cur, "PG array_length pushed", f"SELECT id, array_length(ARRAY[n, 2], 1) FROM {PG_TABLE};", "ARRAY_LENGTH(", True
            )
            check_explain_contains(
                cur, "PG array_to_string pushed", f"SELECT id, array_to_string(ARRAY[s, 'x'], '-') FROM {PG_TABLE};", "ARRAY_TO_STRING(", True
            )
            check_explain_contains(
                cur, "CH array_append rewritten to arrayPushBack", f"SELECT id, array_append(ARRAY[n, 2], n) FROM {CH_TABLE};", "arrayPushBack(", True
            )
            check_explain_contains(
                cur, "CH array_prepend rewritten to arrayPushFront", f"SELECT id, array_prepend(10, ARRAY[n, 2]) FROM {CH_TABLE};", "arrayPushFront(", True
            )
            check_explain_contains(
                cur, "CH array_cat rewritten to arrayConcat", f"SELECT id, array_cat(ARRAY[n, 2], ARRAY[n, 4]) FROM {CH_TABLE};", "arrayConcat(", True
            )
            check_explain_contains(
                cur, "CH array_reverse rewritten to arrayReverse", f"SELECT id, array_reverse(ARRAY[n, 1, 2]) FROM {CH_TABLE};", "arrayReverse(", True
            )
            check_explain_contains(
                cur, "CH cardinality rewritten to length", f"SELECT id, cardinality(ARRAY[n, 2]) FROM {CH_TABLE};", "length([", True
            )
            check_explain_contains(
                cur, "CH array literal pushed", f"SELECT id, ARRAY[1, 2, 3] FROM {CH_TABLE};", "[1, 2, 3]", True
            )
            check_explain_contains(
                cur, "MySQL array_append fallback", f"SELECT id, array_append(ARRAY[1, 2, 3], n) FROM {MY_TABLE};", "ARRAY_APPEND(", False
            )
            # Every other array spelling is empty for MySQL/CH: the block stays with the engine
            for label, sql, absent in [
                ("MySQL array_prepend fallback", f"SELECT id, array_prepend(10, ARRAY[1, 2, 3]) FROM {MY_TABLE};", "ARRAY_PREPEND("),
                ("MySQL array_cat fallback", f"SELECT id, array_cat(ARRAY[1, 2], ARRAY[3, 4]) FROM {MY_TABLE};", "ARRAY_CAT("),
                ("MySQL cardinality fallback", f"SELECT id, cardinality(ARRAY[1, 2, 3]) FROM {MY_TABLE};", "CARDINALITY("),
                ("MySQL array_length fallback", f"SELECT id, array_length(ARRAY[1, 2, 3], 1) FROM {MY_TABLE};", "ARRAY_LENGTH("),
                ("MySQL array_remove fallback", f"SELECT id, array_remove(ARRAY[1, 2, 3, 2], 2) FROM {MY_TABLE};", "ARRAY_REMOVE("),
                ("MySQL array_replace fallback", f"SELECT id, array_replace(ARRAY[1, 2, 3], 2, 9) FROM {MY_TABLE};", "ARRAY_REPLACE("),
                ("MySQL array_to_string fallback", f"SELECT id, array_to_string(ARRAY[1, 2, 3], '-') FROM {MY_TABLE};", "ARRAY_TO_STRING("),
                ("MySQL trim_array fallback", f"SELECT id, trim_array(ARRAY[1, 2, 3, 4], 2) FROM {MY_TABLE};", "TRIM_ARRAY("),
                ("CH array_length fallback", f"SELECT id, array_length(ARRAY[1, 2, 3], 1) FROM {CH_TABLE};", "ARRAY_LENGTH("),
                ("CH array_remove fallback", f"SELECT id, array_remove(ARRAY[1, 2, 3, 2], 2) FROM {CH_TABLE};", "ARRAY_REMOVE("),
                ("CH array_replace fallback", f"SELECT id, array_replace(ARRAY[1, 2, 3], 2, 9) FROM {CH_TABLE};", "ARRAY_REPLACE("),
                ("CH array_to_string fallback", f"SELECT id, array_to_string(ARRAY[1, 2, 3], '-') FROM {CH_TABLE};", "ARRAY_TO_STRING("),
                ("CH trim_array fallback", f"SELECT id, trim_array(ARRAY[1, 2, 3, 4], 2) FROM {CH_TABLE};", "TRIM_ARRAY("),
            ]:
                check_explain_contains(cur, label, sql, absent, False)

            # Datetime: PostgreSQL-only pushes; a timestamptz operand refuses even there
            check_explain_contains(
                cur, "PG make_date pushed", f"SELECT id, make_date(2024, 1, 15) FROM {PG_TABLE};", "MAKE_DATE(", True
            )
            check_explain_contains(
                cur, "PG make_timestamp pushed", f"SELECT id, make_timestamp(2024, 1, 15, 10, 30, 0.0) FROM {PG_TABLE};", "MAKE_TIMESTAMP(", True
            )
            check_explain_contains(
                cur, "PG to_char pushed", f"SELECT id, to_char(dt, 'YYYY-MM-DD') FROM {PG_TABLE};", "TO_CHAR(", True
            )
            check_explain_contains(
                cur, "PG date_part of a date pushed", f"SELECT id, date_part('year', dt) FROM {PG_TABLE};", "DATE_PART(", True
            )
            check_explain_contains(
                cur, "PG date_part of timestamptz fallback", f"SELECT id, date_part('year', tstz) FROM {PG_TABLE};", "DATE_PART(", False
            )
            check_explain_contains(
                cur, "PG overlaps pushed", f"SELECT id, (ts, ts) OVERLAPS (ts, ts) FROM {PG_TABLE};", ") OVERLAPS (", True
            )
            check_explain_contains(
                cur, "MySQL make_date fallback", f"SELECT id, make_date(2024, 1, 15) FROM {MY_TABLE};", "MAKE_DATE(", False
            )

            # DECIMAL round/trunc push on the exact types (the DOUBLE fallback is above)
            check_explain_contains(cur, "PG round of decimal pushed", f"SELECT id, round(dec_val) FROM {PG_TABLE};", "ROUND(", True)
            check_explain_contains(cur, "MySQL round of decimal pushed", f"SELECT id, round(dec_val) FROM {MY_TABLE};", "ROUND(", True)
            check_explain_contains(cur, "PG trunc of decimal pushed", f"SELECT id, trunc(dec_val) FROM {PG_TABLE};", "TRUNC(", True)
            check_explain_contains(
                cur, "MySQL trunc of decimal rewritten to TRUNCATE", f"SELECT id, trunc(dec_val) FROM {MY_TABLE};", "TRUNCATE(", True
            )
            check_explain_contains(cur, "CH trunc of decimal pushed", f"SELECT id, trunc(dec_val) FROM {CH_TABLE};", "trunc(", True)

            # RegExp: pushed to PostgreSQL only, MySQL/CH compute in the engine
            check_explain_contains(cur, "PG regexp_like pushed", f"SELECT id, regexp_like(s, 'a') FROM {PG_TABLE};", "REGEXP_LIKE(", True)
            check_explain_contains(cur, "PG regexp_count pushed", f"SELECT id, regexp_count(s, 'a') FROM {PG_TABLE};", "REGEXP_COUNT(", True)
            check_explain_contains(
                cur, "PG regexp_replace pushed", f"SELECT id, regexp_replace(s, 'a', 'z') FROM {PG_TABLE};", "REGEXP_REPLACE(", True
            )
            check_explain_contains(
                cur, "PG regexp_substr pushed", f"SELECT id, regexp_substr(s, 'a.') FROM {PG_TABLE};", "REGEXP_SUBSTR(", True
            )
            for label, sql, absent in [
                ("MySQL regexp_like fallback", f"SELECT id, regexp_like(s, 'a') FROM {MY_TABLE};", "REGEXP_LIKE("),
                ("MySQL regexp_count fallback", f"SELECT id, regexp_count(s, 'a') FROM {MY_TABLE};", "REGEXP_COUNT("),
                ("MySQL regexp_replace fallback", f"SELECT id, regexp_replace(s, 'a', 'z') FROM {MY_TABLE};", "REGEXP_REPLACE("),
                ("MySQL regexp_substr fallback", f"SELECT id, regexp_substr(s, 'a.') FROM {MY_TABLE};", "REGEXP_SUBSTR("),
                ("CH regexp_like fallback", f"SELECT id, regexp_like(s, 'a') FROM {CH_TABLE};", "REGEXP_LIKE("),
                ("CH regexp_count fallback", f"SELECT id, regexp_count(s, 'a') FROM {CH_TABLE};", "REGEXP_COUNT("),
                ("CH regexp_replace fallback", f"SELECT id, regexp_replace(s, 'a', 'z') FROM {CH_TABLE};", "REGEXP_REPLACE("),
                ("CH regexp_substr fallback", f"SELECT id, regexp_substr(s, 'a.') FROM {CH_TABLE};", "REGEXP_SUBSTR("),
            ]:
                check_explain_contains(cur, label, sql, absent, False)

            # Cleanup
            cur.execute(f"DROP TABLE IF EXISTS {LOCAL_TABLE};")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--local", action="store_true")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=config.PG_PORT)
    args = parser.parse_args()
    host = args.host or config.get_host(args.local)
    run_tests(host, args.port)
    print("ALL FUNCTION PUSHDOWN E2E TESTS PASSED!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
