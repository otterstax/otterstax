# SPDX-License-Identifier: Apache-2.0
# Copyright 2025-2026  OtterStax

"""A filtered metric — SUM(CASE WHEN … THEN … ELSE 0 END), FILTER (WHERE …) — is ONE aggregate statement
of the backend (otterbrix/federation/CLAUDE.md, "Offer"), checked on ClickHouse through system.query_log:
the statement OtterStax sent holds the CASE and answered one row per group, not the table's rows.
Results equal the same metric computed by the engine (a CASE the dialect cannot say: cbrt).
"""

import argparse
import sys
import time
import uuid

import clickhouse_driver
import psycopg2

import config

CLICKHOUSE = dict(host=config.CH_DOCKER_HOST, port=config.CH_PORT, user="chuser", password="chpassword",
                  database=config.CH_DATABASE)
# A name of this run's own: the query log still holds an earlier run's statements.
TABLE = f"pc_orders_{uuid.uuid4().hex[:8]}"
REMOTE = f"{config.CH_ALIAS}.{config.CH_DATABASE}.{TABLE}"
ROWS = [(i, "paid" if i % 3 else "refunded", i % 7, float(i % 97), round((i % 97) / 100.0, 2))
        for i in range(1, 1001)]


class PushedCaseTest:
    def __init__(self, local=False):
        self.host = config.get_host(local)
        self.pg = None
        self.ch = None

    def assert_equal(self, actual, expected, msg=""):
        if actual != expected:
            raise AssertionError(f"expected {expected!r}, got {actual!r}. {msg}")

    def rows(self, sql):
        with self.pg.cursor() as cur:
            cur.execute(sql)
            return [tuple(r) for r in cur.fetchall()]

    def statements_since(self, started, needle):
        """This table's ClickHouse statements since `started` whose text holds `needle`: (query, result_rows).
        The log is the whole server's: without the table name an earlier test's CASE is counted too."""
        self.ch.execute("SYSTEM FLUSH LOGS")
        return self.ch.execute(
            "SELECT query, result_rows FROM system.query_log WHERE type = 'QueryFinish' "
            "AND event_time >= toDateTime(%(t)s) AND query ILIKE %(n)s AND query LIKE %(table)s "
            "AND query NOT ILIKE '%%system.query_log%%'",
            {"t": int(started), "n": f"%{needle}%", "table": f"%`{TABLE}`%"})

    def setup(self):
        self.ch = clickhouse_driver.Client(**CLICKHOUSE)
        self.ch.execute(f"DROP TABLE IF EXISTS {TABLE}")
        self.ch.execute(f"CREATE TABLE {TABLE} (id Int64, status String, grp Int64, amount Float64, "
                        "price Decimal(10, 2)) ENGINE = MergeTree ORDER BY id")
        self.ch.execute(f"INSERT INTO {TABLE} (id, status, grp, amount, price) VALUES", ROWS)
        self.pg = psycopg2.connect(host=self.host, port=config.PG_PORT, user="testuser", password="testpass",
                                   dbname="local")
        self.pg.autocommit = True
        self.rows(f"SELECT count(*) FROM {REMOTE}")  # registers the table (created after startup)

    def cleanup(self):
        try:
            if self.pg is not None:
                self.pg.close()
        finally:
            if self.ch is not None:
                self.ch.execute(f"DROP TABLE IF EXISTS {TABLE}")
                self.ch.disconnect()

    def expected(self):
        sums = {}
        for _, status, grp, amount, _price in ROWS:
            sums[grp] = sums.get(grp, 0.0) + (amount if status == "paid" else 0.0)
        return sorted(sums.items())

    def test_filtered_metric_is_one_aggregate_statement(self):
        """SUM(CASE …) GROUP BY reaches ClickHouse as one statement answering one row per group."""
        started = time.time() - 1
        got = self.rows(f"SELECT grp, SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) AS paid "
                        f"FROM {REMOTE} GROUP BY grp ORDER BY grp")
        self.assert_equal([(g, round(float(p), 6)) for g, p in got],
                          [(g, round(p, 6)) for g, p in self.expected()])
        sent = self.statements_since(started, "CASE WHEN")
        if len(sent) != 1:
            raise AssertionError(f"expected one CASE statement on ClickHouse, got {sent!r}")
        self.assert_equal(sent[0][1], 7, "result rows = groups, not table rows")
        print(f"  filtered metric pushed: 1 statement, {sent[0][1]} rows (table has {len(ROWS)}) ✓")

    def test_filter_clause_is_pushed_as_case(self):
        """COUNT(*) FILTER (WHERE …) reaches ClickHouse as COUNT(CASE WHEN … THEN 1 END)."""
        started = time.time() - 1
        got = self.rows(f"SELECT COUNT(*) FILTER (WHERE status = 'paid') FROM {REMOTE}")
        self.assert_equal(int(got[0][0]), sum(1 for r in ROWS if r[1] == "paid"))
        # ClickHouse gets COUNT(…) FILTER as COUNT(CASE WHEN …): a narrower needle than the previous test's SUM(CASE …),
        # so its statement (within the same second) is not counted again.
        self.assert_equal(len(self.statements_since(started, "COUNT(CASE WHEN")), 1)
        print("  FILTER pushed as CASE ✓")

    def test_unpushable_case_matches(self):
        """A CASE the dialect cannot say is computed by the engine with the same answer."""
        got = self.rows(f"SELECT SUM(CASE WHEN cbrt(amount) >= 0 AND status = 'paid' THEN amount ELSE 0 END) "
                        f"FROM {REMOTE}")
        self.assert_equal(round(float(got[0][0]), 6), round(sum(p for _, p in self.expected()), 6))
        print("  engine path equal ✓")

    def test_decimal_float_case_is_one_statement(self):
        """Decimal and Float branches are written with the common type the validator gives them (no NO_COMMON_TYPE)."""
        started = time.time() - 1
        got = self.rows(f"SELECT SUM(CASE WHEN status = 'paid' THEN price ELSE 0e0 END) FROM {REMOTE}")
        paid = sum(price for _, status, _, _, price in ROWS if status == "paid")
        self.assert_equal(round(float(got[0][0]), 2), round(paid, 2))
        # The common type the validator gives the branches: the push writes CAST(price AS Nullable(Float64)).
        sent = self.statements_since(started, "CAST(`price` AS Nullable(Float64))")
        if len(sent) != 1:
            raise AssertionError(f"expected one Decimal/Float CASE statement on ClickHouse, got {sent!r}")
        print("  Decimal / Float CASE pushed ✓")

    def run_all_tests(self):
        try:
            self.setup()
            self.test_filtered_metric_is_one_aggregate_statement()
            self.test_filter_clause_is_pushed_as_case()
            self.test_unpushable_case_matches()
            self.test_decimal_float_case_is_one_statement()
        finally:
            self.cleanup()


def main_test():
    parser = argparse.ArgumentParser(description="CASE pushdown (filtered metrics)")
    parser.add_argument("--local", action="store_true", help="Use local host (127.0.0.1) instead of test-otterstax")
    args = parser.parse_args()
    try:
        PushedCaseTest(local=args.local).run_all_tests()
    except Exception as e:
        print(f"\033[91m❌ TEST FAILED - CASE pushdown: {e}\033[0m")
        import traceback
        traceback.print_exc()
        return 1
    print("\033[92m✅ ALL TESTS PASSED - CASE pushdown\033[0m")
    return 0


if __name__ == "__main__":
    sys.exit(main_test())
