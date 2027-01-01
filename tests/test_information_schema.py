# SPDX-License-Identifier: Apache-2.0
# Copyright 2025-2026  OtterStax

"""information_schema.tables / .columns / .schemata answer on every session place, both wires — the
discovery semantic layers run (dbt catalog, Cube, Metabase sync, Superset introspection)."""

import argparse
import sys

import psycopg
import pymysql

from config import get_host, MYSQL_PORT, PG_PORT


class InformationSchemaTest:
    def __init__(self, local=False):
        self.host = get_host(local)

    def assert_true(self, cond, msg):
        if not cond:
            raise AssertionError(msg)

    def pg(self, place, sql):
        with psycopg.connect(host=self.host, port=PG_PORT, user="t", password="t", dbname=place,
                             autocommit=True) as c, c.cursor() as cur:
            cur.execute(sql)
            return [tuple(r) for r in cur.fetchall()]

    def test_tables_on_every_place(self):
        """tables answers from local, a connection and a connection's namespace."""
        for place, schema in (("products", "public"), ("products.public", "public"),
                              ("campaigns.db1", "db1"), ("chtest.chdb", "chdb")):
            rows = self.pg(place, f"SELECT table_name, table_type FROM information_schema.tables "
                                  f"WHERE table_schema = '{schema}' ORDER BY table_name")
            self.assert_true(rows, f"{place}: no table in {schema}")
            self.assert_true(all(t in ("BASE TABLE", "VIEW") for _, t in rows), f"{place}: {rows}")
        self.assert_true(self.pg("local", "SELECT count(*) FROM information_schema.tables")[0][0] > 0, "local")
        print("  tables on every place ✓")

    def test_dbt_catalog_shape(self):
        """tables joined with columns, as dbt's catalog query reads them."""
        rows = self.pg("products.public",
                       "SELECT t.table_name, c.column_name, c.data_type FROM information_schema.tables t "
                       "JOIN information_schema.columns c ON c.table_schema = t.table_schema AND "
                       "c.table_name = t.table_name WHERE t.table_schema = 'public' ORDER BY 1, c.ordinal_position")
        self.assert_true(any(r[0] == "products" for r in rows), f"dbt shape: {rows[:5]}")
        print("  dbt catalog shape ✓")

    def test_schemata(self):
        """schemata lists the connection's namespaces."""
        names = [r[0] for r in self.pg("products", "SELECT schema_name FROM information_schema.schemata")]
        self.assert_true("public" in names, f"schemata: {names}")
        print("  schemata ✓")

    def test_mysql_wire_database_shape(self):
        """Peewee's WHERE table_schema = DATABASE() over the MySQL wire."""
        c = pymysql.connect(host=self.host, port=MYSQL_PORT, user="t", password="t", database="campaigns.db1")
        try:
            with c.cursor() as cur:
                cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()")
                rows = cur.fetchall()
        finally:
            c.close()
        self.assert_true(rows, "MySQL wire: no table for DATABASE()")
        print("  MySQL wire DATABASE() ✓")

    def run_all_tests(self):
        self.test_tables_on_every_place()
        self.test_dbt_catalog_shape()
        self.test_schemata()
        self.test_mysql_wire_database_shape()


def main_test():
    parser = argparse.ArgumentParser(description="information_schema over both wires")
    parser.add_argument("--local", action="store_true", help="Use local host (127.0.0.1) instead of test-otterstax")
    args = parser.parse_args()
    try:
        InformationSchemaTest(local=args.local).run_all_tests()
    except Exception as e:
        print(f"\033[91m❌ TEST FAILED - information_schema: {e}\033[0m")
        import traceback
        traceback.print_exc()
        return 1
    print("\033[92m✅ ALL TESTS PASSED - information_schema\033[0m")
    return 0


if __name__ == "__main__":
    sys.exit(main_test())
