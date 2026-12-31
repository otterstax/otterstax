# SPDX-License-Identifier: Apache-2.0
# Copyright 2025-2026  OtterStax

"""The exact SQL shapes the dbt_otterstax package emits, and the engine gaps it works around.

The package's macro overrides (examples/integration/dbt/dbt_otterstax/) run these shapes through the
PostgreSQL wire: the relation-cache query, a view replaced in place, a table built from a remote table
inside one transaction, an incremental delete+insert, a seed truncate replaced by DELETE. Each engine
gap is pinned as its exact refusal, so the pin fails (and is rewritten as a value check) when the
engine lands it.
"""

import argparse
import sys

import psycopg2

import config

PLACE = "local"
SCHEMA = "dbt_shapes"
REMOTE_MYSQL = "campaigns.db1.campaigns"
REMOTE_PG = "products.public.products"


class DbtShapesTest:
    def __init__(self, local=False):
        self.host = config.get_host(local)

    def assert_equal(self, actual, expected, msg=""):
        if actual != expected:
            raise AssertionError(f"expected {expected!r}, got {actual!r}. {msg}")

    def connect(self, autocommit=True):
        c = psycopg2.connect(host=self.host, port=config.PG_PORT, user="dbt", password="x", dbname=PLACE)
        c.autocommit = autocommit
        return c

    def run(self, sql, fetch=False):
        with self.connect() as c, c.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall() if fetch else None

    def expect_error(self, sql, needle):
        try:
            self.run(sql)
        except psycopg2.Error as e:
            text = str(e)
            if needle not in text:
                raise AssertionError(f"{sql!r}: expected {needle!r}, got {text!r}")
            return
        raise AssertionError(f"{sql!r}: expected a refusal containing {needle!r}, it succeeded")

    def setup(self):
        self.run(f"drop schema if exists {SCHEMA} cascade")
        self.run(f"create schema {SCHEMA}")
        # A remote table made after the server started is registered by its first SELECT; a view creation
        # that names it first does not discover it (the DDL path has no miss registration).
        self.run(f"select count(*) from {REMOTE_MYSQL}", fetch=True)
        self.run(f"select count(*) from {REMOTE_PG}", fetch=True)

    def cleanup(self):
        try:
            self.run(f"drop schema if exists {SCHEMA} cascade")
        except psycopg2.Error:
            pass

    def test_relation_cache_query(self):
        """dbt's relation cache: information_schema.tables, the type spelled table / view."""
        self.run(f"create table {SCHEMA}.cache_t (id bigint)")
        self.run(f"create or replace view {SCHEMA}.cache_v as (select campaign_id from {REMOTE_MYSQL})")
        rows = self.run(
            f"select '{PLACE}' as database, table_name as name, table_schema as schema, "
            "case when table_type = 'VIEW' then 'view' else 'table' end as type "
            f"from information_schema.tables where table_schema = '{SCHEMA}' order by table_name",
            fetch=True)
        self.assert_equal([(r[1], r[3]) for r in rows], [("cache_t", "table"), ("cache_v", "view")])
        print("  relation cache query ✓")

    def test_view_create_or_replace(self):
        """CREATE OR REPLACE VIEW over a remote table, twice (the second is a re-run)."""
        self.run(f"create or replace view {SCHEMA}.v as (select campaign_id, budget from {REMOTE_MYSQL})")
        self.run(f"create or replace view {SCHEMA}.v as (select campaign_id, budget from {REMOTE_MYSQL} "
                 "where budget > 0)")
        n = self.run(f"select count(*) from {SCHEMA}.v", fetch=True)[0][0]
        self.assert_equal(n > 0, True)
        print("  CREATE OR REPLACE VIEW ✓")

    def test_table_in_one_transaction(self):
        """Drop + CREATE TABLE + INSERT … SELECT from a remote table inside BEGIN … COMMIT."""
        self.run(f"create table {SCHEMA}.t (campaign_id bigint, budget double)")
        c = self.connect(autocommit=False)
        try:
            with c.cursor() as cur:
                cur.execute(f"drop table {SCHEMA}.t")
                cur.execute(f"create table {SCHEMA}.t (campaign_id bigint, budget double)")
                cur.execute(f"insert into {SCHEMA}.t select campaign_id, budget from {REMOTE_MYSQL}")
            c.commit()
        finally:
            c.close()
        n = self.run(f"select count(*) from {SCHEMA}.t", fetch=True)[0][0]
        self.assert_equal(n > 0, True)
        print("  table in one transaction ✓")

    def test_insert_select_constant_and_aggregate(self):
        """A bare literal and an aggregate from a remote table keep the target column's type."""
        self.run(f"create table {SCHEMA}.c (k text, n bigint)")
        self.run(f"insert into {SCHEMA}.c select 'x', count(*) from {REMOTE_MYSQL}")
        rows = self.run(f"select k, n from {SCHEMA}.c", fetch=True)
        self.assert_equal(len(rows), 1)
        self.assert_equal(rows[0][0], "x")
        self.assert_equal(rows[0][1] > 0, True)
        print("  insert select constant + aggregate ✓")

    def test_insert_select_double_to_int_matches_local(self):
        """A DOUBLE source into an INT target converts once, in the insert, not when the read's answer is held to its planned types."""
        self.run(f"create table {SCHEMA}.d (v double)")
        self.run(f"insert into {SCHEMA}.d select budget from {REMOTE_MYSQL}")
        self.run(f"create table {SCHEMA}.i_remote (v int)")
        self.run(f"insert into {SCHEMA}.i_remote select budget from {REMOTE_MYSQL}")
        self.run(f"create table {SCHEMA}.i_local (v int)")
        self.run(f"insert into {SCHEMA}.i_local select v from {SCHEMA}.d")
        remote = self.run(f"select v from {SCHEMA}.i_remote order by v", fetch=True)
        local = self.run(f"select v from {SCHEMA}.i_local order by v", fetch=True)
        self.assert_equal(remote, local, "remote DOUBLE -> INT differs from the local path")
        print("  insert select DOUBLE -> INT matches local ✓")

    def test_drop_create_rollback_keeps_the_old_table(self):
        self.run(f"create table {SCHEMA}.keep (id bigint)")
        self.run(f"insert into {SCHEMA}.keep values (1)")
        c = self.connect(autocommit=False)
        try:
            with c.cursor() as cur:
                cur.execute(f"drop table {SCHEMA}.keep")
                cur.execute(f"create table {SCHEMA}.keep (id bigint)")
                cur.execute(f"insert into {SCHEMA}.keep values (2)")
            c.rollback()
        finally:
            c.close()
        check = self.connect()
        try:
            with check.cursor() as cur:
                cur.execute(f"select count(*) from {SCHEMA}.keep")
                self.assert_equal(cur.fetchone()[0], 1)
        finally:
            check.close()
        print("  rolled-back drop+create keeps the old table ✓")

    def test_temporary_table_and_delete_using(self):
        c = self.connect()
        try:
            with c.cursor() as cur:
                # dbt-postgres make_temp_relation drops the schema: the temp table is unqualified.
                cur.execute("create temporary table tmp_src (campaign_id bigint)")
                cur.execute(f"create table {SCHEMA}.target (campaign_id bigint)")
                cur.execute(f"insert into {SCHEMA}.target values (1), (2)")
                cur.execute("insert into tmp_src values (2)")
                cur.execute(f"delete from {SCHEMA}.target using tmp_src "
                            f"where {SCHEMA}.target.campaign_id = tmp_src.campaign_id")
                cur.execute(f"insert into {SCHEMA}.target select campaign_id from tmp_src")
                cur.execute(f"select count(*) from {SCHEMA}.target")
                n = cur.fetchone()[0]
        finally:
            c.close()
        self.assert_equal(n, 2)
        print("  temporary table + DELETE … USING ✓")

    def test_case_when_test_wrapper(self):
        zero = self.run(
            "select count(*) as failures, "
            "case when count(*) != 0 then true else false end as should_warn, "
            "case when count(*) != 0 then true else false end as should_error "
            f"from (select * from {REMOTE_MYSQL} where campaign_id < 0) dbt_internal_test",
            fetch=True)[0]
        self.assert_equal(tuple(zero), (0, False, False))
        n = self.run(f"select count(*) from {REMOTE_MYSQL}", fetch=True)[0][0]
        some = self.run(
            "select count(*) as failures, "
            "case when count(*) != 0 then true else false end as should_warn, "
            "case when count(*) != 0 then true else false end as should_error "
            f"from (select * from {REMOTE_MYSQL}) dbt_internal_test",
            fetch=True)[0]
        self.assert_equal(tuple(some), (n, True, True))
        print("  CASE WHEN test wrapper ✓")

    def test_pinned_refusals(self):
        self.expect_error(f"create table {SCHEMA}.ctas as select 1", "CREATE TABLE AS is not supported yet")
        self.run(f"create table {SCHEMA}.rename_me (id bigint)")
        self.expect_error(f"alter table {SCHEMA}.rename_me rename to rename_me2",
                          "RENAME TO")
        self.expect_error(
            f"merge into {SCHEMA}.rename_me using {SCHEMA}.rename_me as s on false when matched then delete",
            'syntax error at or near "merge"')
        self.expect_error(f"truncate table {SCHEMA}.rename_me", "TRUNCATE is not supported")
        self.assert_equal(self.run("select 'a' || 'b'", fetch=True)[0][0], "ab")
        self.assert_equal(self.run(f"select count(*) != 0 as x from {REMOTE_MYSQL}", fetch=True)[0][0], True)
        self.expect_error(
            f"create view {SCHEMA}.vsub as select campaign_id from {REMOTE_MYSQL} "
            f"where campaign_id in (select campaign_id from {REMOTE_MYSQL})",
            "a view body containing a sub-query is not supported yet")
        print("  pinned refusals ✓")

    def run_all_tests(self):
        self.setup()
        try:
            self.test_relation_cache_query()
            self.test_view_create_or_replace()
            self.test_table_in_one_transaction()
            self.test_insert_select_constant_and_aggregate()
            self.test_insert_select_double_to_int_matches_local()
            self.test_drop_create_rollback_keeps_the_old_table()
            self.test_temporary_table_and_delete_using()
            self.test_case_when_test_wrapper()
            self.test_pinned_refusals()
        finally:
            self.cleanup()


def main_test():
    parser = argparse.ArgumentParser(description="dbt SQL shapes and pinned engine gaps")
    parser.add_argument("--local", action="store_true", help="Use local host (127.0.0.1) instead of test-otterstax")
    args = parser.parse_args()
    try:
        DbtShapesTest(local=args.local).run_all_tests()
    except Exception as e:
        print(f"\033[91m❌ TEST FAILED - dbt SQL shapes: {e}\033[0m")
        import traceback
        traceback.print_exc()
        return 1
    print("\033[92m✅ ALL TESTS PASSED - dbt SQL shapes\033[0m")
    return 0


if __name__ == "__main__":
    sys.exit(main_test())
