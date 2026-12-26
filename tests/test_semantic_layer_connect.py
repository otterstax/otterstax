# SPDX-License-Identifier: Apache-2.0
# Copyright 2025-2026  OtterStax

"""What semantic layers and poolers send at connect, over the PostgreSQL wire (port 8817).

  * statement_timeout / lock_timeout / idle_in_transaction_session_timeout are the frontend's:
    SET / SHOW / RESET, inside a block (ROLLBACK undoes, COMMIT keeps), SET LOCAL, and in the
    StartupMessage's options (PgJDBC's `options=-c statement_timeout=…`) — never the engine's.
  * A SET outside the allowlist is still refused and still fails an open block.
"""

import argparse
import sys

import psycopg

from config import get_host, PG_PORT


class SemanticLayerConnectTest:
    def __init__(self, local=False):
        self.host = get_host(local)

    def assert_equal(self, actual, expected, msg=""):
        if actual != expected:
            raise AssertionError(f"expected {expected!r}, got {actual!r}. {msg}")

    def connect(self, autocommit=True, options=None):
        kwargs = dict(host=self.host, port=PG_PORT, user="sl", password="sl", dbname="local", autocommit=autocommit)
        if options:
            kwargs["options"] = options
        return psycopg.connect(**kwargs)

    def show(self, conn, name):
        with conn.cursor() as cur:
            cur.execute(f"SHOW {name}")
            return cur.fetchone()[0]

    def test_set_and_show(self):
        """SET statement_timeout answers SET; SHOW reads it back in its largest unit."""
        with self.connect() as c:
            self.assert_equal(self.show(c, "statement_timeout"), "0", "default")
            c.execute("SET statement_timeout = '5s'")
            self.assert_equal(self.show(c, "statement_timeout"), "5s")
            c.execute("SET lock_timeout TO 2000")
            self.assert_equal(self.show(c, "lock_timeout"), "2s")
            c.execute("RESET statement_timeout")
            self.assert_equal(self.show(c, "statement_timeout"), "0")
        print("  SET / SHOW / RESET ✓")

    def test_block_semantics(self):
        """Inside a block ROLLBACK undoes the SET, COMMIT keeps it, SET LOCAL ends with the block."""
        with self.connect(autocommit=False) as c:
            c.execute("SET statement_timeout = '7s'")
            self.assert_equal(self.show(c, "statement_timeout"), "7s", "inside the block")
            c.rollback()
            self.assert_equal(self.show(c, "statement_timeout"), "0", "after ROLLBACK")
            c.execute("SET statement_timeout = '8s'")
            c.commit()
            self.assert_equal(self.show(c, "statement_timeout"), "8s", "after COMMIT")
            c.execute("SET LOCAL statement_timeout = '9s'")
            self.assert_equal(self.show(c, "statement_timeout"), "9s", "SET LOCAL inside")
            c.commit()
            self.assert_equal(self.show(c, "statement_timeout"), "8s", "SET LOCAL ended with the block")
        print("  block / SET LOCAL ✓")

    def test_startup_options(self):
        """The StartupMessage's -c statement_timeout connects and is the RESET value."""
        with self.connect(options="-c statement_timeout=30s -c lock_timeout=1min") as c:
            self.assert_equal(self.show(c, "statement_timeout"), "30s")
            self.assert_equal(self.show(c, "lock_timeout"), "1min")
            c.execute("SET statement_timeout = '1s'")
            c.execute("RESET statement_timeout")
            self.assert_equal(self.show(c, "statement_timeout"), "30s", "RESET goes back to the startup value")
        print("  startup options ✓")

    def test_a_malformed_value_fails_the_block(self):
        """A value the parameter cannot take is 22023 and fails an open block."""
        with self.connect(autocommit=False) as c:
            c.execute("SELECT 1")
            try:
                c.execute("SET statement_timeout = 'soon'")
                raise AssertionError("SET statement_timeout = 'soon' must fail")
            except psycopg.Error as e:
                self.assert_equal(e.sqlstate, "22023")
            try:
                c.execute("SELECT 1")
                raise AssertionError("the block must be failed")
            except psycopg.Error as e:
                self.assert_equal(e.sqlstate, "25P02")
            c.rollback()
        print("  malformed value fails the block ✓")

    def test_outside_the_allowlist_is_still_refused(self):
        """A SET of a parameter neither the frontend nor the engine has is still an error."""
        with self.connect() as c:
            try:
                c.execute("SET no_such_parameter = 'x'")
                raise AssertionError("SET no_such_parameter must fail")
            except psycopg.Error:
                pass
            c.execute("SELECT 1")
        print("  outside the allowlist refused ✓")

    def run_all_tests(self):
        self.test_set_and_show()
        self.test_block_semantics()
        self.test_startup_options()
        self.test_a_malformed_value_fails_the_block()
        self.test_outside_the_allowlist_is_still_refused()


def main_test():
    parser = argparse.ArgumentParser(description="Semantic-layer connect sequences over the PostgreSQL wire")
    parser.add_argument("--local", action="store_true", help="Use local host (127.0.0.1) instead of test-otterstax")
    args = parser.parse_args()
    try:
        SemanticLayerConnectTest(local=args.local).run_all_tests()
    except Exception as e:
        print(f"\033[91m❌ TEST FAILED - semantic-layer connect: {e}\033[0m")
        import traceback
        traceback.print_exc()
        return 1
    print("\033[92m✅ ALL TESTS PASSED - semantic-layer connect\033[0m")
    return 0


if __name__ == "__main__":
    sys.exit(main_test())
