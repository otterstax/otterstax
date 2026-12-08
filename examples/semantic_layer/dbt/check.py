#!/usr/bin/env python3
"""Cube answers vs figures computed on the backends directly."""
import json
import os
import sys
import time
from decimal import Decimal

import jwt
import pymysql
import psycopg2
import requests

CUBE = os.environ.get("CUBE_URL", "http://cube:4000")
AUTH = {"Authorization": jwt.encode({}, "sl-secret", algorithm="HS256")}
CH = "http://qs-clickhouse:8123"


def load(query):
    # Always ask Cube for a fresh answer: the marts are rebuilt between two runs of this check.
    query = {**query, "renewQuery": True}
    for _ in range(90):
        r = requests.get(f"{CUBE}/cubejs-api/v1/load", params={"query": json.dumps(query)}, headers=AUTH, timeout=120)
        body = r.json()
        if body.get("error") == "Continue wait":
            time.sleep(1)
            continue
        if "error" in body:
            raise RuntimeError(body["error"])
        return body["data"]
    raise TimeoutError(query)


def mysql_scalar(sql):
    with pymysql.connect(host="qs-mariadb", user="demo", password="demo", database="ops") as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()[0]


def pg_scalar(sql):
    with psycopg2.connect(host="qs-postgres-shop", user="demo", password="demo", dbname="shop") as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()[0]


def ch_scalar(sql):
    r = requests.post(CH, params={"query": sql}, auth=("demo", "demo"), timeout=120)
    r.raise_for_status()
    return r.text.strip()


def ch_rows(sql):
    return [line.split("\t") for line in ch_scalar(sql + " FORMAT TSV").splitlines() if line]


# A bucket as Cube answers it ('2026-01-05T00:00:00.000') and as the oracle below formats it.
def bucket_key(value):
    return value[:19].replace("T", " ")


# The buckets ClickHouse computes itself, in UTC, as 'YYYY-MM-DD hh:mm:ss' -> count.
ORACLE_BUCKET = {
    "day": "toStartOfDay(event_ts, 'UTC')",
    "week": "toDateTime(toStartOfWeek(event_ts, 1, 'UTC'), 'UTC')",
    "month": "toDateTime(toStartOfMonth(event_ts, 'UTC'), 'UTC')",
}


def oracle_buckets(gran):
    rows = ch_rows(f"SELECT formatDateTime({ORACLE_BUCKET[gran]}, '%Y-%m-%d %H:%i:%S', 'UTC') AS b, count() "
                   "FROM analytics.events GROUP BY b ORDER BY b")
    return {b: int(n) for b, n in rows}


class Buckets(dict):
    """Per-bucket counts; printed as a summary, compared whole."""

    def __str__(self):
        if not self:
            return "{}"
        first, last = min(self), max(self)
        return f"{len(self)} buckets {first}..{last} total={sum(self.values())}"


def diff_note(got, want):
    wrong = sorted(k for k in set(got) | set(want) if got.get(k) != want.get(k))
    return "" if not wrong else f" (first differing bucket {wrong[0]}: got={got.get(wrong[0])} want={want.get(wrong[0])})"


def close(a, b, places=2):
    return abs(Decimal(str(a)) - Decimal(str(b))) < Decimal(10) ** -places


def main():
    for _ in range(90):
        try:
            if requests.get(f"{CUBE}/readyz", timeout=2).ok:
                break
        except requests.RequestException:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("Cube did not become ready")

    orders = int(mysql_scalar("SELECT COUNT(*) FROM ops.sl_orders"))
    revenue = mysql_scalar("SELECT ROUND(SUM(amount), 2) FROM ops.sl_orders")
    customers = int(pg_scalar("SELECT count(*) FROM shop.customers"))
    events = int(ch_scalar("SELECT count() FROM analytics.events"))

    checks = []
    checks.append(("fct_customer_revenue.revenue", load({"measures": ["fct_customer_revenue.revenue"]})[0]
                   ["fct_customer_revenue.revenue"], revenue, close))
    checks.append(("fct_customer_revenue.orders", load({"measures": ["fct_customer_revenue.orders"]})[0]
                   ["fct_customer_revenue.orders"], orders, close))
    checks.append(("fct_daily_events.events", load({"measures": ["fct_daily_events.events"]})[0]
                   ["fct_daily_events.events"], events, close))
    checks.append(("events.count (live ClickHouse)", load({"measures": ["events.count"]})[0]
                   ["events.count"], events, close))

    # The customer dimension comes from PostgreSQL and must survive the local mart.
    for dim in ("region", "country", "month"):
        rows = load({"measures": ["fct_customer_revenue.revenue"],
                     "dimensions": [f"fct_customer_revenue.{dim}"]})
        total = sum(Decimal(str(row["fct_customer_revenue.revenue"])) for row in rows)
        checks.append((f"fct_customer_revenue.{dim} sum", total, revenue, close))
    for dim in ("channel", "page"):
        live_channel = load({"measures": ["events.count"], "dimensions": [f"events.{dim}"]})
        checks.append((f"events.{dim} sum",
                       sum(Decimal(str(row["events.count"])) for row in live_channel), events, close))
        daily_channel = load({"measures": ["fct_daily_events.events"],
                              "dimensions": [f"fct_daily_events.{dim}"]})
        checks.append((f"fct_daily_events.{dim} sum",
                       sum(Decimal(str(row["fct_daily_events.events"])) for row in daily_channel), events, close))
    # The incremental mart per day, late events included, against ClickHouse's own days.
    mart_days = Buckets({bucket_key(row["fct_daily_events.event_date.day"]): int(row["fct_daily_events.events"])
                         for row in load({"measures": ["fct_daily_events.events"],
                                          "timeDimensions": [{"dimension": "fct_daily_events.event_date",
                                                              "granularity": "day"}]})})
    want_days = Buckets(oracle_buckets("day"))
    checks.append(("fct_daily_events per day" + diff_note(mart_days, want_days), mart_days, want_days,
                   lambda got, want: got == want))

    # Cube's live time dimensions, pushed to ClickHouse: every bucket and its count, not only the total
    # (a bucket shifted by a time zone sums to the same total).
    for gran in ("day", "week", "month"):
        live = Buckets({bucket_key(row[f"events.event_ts.{gran}"]): int(row["events.count"])
                        for row in load({"measures": ["events.count"],
                                         "timeDimensions": [{"dimension": "events.event_ts", "granularity": gran}]})})
        want = Buckets(oracle_buckets(gran))
        checks.append((f"events per {gran}" + diff_note(live, want), live, want, lambda got, want: got == want))

    # The backend returns the buckets, not 20M rows: the last statement OtterStax sent (native protocol;
    # this script's own queries come over HTTP) with the bucket function answered exactly one row per bucket.
    ch_scalar("SYSTEM FLUSH LOGS")
    for gran, func in (("day", "toStartOfDay"), ("week", "toStartOfWeek"), ("month", "toStartOfMonth")):
        expected = int(ch_scalar(f"SELECT uniqExact({ORACLE_BUCKET[gran]}) FROM analytics.events"))
        bucket_rows = int(ch_scalar("SELECT argMax(result_rows, event_time_microseconds) FROM system.query_log "
                                    "WHERE event_time > now() - 600 AND interface = 1 AND type = 'QueryFinish' "
                                    "AND query LIKE '%" + func + "%' AND query LIKE '%GROUP BY%'"))
        checks.append((f"ClickHouse {func} returns one row per bucket", bucket_rows, expected,
                       lambda got, want: got == want))
    # The live cube's own statement, as OtterStax generated it (ClickHouse dialect: the qualified
    # table is `analytics`.`events`, so a pattern on "analytics.events" matches the loader's and the
    # late step's bookkeeping queries instead, and a slow run drops them out of the window).
    pushed = int(ch_scalar("SELECT count() FROM system.query_log "
                           "WHERE event_time > now() - 600 AND interface = 1 AND type = 'QueryFinish' "
                           "AND query LIKE '%COUNT(*) AS `events__count` FROM `analytics`.`events`%'"))
    checks.append(("live ClickHouse aggregate in query_log", pushed, 1, lambda got, want: got >= want))

    failed = False
    for name, got, want, cmp in checks:
        ok = cmp(got, want)
        failed = failed or not ok
        print(f"{'PASS' if ok else 'FAIL'} {name}: got={got} want={want}")

    print(f"oracle: orders={orders} customers={customers} events={events}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
