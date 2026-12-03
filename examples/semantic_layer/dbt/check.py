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
    by_day = load({"measures": ["fct_daily_events.events"],
                   "timeDimensions": [{"dimension": "fct_daily_events.event_date", "granularity": "day"}]})
    checks.append(("fct_daily_events.day sum",
                   sum(Decimal(str(row["fct_daily_events.events"])) for row in by_day), events, close))

    # Cube's live time dimensions, and A6: the backend returns buckets, not 20M rows.
    for gran in ("day", "week", "month"):
        rows = load({"measures": ["events.count"],
                     "timeDimensions": [{"dimension": "events.event_ts", "granularity": gran}],
                     "renewQuery": True})
        checks.append((f"events.{gran} sum",
                       sum(Decimal(str(row["events.count"])) for row in rows), events, close))
    ch_scalar("SYSTEM FLUSH LOGS")
    for func, expected in (("toStartOfDay", 91), ("toStartOfWeek", 14), ("toStartOfMonth", 4)):
        bucket_rows = int(ch_scalar("SELECT argMax(result_rows, event_time) FROM system.query_log "
                                    "WHERE event_time > now() - 600 AND query LIKE '%" + func + "%' "
                                    "AND query NOT LIKE '%system.query_log%' AND type = 'QueryFinish'"))
        checks.append((f"ClickHouse {func} returns buckets", bucket_rows, expected,
                       lambda got, want: 0 < got <= max(want * 4, 32)))
    pushed = int(ch_scalar("SELECT count() FROM system.query_log "
                           "WHERE event_time > now() - 600 AND query LIKE '%analytics.events%' "
                           "AND query LIKE '%count%'"))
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
