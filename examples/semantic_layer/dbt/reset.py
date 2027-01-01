import psycopg2

with psycopg2.connect(host="qs-otterstax", port=8817, user="sl", password="sl", dbname="local") as conn:
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("drop schema if exists dbt cascade")
        cur.execute("create schema dbt")
