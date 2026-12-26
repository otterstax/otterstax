---
name: otterstax-cube
description: Use when asking questions of the OtterStax semantic layer (revenue, orders, events) through Cube or the cube-otterstax MCP server, running the dbt + Cube stack, adding a cube or measure, or when that MCP server fails to connect with CONNECTION_CLOSED.
version: 1.0.0
---

# Cube over OtterStax

`examples/semantic_layer/` is MariaDB, PostgreSQL and ClickHouse behind OtterStax, dbt marts in `local.dbt`, and Cube
on top. Details: `examples/semantic_layer/README.md` and `examples/semantic_layer/CLAUDE.md`.

## Run it

From the repository root. `examples/semantic_layer/up.sh` needs the image `otterstax:local` (build command in the example's README) and
publishes ports 8817, 4000, 3310–3317 and 19094:

```bash
./examples/semantic_layer/up.sh     # PULL_BACKENDS=0 skips image pulls; ends with the checks
./examples/semantic_layer/check.sh  # Cube against the backends, every line PASS
./examples/semantic_layer/down.sh   # keeps the data volumes
```

## Ask questions (MCP)

Register once, from the repository root of a checkout that has the example:

```bash
claude mcp add cube-otterstax -e CUBE_URL=http://localhost:4000 -e CUBE_API_SECRET=sl-secret -- uv run "$(pwd)/examples/semantic_layer/mcp/cube_mcp.py"
```

`list_cubes()` first, then `query(query)` with the names it returns:

```json
{"measures": ["fct_customer_revenue.revenue"], "dimensions": ["fct_customer_revenue.region"],
 "order": {"fct_customer_revenue.revenue": "desc"}}
```

| Cube | Reads | Measures | Dimensions |
|---|---|---|---|
| `fct_customer_revenue` | dbt mart | `revenue`, `orders` | `customer_id`, `country`, `region`, `month` |
| `fct_daily_events` | dbt mart | `events`, `value`, `count` | `channel`, `page`, `event_date` |
| `events` | ClickHouse, live | `count`, `value` | `channel`, `page`, `event_ts` |

For a number of events from the mart use `fct_daily_events.events`. `fct_daily_events.count` counts the mart's rows.

Filter with `"filters": [{"member": "fct_daily_events.page", "operator": "equals", "values": ["/cart"]}]`.

Without MCP, the REST API takes the same query (dev mode needs no token); on `"error": "Continue wait"` send it again:

```bash
curl -s -X POST http://localhost:4000/cubejs-api/v1/load -H 'Content-Type: application/json' \
  -d '{"query": {"measures": ["fct_daily_events.events"]}}'
```

Member names: `curl -s http://localhost:4000/cubejs-api/v1/meta`. The Playground is at <http://localhost:4000>.

## Add a cube or measure

1. Edit `examples/semantic_layer/cube/model/cubes/semantic_layer.yml`. A ratio of two measures is a `number`
   measure, not `avg` (which would average the mart's rows), and needs `1e0 *` or OtterStax cuts it to the money's
   decimals (`1.0` is a DECIMAL and is not enough): `{ name: average_order_value, type: number, sql: "1e0 * {revenue} / NULLIF({orders}, 0)" }`
2. `docker compose -f examples/semantic_layer/compose.yml restart cube`
3. Add a check to `examples/semantic_layer/dbt/check.py` that computes the same value on the backends, then run
   `examples/semantic_layer/check.sh`. Every number the demo shows is checked; never loosen a comparison to make it pass. Add the member to
   the table above.

## Problems

| Symptom | Cause and fix |
|---|---|
| MCP `CONNECTION_CLOSED` | registered against a checkout without the script (`claude mcp get cube-otterstax` shows the path): `claude mcp remove cube-otterstax -s local`, add again from a checkout that has it, reconnect with the /mcp command |
| tool call: connection refused | the stack is down: `examples/semantic_layer/up.sh` |
| `examples/semantic_layer/up.sh`: `missing image otterstax:local` | build it (README, "Prerequisites") |
| a backend column is missing in Cube | OtterStax reads the catalog at startup: restart `qs-otterstax` |
