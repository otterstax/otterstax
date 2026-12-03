# /// script
# requires-python = ">=3.10"
# dependencies = ["mcp>=1.2,<2", "pyjwt>=2.8", "httpx>=0.27"]
# ///
"""A minimal MCP server over Cube's REST API, for the dbt + Cube PoC on OtterStax.

Tools:
  list_cubes()      -- the cubes, their measures and dimensions (Cube /meta)
  query(query)      -- run a Cube REST query (JSON object) and return the rows (Cube /load)

Environment:
  CUBE_URL          -- default http://localhost:4000
  CUBE_API_SECRET   -- the stack's CUBEJS_API_SECRET (default sl-secret, see compose.yml)

Run (stdio): uv run examples/semantic_layer/mcp/cube_mcp.py
"""

import json
import os
import time

import httpx
import jwt
from mcp.server.fastmcp import FastMCP

CUBE_URL = os.environ.get("CUBE_URL", "http://localhost:4000").rstrip("/")
CUBE_API_SECRET = os.environ.get("CUBE_API_SECRET", "sl-secret")
API = f"{CUBE_URL}/cubejs-api/v1"

mcp = FastMCP("cube-otterstax")


def _headers() -> dict[str, str]:
    token = jwt.encode({"exp": int(time.time()) + 600}, CUBE_API_SECRET, algorithm="HS256")
    return {"Authorization": token}


@mcp.tool()
def list_cubes() -> str:
    """List the cubes of the semantic layer with their measures and dimensions.

    Call this first: query() accepts only the member names listed here (cube.member).
    """
    response = httpx.get(f"{API}/meta", headers=_headers(), timeout=30)
    response.raise_for_status()
    cubes = []
    for cube in response.json().get("cubes", []):
        cubes.append(
            {
                "cube": cube["name"],
                "description": cube.get("description"),
                "measures": [{"name": m["name"], "type": m.get("aggType") or m.get("type")} for m in cube["measures"]],
                "dimensions": [{"name": d["name"], "type": d["type"]} for d in cube["dimensions"]],
            }
        )
    return json.dumps(cubes, indent=2)


@mcp.tool()
def query(query: dict) -> str:
    """Run a Cube REST query and return its rows as JSON.

    `query` is a Cube query object, for example:
      {"measures": ["fct_customer_revenue.revenue"], "dimensions": ["fct_customer_revenue.region"],
       "order": {"fct_customer_revenue.revenue": "desc"}, "limit": 10}
    Time: {"timeDimensions": [{"dimension": "fct_customer_revenue.month", "granularity": "month",
           "dateRange": ["2024-01-01", "2024-12-31"]}]}
    Filters: {"filters": [{"member": "events.channel", "operator": "equals", "values": ["web"]}]}
    """
    deadline = time.time() + 120
    while True:
        response = httpx.post(f"{API}/load", headers=_headers(), json={"query": query}, timeout=120)
        body = response.json()
        # Cube answers "Continue wait" while a long query (e.g. 20M ClickHouse rows) is still running.
        if body.get("error") == "Continue wait" and time.time() < deadline:
            time.sleep(1)
            continue
        if "error" in body:
            return json.dumps({"error": body["error"]})
        response.raise_for_status()
        return json.dumps({"rows": body.get("data", []), "sql_hint": "see Cube Playground > Generated SQL"}, indent=2)


if __name__ == "__main__":
    mcp.run()
