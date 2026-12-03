# Data size

`sl-loader` writes 20,000,000 deterministic rows into `analytics.events` on the
ClickHouse backend. The live ClickHouse cube reads that table directly, so the
pushed aggregate is visible in `system.query_log`.
