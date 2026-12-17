# Roadmap

These are engineering priorities, not promises of delivery dates.

## Correctness first

- Persist cross-shard transaction decisions and implement PostgreSQL prepared transactions with crash recovery.
- Replace string-only result transport with PostgreSQL type metadata and explicit null representation.
- Validate SQL shapes before execution, including aggregate expressions, cross-shard joins, CTEs, and DML subqueries.
- Define atomic behavior for scatter writes and reject cases that cannot meet it.
- Validate topology for overlapping ranges, conflicting primaries, and inconsistent tablet metadata.
- Coordinate gateway session expiry with tablet rollback and active-query lifetimes.

## Operational resilience

- Resnapshot and resume etcd watches after compaction or transient failures.
- Probe backend readiness, account for replica lag, and define safe read-after-write behavior.
- Add authentication, authorization, TLS, and configurable query/resource limits.
- Support graceful shutdown of active PostgreSQL clients and in-flight requests.
- Expose metrics suitable for durable external monitoring.

## Developer experience

- Add a reproducible container-based integration environment and CI matrix.
- Expand PostgreSQL wire support with explicit extended-protocol error behavior and prepared statements.
- Add query-plan inspection and per-shard execution timing to the dashboard.
- Publish reproducible benchmarks with hardware, data, SQL, and workload details.
