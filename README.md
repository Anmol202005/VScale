<div align="center">

<img src="docs/banner.svg" alt="VScale — PostgreSQL, beyond a single node" width="900">

A PostgreSQL sharding proxy with a single connection endpoint and a live control plane.


[![Go](https://img.shields.io/badge/Go-1.26.5-00ADD8?logo=go&logoColor=white)](go.mod)
[![Status](https://img.shields.io/badge/status-experimental-e6a547)](#project-status)

[Quick start](#quick-start) · [Dashboard](#control-plane) · [Architecture](docs/architecture.md) · [Contributing](CONTRIBUTING.md)

</div>

## PostgreSQL, distributed

VScale sits between your application and PostgreSQL shards. The gateway parses SQL, routes integer shard keys to the appropriate tablet, and combines supported scatter results. Applications connect to one PostgreSQL wire endpoint; etcd provides live tablet discovery.

Inspired by the gateway/tablet model of [Vitess](https://github.com/vitessio/vitess), VScale explores that architecture for PostgreSQL. It is an independent learning and systems engineering project, with a deliberately smaller SQL and protocol surface.

- **Key-range routing** — Send point reads and single-row inserts directly to their shard.
- **Read/write separation** — Prefer replicas for reads; use primaries for writes and transactions.
- **Scatter execution** — Merge simple `COUNT`, `SUM`, `MIN`, `MAX`, weighted `AVG`, `DISTINCT`, sorting, and pagination across shards.
- **Live discovery** — Watch etcd for tablet registration and removal.
- **Transaction coordination** — Track shard participants for single-shard and experimental cross-shard transactions.
- **Embedded control plane** — Inspect topology, runtime counters, sessions, and query results without a frontend build step.

## Control plane

![VScale control plane showing a live two-shard development cluster](docs/dashboard.jpg)

A responsive, dark database console ships inside the gateway binary at **[localhost:8080](http://localhost:8080)**.

| View | What you can do |
| --- | --- |
| Overview | Monitor shard readiness, request counts, latency, sampled traffic, memory, and uptime |
| Shards | Inspect primary endpoints, read replicas, and integer key ranges |
| Topology | Follow gateway-to-shard connections and inspect the tablet registry |
| Sessions | Inspect active transactions and participating shard addresses |
| VSchema | Read table routing definitions and copy the JSON configuration |
| Query console | Run one SQL statement, inspect results, export CSV, and revisit tab-local history |
| Gateway | Inspect process statistics, routing counters, and component initialization |

Filter cluster tables, pause live updates, or export a JSON snapshot. The [dashboard design notes](docs/design.md) describe its visual system and references. Traffic charts use real counter differences collected in the current browser tab; they do not invent historical data. “Routing ready” describes primary registration, not a probe of database health. SQL console writes modify the live database.

## Quick start

**Prerequisites:** Go **1.26.5+**, a running PostgreSQL instance, `psql`, `createdb`, `etcd`, `etcdctl`, and `nc`. `grpcurl` and `jq` are optional. Your PostgreSQL user needs permission to create the demo databases.

From the repository root:

```bash
git clone https://github.com/Anmol202005/VScale.git
cd VScale
./scripts/start_local.sh --build
```

The script starts etcd if needed, builds the gate and tablets, and creates a two-shard demo. **It resets the `users` tables in `vscale_shard0` and `vscale_shard1`, and clears tablet records under the configured etcd prefix.** Use a dedicated local development instance. Set `DB_PREFIX` and `ETCD_PREFIX` to isolate a demo from other VScale clusters.

In another terminal, from the repository root:

```bash
./scripts/try_it.sh
python3 scripts/check_live.py
```

Open **[the control plane](http://localhost:8080)**, or query through PostgreSQL:

```bash
psql "host=localhost port=5433 sslmode=disable user=vscaleuser dbname=vscale" \
  -c "SELECT * FROM users WHERE id = 1;"

psql "host=localhost port=5433 sslmode=disable user=vscaleuser dbname=vscale" \
  -c "SELECT COUNT(*) FROM users;"
```

The demo seeds four rows per shard: `id=1` routes to shard 0, `id=5001` to shard 1, and the global count is `8`. Press **Ctrl+C** in the cluster terminal to stop its child services. PostgreSQL and the demo databases remain in place.

<details>
<summary>Connection endpoints and API examples</summary>

| Service | Default address |
| --- | --- |
| Dashboard / admin API | `127.0.0.1:8080` |
| PostgreSQL wire endpoint | `localhost:5433` |
| Gateway gRPC | `localhost:50052` |
| Shard 0 / shard 1 tablets | `localhost:50051` / `localhost:50053` |
| etcd | `localhost:2379` |

```bash
curl -s http://localhost:8080/api/overview | jq .
curl -s http://localhost:8080/api/shards | jq .
curl -s http://localhost:8080/api/sessions | jq .

curl -s http://localhost:8080/api/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) FROM users"}'

grpcurl -plaintext \
  -d '{"sql":"SELECT * FROM users WHERE id = 1"}' \
  localhost:50052 tablet.TabletService/Execute
```

The gRPC and HTTP query APIs accept one statement per request. Use a PostgreSQL client for an interactive transaction or a multi-statement simple query.

</details>

## How it fits together

```mermaid
flowchart LR
    App[Application / psql] -->|PostgreSQL wire| Gate[VScale gateway]
    Console[Web control plane] -->|HTTP| Gate
    Etcd[(etcd topology)] -.->|watch| Gate
    Gate -->|gRPC| T0[Shard 0 tablet]
    Gate -->|gRPC| T1[Shard 1 tablet]
    T0 --> PG0[(PostgreSQL 0)]
    T1 --> PG1[(PostgreSQL 1)]
```

**Gate** handles routing, scatter merging, sessions, and the dashboard. **Tablets** execute SQL against backend PostgreSQL connection pools. **VSchema** maps tables to shard-key columns; **etcd** stores tablet locations and their key ranges.

Read [the architecture and execution paths](docs/architecture.md) for implementation details.

## Configuration

| Variable | Purpose | Default |
| --- | --- | --- |
| `VTGATE_PORT` | Gate gRPC port | Required; local script uses `50052` |
| `PGWIRE_PORT` | PostgreSQL wire port | `5433` |
| `ADMIN_PORT` | Dashboard and admin API port | `8080` |
| `ADMIN_HOST` | Admin HTTP bind interface | `127.0.0.1` |
| `ETCD_ENDPOINTS` | Comma-separated etcd endpoints | Required; local script uses `localhost:2379` |
| `ETCD_PREFIX` | Tablet registry prefix | `/vscale/tablets/` |
| `VSCHEMA_PATH` | Virtual schema JSON file | `./vschema.json` |
| `DATABASE_URL` | Tablet backend PostgreSQL connection string | Required for tablets |

The local script also accepts `PG_USER` (current OS user), `PG_HOST` (`localhost`), `PG_PORT` (`5432`), `DB_PREFIX` (`vscale`), `T1_PORT` (`50051`), and `T2_PORT` (`50053`). Gateway port overrides are respected by the walkthrough.

```json
{
  "keyspace": "vscale",
  "sharded_tables": {
    "users": "id"
  }
}
```

## Project status

**Experimental; intended for local development and architecture exploration.** VScale is not a drop-in replacement for PostgreSQL or a production-ready distributed database.

- PostgreSQL **simple query protocol** is supported. Prepared statements, extended query execution, frontend authentication, and TLS are not implemented. Drivers must be configured accordingly.
- Cross-shard commit uses a preflight check followed by commits. It does **not** use PostgreSQL `PREPARE TRANSACTION`, a durable decision log, or crash recovery. Partial commits remain possible.
- Sharded inserts require one row and a literal integer key. Moving rows by updating the shard key is rejected.
- Cross-shard joins, grouped aggregates, aggregate expressions, filtered/window/distinct aggregates, and CTEs are outside the supported merge surface. Some complex queries are rejected; this is not a complete SQL validator.
- Result types and SQL `NULL` use a simplified string transport. Numeric ordering and aggregation do not provide PostgreSQL's full type, collation, or arbitrary-precision semantics.
- Discovery reflects registration. Replica replication, promotion, and failover orchestration are external responsibilities.
- The admin API can execute SQL and has no authentication. It binds to loopback by default. Keep all service endpoints on a trusted development network.

See the [code review notes](docs/review.md) for fixed issues and remaining engineering work.

## Development

```bash
make build
make test
make check
```

`make check` runs formatting checks, `go vet`, race-enabled tests, and shell syntax checks. CI runs the same checks on pushes and pull requests.

| Path | Responsibility |
| --- | --- |
| `cmd/vscale/` | Gate and tablet entry points |
| `internal/gate/` | Routing, sessions, coordination, pgwire, scatter merging, dashboard |
| `internal/tablet/` | Backend execution, connection pools, metadata |
| `internal/topology/` | etcd registration and discovery |
| `internal/parser/` | SQL inspection helpers |
| `proto/tablet/` | gRPC API and generated bindings |
| `scripts/` | Local cluster and integration walkthroughs |

Contributions are welcome. Start with the [contribution guide](CONTRIBUTING.md), [roadmap](docs/roadmap.md), or [issue templates](https://github.com/Anmol202005/VScale/issues/new/choose).
