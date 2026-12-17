# Architecture

VScale separates query entry, shard discovery, and database execution. Its components run as ordinary Go processes; PostgreSQL stores the data and etcd stores tablet registration records.

## Request path

1. A client sends a query through the PostgreSQL simple query protocol or the gate's gRPC API.
2. The gate parses the statement. Transaction control goes to the session coordinator.
3. The router consults VSchema, extracts a supported integer equality predicate, and selects a tablet from the corresponding half-open key range.
4. Reads prefer registered replicas. Writes, locking reads, and transaction queries select primaries.
5. If the key cannot be determined, a supported query fans out to one tablet per known shard. A missing required target produces an error rather than a partial scatter result.
6. Tablets execute SQL using a PostgreSQL connection pool. The gate merges supported global results and returns them to the client.

The gate scopes routing to its configured keyspace. Shard keys outside the known ranges are rejected. Sharded inserts require one row with a literal integer key; shard-key updates are rejected.

## Scatter merge

For supported scatter reads, the gate removes shard-level ordering, distinctness, and pagination. PostgreSQL performs local aggregates; the gate combines counts and sums, computes extrema, and uses an additional `COUNT(argument)` per `AVG` to weight each shard's average. Global sorting, deduplication, and pagination happen after fan-out.

Grouped, filtered, window, and distinct aggregates are rejected by the merge planner. Complex SQL outside this narrow surface is not generally supported. Values use a string transport with a null sentinel, so full PostgreSQL typing, collation, and precision semantics are not preserved.

## Transactions

A gateway session records each participating tablet and its local transaction ID. The first query for a participant lazily opens its transaction. Single-shard commit is delegated directly. For multiple shards, a preflight request runs `SELECT 1` inside each local transaction, then the coordinator issues commits.

This is **not durable two-phase commit**. There is no `PREPARE TRANSACTION`, persisted commit decision, or recovery procedure. Failures during commit can leave some participants committed and others uncommitted. This is the largest remaining correctness gap.

Successful commit and rollback remove the gateway session. A PostgreSQL client disconnect attempts rollback. Idle tablet transactions have a five-minute timeout. Active gateway sessions are retained while they may own backend transactions; abnormal gRPC client abandonment still needs explicit cancellation or a future coordinated expiry mechanism.

## Discovery

Each tablet registers a leased etcd record containing its address, role, cell, keyspace, shard, and key range. The gate loads an initial snapshot, then watches from the snapshot revision plus one so changes between snapshot and watch are not missed. Updates rebuild routing groups and close clients for removed tablets.

Lease registration does not prove database health. Replication, replica lag monitoring, role promotion, key-range migration, and automated failover are outside VScale's current implementation. Watch cancellation or compaction currently needs operator attention; automatic resnapshot and reconnect are roadmap work.

## Control plane

The admin service embeds HTML, CSS, JavaScript, and the project mark into the gate binary. `/api/overview` collects topology, shard summaries, sessions, VSchema, runtime information, and cumulative gateway counters in one response. It is a best-effort snapshot across components, not an atomic database transaction.

The browser samples request-counter differences every five seconds while visible. History belongs to the current tab and resets on gateway restart. Average latency includes request parsing, routing, execution, and transaction control. Point/scatter counters currently cover autocommit routing; the total request count includes transaction requests.

The stateless SQL console accepts one statement, limits request bodies to 64 KiB, applies a ten-second execution timeout, and rejects transaction controls. Query output is escaped before display. The console can write data; its HTTP service must remain private. The JSON snapshot export includes cluster addresses and session identifiers.
