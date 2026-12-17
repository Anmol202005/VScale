# Code review and improvement notes

This pass reviewed routing, SQL inspection, scatter merging, session and transaction lifecycle, PostgreSQL wire handling, discovery, the admin API, local scripts, and repository presentation. It is a focused review, not a claim that every bug has been found.

## Fixed issues

| Area | Finding | Result |
| --- | --- | --- |
| Request routing | gRPC batches routed using only their first statement | Gateway rejects multi-statement requests; pgwire continues to split simple-query batches |
| Routing isolation | Tablet groups included unrelated keyspaces | Router selects only the configured keyspace and recognized tablet roles |
| Inserts | An out-of-range key or unsupported multi-row insert could broadcast to every shard | Out-of-range keys and unsupported sharded inserts return errors |
| Updates | Shard-key updates could move rows without moving their storage | Direct shard-key updates are rejected |
| SQL inspection | Parenthesized and qualified equality predicates missed point routing; aliased update/delete targets were not recognized | Supported forms now identify the table and key |
| Locking reads | `SELECT FOR UPDATE` could use a replica | Locking reads use primaries |
| Scatter routing | Missing targets could produce partial results | Router rejects scatter execution when a required target is unavailable |
| Ordering | Map iteration changed shard, replica, tablet, and session ordering | Stable sorting makes routing summaries and dashboard rows predictable |
| Aggregation | `AVG` used the first shard's average | Extra per-shard counts produce a weighted global average |
| Serialization | PostgreSQL `NUMERIC` values were formatted as Go structs | Driver values are converted to their scalar representation before transport |
| Pagination | `OFFSET` without `LIMIT` could skip global merge; large limits could overflow | Offset triggers merging and pagination bounds are safe |
| Result validation | Mismatched columns and row widths were ignored | Merge returns an error for inconsistent shard results |
| Text values | Merge converted strings such as `001`, empty strings, and `NULL` into other values | Text survives merging without coercion; the existing null sentinel is retained |
| Distinctness | Delimiter-based keys could collide; aggregate partials could be deduplicated before reduction | JSON-encoded row keys avoid delimiter collisions; aggregate partials are preserved |
| Merge support | Grouped, filtered, window, distinct aggregates and set operations could be misleading | Unsupported planner shapes return explicit errors |
| Sorting | Recursive quicksort could degrade badly; default null placement was incorrect | Stable standard-library sorting and default PostgreSQL-style null placement |
| Gateway sessions | Successful commit/rollback left completed sessions in memory | Completed sessions are removed immediately |
| Transaction IDs | A tablet's local transaction ID could replace the gateway's global session ID | Responses retain the gateway session ID |
| Rollback | Rollback failures were reported as success | Coordinator returns rollback errors |
| Reapers | Tablet idle timestamps were read without the transaction lock; repeated manager close could panic | Timestamp reads are synchronized; close is idempotent |
| Resource cleanup | Gate/tablet shutdown omitted managers, the gRPC server, or database pools | Normal cleanup closes these owned resources |
| Query metadata | Row counts were read before PostgreSQL had finished producing rows | Backend query row counts are recorded after consumption |
| PostgreSQL protocol | Empty queries omitted `ReadyForQuery` | Empty queries return the complete response sequence |
| PostgreSQL protocol | Errors could advertise idle state, allow later batch statements, or allow commit after failure | Failed transactions report `E`, stop the batch, and roll back when committed |
| PostgreSQL protocol | INSERT command tags omitted the PostgreSQL OID placeholder | INSERT returns `INSERT 0 count` |
| PostgreSQL protocol | Unsupported prepared execution was partly acknowledged | Extended query messages receive an explicit unsupported-feature error and wait for `Sync` |
| Client disconnect | Open PostgreSQL transactions were left behind | Disconnect attempts rollback with a bounded independent context |
| etcd discovery | Updates between initial get and watch could be missed | Watch starts at the next revision of the initial snapshot |
| Admin health | Health always said `ok`; the supposed uptime was a timestamp | Empty/missing-primary topology is degraded; actual uptime and start time are exposed |
| Admin API | Invalid JSON and SQL failures returned successful HTTP status codes; request size was unbounded | Structured errors, appropriate status codes, a body limit, and an execution timeout |
| SQL console | Stateless `BEGIN` could create an unusable orphan session | HTTP console rejects transaction controls and batched statements |
| Admin exposure | The unauthenticated SQL console bound to every interface | Admin binds to loopback by default; `ADMIN_HOST` can override it |
| Local scripts | Port overrides were ignored, SQL errors were swallowed, some failed checks printed success, and teardown could stop early | Configurable ports, SQL error checks, failing exit codes, collision checks, and reliable child cleanup |
| Repository | Built binaries and unused modules were in the source tree | Binary outputs are ignored and removed; module metadata is tidied |

## Dashboard and repository work

The embedded dashboard now has seven dedicated views, a topology map, real sampled traffic, gateway counters, runtime statistics, filtering, clipboard actions, JSON and CSV export, pause/resume, query history, responsive layouts, and explicit empty/error states. Assets are local and embedded; no external font or chart service is required.

The README now includes a real dashboard screenshot, architecture diagram, correct quick-start paths, configuration, development checks, and a bounded feature description. Contribution/security guides, an engineering roadmap, CI, issue forms, and a pull-request template provide the repository's review and maintenance structure. Decorative comments were removed from handwritten code and scripts; tool directives, shebangs, generated protobuf comments, and Go module markers remain.

## Remaining engineering risks

| Priority | Gap | Why it matters |
| --- | --- | --- |
| High | Cross-shard commit has no durable prepare/decision/recovery protocol | A failure can leave a partially committed transaction |
| High | Autocommit scatter writes have no all-or-nothing guarantee | Earlier shards may have written before a later shard fails |
| High | Complex SQL is not comprehensively validated | Joins, CTEs, aggregate expressions, subqueries, and conflict clauses can exceed routing/merge assumptions |
| High | String-only protocol uses a null sentinel and inferred types | Literal sentinel collisions, collation differences, and numeric precision loss remain possible |
| High | No frontend authentication, authorization, or TLS | All endpoints must stay on a trusted development network |
| Medium | Active gateway session expiry is not coordinated with backend rollback | Abandoned gRPC sessions can remain; backend idle expiry and retries need a unified lifecycle |
| Medium | Topology is not validated for overlaps or conflicting primaries | Misconfiguration can produce ambiguous routing |
| Medium | No etcd watch resnapshot/recovery loop | Compaction or a terminated watch can leave stale routing until restart |
| Medium | Registered replicas are not probed for lag or backend availability | Discovery is not a health or consistency guarantee |
| Medium | Active-query/reaper and shutdown lifetimes need broader stress coverage | Unit race checks do not establish correctness under every concurrent shutdown or timeout |
| Medium | Results and scatter execution lack configurable resource budgets | Large queries can consume substantial memory or run serially across many shards |

These need separate designs and broader integration coverage. They are described in the README rather than hidden behind production-readiness claims.

## Validation

- `make check`: formatting, `go vet`, race-enabled Go tests, and shell syntax checks.
- `make build`: both gate and tablet binaries.
- `./scripts/try_it.sh`: live two-shard PostgreSQL/etcd walkthrough, including reads, scatter queries, inserts, commit, and rollback.
- `python3 scripts/check_live.py`: unequal-shard average, offset-only pagination, wire empty-query response, failed transaction state, batch termination, rollback, and a normal two-shard commit. Requires Python 3 and a fresh demo dataset.
- Browser automation at 1440px desktop and 390px mobile: all seven views, filtering, pause/resume, JSON/CSV downloads, SQL success/failure, HTML escaping, page overflow, and stale-data/disconnection messaging. The screenshot in the README was captured against that live cluster.

The live tests use a dedicated `vscale_review` database prefix and `/vscale/review/tablets/` etcd prefix. A successful cross-shard commit test exercises the current happy path; it does not establish crash safety.
