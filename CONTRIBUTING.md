# Contributing to VScale

VScale is an PostgreSQL sharding proxy. Useful contributions improve correctness, make supported behavior easier to understand, or sharpen the development experience.

## Get started

1. Fork and clone the repository.
2. Install the Go version declared in `go.mod`.
3. Run `make check` and `make build`.
4. For database integration work, start a dedicated local cluster using the README's quick start.

Keep changes focused. For a substantial design change, open an issue explaining the problem, expected behavior, and tradeoffs before implementing it.

## Validate a change

Run `make check` before opening a pull request. Routing, protocol, and aggregation fixes should include a regression test that would fail without the fix. Use the local walkthrough for changes that need PostgreSQL and etcd; it resets demo data, so use dedicated databases and a dedicated etcd prefix.

For dashboard changes, inspect desktop and mobile layouts, empty and disconnected states, and SQL failures. Assets are embedded from `internal/gate/admin/static`; there is no npm build step. Escape backend values before inserting HTML and retain keyboard access and visible focus states.

Keep handwritten code direct and readable. Prefer clear names and short functions over explanatory or decorative comments. Preserve tool directives, generated headers, and protocol source documentation. Do not hand-edit generated protobuf bindings.

## Pull requests

Explain the concrete problem, resulting behavior, and checks you ran. Include screenshots for visible dashboard changes. Update documentation when changing configuration, API behavior, or SQL support. Avoid including built binaries, credentials, database files, or logs.

Do not claim production readiness, universal PostgreSQL compatibility, durable two-phase commit, or benchmark results without evidence. The documented limitations are part of the project's public contract.
