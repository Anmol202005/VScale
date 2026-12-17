package router

import (
	"testing"

	"github.com/Anmol202005/VScale/internal/topology"
	"github.com/Anmol202005/VScale/internal/vschema"
)

func testRouter(t *testing.T) *Router {
	t.Helper()
	r := NewRouter(&vschema.VSchema{Keyspace: "test", ShardedTables: map[string]string{"users": "id"}})
	r.Sync([]topology.Tablet{
		{Keyspace: "test", Shard: "b", Type: "PRIMARY", Addr: "localhost:15002", KeyRangeStart: 5000, KeyRangeEnd: 10000},
		{Keyspace: "test", Shard: "a", Type: "REPLICA", Addr: "localhost:15003", KeyRangeStart: 0, KeyRangeEnd: 5000},
		{Keyspace: "test", Shard: "a", Type: "PRIMARY", Addr: "localhost:15001", KeyRangeStart: 0, KeyRangeEnd: 5000},
		{Keyspace: "other", Shard: "a", Type: "PRIMARY", Addr: "localhost:15004", KeyRangeStart: 0, KeyRangeEnd: 10000},
	})
	t.Cleanup(r.Close)
	return r
}

func TestRouting(t *testing.T) {
	r := testRouter(t)
	for _, tc := range []struct {
		sql     string
		tx      bool
		addr    string
		scatter bool
		wantErr bool
	}{
		{sql: "SELECT * FROM users WHERE id = 1", addr: "localhost:15003"},
		{sql: "SELECT * FROM users WHERE (users.id = 1)", addr: "localhost:15003"},
		{sql: "SELECT * FROM users WHERE id = 5001", addr: "localhost:15002"},
		{sql: "SELECT * FROM users WHERE id = 1", tx: true, addr: "localhost:15001"},
		{sql: "SELECT * FROM users WHERE id = 1 FOR UPDATE", addr: "localhost:15001"},
		{sql: "UPDATE users SET name = 'A' WHERE id = 1", addr: "localhost:15001"},
		{sql: "DELETE FROM users WHERE id = 1", addr: "localhost:15001"},
		{sql: "INSERT INTO users (id,name) VALUES (5001,'A')", addr: "localhost:15002"},
		{sql: "SELECT * FROM users", scatter: true},
		{sql: "SELECT * FROM users WHERE id = 10000", wantErr: true},
		{sql: "INSERT INTO users (id) VALUES (1),(5001)", wantErr: true},
		{sql: "INSERT INTO users (name) VALUES ('A')", wantErr: true},
		{sql: "UPDATE users SET id = 5001 WHERE id = 1", wantErr: true},
		{sql: "SELECT * FROM users; DELETE FROM users", wantErr: true},
		{sql: "SELEC broken", wantErr: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			result, err := r.Route(tc.sql, tc.tx)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error=%v, wantErr=%v", err, tc.wantErr)
			}
			if err != nil {
				return
			}
			if result.Scatter != tc.scatter {
				t.Fatalf("scatter=%v", result.Scatter)
			}
			if tc.addr != "" && (len(result.Tablets) != 1 || result.Tablets[0].String() != tc.addr) {
				t.Fatalf("wrong target: %+v", result)
			}
			if tc.scatter && len(result.Tablets) != 2 {
				t.Fatalf("scatter reached %d shards", len(result.Tablets))
			}
		})
	}
	if r.ShardCount() != 2 {
		t.Fatal("included another keyspace")
	}
	for i := 0; i < 20; i++ {
		if r.GetShardSummary()[0].Shard != "a" {
			t.Fatal("unstable shard order")
		}
	}
}
func TestMissingPrimaryCannotReturnPartialScatter(t *testing.T) {
	r := testRouter(t)
	r.Sync([]topology.Tablet{{Keyspace: "test", Shard: "a", Type: "PRIMARY", Addr: "localhost:15001", KeyRangeEnd: 5000}, {Keyspace: "test", Shard: "b", Type: "REPLICA", Addr: "localhost:15003", KeyRangeStart: 5000, KeyRangeEnd: 10000}})
	if _, err := r.Route("DELETE FROM users", false); err == nil {
		t.Fatal("allowed partial scatter write")
	}
}
