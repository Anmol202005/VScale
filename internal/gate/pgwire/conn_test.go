package pgwire

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/Anmol202005/VScale/internal/gate/coordinator"
	"github.com/Anmol202005/VScale/internal/gate/gateway"
	"github.com/Anmol202005/VScale/internal/gate/router"
	"github.com/Anmol202005/VScale/internal/gate/session"
	"github.com/Anmol202005/VScale/internal/vschema"
	pb "github.com/Anmol202005/VScale/proto/tablet"
	"github.com/jackc/pgproto3/v2"
)

func testConn(t *testing.T) (*Conn, *bytes.Buffer) {
	t.Helper()
	r := router.NewRouter(&vschema.VSchema{Keyspace: "test"})
	t.Cleanup(r.Close)
	sm := session.NewManager(time.Hour)
	t.Cleanup(sm.Close)
	output := &bytes.Buffer{}
	return &Conn{backend: pgproto3.NewBackend(pgproto3.NewChunkReader(bytes.NewReader(nil)), output), gw: gateway.New(r, sm, coordinator.New(r, sm)), ctx: context.Background()}, output
}
func messages(t *testing.T, output *bytes.Buffer) []pgproto3.BackendMessage {
	t.Helper()
	frontend := pgproto3.NewFrontend(pgproto3.NewChunkReader(bytes.NewReader(output.Bytes())), io.Discard)
	var result []pgproto3.BackendMessage
	for {
		msg, err := frontend.Receive()
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		result = append(result, msg)
	}
	output.Reset()
	return result
}
func TestEmptyQueriesSendReady(t *testing.T) {
	for _, query := range []string{"", "   ", "-- empty"} {
		c, out := testConn(t)
		if err := c.handleQuery(query); err != nil {
			t.Fatal(err)
		}
		got := messages(t, out)
		if len(got) != 2 {
			t.Fatalf("query %q: %d messages", query, len(got))
		}
		if _, ok := got[0].(*pgproto3.EmptyQueryResponse); !ok {
			t.Fatalf("unexpected %T", got[0])
		}
		if ready, ok := got[1].(*pgproto3.ReadyForQuery); !ok || ready.TxStatus != 'I' {
			t.Fatalf("missing idle ready: %v", got)
		}
	}
}
func TestErrorStopsBatchAndPreservesFailedTransaction(t *testing.T) {
	c, out := testConn(t)
	if err := c.handleQuery("BEGIN; SELECT * FROM users; COMMIT;"); err != nil {
		t.Fatal(err)
	}
	got := messages(t, out)
	if len(got) != 3 {
		t.Fatalf("unexpected messages %v", got)
	}
	if _, ok := got[1].(*pgproto3.ErrorResponse); !ok {
		t.Fatal("missing query error")
	}
	if ready, ok := got[2].(*pgproto3.ReadyForQuery); !ok || ready.TxStatus != 'E' {
		t.Fatal("error reset transaction state")
	}
	if c.txID == 0 || !c.txFailed {
		t.Fatal("failed transaction was lost")
	}
	if err := c.handleQuery("COMMIT"); err != nil {
		t.Fatal(err)
	}
	got = messages(t, out)
	if command := got[0].(*pgproto3.CommandComplete); string(command.CommandTag) != "ROLLBACK" {
		t.Fatal("failed transaction committed")
	}
	if c.txID != 0 || c.txFailed {
		t.Fatal("rollback did not clear transaction")
	}
}
func TestInsertCommandTag(t *testing.T) {
	c, out := testConn(t)
	if err := c.sendResult(&pb.QueryResult{Sql: "INSERT INTO users (id) VALUES (1)", RowsAffected: 1}); err != nil {
		t.Fatal(err)
	}
	got := messages(t, out)
	if string(got[0].(*pgproto3.CommandComplete).CommandTag) != "INSERT 0 1" {
		t.Fatalf("invalid PostgreSQL insert tag: %v", got)
	}
}
