package gateway

import (
	"context"
	"github.com/Anmol202005/VScale/internal/topology"
	"google.golang.org/grpc"
	"net"
	"testing"
	"time"

	"github.com/Anmol202005/VScale/internal/gate/coordinator"
	"github.com/Anmol202005/VScale/internal/gate/router"
	"github.com/Anmol202005/VScale/internal/gate/session"
	"github.com/Anmol202005/VScale/internal/vschema"
	pb "github.com/Anmol202005/VScale/proto/tablet"
)

func TestRequestValidationAndSessionCleanup(t *testing.T) {
	r := router.NewRouter(&vschema.VSchema{Keyspace: "test"})
	defer r.Close()
	sm := session.NewManager(time.Hour)
	defer sm.Close()
	g := New(r, sm, coordinator.New(r, sm))
	ctx := context.Background()
	for _, req := range []*pb.QueryRequest{nil, {Sql: "SELECT 1; DELETE FROM users"}, {Sql: "SELECT * FROM users"}} {
		if _, err := g.Execute(ctx, req); err == nil {
			t.Fatalf("expected error for %v", req)
		}
	}
	for _, action := range []string{"COMMIT", "ROLLBACK"} {
		resp, err := g.Execute(ctx, &pb.QueryRequest{Sql: "BEGIN"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := g.Execute(ctx, &pb.QueryRequest{Sql: action, TransactionId: resp.TransactionId}); err != nil {
			t.Fatal(err)
		}
		if sm.Count() != 0 {
			t.Fatal("completed session leaked")
		}
	}
	metrics := g.Metrics()
	if metrics.Requests != 7 || metrics.Errors != 3 {
		t.Fatalf("wrong request counters %+v", metrics)
	}
}

type transactionTablet struct {
	pb.UnimplementedTabletServiceServer
}

func (transactionTablet) Execute(ctx context.Context, req *pb.QueryRequest) (*pb.QueryResponse, error) {
	return &pb.QueryResponse{TransactionId: 99, Results: []*pb.QueryResult{{Sql: req.Sql, Columns: []string{"id"}, Rows: []*pb.Row{{Values: []string{"1"}}}}}}, nil
}
func (transactionTablet) Rollback(ctx context.Context, req *pb.RollbackRequest) (*pb.RollbackResponse, error) {
	return &pb.RollbackResponse{RolledBack: true}, nil
}
func TestGatewayKeepsGlobalTransactionID(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterTabletServiceServer(server, transactionTablet{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	r := router.NewRouter(&vschema.VSchema{Keyspace: "test", ShardedTables: map[string]string{"users": "id"}})
	t.Cleanup(r.Close)
	r.Sync([]topology.Tablet{{Keyspace: "test", Shard: "a", Type: "PRIMARY", Addr: listener.Addr().String(), KeyRangeEnd: 5000}})
	sm := session.NewManager(time.Hour)
	t.Cleanup(sm.Close)
	g := New(r, sm, coordinator.New(r, sm))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	begin, err := g.Execute(ctx, &pb.QueryRequest{Sql: "BEGIN"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := g.Execute(ctx, &pb.QueryRequest{Sql: "SELECT id FROM users WHERE id = 1", TransactionId: begin.TransactionId})
	if err != nil {
		t.Fatal(err)
	}
	if result.TransactionId != begin.TransactionId {
		t.Fatalf("tablet transaction ID leaked: got %d, want %d", result.TransactionId, begin.TransactionId)
	}
	if _, err := g.Execute(ctx, &pb.QueryRequest{Sql: "ROLLBACK", TransactionId: result.TransactionId}); err != nil {
		t.Fatal(err)
	}
}
