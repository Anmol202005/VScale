package gateway

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Anmol202005/VScale/internal/gate/aggregate"
	"github.com/Anmol202005/VScale/internal/gate/coordinator"
	"github.com/Anmol202005/VScale/internal/gate/router"
	"github.com/Anmol202005/VScale/internal/gate/session"
	ourparser "github.com/Anmol202005/VScale/internal/parser"
	pb "github.com/Anmol202005/VScale/proto/tablet"
)

type Gateway struct {
	router         *router.Router
	sessMgr        *session.Manager
	coordinator    *coordinator.Coordinator
	requests       atomic.Uint64
	failures       atomic.Uint64
	durationNS     atomic.Uint64
	pointQueries   atomic.Uint64
	scatterQueries atomic.Uint64
}

func New(r *router.Router, sm *session.Manager, coord *coordinator.Coordinator) *Gateway {
	return &Gateway{
		router:      r,
		sessMgr:     sm,
		coordinator: coord,
	}
}

func (g *Gateway) Execute(ctx context.Context, req *pb.QueryRequest) (response *pb.QueryResponse, execErr error) {
	started := time.Now()
	g.requests.Add(1)
	defer func() {
		g.durationNS.Add(uint64(time.Since(started)))
		if execErr != nil {
			g.failures.Add(1)
		}
	}()
	if req == nil {
		return nil, fmt.Errorf("gateway: query request is required")
	}
	stmts, err := ourparser.Parse(req.Sql)
	if err != nil {
		return nil, fmt.Errorf("gateway: parse failed: %w", err)
	}
	if len(stmts) == 0 {
		return &pb.QueryResponse{}, nil
	}
	if len(stmts) != 1 {
		return nil, fmt.Errorf("gateway: send one SQL statement per request")
	}
	stmt := stmts[0]

	if ourparser.IsBegin(stmt) {
		return g.handleBegin(req.TransactionId)
	}
	if ourparser.IsCommit(stmt) {
		return g.handleCommit(ctx, req.TransactionId)
	}
	if ourparser.IsRollback(stmt) {
		return g.handleRollback(ctx, req.TransactionId)
	}

	if req.TransactionId == 0 {
		return g.executeAutocommit(ctx, req.Sql)
	}

	sess, err := g.sessMgr.Get(req.TransactionId)
	if err != nil {
		return nil, fmt.Errorf("gateway: invalid transaction id %d: %w", req.TransactionId, err)
	}
	resp, err := g.coordinator.Execute(ctx, sess, req.Sql)
	if err != nil {
		return nil, err
	}
	resp.TransactionId = sess.ID
	return resp, nil
}

func (g *Gateway) handleBegin(txID int64) (*pb.QueryResponse, error) {
	if txID != 0 {

		sess, err := g.sessMgr.Get(txID)
		if err != nil {
			return nil, fmt.Errorf("gateway: cannot BEGIN inside invalid session %d: %w", txID, err)
		}
		if sess.GetState() == session.InTransaction {
			return &pb.QueryResponse{TransactionId: txID, Results: []*pb.QueryResult{{Sql: "BEGIN"}}}, nil
		}
		sess.SetState(session.InTransaction)
		sess.ClearParticipants()
		return &pb.QueryResponse{TransactionId: txID, Results: []*pb.QueryResult{{Sql: "BEGIN"}}}, nil
	}

	sess, err := g.coordinator.Begin()
	if err != nil {
		return nil, fmt.Errorf("gateway: failed to begin transaction: %w", err)
	}
	return &pb.QueryResponse{
		TransactionId: sess.ID,
		Results:       []*pb.QueryResult{{Sql: "BEGIN"}},
	}, nil
}

func (g *Gateway) handleCommit(ctx context.Context, txID int64) (*pb.QueryResponse, error) {
	if txID == 0 {
		return nil, fmt.Errorf("gateway: no active transaction to commit")
	}
	sess, err := g.sessMgr.Get(txID)
	if err != nil {
		return nil, fmt.Errorf("gateway: cannot commit invalid transaction %d: %w", txID, err)
	}
	resp, err := g.coordinator.Commit(ctx, sess)
	if err != nil {
		return nil, fmt.Errorf("gateway: commit failed: %w", err)
	}
	g.sessMgr.Remove(txID)
	resp.TransactionId = 0
	return resp, nil
}

func (g *Gateway) handleRollback(ctx context.Context, txID int64) (*pb.QueryResponse, error) {
	if txID == 0 {
		return nil, fmt.Errorf("gateway: no active transaction to rollback")
	}
	sess, err := g.sessMgr.Get(txID)
	if err != nil {
		return nil, fmt.Errorf("gateway: cannot rollback invalid transaction %d: %w", txID, err)
	}
	resp, err := g.coordinator.Rollback(ctx, sess)
	if err != nil {
		return nil, fmt.Errorf("gateway: rollback failed: %w", err)
	}
	g.sessMgr.Remove(txID)
	resp.TransactionId = 0
	return resp, nil
}

func (g *Gateway) executeAutocommit(ctx context.Context, sql string) (*pb.QueryResponse, error) {
	result, err := g.router.Route(sql, false)
	if err != nil {
		return nil, fmt.Errorf("gateway: routing failed: %w", err)
	}
	if len(result.Tablets) == 0 {
		return nil, fmt.Errorf("gateway: no tablets available")
	}

	if result.TxControl {
		return nil, fmt.Errorf("gateway: unexpected transaction control in autocommit")
	}

	if result.Scatter {
		g.scatterQueries.Add(1)
	} else {
		g.pointQueries.Add(1)
	}

	if len(result.Tablets) == 1 {
		return result.Tablets[0].Execute(ctx, &pb.QueryRequest{Sql: sql})
	}

	plan, err := aggregate.ExtractPlan(sql)
	if err != nil {
		return nil, err
	}
	execSQL := sql
	if plan != nil && plan.NeedsShardRewrite() {
		execSQL, err = aggregate.StripForScatter(sql)
		if err != nil {
			return nil, err
		}
	}

	merged := &pb.QueryResponse{}
	for _, t := range result.Tablets {
		resp, err := t.Execute(ctx, &pb.QueryRequest{Sql: execSQL})
		if err != nil {
			return nil, fmt.Errorf("gateway: scatter query failed on one tablet: %w", err)
		}
		merged.Results = append(merged.Results, resp.Results...)
	}

	if plan != nil && (plan.HasAgg || plan.Distinct || len(plan.OrderBy) > 0 || plan.Limit >= 0 || plan.Offset > 0) {
		merged, err = aggregate.MergeScatterResponses(plan, merged)
		if err != nil {
			return nil, fmt.Errorf("gateway: aggregation failed: %w", err)
		}
	}

	return merged, nil
}

type Metrics struct {
	Requests         uint64  `json:"requests"`
	Errors           uint64  `json:"errors"`
	PointQueries     uint64  `json:"point_queries"`
	ScatterQueries   uint64  `json:"scatter_queries"`
	AverageLatencyMS float64 `json:"average_latency_ms"`
}

func (g *Gateway) Metrics() Metrics {
	n := g.requests.Load()
	avg := float64(0)
	if n > 0 {
		avg = float64(g.durationNS.Load()) / float64(n) / 1e6
	}
	return Metrics{n, g.failures.Load(), g.pointQueries.Load(), g.scatterQueries.Load(), avg}
}

func (g *Gateway) Health(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	shards := g.router.GetShardSummary()
	if len(shards) == 0 {
		return &pb.HealthResponse{Healthy: false}, nil
	}
	for _, shard := range shards {
		tc := g.router.GetClient(shard.Primary)
		if tc == nil {
			return &pb.HealthResponse{Healthy: false}, nil
		}
		resp, err := tc.Health(ctx, req)
		if err != nil || !resp.Healthy {
			return &pb.HealthResponse{Healthy: false}, nil
		}
	}
	return &pb.HealthResponse{Healthy: true}, nil
}
