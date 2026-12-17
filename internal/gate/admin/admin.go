package admin

import (
	"context"
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/Anmol202005/VScale/internal/gate/gateway"
	"github.com/Anmol202005/VScale/internal/gate/router"
	"github.com/Anmol202005/VScale/internal/gate/session"
	"github.com/Anmol202005/VScale/internal/parser"
	"github.com/Anmol202005/VScale/internal/topology"
	"github.com/Anmol202005/VScale/internal/vschema"
	pb "github.com/Anmol202005/VScale/proto/tablet"
)

//go:embed static/*
var assets embed.FS

type Server struct {
	httpServer *http.Server
	mux        *http.ServeMux
	router     *router.Router
	sessMgr    *session.Manager
	gw         *gateway.Gateway
	topo       *topology.EtcdTopology
	vs         *vschema.VSchema
	started    time.Time
}

func New(addr string, r *router.Router, sm *session.Manager, gw *gateway.Gateway, topo *topology.EtcdTopology, vs *vschema.VSchema) *Server {
	mux := http.NewServeMux()
	s := &Server{mux: mux, router: r, sessMgr: sm, gw: gw, topo: topo, vs: vs, started: time.Now()}
	static, _ := fs.Sub(assets, "static")
	mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServer(http.FS(static))))
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /api/topology", func(w http.ResponseWriter, r *http.Request) {
		tablets := s.topo.Tablets()
		s.writeJSON(w, http.StatusOK, map[string]any{"tablets": tablets, "count": len(tablets)})
	})
	mux.HandleFunc("GET /api/shards", func(w http.ResponseWriter, r *http.Request) {
		s.writeJSON(w, http.StatusOK, s.router.GetShardSummary())
	})
	mux.HandleFunc("GET /api/sessions", func(w http.ResponseWriter, r *http.Request) { s.writeJSON(w, http.StatusOK, s.sessMgr.Summary()) })
	mux.HandleFunc("GET /api/schema", func(w http.ResponseWriter, r *http.Request) { s.writeJSON(w, http.StatusOK, s.vs) })
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) { s.writeJSON(w, http.StatusOK, s.health()) })
	mux.HandleFunc("GET /api/gateway", func(w http.ResponseWriter, r *http.Request) { s.writeJSON(w, http.StatusOK, s.gatewayInfo()) })
	mux.HandleFunc("GET /api/overview", s.handleOverview)
	mux.HandleFunc("POST /api/query", s.handleQuery)
	s.httpServer = &http.Server{Addr: addr, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	}), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	return s
}

func (s *Server) Serve() error { return s.httpServer.ListenAndServe() }
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.httpServer.Shutdown(ctx)
}
func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	data, err := assets.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "dashboard unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(data)
}
func (s *Server) health() map[string]any {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	shards := s.router.GetShardSummary()
	status := "ok"
	if len(shards) == 0 {
		status = "degraded"
	}
	for _, shard := range shards {
		if shard.Primary == "" {
			status = "degraded"
		}
	}
	return map[string]any{"status": status, "shards": len(shards), "tablets": len(s.topo.Tablets()), "sessions": s.sessMgr.Count(), "goroutines": runtime.NumGoroutine(), "memory_mb": float64(m.Alloc) / 1024 / 1024, "uptime_seconds": int64(time.Since(s.started).Seconds()), "started_at": s.started.UTC().Format(time.RFC3339), "timestamp": time.Now().UTC().Format(time.RFC3339Nano)}
}
func (s *Server) gatewayInfo() map[string]any {
	return map[string]any{"has_coordinator": s.gw != nil, "has_router": s.router != nil, "has_session_manager": s.sessMgr != nil, "metrics": s.gw.Metrics()}
}
func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]any{"health": s.health(), "shards": s.router.GetShardSummary(), "tablets": s.topo.Tablets(), "sessions": s.sessMgr.Summary(), "schema": s.vs, "gateway": s.gatewayInfo()})
}
func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var req struct {
		SQL string `json:"sql"`
	}
	if err := decoder.Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid query body: "+err.Error())
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		s.writeError(w, http.StatusBadRequest, "body must contain one JSON object")
		return
	}
	req.SQL = strings.TrimSpace(req.SQL)
	stmts, err := parser.Parse(req.SQL)
	if err != nil || len(stmts) != 1 {
		s.writeError(w, http.StatusBadRequest, "enter one valid SQL statement")
		return
	}
	if parser.IsBegin(stmts[0]) || parser.IsCommit(stmts[0]) || parser.IsRollback(stmts[0]) {
		s.writeError(w, http.StatusBadRequest, "use a PostgreSQL client for interactive transactions")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	started := time.Now()
	resp, err := s.gw.Execute(ctx, &pb.QueryRequest{Sql: req.SQL})
	if err != nil {
		s.writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	results := make([]map[string]any, 0, len(resp.Results))
	for _, qr := range resp.Results {
		cols := append([]string{}, qr.Columns...)
		rows := make([][]any, 0, len(qr.Rows))
		for _, row := range qr.Rows {
			vals := make([]any, len(row.Values))
			for i, v := range row.Values {
				if v != "<nil>" {
					vals[i] = v
				}
			}
			rows = append(rows, vals)
		}
		results = append(results, map[string]any{"sql": qr.Sql, "columns": cols, "rows": rows, "rows_affected": qr.RowsAffected})
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"results": results, "transaction_id": resp.TransactionId, "duration_ms": float64(time.Since(started)) / 1e6})
}
func (s *Server) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, map[string]string{"error": message})
}
func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
