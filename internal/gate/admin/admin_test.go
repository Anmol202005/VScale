package admin

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Anmol202005/VScale/internal/gate/coordinator"
	"github.com/Anmol202005/VScale/internal/gate/gateway"
	"github.com/Anmol202005/VScale/internal/gate/router"
	"github.com/Anmol202005/VScale/internal/gate/session"
	"github.com/Anmol202005/VScale/internal/topology"
	"github.com/Anmol202005/VScale/internal/vschema"
)

func testServer(t *testing.T) *Server {
	t.Helper()
	vs := &vschema.VSchema{Keyspace: "test", ShardedTables: map[string]string{"users": "id"}}
	r := router.NewRouter(vs)
	t.Cleanup(r.Close)
	sm := session.NewManager(time.Hour)
	t.Cleanup(sm.Close)
	topo, err := topology.NewEtcdTopology([]string{"localhost:2379"}, "/test/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = topo.Close() })
	return New(":0", r, sm, gateway.New(r, sm, coordinator.New(r, sm)), topo, vs)
}
func TestQueryValidation(t *testing.T) {
	s := testServer(t)
	for _, body := range []string{`{}`, `{"sql":"BEGIN"}`, `{"sql":"SELECT 1; DELETE FROM users"}`, `{"sql":"SELECT 1","unknown":true}`, `{"sql":"SELECT 1"} {}`, `{"sql":"` + strings.Repeat("x", 65536) + `"}`} {
		req := httptest.NewRequest(http.MethodPost, "/api/query", strings.NewReader(body))
		w := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status=%d for %.50s", w.Code, body)
		}
		var data map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &data); err != nil {
			t.Fatal(err)
		}
	}
	if s.sessMgr.Count() != 0 {
		t.Fatal("console leaked a session")
	}
}
func TestDashboardAndDegradedHealth(t *testing.T) {
	s := testServer(t)
	for _, path := range []string{"/", "/assets/app.js", "/assets/style.css", "/api/overview"} {
		w := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 {
			t.Fatalf("%s: %d", path, w.Code)
		}
		if w.Header().Get("Content-Security-Policy") == "" {
			t.Fatal("missing security policy")
		}
	}
	if s.health()["status"] != "degraded" {
		t.Fatal("empty topology reported healthy")
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{{"GET", "/missing", 404}, {"POST", "/api/health", 405}, {"GET", "/api/query", 405}} {
		w := httptest.NewRecorder()
		s.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Fatalf("%s %s: %d", tc.method, tc.path, w.Code)
		}
	}
}
