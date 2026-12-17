package router

import (
	"fmt"
	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"
	"log"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/auxten/postgresql-parser/pkg/sql/parser"

	"github.com/Anmol202005/VScale/internal/gate/client"
	ourparser "github.com/Anmol202005/VScale/internal/parser"
	"github.com/Anmol202005/VScale/internal/topology"
	"github.com/Anmol202005/VScale/internal/vschema"
)

type QueryType int

const (
	QueryTypeUnknown QueryType = iota
	QueryTypeRead
	QueryTypeWrite
)

type RouteResult struct {
	Tablets   []*client.TabletClient
	Scatter   bool
	TxControl bool
	Write     bool
}

type shardGroup struct {
	keyspace      string
	shard         string
	keyRangeStart int64
	keyRangeEnd   int64
	primary       topology.Tablet
	replicas      []topology.Tablet
}

func (sg *shardGroup) contains(key int64) bool {
	return key >= sg.keyRangeStart && key < sg.keyRangeEnd
}

type Router struct {
	mu sync.RWMutex

	clients map[string]*client.TabletClient

	shardGroups map[string]*shardGroup

	orderedKeys []string

	replicaCursor atomic.Int64

	vs *vschema.VSchema
}

func NewRouter(vs *vschema.VSchema) *Router {
	return &Router{
		clients:     make(map[string]*client.TabletClient),
		shardGroups: make(map[string]*shardGroup),
		vs:          vs,
	}
}

func (r *Router) Sync(tablets []topology.Tablet) {
	want := make(map[string]topology.Tablet, len(tablets))
	for _, t := range tablets {
		if t.Keyspace != r.vs.Keyspace || (t.Type != "PRIMARY" && t.Type != "REPLICA" && t.Type != "RDONLY") {
			continue
		}
		want[t.Addr] = t
	}

	newGroups := make(map[string]*shardGroup)
	for _, t := range want {
		key := t.Keyspace + "/" + t.Shard
		g, ok := newGroups[key]
		if !ok {
			g = &shardGroup{
				keyspace:      t.Keyspace,
				shard:         t.Shard,
				keyRangeStart: t.KeyRangeStart,
				keyRangeEnd:   t.KeyRangeEnd,
			}
			newGroups[key] = g
		}
		if t.Type == "PRIMARY" {
			g.primary = t
		} else {
			g.replicas = append(g.replicas, t)
		}
	}

	for _, g := range newGroups {
		sort.Slice(g.replicas, func(i, j int) bool { return g.replicas[i].Addr < g.replicas[j].Addr })
		if g.primary.Addr != "" {
			if g.keyRangeStart == 0 && g.keyRangeEnd == 0 {
				g.keyRangeStart = g.primary.KeyRangeStart
				g.keyRangeEnd = g.primary.KeyRangeEnd
			}
		} else if len(g.replicas) > 0 {
			if g.keyRangeStart == 0 && g.keyRangeEnd == 0 {
				g.keyRangeStart = g.replicas[0].KeyRangeStart
				g.keyRangeEnd = g.replicas[0].KeyRangeEnd
			}
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	for addr, c := range r.clients {
		if _, exists := want[addr]; !exists {
			c.Close()
			delete(r.clients, addr)
			log.Printf("router: tablet at %s removed", addr)
		}
	}

	for addr := range want {
		if _, exists := r.clients[addr]; exists {
			continue
		}
		tc, err := client.NewTabletClient(addr)
		if err != nil {
			log.Printf("router: failed to connect to new tablet at %s: %v", addr, err)
			continue
		}
		r.clients[addr] = tc
		log.Printf("router: tablet at %s added", addr)
	}

	r.shardGroups = newGroups
	r.orderedKeys = make([]string, 0, len(newGroups))
	for k := range newGroups {
		r.orderedKeys = append(r.orderedKeys, k)
	}
	sort.Strings(r.orderedKeys)
}

func (r *Router) Route(query string, inTransaction bool) (RouteResult, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.orderedKeys) == 0 {
		return RouteResult{}, nil
	}

	stmts, err := parser.Parse(query)
	if err != nil {
		return RouteResult{}, fmt.Errorf("router: invalid SQL: %w", err)
	}
	if len(stmts) != 1 {
		return RouteResult{}, fmt.Errorf("router: exactly one statement is required")
	}
	stmt := stmts[0]

	if ourparser.IsBegin(stmt) || ourparser.IsCommit(stmt) || ourparser.IsRollback(stmt) {
		return RouteResult{TxControl: true}, nil
	}

	isWrite := ourparser.IsWrite(stmt)
	qtype := QueryTypeRead
	if isWrite {
		qtype = QueryTypeWrite
	}

	table, err := ourparser.GetTableName(stmt)
	if err != nil {
		return r.routeScatter(qtype, inTransaction)
	}

	if table != "" {
		if shardCol, sharded := r.vs.ShardKeyColumn(table); sharded {
			if update, ok := stmt.AST.(*tree.Update); ok {
				for _, expr := range update.Exprs {
					for _, name := range expr.Names {
						if string(name) == shardCol {
							return RouteResult{}, fmt.Errorf("router: updating the shard key %q is not supported", shardCol)
						}
					}
				}
			}
			if valStr, found := ourparser.EqualityValue(stmt, shardCol); found {
				key, err := strconv.ParseInt(valStr, 10, 64)
				if err == nil {
					if target := r.tabletForKeyLocked(key, qtype, inTransaction); target != nil {
						return RouteResult{
							Tablets: []*client.TabletClient{target},
							Write:   isWrite,
						}, nil
					}
					return RouteResult{}, fmt.Errorf("router: no available tablet for shard key %d", key)
				}
			}
			if _, ok := stmt.AST.(*tree.Insert); ok {
				return RouteResult{}, fmt.Errorf("router: sharded INSERT requires one row with a literal integer %q", shardCol)
			}
		}
	}
	return r.routeScatter(qtype, inTransaction)
}

func (r *Router) routeScatter(qtype QueryType, inTransaction bool) (RouteResult, error) {
	result := r.scatterResult(qtype, inTransaction)
	if len(result.Tablets) != len(r.orderedKeys) {
		return RouteResult{}, fmt.Errorf("router: one or more shards have no available tablet")
	}
	return result, nil
}

func (r *Router) PickOneForRead(g *shardGroup) *client.TabletClient {
	if len(g.replicas) > 0 {
		idx := int(r.replicaCursor.Add(1)-1) % len(g.replicas)
		return r.clients[g.replicas[idx].Addr]
	}
	return r.clients[g.primary.Addr]
}

func (r *Router) PickOneForWrite(g *shardGroup) *client.TabletClient {
	return r.clients[g.primary.Addr]
}

func (r *Router) tabletForKeyLocked(key int64, qtype QueryType, inTransaction bool) *client.TabletClient {
	for _, g := range r.shardGroups {
		if g.contains(key) {
			if inTransaction || qtype == QueryTypeWrite {
				return r.PickOneForWrite(g)
			}
			return r.PickOneForRead(g)
		}
	}
	return nil
}

func (r *Router) scatterResult(qtype QueryType, inTransaction bool) RouteResult {
	all := make([]*client.TabletClient, 0, len(r.orderedKeys))
	for _, key := range r.orderedKeys {
		g := r.shardGroups[key]
		if g == nil {
			continue
		}
		var tc *client.TabletClient
		if inTransaction || qtype == QueryTypeWrite {
			tc = r.PickOneForWrite(g)
		} else {
			tc = r.PickOneForRead(g)
		}
		if tc != nil {
			all = append(all, tc)
		}
	}
	return RouteResult{Tablets: all, Scatter: true, Write: qtype == QueryTypeWrite}
}

func (r *Router) GetClient(addr string) *client.TabletClient {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.clients[addr]
}

func (r *Router) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.clients {
		c.Close()
	}
}

func (r *Router) GetShardInfo() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := ""
	for _, key := range r.orderedKeys {
		g := r.shardGroups[key]
		if g == nil {
			continue
		}
		out += fmt.Sprintf("shard %s/%s [%d,%d): PRIMARY=%s REPLICAS=%d\n",
			g.keyspace, g.shard, g.keyRangeStart, g.keyRangeEnd,
			g.primary.Addr, len(g.replicas))
	}
	return out
}

type ShardSummary struct {
	Keyspace      string   `json:"keyspace"`
	Shard         string   `json:"shard"`
	KeyRangeStart int64    `json:"key_range_start"`
	KeyRangeEnd   int64    `json:"key_range_end"`
	Primary       string   `json:"primary"`
	Replicas      []string `json:"replicas"`
}

func (r *Router) GetShardSummary() []ShardSummary {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ShardSummary, 0, len(r.orderedKeys))
	for _, key := range r.orderedKeys {
		g := r.shardGroups[key]
		if g == nil {
			continue
		}
		replicas := make([]string, 0, len(g.replicas))
		for _, rep := range g.replicas {
			replicas = append(replicas, rep.Addr)
		}
		primary := ""
		if g.primary.Addr != "" {
			primary = g.primary.Addr
		}
		out = append(out, ShardSummary{
			Keyspace:      g.keyspace,
			Shard:         g.shard,
			KeyRangeStart: g.keyRangeStart,
			KeyRangeEnd:   g.keyRangeEnd,
			Primary:       primary,
			Replicas:      replicas,
		})
	}
	return out
}

func (r *Router) ShardCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.orderedKeys)
}
