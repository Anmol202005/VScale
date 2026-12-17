package session

import (
	"testing"
	"time"
)

func TestSessionLifecycle(t *testing.T) {
	m := NewManager(time.Hour)
	defer m.Close()
	active := m.Create()
	active.SetState(InTransaction)
	idle := m.Create()
	for _, s := range []*Session{active, idle} {
		s.mu.Lock()
		s.lastUsed = time.Now().Add(-2 * time.Hour)
		s.mu.Unlock()
	}
	m.reapOnce()
	if _, err := m.Get(active.ID); err != nil {
		t.Fatal("reaper orphaned an active transaction")
	}
	if _, err := m.Get(idle.ID); err == nil {
		t.Fatal("idle session not reaped")
	}
	m.Close()
}
func TestSummaryIsStable(t *testing.T) {
	m := NewManager(time.Hour)
	defer m.Close()
	s := m.Create()
	s.SetLocalTxID("z", 2)
	s.SetLocalTxID("a", 1)
	m.Create()
	for i := 0; i < 10; i++ {
		summary := m.Summary()
		if summary.Sessions[0].ID != s.ID || summary.Sessions[0].ShardAddrs[0] != "a" {
			t.Fatalf("unstable summary %+v", summary)
		}
	}
}
