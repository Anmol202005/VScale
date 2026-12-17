package server

import (
	"math/big"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestWireValue(t *testing.T) {
	for _, tc := range []struct {
		value any
		want  string
	}{
		{pgtype.Numeric{Int: big.NewInt(8875), Exp: -2, Valid: true}, "88.75"},
		{pgtype.Numeric{}, "<nil>"},
		{nil, "<nil>"},
		{"001", "001"},
		{int64(700), "700"},
		{time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC), "2026-12-17T10:00:00Z"},
	} {
		if got := wireValue(tc.value); got != tc.want {
			t.Fatalf("wireValue(%v)=%q, want %q", tc.value, got, tc.want)
		}
	}
}
