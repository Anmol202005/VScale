package aggregate

import (
	"math"
	"strings"
	"testing"

	pb "github.com/Anmol202005/VScale/proto/tablet"
)

func response(cols []string, rows ...[]string) *pb.QueryResponse {
	result := &pb.QueryResult{Columns: cols}
	for _, row := range rows {
		result.Rows = append(result.Rows, &pb.Row{Values: row})
	}
	return &pb.QueryResponse{Results: []*pb.QueryResult{result}}
}
func TestWeightedAverage(t *testing.T) {
	plan, err := ExtractPlan("SELECT AVG(score), SUM(score), COUNT(*) FROM users")
	if err != nil {
		t.Fatal(err)
	}
	rewritten, err := StripForScatter("SELECT AVG(score), SUM(score), COUNT(*) FROM users")
	if err != nil || !strings.Contains(strings.ToLower(rewritten), "count(score)") {
		t.Fatalf("missing AVG denominator: %s, %v", rewritten, err)
	}
	result, err := MergeScatterResponses(plan, response([]string{"avg", "sum", "count", "count"}, []string{"100", "100", "1", "1"}, []string{"20", "60", "3", "3"}))
	if err != nil {
		t.Fatal(err)
	}
	values := result.Results[0].Rows[0].Values
	if values[0] != "40" || values[1] != "160" || values[2] != "4" {
		t.Fatalf("wrong weighted average: %v", values)
	}
	if len(result.Results[0].Columns) != 3 {
		t.Fatal("hidden count leaked")
	}
}
func TestMergePreservesTextAndDeduplicates(t *testing.T) {
	plan, err := ExtractPlan("SELECT DISTINCT name FROM users")
	if err != nil {
		t.Fatal(err)
	}
	result, err := MergeScatterResponses(plan, response([]string{"name"}, []string{"001"}, []string{"1"}, []string{""}, []string{"NULL"}, []string{"001"}))
	if err != nil {
		t.Fatal(err)
	}
	rows := result.Results[0].Rows
	if len(rows) != 4 || rows[0].Values[0] != "001" || rows[2].Values[0] != "" || rows[3].Values[0] != "NULL" {
		t.Fatalf("text corrupted: %v", rows)
	}
}
func TestOffsetWithoutLimitAndNullOrdering(t *testing.T) {
	plan, err := ExtractPlan("SELECT id FROM users ORDER BY id OFFSET 1")
	if err != nil {
		t.Fatal(err)
	}
	result, err := MergeScatterResponses(plan, response([]string{"id"}, []string{"<nil>"}, []string{"10"}, []string{"2"}))
	if err != nil {
		t.Fatal(err)
	}
	rows := result.Results[0].Rows
	if len(rows) != 2 || rows[0].Values[0] != "10" || rows[1].Values[0] != "<nil>" {
		t.Fatalf("wrong offset/order: %v", rows)
	}
}
func TestInvalidShardResultsReturnErrors(t *testing.T) {
	r := response([]string{"id"}, []string{"1"})
	r.Results = append(r.Results, &pb.QueryResult{Columns: []string{"other"}})
	if _, err := MergeScatterResponses(nil, r); err == nil {
		t.Fatal("accepted mismatched shard columns")
	}
	if _, err := MergeScatterResponses(nil, response([]string{"id"}, []string{})); err == nil {
		t.Fatal("accepted malformed row")
	}
}
func TestUnsupportedScatterAggregates(t *testing.T) {
	for _, sql := range []string{"SELECT id, COUNT(*) FROM users GROUP BY id", "SELECT COUNT(DISTINCT name) FROM users", "SELECT SUM(score) FILTER (WHERE id > 1) FROM users", "SELECT AVG(score) OVER () FROM users"} {
		if _, err := ExtractPlan(sql); err == nil {
			t.Fatalf("silently accepted %s", sql)
		}
	}
}
func TestLimitDoesNotOverflow(t *testing.T) {
	rows := [][]interface{}{{1}, {2}}
	if got := applyLimitOffset(rows, 1, math.MaxInt64); len(got) != 1 {
		t.Fatalf("unexpected rows %v", got)
	}
}
