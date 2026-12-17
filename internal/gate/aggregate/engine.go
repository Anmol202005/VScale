package aggregate

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/auxten/postgresql-parser/pkg/sql/parser"
	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	pb "github.com/Anmol202005/VScale/proto/tablet"
)

type Direction int

const (
	Asc Direction = iota
	Desc
)

type OrderColumn struct {
	Name      string
	Direction Direction
}

type AggType int

const (
	AggCount AggType = iota
	AggSum
	AggMax
	AggMin
	AggAvg
)

type SelectExprInfo struct {
	IsAggregate bool
	AggType     AggType
	AggColName  string
	Alias       string
	RawExpr     string
}

type QueryPlan struct {
	Distinct    bool
	OrderBy     []OrderColumn
	Limit       int64
	Offset      int64
	Selects     []SelectExprInfo
	HasAgg      bool
	IsCountStar bool
}

func (p *QueryPlan) NeedsShardRewrite() bool {
	return p.HasAgg || len(p.OrderBy) > 0 || p.Limit >= 0 || p.Offset > 0 || p.Distinct
}

func StripForScatter(sql string) (string, error) {
	stmts, err := parser.Parse(sql)
	if err != nil || len(stmts) == 0 {
		return sql, nil
	}
	stmt := stmts[0]

	sel, ok := stmt.AST.(*tree.Select)
	if !ok {
		return sql, nil
	}
	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok {
		return sql, nil
	}

	strippedClause := &tree.SelectClause{
		Exprs:   make(tree.SelectExprs, len(clause.Exprs)),
		From:    clause.From,
		Where:   clause.Where,
		GroupBy: clause.GroupBy,
		Having:  clause.Having,
		Window:  clause.Window,
	}
	copy(strippedClause.Exprs, clause.Exprs)
	for _, expr := range clause.Exprs {
		info := analyzeSelectExpr(expr)
		if info.IsAggregate && info.AggType == AggAvg {
			count, err := parser.Parse("SELECT COUNT(" + info.AggColName + ")")
			if err != nil {
				return "", err
			}
			countExpr := count[0].AST.(*tree.Select).Select.(*tree.SelectClause).Exprs[0]
			strippedClause.Exprs = append(strippedClause.Exprs, countExpr)
		}
	}

	stripped := &tree.Select{
		With:    sel.With,
		Select:  strippedClause,
		OrderBy: nil,
		Limit:   nil,
	}

	ctx := tree.NewFmtCtx(tree.FmtSimple)
	stripped.Format(ctx)
	return ctx.CloseAndGetString(), nil
}

func ExtractPlan(sql string) (*QueryPlan, error) {
	stmts, err := parser.Parse(sql)
	if err != nil || len(stmts) == 0 {
		return &QueryPlan{Limit: -1}, nil
	}
	stmt := stmts[0]

	sel, ok := stmt.AST.(*tree.Select)
	if !ok {
		return &QueryPlan{Limit: -1}, nil
	}

	plan := &QueryPlan{Limit: -1}

	clause, ok := sel.Select.(*tree.SelectClause)
	if !ok {
		return nil, fmt.Errorf("aggregate: cross-shard set operations are not supported")
	}

	if len(clause.GroupBy) > 0 || clause.Having != nil || len(clause.Window) > 0 || sel.With != nil {
		return nil, fmt.Errorf("aggregate: cross-shard GROUP BY, HAVING, windows and CTEs are not supported")
	}
	plan.Distinct = clause.Distinct

	plan.Selects = make([]SelectExprInfo, 0, len(clause.Exprs))
	for _, expr := range clause.Exprs {
		info := analyzeSelectExpr(expr)
		if fn, ok := expr.Expr.(*tree.FuncExpr); ok {
			if fn.WindowDef != nil || fn.Filter != nil || fn.Type == tree.DistinctFuncType {
				return nil, fmt.Errorf("aggregate: cross-shard filtered, window and DISTINCT aggregates are not supported")
			}
			if !info.IsAggregate {
				return nil, fmt.Errorf("aggregate: cross-shard function %q is not supported", fn.Func.String())
			}
		}
		plan.Selects = append(plan.Selects, info)
		if info.IsAggregate {
			plan.HasAgg = true
			if info.AggType == AggCount && info.AggColName == "*" {
				plan.IsCountStar = true
			}
		}
	}

	if plan.HasAgg {
		for _, info := range plan.Selects {
			if !info.IsAggregate {
				return nil, fmt.Errorf("aggregate: cross-shard aggregate expressions must be simple COUNT, SUM, MIN, MAX or AVG calls")
			}
		}
	}
	for _, o := range sel.OrderBy {
		col := OrderColumn{
			Name:      o.Expr.String(),
			Direction: Asc,
		}
		if o.Direction == tree.Descending {
			col.Direction = Desc
		}
		plan.OrderBy = append(plan.OrderBy, col)
	}

	if sel.Limit != nil {
		if sel.Limit.Count != nil {
			n, err := strconv.ParseInt(sel.Limit.Count.String(), 10, 64)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("aggregate: LIMIT must be a non-negative integer")
			}
			plan.Limit = n
		}
		if sel.Limit.Offset != nil {
			n, err := strconv.ParseInt(sel.Limit.Offset.String(), 10, 64)
			if err != nil || n < 0 {
				return nil, fmt.Errorf("aggregate: OFFSET must be a non-negative integer")
			}
			plan.Offset = n
		}
	}

	return plan, nil
}

func analyzeSelectExpr(se tree.SelectExpr) SelectExprInfo {
	info := SelectExprInfo{
		RawExpr: se.Expr.String(),
		Alias:   string(se.As),
	}

	funcExpr, ok := se.Expr.(*tree.FuncExpr)
	if !ok {
		return info
	}

	name := strings.ToUpper(funcExpr.Func.String())
	switch name {
	case "COUNT":
		info.IsAggregate = true
		info.AggType = AggCount
		info.AggColName = aggColumnName(funcExpr)
	case "SUM":
		info.IsAggregate = true
		info.AggType = AggSum
		info.AggColName = aggColumnName(funcExpr)
	case "MAX":
		info.IsAggregate = true
		info.AggType = AggMax
		info.AggColName = aggColumnName(funcExpr)
	case "MIN":
		info.IsAggregate = true
		info.AggType = AggMin
		info.AggColName = aggColumnName(funcExpr)
	case "AVG":
		info.IsAggregate = true
		info.AggType = AggAvg
		info.AggColName = aggColumnName(funcExpr)
	}

	return info
}

func aggColumnName(fe *tree.FuncExpr) string {
	if len(fe.Exprs) == 0 {
		return "*"
	}
	return fe.Exprs[0].String()
}

func MergeScatterResponses(plan *QueryPlan, resp *pb.QueryResponse) (*pb.QueryResponse, error) {
	if plan == nil {
		plan = &QueryPlan{Limit: -1}
	}

	allRows, cols, err := flattenResults(resp)
	if err != nil {
		return nil, err
	}

	if plan.Distinct && !plan.HasAgg {
		allRows = applyDistinct(allRows)
	}

	if plan.HasAgg {
		aggRow, err := applyAggregation(plan, cols, allRows)
		if err != nil {
			return nil, err
		}
		allRows = [][]interface{}{aggRow}
		cols = cols[:len(plan.Selects)]
	}

	if len(plan.OrderBy) > 0 && len(allRows) > 1 {
		if err := sortRows(cols, allRows, plan.OrderBy); err != nil {
			return nil, err
		}
	}

	if plan.Limit >= 0 || plan.Offset > 0 {
		allRows = applyLimitOffset(allRows, plan.Offset, plan.Limit)
	}

	merged := []*pb.QueryResult{{
		Sql:     "",
		Columns: cols,
	}}
	for _, row := range allRows {
		pbRow := &pb.Row{}
		for _, v := range row {
			if v == nil {
				pbRow.Values = append(pbRow.Values, "<nil>")
			} else {
				pbRow.Values = append(pbRow.Values, fmt.Sprint(v))
			}
		}
		merged[0].Rows = append(merged[0].Rows, pbRow)
	}
	merged[0].RowsAffected = int64(len(allRows))

	return &pb.QueryResponse{Results: merged}, nil
}

func flattenResults(resp *pb.QueryResponse) (rows [][]interface{}, cols []string, err error) {
	if len(resp.Results) == 0 {
		return nil, nil, nil
	}
	cols = resp.Results[0].Columns
	for _, qr := range resp.Results {
		if !slicesEqual(qr.Columns, cols) {
			return nil, nil, fmt.Errorf("aggregate: shard result columns do not match")
		}
		for _, r := range qr.Rows {
			if len(r.Values) != len(cols) {
				return nil, nil, fmt.Errorf("aggregate: row width does not match columns")
			}
			row := make([]interface{}, len(r.Values))
			for i, v := range r.Values {
				if v == "<nil>" {
					row[i] = nil
				} else {
					row[i] = v
				}
			}
			rows = append(rows, row)
		}
	}
	return rows, cols, nil
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func applyDistinct(rows [][]interface{}) [][]interface{} {
	seen := make(map[string]bool)
	out := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		key := rowKey(row)
		if !seen[key] {
			seen[key] = true
			out = append(out, row)
		}
	}
	return out
}

func rowKey(row []interface{}) string {
	data, _ := json.Marshal(row)
	return string(data)
}

func applyAggregation(plan *QueryPlan, cols []string, rows [][]interface{}) ([]interface{}, error) {
	aggRow := make([]interface{}, len(plan.Selects))
	avgCountIdx := len(plan.Selects)

	for colIdx, sel := range plan.Selects {
		if !sel.IsAggregate {

			aggRow[colIdx] = sel.RawExpr
			continue
		}

		srcIdx := colIdx
		if srcIdx >= len(cols) {
			return nil, fmt.Errorf("aggregate: missing aggregate column")
		}

		switch sel.AggType {
		case AggCount:

			aggRow[colIdx] = aggSumInt64(rows, srcIdx)
		case AggSum:
			aggRow[colIdx] = aggSum(rows, srcIdx)
		case AggMax:
			aggRow[colIdx] = aggMax(rows, srcIdx)
		case AggMin:
			aggRow[colIdx] = aggMin(rows, srcIdx)
		case AggAvg:

			var weighted, count float64
			for _, row := range rows {
				if avgCountIdx >= len(row) {
					return nil, fmt.Errorf("aggregate: missing AVG count column")
				}
				n := toFloat64(row[avgCountIdx])
				if n > 0 && row[srcIdx] != nil {
					value := toFloat64(row[srcIdx])
					if math.IsNaN(value) || math.IsInf(value, 0) {
						return nil, fmt.Errorf("aggregate: invalid numeric AVG result")
					}
					weighted += value * n
					count += n
				}
			}
			if count > 0 {
				aggRow[colIdx] = weighted / count
			}
			avgCountIdx++
		}
	}

	return aggRow, nil
}

func aggSumInt64(rows [][]interface{}, colIdx int) int64 {
	var sum int64
	for _, r := range rows {
		if colIdx < 0 || colIdx >= len(r) || r[colIdx] == nil {
			continue
		}
		switch v := r[colIdx].(type) {
		case int64:
			sum += v
		case int:
			sum += int64(v)
		case float64:
			sum += int64(v)
		case string:
			if i, err := strconv.ParseInt(v, 10, 64); err == nil {
				sum += i
			}
		}
	}
	return sum
}

func aggSum(rows [][]interface{}, colIdx int) interface{} {
	var sum float64
	have := false
	for _, r := range rows {
		if colIdx < 0 || colIdx >= len(r) {
			continue
		}
		v := toFloat64(r[colIdx])
		if !math.IsNaN(v) {
			sum += v
			have = true
		}
	}
	if !have {
		return nil
	}
	return sum
}

func aggMax(rows [][]interface{}, colIdx int) interface{} {
	var max interface{}
	var maxComp comparableValue
	have := false
	for _, r := range rows {
		if colIdx < 0 || colIdx >= len(r) {
			continue
		}
		v := r[colIdx]
		if v == nil {
			continue
		}
		cv := newComparable(v)
		if !have || cv.greaterThan(maxComp) {
			max = v
			maxComp = cv
			have = true
		}
	}
	return max
}

func aggMin(rows [][]interface{}, colIdx int) interface{} {
	var min interface{}
	var minComp comparableValue
	have := false
	for _, r := range rows {
		if colIdx < 0 || colIdx >= len(r) {
			continue
		}
		v := r[colIdx]
		if v == nil {
			continue
		}
		cv := newComparable(v)
		if !have || cv.lessThan(minComp) {
			min = v
			minComp = cv
			have = true
		}
	}
	return min
}

func toFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case int64:
		return float64(val)
	case float64:
		return val
	case int:
		return float64(val)
	case string:
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return math.NaN()
		}
		return f
	default:
		return math.NaN()
	}
}

type comparableValue struct {
	i      int64
	f      float64
	s      string
	nilVal bool
	kind   int
}

func newComparable(v interface{}) comparableValue {
	if v == nil {
		return comparableValue{nilVal: true, kind: 3}
	}
	switch val := v.(type) {
	case int64:
		return comparableValue{i: val, kind: 0}
	case int:
		return comparableValue{i: int64(val), kind: 0}
	case float64:
		return comparableValue{f: val, kind: 1}
	case string:
		if i, err := strconv.ParseInt(val, 10, 64); err == nil {
			return comparableValue{i: i, kind: 0}
		}
		if f, err := strconv.ParseFloat(val, 64); err == nil {
			return comparableValue{f: f, kind: 1}
		}
		return comparableValue{s: val, kind: 2}
	default:
		s := fmt.Sprintf("%v", val)
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return comparableValue{i: i, kind: 0}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return comparableValue{f: f, kind: 1}
		}
		return comparableValue{s: s, kind: 2}
	}
}

func (c comparableValue) greaterThan(other comparableValue) bool {
	if c.nilVal {
		return false
	}
	if other.nilVal {
		return true
	}
	if c.kind != other.kind {

		if (c.kind == 0 || c.kind == 1) && (other.kind == 0 || other.kind == 1) {
			return c.asFloat() > other.asFloat()
		}

		return c.asString() > other.asString()
	}
	switch c.kind {
	case 0:
		return c.i > other.i
	case 1:
		return c.f > other.f
	case 2:
		return c.s > other.s
	}
	return false
}

func (c comparableValue) lessThan(other comparableValue) bool {
	if c.nilVal {
		return false
	}
	if other.nilVal {
		return true
	}
	if c.kind != other.kind {
		if (c.kind == 0 || c.kind == 1) && (other.kind == 0 || other.kind == 1) {
			return c.asFloat() < other.asFloat()
		}
		return c.asString() < other.asString()
	}
	switch c.kind {
	case 0:
		return c.i < other.i
	case 1:
		return c.f < other.f
	case 2:
		return c.s < other.s
	}
	return false
}

func (c comparableValue) equal(other comparableValue) bool {
	if c.nilVal && other.nilVal {
		return true
	}
	if c.nilVal || other.nilVal {
		return false
	}
	if c.kind != other.kind {
		if (c.kind == 0 || c.kind == 1) && (other.kind == 0 || other.kind == 1) {
			return c.asFloat() == other.asFloat()
		}
		return c.asString() == other.asString()
	}
	switch c.kind {
	case 0:
		return c.i == other.i
	case 1:
		return c.f == other.f
	case 2:
		return c.s == other.s
	}
	return false
}

func (c comparableValue) asFloat() float64 {
	if c.nilVal {
		return math.NaN()
	}
	switch c.kind {
	case 0:
		return float64(c.i)
	case 1:
		return c.f
	default:
		f, _ := strconv.ParseFloat(c.s, 64)
		return f
	}
}

func (c comparableValue) asString() string {
	if c.nilVal {
		return ""
	}
	return fmt.Sprintf("%v", c)
}

func (c comparableValue) String() string {
	if c.nilVal {
		return "NULL"
	}
	switch c.kind {
	case 0:
		return strconv.FormatInt(c.i, 10)
	case 1:
		return strconv.FormatFloat(c.f, 'f', -1, 64)
	case 2:
		return c.s
	}
	return ""
}

func sortRows(cols []string, rows [][]interface{}, orderBy []OrderColumn) error {

	colMap := make(map[string]int, len(cols))
	for i, c := range cols {
		colMap[strings.ToLower(c)] = i
	}

	orderIdx := make([]int, len(orderBy))
	for i, o := range orderBy {
		idx, ok := colMap[strings.ToLower(o.Name)]
		if !ok {

			idx, ok = colMap[o.Name]
			if !ok {
				return fmt.Errorf("aggregate: ORDER BY column %q not found in result set", o.Name)
			}
		}
		orderIdx[i] = idx
	}

	less := func(i, j int) bool {
		for k, o := range orderBy {
			idx := orderIdx[k]
			vi := newComparable(rows[i][idx])
			vj := newComparable(rows[j][idx])
			if vi.nilVal != vj.nilVal {
				if o.Direction == Desc {
					return vi.nilVal
				}
				return !vi.nilVal
			}
			if !vi.equal(vj) {
				if o.Direction == Desc {
					return vj.lessThan(vi)
				}
				return vi.lessThan(vj)
			}
		}
		return false
	}

	sort.SliceStable(rows, less)
	return nil
}

func applyLimitOffset(rows [][]interface{}, offset, limit int64) [][]interface{} {
	n := int64(len(rows))
	start := max(offset, 0)
	if start > n {
		start = n
	}
	end := n
	if limit >= 0 {
		if limit < n-start {
			end = start + limit
		}
	}
	return rows[start:end]
}
