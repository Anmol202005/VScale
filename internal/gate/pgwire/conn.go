package pgwire

import (
	"context"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgproto3/v2"

	"github.com/Anmol202005/VScale/internal/gate/gateway"
	ourparser "github.com/Anmol202005/VScale/internal/parser"
	pb "github.com/Anmol202005/VScale/proto/tablet"
)

const (
	pgTypeText    = 25
	pgTypeInt4    = 23
	pgTypeInt8    = 20
	pgTypeFloat8  = 701
	pgTypeBool    = 16
	pgTypeUnknown = 705
)

type Conn struct {
	conn           net.Conn
	backend        *pgproto3.Backend
	gw             *gateway.Gateway
	txID           int64
	txFailed       bool
	extendedFailed bool
	ctx            context.Context
	cancel         context.CancelFunc
}

func NewConn(nc net.Conn, gw *gateway.Gateway) *Conn {
	ctx, cancel := context.WithCancel(context.Background())
	return &Conn{
		conn:    nc,
		backend: pgproto3.NewBackend(pgproto3.NewChunkReader(nc), nc),
		gw:      gw,
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (c *Conn) Run() {
	defer c.close()

	if err := c.handleStartup(); err != nil {
		log.Printf("pgwire: startup failed: %v", err)
		return
	}

	for {
		if c.ctx.Err() != nil {
			return
		}

		msg, err := c.backend.Receive()
		if err != nil {
			if !isNetClosed(err) {
				log.Printf("pgwire: receive error: %v", err)
			}
			return
		}

		if c.extendedFailed {
			switch msg.(type) {
			case *pgproto3.Sync, *pgproto3.Terminate:
			default:
				continue
			}
		}
		switch m := msg.(type) {
		case *pgproto3.Query:
			if err := c.handleQuery(string(m.String)); err != nil {
				log.Printf("pgwire: query handler error: %v", err)
				return
			}
		case *pgproto3.Terminate:
			return
		case *pgproto3.Parse, *pgproto3.Bind, *pgproto3.Describe, *pgproto3.Execute:
			c.extendedFailed = true
			if c.txID != 0 {
				c.txFailed = true
			}
			if err := c.backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "0A000", Message: "extended query protocol is not supported; use simple query mode"}); err != nil {
				return
			}
		case *pgproto3.Sync:
			c.extendedFailed = false
			if err := c.sendReadyForQuery(); err != nil {
				return
			}
		case *pgproto3.Close:
			c.sendCloseComplete()
		default:
			log.Printf("pgwire: unhandled message type %T", msg)
		}
	}
}

func (c *Conn) handleStartup() error {
	for {
		msg, err := c.backend.ReceiveStartupMessage()
		if err != nil {
			return err
		}

		switch m := msg.(type) {
		case *pgproto3.StartupMessage:
			_ = m
			if err := c.sendAuthOK(); err != nil {
				return err
			}
			if err := c.sendParameterStatus("server_version", "14.0"); err != nil {
				return err
			}
			if err := c.sendParameterStatus("DateStyle", "ISO, MDY"); err != nil {
				return err
			}
			if err := c.sendReadyForQuery(); err != nil {
				return err
			}
			return nil
		case *pgproto3.SSLRequest:
			if _, err := c.conn.Write([]byte("N")); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown startup message: %T", msg)
		}
	}
}

func (c *Conn) handleQuery(sql string) error {
	sql = strings.TrimSpace(sql)
	if sql == "" {
		if err := c.backend.Send(&pgproto3.EmptyQueryResponse{}); err != nil {
			return err
		}
		return c.sendReadyForQuery()
	}

	stmts, err := ourparser.Parse(sql)
	if err != nil {
		return c.sendError(err)
	}
	if len(stmts) == 0 {
		if err := c.backend.Send(&pgproto3.EmptyQueryResponse{}); err != nil {
			return err
		}
		return c.sendReadyForQuery()
	}

	for _, stmt := range stmts {
		if c.txFailed && !ourparser.IsRollback(stmt) && !ourparser.IsCommit(stmt) {
			return c.sendError(fmt.Errorf("current transaction is aborted; issue ROLLBACK"))
		}

		if ourparser.IsBegin(stmt) {
			if err := c.handleBegin(); err != nil {
				return c.sendError(err)
			}
			continue
		}

		if ourparser.IsCommit(stmt) {
			if err := c.handleCommit(); err != nil {
				return c.sendError(err)
			}
			continue
		}

		if ourparser.IsRollback(stmt) {
			if err := c.handleRollback(); err != nil {
				return c.sendError(err)
			}
			continue
		}

		resp, err := c.gw.Execute(c.ctx, &pb.QueryRequest{Sql: stmt.SQL, TransactionId: c.txID})
		if err != nil {
			return c.sendError(err)
		}

		for _, qr := range resp.Results {
			if err := c.sendResult(qr); err != nil {
				return err
			}
		}
	}

	if c.txID != 0 {
		return c.sendReadyForQueryTx()
	}
	return c.sendReadyForQuery()
}

func (c *Conn) handleBegin() error {
	resp, err := c.gw.Execute(c.ctx, &pb.QueryRequest{Sql: "BEGIN", TransactionId: c.txID})
	if err != nil {
		return err
	}
	c.txID = resp.TransactionId
	c.txFailed = false

	cc := &pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}
	return c.backend.Send(cc)
}

func (c *Conn) handleCommit() error {
	if c.txFailed {
		return c.handleRollback()
	}
	if c.txID == 0 {
		return c.backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
	}
	resp, err := c.gw.Execute(c.ctx, &pb.QueryRequest{Sql: "COMMIT", TransactionId: c.txID})
	if err != nil {
		return err
	}
	c.txID = resp.TransactionId
	c.txFailed = false

	cc := &pgproto3.CommandComplete{CommandTag: []byte("COMMIT")}
	return c.backend.Send(cc)
}

func (c *Conn) handleRollback() error {
	if c.txID == 0 {
		return c.backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")})
	}
	resp, err := c.gw.Execute(c.ctx, &pb.QueryRequest{Sql: "ROLLBACK", TransactionId: c.txID})
	if err != nil {
		return err
	}
	c.txID = resp.TransactionId
	c.txFailed = false

	cc := &pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")}
	return c.backend.Send(cc)
}

func (c *Conn) sendResult(qr *pb.QueryResult) error {
	tag := commandTag(qr.Sql)

	if len(qr.Columns) == 0 {
		command := tag
		switch tag {
		case "INSERT":
			command = fmt.Sprintf("INSERT 0 %d", qr.RowsAffected)
		case "UPDATE", "DELETE", "COPY", "SELECT":
			command = fmt.Sprintf("%s %d", tag, qr.RowsAffected)
		}
		cc := &pgproto3.CommandComplete{CommandTag: []byte(command)}
		return c.backend.Send(cc)
	}

	fields := make([]pgproto3.FieldDescription, len(qr.Columns))
	for i, col := range qr.Columns {
		fields[i] = pgproto3.FieldDescription{
			Name:                 []byte(col),
			TableOID:             0,
			TableAttributeNumber: 0,
			DataTypeOID:          inferOID(qr, i),
			DataTypeSize:         -1,
			TypeModifier:         -1,
			Format:               0,
		}
	}

	if err := c.backend.Send(&pgproto3.RowDescription{Fields: fields}); err != nil {
		return err
	}

	for _, row := range qr.Rows {
		dr := &pgproto3.DataRow{Values: make([][]byte, len(row.Values))}
		for i, v := range row.Values {
			if v != "<nil>" {
				dr.Values[i] = []byte(v)
			}
		}
		if err := c.backend.Send(dr); err != nil {
			return err
		}
	}

	cc := &pgproto3.CommandComplete{CommandTag: []byte(fmt.Sprintf("%s %d", tag, len(qr.Rows)))}
	if err := c.backend.Send(cc); err != nil {
		return err
	}

	return nil
}

func (c *Conn) sendAuthOK() error {
	return c.backend.Send(&pgproto3.AuthenticationOk{})
}

func (c *Conn) sendParameterStatus(name, value string) error {
	return c.backend.Send(&pgproto3.ParameterStatus{Name: name, Value: value})
}

func (c *Conn) sendReadyForQuery() error {
	status := byte('I')
	if c.txID != 0 {
		status = 'T'
		if c.txFailed {
			status = 'E'
		}
	}
	return c.backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
}

func (c *Conn) sendReadyForQueryTx() error {
	return c.backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'T'})
}

func (c *Conn) sendParseComplete() error {
	return c.backend.Send(&pgproto3.ParseComplete{})
}

func (c *Conn) sendBindComplete() error {
	return c.backend.Send(&pgproto3.BindComplete{})
}

func (c *Conn) sendCloseComplete() error {
	return c.backend.Send(&pgproto3.CloseComplete{})
}

func (c *Conn) sendError(err error) error {
	if c.txID != 0 {
		c.txFailed = true
	}
	msg := &pgproto3.ErrorResponse{
		Severity: "ERROR",
		Code:     "XX000",
		Message:  err.Error(),
	}
	if err := c.backend.Send(msg); err != nil {
		return err
	}
	return c.sendReadyForQuery()
}

func (c *Conn) close() {
	if c.txID != 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = c.gw.Execute(ctx, &pb.QueryRequest{Sql: "ROLLBACK", TransactionId: c.txID})
		cancel()
	}
	c.cancel()
	c.conn.Close()
}

func commandTag(sql string) string {
	sql = strings.ToUpper(strings.TrimSpace(sql))
	if i := strings.IndexAny(sql, " \t\n\r;("); i > 0 {
		sql = sql[:i]
	}
	if sql == "" {
		return "SELECT"
	}
	switch sql {
	case "BEGIN", "COMMIT", "ROLLBACK", "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "TRUNCATE", "COPY", "SET", "SHOW", "EXPLAIN", "VACUUM":
		return sql
	default:
		return "SELECT"
	}
}

func isNetClosed(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "use of closed network connection") ||
		strings.Contains(err.Error(), " broken pipe") ||
		strings.Contains(err.Error(), "connection reset by peer")
}

func inferOID(qr *pb.QueryResult, colIdx int) uint32 {
	if len(qr.Rows) == 0 {
		return pgTypeText
	}
	if colIdx >= len(qr.Rows[0].Values) {
		return pgTypeText
	}
	v := qr.Rows[0].Values[colIdx]
	if v == "" {
		return pgTypeText
	}
	if _, err := strconv.ParseInt(v, 10, 64); err == nil {
		return pgTypeInt8
	}
	if _, err := strconv.ParseFloat(v, 64); err == nil {
		return pgTypeFloat8
	}
	if _, err := strconv.ParseBool(v); err == nil {
		return pgTypeBool
	}
	return pgTypeText
}
