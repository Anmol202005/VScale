package server

import (
	"context"
	"fmt"
	"github.com/Anmol202005/VScale/internal/tablet/executor"
	"github.com/Anmol202005/VScale/internal/tablet/metadata"
	"github.com/Anmol202005/VScale/internal/tablet/pool"
	pb "github.com/Anmol202005/VScale/proto/tablet"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	"net"
	"time"
)

type Server struct {
	grpcServer *grpc.Server
	port       int

	pool *pool.Pool
	tx   *executor.TxManager
}

func NewServer(port int, connString string, meta *metadata.TabletMetadata) (*Server, error) {
	grpcServer := grpc.NewServer()
	reflection.Register(grpcServer)
	p, err := pool.NewPool(context.Background(), connString, meta.MaxConns)
	if err != nil {
		return nil, fmt.Errorf("failed to create pool: %w", err)
	}

	tx := executor.NewTxManager(p, 300*time.Second)
	handler := NewTabletHandler(executor.NewExecutor(p, tx, meta.Type), meta)

	pb.RegisterTabletServiceServer(grpcServer, handler)
	return &Server{
		grpcServer: grpcServer,
		port:       port,
		pool:       p,
		tx:         tx,
	}, nil
}

func (s *Server) Start() error {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return err
	}
	return s.grpcServer.Serve(lis)
}

func (s *Server) Stop() {
	s.grpcServer.Stop()
	s.tx.Close()
	s.pool.Close()
}
