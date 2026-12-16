package node

import (
	"context"
	"math"
	"net"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/zourva/pareto/box"
	"github.com/zourva/pareto/box/env"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/stats"
)

// ServerSideCallback defines the callback used by hooks.
type ServerSideCallback func(*Node)

// ServerSideHooks defines callbacks exposed on server side.
type ServerSideHooks struct {
	OnNodeJoin   ServerSideCallback
	OnNodeNasMsg func(*StreamMessage)
	OnNodeLeave  ServerSideCallback
}

// ServerOption configures a server before startup.
type ServerOption func(agent *Server)

type serverOptions struct {
	network  string
	endpoint string // listen endpoint
	hooks    ServerSideHooks
	cluster  bool
	raftAddr string
	peerAddr []string
}

func defaultServerOptions() serverOptions {
	return serverOptions{
		network:  tcpNetwork,
		endpoint: listenEndpoint,
	}
}

// Server hosts the S1 gRPC interface.
type Server struct {
	server  *grpc.Server
	options serverOptions
	confMgr ServerConfManager
	ssnMgr  *sessionManager
}

// WithServerHooks defines server side hooks of a client.
func WithServerHooks(cbs ServerSideHooks) ServerOption {
	return func(s *Server) {
		s.options.hooks = cbs
	}
}

// WithClusterMode enables a server to be in cluster mode using
// ep as the raft protocol listen address, and the given peers
// containing addresses of the initial raft seed nodes.
func WithClusterMode(ep string, peers []string) ServerOption {
	return func(s *Server) {
		s.options.cluster = true
		s.options.peerAddr = peers
		s.options.raftAddr = ep
	}
}

// NewServer creates a node server with the given endpoint and other options.
func NewServer(endpoint string, opts ...ServerOption) *Server {
	return newServer(endpoint, env.GetExecFilePath()+"/../etc/node.db", opts...)
}

func newServer(endpoint, path string, opts ...ServerOption) *Server {
	if !box.ValidateEndpoint(endpoint) {
		return nil
	}

	s := &Server{
		options: defaultServerOptions(),
		confMgr: NewServerConfManager(path),
	}
	if s.confMgr == nil {
		return nil
	}

	s.ssnMgr = newSessionManager()
	s.options.endpoint = endpoint

	for _, opt := range opts {
		opt(s)
	}

	nodeLog.WithField("endpoint", endpoint).Info("server created")

	return s
}

// Start starts the node server and blocks till stopped.
func (s *Server) Start() error {
	lis, err := net.Listen(s.options.network, s.options.endpoint)
	if err != nil {
		nodeLog.WithField("endpoint", s.options.endpoint).WithError(err).Error("server listen failed")
		return err
	}

	return s.serve(lis)
}

func (s *Server) serve(lis net.Listener) error {
	srv := grpc.NewServer(
		grpc.StatsHandler(s),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle:     time.Duration(math.MaxInt64),
			MaxConnectionAge:      time.Duration(math.MaxInt64),
			MaxConnectionAgeGrace: time.Duration(math.MaxInt64),
			Time:                  2 * time.Hour,
			Timeout:               30 * time.Second,
		}),
	)
	RegisterS1ServiceServer(srv, NewServerProto(s))
	reflection.Register(srv)

	s.server = srv

	nodeLog.WithField("endpoint", lis.Addr()).Info("server started")

	// blocks here
	if err := srv.Serve(lis); err != nil {
		nodeLog.WithError(err).Error("server failed")
		return err
	}

	return nil
}

// Stop stops the server,
// and blocks until all the pending RPCs are finished if graceful is true,
// otherwise stops immediately by cancelling the pending RPCs.
func (s *Server) Stop(graceful bool) {
	if graceful {
		s.server.GracefulStop()
	} else {
		s.server.Stop()
	}

	_ = s.confMgr.Close()
	nodeLog.Info("server stopped")
}

// TagRPC returns the original RPC context.
func (s *Server) TagRPC(ctx context.Context, tag *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC ignores individual RPC statistics.
func (s *Server) HandleRPC(ctx context.Context, stats stats.RPCStats) {
	return
}

// TagConn prepares a key, using the underlying *stats.ConnTagInfo, for a new session.
func (s *Server) TagConn(ctx context.Context, connTag *stats.ConnTagInfo) context.Context {
	nodeLog.WithFields(logrus.Fields{"remote": connTag.RemoteAddr, "local": connTag.LocalAddr}).Info("connection tagged")

	// piggyback a <session key id, session key> pair when a new connection is created
	return context.WithValue(ctx, sessionKeyID, connTag)
}

// HandleConn handles creation and deletion of connection sessions (phase I),
// using the session key prepared by TagConn callback.
func (s *Server) HandleConn(ctx context.Context, connStats stats.ConnStats) {
	key := connectionKey(ctx)
	if key == nil {
		nodeLog.Error("connection tag missing")
		return
	}

	switch connStats.(type) {
	case *stats.ConnBegin:
		count := s.ssnMgr.save(key)
		nodeLog.WithFields(logrus.Fields{"remote": key.RemoteAddr, "connections": count}).Info("connection opened")
	case *stats.ConnEnd:
		count := s.ssnMgr.delete(key)
		nodeLog.WithFields(logrus.Fields{"remote": key.RemoteAddr, "connections": count}).Info("connection closed")
	default:
		nodeLog.Warn("unknown server connection event")
	}

	return
}

// Notify currently accepts a notification without publishing it.
func (s *Server) Notify(join string, data []byte) error {
	return nil
}
