package raft

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/metapb"
)

// GRPCTransport implements PeerTransport using pooled gRPC client connections.
type GRPCTransport struct {
	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
}

func NewGRPCTransport() *GRPCTransport {
	return &GRPCTransport{
		conns: make(map[string]*grpc.ClientConn),
	}
}

func (t *GRPCTransport) getClient(addr string) (metapb.RaftInternalServiceClient, error) {
	t.mu.RLock()
	conn, ok := t.conns[addr]
	t.mu.RUnlock()
	if ok {
		return metapb.NewRaftInternalServiceClient(conn), nil
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if conn, ok = t.conns[addr]; ok {
		return metapb.NewRaftInternalServiceClient(conn), nil
	}
	var err error
	conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	t.conns[addr] = conn
	return metapb.NewRaftInternalServiceClient(conn), nil
}

func (t *GRPCTransport) SendRequestVote(ctx context.Context, peerAddr string, req *metapb.RequestVoteRequest) (*metapb.RequestVoteResponse, error) {
	c, err := t.getClient(peerAddr)
	if err != nil {
		return nil, err
	}
	return c.RequestVote(ctx, req)
}

func (t *GRPCTransport) SendAppendEntries(ctx context.Context, peerAddr string, req *metapb.AppendEntriesRequest) (*metapb.AppendEntriesResponse, error) {
	c, err := t.getClient(peerAddr)
	if err != nil {
		return nil, err
	}
	return c.AppendEntries(ctx, req)
}

func (t *GRPCTransport) SendInstallSnapshot(ctx context.Context, peerAddr string, req *metapb.InstallSnapshotRequest) (*metapb.InstallSnapshotResponse, error) {
	c, err := t.getClient(peerAddr)
	if err != nil {
		return nil, err
	}
	return c.InstallSnapshot(ctx, req)
}

func (t *GRPCTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.conns {
		_ = c.Close()
	}
	t.conns = make(map[string]*grpc.ClientConn)
}

// InternalServer adapts Node to metapb.RaftInternalServiceServer.
type InternalServer struct {
	metapb.UnimplementedRaftInternalServiceServer
	node *Node
}

func NewInternalServer(node *Node) *InternalServer {
	return &InternalServer{node: node}
}

func (s *InternalServer) RequestVote(_ context.Context, req *metapb.RequestVoteRequest) (*metapb.RequestVoteResponse, error) {
	return s.node.HandleRequestVote(req), nil
}

func (s *InternalServer) AppendEntries(_ context.Context, req *metapb.AppendEntriesRequest) (*metapb.AppendEntriesResponse, error) {
	return s.node.HandleAppendEntries(req), nil
}

func (s *InternalServer) InstallSnapshot(_ context.Context, req *metapb.InstallSnapshotRequest) (*metapb.InstallSnapshotResponse, error) {
	return s.node.HandleInstallSnapshot(req), nil
}
