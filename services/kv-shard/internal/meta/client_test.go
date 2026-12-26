package meta

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"veckv/gen/go/metapb"
	"veckv/services/kv-shard/internal/config"
)

type mockState struct {
	mu           sync.Mutex
	role         string
	docCount     uint64
	lastSeq      uint64
	assignedRole metapb.NodeRole
	peerAddr     string
}

func (m *mockState) Stats() (uint64, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.docCount, m.lastSeq
}

func (m *mockState) Role() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.role
}

func (m *mockState) UpdateFromHeartbeat(assignedRole metapb.NodeRole, peerAddr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.assignedRole = assignedRole
	if assignedRole == metapb.NodeRole_ROLE_PRIMARY {
		m.role = config.RolePrimary
	}
	if peerAddr != "" {
		m.peerAddr = peerAddr
	}
}

type mockMetaServer struct {
	metapb.UnimplementedMetaServiceServer
	isLeader   bool
	leaderAddr string

	mu            sync.Mutex
	lastRegister  *metapb.RegisterNodeRequest
	lastHeartbeat *metapb.HeartbeatRequest
	assignRole    metapb.NodeRole
	replyPeerAddr string
}

func (m *mockMetaServer) RegisterNode(_ context.Context, req *metapb.RegisterNodeRequest) (*metapb.RegisterNodeResponse, error) {
	if !m.isLeader {
		return &metapb.RegisterNodeResponse{
			Ok:         false,
			LeaderId:   "meta-leader",
			LeaderAddr: m.leaderAddr,
			Error:      "not leader",
		}, nil
	}
	m.mu.Lock()
	m.lastRegister = req
	m.mu.Unlock()
	return &metapb.RegisterNodeResponse{
		Ok:         true,
		LeaseId:    "lease-1",
		LeaderId:   "meta-leader",
		LeaderAddr: m.leaderAddr,
		Term:       2,
	}, nil
}

func (m *mockMetaServer) Heartbeat(_ context.Context, req *metapb.HeartbeatRequest) (*metapb.HeartbeatResponse, error) {
	if !m.isLeader {
		return &metapb.HeartbeatResponse{
			Ok:         false,
			LeaderId:   "meta-leader",
			LeaderAddr: m.leaderAddr,
			Error:      "not leader",
		}, nil
	}
	m.mu.Lock()
	m.lastHeartbeat = req
	role := m.assignRole
	peer := m.replyPeerAddr
	m.mu.Unlock()
	return &metapb.HeartbeatResponse{
		Ok:           true,
		LeaderId:     "meta-leader",
		LeaderAddr:   m.leaderAddr,
		Term:         2,
		AssignedRole: role,
		PeerAddr:     peer,
	}, nil
}

func startMockMeta(t *testing.T, srv *mockMetaServer) (string, func()) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	g := grpc.NewServer()
	metapb.RegisterMetaServiceServer(g, srv)
	go func() {
		_ = g.Serve(lis)
	}()
	return lis.Addr().String(), g.Stop
}

func TestRegisterFollowsLeaderRedirect(t *testing.T) {
	leaderSrv := &mockMetaServer{isLeader: true}
	leaderAddr, stopLeader := startMockMeta(t, leaderSrv)
	defer stopLeader()
	leaderSrv.leaderAddr = leaderAddr

	followerSrv := &mockMetaServer{isLeader: false, leaderAddr: leaderAddr}
	followerAddr, stopFollower := startMockMeta(t, followerSrv)
	defer stopFollower()

	cfg := config.Config{
		NodeID:            "kv-s1-p",
		ShardID:           "shard-1",
		Role:              config.RolePrimary,
		AdvertiseAddr:     "kv-s1-p:6000",
		AdvertiseHTTPAddr: "kv-s1-p:6100",
		MetaAddrs:         []string{followerAddr},
		RPCTimeout:        500 * time.Millisecond,
		HeartbeatInterval: 200 * time.Millisecond,
		LeaseTTLSec:       5,
	}
	state := &mockState{role: config.RolePrimary, docCount: 3, lastSeq: 7}
	client := NewClient(cfg, state)
	defer client.Close()

	if err := client.RegisterOnce(context.Background()); err != nil {
		t.Fatalf("RegisterOnce error: %v", err)
	}

	leaderSrv.mu.Lock()
	reg := leaderSrv.lastRegister
	leaderSrv.mu.Unlock()
	if reg == nil || reg.GetNode().GetNodeId() != "kv-s1-p" || reg.GetNode().GetLastSeq() != 7 || reg.GetNode().GetItemCount() != 3 {
		t.Fatalf("unexpected register payload: %+v", reg)
	}
}

func TestHeartbeatPromotesReplicaAndUpdatesPeer(t *testing.T) {
	leaderSrv := &mockMetaServer{
		isLeader:      true,
		assignRole:    metapb.NodeRole_ROLE_PRIMARY,
		replyPeerAddr: "kv-s1-p:6000",
	}
	leaderAddr, stopLeader := startMockMeta(t, leaderSrv)
	defer stopLeader()
	leaderSrv.leaderAddr = leaderAddr

	cfg := config.Config{
		NodeID:            "kv-s1-r",
		ShardID:           "shard-1",
		Role:              config.RoleReplica,
		AdvertiseAddr:     "kv-s1-r:6000",
		AdvertiseHTTPAddr: "kv-s1-r:6100",
		MetaAddrs:         []string{leaderAddr},
		RPCTimeout:        500 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTTLSec:       5,
	}
	state := &mockState{role: config.RoleReplica, docCount: 5, lastSeq: 9}
	client := NewClient(cfg, state)
	defer client.Close()

	if err := client.RegisterOnce(context.Background()); err != nil {
		t.Fatalf("RegisterOnce error: %v", err)
	}
	if err := client.HeartbeatOnce(context.Background()); err != nil {
		t.Fatalf("HeartbeatOnce error: %v", err)
	}

	state.mu.Lock()
	role := state.role
	peer := state.peerAddr
	state.mu.Unlock()
	if role != config.RolePrimary || peer != "kv-s1-p:6000" {
		t.Fatalf("expected promotion to PRIMARY with peer kv-s1-p:6000, got role=%s peer=%s", role, peer)
	}

	leaderSrv.mu.Lock()
	hb := leaderSrv.lastHeartbeat
	leaderSrv.mu.Unlock()
	if hb == nil || hb.GetLastSeq() != 9 || hb.GetItemCount() != 5 {
		t.Fatalf("unexpected heartbeat payload: %+v", hb)
	}
}

func TestMetaUnavailableDoesNotCrash(t *testing.T) {
	cfg := config.Config{
		NodeID:            "kv-s1-p",
		ShardID:           "shard-1",
		Role:              config.RolePrimary,
		AdvertiseAddr:     "kv-s1-p:6000",
		AdvertiseHTTPAddr: "kv-s1-p:6100",
		MetaAddrs:         []string{"127.0.0.1:1"},
		RPCTimeout:        50 * time.Millisecond,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTLSec:       5,
	}
	state := &mockState{role: config.RolePrimary}
	client := NewClient(cfg, state)

	ctx, cancel := context.WithCancel(context.Background())
	client.Start(ctx)
	time.Sleep(120 * time.Millisecond)
	cancel()

	if err := client.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}
