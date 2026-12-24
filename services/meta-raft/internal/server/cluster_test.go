package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/metapb"
	"veckv/services/meta-raft/internal/raft"
	"veckv/services/meta-raft/internal/server"
	"veckv/services/meta-raft/internal/statemachine"
)

type testNode struct {
	id           string
	addr         string
	dataDir      string
	peers        map[string]string
	snapThresh   int
	leaseCheck   time.Duration
	defaultTTL   time.Duration
	lis          net.Listener
	grpcServer   *grpc.Server
	raftNode     *raft.Node
	sm           *statemachine.MetaStateMachine
	transport    *raft.GRPCTransport
	metaServer   *server.MetaServer
	leaseMonitor *server.LeaseMonitor
	running      bool
}

func newTestNode(t *testing.T, id, addr, dataDir string, peers map[string]string, snapThresh int, leaseCheck, defaultTTL time.Duration) *testNode {
	t.Helper()
	return &testNode{
		id:         id,
		addr:       addr,
		dataDir:    dataDir,
		peers:      peers,
		snapThresh: snapThresh,
		leaseCheck: leaseCheck,
		defaultTTL: defaultTTL,
	}
}

func (tn *testNode) start(t *testing.T) {
	t.Helper()
	lis, err := net.Listen("tcp", tn.addr)
	if err != nil {
		t.Fatalf("listen %s: %v", tn.addr, err)
	}
	sm := statemachine.NewMetaStateMachine()
	tr := raft.NewGRPCTransport()
	lm := server.NewLeaseMonitor(sm, tn.leaseCheck, tn.defaultTTL)
	rn, err := raft.NewNode(raft.Config{
		NodeID:             tn.id,
		AdvertiseAddr:      tn.addr,
		Peers:              tn.peers,
		DataDir:            tn.dataDir,
		ElectionTimeoutMin: 180 * time.Millisecond,
		ElectionTimeoutMax: 360 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		RPCTimeout:         400 * time.Millisecond,
		SnapshotThreshold:  tn.snapThresh,
	}, sm, tr, lm.OnLeaderChange)
	if err != nil {
		t.Fatalf("new raft node %s: %v", tn.id, err)
	}
	lm.BindNode(rn)
	ms := server.NewMetaServer(rn, sm, lm)

	gs := grpc.NewServer()
	metapb.RegisterMetaServiceServer(gs, ms)
	metapb.RegisterRaftInternalServiceServer(gs, raft.NewInternalServer(rn))
	go func() { _ = gs.Serve(lis) }()

	rn.Start()
	lm.Start()

	tn.lis = lis
	tn.grpcServer = gs
	tn.raftNode = rn
	tn.sm = sm
	tn.transport = tr
	tn.metaServer = ms
	tn.leaseMonitor = lm
	tn.running = true
}

func (tn *testNode) stop() {
	if !tn.running {
		return
	}
	tn.running = false
	tn.leaseMonitor.Stop()
	tn.raftNode.Stop()
	tn.grpcServer.Stop()
	tn.metaServer.Close()
	tn.transport.Close()
	_ = tn.lis.Close()
}

func (tn *testNode) dial(t *testing.T) (metapb.MetaServiceClient, func()) {
	t.Helper()
	conn, err := grpc.NewClient(tn.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial %s: %v", tn.addr, err)
	}
	return metapb.NewMetaServiceClient(conn), func() { _ = conn.Close() }
}

func reserveLoopbackAddrs(t *testing.T, n int) []string {
	t.Helper()
	addrs := make([]string, n)
	lises := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve port: %v", err)
		}
		addrs[i] = l.Addr().String()
		lises[i] = l
	}
	for _, l := range lises {
		_ = l.Close()
	}
	return addrs
}

func startThreeNodeCluster(t *testing.T, snapThresh int, leaseCheck, defaultTTL time.Duration) ([]*testNode, func()) {
	t.Helper()
	addrs := reserveLoopbackAddrs(t, 3)
	ids := []string{"meta-1", "meta-2", "meta-3"}
	peers := map[string]string{
		ids[0]: addrs[0],
		ids[1]: addrs[1],
		ids[2]: addrs[2],
	}
	baseDir := t.TempDir()
	nodes := make([]*testNode, 3)
	for i := 0; i < 3; i++ {
		nodes[i] = newTestNode(t, ids[i], addrs[i], filepath.Join(baseDir, ids[i]), peers, snapThresh, leaseCheck, defaultTTL)
		nodes[i].start(t)
	}
	cleanup := func() {
		for _, n := range nodes {
			n.stop()
		}
	}
	return nodes, cleanup
}

func waitForLeader(t *testing.T, nodes []*testNode, timeout time.Duration) *testNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*testNode
		for _, n := range nodes {
			if !n.running {
				continue
			}
			if ok, _, _, _ := n.raftNode.IsLeader(); ok {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for a single raft leader")
	return nil
}

func TestThreeNodeElectionAndKVReplication(t *testing.T) {
	nodes, cleanup := startThreeNodeCluster(t, 500, 500*time.Millisecond, 5*time.Second)
	defer cleanup()

	leader := waitForLeader(t, nodes, 3*time.Second)
	var follower *testNode
	for _, n := range nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	// 1. Write via Leader
	lc, closeL := leader.dial(t)
	defer closeL()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	putResp, err := lc.MetaPut(ctx, &metapb.MetaPutRequest{Key: "cluster/name", Value: []byte("veckv-xjtu")})
	if err != nil || !putResp.Ok {
		t.Fatalf("leader MetaPut failed: err=%v resp=%v", err, putResp)
	}

	// 2. Write via Follower (verifies transparent follower->leader forwarding)
	fc, closeF := follower.dial(t)
	defer closeF()
	putResp2, err := fc.MetaPut(ctx, &metapb.MetaPutRequest{Key: "cluster/version", Value: []byte("v1.0")})
	if err != nil || !putResp2.Ok {
		t.Fatalf("follower forwarded MetaPut failed: err=%v resp=%v", err, putResp2)
	}

	// 3. Wait briefly for replication to all 3 nodes and verify local SM state
	time.Sleep(150 * time.Millisecond)
	for _, n := range nodes {
		v1, ok1 := n.sm.GetKV("cluster/name")
		v2, ok2 := n.sm.GetKV("cluster/version")
		if !ok1 || string(v1) != "veckv-xjtu" || !ok2 || string(v2) != "v1.0" {
			t.Fatalf("node %s missing replicated KV: v1=%q(%v) v2=%q(%v)", n.id, v1, ok1, v2, ok2)
		}
	}

	// 4. Delete and verify propagation
	delResp, err := lc.MetaDelete(ctx, &metapb.MetaDeleteRequest{Key: "cluster/version"})
	if err != nil || !delResp.Ok {
		t.Fatalf("MetaDelete failed: err=%v resp=%v", err, delResp)
	}
	getResp, err := fc.MetaGet(ctx, &metapb.MetaGetRequest{Key: "cluster/version"})
	if err != nil || getResp.Found {
		t.Fatalf("expected deleted key not found, got found=%v err=%v", getResp.Found, err)
	}
}

func TestLeaderKillFailoverAndRestartRecovery(t *testing.T) {
	nodes, cleanup := startThreeNodeCluster(t, 500, 500*time.Millisecond, 5*time.Second)
	defer cleanup()

	oldLeader := waitForLeader(t, nodes, 3*time.Second)
	term1 := oldLeader.raftNode.Status().Term

	// Write k1..k5 before kill
	lc, closeL := oldLeader.dial(t)
	for i := 1; i <= 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := lc.MetaPut(ctx, &metapb.MetaPutRequest{
			Key:   fmt.Sprintf("k%d", i),
			Value: []byte(fmt.Sprintf("val-%d", i)),
		})
		cancel()
		if err != nil || !resp.Ok {
			t.Fatalf("pre-kill put k%d failed: err=%v resp=%v", i, err, resp)
		}
	}
	closeL()

	// Kill the Leader and measure failover RTO
	killStart := time.Now()
	oldLeader.stop()

	newLeader := waitForLeader(t, nodes, 3*time.Second)
	rto := time.Since(killStart)
	term2 := newLeader.raftNode.Status().Term

	if newLeader.id == oldLeader.id {
		t.Fatalf("expected a different leader after kill")
	}
	if term2 <= term1 {
		t.Fatalf("expected higher term after failover: term1=%d term2=%d", term1, term2)
	}
	t.Logf("Raft leader failover RTO: %v (%s term %d -> %s term %d)", rto, oldLeader.id, term1, newLeader.id, term2)

	// Write k6..k10 to the new Leader while old Leader is dead
	nlc, closeNL := newLeader.dial(t)
	defer closeNL()
	for i := 6; i <= 10; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := nlc.MetaPut(ctx, &metapb.MetaPutRequest{
			Key:   fmt.Sprintf("k%d", i),
			Value: []byte(fmt.Sprintf("val-%d", i)),
		})
		cancel()
		if err != nil || !resp.Ok {
			t.Fatalf("post-failover put k%d failed: err=%v resp=%v", i, err, resp)
		}
	}

	// Restart killed old Leader from its persisted WAL and verify full catch-up
	oldLeader.start(t)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := oldLeader.sm.GetKV("k10"); ok && string(v) == "val-10" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	for i := 1; i <= 10; i++ {
		k := fmt.Sprintf("k%d", i)
		want := fmt.Sprintf("val-%d", i)
		got, ok := oldLeader.sm.GetKV(k)
		if !ok || string(got) != want {
			t.Fatalf("restarted node %s missing %s: got=%q(%v) want=%q", oldLeader.id, k, got, ok, want)
		}
	}
}

func TestLeaseExpirationAndAutomaticReplicaPromotion(t *testing.T) {
	nodes, cleanup := startThreeNodeCluster(t, 500, 200*time.Millisecond, 1*time.Second)
	defer cleanup()

	leader := waitForLeader(t, nodes, 3*time.Second)
	client, closeC := leader.dial(t)
	defer closeC()

	ctx := context.Background()

	// Register Primary and Replica for shard-1 (KV) with TTL=1s
	regP, err := client.RegisterNode(ctx, &metapb.RegisterNodeRequest{
		TtlSec: 1,
		Node: &metapb.NodeInfo{
			NodeId:      "kv-s1-p",
			ServiceType: metapb.ServiceType_SERVICE_KV,
			ShardId:     "shard-1",
			Role:        metapb.NodeRole_ROLE_PRIMARY,
			GrpcAddr:    "kv-s1-p:6000",
			HttpAddr:    "kv-s1-p:6100",
			LastSeq:     42,
		},
	})
	if err != nil || !regP.Ok {
		t.Fatalf("register primary failed: err=%v resp=%v", err, regP)
	}

	regR, err := client.RegisterNode(ctx, &metapb.RegisterNodeRequest{
		TtlSec: 1,
		Node: &metapb.NodeInfo{
			NodeId:      "kv-s1-r",
			ServiceType: metapb.ServiceType_SERVICE_KV,
			ShardId:     "shard-1",
			Role:        metapb.NodeRole_ROLE_REPLICA,
			GrpcAddr:    "kv-s1-r:6000",
			HttpAddr:    "kv-s1-r:6100",
			LastSeq:     42,
		},
	})
	if err != nil || !regR.Ok {
		t.Fatalf("register replica failed: err=%v resp=%v", err, regR)
	}

	// Keep Replica alive via heartbeats while Primary goes silent -> wait for automatic promotion
	promoted := false
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		hb, err := client.Heartbeat(ctx, &metapb.HeartbeatRequest{
			NodeId:    "kv-s1-r",
			LeaseId:   regR.LeaseId,
			LastSeq:   42,
			ItemCount: 10,
		})
		if err != nil || !hb.Ok {
			t.Fatalf("replica heartbeat failed: err=%v resp=%v", err, hb)
		}
		if hb.AssignedRole == metapb.NodeRole_ROLE_PRIMARY {
			promoted = true
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if !promoted {
		t.Fatalf("expected kv-s1-r to be promoted to ROLE_PRIMARY after kv-s1-p lease expired")
	}

	// Now simulate old Primary restarting and trying to re-register as PRIMARY:
	// Control plane MUST prevent dual-primary split-brain and demote it to REPLICA!
	regOldP, err := client.RegisterNode(ctx, &metapb.RegisterNodeRequest{
		TtlSec: 2,
		Node: &metapb.NodeInfo{
			NodeId:      "kv-s1-p",
			ServiceType: metapb.ServiceType_SERVICE_KV,
			ShardId:     "shard-1",
			Role:        metapb.NodeRole_ROLE_PRIMARY,
			GrpcAddr:    "kv-s1-p:6000",
			HttpAddr:    "kv-s1-p:6100",
			LastSeq:     42,
		},
	})
	if err != nil || !regOldP.Ok {
		t.Fatalf("re-register old primary failed: err=%v resp=%v", err, regOldP)
	}

	hbOldP, err := client.Heartbeat(ctx, &metapb.HeartbeatRequest{
		NodeId:  "kv-s1-p",
		LeaseId: regOldP.LeaseId,
		LastSeq: 42,
	})
	if err != nil || !hbOldP.Ok {
		t.Fatalf("old primary heartbeat failed: err=%v resp=%v", err, hbOldP)
	}
	if hbOldP.AssignedRole != metapb.NodeRole_ROLE_REPLICA {
		t.Fatalf("split-brain guard failed! expected old primary assigned ROLE_REPLICA, got %v", hbOldP.AssignedRole)
	}
	if hbOldP.PeerAddr != "kv-s1-r:6000" {
		t.Fatalf("expected peer_addr=kv-s1-r:6000 for catch-up sync, got %q", hbOldP.PeerAddr)
	}
}

func TestLogCompactionAndInstallSnapshot(t *testing.T) {
	// Low snapshot threshold (12 entries) to exercise WAL compaction + InstallSnapshot transfer
	nodes, cleanup := startThreeNodeCluster(t, 12, 500*time.Millisecond, 5*time.Second)
	defer cleanup()

	leader := waitForLeader(t, nodes, 3*time.Second)
	var lagging *testNode
	for _, n := range nodes {
		if n.id != leader.id {
			lagging = n
			break
		}
	}

	// Stop one follower so it misses >25 committed writes (forcing Leader compaction)
	lagging.stop()

	lc, closeL := leader.dial(t)
	defer closeL()
	for i := 1; i <= 30; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := lc.MetaPut(ctx, &metapb.MetaPutRequest{
			Key:   fmt.Sprintf("snap-key-%02d", i),
			Value: []byte(fmt.Sprintf("snap-val-%02d", i)),
		})
		cancel()
		if err != nil || !resp.Ok {
			t.Fatalf("put snap-key-%02d failed: err=%v resp=%v", i, err, resp)
		}
	}

	// Restart lagging follower: Leader must ship snapshot via InstallSnapshot
	lagging.start(t)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := lagging.sm.GetKV("snap-key-30"); ok && string(v) == "snap-val-30" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	for i := 1; i <= 30; i++ {
		k := fmt.Sprintf("snap-key-%02d", i)
		want := fmt.Sprintf("snap-val-%02d", i)
		got, ok := lagging.sm.GetKV(k)
		if !ok || string(got) != want {
			t.Fatalf("lagging node missing %s after InstallSnapshot: got=%q(%v) want=%q", k, got, ok, want)
		}
	}
}

func TestHTTPHealthAndStatusEndpoints(t *testing.T) {
	nodes, cleanup := startThreeNodeCluster(t, 500, 500*time.Millisecond, 5*time.Second)
	defer cleanup()

	leader := waitForLeader(t, nodes, 3*time.Second)
	handler := server.NewHTTPHandler(leader.raftNode, leader.sm)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /health, got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode /health JSON: %v", err)
	}
	if body["status"] != "ok" || body["role"] != "LEADER" || body["node_id"] != leader.id {
		t.Fatalf("unexpected /health payload: %+v", body)
	}
}
