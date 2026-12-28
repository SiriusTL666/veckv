package replication

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"

	"veckv/gen/go/kvpb"
	"veckv/gen/go/metapb"
	"veckv/services/kv-shard/internal/config"
	"veckv/services/kv-shard/internal/storage"
)

type testKVPeer struct {
	kvpb.UnimplementedKVServiceServer
	store *storage.Store
	srv   *grpc.Server
	addr  string
}

func startTestPeer(t *testing.T, dir string) *testKVPeer {
	t.Helper()
	st, err := storage.Open(dir)
	if err != nil {
		t.Fatalf("storage.Open(%s): %v", dir, err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = st.Close()
		t.Fatalf("net.Listen: %v", err)
	}

	srv := grpc.NewServer()
	p := &testKVPeer{
		store: st,
		srv:   srv,
		addr:  lis.Addr().String(),
	}
	kvpb.RegisterKVServiceServer(srv, p)
	go func() {
		_ = srv.Serve(lis)
	}()
	return p
}

func (p *testKVPeer) stop() {
	p.srv.Stop()
	_ = p.store.Close()
}

func (p *testKVPeer) ReplicateEntries(_ context.Context, req *kvpb.ReplicateEntriesRequest) (*kvpb.ReplicateEntriesResponse, error) {
	seq, err := p.store.ApplyWalEntries(req.GetEntries())
	if err != nil {
		return &kvpb.ReplicateEntriesResponse{Ok: false, AppliedSeq: seq, Error: err.Error()}, nil
	}
	return &kvpb.ReplicateEntriesResponse{Ok: true, AppliedSeq: seq}, nil
}

func (p *testKVPeer) SyncFromSeq(_ context.Context, req *kvpb.SyncFromSeqRequest) (*kvpb.SyncFromSeqResponse, error) {
	entries, latest, err := p.store.ReadWalAfter(req.GetFromSeq())
	if err != nil {
		return nil, err
	}
	return &kvpb.SyncFromSeqResponse{Entries: entries, LatestSeq: latest}, nil
}

func TestSyncReplicationSuccessAndDegrade(t *testing.T) {
	primaryStore, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open primary store: %v", err)
	}
	defer primaryStore.Close()

	replica := startTestPeer(t, t.TempDir())
	mgr := NewManager("kv-s1-p", config.RolePrimary, replica.addr, kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, primaryStore)
	mgr.Start()
	defer mgr.Close()

	e1, err := primaryStore.Put("doc-1", "sync payload", `{"year":2026}`)
	if err != nil {
		t.Fatalf("Put doc-1: %v", err)
	}
	if ok := mgr.Replicate(context.Background(), e1, kvpb.ReplicationMode_REPL_SYNC); !ok {
		t.Fatalf("expected sync replication to succeed")
	}

	doc, found, err := replica.store.Get("doc-1")
	if err != nil || !found || doc.GetText() != "sync payload" {
		t.Fatalf("replica missing doc-1: found=%v err=%v", found, err)
	}

	// Simulate replica crash -> sync replication should degrade gracefully (replicated=false).
	replica.stop()

	e2, err := primaryStore.Put("doc-2", "degraded payload", `{}`)
	if err != nil {
		t.Fatalf("Put doc-2: %v", err)
	}
	if ok := mgr.Replicate(context.Background(), e2, kvpb.ReplicationMode_REPL_SYNC); ok {
		t.Fatalf("expected replicated=false when peer is down")
	}
}

func TestAsyncReplicationBatching(t *testing.T) {
	primaryStore, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open primary store: %v", err)
	}
	defer primaryStore.Close()

	replica := startTestPeer(t, t.TempDir())
	defer replica.stop()

	mgr := NewManager("kv-s1-p", config.RolePrimary, replica.addr, kvpb.ReplicationMode_REPL_ASYNC, 500*time.Millisecond, primaryStore)
	mgr.Start()
	defer mgr.Close()

	for i := 1; i <= 10; i++ {
		e, err := primaryStore.Put(fmt.Sprintf("doc-%d", i), "async", `{}`)
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		if ok := mgr.Replicate(context.Background(), e, kvpb.ReplicationMode_REPL_ASYNC); ok {
			t.Fatalf("REPL_ASYNC should return false immediately")
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cnt, seq := replica.store.Stats()
		if cnt == 10 && seq == 10 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	cnt, seq := replica.store.Stats()
	t.Fatalf("replica did not catch up in async mode: count=%d, seq=%d", cnt, seq)
}

func TestReplicaRestartSyncFromSeqCatchUp(t *testing.T) {
	primary := startTestPeer(t, t.TempDir())
	defer primary.stop()

	replicaDir := t.TempDir()
	replica := startTestPeer(t, replicaDir)

	primaryMgr := NewManager("kv-s1-p", config.RolePrimary, replica.addr, kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, primary.store)
	primaryMgr.Start()
	defer primaryMgr.Close()

	// Write 2 entries while replica is alive.
	for i := 1; i <= 2; i++ {
		e, _ := primary.store.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i), `{}`)
		if !primaryMgr.Replicate(context.Background(), e, kvpb.ReplicationMode_REPL_SYNC) {
			t.Fatalf("initial sync %d failed", i)
		}
	}

	// Stop replica, write 3 more entries on primary.
	replica.stop()
	for i := 3; i <= 5; i++ {
		_, _ = primary.store.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i), `{}`)
	}

	// Reopen replica from same dataDir and sync from primary.
	restartedStore, err := storage.Open(replicaDir)
	if err != nil {
		t.Fatalf("reopen replica store: %v", err)
	}
	defer restartedStore.Close()

	replicaMgr := NewManager("kv-s1-r", config.RoleReplica, primary.addr, kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, restartedStore)
	defer replicaMgr.Close()

	appliedSeq, err := replicaMgr.SyncFromPeer(context.Background())
	if err != nil {
		t.Fatalf("SyncFromPeer error: %v", err)
	}
	if appliedSeq != 5 {
		t.Fatalf("appliedSeq = %d, want 5", appliedSeq)
	}

	rCount, rSeq := restartedStore.Stats()
	pCount, pSeq := primary.store.Stats()
	if rCount != pCount || rSeq != pSeq {
		t.Fatalf("restarted replica stats (%d, %d) != primary (%d, %d)", rCount, rSeq, pCount, pSeq)
	}
	doc, found, err := restartedStore.Get("k5")
	if err != nil || !found || doc.GetText() != "v5" {
		t.Fatalf("restarted replica missing k5: found=%v err=%v", found, err)
	}
}

func TestSetConfigAndHeartbeatPromotion(t *testing.T) {
	st, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	mgr := NewManager("kv-s1-r", config.RoleReplica, "kv-s1-p:6000", kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, st)

	async := kvpb.ReplicationMode_REPL_ASYNC
	if err := mgr.SetConfig(&async, "PRIMARY", "kv-s1-new:6000"); err != nil {
		t.Fatalf("SetConfig error: %v", err)
	}
	if mgr.Mode() != kvpb.ReplicationMode_REPL_ASYNC || mgr.Role() != config.RolePrimary || mgr.PeerAddr() != "kv-s1-new:6000" {
		t.Fatalf("unexpected state after SetConfig: mode=%v role=%s peer=%s", mgr.Mode(), mgr.Role(), mgr.PeerAddr())
	}

	if err := mgr.SetConfig(nil, "INVALID", ""); err == nil {
		t.Fatalf("expected error for invalid role in SetConfig")
	}

	mgr2 := NewManager("kv-s2-r", config.RoleReplica, "kv-s2-p:6000", kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, st)
	mgr2.UpdateFromHeartbeat(metapb.NodeRole_ROLE_PRIMARY, "kv-s2-p-restarted:6000")
	if mgr2.Role() != config.RolePrimary || mgr2.PeerAddr() != "kv-s2-p-restarted:6000" {
		t.Fatalf("unexpected state after heartbeat promotion: role=%s peer=%s", mgr2.Role(), mgr2.PeerAddr())
	}

	// Demotion from PRIMARY -> REPLICA (e.g. old primary restarting after failover).
	mgr3 := NewManager("kv-s2-p", config.RolePrimary, "", kvpb.ReplicationMode_REPL_SYNC, 500*time.Millisecond, st)
	defer mgr3.Close()
	mgr3.UpdateFromHeartbeat(metapb.NodeRole_ROLE_REPLICA, "")
	if mgr3.Role() != config.RoleReplica {
		t.Fatalf("expected demotion to REPLICA, got %s", mgr3.Role())
	}
}
