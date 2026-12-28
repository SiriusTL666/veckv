package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/kvpb"
	"veckv/services/kv-shard/internal/config"
	"veckv/services/kv-shard/internal/replication"
	"veckv/services/kv-shard/internal/storage"
)

type runningKVNode struct {
	store  *storage.Store
	repl   *replication.Manager
	srv    *grpc.Server
	addr   string
	client kvpb.KVServiceClient
	conn   *grpc.ClientConn
}

func startKVNode(t *testing.T, nodeID, shardID, role, peerAddr, dataDir string, mode kvpb.ReplicationMode) *runningKVNode {
	t.Helper()
	st, err := storage.Open(dataDir)
	if err != nil {
		t.Fatalf("storage.Open(%s): %v", dataDir, err)
	}
	repl := replication.NewManager(nodeID, role, peerAddr, mode, 500*time.Millisecond, st)
	repl.Start()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = repl.Close()
		_ = st.Close()
		t.Fatalf("listen: %v", err)
	}

	srv := grpc.NewServer()
	kvpb.RegisterKVServiceServer(srv, NewKVServer(nodeID, shardID, st, repl))
	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		srv.Stop()
		_ = repl.Close()
		_ = st.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	return &runningKVNode{
		store:  st,
		repl:   repl,
		srv:    srv,
		addr:   lis.Addr().String(),
		client: kvpb.NewKVServiceClient(conn),
		conn:   conn,
	}
}

func (n *runningKVNode) stop() {
	if n.conn != nil {
		_ = n.conn.Close()
	}
	if n.srv != nil {
		n.srv.Stop()
	}
	if n.repl != nil {
		_ = n.repl.Close()
	}
	if n.store != nil {
		_ = n.store.Close()
	}
}

func TestHealthEndpoint(t *testing.T) {
	var role atomic.Value
	role.Store(config.RoleReplica)

	h := NewHTTPHandler("kv-s1-r", func() string { return role.Load().(string) })

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", rec.Code)
	}
	var body HealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health JSON: %v", err)
	}
	if body.Status != "ok" || body.NodeID != "kv-s1-r" || body.Role != config.RoleReplica {
		t.Fatalf("unexpected health body: %+v", body)
	}

	// Verify dynamic role update reflects in /health.
	role.Store(config.RolePrimary)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/health", nil))
	var body2 HealthResponse
	_ = json.Unmarshal(rec2.Body.Bytes(), &body2)
	if body2.Role != config.RolePrimary {
		t.Fatalf("expected updated role PRIMARY, got %q", body2.Role)
	}
}

func TestKVServerEndToEndReplicationFilterAndRecovery(t *testing.T) {
	ctx := context.Background()
	replicaDir := t.TempDir()
	replica := startKVNode(t, "kv-s1-r", "shard-1", config.RoleReplica, "", replicaDir, kvpb.ReplicationMode_REPL_SYNC)

	primaryDir := t.TempDir()
	primary := startKVNode(t, "kv-s1-p", "shard-1", config.RolePrimary, replica.addr, primaryDir, kvpb.ReplicationMode_REPL_SYNC)
	defer primary.stop()

	// 1. SYNC Put + Get + BatchGet + FilterByMetadata.
	p1, err := primary.client.Put(ctx, &kvpb.PutRequest{
		DocId:           "d1",
		Text:            "raft leader election",
		MetadataJson:    `{"author":"Alice","year":2026,"topic":"raft"}`,
		ReplicationMode: kvpb.ReplicationMode_REPL_SYNC,
	})
	if err != nil || !p1.GetOk() || !p1.GetReplicated() || p1.GetSeq() != 1 || p1.GetNodeId() != "kv-s1-p" {
		t.Fatalf("Put d1 unexpected: resp=%+v err=%v", p1, err)
	}

	p2, err := primary.client.Put(ctx, &kvpb.PutRequest{
		DocId:           "d2",
		Text:            "bbolt storage engine",
		MetadataJson:    `{"author":"Bob","year":2025,"topic":"kv"}`,
		ReplicationMode: kvpb.ReplicationMode_REPL_SYNC,
	})
	if err != nil || !p2.GetOk() || !p2.GetReplicated() || p2.GetSeq() != 2 {
		t.Fatalf("Put d2 unexpected: resp=%+v err=%v", p2, err)
	}

	getResp, err := replica.client.Get(ctx, &kvpb.GetRequest{DocId: "d1", ReadMode: kvpb.ReadMode_READ_EVENTUAL})
	if err != nil || !getResp.GetFound() || getResp.GetDoc().GetText() != "raft leader election" {
		t.Fatalf("Replica Get d1 unexpected: resp=%+v err=%v", getResp, err)
	}

	batchResp, err := primary.client.BatchGet(ctx, &kvpb.BatchGetRequest{DocIds: []string{"d2", "d1"}})
	if err != nil || len(batchResp.GetDocs()) != 2 {
		t.Fatalf("BatchGet unexpected: resp=%+v err=%v", batchResp, err)
	}

	filterResp, err := primary.client.FilterByMetadata(ctx, &kvpb.FilterRequest{
		Conditions: []*kvpb.FilterCondition{
			{Field: "year", Op: "gte", Value: "2026"},
			{Field: "topic", Op: "contains", Value: "raf"},
		},
	})
	if err != nil || len(filterResp.GetDocIds()) != 1 || filterResp.GetDocIds()[0] != "d1" {
		t.Fatalf("FilterByMetadata unexpected: resp=%+v err=%v", filterResp, err)
	}

	// 2. Delete in SYNC mode.
	delResp, err := primary.client.Delete(ctx, &kvpb.DeleteRequest{DocId: "d2", ReplicationMode: kvpb.ReplicationMode_REPL_SYNC})
	if err != nil || !delResp.GetOk() || !delResp.GetReplicated() {
		t.Fatalf("Delete d2 unexpected: resp=%+v err=%v", delResp, err)
	}

	// 3. Switch to ASYNC via SetConfig and write 3 docs.
	cfgResp, err := primary.client.SetConfig(ctx, &kvpb.SetKVConfigRequest{ReplicationMode: kvpb.ReplicationMode_REPL_ASYNC})
	if err != nil || !cfgResp.GetOk() {
		t.Fatalf("SetConfig ASYNC unexpected: resp=%+v err=%v", cfgResp, err)
	}
	for i := 3; i <= 5; i++ {
		_, err := primary.client.Put(ctx, &kvpb.PutRequest{
			DocId:           fmt.Sprintf("d%d", i),
			Text:            fmt.Sprintf("async doc %d", i),
			MetadataJson:    `{"year":2026}`,
			ReplicationMode: kvpb.ReplicationMode_REPL_ASYNC,
		})
		if err != nil {
			t.Fatalf("async Put d%d: %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := replica.client.GetStats(ctx, &kvpb.KVStatsRequest{})
		if st != nil && st.GetLastSeq() == 6 && st.GetDocCount() == 4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	rStats, err := replica.client.GetStats(ctx, &kvpb.KVStatsRequest{})
	if err != nil || rStats.GetLastSeq() != 6 || rStats.GetDocCount() != 4 {
		t.Fatalf("replica did not catch up async writes: stats=%+v err=%v", rStats, err)
	}

	// 4. Stop replica, write more docs on primary (SYNC degrades gracefully), restart replica and SyncFromPeer.
	replica.stop()

	degraded, err := primary.client.Put(ctx, &kvpb.PutRequest{
		DocId:           "d6",
		Text:            "while replica down 1",
		MetadataJson:    `{"year":2026}`,
		ReplicationMode: kvpb.ReplicationMode_REPL_SYNC,
	})
	if err != nil || !degraded.GetOk() || degraded.GetReplicated() {
		t.Fatalf("expected Ok=true, Replicated=false while replica down, got %+v err=%v", degraded, err)
	}
	_, _ = primary.client.Put(ctx, &kvpb.PutRequest{
		DocId:           "d7",
		Text:            "while replica down 2",
		MetadataJson:    `{"year":2026}`,
		ReplicationMode: kvpb.ReplicationMode_REPL_SYNC,
	})

	restarted := startKVNode(t, "kv-s1-r", "shard-1", config.RoleReplica, primary.addr, replicaDir, kvpb.ReplicationMode_REPL_SYNC)
	defer restarted.stop()

	appliedSeq, err := restarted.repl.SyncFromPeer(ctx)
	if err != nil || appliedSeq != 8 {
		t.Fatalf("SyncFromPeer = (%d, %v), want (8, nil)", appliedSeq, err)
	}

	pStats, _ := primary.client.GetStats(ctx, &kvpb.KVStatsRequest{})
	reStats, _ := restarted.client.GetStats(ctx, &kvpb.KVStatsRequest{})
	if pStats.GetLastSeq() != reStats.GetLastSeq() || pStats.GetDocCount() != reStats.GetDocCount() {
		t.Fatalf("primary stats %+v != restarted replica stats %+v", pStats, reStats)
	}
	g7, err := restarted.client.Get(ctx, &kvpb.GetRequest{DocId: "d7"})
	if err != nil || !g7.GetFound() || g7.GetDoc().GetText() != "while replica down 2" {
		t.Fatalf("restarted replica missing d7: resp=%+v err=%v", g7, err)
	}
}
