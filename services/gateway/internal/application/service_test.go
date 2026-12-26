package application

import (
	"context"
	"errors"
	"sync"
	"testing"

	"veckv/services/gateway/internal/api"
	"veckv/services/gateway/internal/idgen"
	"veckv/services/gateway/internal/routing"
)

type fakeBackend struct {
	mu              sync.Mutex
	topology        Topology
	kvPut           Mutation
	vectorUpsert    Mutation
	vectorUpsertErr error
	getErrors       map[string]error
	filterResults   map[string][]string
	searchErrors    map[string]error
	searchResults   map[string]SearchResult
	kvStats         map[string]KVStats
	vectorStats     map[string]VectorStats
	documents       map[string]api.Document
	configErrors    map[string]error
	kvPutErrors     map[string]error
	searchCalls     int
	deleteKVCalls   int
	deleteVecCalls  int
	lastKVNode      string
	lastVectorNode  string
}

func (backend *fakeBackend) GetTopology(context.Context) (Topology, error) {
	return backend.topology, nil
}

func (backend *fakeBackend) Embed(context.Context, []string) ([][]float32, float64, error) {
	return [][]float32{{0.1, 0.2}}, 1.5, nil
}

func (backend *fakeBackend) PutKV(_ context.Context, node Node, document api.DocumentInput, _ string) (Mutation, error) {
	backend.mu.Lock()
	backend.lastKVNode = node.ID
	backend.mu.Unlock()
	if err := backend.kvPutErrors[document.DocID]; err != nil {
		return Mutation{}, err
	}
	return backend.kvPut, nil
}

func (backend *fakeBackend) GetKV(_ context.Context, node Node, docID, _ string) (ReadResult, error) {
	if err := backend.getErrors[node.ID]; err != nil {
		return ReadResult{}, err
	}
	return ReadResult{Found: true, Doc: api.Document{DocID: docID, Text: "text"}, NodeID: node.ID}, nil
}

func (backend *fakeBackend) DeleteKV(context.Context, Node, string, string) (Mutation, error) {
	backend.deleteKVCalls++
	return Mutation{OK: true, Replicated: true}, nil
}

func (backend *fakeBackend) BatchGetKV(context.Context, Node, []string) ([]api.Document, error) {
	documents := make([]api.Document, 0)
	for _, document := range backend.documents {
		documents = append(documents, document)
	}
	return documents, nil
}

func (backend *fakeBackend) FilterKV(_ context.Context, node Node, _ []api.FilterCondition) ([]string, error) {
	return backend.filterResults[node.ShardID], nil
}

func (backend *fakeBackend) GetKVStats(_ context.Context, node Node) (KVStats, error) {
	return backend.kvStats[node.ID], nil
}

func (backend *fakeBackend) SetKVConfig(_ context.Context, node Node, _ string) error {
	return backend.configErrors[node.ID]
}

func (backend *fakeBackend) UpsertVector(context.Context, Node, string, []float32, string) (Mutation, error) {
	return backend.vectorUpsert, backend.vectorUpsertErr
}

func (backend *fakeBackend) DeleteVector(context.Context, Node, string, string) (Mutation, error) {
	backend.deleteVecCalls++
	return Mutation{OK: true, Replicated: true}, nil
}

func (backend *fakeBackend) SearchVector(_ context.Context, node Node, _ []float32, _ int, _ []string, _ string) (SearchResult, error) {
	backend.searchCalls++
	if err := backend.searchErrors[node.ID]; err != nil {
		return SearchResult{}, err
	}
	if result, found := backend.searchResults[node.ID]; found {
		return result, nil
	}
	return SearchResult{NodeID: node.ID}, nil
}

func (backend *fakeBackend) GetVectorStats(_ context.Context, node Node) (VectorStats, error) {
	return backend.vectorStats[node.ID], nil
}

func (backend *fakeBackend) SetVectorConfig(_ context.Context, node Node, _, _ string) error {
	return backend.configErrors[node.ID]
}

func newTestService(t *testing.T, backend *fakeBackend) *Service {
	t.Helper()
	idGenerator, err := idgen.New(1)
	if err != nil {
		t.Fatal(err)
	}
	ring, err := routing.NewHashRing(64)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(backend, idGenerator, ring)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func oneShardTopology() Topology {
	return Topology{Shards: []Shard{{
		ID: "shard-1",
		KVNodes: []Node{
			{ID: "kv-primary", ShardID: "shard-1", ServiceType: "KV", Role: "PRIMARY", Alive: true},
			{ID: "kv-replica", ShardID: "shard-1", ServiceType: "KV", Role: "REPLICA", Alive: true},
		},
		VectorNodes: []Node{
			{ID: "vec-primary", ShardID: "shard-1", ServiceType: "VECTOR", Role: "PRIMARY", Alive: true},
			{ID: "vec-replica", ShardID: "shard-1", ServiceType: "VECTOR", Role: "REPLICA", Alive: true},
		},
	}}}
}

func TestWriteDocumentGeneratesIDAndCallsBothPrimaries(t *testing.T) {
	backend := &fakeBackend{
		topology:     oneShardTopology(),
		kvPut:        Mutation{OK: true, Replicated: true, NodeID: "kv-primary"},
		vectorUpsert: Mutation{OK: true, Replicated: true, NodeID: "vec-primary"},
	}
	service := newTestService(t, backend)

	response, err := service.WriteDocument(context.Background(), api.WriteDocumentRequest{
		DocumentInput: api.DocumentInput{Text: "distributed systems"}, ReplicationMode: "SYNC",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !response.OK || response.DocID == "" || response.ShardID != "shard-1" {
		t.Fatalf("unexpected write response: %#v", response)
	}
	if backend.lastKVNode != "kv-primary" || !response.Replicated {
		t.Fatalf("write did not use the expected primary: response=%#v node=%q", response, backend.lastKVNode)
	}
}

func TestWriteDocumentDeletesSuccessfulSideWhenOtherSideFails(t *testing.T) {
	backend := &fakeBackend{
		topology:        oneShardTopology(),
		kvPut:           Mutation{OK: true, NodeID: "kv-primary"},
		vectorUpsertErr: errors.New("vector node unavailable"),
	}
	service := newTestService(t, backend)

	_, err := service.WriteDocument(context.Background(), api.WriteDocumentRequest{
		DocumentInput: api.DocumentInput{DocID: "doc-1", Text: "distributed systems"}, ReplicationMode: "SYNC",
	})
	if err == nil {
		t.Fatal("expected write failure")
	}
	if backend.deleteKVCalls != 1 || backend.deleteVecCalls != 0 {
		t.Fatalf("unexpected compensation calls KV=%d Vector=%d", backend.deleteKVCalls, backend.deleteVecCalls)
	}
}

func TestEventualReadFailsOverToAliveReplica(t *testing.T) {
	backend := &fakeBackend{
		topology:  oneShardTopology(),
		getErrors: map[string]error{"kv-primary": errors.New("primary unavailable")},
	}
	service := newTestService(t, backend)

	response, err := service.GetDocument(context.Background(), "doc-1", "EVENTUAL")
	if err != nil {
		t.Fatal(err)
	}
	if !response.Found || response.ServedBy != "kv-replica" {
		t.Fatalf("unexpected failover response: %#v", response)
	}
}

func TestStrongReadDoesNotDowngradeToReplica(t *testing.T) {
	backend := &fakeBackend{
		topology:  oneShardTopology(),
		getErrors: map[string]error{"kv-primary": errors.New("primary unavailable")},
	}
	service := newTestService(t, backend)

	if _, err := service.GetDocument(context.Background(), "doc-1", "STRONG"); err == nil {
		t.Fatal("expected strong read to fail when primary is unavailable")
	}
}

func TestFilteredSearchSkipsShardWithNoCandidates(t *testing.T) {
	backend := &fakeBackend{
		topology:      oneShardTopology(),
		filterResults: map[string][]string{"shard-1": {}},
	}
	service := newTestService(t, backend)

	response, err := service.Search(context.Background(), api.SearchRequest{
		Query: "raft", TopK: 3, IndexType: "HNSW", Filter: []api.FilterCondition{{Field: "year", Op: "gte", Value: "2024"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if backend.searchCalls != 0 || len(response.Hits) != 0 || len(response.ShardTraces) != 1 {
		t.Fatalf("empty filter result was not preserved: calls=%d response=%#v", backend.searchCalls, response)
	}
}

func TestSearchFailsOverAndFillsTopHitDocument(t *testing.T) {
	backend := &fakeBackend{
		topology:     oneShardTopology(),
		searchErrors: map[string]error{"vec-primary": errors.New("primary unavailable")},
		searchResults: map[string]SearchResult{"vec-replica": {
			NodeID: "vec-replica",
			Hits: []api.SearchHit{
				{DocID: "doc-2", Score: 0.4},
				{DocID: "doc-1", Score: 0.9},
			},
			LatencyMS: 3.2,
		}},
		documents: map[string]api.Document{
			"doc-1": {DocID: "doc-1", Text: "best match", Metadata: map[string]any{"year": float64(2026)}},
			"doc-2": {DocID: "doc-2", Text: "other match"},
		},
	}
	service := newTestService(t, backend)

	response, err := service.Search(context.Background(), api.SearchRequest{Query: "raft", TopK: 1, IndexType: "HNSW"})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Hits) != 1 || response.Hits[0].DocID != "doc-1" || response.Hits[0].Text != "best match" {
		t.Fatalf("unexpected top hit: %#v", response.Hits)
	}
	if len(response.ShardTraces) != 1 || !response.ShardTraces[0].Failover || response.ShardTraces[0].VectorNode != "vec-replica" {
		t.Fatalf("failover trace is incorrect: %#v", response.ShardTraces)
	}
}

func TestClusterStatusUsesNodeStatsAndReportsProbeErrors(t *testing.T) {
	topology := oneShardTopology()
	topology.Shards[0].KVNodes[1].Alive = false
	backend := &fakeBackend{
		topology: topology,
		kvStats: map[string]KVStats{
			"kv-primary": {DocCount: 12, LastSeq: 8, Role: "PRIMARY"},
		},
		vectorStats: map[string]VectorStats{
			"vec-primary": {VectorCount: 12, LastSeq: 8, Role: "PRIMARY"},
		},
	}
	service := newTestService(t, backend)

	response, err := service.ClusterStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if response.Shards[0].KVNodes[0].DocCount != 12 || response.Shards[0].VectorNodes[0].VectorCount != 12 ||
		response.Shards[0].DocCount != 12 || response.Shards[0].VectorCount != 12 {
		t.Fatalf("node stats were not included: %#v", response.Shards[0])
	}
	if response.Shards[0].KVNodes[1].Alive {
		t.Fatal("topology-declared dead node was marked alive")
	}
}

func TestBatchWriteReportsPerDocumentFailures(t *testing.T) {
	backend := &fakeBackend{
		topology:     oneShardTopology(),
		kvPut:        Mutation{OK: true, NodeID: "kv-primary"},
		vectorUpsert: Mutation{OK: true, NodeID: "vec-primary"},
	}
	service := newTestService(t, backend)
	response, err := service.WriteBatch(context.Background(), api.BatchWriteRequest{
		Docs: []api.DocumentInput{{Text: "first"}, {DocID: "second", Text: "second"}, {DocID: "third"}}, ReplicationMode: "SYNC",
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.OK || response.Total != 3 || response.Succeeded != 2 || response.Failed != 1 {
		t.Fatalf("unexpected batch result: %#v", response)
	}
	if response.Results[0].DocID == "" || response.Results[1].DocID != "second" || response.Results[2].OK {
		t.Fatalf("batch IDs were not preserved: %#v", response.Results)
	}
}

func TestUpdateConfigReportsDeadAndFailedNodes(t *testing.T) {
	topology := oneShardTopology()
	topology.Shards[0].KVNodes[1].Alive = false
	backend := &fakeBackend{
		topology:     topology,
		configErrors: map[string]error{"vec-primary": errors.New("configuration rejected")},
	}
	service := newTestService(t, backend)

	response, err := service.UpdateClusterConfig(context.Background(), api.UpdateClusterConfigRequest{
		ReplicationMode: "ASYNC", IndexType: "FLAT",
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.OK || len(response.Failures) != 2 {
		t.Fatalf("partial config update was reported as success: %#v", response)
	}
	if response.Config.ReplicationMode != "SYNC" || response.Config.IndexType != "HNSW" {
		t.Fatalf("failed config update changed the reported active config: %#v", response.Config)
	}
}
