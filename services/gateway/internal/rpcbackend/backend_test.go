package rpcbackend

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"veckv/gen/go/kvpb"
	"veckv/gen/go/metapb"
	"veckv/gen/go/vectorpb"
	"veckv/services/gateway/internal/api"
	"veckv/services/gateway/internal/application"
	"veckv/services/gateway/internal/config"
	"veckv/services/gateway/internal/httpapi"
	"veckv/services/gateway/internal/idgen"
	"veckv/services/gateway/internal/routing"
)

type mockServices struct {
	metapb.UnimplementedMetaServiceServer
	vectorpb.UnimplementedEmbedderServiceServer
	kvpb.UnimplementedKVServiceServer
	putRequest *kvpb.PutRequest
	dataAddr   string
}

type mockVectorService struct {
	vectorpb.UnimplementedVectorServiceServer
	upsertRequest *vectorpb.UpsertVectorRequest
}

func (services *mockServices) GetClusterTopology(context.Context, *metapb.GetTopologyRequest) (*metapb.GetTopologyResponse, error) {
	return &metapb.GetTopologyResponse{
		Version: 5,
		Shards: []*metapb.ShardRoute{{
			ShardId: "shard-1",
			KvNodes: []*metapb.NodeInfo{{
				NodeId: "kv-s1-p", ServiceType: metapb.ServiceType_SERVICE_KV,
				ShardId: "shard-1", Role: metapb.NodeRole_ROLE_PRIMARY,
				GrpcAddr: services.dataAddr, Alive: true,
			}},
			VectorNodes: []*metapb.NodeInfo{{
				NodeId: "vec-s1-p", ServiceType: metapb.ServiceType_SERVICE_VECTOR,
				ShardId: "shard-1", Role: metapb.NodeRole_ROLE_PRIMARY,
				GrpcAddr: services.dataAddr, Alive: true,
			}},
		}},
	}, nil
}

func (services *mockServices) GetRaftStatus(context.Context, *metapb.GetRaftStatusRequest) (*metapb.RaftStatusResponse, error) {
	return &metapb.RaftStatusResponse{
		NodeId: "meta-1", Role: metapb.RaftRole_RAFT_LEADER, Term: 4, CommitIndex: 10, LogLength: 12,
	}, nil
}

func (services *mockServices) Embed(context.Context, *vectorpb.EmbedRequest) (*vectorpb.EmbedResponse, error) {
	return &vectorpb.EmbedResponse{
		Dim: 2, LatencyMs: 1.5, Embeddings: []*vectorpb.VectorData{{Values: []float32{0.25, 0.75}}},
	}, nil
}

func (services *mockServices) Put(_ context.Context, request *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	services.putRequest = request
	return &kvpb.PutResponse{Ok: true, Replicated: true, NodeId: "kv-s1-p", Seq: 8}, nil
}

func (services *mockServices) Get(context.Context, *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	return &kvpb.GetResponse{
		Found: true, NodeId: "kv-s1-p",
		Doc: &kvpb.Document{DocId: "doc-1", Text: "gateway document", MetadataJson: `{"year":2026}`, Seq: 8},
	}, nil
}

func (services *mockServices) Delete(context.Context, *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	return &kvpb.DeleteResponse{Ok: true, Replicated: true, NodeId: "kv-s1-p", Seq: 9}, nil
}

func (services *mockServices) BatchGet(context.Context, *kvpb.BatchGetRequest) (*kvpb.BatchGetResponse, error) {
	return &kvpb.BatchGetResponse{NodeId: "kv-s1-p", Docs: []*kvpb.Document{{
		DocId: "doc-1", Text: "gateway document", MetadataJson: `{"year":2026}`, Seq: 8,
	}}}, nil
}

func (services *mockServices) FilterByMetadata(context.Context, *kvpb.FilterRequest) (*kvpb.FilterResponse, error) {
	return &kvpb.FilterResponse{NodeId: "kv-s1-p", ShardId: "shard-1", DocIds: []string{"doc-1"}}, nil
}

func (services *mockServices) GetStats(context.Context, *kvpb.KVStatsRequest) (*kvpb.KVStatsResponse, error) {
	return &kvpb.KVStatsResponse{NodeId: "kv-s1-p", ShardId: "shard-1", Role: "PRIMARY", DocCount: 3, LastSeq: 9}, nil
}

func (services *mockServices) SetConfig(context.Context, *kvpb.SetKVConfigRequest) (*kvpb.SetKVConfigResponse, error) {
	return &kvpb.SetKVConfigResponse{Ok: true}, nil
}

func (services *mockVectorService) UpsertVector(_ context.Context, request *vectorpb.UpsertVectorRequest) (*vectorpb.UpsertVectorResponse, error) {
	services.upsertRequest = request
	return &vectorpb.UpsertVectorResponse{Ok: true, Replicated: true, NodeId: "vec-s1-p", Seq: 9}, nil
}

func (services *mockVectorService) DeleteVector(context.Context, *vectorpb.DeleteVectorRequest) (*vectorpb.DeleteVectorResponse, error) {
	return &vectorpb.DeleteVectorResponse{Ok: true, Replicated: true, NodeId: "vec-s1-p"}, nil
}

func (services *mockVectorService) SearchTopK(context.Context, *vectorpb.SearchTopKRequest) (*vectorpb.SearchTopKResponse, error) {
	return &vectorpb.SearchTopKResponse{NodeId: "vec-s1-p", LatencyMs: 2.5, Hits: []*vectorpb.SearchHit{{DocId: "doc-1", Score: 0.9}}}, nil
}

func (services *mockVectorService) GetStats(context.Context, *vectorpb.VectorStatsRequest) (*vectorpb.VectorStatsResponse, error) {
	return &vectorpb.VectorStatsResponse{NodeId: "vec-s1-p", ShardId: "shard-1", Role: "PRIMARY", VectorCount: 3, LastSeq: 9}, nil
}

func (services *mockVectorService) SetConfig(context.Context, *vectorpb.SetVectorConfigRequest) (*vectorpb.SetVectorConfigResponse, error) {
	return &vectorpb.SetVectorConfigResponse{Ok: true}, nil
}

func startMockServer(t *testing.T) (string, *mockServices, *mockVectorService) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	services := &mockServices{}
	vectorService := &mockVectorService{}
	metapb.RegisterMetaServiceServer(server, services)
	vectorpb.RegisterEmbedderServiceServer(server, services)
	kvpb.RegisterKVServiceServer(server, services)
	vectorpb.RegisterVectorServiceServer(server, vectorService)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	services.dataAddr = listener.Addr().String()
	return listener.Addr().String(), services, vectorService
}

func TestBackendCallsGeneratedMetaEmbedAndKVStubs(t *testing.T) {
	address, services, _ := startMockServer(t)
	backend, err := New(config.Config{
		MetaAddrs: []string{address}, EmbedderAddr: address, RPCTimeout: 250 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	topology, err := backend.GetTopology(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if topology.Version != 5 || len(topology.Shards) != 1 || len(topology.RaftNodes) != 1 {
		t.Fatalf("unexpected topology: %#v", topology)
	}
	if topology.Shards[0].KVNodes[0].ServiceType != "KV" || topology.Shards[0].VectorNodes[0].Role != "PRIMARY" {
		t.Fatalf("node roles were not converted from generated enums: %#v", topology.Shards[0])
	}
	if topology.RaftNodes[0].Role != "leader" {
		t.Fatalf("Raft role should match REST consumer values, got %q", topology.RaftNodes[0].Role)
	}

	embeddings, latency, err := backend.Embed(context.Background(), []string{"gateway"})
	if err != nil {
		t.Fatal(err)
	}
	if len(embeddings) != 1 || len(embeddings[0]) != 2 || latency != 1.5 {
		t.Fatalf("unexpected embedding response vectors=%#v latency=%v", embeddings, latency)
	}

	mutation, err := backend.PutKV(context.Background(), application.Node{
		ID: "kv-s1-p", Address: address,
	}, api.DocumentInput{DocID: "doc-1", Text: "body", Metadata: map[string]any{
		"year": float64(2026), "category": "distributed",
	}}, "ASYNC")
	if err != nil {
		t.Fatal(err)
	}
	if !mutation.OK || !mutation.Replicated || mutation.NodeID != "kv-s1-p" || mutation.Seq != 8 {
		t.Fatalf("unexpected KV mutation: %#v", mutation)
	}
	if services.putRequest.GetReplicationMode() != kvpb.ReplicationMode_REPL_ASYNC {
		t.Fatalf("KV replication enum was not mapped: %v", services.putRequest.GetReplicationMode())
	}
	if services.putRequest.GetMetadataJson() != `{"category":"distributed","year":2026}` {
		t.Fatalf("metadata JSON is incorrect: %s", services.putRequest.GetMetadataJson())
	}
}

func TestBackendExercisesEveryGatewayKVAndVectorRPC(t *testing.T) {
	address, _, _ := startMockServer(t)
	backend, err := New(config.Config{
		MetaAddrs: []string{address}, EmbedderAddr: address, RPCTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	kvNode := application.Node{ID: "kv-s1-p", Address: address, ServiceType: "KV"}
	vectorNode := application.Node{ID: "vec-s1-p", Address: address, ServiceType: "VECTOR"}

	read, err := backend.GetKV(context.Background(), kvNode, "doc-1", "EVENTUAL")
	if err != nil || !read.Found || read.Doc.Text != "gateway document" || read.NodeID != "kv-s1-p" {
		t.Fatalf("KV Get mapping failed: result=%#v error=%v", read, err)
	}
	deletedKV, err := backend.DeleteKV(context.Background(), kvNode, "doc-1", "ASYNC")
	if err != nil || !deletedKV.OK || !deletedKV.Replicated {
		t.Fatalf("KV Delete mapping failed: result=%#v error=%v", deletedKV, err)
	}
	documents, err := backend.BatchGetKV(context.Background(), kvNode, []string{"doc-1"})
	if err != nil || len(documents) != 1 || documents[0].DocID != "doc-1" {
		t.Fatalf("KV BatchGet mapping failed: documents=%#v error=%v", documents, err)
	}
	ids, err := backend.FilterKV(context.Background(), kvNode, []api.FilterCondition{{Field: "year", Op: "gte", Value: "2024"}})
	if err != nil || len(ids) != 1 || ids[0] != "doc-1" {
		t.Fatalf("KV FilterByMetadata mapping failed: ids=%#v error=%v", ids, err)
	}
	kvStats, err := backend.GetKVStats(context.Background(), kvNode)
	if err != nil || kvStats.DocCount != 3 || kvStats.Role != "PRIMARY" {
		t.Fatalf("KV GetStats mapping failed: stats=%#v error=%v", kvStats, err)
	}
	if err := backend.SetKVConfig(context.Background(), kvNode, "ASYNC"); err != nil {
		t.Fatalf("KV SetConfig failed: %v", err)
	}

	deletedVector, err := backend.DeleteVector(context.Background(), vectorNode, "doc-1", "ASYNC")
	if err != nil || !deletedVector.OK || !deletedVector.Replicated {
		t.Fatalf("Vector DeleteVector mapping failed: result=%#v error=%v", deletedVector, err)
	}
	search, err := backend.SearchVector(context.Background(), vectorNode, []float32{0.25, 0.75}, 5, []string{"doc-1"}, "FLAT")
	if err != nil || search.NodeID != "vec-s1-p" || len(search.Hits) != 1 || search.Hits[0].DocID != "doc-1" {
		t.Fatalf("Vector SearchTopK mapping failed: result=%#v error=%v", search, err)
	}
	vectorStats, err := backend.GetVectorStats(context.Background(), vectorNode)
	if err != nil || vectorStats.VectorCount != 3 || vectorStats.Role != "PRIMARY" {
		t.Fatalf("Vector GetStats mapping failed: stats=%#v error=%v", vectorStats, err)
	}
	if err := backend.SetVectorConfig(context.Background(), vectorNode, "ASYNC", "FLAT"); err != nil {
		t.Fatalf("Vector SetConfig failed: %v", err)
	}
}

func TestHTTPWriteUsesMockGRPCMetaEmbedKVAndVectorServices(t *testing.T) {
	address, kvServices, vectorService := startMockServer(t)
	backend, err := New(config.Config{
		MetaAddrs: []string{address}, EmbedderAddr: address, RPCTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	idGenerator, err := idgen.New(3)
	if err != nil {
		t.Fatal(err)
	}
	ring, err := routing.NewHashRing(64)
	if err != nil {
		t.Fatal(err)
	}
	service, err := application.NewService(backend, idGenerator, ring)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.SetDefaults("SYNC", "HNSW"); err != nil {
		t.Fatal(err)
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/docs", strings.NewReader(
		`{"text":"gateway document","metadata":{"year":2026}}`,
	))
	httpapi.NewRouter(service).ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("write API returned %d: %s", recorder.Code, recorder.Body.String())
	}
	if kvServices.putRequest == nil || kvServices.putRequest.GetDocId() == "" {
		t.Fatal("HTTP write did not call KV Put with a generated document ID")
	}
	if vectorService.upsertRequest == nil || vectorService.upsertRequest.GetDocId() != kvServices.putRequest.GetDocId() {
		t.Fatal("HTTP write did not upsert the matching vector document")
	}
	if vectorService.upsertRequest.GetReplicationMode() != vectorpb.ReplicationMode_REPL_SYNC {
		t.Fatalf("default replication mode was not passed to Vector: %v", vectorService.upsertRequest.GetReplicationMode())
	}
}

func TestBackendMapsVectorEnumsAndSearchHits(t *testing.T) {
	address, _, vectorService := startMockServer(t)
	backend, err := New(config.Config{
		MetaAddrs: []string{address}, EmbedderAddr: address, RPCTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	mutation, err := backend.UpsertVector(context.Background(), application.Node{ID: "vec-s1-p", Address: address},
		"doc-1", []float32{0.25, 0.75}, "ASYNC")
	if err != nil {
		t.Fatal(err)
	}
	if !mutation.OK || vectorService.upsertRequest.GetReplicationMode() != vectorpb.ReplicationMode_REPL_ASYNC {
		t.Fatalf("vector enum or mutation mapping failed: %#v", mutation)
	}
}
