package application

import (
	"context"
	"errors"

	"veckv/services/gateway/internal/api"
)

var ErrUnavailable = errors.New("gateway backend is unavailable")

type Gateway interface {
	WriteDocument(context.Context, api.WriteDocumentRequest) (api.WriteDocumentResponse, error)
	WriteBatch(context.Context, api.BatchWriteRequest) (api.BatchWriteResponse, error)
	GetDocument(context.Context, string, string) (api.GetDocumentResponse, error)
	DeleteDocument(context.Context, string) (api.DeleteDocumentResponse, error)
	Search(context.Context, api.SearchRequest) (api.SearchResponse, error)
	ClusterStatus(context.Context) (api.ClusterStatusResponse, error)
	UpdateClusterConfig(context.Context, api.UpdateClusterConfigRequest) (api.UpdateClusterConfigResponse, error)
}

type Node struct {
	ID          string
	Address     string
	ShardID     string
	ServiceType string
	Role        string
	Alive       bool
	DocCount    uint64
	VectorCount uint64
	LastSeq     uint64
}

type Shard struct {
	ID          string
	KVNodes     []Node
	VectorNodes []Node
}

type Topology struct {
	Version   uint64
	RaftNodes []api.RaftNodeStatus
	Shards    []Shard
}

type Mutation struct {
	OK         bool
	Replicated bool
	NodeID     string
	Seq        uint64
	Error      string
}

type ReadResult struct {
	Found  bool
	Doc    api.Document
	NodeID string
}

type SearchResult struct {
	Hits      []api.SearchHit
	NodeID    string
	LatencyMS float64
}

type KVStats struct {
	DocCount uint64
	LastSeq  uint64
	Role     string
}

type VectorStats struct {
	VectorCount uint64
	LastSeq     uint64
	Role        string
}

type Backend interface {
	GetTopology(context.Context) (Topology, error)
	Embed(context.Context, []string) ([][]float32, float64, error)
	PutKV(context.Context, Node, api.DocumentInput, string) (Mutation, error)
	GetKV(context.Context, Node, string, string) (ReadResult, error)
	DeleteKV(context.Context, Node, string, string) (Mutation, error)
	BatchGetKV(context.Context, Node, []string) ([]api.Document, error)
	FilterKV(context.Context, Node, []api.FilterCondition) ([]string, error)
	GetKVStats(context.Context, Node) (KVStats, error)
	SetKVConfig(context.Context, Node, string) error
	UpsertVector(context.Context, Node, string, []float32, string) (Mutation, error)
	DeleteVector(context.Context, Node, string, string) (Mutation, error)
	SearchVector(context.Context, Node, []float32, int, []string, string) (SearchResult, error)
	GetVectorStats(context.Context, Node) (VectorStats, error)
	SetVectorConfig(context.Context, Node, string, string) error
}
