package api

type DocumentInput struct {
	DocID    string         `json:"doc_id,omitempty"`
	Text     string         `json:"text"`
	Metadata map[string]any `json:"metadata"`
}

type WriteDocumentRequest struct {
	DocumentInput
	ReplicationMode string `json:"replication_mode,omitempty"`
}

type BatchWriteRequest struct {
	Docs            []DocumentInput `json:"docs"`
	ReplicationMode string          `json:"replication_mode,omitempty"`
}

type WriteDocumentResponse struct {
	OK         bool    `json:"ok"`
	DocID      string  `json:"doc_id"`
	ShardID    string  `json:"shard_id"`
	KVNode     string  `json:"kv_node"`
	VectorNode string  `json:"vec_node"`
	Replicated bool    `json:"replicated"`
	LatencyMS  float64 `json:"latency_ms"`
}

type BatchWriteResult struct {
	OK    bool   `json:"ok"`
	DocID string `json:"doc_id"`
	Error string `json:"error,omitempty"`
}

type BatchWriteResponse struct {
	OK        bool               `json:"ok"`
	Total     int                `json:"total"`
	Succeeded int                `json:"succeeded"`
	Failed    int                `json:"failed"`
	Results   []BatchWriteResult `json:"results"`
}

type Document struct {
	DocID    string         `json:"doc_id"`
	Text     string         `json:"text"`
	Metadata map[string]any `json:"metadata"`
	Seq      uint64         `json:"seq"`
}

type GetDocumentResponse struct {
	Found     bool      `json:"found"`
	Doc       *Document `json:"doc,omitempty"`
	ShardID   string    `json:"shard_id,omitempty"`
	ServedBy  string    `json:"served_by,omitempty"`
	LatencyMS float64   `json:"latency_ms"`
}

type DeleteDocumentResponse struct {
	OK         bool    `json:"ok"`
	DocID      string  `json:"doc_id"`
	ShardID    string  `json:"shard_id"`
	KVNode     string  `json:"kv_node"`
	VectorNode string  `json:"vec_node"`
	Replicated bool    `json:"replicated"`
	LatencyMS  float64 `json:"latency_ms"`
}

type FilterCondition struct {
	Field string `json:"field"`
	Op    string `json:"op"`
	Value string `json:"value"`
}

type SearchRequest struct {
	Query     string            `json:"query"`
	TopK      int               `json:"top_k"`
	IndexType string            `json:"index_type,omitempty"`
	Filter    []FilterCondition `json:"filter,omitempty"`
}

type SearchHit struct {
	DocID    string         `json:"doc_id"`
	Score    float32        `json:"score"`
	ShardID  string         `json:"shard_id"`
	Text     string         `json:"text"`
	Metadata map[string]any `json:"metadata"`
}

type ShardTrace struct {
	ShardID    string  `json:"shard_id"`
	VectorNode string  `json:"vec_node"`
	LatencyMS  float64 `json:"latency_ms"`
	Failover   bool    `json:"failover"`
}

type SearchResponse struct {
	Query          string       `json:"query"`
	IndexType      string       `json:"index_type"`
	TotalLatencyMS float64      `json:"total_latency_ms"`
	EmbedLatencyMS float64      `json:"embed_latency_ms"`
	ShardTraces    []ShardTrace `json:"shard_traces"`
	Hits           []SearchHit  `json:"hits"`
}

type RaftNodeStatus struct {
	NodeID      string `json:"node_id"`
	Alive       bool   `json:"alive"`
	Role        string `json:"role"`
	Term        uint64 `json:"term"`
	LeaderID    string `json:"leader_id"`
	CommitIndex uint64 `json:"commit_index"`
	LogLength   uint64 `json:"log_length"`
}

type DataNodeStatus struct {
	NodeID      string `json:"node_id"`
	Alive       bool   `json:"alive"`
	Role        string `json:"role"`
	DocCount    uint64 `json:"doc_count,omitempty"`
	VectorCount uint64 `json:"vector_count,omitempty"`
	LastSeq     uint64 `json:"last_seq"`
	Error       string `json:"error,omitempty"`
}

type ShardStatus struct {
	ShardID     string           `json:"shard_id"`
	DocCount    uint64           `json:"doc_count"`
	VectorCount uint64           `json:"vector_count"`
	KVNodes     []DataNodeStatus `json:"kv_nodes"`
	VectorNodes []DataNodeStatus `json:"vector_nodes"`
}

type Metrics struct {
	QPS          float64 `json:"qps"`
	AvgLatencyMS float64 `json:"avg_latency_ms"`
	P99LatencyMS float64 `json:"p99_latency_ms"`
	ErrorRate    float64 `json:"error_rate"`
}

type ClusterStatusResponse struct {
	RaftNodes []RaftNodeStatus `json:"raft_nodes"`
	Shards    []ShardStatus    `json:"shards"`
	Config    ClusterConfig    `json:"config"`
	Metrics   Metrics          `json:"metrics"`
}

type ClusterConfig struct {
	ReplicationMode string `json:"replication_mode"`
	IndexType       string `json:"index_type"`
}

type UpdateClusterConfigRequest struct {
	ReplicationMode string `json:"replication_mode"`
	IndexType       string `json:"index_type"`
}

type UpdateClusterConfigResponse struct {
	OK       bool          `json:"ok"`
	Config   ClusterConfig `json:"config"`
	Failures []string      `json:"failures,omitempty"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}
