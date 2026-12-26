package rpcbackend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"veckv/gen/go/kvpb"
	"veckv/gen/go/metapb"
	"veckv/gen/go/vectorpb"
	"veckv/services/gateway/internal/api"
	"veckv/services/gateway/internal/application"
	"veckv/services/gateway/internal/config"
)

type Backend struct {
	metaAddresses []string
	embedderAddr  string
	rpcTimeout    time.Duration

	connectionsMu sync.Mutex
	connections   map[string]*grpc.ClientConn

	topologyMu sync.RWMutex
	topology   application.Topology
	topologyOK bool

	lifecycleMu sync.Mutex
	cancel      context.CancelFunc
	finished    chan struct{}
}

func New(cfg config.Config) (*Backend, error) {
	if len(cfg.MetaAddrs) == 0 {
		return nil, errors.New("at least one Meta address is required")
	}
	if cfg.EmbedderAddr == "" {
		return nil, errors.New("Embedder address is required")
	}
	if cfg.RPCTimeout <= 0 {
		return nil, errors.New("RPC timeout must be positive")
	}
	return &Backend{
		metaAddresses: append([]string(nil), cfg.MetaAddrs...),
		embedderAddr:  cfg.EmbedderAddr,
		rpcTimeout:    cfg.RPCTimeout,
		connections:   make(map[string]*grpc.ClientConn),
	}, nil
}

func (backend *Backend) Start(parent context.Context) error {
	backend.lifecycleMu.Lock()
	defer backend.lifecycleMu.Unlock()
	if backend.cancel != nil {
		return errors.New("gRPC backend is already started")
	}
	ctx, cancel := context.WithCancel(parent)
	backend.cancel = cancel
	backend.finished = make(chan struct{})
	go backend.pollTopology(ctx, backend.finished)
	return nil
}

func (backend *Backend) Close() error {
	backend.lifecycleMu.Lock()
	cancel := backend.cancel
	finished := backend.finished
	backend.cancel = nil
	backend.finished = nil
	backend.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
		<-finished
	}

	backend.connectionsMu.Lock()
	defer backend.connectionsMu.Unlock()
	var closeErrors []error
	for address, connection := range backend.connections {
		if err := connection.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close connection to %s: %w", address, err))
		}
		delete(backend.connections, address)
	}
	return errors.Join(closeErrors...)
}

func (backend *Backend) pollTopology(ctx context.Context, finished chan struct{}) {
	defer close(finished)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		refreshContext, cancel := context.WithTimeout(ctx, backend.refreshTimeout())
		if _, err := backend.refreshTopology(refreshContext); err != nil && ctx.Err() == nil {
			fmt.Printf("gateway topology refresh failed: %v\n", err)
		}
		cancel()
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (backend *Backend) refreshTimeout() time.Duration {
	return backend.rpcTimeout * time.Duration(len(backend.metaAddresses)+1)
}

func (backend *Backend) GetTopology(ctx context.Context) (application.Topology, error) {
	backend.topologyMu.RLock()
	topology := cloneTopology(backend.topology)
	valid := backend.topologyOK
	backend.topologyMu.RUnlock()
	if valid {
		return topology, nil
	}

	refreshContext, cancel := context.WithTimeout(ctx, backend.refreshTimeout())
	defer cancel()
	return backend.refreshTopology(refreshContext)
}

func (backend *Backend) refreshTopology(ctx context.Context) (application.Topology, error) {
	var topologyResponse *metapb.GetTopologyResponse
	var lastError error
	for _, address := range backend.metaAddresses {
		rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
		client, err := backend.metaClient(address)
		if err == nil {
			topologyResponse, err = client.GetClusterTopology(rpcContext, &metapb.GetTopologyRequest{})
		}
		cancel()
		if err == nil {
			break
		}
		lastError = fmt.Errorf("Meta %s topology request failed: %w", address, err)
	}
	if topologyResponse == nil {
		return application.Topology{}, fmt.Errorf("all Meta nodes are unavailable: %w", lastError)
	}

	topology := application.Topology{
		Version: topologyResponse.GetVersion(),
	}
	for _, route := range topologyResponse.GetShards() {
		if route == nil {
			continue
		}
		shard := application.Shard{ID: route.GetShardId()}
		for _, node := range route.GetKvNodes() {
			if converted := convertNode(node); converted.ID != "" {
				shard.KVNodes = append(shard.KVNodes, converted)
			}
		}
		for _, node := range route.GetVectorNodes() {
			if converted := convertNode(node); converted.ID != "" {
				shard.VectorNodes = append(shard.VectorNodes, converted)
			}
		}
		topology.Shards = append(topology.Shards, shard)
	}

	type raftResult struct {
		status *metapb.RaftStatusResponse
		err    error
		index  int
	}
	raftResults := make(chan raftResult, len(backend.metaAddresses))
	for index, address := range backend.metaAddresses {
		index, address := index, address
		go func() {
			rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
			defer cancel()
			client, err := backend.metaClient(address)
			if err == nil {
				var statusResponse *metapb.RaftStatusResponse
				statusResponse, err = client.GetRaftStatus(rpcContext, &metapb.GetRaftStatusRequest{})
				if err == nil {
					raftResults <- raftResult{status: statusResponse, index: index}
					return
				}
			}
			raftResults <- raftResult{index: index, err: err}
		}()
	}
	for range len(backend.metaAddresses) {
		result := <-raftResults
		if result.err != nil {
			topology.RaftNodes = append(topology.RaftNodes, api.RaftNodeStatus{
				NodeID: metaNodeID(backend.metaAddresses[result.index], result.index),
				Alive:  false,
				Role:   "UNKNOWN",
			})
			continue
		}
		topology.RaftNodes = append(topology.RaftNodes, api.RaftNodeStatus{
			NodeID:      result.status.GetNodeId(),
			Alive:       true,
			Role:        strings.ToLower(strings.TrimPrefix(result.status.GetRole().String(), "RAFT_")),
			Term:        result.status.GetTerm(),
			LeaderID:    result.status.GetLeaderId(),
			CommitIndex: result.status.GetCommitIndex(),
			LogLength:   result.status.GetLogLength(),
		})
	}
	sort.Slice(topology.RaftNodes, func(left, right int) bool {
		return topology.RaftNodes[left].NodeID < topology.RaftNodes[right].NodeID
	})

	backend.topologyMu.Lock()
	if backend.topologyOK && isOlderTopology(topology, backend.topology) {
		cached := cloneTopology(backend.topology)
		backend.topologyMu.Unlock()
		return cached, nil
	}
	backend.topology = cloneTopology(topology)
	backend.topologyOK = true
	backend.topologyMu.Unlock()
	return topology, nil
}

func (backend *Backend) Embed(ctx context.Context, texts []string) ([][]float32, float64, error) {
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	connection, err := backend.connection(backend.embedderAddr)
	if err != nil {
		return nil, 0, err
	}
	response, err := vectorpb.NewEmbedderServiceClient(connection).Embed(rpcContext, &vectorpb.EmbedRequest{Texts: texts})
	if err != nil {
		return nil, 0, fmt.Errorf("Embedder RPC failed: %w", err)
	}
	embeddings := make([][]float32, 0, len(response.GetEmbeddings()))
	for _, vector := range response.GetEmbeddings() {
		if vector == nil {
			embeddings = append(embeddings, nil)
			continue
		}
		embeddings = append(embeddings, append([]float32(nil), vector.GetValues()...))
	}
	return embeddings, float64(response.GetLatencyMs()), nil
}

func (backend *Backend) PutKV(ctx context.Context, node application.Node, document api.DocumentInput, mode string) (application.Mutation, error) {
	metadata, err := json.Marshal(document.Metadata)
	if err != nil {
		return application.Mutation{}, fmt.Errorf("encode document metadata: %w", err)
	}
	client, err := backend.kvClient(node)
	if err != nil {
		return application.Mutation{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.Put(rpcContext, &kvpb.PutRequest{
		DocId: document.DocID, Text: document.Text, MetadataJson: string(metadata),
		ReplicationMode: kvReplicationMode(mode),
	})
	if err != nil {
		return application.Mutation{}, err
	}
	return application.Mutation{
		OK: response.GetOk(), Seq: response.GetSeq(), Replicated: response.GetReplicated(),
		NodeID: response.GetNodeId(), Error: response.GetError(),
	}, nil
}

func (backend *Backend) GetKV(ctx context.Context, node application.Node, docID, mode string) (application.ReadResult, error) {
	client, err := backend.kvClient(node)
	if err != nil {
		return application.ReadResult{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.Get(rpcContext, &kvpb.GetRequest{DocId: docID, ReadMode: kvReadMode(mode)})
	if err != nil {
		return application.ReadResult{}, err
	}
	if response.GetError() != "" {
		return application.ReadResult{}, errors.New(response.GetError())
	}
	result := application.ReadResult{Found: response.GetFound(), NodeID: response.GetNodeId()}
	if document := response.GetDoc(); document != nil {
		converted, err := convertDocument(document)
		if err != nil {
			return application.ReadResult{}, err
		}
		result.Doc = converted
	}
	return result, nil
}

func (backend *Backend) DeleteKV(ctx context.Context, node application.Node, docID, mode string) (application.Mutation, error) {
	client, err := backend.kvClient(node)
	if err != nil {
		return application.Mutation{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.Delete(rpcContext, &kvpb.DeleteRequest{DocId: docID, ReplicationMode: kvReplicationMode(mode)})
	if err != nil {
		return application.Mutation{}, err
	}
	return application.Mutation{
		OK: response.GetOk(), Seq: response.GetSeq(), Replicated: response.GetReplicated(),
		NodeID: response.GetNodeId(), Error: response.GetError(),
	}, nil
}

func (backend *Backend) BatchGetKV(ctx context.Context, node application.Node, docIDs []string) ([]api.Document, error) {
	client, err := backend.kvClient(node)
	if err != nil {
		return nil, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.BatchGet(rpcContext, &kvpb.BatchGetRequest{DocIds: docIDs})
	if err != nil {
		return nil, err
	}
	documents := make([]api.Document, 0, len(response.GetDocs()))
	for _, document := range response.GetDocs() {
		converted, err := convertDocument(document)
		if err != nil {
			return nil, err
		}
		documents = append(documents, converted)
	}
	return documents, nil
}

func (backend *Backend) FilterKV(ctx context.Context, node application.Node, conditions []api.FilterCondition) ([]string, error) {
	client, err := backend.kvClient(node)
	if err != nil {
		return nil, err
	}
	protoConditions := make([]*kvpb.FilterCondition, 0, len(conditions))
	for _, condition := range conditions {
		protoConditions = append(protoConditions, &kvpb.FilterCondition{
			Field: condition.Field, Op: condition.Op, Value: condition.Value,
		})
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.FilterByMetadata(rpcContext, &kvpb.FilterRequest{Conditions: protoConditions})
	if err != nil {
		return nil, err
	}
	return append([]string(nil), response.GetDocIds()...), nil
}

func (backend *Backend) GetKVStats(ctx context.Context, node application.Node) (application.KVStats, error) {
	client, err := backend.kvClient(node)
	if err != nil {
		return application.KVStats{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.GetStats(rpcContext, &kvpb.KVStatsRequest{})
	if err != nil {
		return application.KVStats{}, err
	}
	return application.KVStats{DocCount: response.GetDocCount(), LastSeq: response.GetLastSeq(), Role: response.GetRole()}, nil
}

func (backend *Backend) SetKVConfig(ctx context.Context, node application.Node, mode string) error {
	client, err := backend.kvClient(node)
	if err != nil {
		return err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.SetConfig(rpcContext, &kvpb.SetKVConfigRequest{ReplicationMode: kvReplicationMode(mode)})
	if err != nil {
		return err
	}
	if !response.GetOk() {
		return businessError(response.GetError(), "KV configuration was rejected")
	}
	return nil
}

func (backend *Backend) UpsertVector(ctx context.Context, node application.Node, docID string, values []float32, mode string) (application.Mutation, error) {
	client, err := backend.vectorClient(node)
	if err != nil {
		return application.Mutation{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.UpsertVector(rpcContext, &vectorpb.UpsertVectorRequest{
		DocId: docID, Vector: values, ReplicationMode: vectorReplicationMode(mode),
	})
	if err != nil {
		return application.Mutation{}, err
	}
	return application.Mutation{
		OK: response.GetOk(), Seq: response.GetSeq(), Replicated: response.GetReplicated(),
		NodeID: response.GetNodeId(), Error: response.GetError(),
	}, nil
}

func (backend *Backend) DeleteVector(ctx context.Context, node application.Node, docID, mode string) (application.Mutation, error) {
	client, err := backend.vectorClient(node)
	if err != nil {
		return application.Mutation{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.DeleteVector(rpcContext, &vectorpb.DeleteVectorRequest{
		DocId: docID, ReplicationMode: vectorReplicationMode(mode),
	})
	if err != nil {
		return application.Mutation{}, err
	}
	return application.Mutation{
		OK: response.GetOk(), Seq: response.GetSeq(), Replicated: response.GetReplicated(),
		NodeID: response.GetNodeId(), Error: response.GetError(),
	}, nil
}

func (backend *Backend) SearchVector(ctx context.Context, node application.Node, query []float32, topK int, candidateIDs []string, indexType string) (application.SearchResult, error) {
	client, err := backend.vectorClient(node)
	if err != nil {
		return application.SearchResult{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.SearchTopK(rpcContext, &vectorpb.SearchTopKRequest{
		QueryVector: query, TopK: int32(topK), CandidateDocIds: candidateIDs,
		IndexType: vectorIndexType(indexType),
	})
	if err != nil {
		return application.SearchResult{}, err
	}
	result := application.SearchResult{NodeID: response.GetNodeId(), LatencyMS: float64(response.GetLatencyMs())}
	for _, hit := range response.GetHits() {
		if hit == nil {
			continue
		}
		result.Hits = append(result.Hits, api.SearchHit{DocID: hit.GetDocId(), Score: hit.GetScore()})
	}
	return result, nil
}

func (backend *Backend) GetVectorStats(ctx context.Context, node application.Node) (application.VectorStats, error) {
	client, err := backend.vectorClient(node)
	if err != nil {
		return application.VectorStats{}, err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.GetStats(rpcContext, &vectorpb.VectorStatsRequest{})
	if err != nil {
		return application.VectorStats{}, err
	}
	return application.VectorStats{
		VectorCount: response.GetVectorCount(), LastSeq: response.GetLastSeq(), Role: response.GetRole(),
	}, nil
}

func (backend *Backend) SetVectorConfig(ctx context.Context, node application.Node, mode, indexType string) error {
	client, err := backend.vectorClient(node)
	if err != nil {
		return err
	}
	rpcContext, cancel := context.WithTimeout(ctx, backend.rpcTimeout)
	defer cancel()
	response, err := client.SetConfig(rpcContext, &vectorpb.SetVectorConfigRequest{
		IndexType: vectorIndexType(indexType), ReplicationMode: vectorReplicationMode(mode),
	})
	if err != nil {
		return err
	}
	if !response.GetOk() {
		return businessError(response.GetError(), "Vector configuration was rejected")
	}
	return nil
}

func (backend *Backend) metaClient(address string) (metapb.MetaServiceClient, error) {
	connection, err := backend.connection(address)
	if err != nil {
		return nil, err
	}
	return metapb.NewMetaServiceClient(connection), nil
}

func (backend *Backend) kvClient(node application.Node) (kvpb.KVServiceClient, error) {
	if node.Address == "" {
		return nil, fmt.Errorf("KV node %s has no gRPC address", node.ID)
	}
	connection, err := backend.connection(node.Address)
	if err != nil {
		return nil, err
	}
	return kvpb.NewKVServiceClient(connection), nil
}

func (backend *Backend) vectorClient(node application.Node) (vectorpb.VectorServiceClient, error) {
	if node.Address == "" {
		return nil, fmt.Errorf("Vector node %s has no gRPC address", node.ID)
	}
	connection, err := backend.connection(node.Address)
	if err != nil {
		return nil, err
	}
	return vectorpb.NewVectorServiceClient(connection), nil
}

func (backend *Backend) connection(address string) (*grpc.ClientConn, error) {
	backend.connectionsMu.Lock()
	defer backend.connectionsMu.Unlock()
	if connection := backend.connections[address]; connection != nil {
		return connection, nil
	}
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create gRPC connection to %s: %w", address, err)
	}
	backend.connections[address] = connection
	return connection, nil
}

func convertNode(node *metapb.NodeInfo) application.Node {
	if node == nil {
		return application.Node{}
	}
	serviceType := strings.TrimPrefix(node.GetServiceType().String(), "SERVICE_")
	role := strings.TrimPrefix(node.GetRole().String(), "ROLE_")
	return application.Node{
		ID: node.GetNodeId(), Address: node.GetGrpcAddr(), ShardID: node.GetShardId(),
		ServiceType: serviceType, Role: role, Alive: node.GetAlive(),
		DocCount: node.GetItemCount(), LastSeq: node.GetLastSeq(),
	}
}

func convertDocument(document *kvpb.Document) (api.Document, error) {
	if document == nil {
		return api.Document{}, errors.New("KV returned an empty document")
	}
	metadata := make(map[string]any)
	if document.GetMetadataJson() != "" {
		if err := json.Unmarshal([]byte(document.GetMetadataJson()), &metadata); err != nil {
			return api.Document{}, fmt.Errorf("decode metadata for document %s: %w", document.GetDocId(), err)
		}
	}
	return api.Document{
		DocID: document.GetDocId(), Text: document.GetText(), Metadata: metadata, Seq: document.GetSeq(),
	}, nil
}

func kvReplicationMode(mode string) kvpb.ReplicationMode {
	if strings.EqualFold(mode, "ASYNC") {
		return kvpb.ReplicationMode_REPL_ASYNC
	}
	return kvpb.ReplicationMode_REPL_SYNC
}

func vectorReplicationMode(mode string) vectorpb.ReplicationMode {
	if strings.EqualFold(mode, "ASYNC") {
		return vectorpb.ReplicationMode_REPL_ASYNC
	}
	return vectorpb.ReplicationMode_REPL_SYNC
}

func kvReadMode(mode string) kvpb.ReadMode {
	if strings.EqualFold(mode, "EVENTUAL") {
		return kvpb.ReadMode_READ_EVENTUAL
	}
	return kvpb.ReadMode_READ_STRONG
}

func vectorIndexType(indexType string) vectorpb.IndexType {
	if strings.EqualFold(indexType, "FLAT") {
		return vectorpb.IndexType_INDEX_FLAT
	}
	return vectorpb.IndexType_INDEX_HNSW
}

func businessError(message, fallback string) error {
	if message == "" {
		return errors.New(fallback)
	}
	return errors.New(message)
}

func isOlderTopology(candidate, current application.Topology) bool {
	if candidate.Version != current.Version {
		return candidate.Version < current.Version
	}
	candidateTerm, currentTerm := highestTerm(candidate.RaftNodes), highestTerm(current.RaftNodes)
	return candidateTerm < currentTerm
}

func highestTerm(nodes []api.RaftNodeStatus) uint64 {
	var highest uint64
	for _, node := range nodes {
		if node.Term > highest {
			highest = node.Term
		}
	}
	return highest
}

func metaNodeID(address string, index int) string {
	host := address
	if strings.Contains(address, ":") {
		if parsedHost, _, err := net.SplitHostPort(address); err == nil && parsedHost != "" {
			host = parsedHost
		}
	}
	if host == "" {
		return fmt.Sprintf("meta-%d", index+1)
	}
	return host
}

func cloneTopology(topology application.Topology) application.Topology {
	copyOfTopology := application.Topology{
		Version:   topology.Version,
		RaftNodes: append([]api.RaftNodeStatus(nil), topology.RaftNodes...),
		Shards:    make([]application.Shard, len(topology.Shards)),
	}
	for index, shard := range topology.Shards {
		copyOfTopology.Shards[index] = application.Shard{
			ID:          shard.ID,
			KVNodes:     append([]application.Node(nil), shard.KVNodes...),
			VectorNodes: append([]application.Node(nil), shard.VectorNodes...),
		}
	}
	return copyOfTopology
}
