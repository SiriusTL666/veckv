package application

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"veckv/services/gateway/internal/api"
	"veckv/services/gateway/internal/idgen"
	"veckv/services/gateway/internal/metrics"
	"veckv/services/gateway/internal/routing"
)

type Service struct {
	backend      Backend
	idGenerator  *idgen.Snowflake
	ring         *routing.HashRing
	metrics      metrics.Window
	readSequence atomic.Uint64
	configMu     sync.RWMutex
	config       api.ClusterConfig
}

var _ Gateway = (*Service)(nil)

const batchWriteWorkers = 16

func NewService(backend Backend, idGenerator *idgen.Snowflake, ring *routing.HashRing) (*Service, error) {
	if backend == nil || idGenerator == nil || ring == nil {
		return nil, errors.New("backend, ID generator, and hash ring are required")
	}
	return &Service{
		backend:     backend,
		idGenerator: idGenerator,
		ring:        ring,
		config: api.ClusterConfig{
			ReplicationMode: "SYNC",
			IndexType:       "HNSW",
		},
	}, nil
}

func (service *Service) SetDefaults(replicationMode, indexType string) error {
	mode, validMode := normalizeMode(replicationMode)
	indexType = strings.ToUpper(indexType)
	if !validMode || (indexType != "HNSW" && indexType != "FLAT") {
		return errors.New("invalid default replication mode or index type")
	}
	service.configMu.Lock()
	service.config = api.ClusterConfig{ReplicationMode: mode, IndexType: indexType}
	service.configMu.Unlock()
	return nil
}

func (service *Service) WriteDocument(ctx context.Context, request api.WriteDocumentRequest) (api.WriteDocumentResponse, error) {
	startedAt := time.Now()
	response, err := service.writeDocument(ctx, request)
	service.metrics.Record(time.Since(startedAt), err != nil)
	return response, err
}

func (service *Service) writeDocument(ctx context.Context, request api.WriteDocumentRequest) (api.WriteDocumentResponse, error) {
	startedAt := time.Now()
	if request.ReplicationMode == "" {
		request.ReplicationMode = service.replicationMode()
	}
	if strings.TrimSpace(request.Text) == "" {
		return api.WriteDocumentResponse{}, errors.New("text is required")
	}
	if request.DocID == "" {
		id, err := service.idGenerator.Next()
		if err != nil {
			return api.WriteDocumentResponse{}, fmt.Errorf("generate document ID: %w", err)
		}
		request.DocID = strconv.FormatUint(id, 10)
	}
	if request.Metadata == nil {
		request.Metadata = map[string]any{}
	}

	shard, err := service.shardFor(ctx, request.DocID)
	if err != nil {
		return api.WriteDocumentResponse{}, err
	}
	kvNode, err := primaryNode(shard.KVNodes)
	if err != nil {
		return api.WriteDocumentResponse{}, fmt.Errorf("select KV primary for %s: %w", shard.ID, err)
	}
	vectorNode, err := primaryNode(shard.VectorNodes)
	if err != nil {
		return api.WriteDocumentResponse{}, fmt.Errorf("select Vector primary for %s: %w", shard.ID, err)
	}

	embeddings, _, err := service.backend.Embed(ctx, []string{request.Text})
	if err != nil {
		return api.WriteDocumentResponse{}, fmt.Errorf("embed document: %w", err)
	}
	if len(embeddings) != 1 {
		return api.WriteDocumentResponse{}, fmt.Errorf("embedder returned %d vectors for one document", len(embeddings))
	}

	results := make(chan mutationResult, 2)
	go func() {
		mutation, err := service.backend.PutKV(ctx, kvNode, request.DocumentInput, request.ReplicationMode)
		results <- mutationResult{kind: "kv", node: kvNode, mutation: mutation, err: err}
	}()
	go func() {
		mutation, err := service.backend.UpsertVector(ctx, vectorNode, request.DocID, embeddings[0], request.ReplicationMode)
		results <- mutationResult{kind: "vector", node: vectorNode, mutation: mutation, err: err}
	}()

	var kvResult, vectorResult mutationResult
	for range 2 {
		result := <-results
		if result.kind == "kv" {
			kvResult = result
		} else {
			vectorResult = result
		}
	}
	kvOK := mutationSucceeded(kvResult)
	vectorOK := mutationSucceeded(vectorResult)
	if !kvOK || !vectorOK {
		return api.WriteDocumentResponse{}, service.compensateWrite(ctx, request, kvResult, vectorResult, kvOK, vectorOK)
	}

	return api.WriteDocumentResponse{
		OK:         true,
		DocID:      request.DocID,
		ShardID:    shard.ID,
		KVNode:     kvResult.mutation.NodeID,
		VectorNode: vectorResult.mutation.NodeID,
		Replicated: kvResult.mutation.Replicated && vectorResult.mutation.Replicated,
		LatencyMS:  float64(time.Since(startedAt).Microseconds()) / 1000,
	}, nil
}

type mutationResult struct {
	kind     string
	node     Node
	mutation Mutation
	err      error
}

func (service *Service) compensateWrite(ctx context.Context, request api.WriteDocumentRequest, kvResult, vectorResult mutationResult, kvOK, vectorOK bool) error {
	var operationErrors []error
	if !kvOK {
		operationErrors = append(operationErrors, mutationError("KV put", kvResult))
	}
	if !vectorOK {
		operationErrors = append(operationErrors, mutationError("Vector upsert", vectorResult))
	}
	if kvOK {
		mutation, err := service.backend.DeleteKV(ctx, kvResult.node, request.DocID, request.ReplicationMode)
		if err != nil {
			operationErrors = append(operationErrors, fmt.Errorf("compensating KV delete failed: %w", err))
		} else if !mutation.OK {
			operationErrors = append(operationErrors, mutationError("compensating KV delete", mutationResult{mutation: mutation}))
		}
	}
	if vectorOK {
		mutation, err := service.backend.DeleteVector(ctx, vectorResult.node, request.DocID, request.ReplicationMode)
		if err != nil {
			operationErrors = append(operationErrors, fmt.Errorf("compensating Vector delete failed: %w", err))
		} else if !mutation.OK {
			operationErrors = append(operationErrors, mutationError("compensating Vector delete", mutationResult{mutation: mutation}))
		}
	}
	return errors.Join(operationErrors...)
}

func mutationSucceeded(result mutationResult) bool {
	return result.err == nil && result.mutation.OK
}

func mutationError(operation string, result mutationResult) error {
	if result.err != nil {
		return fmt.Errorf("%s failed: %w", operation, result.err)
	}
	if result.mutation.Error != "" {
		return fmt.Errorf("%s failed: %s", operation, result.mutation.Error)
	}
	return fmt.Errorf("%s failed", operation)
}

func (service *Service) WriteBatch(ctx context.Context, request api.BatchWriteRequest) (api.BatchWriteResponse, error) {
	startedAt := time.Now()
	if request.ReplicationMode == "" {
		request.ReplicationMode = service.replicationMode()
	}
	response := api.BatchWriteResponse{
		Total:   len(request.Docs),
		Results: make([]api.BatchWriteResult, len(request.Docs)),
	}
	if len(request.Docs) == 0 {
		service.metrics.Record(time.Since(startedAt), false)
		response.OK = true
		return response, nil
	}
	type batchJob struct {
		index    int
		document api.DocumentInput
	}
	jobs := make(chan batchJob)
	workerCount := min(batchWriteWorkers, len(request.Docs))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for job := range jobs {
				writeResponse, err := service.writeDocument(ctx, api.WriteDocumentRequest{
					DocumentInput:   job.document,
					ReplicationMode: request.ReplicationMode,
				})
				result := api.BatchWriteResult{DocID: job.document.DocID}
				if err != nil {
					result.Error = err.Error()
				} else {
					result.OK = true
					result.DocID = writeResponse.DocID
				}
				response.Results[job.index] = result
			}
		}()
	}
	for index, document := range request.Docs {
		jobs <- batchJob{index: index, document: document}
	}
	close(jobs)
	workers.Wait()
	for _, result := range response.Results {
		if result.OK {
			response.Succeeded++
		} else {
			response.Failed++
		}
	}
	response.OK = response.Failed == 0
	service.metrics.Record(time.Since(startedAt), !response.OK)
	return response, nil
}

func (service *Service) GetDocument(ctx context.Context, docID, readMode string) (api.GetDocumentResponse, error) {
	startedAt := time.Now()
	response, err := service.getDocument(ctx, docID, readMode)
	service.metrics.Record(time.Since(startedAt), err != nil)
	return response, err
}

func (service *Service) getDocument(ctx context.Context, docID, readMode string) (api.GetDocumentResponse, error) {
	startedAt := time.Now()
	shard, err := service.shardFor(ctx, docID)
	if err != nil {
		return api.GetDocumentResponse{}, err
	}
	nodes, err := service.readNodes(shard.KVNodes, readMode)
	if err != nil {
		return api.GetDocumentResponse{}, err
	}
	var lastError error
	for _, node := range nodes {
		result, err := service.backend.GetKV(ctx, node, docID, readMode)
		if err != nil {
			lastError = err
			continue
		}
		response := api.GetDocumentResponse{
			Found:     result.Found,
			ShardID:   shard.ID,
			ServedBy:  result.NodeID,
			LatencyMS: float64(time.Since(startedAt).Microseconds()) / 1000,
		}
		if result.Found {
			document := result.Doc
			response.Doc = &document
		}
		if response.ServedBy == "" {
			response.ServedBy = node.ID
		}
		return response, nil
	}
	return api.GetDocumentResponse{}, fmt.Errorf("read document from all healthy KV nodes: %w", lastError)
}

func (service *Service) DeleteDocument(ctx context.Context, docID string) (api.DeleteDocumentResponse, error) {
	startedAt := time.Now()
	shard, err := service.shardFor(ctx, docID)
	if err != nil {
		service.metrics.Record(time.Since(startedAt), true)
		return api.DeleteDocumentResponse{}, err
	}
	kvNode, err := primaryNode(shard.KVNodes)
	if err != nil {
		service.metrics.Record(time.Since(startedAt), true)
		return api.DeleteDocumentResponse{}, err
	}
	vectorNode, err := primaryNode(shard.VectorNodes)
	if err != nil {
		service.metrics.Record(time.Since(startedAt), true)
		return api.DeleteDocumentResponse{}, err
	}

	results := make(chan mutationResult, 2)
	go func() {
		mutation, err := service.backend.DeleteKV(ctx, kvNode, docID, service.replicationMode())
		results <- mutationResult{kind: "kv", node: kvNode, mutation: mutation, err: err}
	}()
	go func() {
		mutation, err := service.backend.DeleteVector(ctx, vectorNode, docID, service.replicationMode())
		results <- mutationResult{kind: "vector", node: vectorNode, mutation: mutation, err: err}
	}()
	var kvResult, vectorResult mutationResult
	for range 2 {
		result := <-results
		if result.kind == "kv" {
			kvResult = result
		} else {
			vectorResult = result
		}
	}
	if !mutationSucceeded(kvResult) || !mutationSucceeded(vectorResult) {
		service.metrics.Record(time.Since(startedAt), true)
		var failures []error
		if !mutationSucceeded(kvResult) {
			failures = append(failures, mutationError("KV delete", kvResult))
		}
		if !mutationSucceeded(vectorResult) {
			failures = append(failures, mutationError("Vector delete", vectorResult))
		}
		return api.DeleteDocumentResponse{}, errors.Join(failures...)
	}
	service.metrics.Record(time.Since(startedAt), false)
	return api.DeleteDocumentResponse{
		OK:         true,
		DocID:      docID,
		ShardID:    shard.ID,
		KVNode:     kvResult.mutation.NodeID,
		VectorNode: vectorResult.mutation.NodeID,
		Replicated: kvResult.mutation.Replicated && vectorResult.mutation.Replicated,
		LatencyMS:  float64(time.Since(startedAt).Microseconds()) / 1000,
	}, nil
}

func (service *Service) Search(ctx context.Context, request api.SearchRequest) (api.SearchResponse, error) {
	startedAt := time.Now()
	response, err := service.search(ctx, request)
	service.metrics.Record(time.Since(startedAt), err != nil)
	return response, err
}

func (service *Service) search(ctx context.Context, request api.SearchRequest) (api.SearchResponse, error) {
	startedAt := time.Now()
	if request.IndexType == "" {
		request.IndexType = service.currentConfig().IndexType
	}
	topology, err := service.backend.GetTopology(ctx)
	if err != nil {
		return api.SearchResponse{}, fmt.Errorf("get cluster topology: %w", err)
	}
	embeddings, embedLatency, err := service.backend.Embed(ctx, []string{request.Query})
	if err != nil {
		return api.SearchResponse{}, fmt.Errorf("embed search query: %w", err)
	}
	if len(embeddings) != 1 {
		return api.SearchResponse{}, fmt.Errorf("embedder returned %d vectors for one query", len(embeddings))
	}

	filtered := len(request.Filter) > 0
	candidates := make(map[string][]string, len(topology.Shards))
	if filtered {
		type filterResult struct {
			shardID string
			ids     []string
			err     error
		}
		filterResults := make(chan filterResult, len(topology.Shards))
		for _, shard := range topology.Shards {
			shard := shard
			go func() {
				nodes, err := orderedNodes(shard.KVNodes)
				if err != nil {
					filterResults <- filterResult{shardID: shard.ID, err: err}
					return
				}
				var ids []string
				var lastError error
				for _, node := range nodes {
					ids, err = service.backend.FilterKV(ctx, node, request.Filter)
					if err == nil {
						filterResults <- filterResult{shardID: shard.ID, ids: ids}
						return
					}
					lastError = err
				}
				filterResults <- filterResult{shardID: shard.ID, err: lastError}
			}()
		}
		for range len(topology.Shards) {
			result := <-filterResults
			if result.err != nil {
				return api.SearchResponse{}, fmt.Errorf("filter shard %s: %w", result.shardID, result.err)
			}
			candidates[result.shardID] = result.ids
		}
	}

	type shardSearch struct {
		trace api.ShardTrace
		hits  []api.SearchHit
		err   error
	}
	results := make(chan shardSearch, len(topology.Shards))
	for _, shard := range topology.Shards {
		shard := shard
		go func() {
			if filtered && len(candidates[shard.ID]) == 0 {
				results <- shardSearch{trace: api.ShardTrace{ShardID: shard.ID}}
				return
			}
			nodes, err := orderedNodes(shard.VectorNodes)
			if err != nil {
				results <- shardSearch{trace: api.ShardTrace{ShardID: shard.ID}, err: err}
				return
			}
			var lastError error
			for index, node := range nodes {
				result, err := service.backend.SearchVector(ctx, node, embeddings[0], request.TopK, candidates[shard.ID], request.IndexType)
				if err != nil {
					lastError = err
					continue
				}
				if result.NodeID == "" {
					result.NodeID = node.ID
				}
				for hitIndex := range result.Hits {
					result.Hits[hitIndex].ShardID = shard.ID
				}
				results <- shardSearch{
					trace: api.ShardTrace{
						ShardID:    shard.ID,
						VectorNode: result.NodeID,
						LatencyMS:  result.LatencyMS,
						Failover:   index > 0,
					},
					hits: result.Hits,
				}
				return
			}
			results <- shardSearch{trace: api.ShardTrace{ShardID: shard.ID}, err: fmt.Errorf("search shard %s: %w", shard.ID, lastError)}
		}()
	}

	searchResults := make([]shardSearch, 0, len(topology.Shards))
	for range len(topology.Shards) {
		result := <-results
		if result.err != nil {
			return api.SearchResponse{}, result.err
		}
		searchResults = append(searchResults, result)
	}

	bestHits := make(map[string]api.SearchHit)
	traces := make([]api.ShardTrace, 0, len(searchResults))
	for _, result := range searchResults {
		traces = append(traces, result.trace)
		for _, hit := range result.hits {
			previous, exists := bestHits[hit.DocID]
			if !exists || hit.Score > previous.Score {
				bestHits[hit.DocID] = hit
			}
		}
	}
	sort.Slice(traces, func(left, right int) bool { return traces[left].ShardID < traces[right].ShardID })
	hits := make([]api.SearchHit, 0, len(bestHits))
	for _, hit := range bestHits {
		hits = append(hits, hit)
	}
	sort.Slice(hits, func(left, right int) bool {
		if hits[left].Score == hits[right].Score {
			return hits[left].DocID < hits[right].DocID
		}
		return hits[left].Score > hits[right].Score
	})
	if len(hits) > request.TopK {
		hits = hits[:request.TopK]
	}
	if err := service.fillSearchDocuments(ctx, topology.Shards, hits); err != nil {
		return api.SearchResponse{}, err
	}

	return api.SearchResponse{
		Query:          request.Query,
		IndexType:      request.IndexType,
		TotalLatencyMS: float64(time.Since(startedAt).Microseconds()) / 1000,
		EmbedLatencyMS: embedLatency,
		ShardTraces:    traces,
		Hits:           hits,
	}, nil
}

func (service *Service) fillSearchDocuments(ctx context.Context, shards []Shard, hits []api.SearchHit) error {
	byShard := make(map[string][]int)
	for index, hit := range hits {
		byShard[hit.ShardID] = append(byShard[hit.ShardID], index)
	}
	for _, shard := range shards {
		indices := byShard[shard.ID]
		if len(indices) == 0 {
			continue
		}
		nodes, err := orderedNodes(shard.KVNodes)
		if err != nil {
			return err
		}
		docIDs := make([]string, 0, len(indices))
		for _, index := range indices {
			docIDs = append(docIDs, hits[index].DocID)
		}
		var documents []api.Document
		var lastError error
		readSucceeded := false
		for _, node := range nodes {
			documents, err = service.backend.BatchGetKV(ctx, node, docIDs)
			if err == nil {
				readSucceeded = true
				break
			}
			lastError = err
		}
		if !readSucceeded {
			return fmt.Errorf("fetch documents for shard %s: %w", shard.ID, lastError)
		}
		documentByID := make(map[string]api.Document, len(documents))
		for _, document := range documents {
			documentByID[document.DocID] = document
		}
		for _, index := range indices {
			document, found := documentByID[hits[index].DocID]
			if !found {
				continue
			}
			hits[index].Text = document.Text
			hits[index].Metadata = document.Metadata
		}
	}
	return nil
}

func (service *Service) ClusterStatus(ctx context.Context) (api.ClusterStatusResponse, error) {
	startedAt := time.Now()
	topology, err := service.backend.GetTopology(ctx)
	service.metrics.Record(time.Since(startedAt), err != nil)
	if err != nil {
		return api.ClusterStatusResponse{}, fmt.Errorf("get cluster topology: %w", err)
	}
	type statsResult struct {
		node        Node
		serviceType string
		kv          KVStats
		vector      VectorStats
		err         error
	}
	dataNodeCount := 0
	for _, shard := range topology.Shards {
		for _, node := range shard.KVNodes {
			if node.Alive {
				dataNodeCount++
			}
		}
		for _, node := range shard.VectorNodes {
			if node.Alive {
				dataNodeCount++
			}
		}
	}
	statsResults := make(chan statsResult, dataNodeCount)
	for _, shard := range topology.Shards {
		for _, node := range shard.KVNodes {
			if !node.Alive {
				continue
			}
			node := node
			go func() {
				stats, err := service.backend.GetKVStats(ctx, node)
				statsResults <- statsResult{node: node, serviceType: "KV", kv: stats, err: err}
			}()
		}
		for _, node := range shard.VectorNodes {
			if !node.Alive {
				continue
			}
			node := node
			go func() {
				stats, err := service.backend.GetVectorStats(ctx, node)
				statsResults <- statsResult{node: node, serviceType: "VECTOR", vector: stats, err: err}
			}()
		}
	}
	observedStats := make(map[string]statsResult, dataNodeCount)
	for range dataNodeCount {
		result := <-statsResults
		observedStats[result.serviceType+"/"+result.node.ID] = result
	}

	shards := make([]api.ShardStatus, 0, len(topology.Shards))
	for _, shard := range topology.Shards {
		status := api.ShardStatus{
			ShardID:     shard.ID,
			KVNodes:     make([]api.DataNodeStatus, 0, len(shard.KVNodes)),
			VectorNodes: make([]api.DataNodeStatus, 0, len(shard.VectorNodes)),
		}
		for _, node := range shard.KVNodes {
			nodeStatus := api.DataNodeStatus{NodeID: node.ID, Alive: node.Alive, Role: node.Role, DocCount: node.DocCount, LastSeq: node.LastSeq}
			if stats, found := observedStats["KV/"+node.ID]; found {
				if stats.err != nil {
					nodeStatus.Alive = false
					nodeStatus.Error = stats.err.Error()
				} else {
					nodeStatus.Role = stats.kv.Role
					nodeStatus.DocCount = stats.kv.DocCount
					nodeStatus.LastSeq = stats.kv.LastSeq
				}
			}
			status.KVNodes = append(status.KVNodes, nodeStatus)
			if strings.EqualFold(nodeStatus.Role, "PRIMARY") {
				status.DocCount += nodeStatus.DocCount
			}
		}
		for _, node := range shard.VectorNodes {
			nodeStatus := api.DataNodeStatus{NodeID: node.ID, Alive: node.Alive, Role: node.Role, VectorCount: node.VectorCount, LastSeq: node.LastSeq}
			if stats, found := observedStats["VECTOR/"+node.ID]; found {
				if stats.err != nil {
					nodeStatus.Alive = false
					nodeStatus.Error = stats.err.Error()
				} else {
					nodeStatus.Role = stats.vector.Role
					nodeStatus.VectorCount = stats.vector.VectorCount
					nodeStatus.LastSeq = stats.vector.LastSeq
				}
			}
			status.VectorNodes = append(status.VectorNodes, nodeStatus)
			if strings.EqualFold(nodeStatus.Role, "PRIMARY") {
				status.VectorCount += nodeStatus.VectorCount
			}
		}
		shards = append(shards, status)
	}
	qps, average, p99, errorRate := service.metrics.Snapshot()
	return api.ClusterStatusResponse{
		RaftNodes: topology.RaftNodes,
		Shards:    shards,
		Config:    service.currentConfig(),
		Metrics: api.Metrics{
			QPS: qps, AvgLatencyMS: average, P99LatencyMS: p99, ErrorRate: errorRate,
		},
	}, nil
}

func (service *Service) UpdateClusterConfig(ctx context.Context, request api.UpdateClusterConfigRequest) (api.UpdateClusterConfigResponse, error) {
	mode, validMode := normalizeMode(request.ReplicationMode)
	indexType := strings.ToUpper(request.IndexType)
	if !validMode || (indexType != "HNSW" && indexType != "FLAT") {
		return api.UpdateClusterConfigResponse{}, errors.New("invalid replication mode or index type")
	}
	topology, err := service.backend.GetTopology(ctx)
	if err != nil {
		return api.UpdateClusterConfigResponse{}, fmt.Errorf("get cluster topology: %w", err)
	}
	if len(topology.Shards) == 0 {
		return api.UpdateClusterConfigResponse{}, errors.New("cluster topology has no shards")
	}
	type configResult struct {
		node Node
		err  error
	}
	nodes := make([]Node, 0)
	deadNodes := make([]string, 0)
	for _, shard := range topology.Shards {
		for _, node := range shard.KVNodes {
			if node.Alive {
				nodes = append(nodes, node)
			} else {
				deadNodes = append(deadNodes, node.ID+": node is unavailable")
			}
		}
		for _, node := range shard.VectorNodes {
			if node.Alive {
				nodes = append(nodes, node)
			} else {
				deadNodes = append(deadNodes, node.ID+": node is unavailable")
			}
		}
	}
	results := make(chan configResult, len(nodes))
	for _, node := range nodes {
		node := node
		go func() {
			if node.ServiceType == "KV" {
				results <- configResult{node: node, err: service.backend.SetKVConfig(ctx, node, mode)}
				return
			}
			if node.ServiceType != "VECTOR" {
				results <- configResult{node: node, err: fmt.Errorf("unsupported node service type %q", node.ServiceType)}
				return
			}
			results <- configResult{node: node, err: service.backend.SetVectorConfig(ctx, node, mode, indexType)}
		}()
	}
	failures := deadNodes
	successfulNodes := make([]Node, 0, len(nodes))
	for range len(nodes) {
		result := <-results
		if result.err != nil {
			failures = append(failures, result.node.ID+": "+result.err.Error())
		} else {
			successfulNodes = append(successfulNodes, result.node)
		}
	}
	if len(failures) > 0 {
		previousConfig := service.currentConfig()
		rollbackResults := make(chan configResult, len(successfulNodes))
		for _, node := range successfulNodes {
			node := node
			go func() {
				if node.ServiceType == "KV" {
					rollbackResults <- configResult{node: node, err: service.backend.SetKVConfig(ctx, node, previousConfig.ReplicationMode)}
					return
				}
				rollbackResults <- configResult{node: node, err: service.backend.SetVectorConfig(ctx, node, previousConfig.ReplicationMode, previousConfig.IndexType)}
			}()
		}
		for range len(successfulNodes) {
			result := <-rollbackResults
			if result.err != nil {
				failures = append(failures, result.node.ID+" rollback failed: "+result.err.Error())
			}
		}
		sort.Strings(failures)
		return api.UpdateClusterConfigResponse{
			OK: false, Config: previousConfig, Failures: failures,
		}, nil
	}
	updatedConfig := api.ClusterConfig{ReplicationMode: mode, IndexType: indexType}
	service.configMu.Lock()
	service.config = updatedConfig
	service.configMu.Unlock()
	return api.UpdateClusterConfigResponse{OK: true, Config: updatedConfig}, nil
}

func (service *Service) shardFor(ctx context.Context, docID string) (Shard, error) {
	topology, err := service.backend.GetTopology(ctx)
	if err != nil {
		return Shard{}, fmt.Errorf("get cluster topology: %w", err)
	}
	shardIDs := make([]string, 0, len(topology.Shards))
	shards := make(map[string]Shard, len(topology.Shards))
	for _, shard := range topology.Shards {
		shardIDs = append(shardIDs, shard.ID)
		shards[shard.ID] = shard
	}
	service.ring.Update(shardIDs)
	shardID, found := service.ring.Get(docID)
	if !found {
		return Shard{}, errors.New("cluster topology has no routable shards")
	}
	shard, found := shards[shardID]
	if !found {
		return Shard{}, fmt.Errorf("shard %s is missing from topology", shardID)
	}
	return shard, nil
}

func primaryNode(nodes []Node) (Node, error) {
	for _, node := range nodes {
		if node.Alive && strings.EqualFold(node.Role, "PRIMARY") {
			return node, nil
		}
	}
	return Node{}, errors.New("no alive primary is present in topology")
}

func orderedNodes(nodes []Node) ([]Node, error) {
	ordered := make([]Node, 0, len(nodes))
	for _, node := range nodes {
		if node.Alive && strings.EqualFold(node.Role, "PRIMARY") {
			ordered = append(ordered, node)
		}
	}
	for _, node := range nodes {
		if node.Alive && strings.EqualFold(node.Role, "REPLICA") {
			ordered = append(ordered, node)
		}
	}
	if len(ordered) == 0 {
		return nil, errors.New("no alive data node is present in topology")
	}
	return ordered, nil
}

func (service *Service) readNodes(nodes []Node, readMode string) ([]Node, error) {
	ordered, err := orderedNodes(nodes)
	if err != nil {
		return nil, err
	}
	if readMode == "STRONG" {
		primary, err := primaryNode(nodes)
		if err != nil {
			return nil, err
		}
		return []Node{primary}, nil
	}
	start := int(service.readSequence.Add(1)-1) % len(ordered)
	rotated := append(append([]Node(nil), ordered[start:]...), ordered[:start]...)
	return rotated, nil
}

func (service *Service) replicationMode() string {
	service.configMu.RLock()
	defer service.configMu.RUnlock()
	return service.config.ReplicationMode
}

func (service *Service) currentConfig() api.ClusterConfig {
	service.configMu.RLock()
	defer service.configMu.RUnlock()
	return service.config
}

func normalizeMode(mode string) (string, bool) {
	mode = strings.ToUpper(mode)
	return mode, mode == "SYNC" || mode == "ASYNC"
}
