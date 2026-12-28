package server

import (
	"context"

	"veckv/gen/go/kvpb"
	"veckv/services/kv-shard/internal/replication"
	"veckv/services/kv-shard/internal/storage"
)

// KVServer implements kvpb.KVServiceServer backed by Store and replication.Manager.
type KVServer struct {
	kvpb.UnimplementedKVServiceServer

	nodeID  string
	shardID string
	store   *storage.Store
	repl    *replication.Manager
}

// NewKVServer constructs a KVService gRPC server handler.
func NewKVServer(nodeID, shardID string, store *storage.Store, repl *replication.Manager) *KVServer {
	return &KVServer{
		nodeID:  nodeID,
		shardID: shardID,
		store:   store,
		repl:    repl,
	}
}

func (s *KVServer) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	if req.GetDocId() == "" {
		return &kvpb.PutResponse{Ok: false, NodeId: s.nodeID, Error: "doc_id is required"}, nil
	}

	seq, replicated, err := s.repl.Write(ctx, req.GetReplicationMode(), func() (*kvpb.KVWalEntry, error) {
		return s.store.Put(req.GetDocId(), req.GetText(), req.GetMetadataJson())
	})
	if err != nil {
		return &kvpb.PutResponse{Ok: false, NodeId: s.nodeID, Error: err.Error()}, nil
	}

	return &kvpb.PutResponse{
		Ok:         true,
		Seq:        seq,
		Replicated: replicated,
		NodeId:     s.nodeID,
	}, nil
}

func (s *KVServer) Get(_ context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	if req.GetDocId() == "" {
		return &kvpb.GetResponse{Found: false, NodeId: s.nodeID, Error: "doc_id is required"}, nil
	}

	doc, found, err := s.store.Get(req.GetDocId())
	if err != nil {
		return &kvpb.GetResponse{Found: false, NodeId: s.nodeID, Error: err.Error()}, nil
	}
	return &kvpb.GetResponse{
		Found:  found,
		Doc:    doc,
		NodeId: s.nodeID,
	}, nil
}

func (s *KVServer) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	if req.GetDocId() == "" {
		return &kvpb.DeleteResponse{Ok: false, NodeId: s.nodeID, Error: "doc_id is required"}, nil
	}

	seq, replicated, err := s.repl.Write(ctx, req.GetReplicationMode(), func() (*kvpb.KVWalEntry, error) {
		return s.store.Delete(req.GetDocId())
	})
	if err != nil {
		return &kvpb.DeleteResponse{Ok: false, NodeId: s.nodeID, Error: err.Error()}, nil
	}

	return &kvpb.DeleteResponse{
		Ok:         true,
		Seq:        seq,
		Replicated: replicated,
		NodeId:     s.nodeID,
	}, nil
}

func (s *KVServer) BatchGet(_ context.Context, req *kvpb.BatchGetRequest) (*kvpb.BatchGetResponse, error) {
	docs, err := s.store.BatchGet(req.GetDocIds())
	if err != nil {
		return nil, err
	}
	return &kvpb.BatchGetResponse{
		Docs:   docs,
		NodeId: s.nodeID,
	}, nil
}

func (s *KVServer) FilterByMetadata(_ context.Context, req *kvpb.FilterRequest) (*kvpb.FilterResponse, error) {
	ids, err := s.store.FilterByMetadata(req.GetConditions())
	if err != nil {
		return nil, err
	}
	return &kvpb.FilterResponse{
		DocIds:  ids,
		NodeId:  s.nodeID,
		ShardId: s.shardID,
	}, nil
}

func (s *KVServer) ReplicateEntries(_ context.Context, req *kvpb.ReplicateEntriesRequest) (*kvpb.ReplicateEntriesResponse, error) {
	seq, err := s.repl.ApplyReplicaEntries(req.GetEntries())
	if err != nil {
		return &kvpb.ReplicateEntriesResponse{
			Ok:         false,
			AppliedSeq: seq,
			Error:      err.Error(),
		}, nil
	}
	return &kvpb.ReplicateEntriesResponse{
		Ok:         true,
		AppliedSeq: seq,
	}, nil
}

func (s *KVServer) SyncFromSeq(_ context.Context, req *kvpb.SyncFromSeqRequest) (*kvpb.SyncFromSeqResponse, error) {
	entries, latest, err := s.store.ReadWalAfter(req.GetFromSeq())
	if err != nil {
		return nil, err
	}
	return &kvpb.SyncFromSeqResponse{
		Entries:   entries,
		LatestSeq: latest,
	}, nil
}

func (s *KVServer) GetStats(_ context.Context, _ *kvpb.KVStatsRequest) (*kvpb.KVStatsResponse, error) {
	docCount, lastSeq := s.store.Stats()
	return &kvpb.KVStatsResponse{
		NodeId:          s.nodeID,
		ShardId:         s.shardID,
		Role:            s.repl.Role(),
		DocCount:        docCount,
		LastSeq:         lastSeq,
		ReplicationMode: s.repl.Mode(),
	}, nil
}

func (s *KVServer) SetConfig(_ context.Context, req *kvpb.SetKVConfigRequest) (*kvpb.SetKVConfigResponse, error) {
	mode := req.GetReplicationMode()
	if err := s.repl.SetConfig(&mode, req.GetNewRole(), req.GetNewPeerAddr()); err != nil {
		return &kvpb.SetKVConfigResponse{Ok: false, Error: err.Error()}, nil
	}
	return &kvpb.SetKVConfigResponse{Ok: true}, nil
}
