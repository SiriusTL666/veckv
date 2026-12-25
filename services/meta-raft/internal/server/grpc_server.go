package server

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"veckv/gen/go/metapb"
	"veckv/services/meta-raft/internal/raft"
	"veckv/services/meta-raft/internal/statemachine"
)

// MetaServer implements metapb.MetaServiceServer backed by the self-implemented Raft node.
type MetaServer struct {
	metapb.UnimplementedMetaServiceServer

	node         *raft.Node
	sm           *statemachine.MetaStateMachine
	leaseMonitor *LeaseMonitor

	fwdMu    sync.Mutex
	fwdConns map[string]*grpc.ClientConn
}

func NewMetaServer(node *raft.Node, sm *statemachine.MetaStateMachine, lm *LeaseMonitor) *MetaServer {
	return &MetaServer{
		node:         node,
		sm:           sm,
		leaseMonitor: lm,
		fwdConns:     make(map[string]*grpc.ClientConn),
	}
}

func (s *MetaServer) Close() {
	s.fwdMu.Lock()
	defer s.fwdMu.Unlock()
	for _, c := range s.fwdConns {
		_ = c.Close()
	}
	s.fwdConns = make(map[string]*grpc.ClientConn)
}

func (s *MetaServer) getLeaderClient(addr string) (metapb.MetaServiceClient, error) {
	s.fwdMu.Lock()
	defer s.fwdMu.Unlock()
	if c, ok := s.fwdConns[addr]; ok {
		return metapb.NewMetaServiceClient(c), nil
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	s.fwdConns[addr] = c
	return metapb.NewMetaServiceClient(c), nil
}

func (s *MetaServer) RegisterNode(ctx context.Context, req *metapb.RegisterNodeRequest) (*metapb.RegisterNodeResponse, error) {
	if req.Node == nil || req.Node.NodeId == "" {
		return &metapb.RegisterNodeResponse{Ok: false, Error: "node_id is required"}, nil
	}

	isLeader, term, leaderID, leaderAddr := s.node.IsLeader()
	if !isLeader {
		// Transparently forward to known Leader so shard nodes work against any meta address
		if leaderAddr != "" {
			if client, err := s.getLeaderClient(leaderAddr); err == nil {
				fwdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				if resp, err := client.RegisterNode(fwdCtx, req); err == nil {
					return resp, nil
				}
			}
		}
		return &metapb.RegisterNodeResponse{
			Ok:         false,
			LeaderId:   leaderID,
			LeaderAddr: leaderAddr,
			Term:       term,
			Error:      "not leader",
		}, nil
	}

	ttl := req.TtlSec
	if ttl <= 0 {
		ttl = 5
	}
	nowMs := time.Now().UnixMilli()
	leaseID := fmt.Sprintf("lease-%s-%d", req.Node.NodeId, nowMs)

	cmd := statemachine.Command{
		Type:        statemachine.CmdRegisterNode,
		LeaseID:     leaseID,
		TTLSec:      ttl,
		TimestampMs: nowMs,
		Node: &statemachine.NodeRecord{
			NodeID:      req.Node.NodeId,
			ServiceType: int32(req.Node.ServiceType),
			ShardID:     req.Node.ShardId,
			Role:        int32(req.Node.Role),
			GRPCAddr:    req.Node.GrpcAddr,
			HTTPAddr:    req.Node.HttpAddr,
			LastSeq:     req.Node.LastSeq,
			ItemCount:   req.Node.ItemCount,
		},
	}
	raw, _ := json.Marshal(cmd)
	resBytes, err := s.node.Propose(ctx, raw)
	if err != nil {
		st := s.node.Status()
		return &metapb.RegisterNodeResponse{
			Ok:         false,
			LeaderId:   st.LeaderID,
			LeaderAddr: st.LeaderAddr,
			Term:       st.Term,
			Error:      err.Error(),
		}, nil
	}

	if s.leaseMonitor != nil {
		s.leaseMonitor.Touch(req.Node.NodeId, time.Duration(ttl)*time.Second)
	}

	var reply statemachine.HeartbeatReplyData
	_ = json.Unmarshal(resBytes, &reply)
	st := s.node.Status()
	return &metapb.RegisterNodeResponse{
		Ok:         true,
		LeaseId:    reply.LeaseID,
		LeaderId:   st.LeaderID,
		LeaderAddr: st.LeaderAddr,
		Term:       st.Term,
	}, nil
}

func (s *MetaServer) Heartbeat(ctx context.Context, req *metapb.HeartbeatRequest) (*metapb.HeartbeatResponse, error) {
	if req.NodeId == "" {
		return &metapb.HeartbeatResponse{Ok: false, Error: "node_id is required"}, nil
	}

	isLeader, term, leaderID, leaderAddr := s.node.IsLeader()
	if !isLeader {
		if leaderAddr != "" {
			if client, err := s.getLeaderClient(leaderAddr); err == nil {
				fwdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				if resp, err := client.Heartbeat(fwdCtx, req); err == nil {
					return resp, nil
				}
			}
		}
		return &metapb.HeartbeatResponse{
			Ok:         false,
			LeaderId:   leaderID,
			LeaderAddr: leaderAddr,
			Term:       term,
			Error:      "not leader",
		}, nil
	}

	cmd := statemachine.Command{
		Type:        statemachine.CmdHeartbeat,
		NodeID:      req.NodeId,
		LeaseID:     req.LeaseId,
		LastSeq:     req.LastSeq,
		ItemCount:   req.ItemCount,
		TimestampMs: time.Now().UnixMilli(),
	}
	raw, _ := json.Marshal(cmd)
	resBytes, err := s.node.Propose(ctx, raw)
	if err != nil {
		st := s.node.Status()
		return &metapb.HeartbeatResponse{
			Ok:         false,
			LeaderId:   st.LeaderID,
			LeaderAddr: st.LeaderAddr,
			Term:       st.Term,
			Error:      err.Error(),
		}, nil
	}

	if s.leaseMonitor != nil {
		s.leaseMonitor.Touch(req.NodeId, 0)
	}

	var reply statemachine.HeartbeatReplyData
	_ = json.Unmarshal(resBytes, &reply)
	st := s.node.Status()
	return &metapb.HeartbeatResponse{
		Ok:           true,
		LeaderId:     st.LeaderID,
		LeaderAddr:   st.LeaderAddr,
		Term:         st.Term,
		AssignedRole: metapb.NodeRole(reply.AssignedRole),
		PeerAddr:     reply.PeerAddr,
	}, nil
}

func (s *MetaServer) GetClusterTopology(_ context.Context, _ *metapb.GetTopologyRequest) (*metapb.GetTopologyResponse, error) {
	st := s.node.Status()
	ver, shards, allNodes := s.sm.Topology()
	return &metapb.GetTopologyResponse{
		Version:  ver,
		LeaderId: st.LeaderID,
		Term:     st.Term,
		Shards:   shards,
		AllNodes: allNodes,
	}, nil
}

func (s *MetaServer) MetaPut(ctx context.Context, req *metapb.MetaPutRequest) (*metapb.MetaPutResponse, error) {
	if req.Key == "" {
		return &metapb.MetaPutResponse{Ok: false, Error: "key is required"}, nil
	}

	isLeader, term, leaderID, leaderAddr := s.node.IsLeader()
	if !isLeader {
		if leaderAddr != "" {
			if client, err := s.getLeaderClient(leaderAddr); err == nil {
				fwdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				if resp, err := client.MetaPut(fwdCtx, req); err == nil {
					return resp, nil
				}
			}
		}
		return &metapb.MetaPutResponse{
			Ok:         false,
			LeaderId:   leaderID,
			LeaderAddr: leaderAddr,
			Term:       term,
			Error:      "not leader",
		}, nil
	}

	cmd := statemachine.Command{
		Type:  statemachine.CmdMetaPut,
		Key:   req.Key,
		Value: req.Value,
	}
	raw, _ := json.Marshal(cmd)
	if _, err := s.node.Propose(ctx, raw); err != nil {
		st := s.node.Status()
		return &metapb.MetaPutResponse{
			Ok:         false,
			LeaderId:   st.LeaderID,
			LeaderAddr: st.LeaderAddr,
			Term:       st.Term,
			Error:      err.Error(),
		}, nil
	}

	st := s.node.Status()
	return &metapb.MetaPutResponse{
		Ok:         true,
		LeaderId:   st.LeaderID,
		LeaderAddr: st.LeaderAddr,
		Term:       st.Term,
	}, nil
}

func (s *MetaServer) MetaGet(ctx context.Context, req *metapb.MetaGetRequest) (*metapb.MetaGetResponse, error) {
	// Linearizable read via Raft ReadIndex (§8):
	//  - If Follower, forward transparently to the current Leader.
	//  - If Leader, confirm majority quorum via ReadIndex before reading state machine
	//    so an isolated minority old Leader NEVER returns stale data.
	isLeader, _, _, leaderAddr := s.node.IsLeader()
	if !isLeader {
		if leaderAddr != "" {
			if client, err := s.getLeaderClient(leaderAddr); err == nil {
				fwdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				return client.MetaGet(fwdCtx, req)
			}
		}
		return nil, status.Errorf(codes.Unavailable, "no reachable raft leader for linearizable MetaGet")
	}

	readCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	if _, err := s.node.ReadIndex(readCtx); err != nil {
		return nil, status.Errorf(codes.Unavailable, "linearizable read rejected: %v", err)
	}

	st := s.node.Status()
	val, found := s.sm.GetKV(req.Key)
	return &metapb.MetaGetResponse{
		Found:    found,
		Value:    val,
		LeaderId: st.LeaderID,
		Term:     st.Term,
	}, nil
}

func (s *MetaServer) MetaDelete(ctx context.Context, req *metapb.MetaDeleteRequest) (*metapb.MetaDeleteResponse, error) {
	if req.Key == "" {
		return &metapb.MetaDeleteResponse{Ok: false, Error: "key is required"}, nil
	}

	isLeader, term, leaderID, leaderAddr := s.node.IsLeader()
	if !isLeader {
		if leaderAddr != "" {
			if client, err := s.getLeaderClient(leaderAddr); err == nil {
				fwdCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				if resp, err := client.MetaDelete(fwdCtx, req); err == nil {
					return resp, nil
				}
			}
		}
		return &metapb.MetaDeleteResponse{
			Ok:         false,
			LeaderId:   leaderID,
			LeaderAddr: leaderAddr,
			Term:       term,
			Error:      "not leader",
		}, nil
	}

	cmd := statemachine.Command{
		Type: statemachine.CmdMetaDelete,
		Key:  req.Key,
	}
	raw, _ := json.Marshal(cmd)
	if _, err := s.node.Propose(ctx, raw); err != nil {
		st := s.node.Status()
		return &metapb.MetaDeleteResponse{
			Ok:         false,
			LeaderId:   st.LeaderID,
			LeaderAddr: st.LeaderAddr,
			Term:       st.Term,
			Error:      err.Error(),
		}, nil
	}

	st := s.node.Status()
	return &metapb.MetaDeleteResponse{
		Ok:         true,
		LeaderId:   st.LeaderID,
		LeaderAddr: st.LeaderAddr,
		Term:       st.Term,
	}, nil
}

func (s *MetaServer) GetRaftStatus(_ context.Context, _ *metapb.GetRaftStatusRequest) (*metapb.RaftStatusResponse, error) {
	st := s.node.Status()
	return &metapb.RaftStatusResponse{
		NodeId:      st.NodeID,
		Role:        st.Role,
		Term:        st.Term,
		LeaderId:    st.LeaderID,
		LeaderAddr:  st.LeaderAddr,
		CommitIndex: st.CommitIndex,
		LastApplied: st.LastApplied,
		LogLength:   st.LogLength,
		PeersAlive:  st.PeersAlive,
	}, nil
}
