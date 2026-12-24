package statemachine

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"veckv/gen/go/metapb"
)

// CommandType identifies deterministic Raft state-machine mutations.
type CommandType string

const (
	CmdMetaPut      CommandType = "META_PUT"
	CmdMetaDelete   CommandType = "META_DELETE"
	CmdRegisterNode CommandType = "REGISTER_NODE"
	CmdHeartbeat    CommandType = "HEARTBEAT"
	CmdExpireNodes  CommandType = "EXPIRE_NODES"
)

// Command is serialized as JSON inside RaftLogEntry.Command so every node replays identically.
type Command struct {
	Type        CommandType `json:"type"`
	Key         string      `json:"key,omitempty"`
	Value       []byte      `json:"value,omitempty"`
	Node        *NodeRecord `json:"node,omitempty"`
	NodeID      string      `json:"node_id,omitempty"`
	LeaseID     string      `json:"lease_id,omitempty"`
	TTLSec      int32       `json:"ttl_sec,omitempty"`
	LastSeq     uint64      `json:"last_seq,omitempty"`
	ItemCount   uint64      `json:"item_count,omitempty"`
	TimestampMs int64       `json:"timestamp_ms,omitempty"`
	ExpiredIDs  []string    `json:"expired_ids,omitempty"`
}

// NodeRecord is the persisted/replicated state of a registered KV or Vector shard node.
type NodeRecord struct {
	NodeID          string `json:"node_id"`
	ServiceType     int32  `json:"service_type"` // metapb.ServiceType
	ShardID         string `json:"shard_id"`
	Role            int32  `json:"role"` // metapb.NodeRole
	GRPCAddr        string `json:"grpc_addr"`
	HTTPAddr        string `json:"http_addr"`
	Alive           bool   `json:"alive"`
	LeaseID         string `json:"lease_id"`
	TTLSec          int32  `json:"ttl_sec"`
	LastSeq         uint64 `json:"last_seq"`
	ItemCount       uint64 `json:"item_count"`
	LastHeartbeatMs int64  `json:"last_heartbeat_ms"`
}

// HeartbeatReplyData is returned via Raft ApplyResult for Heartbeat/RegisterNode.
type HeartbeatReplyData struct {
	LeaseID      string `json:"lease_id"`
	AssignedRole int32  `json:"assigned_role"`
	PeerAddr     string `json:"peer_addr"`
}

// SnapshotPayload captures the entire Meta state machine deterministically.
type SnapshotPayload struct {
	TopologyVersion uint64                 `json:"topology_version"`
	KV              map[string][]byte      `json:"kv"`
	Nodes           map[string]*NodeRecord `json:"nodes"`
}

// MetaStateMachine holds replicated metadata KV + cluster shard topology & lease state.
type MetaStateMachine struct {
	mu              sync.RWMutex
	topologyVersion uint64
	kv              map[string][]byte
	nodes           map[string]*NodeRecord
}

func NewMetaStateMachine() *MetaStateMachine {
	return &MetaStateMachine{
		kv:    make(map[string][]byte),
		nodes: make(map[string]*NodeRecord),
	}
}

// Apply executes a committed Raft command deterministically.
func (sm *MetaStateMachine) Apply(raw []byte) ([]byte, error) {
	var cmd Command
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return nil, fmt.Errorf("decode command: %w", err)
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	switch cmd.Type {
	case CmdMetaPut:
		sm.kv[cmd.Key] = append([]byte(nil), cmd.Value...)
		return nil, nil

	case CmdMetaDelete:
		delete(sm.kv, cmd.Key)
		return nil, nil

	case CmdRegisterNode:
		if cmd.Node == nil || cmd.Node.NodeID == "" {
			return nil, fmt.Errorf("missing node info")
		}
		ttl := cmd.TTLSec
		if ttl <= 0 {
			ttl = 5
		}
		assignedRole := cmd.Node.Role
		// Prevent split-brain dual-primary when an old primary restarts after failover!
		if assignedRole == int32(metapb.NodeRole_ROLE_PRIMARY) &&
			sm.hasOtherAlivePrimaryLocked(cmd.Node.ServiceType, cmd.Node.ShardID, cmd.Node.NodeID) {
			assignedRole = int32(metapb.NodeRole_ROLE_REPLICA)
		}
		// If registering as replica but no alive primary exists in this shard, keep replica unless none exists
		rec := &NodeRecord{
			NodeID:          cmd.Node.NodeID,
			ServiceType:     cmd.Node.ServiceType,
			ShardID:         cmd.Node.ShardID,
			Role:            assignedRole,
			GRPCAddr:        cmd.Node.GRPCAddr,
			HTTPAddr:        cmd.Node.HTTPAddr,
			Alive:           true,
			LeaseID:         cmd.LeaseID,
			TTLSec:          ttl,
			LastSeq:         cmd.Node.LastSeq,
			ItemCount:       cmd.Node.ItemCount,
			LastHeartbeatMs: cmd.TimestampMs,
		}
		sm.nodes[rec.NodeID] = rec
		sm.topologyVersion++

		reply := HeartbeatReplyData{
			LeaseID:      rec.LeaseID,
			AssignedRole: rec.Role,
			PeerAddr:     sm.findPeerAddrLocked(rec),
		}
		return json.Marshal(reply)

	case CmdHeartbeat:
		rec, ok := sm.nodes[cmd.NodeID]
		if !ok {
			return nil, fmt.Errorf("unknown node %q, register first", cmd.NodeID)
		}
		wasDead := !rec.Alive
		rec.Alive = true
		rec.LastSeq = cmd.LastSeq
		rec.ItemCount = cmd.ItemCount
		rec.LastHeartbeatMs = cmd.TimestampMs
		if cmd.LeaseID != "" {
			rec.LeaseID = cmd.LeaseID
		}
		// Guard against dual-primary on recovery
		if rec.Role == int32(metapb.NodeRole_ROLE_PRIMARY) &&
			sm.hasOtherAlivePrimaryLocked(rec.ServiceType, rec.ShardID, rec.NodeID) {
			rec.Role = int32(metapb.NodeRole_ROLE_REPLICA)
			sm.topologyVersion++
		} else if wasDead {
			sm.topologyVersion++
		}

		reply := HeartbeatReplyData{
			LeaseID:      rec.LeaseID,
			AssignedRole: rec.Role,
			PeerAddr:     sm.findPeerAddrLocked(rec),
		}
		return json.Marshal(reply)

	case CmdExpireNodes:
		changed := false
		for _, id := range cmd.ExpiredIDs {
			rec, ok := sm.nodes[id]
			if !ok || !rec.Alive {
				continue
			}
			rec.Alive = false
			changed = true

			// If a PRIMARY died, deterministically demote it and promote the highest-seq alive REPLICA
			if rec.Role == int32(metapb.NodeRole_ROLE_PRIMARY) {
				if candidate := sm.pickPromotionCandidateLocked(rec.ServiceType, rec.ShardID, rec.NodeID); candidate != nil {
					rec.Role = int32(metapb.NodeRole_ROLE_REPLICA)
					candidate.Role = int32(metapb.NodeRole_ROLE_PRIMARY)
				}
			}
		}
		if changed {
			sm.topologyVersion++
		}
		return nil, nil

	default:
		return nil, fmt.Errorf("unknown command type %q", cmd.Type)
	}
}

// GetKV reads a key from the replicated metadata KV map.
func (sm *MetaStateMachine) GetKV(key string) ([]byte, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	v, ok := sm.kv[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), v...), true
}

// Topology builds the deterministic shard routing table and full node list.
func (sm *MetaStateMachine) Topology() (uint64, []*metapb.ShardRoute, []*metapb.NodeInfo) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	shardMap := make(map[string]*metapb.ShardRoute)
	allNodes := make([]*metapb.NodeInfo, 0, len(sm.nodes))

	ids := make([]string, 0, len(sm.nodes))
	for id := range sm.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		r := sm.nodes[id]
		pb := toProtoNode(r)
		allNodes = append(allNodes, pb)

		route, ok := shardMap[r.ShardID]
		if !ok {
			route = &metapb.ShardRoute{ShardId: r.ShardID}
			shardMap[r.ShardID] = route
		}
		if metapb.ServiceType(r.ServiceType) == metapb.ServiceType_SERVICE_KV {
			route.KvNodes = append(route.KvNodes, pb)
		} else if metapb.ServiceType(r.ServiceType) == metapb.ServiceType_SERVICE_VECTOR {
			route.VectorNodes = append(route.VectorNodes, pb)
		}
	}

	shardIDs := make([]string, 0, len(shardMap))
	for sid := range shardMap {
		shardIDs = append(shardIDs, sid)
	}
	sort.Strings(shardIDs)

	routes := make([]*metapb.ShardRoute, 0, len(shardIDs))
	for _, sid := range shardIDs {
		routes = append(routes, shardMap[sid])
	}
	return sm.topologyVersion, routes, allNodes
}

// AliveNodeTTLs returns currently alive nodes and their configured TTL seconds for the lease monitor.
func (sm *MetaStateMachine) AliveNodeTTLs() map[string]int32 {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	out := make(map[string]int32, len(sm.nodes))
	for id, r := range sm.nodes {
		if r.Alive {
			ttl := r.TTLSec
			if ttl <= 0 {
				ttl = 5
			}
			out[id] = ttl
		}
	}
	return out
}

// Snapshot serializes the state machine into deterministic JSON bytes.
func (sm *MetaStateMachine) Snapshot() ([]byte, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	payload := SnapshotPayload{
		TopologyVersion: sm.topologyVersion,
		KV:              sm.kv,
		Nodes:           sm.nodes,
	}
	return json.Marshal(payload)
}

// Restore replaces the state machine contents from a snapshot.
func (sm *MetaStateMachine) Restore(data []byte) error {
	var payload SnapshotPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()

	sm.topologyVersion = payload.TopologyVersion
	if payload.KV != nil {
		sm.kv = payload.KV
	} else {
		sm.kv = make(map[string][]byte)
	}
	if payload.Nodes != nil {
		sm.nodes = payload.Nodes
	} else {
		sm.nodes = make(map[string]*NodeRecord)
	}
	return nil
}

// ==================== Deterministic Internal Helpers ====================

func (sm *MetaStateMachine) hasOtherAlivePrimaryLocked(svcType int32, shardID, excludeNodeID string) bool {
	for _, r := range sm.nodes {
		if r.NodeID != excludeNodeID &&
			r.Alive &&
			r.ServiceType == svcType &&
			r.ShardID == shardID &&
			r.Role == int32(metapb.NodeRole_ROLE_PRIMARY) {
			return true
		}
	}
	return false
}

func (sm *MetaStateMachine) pickPromotionCandidateLocked(svcType int32, shardID, excludeNodeID string) *NodeRecord {
	var best *NodeRecord
	for _, r := range sm.nodes {
		if r.NodeID == excludeNodeID || !r.Alive || r.ServiceType != svcType || r.ShardID != shardID {
			continue
		}
		if best == nil || r.LastSeq > best.LastSeq || (r.LastSeq == best.LastSeq && r.NodeID < best.NodeID) {
			best = r
		}
	}
	return best
}

func (sm *MetaStateMachine) findPeerAddrLocked(self *NodeRecord) string {
	// Prefer an alive peer in the same (service_type, shard_id); fall back to any peer in same shard
	var fallback string
	for _, r := range sm.nodes {
		if r.NodeID == self.NodeID || r.ServiceType != self.ServiceType || r.ShardID != self.ShardID {
			continue
		}
		if r.Alive {
			return r.GRPCAddr
		}
		if fallback == "" {
			fallback = r.GRPCAddr
		}
	}
	return fallback
}

func toProtoNode(r *NodeRecord) *metapb.NodeInfo {
	return &metapb.NodeInfo{
		NodeId:          r.NodeID,
		ServiceType:     metapb.ServiceType(r.ServiceType),
		ShardId:         r.ShardID,
		Role:            metapb.NodeRole(r.Role),
		GrpcAddr:        r.GRPCAddr,
		HttpAddr:        r.HTTPAddr,
		Alive:           r.Alive,
		LastSeq:         r.LastSeq,
		ItemCount:       r.ItemCount,
		LastHeartbeatMs: r.LastHeartbeatMs,
	}
}
