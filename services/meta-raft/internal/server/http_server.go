package server

import (
	"encoding/json"
	"net/http"

	"veckv/gen/go/metapb"
	"veckv/services/meta-raft/internal/raft"
	"veckv/services/meta-raft/internal/statemachine"
)

func roleString(r metapb.RaftRole) string {
	switch r {
	case metapb.RaftRole_RAFT_LEADER:
		return "LEADER"
	case metapb.RaftRole_RAFT_CANDIDATE:
		return "CANDIDATE"
	default:
		return "FOLLOWER"
	}
}

// NewHTTPHandler exposes /health (required by AGENTS.md) and /status (rich JSON debugging).
func NewHTTPHandler(node *raft.Node, sm *statemachine.MetaStateMachine) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		st := node.Status()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":       "ok",
			"node_id":      st.NodeID,
			"role":         roleString(st.Role),
			"term":         st.Term,
			"leader_id":    st.LeaderID,
			"commit_index": st.CommitIndex,
		})
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		st := node.Status()
		ver, shards, nodes := sm.Topology()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node_id":          st.NodeID,
			"role":             roleString(st.Role),
			"term":             st.Term,
			"leader_id":        st.LeaderID,
			"leader_addr":      st.LeaderAddr,
			"commit_index":     st.CommitIndex,
			"last_applied":     st.LastApplied,
			"log_length":       st.LogLength,
			"peers_alive":      st.PeersAlive,
			"topology_version": ver,
			"shards":           shards,
			"nodes":            nodes,
		})
	})

	return mux
}
