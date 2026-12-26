package server

import (
	"encoding/json"
	"net/http"
)

// HealthResponse is the JSON payload returned by GET /health.
type HealthResponse struct {
	Status string `json:"status"`
	NodeID string `json:"node_id"`
	Role   string `json:"role"`
}

// NewHTTPHandler builds the HTTP mux for kv-shard health checks.
func NewHTTPHandler(nodeID string, roleFn func() string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		role := ""
		if roleFn != nil {
			role = roleFn()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(HealthResponse{
			Status: "ok",
			NodeID: nodeID,
			Role:   role,
		})
	})
	return mux
}
