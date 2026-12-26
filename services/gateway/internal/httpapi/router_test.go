package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"veckv/services/gateway/internal/api"
)

type mockGateway struct {
	calls         []string
	writeRequest  api.WriteDocumentRequest
	batchRequest  api.BatchWriteRequest
	readMode      string
	searchRequest api.SearchRequest
	configRequest api.UpdateClusterConfigRequest
}

func (gateway *mockGateway) WriteDocument(_ context.Context, request api.WriteDocumentRequest) (api.WriteDocumentResponse, error) {
	gateway.calls = append(gateway.calls, "write")
	gateway.writeRequest = request
	return api.WriteDocumentResponse{OK: true, DocID: "doc-1"}, nil
}

func (gateway *mockGateway) WriteBatch(_ context.Context, request api.BatchWriteRequest) (api.BatchWriteResponse, error) {
	gateway.calls = append(gateway.calls, "batch")
	gateway.batchRequest = request
	return api.BatchWriteResponse{OK: true, Total: len(request.Docs)}, nil
}

func (gateway *mockGateway) GetDocument(_ context.Context, _ string, readMode string) (api.GetDocumentResponse, error) {
	gateway.calls = append(gateway.calls, "get")
	gateway.readMode = readMode
	return api.GetDocumentResponse{Found: true}, nil
}

func (gateway *mockGateway) DeleteDocument(_ context.Context, _ string) (api.DeleteDocumentResponse, error) {
	gateway.calls = append(gateway.calls, "delete")
	return api.DeleteDocumentResponse{OK: true}, nil
}

func (gateway *mockGateway) Search(_ context.Context, request api.SearchRequest) (api.SearchResponse, error) {
	gateway.calls = append(gateway.calls, "search")
	gateway.searchRequest = request
	return api.SearchResponse{Query: request.Query, IndexType: request.IndexType}, nil
}

func (gateway *mockGateway) ClusterStatus(context.Context) (api.ClusterStatusResponse, error) {
	gateway.calls = append(gateway.calls, "status")
	return api.ClusterStatusResponse{RaftNodes: []api.RaftNodeStatus{}}, nil
}

func (gateway *mockGateway) UpdateClusterConfig(_ context.Context, request api.UpdateClusterConfigRequest) (api.UpdateClusterConfigResponse, error) {
	gateway.calls = append(gateway.calls, "config")
	gateway.configRequest = request
	return api.UpdateClusterConfigResponse{OK: true}, nil
}

func TestHealthReturnsRequiredFieldsAndCORS(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/health", nil)
	NewRouter(nil).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("health status = %d, want %d", recorder.Code, http.StatusOK)
	}
	var response map[string]string
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode health response: %v", err)
	}
	if response["status"] != "ok" || response["node_id"] != "gateway" || response["role"] != "gateway" {
		t.Fatalf("unexpected health response: %#v", response)
	}
	if recorder.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("CORS allow-origin header is missing")
	}
}

func TestOptionsHasCORSHeaders(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodOptions, "/api/v1/docs", nil)
	NewRouter(nil).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
	if recorder.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatal("CORS allow-origin header is missing")
	}
}

func TestRESTRoutesValidateAndCallGateway(t *testing.T) {
	gateway := &mockGateway{}
	router := NewRouter(gateway)
	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/docs", `{"text":"doc text","metadata":{"year":2026}}`},
		{http.MethodPost, "/api/v1/docs/batch", `{"docs":[{"text":"doc text"}]}`},
		{http.MethodGet, "/api/v1/docs/doc-1?read_mode=EVENTUAL", ""},
		{http.MethodDelete, "/api/v1/docs/doc-1", ""},
		{http.MethodPost, "/api/v1/search", `{"query":" raft ","top_k":5,"index_type":"flat","filter":[{"field":"year","op":"gte","value":"2024"}]}`},
		{http.MethodGet, "/api/v1/cluster/status", ""},
		{http.MethodPost, "/api/v1/cluster/config", `{"replication_mode":"sync","index_type":"hnsw"}`},
	}

	for _, route := range routes {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Errorf("%s %s returned %d, want %d: %s", route.method, route.path, recorder.Code, http.StatusOK, recorder.Body.String())
		}
	}

	wantCalls := []string{"write", "batch", "get", "delete", "search", "status", "config"}
	if !reflect.DeepEqual(gateway.calls, wantCalls) {
		t.Fatalf("gateway calls = %#v, want %#v", gateway.calls, wantCalls)
	}
	if gateway.writeRequest.ReplicationMode != "" || gateway.writeRequest.Metadata["year"] != float64(2026) {
		t.Fatalf("write request was not normalized: %#v", gateway.writeRequest)
	}
	if gateway.batchRequest.ReplicationMode != "" || gateway.readMode != "EVENTUAL" {
		t.Fatalf("batch/read defaults are incorrect: batch=%#v read=%q", gateway.batchRequest, gateway.readMode)
	}
	if gateway.searchRequest.Query != "raft" || gateway.searchRequest.IndexType != "FLAT" {
		t.Fatalf("search request was not normalized: %#v", gateway.searchRequest)
	}
	if gateway.configRequest.ReplicationMode != "SYNC" || gateway.configRequest.IndexType != "HNSW" {
		t.Fatalf("config request was not normalized: %#v", gateway.configRequest)
	}
}

func TestRESTRoutesRejectInvalidInput(t *testing.T) {
	gateway := &mockGateway{}
	router := NewRouter(gateway)
	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/api/v1/docs", `{"text":"doc text","replication_mode":"FAST"}`},
		{http.MethodPost, "/api/v1/docs/batch", `{"docs":[]}`},
		{http.MethodGet, "/api/v1/docs/doc-1?read_mode=UNKNOWN", ""},
		{http.MethodPost, "/api/v1/search", `{"query":"raft","top_k":0}`},
		{http.MethodPost, "/api/v1/search", `{"query":"raft","top_k":5,"filter":[{"field":"year","op":"matches"}]}`},
		{http.MethodPost, "/api/v1/cluster/config", `{"replication_mode":"FAST","index_type":"HNSW"}`},
	}

	for _, route := range routes {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(route.method, route.path, strings.NewReader(route.body))
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("%s %s returned %d, want %d", route.method, route.path, recorder.Code, http.StatusBadRequest)
		}
	}
	if len(gateway.calls) != 0 {
		t.Fatalf("invalid requests reached the gateway: %#v", gateway.calls)
	}
}

func TestValidRequestReportsBackendUnavailable(t *testing.T) {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/docs", strings.NewReader(`{"text":"doc text"}`))
	NewRouter(nil).ServeHTTP(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusServiceUnavailable)
	}
}
