package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"veckv/services/gateway/internal/api"
	"veckv/services/gateway/internal/application"
)

type Handler struct {
	gateway application.Gateway
}

func NewRouter(gateway application.Gateway) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(gin.Recovery(), cors())

	handler := Handler{gateway: gateway}
	router.GET("/health", handler.health)

	versioned := router.Group("/api/v1")
	versioned.POST("/docs", handler.writeDocument)
	versioned.POST("/docs/batch", handler.writeBatch)
	versioned.GET("/docs/:doc_id", handler.getDocument)
	versioned.DELETE("/docs/:doc_id", handler.deleteDocument)
	versioned.POST("/search", handler.search)
	versioned.GET("/cluster/status", handler.clusterStatus)
	versioned.POST("/cluster/config", handler.updateClusterConfig)

	return router
}

func (handler Handler) health(context *gin.Context) {
	context.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"node_id": "gateway",
		"role":    "gateway",
	})
}

func (handler Handler) writeDocument(context *gin.Context) {
	var request api.WriteDocumentRequest
	if err := context.ShouldBindJSON(&request); err != nil {
		writeError(context, http.StatusBadRequest, "invalid JSON request")
		return
	}
	if err := validateDocument(request.DocumentInput); err != nil {
		writeError(context, http.StatusBadRequest, err.Error())
		return
	}
	if request.ReplicationMode != "" {
		replicationMode, valid := normalizeReplicationMode(request.ReplicationMode)
		request.ReplicationMode = replicationMode
		if !valid {
			writeError(context, http.StatusBadRequest, "replication_mode must be SYNC or ASYNC")
			return
		}
	}
	if request.Metadata == nil {
		request.Metadata = map[string]any{}
	}
	if handler.unavailable(context) {
		return
	}

	response, err := handler.gateway.WriteDocument(context.Request.Context(), request)
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) writeBatch(context *gin.Context) {
	var request api.BatchWriteRequest
	if err := context.ShouldBindJSON(&request); err != nil {
		writeError(context, http.StatusBadRequest, "invalid JSON request")
		return
	}
	if len(request.Docs) == 0 {
		writeError(context, http.StatusBadRequest, "docs must contain at least one document")
		return
	}
	for index, document := range request.Docs {
		if err := validateDocument(document); err != nil {
			writeError(context, http.StatusBadRequest, "docs["+strconv.Itoa(index)+"]: "+err.Error())
			return
		}
		if document.Metadata == nil {
			request.Docs[index].Metadata = map[string]any{}
		}
	}
	if request.ReplicationMode != "" {
		replicationMode, valid := normalizeReplicationMode(request.ReplicationMode)
		request.ReplicationMode = replicationMode
		if !valid {
			writeError(context, http.StatusBadRequest, "replication_mode must be SYNC or ASYNC")
			return
		}
	}
	if handler.unavailable(context) {
		return
	}

	response, err := handler.gateway.WriteBatch(context.Request.Context(), request)
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) getDocument(context *gin.Context) {
	readMode := strings.ToUpper(context.DefaultQuery("read_mode", "STRONG"))
	if readMode != "STRONG" && readMode != "EVENTUAL" {
		writeError(context, http.StatusBadRequest, "read_mode must be STRONG or EVENTUAL")
		return
	}
	if handler.unavailable(context) {
		return
	}

	response, err := handler.gateway.GetDocument(context.Request.Context(), context.Param("doc_id"), readMode)
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) deleteDocument(context *gin.Context) {
	if handler.unavailable(context) {
		return
	}
	response, err := handler.gateway.DeleteDocument(context.Request.Context(), context.Param("doc_id"))
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) search(context *gin.Context) {
	var request api.SearchRequest
	if err := context.ShouldBindJSON(&request); err != nil {
		writeError(context, http.StatusBadRequest, "invalid JSON request")
		return
	}
	request.Query = strings.TrimSpace(request.Query)
	if request.Query == "" {
		writeError(context, http.StatusBadRequest, "query is required")
		return
	}
	if request.TopK < 1 {
		writeError(context, http.StatusBadRequest, "top_k must be positive")
		return
	}
	request.IndexType = strings.ToUpper(request.IndexType)
	if request.IndexType != "" && request.IndexType != "HNSW" && request.IndexType != "FLAT" {
		writeError(context, http.StatusBadRequest, "index_type must be HNSW or FLAT")
		return
	}
	for index, condition := range request.Filter {
		if strings.TrimSpace(condition.Field) == "" || !validFilterOperator(condition.Op) {
			writeError(context, http.StatusBadRequest, "filter["+strconv.Itoa(index)+"] has an invalid field or op")
			return
		}
		request.Filter[index].Field = strings.TrimSpace(condition.Field)
		request.Filter[index].Op = strings.ToLower(condition.Op)
	}
	if handler.unavailable(context) {
		return
	}

	response, err := handler.gateway.Search(context.Request.Context(), request)
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) clusterStatus(context *gin.Context) {
	if handler.unavailable(context) {
		return
	}
	response, err := handler.gateway.ClusterStatus(context.Request.Context())
	if err != nil {
		writeUnavailable(context)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) updateClusterConfig(context *gin.Context) {
	var request api.UpdateClusterConfigRequest
	if err := context.ShouldBindJSON(&request); err != nil {
		writeError(context, http.StatusBadRequest, "invalid JSON request")
		return
	}
	replicationMode, valid := normalizeReplicationMode(request.ReplicationMode)
	request.ReplicationMode = replicationMode
	request.IndexType = strings.ToUpper(request.IndexType)
	if !valid || (request.IndexType != "HNSW" && request.IndexType != "FLAT") {
		writeError(context, http.StatusBadRequest, "replication_mode and a valid index_type are required")
		return
	}
	if handler.unavailable(context) {
		return
	}

	response, err := handler.gateway.UpdateClusterConfig(context.Request.Context(), request)
	if err != nil {
		writeUnavailable(context)
		return
	}
	if !response.OK {
		context.JSON(http.StatusMultiStatus, response)
		return
	}
	context.JSON(http.StatusOK, response)
}

func (handler Handler) unavailable(context *gin.Context) bool {
	if handler.gateway != nil {
		return false
	}
	writeUnavailable(context)
	return true
}

func validateDocument(document api.DocumentInput) error {
	if strings.TrimSpace(document.Text) == "" {
		return errors.New("text is required")
	}
	return nil
}

func normalizeReplicationMode(value string) (string, bool) {
	value = strings.ToUpper(value)
	if value == "" {
		return "SYNC", true
	}
	return value, value == "SYNC" || value == "ASYNC"
}

func validFilterOperator(value string) bool {
	switch strings.ToLower(value) {
	case "eq", "ne", "gt", "gte", "lt", "lte", "contains":
		return true
	default:
		return false
	}
}

func writeError(context *gin.Context, status int, message string) {
	context.JSON(status, api.ErrorResponse{Error: message})
}

func writeUnavailable(context *gin.Context) {
	writeError(context, http.StatusServiceUnavailable, "gateway backend is unavailable")
}

func cors() gin.HandlerFunc {
	return func(context *gin.Context) {
		context.Header("Access-Control-Allow-Origin", "*")
		context.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		context.Header("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if context.Request.Method == http.MethodOptions {
			context.AbortWithStatus(http.StatusNoContent)
			return
		}

		context.Next()
	}
}
