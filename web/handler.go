package web

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/benzhi/rule-driven-event-archive/application/service"
	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/query"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

//go:embed static/index.html
var indexHTML string

type Handler struct {
	svc      *service.ArchiveService
	querySvc *query.QueryService
	repos    *repository.Repositories
	audit    *audit.Logger
}

// NewHandler 构造 HTTP 处理器。返回的 *Handler 同时实现 http.Handler，
// 便于测试直接调用 ServeHTTP，也保证路由在单一入口处统一定义。
func NewHandler(svc *service.ArchiveService, repos *repository.Repositories, store domain.Store, auditLogger *audit.Logger) *Handler {
	return &Handler{
		svc:      svc,
		querySvc: query.NewQueryService(repos),
		repos:    repos,
		audit:    auditLogger,
	}
}

// ServeHTTP 统一路由入口。所有请求在此分发到对应处理方法，
// 错误响应统一走 writeError/writeServiceError，确保失败时不留成功语义。
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch path := r.URL.Path; {
	case path == "/health":
		h.healthCheck(w, r)
	case path == "/events":
		h.receiveEvent(w, r)
	case path == "/batches":
		h.listBatches(w, r)
	case path == "/batches/close":
		h.closeBatch(w, r)
	case strings.HasPrefix(path, "/batch-events/"):
		h.getBatchEvents(w, r)
	case strings.HasPrefix(path, "/batches/"):
		h.getBatch(w, r)
	case path == "/":
		h.indexPage(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) healthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok", "time": time.Now().UTC().Format(time.RFC3339)})
}

func (h *Handler) receiveEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var raw map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid_json_body", "invalid JSON body")
		return
	}
	rawBytes, _ := json.Marshal(raw)
	batchID, err := h.svc.ReceiveEvent(ctx, string(rawBytes))
	if err != nil {
		// 服务层契约：err != nil ⟺ 未创建批次。这里必须返回错误状态码，
		// 不能再以 200 OK 携带 error 字段，否则客户端会误以为批次已创建。
		h.writeServiceError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"batch_id": batchID})
}

func (h *Handler) listBatches(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page < 1 {
		page = 1
	}
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("size"))
	if pageSize < 1 || pageSize > 100 {
		pageSize = 10
	}
	stateStr := r.URL.Query().Get("state")
	var state *domain.BatchState
	if stateStr != "" {
		s := domain.BatchState(stateStr)
		state = &s
	}
	batches, total, err := h.querySvc.ListBatches(ctx, page, pageSize, state)
	if err != nil {
		h.writeServiceError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]interface{}{
		"batches": batches,
		"total":   total,
		"page":    page,
		"size":    pageSize,
	})
}

func (h *Handler) getBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	id := r.URL.Path[len("/batches/"):]
	if id == "" {
		h.writeError(w, http.StatusBadRequest, "batch_id_required", "batch id required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	batch, err := h.querySvc.GetBatch(ctx, id)
	if err != nil {
		h.writeServiceError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, batch)
}

func (h *Handler) closeBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	var req struct {
		BatchID string `json:"batch_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid_json_body", "invalid JSON body")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := h.svc.CloseBatch(ctx, req.BatchID); err != nil {
		h.writeServiceError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "closed"})
}

func (h *Handler) getBatchEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	id := r.URL.Path[len("/batch-events/"):]
	if id == "" {
		h.writeError(w, http.StatusBadRequest, "batch_id_required", "batch id required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	batch, events, err := h.querySvc.GetBatchWithEvents(ctx, id)
	if err != nil {
		h.writeServiceError(w, err)
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]interface{}{
		"batch":  batch,
		"events": events,
	})
}

func (h *Handler) indexPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(indexHTML))
}

func (h *Handler) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

// writeError 写出显式构造的错误响应，统一为 {"error": msg, "code": code}。
func (h *Handler) writeError(w http.ResponseWriter, status int, code, msg string) {
	h.writeJSON(w, status, map[string]string{"error": msg, "code": code})
}

// writeServiceError 将服务层错误统一映射到 HTTP 状态码与稳定错误码后写出。
// 5xx 不向客户端泄露内部细节；4xx 保留可读消息便于客户端排错。
func (h *Handler) writeServiceError(w http.ResponseWriter, err error) {
	status, code := classifyError(err)
	msg := err.Error()
	if status >= 500 {
		msg = "internal server error"
	}
	h.writeError(w, status, code, msg)
}

// errorMapping 将一个哨兵错误映射到 HTTP 状态码与稳定错误码。
type errorMapping struct {
	match  error
	status int
	code   string
}

// serviceErrorMap 是服务/领域错误到 HTTP 响应的唯一映射来源。
// 新增错误类型时在此登记即可，所有处理器共享同一份语义。
var serviceErrorMap = []errorMapping{
	// 404 Not Found
	{domain.ErrBatchNotFound, http.StatusNotFound, "batch_not_found"},
	{domain.ErrEventNotFound, http.StatusNotFound, "event_not_found"},

	// 400 Bad Request：客户端提交了无法处理的事件载荷
	{service.ErrParseEvent, http.StatusBadRequest, "parse_event"},
	{service.ErrInvalidTimestamp, http.StatusBadRequest, "invalid_timestamp"},
	{domain.ErrInvalidInput, http.StatusBadRequest, "invalid_input"},

	// 409 Conflict：请求与当前状态冲突，可重试或修改后重试
	{service.ErrDuplicateEvent, http.StatusConflict, "duplicate_event"},
	{service.ErrIdempotentConflict, http.StatusConflict, "idempotent_conflict"},
	{domain.ErrBatchCapacityExceeded, http.StatusConflict, "batch_capacity_exceeded"},
	{domain.ErrBatchStateInvalid, http.StatusConflict, "batch_state_invalid"},
	{domain.ErrBatchWindowExpired, http.StatusConflict, "batch_window_expired"},
	{domain.ErrBatchNotEnoughItems, http.StatusConflict, "batch_insufficient_items"},
	{domain.ErrOptimisticLock, http.StatusConflict, "optimistic_lock_conflict"},
}

// classifyError 把服务层错误统一映射到 (HTTP 状态码, 稳定错误码)。
// 未登记的错误一律视为服务端内部错误（500），避免把未知失败误判为成功语义。
func classifyError(err error) (int, string) {
	if err == nil {
		return http.StatusOK, ""
	}
	for _, m := range serviceErrorMap {
		if errors.Is(err, m.match) {
			return m.status, m.code
		}
	}
	return http.StatusInternalServerError, "internal_error"
}
