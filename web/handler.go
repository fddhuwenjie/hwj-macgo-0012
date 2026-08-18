package web

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"strconv"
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

func NewHandler(svc *service.ArchiveService, repos *repository.Repositories, store domain.Store, auditLogger *audit.Logger) http.Handler {
	qsvc := query.NewQueryService(repos)
	h := &Handler{
		svc:      svc,
		querySvc: qsvc,
		repos:    repos,
		audit:    auditLogger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", h.healthCheck)
	mux.HandleFunc("/events", h.receiveEvent)
	mux.HandleFunc("/batches", h.listBatches)
	mux.HandleFunc("/batches/", h.getBatch)
	mux.HandleFunc("/batches/close", h.closeBatch)
	mux.HandleFunc("/batch-events/", h.getBatchEvents)
	mux.HandleFunc("/", h.indexPage)
	return mux
}

func (h *Handler) healthCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok", "time": time.Now().UTC().Format(time.RFC3339)})
}

func (h *Handler) receiveEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var raw map[string]interface{}
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	rawBytes, _ := json.Marshal(raw)
	batchID, err := h.svc.ReceiveEvent(ctx, string(rawBytes))
	if err != nil {
		h.writeJSON(w, http.StatusOK, map[string]string{"error": err.Error()})
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"batch_id": batchID})
}

func (h *Handler) listBatches(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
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
		h.writeError(w, http.StatusInternalServerError, err.Error())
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
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	id := r.URL.Path[len("/batches/"):]
	if id == "" {
		h.writeError(w, http.StatusBadRequest, "batch id required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	batch, err := h.querySvc.GetBatch(ctx, id)
	if err != nil {
		h.writeError(w, http.StatusNotFound, err.Error())
		return
	}
	h.writeJSON(w, http.StatusOK, batch)
}

func (h *Handler) closeBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		BatchID string `json:"batch_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := h.svc.CloseBatch(ctx, req.BatchID); err != nil {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "closed"})
}

func (h *Handler) getBatchEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	id := r.URL.Path[len("/batch-events/"):]
	if id == "" {
		h.writeError(w, http.StatusBadRequest, "batch id required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	batch, events, err := h.querySvc.GetBatchWithEvents(ctx, id)
	if err != nil {
		h.writeError(w, http.StatusNotFound, err.Error())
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

func (h *Handler) writeError(w http.ResponseWriter, status int, msg string) {
	h.writeJSON(w, status, map[string]string{"error": msg})
}
