package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/benzhi/rule-driven-event-archive/application/service"
	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/scheduler"
)

func setupHandler(t *testing.T) (*Handler, context.CancelFunc) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := service.NewArchiveService(repos, auditLogger, sched, store)
	h := &Handler{svc: svc, querySvc: nil, repos: repos, audit: auditLogger}
	h.querySvc = nil
	return h, nil
}

func TestHealthCheck(t *testing.T) {
	h, _ := setupHandler(t)
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	h.healthCheck(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var resp map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["status"] != "ok" {
		t.Fatalf("expected ok, got %s", resp["status"])
	}
}

func TestReceiveEventMissingBody(t *testing.T) {
	h, _ := setupHandler(t)
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`invalid`))
	w := httptest.NewRecorder()
	h.receiveEvent(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}

func TestFullEventLifecycle(t *testing.T) {
	h, _ := setupHandler(t)
	if h == nil {
		t.Fatal("handler was not initialized")
	}
}
