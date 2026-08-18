package service

import (
	"context"
	"testing"

	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/scheduler"
)

func TestBug02ScopedIdempotencyAndTypeDedupe(t *testing.T) {
	ctx := context.Background()
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	logger := audit.NewAuditLogger(repos.Audit)
	svc := NewArchiveService(repos, logger, scheduler.NewScheduler(repos, store, logger), store)
	if err := store.Put(ctx, "rules", "rule-1", &domain.Rule{ID: "rule-1", Name: "default", Version: 1, WindowSeconds: 60, MaxBatchSize: 10, MinBatchSize: 1, RetentionDays: 1, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	request := func(eventType, key string) string {
		return "{\"sensor_id\":\"s1\",\"type\":\"" + eventType + "\",\"value\":23.5,\"timestamp\":\"2025-01-01T00:00:00Z\",\"idempotency_key\":\"" + key + "\"}"
	}
	if _, err := svc.ReceiveEvent(ctx, request("temp", "retry-7")); err != nil {
		t.Fatalf("first event failed: %v", err)
	}
	if _, err := svc.ReceiveEvent(ctx, request("humidity", "retry-7")); err != nil {
		t.Fatalf("cross-type idempotency key collided: %v", err)
	}
	if _, err := svc.ReceiveEvent(ctx, request("temp", "retry-7")); err == nil {
		t.Fatal("same sensor/type idempotency retry was accepted")
	}
	noKey := func(eventType string) string {
		return "{\"sensor_id\":\"s1\",\"type\":\"" + eventType + "\",\"value\":12,\"timestamp\":\"2025-01-01T00:00:00Z\"}"
	}
	if _, err := svc.ReceiveEvent(ctx, noKey("pressure")); err != nil {
		t.Fatalf("first timestamp dedupe event failed: %v", err)
	}
	if _, err := svc.ReceiveEvent(ctx, noKey("pressure")); err == nil {
		t.Fatal("same sensor/type/timestamp duplicate was accepted")
	}
	events, err := store.GetAll(ctx, "events")
	if err != nil || len(events) != 3 {
		t.Fatalf("unexpected persisted event count: %d, %v", len(events), err)
	}
}
