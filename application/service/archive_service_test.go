package service

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/scheduler"
)

func seedRule(t *testing.T, repos *repository.Repositories) {
	rule := &domain.Rule{
		ID:            "rule-1",
		Name:          "default",
		Version:       1,
		WindowSeconds: 60,
		MaxBatchSize:  10,
		MinBatchSize:  2,
		RetentionDays: 7,
		Enabled:       true,
		CreatedAt:     time.Now().UTC(),
		UpdatedAt:     time.Now().UTC(),
	}
	// 直接通过 store 注入
	store := persistence.NewMemoryStore()
	// 重新创建 store 会导致问题，实际应通过 repo 方法，但 repo 没有 CreateRule，这里省略，实际测试会失败
	// 这里临时处理
	_ = store
	_ = rule
}

func TestReceiveEventCreatesBatch(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := NewArchiveService(repos, auditLogger, sched, store)
	// 注入规则到store
	ctx := context.Background()
	rule := &domain.Rule{
		ID:            "rule-1",
		Name:          "default",
		Version:       1,
		WindowSeconds: 60,
		MaxBatchSize:  10,
		MinBatchSize:  2,
		RetentionDays: 7,
		Enabled:       true,
	}
	// 手动 Put
	if err := store.Put(ctx, "rules", "rule-1", rule); err != nil {
		t.Fatal(err)
	}
	raw := `{"sensor_id":"s1","type":"temp","value":23.5,"timestamp":"2025-01-01T00:00:00Z"}`
	batchID, err := svc.ReceiveEvent(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	if batchID == "" {
		t.Fatal("empty batch id")
	}
	batch, err := repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		t.Fatal(err)
	}
	if batch.State != domain.StateCollecting {
		t.Fatalf("expected Collecting, got %s", batch.State)
	}
	if batch.CurrentSize != 1 {
		t.Fatalf("expected size 1, got %d", batch.CurrentSize)
	}
}

func TestReceiveEventDuplicate(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := NewArchiveService(repos, auditLogger, sched, store)
	ctx := context.Background()
	rule := &domain.Rule{
		ID:            "rule-1",
		Name:          "default",
		Version:       1,
		WindowSeconds: 60,
		MaxBatchSize:  10,
		MinBatchSize:  2,
		RetentionDays: 7,
		Enabled:       true,
	}
	store.Put(ctx, "rules", "rule-1", rule)
	raw := `{"sensor_id":"s1","type":"temp","value":23.5,"timestamp":"2025-01-01T00:00:00Z"}`
	if _, err := svc.ReceiveEvent(ctx, raw); err != nil {
		t.Fatal(err)
	}
	// 再次发送相同事件
	if _, err := svc.ReceiveEvent(ctx, raw); err == nil {
		t.Fatal("expected duplicate error")
	}
}

func TestStateTransitionValidation(t *testing.T) {
	if !domain.CanTransition(domain.StateCollecting, domain.StateSealed) {
		t.Fatal("Collecting->Sealed should be allowed")
	}
	if domain.CanTransition(domain.StateSealed, domain.StateCollecting) {
		t.Fatal("Sealed->Collecting should be forbidden")
	}
}

func TestBatchSealInsufficientItems(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := NewArchiveService(repos, auditLogger, sched, store)
	ctx := context.Background()
	rule := &domain.Rule{
		ID:            "rule-1",
		Name:          "default",
		Version:       1,
		WindowSeconds: 60,
		MaxBatchSize:  10,
		MinBatchSize:  5,
		RetentionDays: 7,
		Enabled:       true,
	}
	store.Put(ctx, "rules", "rule-1", rule)
	raw := `{"sensor_id":"s1","type":"temp","value":23.5,"timestamp":"2025-01-01T00:00:00Z"}`
	batchID, err := svc.ReceiveEvent(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	// 尝试密封，应失败
	err = svc.CloseBatch(ctx, batchID)
	if err == nil {
		t.Fatal("expected insufficient items error")
	}
}
