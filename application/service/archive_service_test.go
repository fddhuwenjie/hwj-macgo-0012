package service

import (
	"context"
	"errors"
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

// TestReceiveEventSealsExpiredBatchAndCreatesNew 验证用户报告的核心场景：
// 一个正在收集事件的批次达到窗口关闭条件后，能完成合法封存，事件落入新批次，
// 状态与数据保持一致（旧批次 Sealed/EndTime/版本递增）。
func TestReceiveEventSealsExpiredBatchAndCreatesNew(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := NewArchiveService(repos, auditLogger, sched, store)
	ctx := context.Background()

	rule := &domain.Rule{
		ID: "rule-1", Name: "default", Version: 1,
		WindowSeconds: 60, MaxBatchSize: 10, MinBatchSize: 2,
		RetentionDays: 7, Enabled: true,
	}
	store.Put(ctx, "rules", "rule-1", rule)

	// 预置一个已过期且满足最小容量的 Collecting 批次（达到窗口关闭条件）
	oldBatch := &domain.ArchiveBatch{
		ID:          "batch-old",
		RuleID:      "rule-1",
		RuleVersion: 1,
		State:       domain.StateCollecting,
		StartTime:   time.Now().UTC().Add(-2 * time.Minute),
		CurrentSize: 3,
		MaxSize:     10,
		MinSize:     2,
		Version:     0,
		CreatedAt:   time.Now().UTC().Add(-2 * time.Minute),
		UpdatedAt:   time.Now().UTC().Add(-2 * time.Minute),
		// 窗口已截止 —— 关闭条件成立
		WindowDeadline: time.Now().UTC().Add(-1 * time.Minute),
	}
	if err := repos.Batch.Create(ctx, oldBatch); err != nil {
		t.Fatal(err)
	}

	// 接收新事件：应密封旧批次并为新事件创建新批次
	raw := `{"sensor_id":"s2","type":"temp","value":25.0,"timestamp":"2025-02-02T00:00:00Z"}`
	newBatchID, err := svc.ReceiveEvent(ctx, raw)
	if err != nil {
		t.Fatalf("receive event on expired batch: %v", err)
	}

	// 旧批次应已封存：状态、EndTime、版本均一致更新
	sealed, err := repos.Batch.GetByID(ctx, "batch-old")
	if err != nil {
		t.Fatal(err)
	}
	if sealed.State != domain.StateSealed {
		t.Fatalf("expected old batch Sealed, got %s", sealed.State)
	}
	if sealed.EndTime == nil {
		t.Fatal("expected old batch EndTime to be set after sealing")
	}
	if sealed.Version != 1 {
		t.Fatalf("expected old batch version incremented to 1, got %d", sealed.Version)
	}

	// 新批次应处于 Collecting 并承载该事件
	if newBatchID == "" || newBatchID == "batch-old" {
		t.Fatalf("expected a new batch id, got %q", newBatchID)
	}
	newBatch, err := repos.Batch.GetByID(ctx, newBatchID)
	if err != nil {
		t.Fatal(err)
	}
	if newBatch.State != domain.StateCollecting {
		t.Fatalf("expected new batch Collecting, got %s", newBatch.State)
	}
	if newBatch.CurrentSize != 1 {
		t.Fatalf("expected new batch size 1, got %d", newBatch.CurrentSize)
	}
}

// TestCloseBatchRejectsAlreadySealed 验证非法转换仍被拒绝：
// 对已封存的批次再次关闭（Sealed→Sealed 属于非法跳态），应返回 ErrBatchStateInvalid。
func TestCloseBatchRejectsAlreadySealed(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, store, auditLogger)
	svc := NewArchiveService(repos, auditLogger, sched, store)
	ctx := context.Background()

	sealed := &domain.ArchiveBatch{
		ID:          "batch-sealed",
		RuleID:      "rule-1",
		RuleVersion: 1,
		State:       domain.StateSealed,
		CurrentSize: 5,
		MaxSize:     10,
		MinSize:     2,
		Version:     0,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	if err := repos.Batch.Create(ctx, sealed); err != nil {
		t.Fatal(err)
	}

	// 对已封存的批次再次关闭：非法跳态，须被拒绝
	err := svc.CloseBatch(ctx, "batch-sealed")
	if !errors.Is(err, domain.ErrBatchStateInvalid) {
		t.Fatalf("expected ErrBatchStateInvalid for re-sealing a sealed batch, got %v", err)
	}

	// 状态不应被改动
	got, _ := repos.Batch.GetByID(ctx, "batch-sealed")
	if got.Version != 0 {
		t.Fatalf("expected version unchanged (still 0), got %d", got.Version)
	}
}
