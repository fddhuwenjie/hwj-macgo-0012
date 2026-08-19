package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

func TestBug08SchedulerCompressesSealedBatch(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := NewScheduler(repos, store, auditLogger)
	ctx := context.Background()

	batch := &domain.ArchiveBatch{
		ID:          "bug08-batch",
		RuleID:      "rule-1",
		RuleVersion: 1,
		State:       domain.StateSealed,
		CurrentSize: 3,
		MinSize:     2,
		MaxSize:     10,
		Version:     0,
		CreatedAt:   time.Now().UTC(),
		UpdatedAt:   time.Now().UTC(),
	}
	if err := repos.Batch.Create(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := sched.compressBatch(ctx, batch.ID); err != nil {
		t.Fatal(err)
	}

	got, err := repos.Batch.GetByID(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.StateStored || got.Version != 2 {
		t.Fatalf("expected Stored/version 2, got %s/%d", got.State, got.Version)
	}
	entries, err := repos.Audit.List(ctx, "Batch", batch.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var compressed, stored bool
	for _, entry := range entries {
		compressed = compressed || entry.Action == domain.AuditBatchCompressed
		stored = stored || entry.Action == domain.AuditBatchStored
	}
	if !compressed || !stored {
		t.Fatalf("missing audit entries: compressed=%v stored=%v", compressed, stored)
	}
}

func TestSchedulerWindowExpirySealsBatch(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := NewScheduler(repos, store, auditLogger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 创建批次并置为 Collecting
	batch := &domain.ArchiveBatch{
		ID:             "batch-1",
		RuleID:         "rule-1",
		RuleVersion:    1,
		State:          domain.StateCollecting,
		StartTime:      time.Now().UTC(),
		CurrentSize:    3,
		MaxSize:        10,
		MinSize:        2,
		Version:        0,
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
		WindowDeadline: time.Now().UTC().Add(-1 * time.Second),
	}
	repos.Batch.Create(ctx, batch)
	// 启动调度器
	go sched.Start(ctx)
	time.Sleep(2 * time.Second)
	// 检查状态
	got, err := repos.Batch.GetByID(ctx, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	if got.State != domain.StateSealed {
		t.Fatalf("expected Sealed, got %s", got.State)
	}
}
