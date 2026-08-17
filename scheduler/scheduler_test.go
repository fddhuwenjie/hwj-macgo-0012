package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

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
