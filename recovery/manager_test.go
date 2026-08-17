package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
)

func TestRecoverySealsExpiredBatch(t *testing.T) {
	store := persistence.NewMemoryStore()
	ctx := context.Background()
	// 手动创建过期批次
	batch := &domain.ArchiveBatch{
		ID:             "batch-rec",
		RuleID:         "rule-1",
		RuleVersion:    1,
		State:          domain.StateCollecting,
		StartTime:      time.Now().UTC().Add(-2 * time.Minute),
		CurrentSize:    3,
		MaxSize:        10,
		MinSize:        2,
		Version:        0,
		CreatedAt:      time.Now().UTC().Add(-2 * time.Minute),
		UpdatedAt:      time.Now().UTC().Add(-2 * time.Minute),
		WindowDeadline: time.Now().UTC().Add(-1 * time.Minute),
	}
	store.Put(ctx, "batches", batch.ID, batch)
	mgr := NewManager(store)
	if err := mgr.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	val, _ := store.Get(ctx, "batches", batch.ID)
	recovered, ok := val.(*domain.ArchiveBatch)
	if !ok {
		t.Fatal("invalid type")
	}
	if recovered.State != domain.StateSealed {
		t.Fatalf("expected Sealed, got %s", recovered.State)
	}
}
