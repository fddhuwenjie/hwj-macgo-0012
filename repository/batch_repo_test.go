package repository

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
)

func TestBatchUpdateWithVersion(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := NewRepositories(store)
	ctx := context.Background()
	batch := &domain.ArchiveBatch{
		ID:      "b1",
		State:   domain.StateCollecting,
		Version: 0,
	}
	repos.Batch.Create(ctx, batch)
	batch.State = domain.StateSealed
	err := repos.Batch.UpdateWithVersion(ctx, batch, 0)
	if err != nil {
		t.Fatal(err)
	}
	// 并发更新应失败
	err = repos.Batch.UpdateWithVersion(ctx, batch, 0)
	if err == nil {
		t.Fatal("expected optimistic lock error")
	}
}

func TestBatchListPagination(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := NewRepositories(store)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		b := &domain.ArchiveBatch{
			ID:        "batch-" + string(rune('a'+i)),
			State:     domain.StateCollecting,
			CreatedAt: time.Now().UTC().Add(time.Duration(i) * time.Second),
		}
		repos.Batch.Create(ctx, b)
	}
	batches, total, err := repos.Batch.ListAll(ctx, 1, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if total != 5 {
		t.Fatalf("expected total 5, got %d", total)
	}
	if len(batches) != 2 {
		t.Fatalf("expected page size 2, got %d", len(batches))
	}
}
