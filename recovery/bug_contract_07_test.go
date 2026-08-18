package recovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

func TestBug07RecoveryRollbackAndReopenIsolation(t *testing.T) {
	ctx := context.Background()
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	now := time.Now().UTC()
	batch := &domain.ArchiveBatch{
		ID: "recover-1", State: domain.StateCollecting, CurrentSize: 2,
		MinSize: 2, MaxSize: 5, Version: 0, CreatedAt: now,
		UpdatedAt: now, WindowDeadline: now.Add(-time.Minute),
	}
	if err := repos.Batch.Create(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := repos.Batch.AddItem(ctx, &domain.BatchItem{ID: "item-1", BatchID: batch.ID, EventID: "event-1", Index: 0, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}

	err := NewManager(store).Recover(ctx)
	if !errors.Is(err, ErrRecoveryInvariant) {
		t.Fatalf("expected membership invariant error, got %v", err)
	}
	afterRollback, err := repos.Batch.GetByID(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterRollback.State != domain.StateCollecting || afterRollback.Version != 0 || afterRollback.EndTime != nil {
		t.Fatalf("failed recovery leaked through rollback: %#v", afterRollback)
	}

	if err := repos.Batch.AddItem(ctx, &domain.BatchItem{ID: "item-2", BatchID: batch.ID, EventID: "event-2", Index: 1, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := NewManager(store).Recover(ctx); err != nil {
		t.Fatalf("consistent recovery failed: %v", err)
	}
	sealed, err := repos.Batch.GetByID(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sealed.State != domain.StateSealed || sealed.Version != 1 || sealed.EndTime == nil {
		t.Fatalf("recovery did not atomically seal batch: %#v", sealed)
	}

	sealed.State = domain.StateFailed
	sealed.EndTime = nil
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := repository.NewRepositories(store).Batch.GetByID(ctx, batch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.State != domain.StateSealed || reopened.Version != 1 || reopened.EndTime == nil {
		t.Fatalf("external snapshot mutation survived reopen: %#v", reopened)
	}
}
