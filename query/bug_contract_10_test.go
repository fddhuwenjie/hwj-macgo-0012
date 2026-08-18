package query

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

func TestBug10BatchQueryDoesNotCrossContaminateAfterReopen(t *testing.T) {
	ctx := context.Background()
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	q := NewQueryService(repos)
	now := time.Now().UTC()
	for _, b := range []*domain.ArchiveBatch{{ID: "batch-a", State: domain.StateStored, CurrentSize: 1, CreatedAt: now, UpdatedAt: now}, {ID: "batch-b", State: domain.StateStored, CurrentSize: 1, CreatedAt: now, UpdatedAt: now}} {
		if err := repos.Batch.Create(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	eventA := domain.NewEvent("sensor-a", "temp", 1, now, "")
	eventB := domain.NewEvent("sensor-b", "temp", 2, now.Add(time.Second), "")
	if err := repos.Event.Save(ctx, eventA); err != nil {
		t.Fatal(err)
	}
	if err := repos.Event.Save(ctx, eventB); err != nil {
		t.Fatal(err)
	}
	if err := repos.Batch.AddItem(ctx, &domain.BatchItem{ID: "item-a", BatchID: "batch-a", EventID: eventA.ID, Index: 0, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := repos.Batch.AddItem(ctx, &domain.BatchItem{ID: "item-b", BatchID: "batch-b", EventID: eventB.ID, Index: 0, CreatedAt: now}); err != nil {
		t.Fatal(err)
	}
	if err := store.Open(ctx); err != nil {
		t.Fatal(err)
	}
	_, events, err := q.GetBatchWithEvents(ctx, "batch-a")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].ID != eventA.ID {
		t.Fatalf("batch-a query crossed membership boundary: %#v", events)
	}
}
