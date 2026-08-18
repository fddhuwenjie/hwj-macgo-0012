package query

import (
	"context"
	"testing"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

func TestBug03FilteredPagesAreStableAndIsolated(t *testing.T) {
	ctx := context.Background()
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	q := NewQueryService(repos)
	created := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, id := range []string{"b", "a", "c"} {
		if err := repos.Batch.Create(ctx, &domain.ArchiveBatch{ID: id, State: domain.StateCollecting, CreatedAt: created, UpdatedAt: created, CurrentSize: 1, MinSize: 1, MaxSize: 5, Version: 0}); err != nil {
			t.Fatal(err)
		}
	}
	page1, total, err := q.ListBatches(ctx, 1, 2, nil)
	if err != nil || total != 3 || len(page1) != 2 {
		t.Fatalf("unexpected first page: %#v total=%d err=%v", page1, total, err)
	}
	if page1[0].ID != "a" || page1[1].ID != "b" {
		t.Fatalf("unstable filtered order: %#v", page1)
	}
	page2, total, err := q.ListBatches(ctx, 2, 2, nil)
	if err != nil || total != 3 || len(page2) != 1 || page2[0].ID != "c" {
		t.Fatalf("unexpected second page: %#v total=%d err=%v", page2, total, err)
	}
	page1[0].ID = "mutated-outside"
	again, _, err := q.ListBatches(ctx, 1, 2, nil)
	if err != nil || len(again) != 2 || again[0].ID != "a" {
		t.Fatalf("page result aliases repository state: %#v err=%v", again, err)
	}
}
