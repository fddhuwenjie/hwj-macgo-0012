package audit

import (
	"context"
	"testing"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

func TestAuditLoggerLog(t *testing.T) {
	store := persistence.NewMemoryStore()
	repos := repository.NewRepositories(store)
	logger := NewAuditLogger(repos.Audit)
	ctx := context.Background()
	err := logger.Log(ctx, domain.AuditBatchCreated, "Batch", "b1", map[string]interface{}{"key": "value"})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := repos.Audit.List(ctx, "Batch", "b1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(entries))
	}
}
