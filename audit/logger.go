package audit

import (
	"context"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

type Logger struct {
	repo domain.AuditRepository
}

func NewAuditLogger(repo domain.AuditRepository) *Logger {
	return &Logger{repo: repo}
}

func (l *Logger) Log(ctx context.Context, action domain.AuditAction, entityType, entityID string, details map[string]interface{}) error {
	entry := &domain.AuditEntry{
		Action:     action,
		EntityType: entityType,
		EntityID:   entityID,
		Timestamp:  time.Now().UTC(),
		Details:    details,
	}
	return l.repo.Save(ctx, entry)
}
