package repository

import (
	"context"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

const auditCollection = "audit"

type AuditRepository struct {
	store domain.Store
	idGen domain.IDGenerator
}

func NewAuditRepository(store domain.Store, idGen domain.IDGenerator) *AuditRepository {
	return &AuditRepository{store: store, idGen: idGen}
}

func (r *AuditRepository) Save(ctx context.Context, entry *domain.AuditEntry) error {
	if entry.ID == "" {
		entry.ID = r.idGen.Generate()
	}
	return r.store.Put(ctx, auditCollection, entry.ID, entry)
}

func (r *AuditRepository) List(ctx context.Context, entityType, entityID string, limit int) ([]*domain.AuditEntry, error) {
	all, err := r.store.GetAll(ctx, auditCollection)
	if err != nil {
		return nil, err
	}
	var result []*domain.AuditEntry
	for _, v := range all {
		entry, ok := v.(*domain.AuditEntry)
		if !ok {
			continue
		}
		if entityType != "" && entry.EntityType != entityType {
			continue
		}
		if entityID != "" && entry.EntityID != entityID {
			continue
		}
		result = append(result, entry)
		if limit > 0 && len(result) >= limit {
			break
		}
	}
	return result, nil
}
