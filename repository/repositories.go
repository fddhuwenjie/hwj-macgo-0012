package repository

import (
	"github.com/benzhi/rule-driven-event-archive/domain"
)

// Repositories 聚合所有仓储
type Repositories struct {
	Event  domain.EventRepository
	Batch  domain.BatchRepository
	Rule   domain.RuleRepository
	Audit  domain.AuditRepository
}

func NewRepositories(store domain.Store) *Repositories {
	idGen := domain.NewUUIDGenerator()
	return &Repositories{
		Event:  NewEventRepository(store, idGen),
		Batch:  NewBatchRepository(store, idGen),
		Rule:   NewRuleRepository(store, idGen),
		Audit:  NewAuditRepository(store, idGen),
	}
}
