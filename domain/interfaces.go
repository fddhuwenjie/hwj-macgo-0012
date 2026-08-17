package domain

import (
	"context"
	"time"
)

// EventRepository 事件仓储接口
type EventRepository interface {
	Save(ctx context.Context, event *Event) error
	ExistsByDedupeKey(ctx context.Context, dedupeKey string) (bool, error)
	ExistsByIdempotencyKey(ctx context.Context, idempotencyKey string) (bool, error)
	GetByID(ctx context.Context, id string) (*Event, error)
	ListByBatch(ctx context.Context, batchID string) ([]*Event, error)
}

// BatchRepository 批次仓储接口
type BatchRepository interface {
	Create(ctx context.Context, batch *ArchiveBatch) error
	Update(ctx context.Context, batch *ArchiveBatch) error
	UpdateWithVersion(ctx context.Context, batch *ArchiveBatch, expectedVersion int) error
	GetByID(ctx context.Context, id string) (*ArchiveBatch, error)
	ListActive(ctx context.Context) ([]*ArchiveBatch, error)
	ListByState(ctx context.Context, state BatchState) ([]*ArchiveBatch, error)
	ListAll(ctx context.Context, page, pageSize int, state *BatchState) ([]*ArchiveBatch, int, error)
	AddItem(ctx context.Context, item *BatchItem) error
	GetItems(ctx context.Context, batchID string) ([]*BatchItem, error)
}

// RuleRepository 规则仓储接口
type RuleRepository interface {
	GetLatestEnabled(ctx context.Context, name string) (*Rule, error)
	GetVersion(ctx context.Context, ruleID string, version int) (*RuleVersion, error)
}

// AuditRepository 审计仓储接口
type AuditRepository interface {
	Save(ctx context.Context, entry *AuditEntry) error
	List(ctx context.Context, entityType, entityID string, limit int) ([]*AuditEntry, error)
}

// Store 底层持久化存储接口（简单 KV + 索引）
type Store interface {
	Put(ctx context.Context, collection, key string, value interface{}) error
	Get(ctx context.Context, collection, key string) (interface{}, error)
	Delete(ctx context.Context, collection, key string) error
	GetAll(ctx context.Context, collection string) ([]interface{}, error)
	Update(ctx context.Context, collection, key string, updateFn func(old interface{}) (interface{}, error)) error
	BeginTx(ctx context.Context) (Tx, error)
}

// Tx 事务接口
type Tx interface {
	Put(ctx context.Context, collection, key string, value interface{}) error
	Get(ctx context.Context, collection, key string) (interface{}, error)
	Delete(ctx context.Context, collection, key string) error
	Commit() error
	Rollback() error
}

// IDGenerator ID生成器
type IDGenerator interface {
	Generate() string
}

// Clock 时钟接口
type Clock interface {
	Now() time.Time
}
