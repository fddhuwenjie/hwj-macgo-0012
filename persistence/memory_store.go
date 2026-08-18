package persistence

import (
	"context"
	"errors"
	"sync"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

// MemoryStore 内存存储实现，支持事务模拟
type MemoryStore struct {
	mu          sync.RWMutex
	data        map[string]map[string]interface{}
	transaction *memoryTx
}

type memoryTx struct {
	mu         sync.RWMutex
	data       map[string]map[string]interface{}
	dirty      map[string]map[string]struct{}
	committed  bool
	rolledBack bool
	parent     *MemoryStore
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]map[string]interface{}),
	}
}

func cloneStoredValue(value interface{}) (interface{}, error) {
	if value == nil {
		return nil, nil
	}
	var target interface{}
	switch value.(type) {
	case *domain.ArchiveBatch:
		target = &domain.ArchiveBatch{}
	case *domain.BatchItem:
		target = &domain.BatchItem{}
	case *domain.Rule:
		target = &domain.Rule{}
	case *domain.RuleVersion:
		target = &domain.RuleVersion{}
	case *domain.AuditEntry:
		target = &domain.AuditEntry{}
	default:
		return value, nil
	}
	if err := domain.DeepCopy(value, target); err != nil {
		return nil, err
	}
	return target, nil
}

func (m *MemoryStore) Put(ctx context.Context, collection, key string, value interface{}) error {
	copy, err := cloneStoredValue(value)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data[collection] == nil {
		m.data[collection] = make(map[string]interface{})
	}
	m.data[collection][key] = copy
	return nil
}

func (m *MemoryStore) Get(ctx context.Context, collection, key string) (interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	coll, ok := m.data[collection]
	if !ok {
		return nil, nil
	}
	val, ok := coll[key]
	if !ok {
		return nil, nil
	}
	return cloneStoredValue(val)
}

func (m *MemoryStore) Delete(ctx context.Context, collection, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if coll, ok := m.data[collection]; ok {
		delete(coll, key)
	}
	return nil
}

func (m *MemoryStore) GetAll(ctx context.Context, collection string) ([]interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	coll, ok := m.data[collection]
	if !ok {
		return []interface{}{}, nil
	}
	result := make([]interface{}, 0, len(coll))
	for _, v := range coll {
		copy, err := cloneStoredValue(v)
		if err != nil {
			return nil, err
		}
		result = append(result, copy)
	}
	return result, nil
}

// Save implements the audit repository contract for the in-memory runtime.
func (m *MemoryStore) Save(ctx context.Context, entry *domain.AuditEntry) error {
	if entry == nil || entry.ID == "" {
		return errors.New("audit entry id is required")
	}
	return m.Put(ctx, "audit", entry.ID, entry)
}

// List implements the audit repository contract for the in-memory runtime.
func (m *MemoryStore) List(ctx context.Context, entityType, entityID string, limit int) ([]*domain.AuditEntry, error) {
	values, err := m.GetAll(ctx, "audit")
	if err != nil {
		return nil, err
	}
	result := make([]*domain.AuditEntry, 0, len(values))
	for _, value := range values {
		entry, ok := value.(*domain.AuditEntry)
		if !ok || entry == nil {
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

func (m *MemoryStore) Update(ctx context.Context, collection, key string, updateFn func(old interface{}) (interface{}, error)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data[collection] == nil {
		m.data[collection] = make(map[string]interface{})
	}
	old, err := cloneStoredValue(m.data[collection][key])
	if err != nil {
		return err
	}
	newVal, err := updateFn(old)
	if err != nil {
		return err
	}
	copy, err := cloneStoredValue(newVal)
	if err != nil {
		return err
	}
	m.data[collection][key] = copy
	return nil
}

func (m *MemoryStore) BeginTx(ctx context.Context) (domain.Tx, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.transaction != nil && !m.transaction.committed && !m.transaction.rolledBack {
		return nil, errors.New("transaction already in progress")
	}
	tx := &memoryTx{
		data:   make(map[string]map[string]interface{}),
		dirty:  make(map[string]map[string]struct{}),
		parent: m,
	}
	// 复制当前数据快照
	for coll, items := range m.data {
		tx.data[coll] = make(map[string]interface{})
		for k, v := range items {
			copy, err := cloneStoredValue(v)
			if err != nil {
				return nil, err
			}
			tx.data[coll][k] = copy
		}
	}
	m.transaction = tx
	return tx, nil
}

func (tx *memoryTx) Put(ctx context.Context, collection, key string, value interface{}) error {
	copy, err := cloneStoredValue(value)
	if err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction closed")
	}
	if tx.data[collection] == nil {
		tx.data[collection] = make(map[string]interface{})
	}
	tx.data[collection][key] = copy
	if tx.dirty[collection] == nil {
		tx.dirty[collection] = make(map[string]struct{})
	}
	tx.dirty[collection][key] = struct{}{}
	return nil
}

func (tx *memoryTx) Get(ctx context.Context, collection, key string) (interface{}, error) {
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	coll, ok := tx.data[collection]
	if !ok {
		return nil, nil
	}
	val, ok := coll[key]
	if !ok {
		return nil, nil
	}
	return cloneStoredValue(val)
}

func (tx *memoryTx) Delete(ctx context.Context, collection, key string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction closed")
	}
	if coll, ok := tx.data[collection]; ok {
		delete(coll, key)
	}
	if tx.dirty[collection] == nil {
		tx.dirty[collection] = make(map[string]struct{})
	}
	tx.dirty[collection][key] = struct{}{}
	return nil
}

func (tx *memoryTx) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction already closed")
	}
	// 将事务数据写回父存储
	tx.parent.mu.Lock()
	defer tx.parent.mu.Unlock()
	for coll, keys := range tx.dirty {
		if tx.parent.data[coll] == nil {
			tx.parent.data[coll] = make(map[string]interface{})
		}
		for k := range keys {
			v, exists := tx.data[coll][k]
			if !exists {
				delete(tx.parent.data[coll], k)
				continue
			}
			copy, err := cloneStoredValue(v)
			if err != nil {
				return err
			}
			tx.parent.data[coll][k] = copy
		}
	}
	tx.committed = true
	tx.parent.transaction = nil
	return nil
}

func (tx *memoryTx) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction already closed")
	}
	tx.rolledBack = true
	tx.parent.transaction = nil
	return nil
}
