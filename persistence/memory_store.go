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
	mu sync.RWMutex
	// snapshot is a deep copy of the parent store captured at BeginTx. It is
	// the authoritative rollback image: Rollback restores the parent to it,
	// undoing any writes applied directly to the parent (e.g. through the
	// repositories, which bypass the transaction buffer) during the tx.
	snapshot map[string]map[string]interface{}
	// writes/deletes buffer effects applied through the transaction itself.
	// They are flushed to the parent only on Commit, so uncommitted tx.Put
	// values stay invisible to the parent store.
	writes  map[string]map[string]interface{}
	deletes map[string]map[string]bool

	committed  bool
	rolledBack bool
	parent     *MemoryStore
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]map[string]interface{}),
	}
}

// Put stores an isolated copy of value, so the caller cannot mutate stored
// state by holding on to the pointer it passed in.
func (m *MemoryStore) Put(ctx context.Context, collection, key string, value interface{}) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data[collection] == nil {
		m.data[collection] = make(map[string]interface{})
	}
	m.data[collection][key] = domain.DeepCopyValue(value)
	return nil
}

// Get returns an isolated copy of the stored value, so callers cannot mutate
// stored state through the result they receive.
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
	return domain.DeepCopyValue(val), nil
}

func (m *MemoryStore) Delete(ctx context.Context, collection, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if coll, ok := m.data[collection]; ok {
		delete(coll, key)
	}
	return nil
}

// GetAll returns isolated copies of every stored value in the collection.
func (m *MemoryStore) GetAll(ctx context.Context, collection string) ([]interface{}, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	coll, ok := m.data[collection]
	if !ok {
		return []interface{}{}, nil
	}
	result := make([]interface{}, 0, len(coll))
	for _, v := range coll {
		result = append(result, domain.DeepCopyValue(v))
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

// Update hands updateFn an isolated copy of the current value and stores an
// isolated copy of its result, keeping the stored entity fenced from both.
func (m *MemoryStore) Update(ctx context.Context, collection, key string, updateFn func(old interface{}) (interface{}, error)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.data[collection] == nil {
		m.data[collection] = make(map[string]interface{})
	}
	old := domain.DeepCopyValue(m.data[collection][key])
	newVal, err := updateFn(old)
	if err != nil {
		return err
	}
	m.data[collection][key] = domain.DeepCopyValue(newVal)
	return nil
}

func (m *MemoryStore) BeginTx(ctx context.Context) (domain.Tx, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.transaction != nil && !m.transaction.committed && !m.transaction.rolledBack {
		return nil, errors.New("transaction already in progress")
	}
	tx := &memoryTx{
		snapshot: make(map[string]map[string]interface{}),
		writes:   make(map[string]map[string]interface{}),
		deletes:   make(map[string]map[string]bool),
		parent:    m,
	}
	// Deep-copy the parent so the snapshot is an independent rollback image:
	// in-place mutations of stored entities during the tx cannot reach it, and
	// restoring the parent from it fully undoes the tx.
	for coll, items := range m.data {
		snap := make(map[string]interface{}, len(items))
		for k, v := range items {
			snap[k] = domain.DeepCopyValue(v)
		}
		tx.snapshot[coll] = snap
	}
	m.transaction = tx
	return tx, nil
}

func (tx *memoryTx) Put(ctx context.Context, collection, key string, value interface{}) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction closed")
	}
	if tx.writes[collection] == nil {
		tx.writes[collection] = make(map[string]interface{})
	}
	tx.writes[collection][key] = domain.DeepCopyValue(value)
	// A put supersedes any pending delete for the same key.
	if tx.deletes[collection] != nil {
		delete(tx.deletes[collection], key)
	}
	return nil
}

func (tx *memoryTx) Get(ctx context.Context, collection, key string) (interface{}, error) {
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	if tx.committed || tx.rolledBack {
		return nil, errors.New("transaction closed")
	}
	if tx.deletes[collection] != nil && tx.deletes[collection][key] {
		return nil, nil
	}
	if tx.writes[collection] != nil {
		if v, ok := tx.writes[collection][key]; ok {
			return domain.DeepCopyValue(v), nil
		}
	}
	if tx.snapshot[collection] != nil {
		if v, ok := tx.snapshot[collection][key]; ok {
			return domain.DeepCopyValue(v), nil
		}
	}
	return nil, nil
}

func (tx *memoryTx) Delete(ctx context.Context, collection, key string) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction closed")
	}
	if tx.deletes[collection] == nil {
		tx.deletes[collection] = make(map[string]bool)
	}
	tx.deletes[collection][key] = true
	if tx.writes[collection] != nil {
		delete(tx.writes[collection], key)
	}
	return nil
}

// Commit flushes only the writes/deletes buffered through the transaction to
// the parent. Keys written directly to the parent (outside the tx) are left
// untouched, so a successful direct write is not clobbered by the stale
// snapshot.
func (tx *memoryTx) Commit() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction already closed")
	}
	tx.parent.mu.Lock()
	defer tx.parent.mu.Unlock()
	for coll, items := range tx.writes {
		if tx.parent.data[coll] == nil {
			tx.parent.data[coll] = make(map[string]interface{})
		}
		for k, v := range items {
			tx.parent.data[coll][k] = domain.DeepCopyValue(v)
		}
	}
	for coll, keys := range tx.deletes {
		if tx.parent.data[coll] != nil {
			for k := range keys {
				delete(tx.parent.data[coll], k)
			}
		}
	}
	tx.committed = true
	tx.parent.transaction = nil
	return nil
}

// Rollback restores the parent store to the snapshot captured at BeginTx,
// fully undoing every change made during the transaction — including writes
// applied directly to the parent through the repositories, which bypass the
// transaction buffer. This is what makes a failed recovery roll back
// completely instead of leaking State/Version/EndTime through.
func (tx *memoryTx) Rollback() error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.committed || tx.rolledBack {
		return errors.New("transaction already closed")
	}
	tx.parent.mu.Lock()
	defer tx.parent.mu.Unlock()
	tx.parent.data = make(map[string]map[string]interface{}, len(tx.snapshot))
	for coll, items := range tx.snapshot {
		restored := make(map[string]interface{}, len(items))
		for k, v := range items {
			restored[k] = domain.DeepCopyValue(v)
		}
		tx.parent.data[coll] = restored
	}
	tx.rolledBack = true
	tx.parent.transaction = nil
	return nil
}
