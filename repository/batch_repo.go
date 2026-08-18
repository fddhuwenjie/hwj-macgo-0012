package repository

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

const (
	batchCollection      = "batches"
	batchItemsCollection = "batch_items"
)

type BatchRepository struct {
	store domain.Store
	idGen domain.IDGenerator
	mu    sync.RWMutex
}

func NewBatchRepository(store domain.Store, idGen domain.IDGenerator) *BatchRepository {
	return &BatchRepository{store: store, idGen: idGen}
}

func (r *BatchRepository) Create(ctx context.Context, batch *domain.ArchiveBatch) error {
	if batch.ID == "" {
		batch.ID = r.idGen.Generate()
	}
	return r.store.Put(ctx, batchCollection, batch.ID, batch)
}

func (r *BatchRepository) Update(ctx context.Context, batch *domain.ArchiveBatch) error {
	return r.store.Put(ctx, batchCollection, batch.ID, batch)
}

func (r *BatchRepository) UpdateWithVersion(ctx context.Context, batch *domain.ArchiveBatch, expectedVersion int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	val, err := r.store.Get(ctx, batchCollection, batch.ID)
	if err != nil {
		return err
	}
	if val == nil {
		return domain.ErrBatchNotFound
	}
	current, ok := val.(*domain.ArchiveBatch)
	if !ok {
		return errors.New("invalid batch type")
	}
	if current.Version != expectedVersion {
		return domain.ErrOptimisticLock
	}
	batch.Version = expectedVersion + 1
	return r.store.Put(ctx, batchCollection, batch.ID, batch)
}

func (r *BatchRepository) GetByID(ctx context.Context, id string) (*domain.ArchiveBatch, error) {
	val, err := r.store.Get(ctx, batchCollection, id)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, domain.ErrBatchNotFound
	}
	batch, ok := val.(*domain.ArchiveBatch)
	if !ok {
		return nil, errors.New("invalid batch data")
	}
	return batch, nil
}

func (r *BatchRepository) ListActive(ctx context.Context) ([]*domain.ArchiveBatch, error) {
	return r.ListByState(ctx, domain.StateCollecting)
}

func (r *BatchRepository) ListByState(ctx context.Context, state domain.BatchState) ([]*domain.ArchiveBatch, error) {
	all, err := r.store.GetAll(ctx, batchCollection)
	if err != nil {
		return nil, err
	}
	var result []*domain.ArchiveBatch
	for _, v := range all {
		batch, ok := v.(*domain.ArchiveBatch)
		if !ok {
			continue
		}
		if batch.State == state {
			result = append(result, batch)
		}
	}
	return result, nil
}

func (r *BatchRepository) ListAll(ctx context.Context, page, pageSize int, state *domain.BatchState) ([]*domain.ArchiveBatch, int, error) {
	all, err := r.store.GetAll(ctx, batchCollection)
	if err != nil {
		return nil, 0, err
	}
	filtered := make([]*domain.ArchiveBatch, 0, len(all))
	for _, v := range all {
		batch, ok := v.(*domain.ArchiveBatch)
		if !ok || batch == nil {
			continue
		}
		if state != nil && batch.State != *state {
			continue
		}
		// 深拷贝：分页结果与仓储内部对象隔离，调用方对返回对象的修改不会回写存储
		clone := new(domain.ArchiveBatch)
		if err := domain.DeepCopy(batch, clone); err != nil {
			return nil, 0, err
		}
		filtered = append(filtered, clone)
	}
	// 确定性全序：先按创建时间倒序，相同时间以 ID 升序作决胜键。
	// 用 SliceStable 且 ID 唯一，不依赖 map 迭代的随机顺序，保证跨页连续、每次结果一致。
	sort.SliceStable(filtered, func(i, j int) bool {
		if !filtered[i].CreatedAt.Equal(filtered[j].CreatedAt) {
			return filtered[i].CreatedAt.After(filtered[j].CreatedAt)
		}
		return filtered[i].ID < filtered[j].ID
	})
	total := len(filtered)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 10
	}
	start := (page - 1) * pageSize
	if start >= total {
		return []*domain.ArchiveBatch{}, total, nil
	}
	end := start + pageSize
	if end > total {
		end = total
	}
	return filtered[start:end], total, nil
}

func (r *BatchRepository) AddItem(ctx context.Context, item *domain.BatchItem) error {
	if item.ID == "" {
		item.ID = r.idGen.Generate()
	}
	return r.store.Put(ctx, batchItemsCollection, item.ID, item)
}

func (r *BatchRepository) GetItems(ctx context.Context, batchID string) ([]*domain.BatchItem, error) {
	all, err := r.store.GetAll(ctx, batchItemsCollection)
	if err != nil {
		return nil, err
	}
	var result []*domain.BatchItem
	for _, v := range all {
		item, ok := v.(*domain.BatchItem)
		if !ok {
			continue
		}
		if item.BatchID == batchID {
			result = append(result, item)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].Index < result[j].Index
	})
	return result, nil
}
