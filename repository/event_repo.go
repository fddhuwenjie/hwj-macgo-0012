package repository

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

const eventCollection = "events"

type EventRepository struct {
	store domain.Store
	idGen domain.IDGenerator
}

func NewEventRepository(store domain.Store, idGen domain.IDGenerator) *EventRepository {
	return &EventRepository{store: store, idGen: idGen}
}

func (r *EventRepository) Save(ctx context.Context, event *domain.Event) error {
	if event.ID == "" {
		event.ID = r.idGen.Generate()
	}
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return r.store.Put(ctx, eventCollection, event.ID, string(data))
}

func (r *EventRepository) ExistsByDedupeKey(ctx context.Context, dedupeKey string) (bool, error) {
	all, err := r.store.GetAll(ctx, eventCollection)
	if err != nil {
		return false, err
	}
	for _, v := range all {
		str, ok := v.(string)
		if !ok {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(str), &ev); err != nil {
			continue
		}
		// 比对去重键本身，而不是幂等键：未携带调用键的重放事件
		// 其 IdempotencyKey 为空，原先误比幂等键会让这类重放漏过去重。
		if ev.DedupeKey == dedupeKey {
			return true, nil
		}
	}
	return false, nil
}

func (r *EventRepository) ExistsByIdempotencyKey(ctx context.Context, idempotencyKey string) (bool, error) {
	// idempotencyKey 为调用方键的作用域形式（Event.ScopedIdempotencyKey）。
	// 调用方未传键时作用域键为空，跳过幂等检查，改由 DedupeKey 兜底。
	if idempotencyKey == "" {
		return false, nil
	}
	all, err := r.store.GetAll(ctx, eventCollection)
	if err != nil {
		return false, err
	}
	for _, v := range all {
		str, ok := v.(string)
		if !ok {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(str), &ev); err != nil {
			continue
		}
		// 两侧都用作用域键比对，使同类型重试命中、不同类型互不冲突。
		if ev.ScopedIdempotencyKey() == idempotencyKey {
			return true, nil
		}
	}
	return false, nil
}

func (r *EventRepository) GetByID(ctx context.Context, id string) (*domain.Event, error) {
	val, err := r.store.Get(ctx, eventCollection, id)
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, errors.New("event not found")
	}
	str, ok := val.(string)
	if !ok {
		return nil, errors.New("invalid event data")
	}
	var ev domain.Event
	if err := json.Unmarshal([]byte(str), &ev); err != nil {
		return nil, err
	}
	return &ev, nil
}

func (r *EventRepository) ListByBatch(ctx context.Context, batchID string) ([]*domain.Event, error) {
	all, err := r.store.GetAll(ctx, eventCollection)
	if err != nil {
		return nil, err
	}
	var result []*domain.Event
	for _, v := range all {
		str, ok := v.(string)
		if !ok {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(str), &ev); err != nil {
			continue
		}
		// 需要通过 batch items 关联，这里简化处理，实际由服务层提供
		_ = batchID
		result = append(result, &ev)
	}
	return result, nil
}
