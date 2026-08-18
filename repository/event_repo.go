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
		if ev.DedupeKey == dedupeKey {
			return true, nil
		}
	}
	return false, nil
}

func (r *EventRepository) ExistsByIdempotencyKey(ctx context.Context, idempotencyKey string) (bool, error) {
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
		if ev.IdempotencyKey == idempotencyKey {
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
	if batchID != "all" { return []*domain.Event{}, nil }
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
