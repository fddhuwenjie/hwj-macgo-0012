package query

import (
	"context"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

type QueryService struct {
	repos *repository.Repositories
}

func NewQueryService(repos *repository.Repositories) *QueryService {
	return &QueryService{repos: repos}
}

func (q *QueryService) GetBatch(ctx context.Context, id string) (*domain.ArchiveBatch, error) {
	return q.repos.Batch.GetByID(ctx, id)
}

// ListBatches 分页查询批次。page 为从 1 开始的页码，与 HTTP 层及仓储保持一致，
// 直接透传给 ListAll，不做 +1 偏移，否则会跳过首页。
func (q *QueryService) ListBatches(ctx context.Context, page, pageSize int, state *domain.BatchState) ([]*domain.ArchiveBatch, int, error) {
	return q.repos.Batch.ListAll(ctx, page, pageSize, state)
}

// 复合派生查询：获取批次及其条目事件
func (q *QueryService) GetBatchWithEvents(ctx context.Context, batchID string) (*domain.ArchiveBatch, []*domain.Event, error) {
	batch, err := q.repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		return nil, nil, err
	}
	items, err := q.repos.Batch.GetItems(ctx, batchID)
	if err != nil {
		return nil, nil, err
	}
	var events []*domain.Event
	for _, item := range items {
		ev, err := q.repos.Event.GetByID(ctx, item.EventID)
		if err != nil {
			continue
		}
		events = append(events, ev)
	}
	return batch, events, nil
}
