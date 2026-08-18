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

func (q *QueryService) ListBatches(ctx context.Context, page, pageSize int, state *domain.BatchState) ([]*domain.ArchiveBatch, int, error) {
	return q.repos.Batch.ListAll(ctx, page, pageSize, state)
}

// 复合派生查询：获取批次及其条目事件
func (q *QueryService) GetBatchWithEvents(ctx context.Context, batchID string) (*domain.ArchiveBatch, []*domain.Event, error) {
	batch, err := q.repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		return nil, nil, err
	}
	events, err := q.repos.Event.ListByBatch(ctx, batchID)
	if err != nil {
		return nil, nil, err
	}
	return batch, events, nil
}
