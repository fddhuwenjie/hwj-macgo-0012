package service

import (
	"context"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/audit"
)

type CompressionService struct {
	repos *repository.Repositories
	audit *audit.Logger
	store domain.Store
}

func NewCompressionService(repos *repository.Repositories, auditLogger *audit.Logger, store domain.Store) *CompressionService {
	return &CompressionService{repos: repos, audit: auditLogger, store: store}
}

// CompressBatch 压缩已密封批次
func (s *CompressionService) CompressBatch(ctx context.Context, batchID string) error {
	batch, err := s.repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		return err
	}
	if batch.State != domain.StateSealed {
		return domain.ErrBatchStateInvalid
	}
	// 模拟压缩过程
	time.Sleep(50 * time.Millisecond)
	// 事务更新状态
	tx, err := s.store.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	oldVersion := batch.Version
	batch.State = domain.StateCompressing
	batch.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion); err != nil {
		return err
	}
	if err := s.audit.Log(ctx, domain.AuditBatchCompressed, "Batch", batch.ID, nil); err != nil {
		return err
	}
	// 压缩完成直接标记为Stored（简化）
	batch.State = domain.StateStored
	batch.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion+1); err != nil {
		return err
	}
	if err := s.audit.Log(ctx, domain.AuditBatchStored, "Batch", batch.ID, nil); err != nil {
		return err
	}
	return tx.Commit()
}
