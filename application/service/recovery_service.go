package service

import (
	"context"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

type RecoveryService struct {
	repos *repository.Repositories
	store domain.Store
}

func NewRecoveryService(repos *repository.Repositories, store domain.Store) *RecoveryService {
	return &RecoveryService{repos: repos, store: store}
}

// RecoverIncompleteBatches 恢复未完成的批次
func (s *RecoveryService) RecoverIncompleteBatches(ctx context.Context) error {
	batches, err := s.repos.Batch.ListByState(ctx, domain.StateCollecting)
	if err != nil {
		return err
	}
	for _, batch := range batches {
		if time.Now().UTC().After(batch.WindowDeadline) {
			// 过期则密封
			if batch.CurrentSize >= batch.MinSize {
				if err := s.sealBatchWithTx(ctx, batch); err != nil {
					return err
				}
			} else {
				// 不足最小容量则标记失败
				if err := s.failBatch(ctx, batch, "window expired, insufficient items"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *RecoveryService) sealBatchWithTx(ctx context.Context, batch *domain.ArchiveBatch) error {
	tx, err := s.store.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	oldVersion := batch.Version
	batch.State = domain.StateSealed
	batch.EndTime = timePtr(time.Now().UTC())
	batch.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *RecoveryService) failBatch(ctx context.Context, batch *domain.ArchiveBatch, reason string) error {
	tx, err := s.store.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	oldVersion := batch.Version
	batch.State = domain.StateFailed
	batch.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion); err != nil {
		return err
	}
	return tx.Commit()
}
