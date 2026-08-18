package recovery

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

var ErrRecoveryInvariant = errors.New("recovery batch membership mismatch")

type Manager struct {
	store domain.Store
	repos *repository.Repositories
}

func NewManager(store domain.Store) *Manager {
	repos := repository.NewRepositories(store)
	return &Manager{store: store, repos: repos}
}

func (m *Manager) Recover(ctx context.Context) error {
	log.Println("starting recovery...")
	// 恢复未完成的批次
	batches, err := m.repos.Batch.ListByState(ctx, domain.StateCollecting)
	if err != nil {
		return err
	}
	for _, batch := range batches {
		if time.Now().UTC().After(batch.WindowDeadline) {
			if err := m.validateMembership(ctx, batch); err != nil {
				return err
			}
			if batch.CurrentSize >= batch.MinSize {
				if err := m.persistRecoveryState(ctx, batch, domain.StateSealed); err != nil {
					return err
				}
			} else {
				if err := m.persistRecoveryState(ctx, batch, domain.StateFailed); err != nil {
					return err
				}
			}
		}
	}
	log.Println("recovery completed")
	return nil
}

func (m *Manager) validateMembership(ctx context.Context, batch *domain.ArchiveBatch) error {
	items, err := m.repos.Batch.GetItems(ctx, batch.ID)
	if err != nil {
		return err
	}
	if len(items) > 0 && len(items) != batch.CurrentSize {
		return fmt.Errorf("%w: batch %s has size %d but %d items", ErrRecoveryInvariant, batch.ID, batch.CurrentSize, len(items))
	}
	return nil
}

func (m *Manager) persistRecoveryState(ctx context.Context, batch *domain.ArchiveBatch, state domain.BatchState) error {
	tx, err := m.store.BeginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	value, err := tx.Get(ctx, "batches", batch.ID)
	if err != nil {
		return err
	}
	current, ok := value.(*domain.ArchiveBatch)
	if !ok || current == nil {
		return domain.ErrBatchNotFound
	}
	if current.Version != batch.Version {
		return domain.ErrOptimisticLock
	}
	now := time.Now().UTC()
	current.State = state
	current.UpdatedAt = now
	current.Version++
	if state == domain.StateSealed {
		current.EndTime = timePtr(now)
	}
	if err := tx.Put(ctx, "batches", current.ID, current); err != nil {
		return err
	}
	return tx.Commit()
}

func timePtr(t time.Time) *time.Time {
	return &t
}
