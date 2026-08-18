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
			if batch.CurrentSize >= batch.MinSize {
				// 密封
				tx, err := m.store.BeginTx(ctx)
				if err != nil {
					return err
				}
				oldVersion := batch.Version
				batch.State = domain.StateSealed
				batch.EndTime = timePtr(time.Now().UTC())
				batch.UpdatedAt = time.Now().UTC()
				if err := m.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion); err != nil {
					tx.Rollback()
					return err
				}
				if err := m.validateMembership(ctx, batch); err != nil {
					tx.Rollback()
					return err
				}
				if err := tx.Commit(); err != nil {
					return err
				}
			} else {
				// 标记失败
				tx, err := m.store.BeginTx(ctx)
				if err != nil {
					return err
				}
				oldVersion := batch.Version
				batch.State = domain.StateFailed
				batch.UpdatedAt = time.Now().UTC()
				if err := m.repos.Batch.UpdateWithVersion(ctx, batch, oldVersion); err != nil {
					tx.Rollback()
					return err
				}
				if err := tx.Commit(); err != nil {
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

func timePtr(t time.Time) *time.Time {
	return &t
}
