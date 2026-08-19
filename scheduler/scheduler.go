package scheduler

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
)

type Scheduler struct {
	repos   *repository.Repositories
	store   domain.Store
	audit   *audit.Logger
	mu      sync.Mutex
	stopCh  chan struct{}
	tickers []*time.Ticker
}

func NewScheduler(repos *repository.Repositories, store domain.Store, auditLogger *audit.Logger) *Scheduler {
	return &Scheduler{
		repos:  repos,
		store:  store,
		audit:  auditLogger,
		stopCh: make(chan struct{}),
	}
}

// Start 启动后台任务
func (s *Scheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if len(s.tickers) > 0 {
		s.mu.Unlock()
		return
	}
	// 窗口截止检查
	t1 := time.NewTicker(1 * time.Second)
	// 压缩任务
	t2 := time.NewTicker(2 * time.Second)
	// 失败重试
	t3 := time.NewTicker(5 * time.Second)
	s.tickers = []*time.Ticker{t1, t2, t3}
	s.mu.Unlock()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			case <-t1.C:
				s.checkWindowDeadlines(ctx)
			case <-t2.C:
				s.compressSealedBatches(ctx)
			case <-t3.C:
				s.retryFailedBatches(ctx)
			}
		}
	}()
}

func (s *Scheduler) Stop() {
	close(s.stopCh)
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.tickers {
		t.Stop()
	}
	s.tickers = nil
}

func (s *Scheduler) checkWindowDeadlines(ctx context.Context) {
	batches, err := s.repos.Batch.ListByState(ctx, domain.StateCollecting)
	if err != nil {
		log.Printf("scheduler: list collecting batches error: %v", err)
		return
	}
	now := time.Now().UTC()
	for _, batch := range batches {
		if now.After(batch.WindowDeadline) {
			// 事务密封或失败
			if batch.CurrentSize >= batch.MinSize {
				if err := s.sealBatchWithRetry(ctx, batch); err != nil {
					log.Printf("scheduler: seal batch %s error: %v", batch.ID, err)
				}
			} else {
				if err := s.failBatch(ctx, batch); err != nil {
					log.Printf("scheduler: fail batch %s error: %v", batch.ID, err)
				}
			}
		}
	}
}

func (s *Scheduler) compressSealedBatches(ctx context.Context) {
	batches, err := s.repos.Batch.ListByState(ctx, domain.StateSealed)
	if err != nil {
		log.Printf("scheduler: list sealed batches error: %v", err)
		return
	}
	for _, batch := range batches {
		go func(b *domain.ArchiveBatch) {
			if err := s.compressBatch(ctx, b.ID); err != nil {
				log.Printf("scheduler: compress batch %s error: %v", b.ID, err)
			}
		}(batch)
	}
}

func (s *Scheduler) retryFailedBatches(ctx context.Context) {
	batches, err := s.repos.Batch.ListByState(ctx, domain.StateFailed)
	if err != nil {
		log.Printf("scheduler: list failed batches error: %v", err)
		return
	}
	for _, batch := range batches {
		// 简单重试：将失败批次重新置为 Collecting？实际应有退避，这里简化
		// 跳过
		_ = batch
	}
}

func (s *Scheduler) sealBatchWithRetry(ctx context.Context, batch *domain.ArchiveBatch) error {
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		if err := s.sealBatch(ctx, batch); err != nil {
			if i == maxRetries-1 {
				return err
			}
			time.Sleep(time.Duration(100*(i+1)) * time.Millisecond)
			continue
		}
		return nil
	}
	return nil
}

func (s *Scheduler) sealBatch(ctx context.Context, batch *domain.ArchiveBatch) error {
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
	if err := s.audit.Log(ctx, domain.AuditBatchSealed, "Batch", batch.ID, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Scheduler) failBatch(ctx context.Context, batch *domain.ArchiveBatch) error {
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

func (s *Scheduler) compressBatch(ctx context.Context, batchID string) error {
	stored, err := s.repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		return err
	}
	// 深拷贝快照进行隔离，避免在途修改共享指针引发数据竞争
	batch := &domain.ArchiveBatch{}
	if err := domain.DeepCopy(stored, batch); err != nil {
		return err
	}
	if batch.State != domain.StateSealed {
		return domain.ErrBatchStateInvalid
	}
	if !domain.CanTransition(batch.State, domain.StateCompressing) {
		return domain.ErrBatchStateInvalid
	}
	// 模拟压缩
	time.Sleep(100 * time.Millisecond)
	// 进入 Compressing
	batch.State = domain.StateCompressing
	batch.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, batch, batch.Version); err != nil {
		return err
	}
	if err := s.audit.Log(ctx, domain.AuditBatchCompressed, "Batch", batch.ID, nil); err != nil {
		return err
	}
	// 进入 Stored：基于已持久化快照重新构造新批次，避免修改仍在存储中的指针
	next := &domain.ArchiveBatch{}
	if err := domain.DeepCopy(batch, next); err != nil {
		return err
	}
	if !domain.CanTransition(next.State, domain.StateStored) {
		return domain.ErrBatchStateInvalid
	}
	next.State = domain.StateStored
	next.UpdatedAt = time.Now().UTC()
	if err := s.repos.Batch.UpdateWithVersion(ctx, next, next.Version); err != nil {
		return err
	}
	if err := s.audit.Log(ctx, domain.AuditBatchStored, "Batch", next.ID, nil); err != nil {
		return err
	}
	return nil
}

func timePtr(t time.Time) *time.Time {
	return &t
}
