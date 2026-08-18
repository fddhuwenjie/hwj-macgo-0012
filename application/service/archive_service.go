package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/scheduler"
)

type ArchiveService struct {
	repos *repository.Repositories
	audit *audit.Logger
	sched *scheduler.Scheduler
	store domain.Store
}

func NewArchiveService(repos *repository.Repositories, auditLogger *audit.Logger, sched *scheduler.Scheduler, store domain.Store) *ArchiveService {
	return &ArchiveService{
		repos: repos,
		audit: auditLogger,
		sched: sched,
		store: store,
	}
}

// ReceiveEvent 接收事件，创建或加入批次
func (s *ArchiveService) ReceiveEvent(ctx context.Context, rawEvent string) (string, error) {
	var ev domain.Event
	ev.Raw = rawEvent
	// 解析字段
	var payload struct {
		SensorID       string  `json:"sensor_id"`
		Type           string  `json:"type"`
		Value          float64 `json:"value"`
		Timestamp      string  `json:"timestamp"`
		IdempotencyKey string  `json:"idempotency_key,omitempty"`
	}
	if err := json.Unmarshal([]byte(rawEvent), &payload); err != nil {
		return "", fmt.Errorf("parse event: %w", err)
	}
	ts, err := time.Parse(time.RFC3339, payload.Timestamp)
	if err != nil {
		return "", fmt.Errorf("invalid timestamp: %w", err)
	}
	event := domain.NewEvent(payload.SensorID, payload.Type, payload.Value, ts, payload.IdempotencyKey)

	// 幂等检查
	exists, err := s.repos.Event.ExistsByIdempotencyKey(ctx, event.IdempotencyKey)
	if err != nil {
		return "", err
	}
	if exists {
		return "", errors.New("idempotent request already processed")
	}

	// 去重检查
	dup, err := s.repos.Event.ExistsByDedupeKey(ctx, event.DedupeKey)
	if err != nil {
		return "", err
	}
	if dup {
		return "", errors.New("duplicate event")
	}

	// 查找规则
	rule, err := s.repos.Rule.GetLatestEnabled(ctx, "default")
	if err != nil {
		return "", err
	}

	// 查找当前活跃批次
	batches, err := s.repos.Batch.ListActive(ctx)
	if err != nil {
		return "", err
	}
	var target *domain.ArchiveBatch
	for _, b := range batches {
		if b.RuleID == rule.ID && b.RuleVersion == rule.Version {
			target = b
			break
		}
	}

	// 若当前批次已满足关闭条件，先密封再创建新批次接收事件。
	// 此步骤须在保存事件与开启事务之前完成：
	//   1. sealBatch 会开启独立事务，若与下方外层事务嵌套，
	//      会被存储层（仅允许单个活跃事务）拒绝为 "transaction already in progress"；
	//   2. 事件先落地后再递归，会被去重检查判为 "duplicate event" 而遗弃。
	if target != nil {
		// 检查容量
		if target.CurrentSize >= target.MaxSize {
			return "", domain.ErrBatchCapacityExceeded
		}
		// 检查窗口
		if time.Now().UTC().After(target.WindowDeadline) {
			// 过期则密封并创建新批次
			if err := s.sealBatch(ctx, target); err != nil {
				return "", err
			}
			// 递归创建新批次（旧批次已密封，不会再被 ListActive 命中）
			return s.ReceiveEvent(ctx, rawEvent)
		}
	}

	// 保存事件
	if err := s.repos.Event.Save(ctx, event); err != nil {
		return "", err
	}

	// 开启事务
	tx, err := s.store.BeginTx(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	if target == nil {
		// 创建新批次
		batch := &domain.ArchiveBatch{
			ID:             "",
			RuleID:         rule.ID,
			RuleVersion:    rule.Version,
			State:          domain.StateCollecting,
			StartTime:      time.Now().UTC(),
			CurrentSize:    1,
			MaxSize:        rule.MaxBatchSize,
			MinSize:        rule.MinBatchSize,
			Version:        0,
			CreatedAt:      time.Now().UTC(),
			UpdatedAt:      time.Now().UTC(),
			WindowDeadline: time.Now().UTC().Add(time.Duration(rule.WindowSeconds) * time.Second),
		}
		if err := s.repos.Batch.Create(ctx, batch); err != nil {
			return "", err
		}
		// 添加条目
		item := &domain.BatchItem{
			BatchID:   batch.ID,
			EventID:   event.ID,
			Index:     0,
			CreatedAt: time.Now().UTC(),
		}
		if err := s.repos.Batch.AddItem(ctx, item); err != nil {
			return "", err
		}
		// 审计
		if err := s.audit.Log(ctx, domain.AuditBatchCreated, "Batch", batch.ID, map[string]interface{}{"rule_id": rule.ID, "version": rule.Version}); err != nil {
			return "", err
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		return batch.ID, nil
	} else {
		// 添加条目（容量与窗口关闭条件已在上文校验）
		target.CurrentSize++
		target.UpdatedAt = time.Now().UTC()
		if err := s.repos.Batch.Update(ctx, target); err != nil {
			return "", err
		}
		item := &domain.BatchItem{
			BatchID:   target.ID,
			EventID:   event.ID,
			Index:     target.CurrentSize - 1,
			CreatedAt: time.Now().UTC(),
		}
		if err := s.repos.Batch.AddItem(ctx, item); err != nil {
			return "", err
		}
		// 审计
		if err := s.audit.Log(ctx, domain.AuditEventReceived, "Event", event.ID, map[string]interface{}{"batch_id": target.ID}); err != nil {
			return "", err
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		// 如果达到最大容量，自动密封
		if target.CurrentSize >= target.MaxSize {
			if err := s.sealBatch(ctx, target); err != nil {
				return target.ID, err
			}
		}
		return target.ID, nil
	}
}

// sealBatch 密封批次
func (s *ArchiveService) sealBatch(ctx context.Context, batch *domain.ArchiveBatch) error {
	// 校验是否可迁移到 Sealed（而非 Stored）：本方法只负责密封，
	// 跳过 Sealed 直达 Stored 属于非法跳态，须被拒绝。
	if !domain.CanTransition(batch.State, domain.StateSealed) {
		return domain.ErrBatchStateInvalid
	}
	if batch.CurrentSize < batch.MinSize {
		return domain.ErrBatchNotEnoughItems
	}
	// 事务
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

// QueryBatch 查询批次
func (s *ArchiveService) QueryBatch(ctx context.Context, id string) (*domain.ArchiveBatch, error) {
	return s.repos.Batch.GetByID(ctx, id)
}

// ListBatches 分页查询批次
func (s *ArchiveService) ListBatches(ctx context.Context, page, pageSize int, state *domain.BatchState) ([]*domain.ArchiveBatch, int, error) {
	return s.repos.Batch.ListAll(ctx, page, pageSize, state)
}

// CloseBatch 手动关闭批次
func (s *ArchiveService) CloseBatch(ctx context.Context, batchID string) error {
	batch, err := s.repos.Batch.GetByID(ctx, batchID)
	if err != nil {
		return err
	}
	return s.sealBatch(ctx, batch)
}

func timePtr(t time.Time) *time.Time {
	return &t
}
