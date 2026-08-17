package service

import (
	"github.com/benzhi/rule-driven-event-archive/domain"
)

// ValidateBatchTransition 验证批次状态迁移并返回错误
func ValidateBatchTransition(from, to domain.BatchState) error {
	if !domain.CanTransition(from, to) {
		return domain.ErrBatchStateInvalid
	}
	return nil
}
