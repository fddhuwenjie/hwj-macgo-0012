package service

import (
	"github.com/benzhi/rule-driven-event-archive/domain"
)

// CloneBatch 深拷贝批次，确保隔离
func CloneBatch(src *domain.ArchiveBatch) (*domain.ArchiveBatch, error) {
	var dst domain.ArchiveBatch
	if err := domain.DeepCopy(src, &dst); err != nil {
		return nil, err
	}
	return &dst, nil
}
