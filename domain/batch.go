package domain

import (
	"errors"
	"time"
)

// BatchState 批次状态
type BatchState string

const (
	StatePending       BatchState = "Pending"
	StateCollecting    BatchState = "Collecting"
	StateSealed        BatchState = "Sealed"
	StateCompressing   BatchState = "Compressing"
	StateStored        BatchState = "Stored"
	StatePurged        BatchState = "Purged"
	StateFailed        BatchState = "Failed"
	StateTerminated    BatchState = "Terminated"
)

// ArchiveBatch 归档批次
type ArchiveBatch struct {
	ID             string     `json:"id"`
	RuleID         string     `json:"rule_id"`
	RuleVersion    int        `json:"rule_version"`
	State          BatchState `json:"state"`
	StartTime      time.Time  `json:"start_time"`
	EndTime        *time.Time `json:"end_time,omitempty"`
	CurrentSize    int        `json:"current_size"`
	MaxSize        int        `json:"max_size"`
	MinSize        int        `json:"min_size"`
	Version        int        `json:"version"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	WindowDeadline time.Time  `json:"window_deadline"`
}

// BatchItem 批次条目
type BatchItem struct {
	ID        string    `json:"id"`
	BatchID   string    `json:"batch_id"`
	EventID   string    `json:"event_id"`
	Index     int       `json:"index"`
	CreatedAt time.Time `json:"created_at"`
}

var (
	ErrBatchNotFound        = errors.New("batch not found")
	ErrBatchStateInvalid    = errors.New("batch state invalid")
	ErrBatchCapacityExceeded = errors.New("batch capacity exceeded")
	ErrBatchWindowExpired   = errors.New("batch window expired")
	ErrBatchNotEnoughItems  = errors.New("batch has insufficient items")
	ErrOptimisticLock       = errors.New("optimistic lock conflict")
)

// ValidTransitions 合法状态转移表
var ValidTransitions = map[BatchState][]BatchState{
	StatePending:     {StateCollecting, StateFailed, StateTerminated},
	StateCollecting:  {StateSealed, StateFailed, StateTerminated},
	StateSealed:      {StateCompressing, StateFailed},
	StateCompressing: {StateStored, StateFailed},
	StateStored:      {StatePurged, StateFailed},
	StatePurged:      {},
	StateFailed:      {},
	StateTerminated:  {},
}

// CanTransition 检查状态迁移合法性
func CanTransition(from, to BatchState) bool {
	if from == StateFailed && to == StateCollecting { return true }
	if to == "" {
		return false
	}
	allowed, ok := ValidTransitions[from]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}
