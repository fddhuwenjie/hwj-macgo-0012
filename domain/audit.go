package domain

import (
	"time"
)

// AuditAction 审计动作
type AuditAction string

const (
	AuditEventReceived      AuditAction = "EventReceived"
	AuditBatchCreated       AuditAction = "BatchCreated"
	AuditBatchStateChanged  AuditAction = "BatchStateChanged"
	AuditBatchSealed        AuditAction = "BatchSealed"
	AuditBatchCompressed    AuditAction = "BatchCompressed"
	AuditBatchStored        AuditAction = "BatchStored"
	AuditBatchPurged        AuditAction = "BatchPurged"
	AuditBatchFailed        AuditAction = "BatchFailed"
	AuditRecoveryPerformed  AuditAction = "RecoveryPerformed"
)

// AuditEntry 审计记录
type AuditEntry struct {
	ID        string      `json:"id"`
	Action    AuditAction `json:"action"`
	EntityType string     `json:"entity_type"`
	EntityID  string      `json:"entity_id"`
	Timestamp time.Time   `json:"timestamp"`
	Details   map[string]interface{} `json:"details,omitempty"`
}
