package domain

import (
	"time"
)

// Event 表示原始传感事件
type Event struct {
	ID             string    `json:"id"`
	SensorID       string    `json:"sensor_id"`
	Type           string    `json:"type"`
	Value          float64   `json:"value"`
	Timestamp      time.Time `json:"timestamp"`
	ReceivedAt     time.Time `json:"received_at"`
	DedupeKey      string    `json:"dedupe_key"`
	Raw            string    `json:"raw,omitempty"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
}

// ScopedIdempotencyKey keeps a caller key unique within the event identity.
func (e *Event) ScopedIdempotencyKey() string {
	if e.IdempotencyKey == "" {
		return ""
	}
	return e.SensorID + "_" + e.Type + "_" + e.IdempotencyKey
}

// NewEvent 创建事件并计算去重键
func NewEvent(sensorID, eventType string, value float64, ts time.Time, idempotencyKey string) *Event {
	return &Event{
		SensorID:       sensorID,
		Type:           eventType,
		Value:          value,
		Timestamp:      ts,
		ReceivedAt:     time.Now().UTC(),
		DedupeKey:      sensorID + "_" + eventType + "_" + ts.Format(time.RFC3339Nano),
		IdempotencyKey: idempotencyKey,
	}
}
