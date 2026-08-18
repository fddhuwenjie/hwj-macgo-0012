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

// NewEvent 创建事件并计算去重键
func NewEvent(sensorID, eventType string, value float64, ts time.Time, idempotencyKey string) *Event {
	return &Event{
		SensorID:       sensorID,
		Type:           eventType,
		Value:          value,
		Timestamp:      ts,
		ReceivedAt:     time.Now().UTC(),
		// 去重键按事件类型隔离：同一传感器在同一时刻上报的不同类型事件
		// （如温度与湿度）互不冲突，而同类型重放则命中同一个键被去重。
		DedupeKey:      sensorID + "_" + eventType + "_" + ts.Format(time.RFC3339Nano),
		IdempotencyKey: idempotencyKey,
	}
}

// ScopedIdempotencyKey 把调用方传入的幂等键按事件类型命名空间隔离。
// 不同事件类型即便复用同一个调用方键，也不会被当作同一次请求而互相顶掉；
// 同类型的重试则保持同一个作用域键，从而保持幂等。调用方未传键时返回空，
// 让幂等检查跳过、由基于时间戳的 DedupeKey 兜底去重。
func (e *Event) ScopedIdempotencyKey() string {
	if e.IdempotencyKey == "" {
		return ""
	}
	return e.IdempotencyKey + ":" + e.Type
}
